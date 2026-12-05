use std::collections::VecDeque;
use std::path::Path;
use std::process::ExitStatus;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

use serde_json::{Value, json};
use thiserror::Error;
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{ChildStderr, ChildStdin, ChildStdout};

use crate::process::{
    ManagedProcess, ProcessError, ProcessSpec, ProcessTreeTerminationHandle, ProcessWaitError,
};

const MAX_QUEUED_EVENTS: usize = 1024;
const MAX_QUEUED_EVENT_BYTES: usize = 8 * 1024 * 1024;
const MAX_STREAM_LINE_BYTES: usize = 8 * 1024 * 1024;

#[derive(Error)]
pub enum AppServerError {
    #[error("failed to start Codex App Server: {0}")]
    Spawn(#[source] std::io::Error),
    #[error("Codex App Server I/O failed: {0}")]
    Io(#[source] std::io::Error),
    #[error("Codex App Server sent invalid JSONL: {0}")]
    Protocol(#[from] serde_json::Error),
    #[error("Codex App Server rejected a request")]
    Remote { 错误: Value },
    #[error(
        "Codex App Server returned an invalid response envelope for request {请求编号} (termination error: {终止错误:?})"
    )]
    响应信封无效 {
        请求编号: u64,
        终止错误: Option<String>,
    },
    #[error(
        "Codex App Server event handling failed; the session is unusable and termination was attempted: {source} (termination error: {termination_error:?})"
    )]
    EventHandler {
        #[source]
        source: Box<AppServerError>,
        termination_error: Option<String>,
    },
    #[error("failed to terminate Codex App Server process tree: {0}")]
    ProcessTreeTermination(String),
    #[error(
        "Codex App Server exited with {status:?}, but process-tree cleanup failed: {cleanup_error}"
    )]
    ProcessCleanupAfterExit {
        status: ExitStatus,
        cleanup_error: String,
    },
    #[error("Codex App Server session is unusable after an earlier failure")]
    SessionUnusable,
    #[error("event handler returned a response for a non-request App Server event")]
    InvalidEventResponse,
    #[error("App Server event handler did not answer a server request")]
    UnansweredServerRequest,
    #[error("Codex App Server exited before replying (code: {0:?})")]
    ProcessExited(Option<i32>),
    #[error(
        "Codex App Server stdout closed before an RPC response; termination error: {termination_error:?}"
    )]
    StdoutClosed { termination_error: Option<String> },
    #[error(
        "Codex App Server initiated a request during a plain RPC; the session was terminated (termination error: {终止错误:?})"
    )]
    服务端请求缺少处理器 { 终止错误: Option<String> },
    #[error(
        "Codex App Server stream line exceeded the 8 MiB limit; termination error: {termination_error:?}"
    )]
    StreamLineTooLarge { termination_error: Option<String> },
    #[error(
        "Codex App Server event buffer exceeded its safe limit; this RPC was cancelled, process termination was attempted, and it must not be retried (termination error: {termination_error:?})"
    )]
    EventBufferLimit { termination_error: Option<String> },
}

impl std::fmt::Debug for AppServerError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Remote { .. } => formatter.write_str("Remote { 错误: [REDACTED] }"),
            _ => formatter
                .debug_tuple("AppServerError")
                .field(&self.to_string())
                .finish(),
        }
    }
}

#[derive(PartialEq)]
pub enum AppServerEvent {
    Notification(Value),
    ServerRequest(Value),
    Response(Value),
    Message(Value),
    Stderr(String),
    StdoutClosed,
    StderrClosed,
    Exited(ExitStatus),
}

// 事件仍保留上游原文，默认调试输出不泄露会话、审批或标准错误内容。
impl std::fmt::Debug for AppServerEvent {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Notification(_) => formatter.write_str("Notification([REDACTED])"),
            Self::ServerRequest(_) => formatter.write_str("ServerRequest([REDACTED])"),
            Self::Response(_) => formatter.write_str("Response([REDACTED])"),
            Self::Message(_) => formatter.write_str("Message([REDACTED])"),
            Self::Stderr(_) => formatter.write_str("Stderr([REDACTED])"),
            Self::StdoutClosed => formatter.write_str("StdoutClosed"),
            Self::StderrClosed => formatter.write_str("StderrClosed"),
            Self::Exited(status) => formatter.debug_tuple("Exited").field(status).finish(),
        }
    }
}

struct StreamEvent {
    event: AppServerEvent,
    encoded_bytes: usize,
}

#[derive(Debug)]
enum LimitedLineError {
    Io(std::io::Error),
    TooLarge,
}

async fn read_limited_line<R>(
    reader: &mut R,
    line: &mut Vec<u8>,
    max_bytes: usize,
) -> Result<Option<String>, LimitedLineError>
where
    R: AsyncBufRead + Unpin,
{
    loop {
        let available = reader.fill_buf().await.map_err(LimitedLineError::Io)?;
        if available.is_empty() {
            if line.is_empty() {
                return Ok(None);
            }
            break;
        }

        let consumed = available
            .iter()
            .position(|byte| *byte == b'\n')
            .map_or(available.len(), |index| index + 1);
        if line.len().saturating_add(consumed) > max_bytes {
            return Err(LimitedLineError::TooLarge);
        }
        let has_newline = available[consumed - 1] == b'\n';
        line.extend_from_slice(&available[..consumed]);
        reader.consume(consumed);
        if has_newline {
            break;
        }
    }

    if line.last() == Some(&b'\n') {
        line.pop();
        if line.last() == Some(&b'\r') {
            line.pop();
        }
    }

    String::from_utf8(std::mem::take(line))
        .map(Some)
        .map_err(|error| {
            LimitedLineError::Io(std::io::Error::new(std::io::ErrorKind::InvalidData, error))
        })
}

/// Owns one official `codex app-server --listen stdio://` child and its JSONL streams.
/// Each Twinny session owns a separate instance; Codex protocol semantics remain upstream.
pub struct AppServerProcess {
    child: ManagedProcess,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
    stderr: BufReader<ChildStderr>,
    stdout_line_buffer: Vec<u8>,
    stderr_line_buffer: Vec<u8>,
    stdout_open: bool,
    stderr_open: bool,
    queued_events: VecDeque<StreamEvent>,
    queued_event_bytes: usize,
    unusable: Arc<AtomicBool>,
    标准错误可排空: bool,
    terminated: bool,
    cleanup_error: Option<String>,
}

async fn read_stream_event_parts(
    child: &mut ManagedProcess,
    stdout: &mut BufReader<ChildStdout>,
    stderr: &mut BufReader<ChildStderr>,
    stdout_line_buffer: &mut Vec<u8>,
    stderr_line_buffer: &mut Vec<u8>,
    stdout_open: &mut bool,
    stderr_open: &mut bool,
) -> Result<StreamEvent, AppServerError> {
    if !*stdout_open && !*stderr_open {
        return match child.try_wait_root().map_err(AppServerError::Io)? {
            Some(status) => {
                let status = clean_exited_child(child, status).await?;
                Ok(StreamEvent {
                    event: AppServerEvent::Exited(status),
                    encoded_bytes: 0,
                })
            }
            None => Ok(StreamEvent {
                event: AppServerEvent::StdoutClosed,
                encoded_bytes: 0,
            }),
        };
    }

    enum ReadResult {
        Stdout(Result<Option<String>, LimitedLineError>),
        Stderr(Result<Option<String>, LimitedLineError>),
        Exited(std::io::Result<ExitStatus>),
    }

    let read = tokio::select! {
        biased;
        line = read_limited_line(stdout, stdout_line_buffer, MAX_STREAM_LINE_BYTES), if *stdout_open => ReadResult::Stdout(line),
        line = read_limited_line(stderr, stderr_line_buffer, MAX_STREAM_LINE_BYTES), if *stderr_open => ReadResult::Stderr(line),
        status = child.wait_root() => ReadResult::Exited(status),
    };
    match read {
        ReadResult::Exited(status) => {
            let status = status.map_err(AppServerError::Io)?;
            let status = clean_exited_child(child, status).await?;
            Ok(StreamEvent {
                event: AppServerEvent::Exited(status),
                encoded_bytes: 0,
            })
        }
        ReadResult::Stdout(Ok(Some(line))) => {
            let encoded_bytes = line.len();
            Ok(StreamEvent {
                event: classify_message(serde_json::from_str(&line)?),
                encoded_bytes,
            })
        }
        ReadResult::Stdout(Ok(None)) => {
            *stdout_open = false;
            Ok(StreamEvent {
                event: AppServerEvent::StdoutClosed,
                encoded_bytes: 0,
            })
        }
        ReadResult::Stdout(Err(LimitedLineError::TooLarge)) => {
            Err(AppServerError::StreamLineTooLarge {
                termination_error: None,
            })
        }
        ReadResult::Stdout(Err(LimitedLineError::Io(error))) => Err(AppServerError::Io(error)),
        ReadResult::Stderr(Ok(Some(line))) => {
            let encoded_bytes = line.len();
            Ok(StreamEvent {
                event: AppServerEvent::Stderr(line),
                encoded_bytes,
            })
        }
        ReadResult::Stderr(Ok(None)) => {
            *stderr_open = false;
            Ok(StreamEvent {
                event: AppServerEvent::StderrClosed,
                encoded_bytes: 0,
            })
        }
        ReadResult::Stderr(Err(LimitedLineError::TooLarge)) => {
            Err(AppServerError::StreamLineTooLarge {
                termination_error: None,
            })
        }
        ReadResult::Stderr(Err(LimitedLineError::Io(error))) => Err(AppServerError::Io(error)),
    }
}

async fn clean_exited_child(
    child: &mut ManagedProcess,
    status: ExitStatus,
) -> Result<ExitStatus, AppServerError> {
    child
        .terminate_and_wait()
        .await
        .map_err(|error| match error {
            ProcessError::Io(error) => AppServerError::Io(error),
            ProcessError::ProcessTreeTermination(error) => {
                AppServerError::ProcessCleanupAfterExit {
                    status,
                    cleanup_error: error,
                }
            }
            ProcessError::Poll(ProcessWaitError::Io(error)) => AppServerError::Io(error),
            ProcessError::Poll(ProcessWaitError::Cleanup { cleanup_error, .. }) => {
                AppServerError::ProcessCleanupAfterExit {
                    status,
                    cleanup_error,
                }
            }
        })?;
    Ok(status)
}

struct ResponseDeliveryGuard {
    unusable: Arc<AtomicBool>,
    process_tree: ProcessTreeTerminationHandle,
    armed: bool,
}

impl ResponseDeliveryGuard {
    #[cfg(test)]
    fn new(unusable: Arc<AtomicBool>, process_id: Option<u32>) -> Self {
        Self {
            unusable,
            process_tree: ProcessTreeTerminationHandle::from_process_id(process_id),
            armed: true,
        }
    }

    fn for_child(unusable: Arc<AtomicBool>, child: &ManagedProcess) -> Self {
        Self {
            unusable,
            process_tree: child.process_tree_termination_handle(),
            armed: true,
        }
    }

    fn complete(&mut self) {
        self.armed = false;
    }
}

impl Drop for ResponseDeliveryGuard {
    fn drop(&mut self) {
        if self.armed {
            self.unusable.store(true, Ordering::Release);
            self.process_tree.terminate_or_schedule_fallback();
        }
    }
}

impl AppServerProcess {
    pub async fn spawn(
        binary: impl AsRef<Path>,
        working_directory: impl AsRef<Path>,
        codex_home: Option<&Path>,
    ) -> Result<Self, AppServerError> {
        Self::启动并配置_bash_钩子(binary, working_directory, codex_home, None).await
    }

    /// 接收由调用方管理生命周期和信任状态的 Bash 上下文 hook 命令。
    pub async fn 启动并配置_bash_钩子(
        binary: impl AsRef<Path>,
        working_directory: impl AsRef<Path>,
        codex_home: Option<&Path>,
        hook_command: Option<&str>,
    ) -> Result<Self, AppServerError> {
        let 工作目录 =
            std::path::absolute(working_directory.as_ref()).map_err(AppServerError::Spawn)?;
        // 相对可执行路径交给底层进程 API，保持既有平台解析语义。
        let mut 配置 = ProcessSpec::new(binary.as_ref(), &工作目录).args(app_server_args());
        if let Some(命令) = hook_command {
            配置 = 配置.args(["-c", "features.hooks=true"])
                .arg("-c")
                .arg(format!(
                    "hooks.PreToolUse=[{{matcher=\"^Bash$\",hooks=[{{type=\"command\",command={},timeout=10}}]}}]",
                    serde_json::to_string(命令).expect("string serialization cannot fail")
                ));
        }
        if let Some(home) = codex_home {
            let 主目录 = std::path::absolute(工作目录.join(home)).map_err(AppServerError::Spawn)?;
            配置 = 配置.env("CODEX_HOME", 主目录.as_os_str());
        }
        if std::env::var_os("NO_COLOR").is_none() {
            配置 = 配置.env("NO_COLOR", "1");
        }
        let mut child = 配置.spawn().map_err(|错误| match 错误 {
            ProcessError::Io(错误) => AppServerError::Spawn(错误),
            其他 => AppServerError::ProcessTreeTermination(其他.to_string()),
        })?;
        let stdin = child.take_stdin().expect("piped stdin must be present");
        let stdout = child.take_stdout().expect("piped stdout must be present");
        let stderr = child.take_stderr().expect("piped stderr must be present");

        Ok(Self {
            child,
            stdin,
            stdout: BufReader::new(stdout),
            stderr: BufReader::new(stderr),
            stdout_line_buffer: Vec::new(),
            stderr_line_buffer: Vec::new(),
            stdout_open: true,
            stderr_open: true,
            queued_events: VecDeque::new(),
            queued_event_bytes: 0,
            unusable: Arc::new(AtomicBool::new(false)),
            标准错误可排空: false,
            terminated: false,
            cleanup_error: None,
        })
    }

    /// Performs the official App Server initialization handshake.
    /// The caller supplies the protocol's client information and capabilities;
    /// `initialized` is sent only after Codex accepts the `initialize` request.
    pub async fn initialize(&mut self, id: u64, params: Value) -> Result<Value, AppServerError> {
        let 初始化响应 = self.request(id, "initialize", params).await?;
        self.send(&json!({ "method": "initialized" })).await?;
        Ok(初始化响应)
    }

    pub async fn send(&mut self, message: &Value) -> Result<(), AppServerError> {
        self.ensure_usable()?;
        let encoded = serde_json::to_vec(message)?;
        let mut guard = ResponseDeliveryGuard::for_child(Arc::clone(&self.unusable), &self.child);
        let result = {
            enum SendResult {
                Written(std::io::Result<()>),
                StreamError(AppServerError),
                Exited(ExitStatus),
                StdoutClosed,
                EventBufferLimit,
            }
            let stdin = &mut self.stdin;
            let write = async {
                stdin.write_all(&encoded).await?;
                stdin.write_all(b"\n").await?;
                stdin.flush().await
            };
            tokio::pin!(write);
            loop {
                let step = {
                    let child = &mut self.child;
                    tokio::select! {
                        biased;
                        result = &mut write => SendResult::Written(result),
                        event = read_stream_event_parts(
                            child,
                            &mut self.stdout,
                            &mut self.stderr,
                            &mut self.stdout_line_buffer,
                            &mut self.stderr_line_buffer,
                            &mut self.stdout_open,
                            &mut self.stderr_open,
                        ) => match event {
                            Err(error) => SendResult::StreamError(error),
                            Ok(StreamEvent { event: AppServerEvent::Exited(status), .. }) => SendResult::Exited(status),
                            Ok(StreamEvent { event: AppServerEvent::StdoutClosed, .. }) => SendResult::StdoutClosed,
                            Ok(event) => {
                                if queue_event_parts(
                                    &mut self.queued_events,
                                    &mut self.queued_event_bytes,
                                    event,
                                ).is_err() {
                                    SendResult::EventBufferLimit
                                } else {
                                    continue;
                                }
                            }
                        },
                    }
                };
                match step {
                    SendResult::Written(result) => break result.map_err(AppServerError::Io),
                    SendResult::StreamError(error) => {
                        self.record_cleanup_failure(&error);
                        break Err(error);
                    }
                    SendResult::Exited(status) => {
                        break Err(AppServerError::ProcessExited(status.code()));
                    }
                    SendResult::StdoutClosed => {
                        break Err(AppServerError::StdoutClosed {
                            termination_error: None,
                        });
                    }
                    SendResult::EventBufferLimit => {
                        break Err(AppServerError::EventBufferLimit {
                            termination_error: None,
                        });
                    }
                }
            }
        };
        let result = match result {
            Ok(()) => Ok(()),
            Err(AppServerError::StreamLineTooLarge { .. }) => {
                Err(self.fail_stream_line_too_large().await)
            }
            Err(AppServerError::ProcessExited(code)) => {
                self.unusable.store(true, Ordering::Release);
                self.terminate_and_wait().await?;
                Err(AppServerError::ProcessExited(code))
            }
            Err(AppServerError::StdoutClosed { .. }) => Err(self.fail_stdout_closed().await),
            Err(AppServerError::EventBufferLimit { .. }) => {
                Err(self.fail_event_buffer_limit().await)
            }
            Err(error) => Err(error),
        };
        if result.is_ok() || self.unusable.load(Ordering::Acquire) {
            guard.complete();
        }
        result
    }

    pub async fn next_event(&mut self) -> Result<AppServerEvent, AppServerError> {
        if let Some(event) = pop_queued_event(&mut self.queued_events, &mut self.queued_event_bytes)
        {
            return Ok(event);
        }
        if self.unusable.load(Ordering::Acquire) && !self.标准错误可排空 {
            return Err(AppServerError::SessionUnusable);
        }
        let event = self.read_stream_event().await?;
        if matches!(
            &event.event,
            AppServerEvent::StderrClosed | AppServerEvent::Exited(_)
        ) {
            self.标准错误可排空 = false;
        }
        if matches!(&event.event, AppServerEvent::Exited(_)) {
            self.terminated = true;
        }
        Ok(event.event)
    }

    /// Sends one JSON-RPC request and retains unrelated notifications for the caller.
    /// Callers serialize access to a process; independent sessions use independent processes.
    pub async fn request(
        &mut self,
        id: u64,
        method: &str,
        params: Value,
    ) -> Result<Value, AppServerError> {
        self.send(&request_envelope(id, method, params)).await?;
        let mut rpc_response_guard =
            ResponseDeliveryGuard::for_child(Arc::clone(&self.unusable), &self.child);

        loop {
            if self.take_queued_server_request() {
                return Err(self.fail_server_request_requires_handler().await);
            }
            let stream_event = match self.take_queued_rpc_response(id) {
                Some(response) => StreamEvent {
                    event: AppServerEvent::Response(response),
                    encoded_bytes: 0,
                },
                None => self.read_stream_event().await?,
            };
            match stream_event {
                StreamEvent {
                    event: AppServerEvent::Response(message),
                    ..
                } if 是否为指定请求消息(&message, id) => {
                    if !响应信封有效(&message) {
                        return Err(self.fail_invalid_response(id).await);
                    }
                    rpc_response_guard.complete();
                    let mut message = message;
                    return match message
                        .as_object_mut()
                        .and_then(|object| object.remove("error"))
                    {
                        Some(错误) => Err(AppServerError::Remote { 错误 }),
                        None => Ok(message),
                    };
                }
                StreamEvent {
                    event: AppServerEvent::Exited(status),
                    ..
                } => {
                    return Err(AppServerError::ProcessExited(status.code()));
                }
                StreamEvent {
                    event: AppServerEvent::StdoutClosed,
                    ..
                } => return Err(self.fail_stdout_closed().await),
                流事件 => {
                    if matches!(&流事件.event, AppServerEvent::ServerRequest(_)) {
                        return Err(self.fail_server_request_requires_handler().await);
                    }
                    if let Err(AppServerError::EventBufferLimit { .. }) = self.queue_event(流事件)
                    {
                        return Err(self.fail_event_buffer_limit().await);
                    }
                }
            }
        }
    }

    /// Sends one RPC while delivering unrelated notifications and server requests
    /// directly to the caller instead of buffering them. For a server request, a
    /// returned JSON value is wrapped as the JSON-RPC `result`; responses returned
    /// for notifications or other events are rejected and terminate the session.
    pub async fn request_with_event_handler<F>(
        &mut self,
        id: u64,
        method: &str,
        params: Value,
        mut on_event: F,
    ) -> Result<Value, AppServerError>
    where
        F: FnMut(AppServerEvent) -> Result<Option<Value>, AppServerError>,
    {
        self.ensure_usable()?;
        // A previous RPC may have buffered notifications or server requests while
        // waiting for its own response. Deliver them before issuing another RPC so a
        // request which Codex is waiting on cannot be stranded in the queue.
        while let Some(流事件) =
            pop_queued_event(&mut self.queued_events, &mut self.queued_event_bytes)
        {
            if let AppServerEvent::Exited(status) = 流事件 {
                return Err(AppServerError::ProcessExited(status.code()));
            }
            self.deliver_event(流事件, &mut on_event).await?;
        }

        self.send(&request_envelope(id, method, params)).await?;
        let mut rpc_response_guard =
            ResponseDeliveryGuard::for_child(Arc::clone(&self.unusable), &self.child);
        while let Some(流事件) =
            pop_queued_event(&mut self.queued_events, &mut self.queued_event_bytes)
        {
            match 流事件 {
                AppServerEvent::Response(message) if 是否为指定请求消息(&message, id) => {
                    if !响应信封有效(&message) {
                        return Err(self.fail_invalid_response(id).await);
                    }
                    rpc_response_guard.complete();
                    let mut message = message;
                    return match message
                        .as_object_mut()
                        .and_then(|object| object.remove("error"))
                    {
                        Some(错误) => Err(AppServerError::Remote { 错误 }),
                        None => Ok(message),
                    };
                }
                AppServerEvent::Exited(status) => {
                    return Err(AppServerError::ProcessExited(status.code()));
                }
                AppServerEvent::StdoutClosed => return Err(self.fail_stdout_closed().await),
                event => self.deliver_event(event, &mut on_event).await?,
            }
        }
        loop {
            let stream_event = match self.take_queued_rpc_response(id) {
                Some(response) => StreamEvent {
                    event: AppServerEvent::Response(response),
                    encoded_bytes: 0,
                },
                None => self.read_stream_event().await?,
            };
            match stream_event {
                StreamEvent {
                    event: AppServerEvent::Response(message),
                    ..
                } if 是否为指定请求消息(&message, id) => {
                    if !响应信封有效(&message) {
                        return Err(self.fail_invalid_response(id).await);
                    }
                    rpc_response_guard.complete();
                    let mut message = message;
                    return match message
                        .as_object_mut()
                        .and_then(|object| object.remove("error"))
                    {
                        Some(错误) => Err(AppServerError::Remote { 错误 }),
                        None => Ok(message),
                    };
                }
                StreamEvent {
                    event: AppServerEvent::Exited(status),
                    ..
                } => return Err(AppServerError::ProcessExited(status.code())),
                StreamEvent {
                    event: AppServerEvent::StdoutClosed,
                    ..
                } => return Err(self.fail_stdout_closed().await),
                event => {
                    self.deliver_event(event.event, &mut on_event).await?;
                }
            }
        }
    }

    async fn deliver_event<F>(
        &mut self,
        event: AppServerEvent,
        on_event: &mut F,
    ) -> Result<(), AppServerError>
    where
        F: FnMut(AppServerEvent) -> Result<Option<Value>, AppServerError>,
    {
        let is_server_request = matches!(&event, AppServerEvent::ServerRequest(_));
        let request_id = match &event {
            AppServerEvent::ServerRequest(message) => message
                .get("id")
                .filter(|id| 是否为有效请求编号(id))
                .cloned(),
            _ => None,
        };
        let response = match on_event(event) {
            Ok(response) => response,
            Err(error) => return Err(self.fail_event_handling(error).await),
        };

        let Some(response) = response else {
            if is_server_request {
                return Err(self
                    .fail_event_handling(AppServerError::UnansweredServerRequest)
                    .await);
            }
            return Ok(());
        };
        let Some(request_id) = request_id else {
            return Err(self
                .fail_event_handling(AppServerError::InvalidEventResponse)
                .await);
        };
        let mut guard = ResponseDeliveryGuard::for_child(Arc::clone(&self.unusable), &self.child);
        if let Err(error) = self
            .send(&json!({ "id": request_id, "result": response }))
            .await
        {
            return Err(self.fail_event_handling(error).await);
        }
        guard.complete();
        Ok(())
    }

    async fn fail_event_handling(&mut self, source: AppServerError) -> AppServerError {
        self.unusable.store(true, Ordering::Release);
        let termination_error = self
            .terminate_and_wait()
            .await
            .err()
            .map(|error| error.to_string());
        AppServerError::EventHandler {
            source: Box::new(source),
            termination_error,
        }
    }

    async fn fail_invalid_response(&mut self, id: u64) -> AppServerError {
        self.unusable.store(true, Ordering::Release);
        let termination_error = self
            .terminate_and_wait()
            .await
            .err()
            .map(|error| error.to_string());
        AppServerError::响应信封无效 {
            请求编号: id,
            终止错误: termination_error,
        }
    }

    async fn fail_stdout_closed(&mut self) -> AppServerError {
        self.标准错误可排空 = true;
        self.unusable.store(true, Ordering::Release);
        let termination_error = self
            .terminate_and_wait()
            .await
            .err()
            .map(|error| error.to_string());
        AppServerError::StdoutClosed { termination_error }
    }

    async fn fail_server_request_requires_handler(&mut self) -> AppServerError {
        self.unusable.store(true, Ordering::Release);
        let termination_error = self
            .terminate_and_wait()
            .await
            .err()
            .map(|error| error.to_string());
        AppServerError::服务端请求缺少处理器 {
            终止错误: termination_error,
        }
    }

    async fn fail_event_buffer_limit(&mut self) -> AppServerError {
        self.queued_events.clear();
        self.queued_event_bytes = 0;
        self.unusable.store(true, Ordering::Release);
        let termination_error = self
            .terminate_and_wait()
            .await
            .err()
            .map(|error| error.to_string());
        AppServerError::EventBufferLimit { termination_error }
    }

    async fn fail_stream_line_too_large(&mut self) -> AppServerError {
        self.stdout_line_buffer = Vec::new();
        self.stderr_line_buffer = Vec::new();
        self.unusable.store(true, Ordering::Release);
        let termination_error = self
            .terminate_and_wait()
            .await
            .err()
            .map(|error| error.to_string());
        AppServerError::StreamLineTooLarge { termination_error }
    }

    fn ensure_usable(&self) -> Result<(), AppServerError> {
        if self.unusable.load(Ordering::Acquire) || self.terminated {
            Err(AppServerError::SessionUnusable)
        } else {
            Ok(())
        }
    }

    fn queue_event(&mut self, event: StreamEvent) -> Result<(), AppServerError> {
        queue_event_parts(&mut self.queued_events, &mut self.queued_event_bytes, event)
    }

    fn take_queued_server_request(&mut self) -> bool {
        let Some(index) = self
            .queued_events
            .iter()
            .position(|event| matches!(&event.event, AppServerEvent::ServerRequest(_)))
        else {
            return false;
        };
        if let Some(event) = self.queued_events.remove(index) {
            self.queued_event_bytes = self.queued_event_bytes.saturating_sub(event.encoded_bytes);
        }
        true
    }

    fn take_queued_rpc_response(&mut self, id: u64) -> Option<Value> {
        let index = self.queued_events.iter().position(|event| {
            matches!(
                &event.event,
                AppServerEvent::Response(message) if 是否为指定请求消息(message, id)
            )
        })?;
        self.queued_events.remove(index).and_then(|event| {
            self.queued_event_bytes = self.queued_event_bytes.saturating_sub(event.encoded_bytes);
            match event.event {
                AppServerEvent::Response(message) => Some(message),
                _ => None,
            }
        })
    }

    /// Reads the model catalog exposed by the official Codex App Server.
    /// Codex selects and refreshes the catalog for its active provider.
    async fn read_stream_event(&mut self) -> Result<StreamEvent, AppServerError> {
        let event = match read_stream_event_parts(
            &mut self.child,
            &mut self.stdout,
            &mut self.stderr,
            &mut self.stdout_line_buffer,
            &mut self.stderr_line_buffer,
            &mut self.stdout_open,
            &mut self.stderr_open,
        )
        .await
        {
            Ok(event) => event,
            Err(AppServerError::StreamLineTooLarge { .. }) => {
                return Err(self.fail_stream_line_too_large().await);
            }
            Err(error) => {
                self.record_cleanup_failure(&error);
                return Err(error);
            }
        };
        if matches!(&event.event, AppServerEvent::Exited(_)) {
            self.unusable.store(true, Ordering::Release);
            self.terminate_and_wait().await?;
        }
        Ok(event)
    }

    fn record_cleanup_failure(&mut self, error: &AppServerError) {
        if let AppServerError::ProcessCleanupAfterExit { cleanup_error, .. } = error {
            self.unusable.store(true, Ordering::Release);
            self.cleanup_error = Some(cleanup_error.clone());
        }
    }

    pub async fn try_wait(&mut self) -> Result<Option<ExitStatus>, AppServerError> {
        let Some(status) = self.child.try_wait_root().map_err(AppServerError::Io)? else {
            return Ok(None);
        };
        self.unusable.store(true, Ordering::Release);
        if !self.terminated
            && let Err(error) = self.terminate_and_wait().await
        {
            let cleanup_error = error.to_string();
            self.cleanup_error = Some(cleanup_error.clone());
            return Err(AppServerError::ProcessCleanupAfterExit {
                status,
                cleanup_error,
            });
        }
        Ok(Some(status))
    }

    pub async fn terminate_and_wait(&mut self) -> Result<ExitStatus, AppServerError> {
        let observed_status = self.child.try_wait_root().map_err(AppServerError::Io)?;
        match self.child.terminate_and_wait().await {
            Ok(status) => {
                self.terminated = true;
                self.cleanup_error = None;
                Ok(status)
            }
            Err(error) => {
                let status_from_error = match &error {
                    ProcessError::Poll(ProcessWaitError::Cleanup { status, .. }) => Some(*status),
                    _ => None,
                };
                let observed_status = observed_status
                    .or(status_from_error)
                    .or_else(|| self.child.try_wait_root().ok().flatten());
                let cleanup_error = error.to_string();
                self.cleanup_error = Some(cleanup_error.clone());
                match observed_status {
                    Some(status) => Err(AppServerError::ProcessCleanupAfterExit {
                        status,
                        cleanup_error,
                    }),
                    None => Err(match error {
                        ProcessError::Io(error)
                        | ProcessError::Poll(ProcessWaitError::Io(error)) => {
                            AppServerError::Io(error)
                        }
                        ProcessError::ProcessTreeTermination(error) => {
                            AppServerError::ProcessTreeTermination(error)
                        }
                        ProcessError::Poll(ProcessWaitError::Cleanup { .. }) => {
                            unreachable!("cleanup errors always retain the observed root status")
                        }
                    }),
                }
            }
        }
    }

    pub fn id(&self) -> Option<u32> {
        self.child.id()
    }

    /// Returns a process-tree cleanup failure observed after the root exited.
    pub fn cleanup_error(&self) -> Option<&str> {
        self.cleanup_error.as_deref()
    }
}

fn 是否为指定请求消息(message: &Value, id: u64) -> bool {
    message.get("id") == Some(&Value::from(id)) && message.get("method").is_none()
}

fn 响应信封有效(message: &Value) -> bool {
    message.get("result").is_some() ^ message.get("error").is_some()
}

fn 是否为有效请求编号(id: &Value) -> bool {
    matches!(id, Value::String(_) | Value::Number(_))
}

fn 是否为服务端请求(message: &Value) -> bool {
    message.get("method").is_some() && message.get("id").is_some_and(是否为有效请求编号)
}

fn classify_message(message: Value) -> AppServerEvent {
    if message.get("method").is_some() {
        if 是否为服务端请求(&message) {
            AppServerEvent::ServerRequest(message)
        } else {
            AppServerEvent::Notification(message)
        }
    } else if message.get("id").is_some() {
        AppServerEvent::Response(message)
    } else {
        AppServerEvent::Message(message)
    }
}

fn event_queue_over_limit(queue_len: usize, queued_bytes: usize, event_bytes: usize) -> bool {
    queue_len >= MAX_QUEUED_EVENTS
        || queued_bytes.saturating_add(event_bytes) > MAX_QUEUED_EVENT_BYTES
}

fn queue_event_parts(
    queued_events: &mut VecDeque<StreamEvent>,
    queued_event_bytes: &mut usize,
    event: StreamEvent,
) -> Result<(), AppServerError> {
    if event_queue_over_limit(
        queued_events.len(),
        *queued_event_bytes,
        event.encoded_bytes,
    ) {
        return Err(AppServerError::EventBufferLimit {
            termination_error: None,
        });
    }
    *queued_event_bytes += event.encoded_bytes;
    queued_events.push_back(event);
    Ok(())
}

fn pop_queued_event(
    queued_events: &mut VecDeque<StreamEvent>,
    queued_event_bytes: &mut usize,
) -> Option<AppServerEvent> {
    queued_events.pop_front().map(|event| {
        *queued_event_bytes = queued_event_bytes.saturating_sub(event.encoded_bytes);
        event.event
    })
}

pub fn app_server_args() -> [&'static str; 3] {
    ["app-server", "--listen", "stdio://"]
}

fn request_envelope(id: u64, method: &str, params: Value) -> Value {
    json!({ "id": id, "method": method, "params": params })
}

#[cfg(test)]
pub(super) mod tests {
    use super::{
        AppServerError, AppServerEvent, AppServerProcess, LimitedLineError, ManagedProcess,
        ResponseDeliveryGuard, StreamEvent, app_server_args, classify_message,
        event_queue_over_limit, pop_queued_event, read_limited_line, 响应信封有效,
        是否为指定请求消息, 是否为服务端请求,
    };
    use serde_json::{Value, json};
    use std::collections::VecDeque;
    use std::process::Stdio;
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader};
    use tokio::process::Command;

    #[test]
    fn 调试输出不泄露事件内容且调用方保留原文() {
        let 原文 = "sensitive-token";
        let 事件 = [
            AppServerEvent::Notification(json!({"message": 原文})),
            AppServerEvent::ServerRequest(json!({"message": 原文})),
            AppServerEvent::Response(json!({"message": 原文})),
            AppServerEvent::Message(json!({"message": 原文})),
            AppServerEvent::Stderr(原文.into()),
        ];
        for 项 in 事件 {
            assert!(!format!("{项:?}").contains(原文));
            match 项 {
                AppServerEvent::Notification(值)
                | AppServerEvent::ServerRequest(值)
                | AppServerEvent::Response(值)
                | AppServerEvent::Message(值) => assert_eq!(值["message"], 原文),
                AppServerEvent::Stderr(值) => assert_eq!(值, 原文),
                _ => unreachable!(),
            }
        }
    }

    fn spawn_test_child(command: Command) -> std::io::Result<ManagedProcess> {
        ManagedProcess::spawn(command)
    }

    pub(in crate::codex) async fn test_app_server(
        windows_script: &str,
        unix_script: &str,
    ) -> AppServerProcess {
        test_app_server_with_unix_shell("sh", windows_script, unix_script).await
    }

    async fn test_app_server_with_unix_shell(
        unix_shell: &str,
        windows脚本: &str,
        unix_script: &str,
    ) -> AppServerProcess {
        let mut command = if cfg!(windows) {
            let mut command = Command::new("pwsh.exe");
            command.args(["-NoProfile", "-NonInteractive", "-Command", windows脚本]);
            command
        } else {
            let mut command = Command::new(unix_shell);
            command.args(["-c", unix_script]);
            command
        };
        command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let mut child = spawn_test_child(command).expect("test App Server should start");
        let stdin = child.take_stdin().expect("test stdin should be piped");
        let stdout = child.take_stdout().expect("test stdout should be piped");
        let stderr = child.take_stderr().expect("test stderr should be piped");
        AppServerProcess {
            child,
            stdin,
            stdout: BufReader::new(stdout),
            stderr: BufReader::new(stderr),
            stdout_line_buffer: Vec::new(),
            stderr_line_buffer: Vec::new(),
            stdout_open: true,
            stderr_open: true,
            queued_events: VecDeque::new(),
            queued_event_bytes: 0,
            unusable: Arc::new(AtomicBool::new(false)),
            标准错误可排空: false,
            terminated: false,
            cleanup_error: None,
        }
    }

    async fn malformed_response_server() -> AppServerProcess {
        test_app_server(
            r#"$null = [Console]::In.ReadLine(); [Console]::Out.WriteLine('{"id":17}'); Start-Sleep -Seconds 60"#,
            r#"IFS= read -r request; printf '%s\n' '{"id":17}'; exec sleep 60"#,
        )
        .await
    }

    async fn remote_error_server() -> AppServerProcess {
        test_app_server(
            r#"$null = [Console]::In.ReadLine(); [Console]::Out.WriteLine('{"id":17,"error":{"code":-32000,"message":"denied"}}'); Start-Sleep -Seconds 60"#,
            r#"IFS= read -r request; printf '%s\n' '{"id":17,"error":{"code":-32000,"message":"denied"}}'; exec sleep 60"#,
        )
        .await
    }

    async fn initialize_error_server() -> AppServerProcess {
        test_app_server(
            r#"$null = [Console]::In.ReadLine(); [Console]::Out.WriteLine('{"id":17,"error":{"code":-32000,"message":"denied"}}'); $通知 = [Console]::In.ReadLine(); if ($通知 -ne '{"method":"test/probe"}') { exit 3 }; [Console]::Out.WriteLine('{"method":"test/no-initialized"}'); Start-Sleep -Seconds 60"#,
            r#"IFS= read -r initialize || exit 2; printf '%s\n' '{"id":17,"error":{"code":-32000,"message":"denied"}}'; IFS= read -r notification || exit 3; [ "$notification" = '{"method":"test/probe"}' ] || exit 3; printf '%s\n' '{"method":"test/no-initialized"}'; exec sleep 60"#,
        )
        .await
    }

    async fn same_id_server_request_server() -> AppServerProcess {
        test_app_server(
            r#"$null = [Console]::In.ReadLine(); [Console]::Out.WriteLine('{"id":17,"method":"item/tool/call","params":{}}'); $reply = [Console]::In.ReadLine(); if ($reply -ne '{"id":17,"result":{"accepted":true}}') { exit 2 }; [Console]::Out.WriteLine('{"id":17,"result":{"ok":true}}'); Start-Sleep -Seconds 60"#,
            r#"IFS= read -r request; printf '%s\n' '{"id":17,"method":"item/tool/call","params":{}}'; IFS= read -r reply; [ "$reply" = '{"id":17,"result":{"accepted":true}}' ] || exit 2; printf '%s\n' '{"id":17,"result":{"ok":true}}'; exec sleep 60"#,
        )
        .await
    }

    async fn string_id_server_request_server() -> AppServerProcess {
        test_app_server(
            r#"$null = [Console]::In.ReadLine(); [Console]::Out.WriteLine('{"id":"approval-7","method":"item/tool/call","params":{}}'); $reply = [Console]::In.ReadLine(); if ($reply -ne '{"id":"approval-7","result":{"accepted":true}}') { exit 2 }; [Console]::Out.WriteLine('{"id":17,"result":{"ok":true}}'); Start-Sleep -Seconds 60"#,
            r#"IFS= read -r request; printf '%s\n' '{"id":"approval-7","method":"item/tool/call","params":{}}'; IFS= read -r reply; [ "$reply" = '{"id":"approval-7","result":{"accepted":true}}' ] || exit 2; printf '%s\n' '{"id":17,"result":{"ok":true}}'; exec sleep 60"#,
        )
        .await
    }

    async fn unanswered_server_request_server() -> AppServerProcess {
        test_app_server(
            r#"$null = [Console]::In.ReadLine(); [Console]::Out.WriteLine('{"id":"approval-8","method":"item/tool/call","params":{}}'); $null = [Console]::In.ReadLine(); Start-Sleep -Seconds 60"#,
            r#"IFS= read -r request; printf '%s\n' '{"id":"approval-8","method":"item/tool/call","params":{}}'; IFS= read -r reply; exec sleep 60"#,
        )
        .await
    }

    async fn notification_server() -> AppServerProcess {
        test_app_server(
            r#"$null = [Console]::In.ReadLine(); [Console]::Out.WriteLine('{"method":"turn/started"}'); [Console]::Out.WriteLine('{"id":17,"result":{"ok":true}}'); Start-Sleep -Seconds 60"#,
            r#"IFS= read -r request; printf '%s\n' '{"method":"turn/started"}'; printf '%s\n' '{"id":17,"result":{"ok":true}}'; exec sleep 60"#,
        )
        .await
    }

    #[tokio::test]
    async fn 连接并发请求并处理服务端审批() {
        use crate::codex::connection::Codex连接;
        let process = test_app_server(
            r#"$null=[Console]::In.ReadLine(); $null=[Console]::In.ReadLine(); [Console]::Out.WriteLine('{"id":"approval","method":"item/tool/call","params":{}}'); [Console]::Out.WriteLine('{"id":2,"result":{"value":2}}'); $reply=[Console]::In.ReadLine(); if ($reply -ne '{"id":"approval","result":{"accepted":true}}') { exit 2 }; [Console]::Out.WriteLine('{"id":1,"result":{"value":1}}'); Start-Sleep -Seconds 60"#,
            r#"IFS= read -r a; IFS= read -r b; printf '%s\n' '{"id":"approval","method":"item/tool/call","params":{}}' '{"id":2,"result":{"value":2}}'; IFS= read -r reply; [ "$reply" = '{"id":"approval","result":{"accepted":true}}' ] || exit 2; printf '%s\n' '{"id":1,"result":{"value":1}}'; exec sleep 60"#,
        ).await;
        let (connection, mut events) = Codex连接::启动(process);
        let a = connection.请求("first", json!({}));
        let b = connection.请求("second", json!({}));
        let approve = async {
            let event = events.recv().await.unwrap();
            assert!(matches!(event, AppServerEvent::ServerRequest(_)));
            connection
                .回复服务端(json!("approval"), json!({"accepted": true}))
                .await
                .unwrap();
        };
        let (a, b, ()) = tokio::time::timeout(Duration::from_secs(10), async {
            tokio::join!(a, b, approve)
        })
        .await
        .unwrap();
        assert_eq!(a.unwrap(), json!({"value": 1}));
        assert_eq!(b.unwrap(), json!({"value": 2}));
        connection.关闭().await.unwrap();
    }

    #[tokio::test]
    #[ignore = "requires TWINNY_TEST_CODEX and an isolated TWINNY_TEST_CODEX_HOME"]
    async fn 官方应用服务加载带引号的_bash_hook() {
        let 程序 = std::env::var_os("TWINNY_TEST_CODEX").expect("test Codex binary");
        let 主目录 = std::env::var_os("TWINNY_TEST_CODEX_HOME").expect("isolated test home");
        let 主目录 = std::path::Path::new(&主目录);
        let 脚本 = 主目录.join("hook space 'quoted'.ps1");
        let 路径 = 脚本.to_str().expect("UTF-8 test path");
        let 命令 = if cfg!(windows) {
            format!("& '{}'", 路径.replace('\'', "''"))
        } else {
            format!("'{}'", 路径.replace('\'', "'\\''"))
        };
        let mut 进程 =
            AppServerProcess::启动并配置_bash_钩子(程序, 主目录, Some(主目录), Some(&命令))
                .await
                .unwrap();
        tokio::time::timeout(Duration::from_secs(30), 进程.initialize(
            1,
            json!({"clientInfo":{"name":"twinny-smoke","version":"0.1.0"},"capabilities":{"experimentalApi":true}}),
        )).await.unwrap().unwrap();
        let 响应 = tokio::time::timeout(
            Duration::from_secs(30),
            进程.request(2, "hooks/list", json!({"cwds":[主目录.to_str().unwrap()]})),
        )
        .await
        .unwrap()
        .unwrap();
        let 条目 = 响应["result"]["data"].as_array().expect("hook list");
        let 匹配: Vec<_> = 条目
            .iter()
            .flat_map(|项| 项["hooks"].as_array().into_iter().flatten())
            .filter(|hook| {
                hook["command"] == 命令
                    && hook["matcher"] == "^Bash$"
                    && hook["source"] == "sessionFlags"
                    && hook["enabled"] == true
            })
            .collect();
        assert_eq!(匹配.len(), 1);
        assert!(匹配[0]["key"].as_str().is_some_and(|值| !值.is_empty()));
        assert!(
            匹配[0]["currentHash"]
                .as_str()
                .is_some_and(|值| !值.is_empty())
        );
        进程.terminate_and_wait().await.unwrap();
    }

    #[tokio::test]
    #[ignore = "requires TWINNY_TEST_CODEX and an isolated TWINNY_TEST_CODEX_HOME"]
    async fn 官方进程并发读取会话() {
        use crate::codex::connection::Codex连接;
        let binary = std::env::var_os("TWINNY_TEST_CODEX").expect("test Codex binary");
        let home = std::env::var_os("TWINNY_TEST_CODEX_HOME").expect("isolated test home");
        let mut process = AppServerProcess::spawn(binary, &home, Some(std::path::Path::new(&home)))
            .await
            .unwrap();
        process
            .initialize(
                99,
                json!({"clientInfo":{"name":"twinny-smoke","version":"0.1.0"},"capabilities":null}),
            )
            .await
            .unwrap();
        let (connection, mut events) = Codex连接::启动(process);
        let consumer = tokio::spawn(async move { while events.recv().await.is_some() {} });
        let (first, second) = tokio::time::timeout(Duration::from_secs(30), async {
            tokio::join!(
                connection.请求("thread/list", json!({"limit":1})),
                connection.请求("thread/list", json!({"limit":1}))
            )
        })
        .await
        .unwrap();
        assert!(first.unwrap().get("data").is_some());
        assert!(second.unwrap().get("data").is_some());
        let started = tokio::time::timeout(
            Duration::from_secs(30),
            connection.请求(
                "thread/start",
                json!({"cwd": std::path::Path::new(&home).to_str().expect("UTF-8 test home"), "approvalPolicy": "never"}),
            ),
        )
        .await
        .unwrap()
        .unwrap();
        let thread_id = started
            .pointer("/thread/id")
            .and_then(Value::as_str)
            .expect("official thread id");
        let read = tokio::time::timeout(
            Duration::from_secs(30),
            connection.请求(
                "thread/read",
                json!({"threadId": thread_id, "includeTurns": false}),
            ),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            read.pointer("/thread/id").and_then(Value::as_str),
            Some(thread_id)
        );
        tokio::time::timeout(
            Duration::from_secs(30),
            connection.请求("thread/archive", json!({"threadId": thread_id})),
        )
        .await
        .unwrap()
        .unwrap();
        connection.关闭().await.unwrap();
        consumer.await.unwrap();
    }

    #[tokio::test]
    #[ignore = "requires explicitly configured IKunCode test home and a real model request"]
    async fn 官方会话真实模型轮次及重启恢复() {
        use crate::codex::connection::Codex连接;
        use crate::codex::thread::Codex会话;
        let binary = std::env::var_os("TWINNY_TEST_CODEX").expect("test Codex binary");
        let home = std::env::var_os("TWINNY_TEST_LIVE_HOME").expect("configured IKunCode home");
        let cwd = std::env::temp_dir();
        let mut process = AppServerProcess::spawn(&binary, &cwd, Some(std::path::Path::new(&home)))
            .await
            .unwrap();
        process.initialize(99, json!({"clientInfo":{"name":"twinny-live-smoke","version":"0.1.0"},"capabilities":null})).await.unwrap();
        let (connection, mut events) = Codex连接::启动(process);
        let (send, mut receive) = tokio::sync::mpsc::unbounded_channel();
        let consumer = tokio::spawn(async move {
            while let Some(event) = events.recv().await {
                if send.send(event).is_err() {
                    break;
                }
            }
        });
        let (会话, started) = Codex会话::新建(connection.clone(), json!({"cwd": cwd.to_str().unwrap(), "model": "gpt-6.1-terra", "modelProvider": "custom", "approvalPolicy": "never", "sandbox": "read-only"}).as_object().unwrap().clone()).await.unwrap();
        assert_eq!(started["model"], "gpt-6.1-terra");
        assert_eq!(started["modelProvider"], "custom");
        assert_eq!(started["reasoningEffort"], "high");
        let thread_id = 会话.标识().to_owned();
        let turn = 会话.开始轮次(json!({"effort":"high","input":[{"type":"text","text":"Reply exactly TWINNY_OK and do not use tools.","text_elements":[]}]}).as_object().unwrap().clone()).await.unwrap();
        let turn_id = turn.pointer("/turn/id").and_then(Value::as_str).unwrap();
        let mut output = String::new();
        let status = tokio::time::timeout(Duration::from_secs(90), async {
            while let Some(event) = receive.recv().await {
                if let AppServerEvent::Notification(message) = event {
                    if message["params"]["threadId"] != thread_id.as_str() {
                        continue;
                    }
                    if message["method"] == "item/agentMessage/delta"
                        && let Some(delta) = message["params"]["delta"].as_str()
                    {
                        output.push_str(delta);
                    }
                    if message["method"] == "turn/completed"
                        && message["params"]["turn"]["id"] == turn_id
                    {
                        return message["params"]["turn"]["status"].clone();
                    }
                }
            }
            panic!("event stream ended before turn completion");
        })
        .await
        .expect("live turn timed out");
        assert_eq!(status, "completed");
        assert!(
            output.contains("TWINNY_OK"),
            "expected streamed model response"
        );
        connection.关闭().await.unwrap();
        consumer.await.unwrap();

        let mut process = AppServerProcess::spawn(&binary, &cwd, Some(std::path::Path::new(&home)))
            .await
            .unwrap();
        process.initialize(99, json!({"clientInfo":{"name":"twinny-live-smoke","version":"0.1.0"},"capabilities":null})).await.unwrap();
        let (connection, mut events) = Codex连接::启动(process);
        let consumer = tokio::spawn(async move { while events.recv().await.is_some() {} });
        let (恢复会话, _) = Codex会话::恢复(connection.clone(), &thread_id, Default::default())
            .await
            .unwrap();
        let 恢复记录 = 恢复会话
            .读取(json!({"includeTurns":true}).as_object().unwrap().clone())
            .await
            .unwrap();
        assert_eq!(
            恢复记录.pointer("/thread/id").and_then(Value::as_str),
            Some(thread_id.as_str())
        );
        assert!(
            恢复记录
                .pointer("/thread/turns")
                .and_then(Value::as_array)
                .is_some_and(|轮次| 轮次.iter().any(|轮次| 轮次["id"] == turn_id))
        );
        connection
            .请求("thread/archive", json!({"threadId":thread_id}))
            .await
            .unwrap();
        connection.关闭().await.unwrap();
        consumer.await.unwrap();
    }

    #[tokio::test]
    async fn initialize_sends_initialized_only_after_successful_response() {
        let mut process = test_app_server_with_unix_shell(
            "sh",
            r#"
Add-Type -TypeDefinition @"
using System;
using System.Threading.Tasks;
public static class TwinnyStdinReader { public static Task<string> ReadLineAsync() => Task.Run(() => Console.In.ReadLine()); }
"@
$初始化请求 = [Console]::In.ReadLine() | ConvertFrom-Json
if ($初始化请求.method -ne 'initialize') { exit 2 }
if ($初始化请求.params.clientInfo.name -ne 'twinny-test' -or $初始化请求.params.clientInfo.title -ne 'Twinny Test' -or $初始化请求.params.clientInfo.version -ne '0.1.0' -or $初始化请求.params.capabilities.experimentalApi -ne $true -or $null -ne $初始化请求.params.capabilities.optOutNotificationMethods) { exit 6 }
$pending = [TwinnyStdinReader]::ReadLineAsync()
if ($pending.Wait(100)) { exit 4 }
[Console]::Out.WriteLine('{"id":17,"result":{"userAgent":"codex-test"}}')
$通知 = $pending.GetAwaiter().GetResult() | ConvertFrom-Json
if ($通知.method -ne 'initialized' -or $null -ne $通知.id) { exit 3 }
[Console]::Out.WriteLine('{"method":"test/initialized"}')
Start-Sleep -Seconds 60
"#,
            r#"early_file=$(mktemp) || exit 5
reader=
trap 'if [ -n "$reader" ]; then kill "$reader" 2>/dev/null || :; fi; rm -f "$early_file"' 0
IFS= read -r initialize || exit 2
case "$initialize" in *'"method":"initialize"'*) ;; *) exit 2 ;; esac
case "$initialize" in *'"name":"twinny-test"'*) ;; *) exit 6 ;; esac
case "$initialize" in *'"title":"Twinny Test"'*) ;; *) exit 6 ;; esac
case "$initialize" in *'"version":"0.1.0"'*) ;; *) exit 6 ;; esac
case "$initialize" in *'"experimentalApi":true'*) ;; *) exit 6 ;; esac
case "$initialize" in *'"optOutNotificationMethods":null'*) ;; *) exit 6 ;; esac
exec 3<&0
(
  if IFS= read -r early <&3; then printf '%s\n' "$early" > "$early_file"; fi
) &
reader=$!
sleep 1
if [ -s "$early_file" ]; then exit 4; fi
printf '%s\n' '{"id":17,"result":{"userAgent":"codex-test"}}'
wait "$reader" || exit 3
reader=
IFS= read -r notification < "$early_file" || exit 3
[ "$notification" = '{"method":"initialized"}' ] || exit 3
printf '%s\n' '{"method":"test/initialized"}'
rm -f "$early_file"
exec sleep 60"#,
        )
        .await;

        let 初始化调用 = process.initialize(
            17,
            json!({
                "clientInfo": {"name": "twinny-test", "title": "Twinny Test", "version": "0.1.0"},
                "capabilities": {"experimentalApi": true, "optOutNotificationMethods": null}
            }),
        );
        let 初始化响应 = tokio::time::timeout(Duration::from_secs(20), 初始化调用)
            .await
            .expect("initialize handshake should not hang")
            .expect("Codex initialize handshake should succeed");

        assert_eq!(
            初始化响应,
            json!({ "id": 17, "result": { "userAgent": "codex-test" } })
        );
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(20), process.next_event())
                .await
                .expect("test server should acknowledge without hanging")
                .expect("test server should emit its acknowledgement"),
            AppServerEvent::Notification(json!({ "method": "test/initialized" }))
        );
        process
            .terminate_and_wait()
            .await
            .expect("test server should be cleaned up");
    }

    #[tokio::test]
    async fn initialize_error_does_not_send_initialized() {
        let mut process = initialize_error_server().await;
        let 初始化结果 = tokio::time::timeout(
            Duration::from_secs(20),
            process.initialize(17, json!({ "clientInfo": {}, "capabilities": null })),
        )
        .await
        .expect("initialize error response should not hang");

        assert!(matches!(初始化结果, Err(AppServerError::Remote { .. })));
        process
            .send(&json!({ "method": "test/probe" }))
            .await
            .expect("test probe should be sent after initialize returns");
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(20), process.next_event())
                .await
                .expect("server should acknowledge absence of an extra notification")
                .expect("server should emit an acknowledgement after stdin EOF"),
            AppServerEvent::Notification(json!({ "method": "test/no-initialized" }))
        );
        process
            .terminate_and_wait()
            .await
            .expect("test server should be cleaned up");
    }

    #[tokio::test]
    async fn 启动时保留参数路径环境和双向标准流() {
        let 目录 = std::env::temp_dir().join(format!(
            "twinny app server 测试 {} {}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&目录).unwrap();
        let 源码 = 目录.join("fake.rs");
        let 程序 = 目录.join(if cfg!(windows) {
            "fake codex.exe"
        } else {
            "fake codex"
        });
        std::fs::write(&源码, r####"
use std::io::{self, BufRead};
fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    assert_eq!(&args[..6], ["app-server", "--listen", "stdio://", "-c", "features.hooks=true", "-c"]);
    assert!(args[6].contains(r#"matcher="^Bash$""#));
    assert!(args[6].contains(r#"command="'path with spaces/it's' \"quoted\" & %SystemRoot%"#));
    assert!(args[6].contains("timeout=10"));
    let home = std::path::PathBuf::from(std::env::var_os("CODEX_HOME").unwrap());
    assert_eq!(std::fs::read_to_string(home.join("identity")).unwrap(), "child");
    assert_eq!(home, std::env::current_dir().unwrap().join("home 空格"));
    assert!(std::env::current_dir().unwrap().to_string_lossy().contains("twinny app server 测试"));
    assert!(std::env::var_os("NO_COLOR").is_some());
    eprintln!("fake stderr");
    let mut line = String::new();
    io::stdin().lock().read_line(&mut line).unwrap();
    assert!(line.contains("initialize"));
    println!(r#"{{"id":1,"result":{{"pid":{}}}}}"#, std::process::id());
    std::thread::sleep(std::time::Duration::from_secs(60));
}
"####).unwrap();
        let 编译 = std::process::Command::new("rustc")
            .arg(&源码)
            .arg("-o")
            .arg(&程序)
            .status()
            .unwrap();
        assert!(编译.success());
        let 主目录 = 目录.join("home 空格");
        std::fs::create_dir(&主目录).unwrap();
        std::fs::write(主目录.join("identity"), "child").unwrap();
        let mut 进程 = AppServerProcess::启动并配置_bash_钩子(
            &程序,
            &目录,
            Some(std::path::Path::new("home 空格")),
            Some("'path with spaces/it's' \"quoted\" & %SystemRoot%"),
        )
        .await
        .unwrap();
        let 结果 = tokio::time::timeout(
            Duration::from_secs(10),
            进程.request(1, "initialize", json!({})),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(结果["id"], 1);
        assert!(结果["result"]["pid"].as_u64().is_some());
        assert!(
            matches!(进程.next_event().await.unwrap(), AppServerEvent::Stderr(行) if 行 == "fake stderr")
        );
        进程.terminate_and_wait().await.unwrap();

        #[cfg(windows)]
        {
            let 脚本 = 目录.join("fake 'codex' with spaces.cmd");
            std::fs::write(&脚本, "@echo off\r\n\"%~dp0fake codex.exe\" %*\r\n").unwrap();
            let mut 进程 = AppServerProcess::启动并配置_bash_钩子(
                &脚本,
                &目录,
                Some(&主目录),
                Some("'path with spaces/it's' \"quoted\" & %SystemRoot%"),
            )
            .await
            .unwrap();
            let 根句柄 =
                twinny_win_process::DirectProcessHandle::open(进程.child.id().unwrap()).unwrap();
            let 响应 = tokio::time::timeout(
                Duration::from_secs(10),
                进程.request(1, "initialize", json!({})),
            )
            .await
            .unwrap()
            .unwrap();
            let 后代编号 = 响应["result"]["pid"].as_u64().unwrap() as u32;
            assert_ne!(进程.child.id().unwrap(), 后代编号);
            let 后代句柄 = twinny_win_process::DirectProcessHandle::open(后代编号).unwrap();
            assert!(
                matches!(进程.next_event().await.unwrap(), AppServerEvent::Stderr(行) if 行 == "fake stderr")
            );
            进程.terminate_and_wait().await.unwrap();
            assert!(根句柄.has_exited().unwrap());
            assert!(后代句柄.has_exited().unwrap());
        }
        std::fs::remove_dir_all(目录).unwrap();
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn 相对命令入口沿用_process_spec_的解析方式() {
        use crate::process::ProcessSpec;
        use tokio::io::AsyncBufReadExt;

        let 名称 = format!(
            "twinny relative cmd {} {}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        );
        let 根目录 = std::env::current_dir().unwrap().join(&名称);
        let 工作目录 = 根目录.join("工作目录 含空格");
        let 子目录 = 工作目录.join(&名称);
        std::fs::create_dir_all(&子目录).unwrap();
        for (位置, 来源) in [(&根目录, "parent"), (&子目录, "child")] {
            std::fs::write(
                位置.join("codex entry.cmd"),
                format!(
                    "@echo off\r\nset /p request=\r\necho {{\"id\":1,\"result\":{{\"source\":\"{来源}\"}}}}\r\nset /p hold=\r\n"
                ),
            )
            .unwrap();
        }
        let 相对程序 = std::path::Path::new(".")
            .join(&名称)
            .join("codex entry.cmd");
        let mut 基准 = ProcessSpec::new(&相对程序, &工作目录)
            .args(app_server_args())
            .spawn()
            .unwrap();
        let mut 基准输入 = 基准.take_stdin().unwrap();
        let mut 基准输出 = BufReader::new(基准.take_stdout().unwrap());
        基准输入.write_all(b"request\n").await.unwrap();
        let mut 基准行 = String::new();
        tokio::time::timeout(Duration::from_secs(10), 基准输出.read_line(&mut 基准行))
            .await
            .unwrap()
            .unwrap();
        let 基准结果: Value = serde_json::from_str(&基准行).unwrap();
        assert_eq!(基准结果["result"]["source"], "parent");
        基准.terminate_and_wait().await.unwrap();

        let mut 应用服务 = AppServerProcess::spawn(&相对程序, &工作目录, None)
            .await
            .unwrap();
        let 响应 = tokio::time::timeout(
            Duration::from_secs(10),
            应用服务.request(1, "initialize", json!({})),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(响应, 基准结果);
        应用服务.terminate_and_wait().await.unwrap();
        std::fs::remove_dir_all(根目录).unwrap();
    }

    #[test]
    fn launches_the_official_stdio_app_server_entrypoint() {
        assert_eq!(app_server_args(), ["app-server", "--listen", "stdio://"]);
    }

    #[test]
    fn does_not_consume_a_server_request_as_an_rpc_response_with_the_same_id() {
        assert!(!是否为指定请求消息(
            &json!({ "id": 17, "method": "item/tool/call", "params": {} }),
            17
        ));
        assert!(是否为指定请求消息(
            &json!({ "id": 17, "result": {} }),
            17
        ));
        assert!(响应信封有效(&json!({ "id": 17, "result": {} })));
        assert!(是否为指定请求消息(
            &json!({ "id": 17, "error": { "code": -1 } }),
            17
        ));
        assert!(响应信封有效(
            &json!({ "id": 17, "error": { "code": -1 } })
        ));
        assert!(是否为指定请求消息(&json!({ "id": 17 }), 17));
        assert!(!响应信封有效(&json!({ "id": 17 })));
        assert!(!响应信封有效(
            &json!({ "id": 17, "result": {}, "error": { "code": -1 } })
        ));
    }

    #[test]
    fn distinguishes_server_requests_from_notifications() {
        assert!(是否为服务端请求(
            &json!({ "id": 22, "method": "item/tool/call", "params": {} })
        ));
        assert!(!是否为服务端请求(
            &json!({ "method": "turn/started", "params": {} })
        ));
        assert!(matches!(
            classify_message(json!({ "id": 22, "method": "item/tool/call" })),
            AppServerEvent::ServerRequest(_)
        ));
        assert!(matches!(
            classify_message(json!({ "method": "turn/started" })),
            AppServerEvent::Notification(_)
        ));
        assert!(matches!(
            classify_message(json!({ "id": 22, "result": {} })),
            AppServerEvent::Response(_)
        ));
    }

    #[test]
    fn bounds_events_retained_while_waiting_for_an_rpc_response() {
        assert!(!event_queue_over_limit(0, 0, 1024));
        assert!(event_queue_over_limit(1024, 0, 1));
        assert!(event_queue_over_limit(0, 8 * 1024 * 1024, 1));
        assert!(event_queue_over_limit(0, usize::MAX, 1));
    }

    #[test]
    fn queued_events_are_drained_in_fifo_order_and_release_their_byte_budget() {
        let mut queued = VecDeque::from([
            StreamEvent {
                event: AppServerEvent::Notification(json!({"method":"first"})),
                encoded_bytes: 5,
            },
            StreamEvent {
                event: AppServerEvent::Notification(json!({"method":"second"})),
                encoded_bytes: 7,
            },
        ]);
        let mut queued_bytes = 12;

        assert_eq!(
            pop_queued_event(&mut queued, &mut queued_bytes),
            Some(AppServerEvent::Notification(json!({"method":"first"})))
        );
        assert_eq!(queued_bytes, 7);
        assert_eq!(
            pop_queued_event(&mut queued, &mut queued_bytes),
            Some(AppServerEvent::Notification(json!({"method":"second"})))
        );
        assert_eq!(queued_bytes, 0);
        assert!(queued.is_empty());
    }

    #[test]
    fn an_interrupted_server_response_marks_the_session_unusable() {
        let unusable = Arc::new(AtomicBool::new(false));
        drop(ResponseDeliveryGuard::new(Arc::clone(&unusable), None));
        assert!(unusable.load(Ordering::Acquire));
    }

    #[test]
    fn a_fully_written_server_response_keeps_the_session_usable() {
        let unusable = Arc::new(AtomicBool::new(false));
        let mut guard = ResponseDeliveryGuard::new(Arc::clone(&unusable), None);
        guard.complete();
        drop(guard);
        assert!(!unusable.load(Ordering::Acquire));
    }

    #[tokio::test]
    async fn bounded_line_reader_accepts_a_line_at_limit_and_rejects_longer_frames() {
        let input = b"abc\r\n12345\n";
        let mut reader = BufReader::new(&input[..]);
        let mut line = Vec::new();
        assert_eq!(
            read_limited_line(&mut reader, &mut line, 5).await.unwrap(),
            Some("abc".into())
        );
        assert!(matches!(
            read_limited_line(&mut reader, &mut line, 5).await,
            Err(LimitedLineError::TooLarge)
        ));
    }

    #[tokio::test]
    async fn cancelled_line_reads_preserve_bytes_consumed_before_the_next_stream_wakes() {
        let (mut 写入端, 读取端) = tokio::io::duplex(16);
        写入端.write_all(b"abc").await.unwrap();
        let mut 缓冲读取器 = BufReader::new(读取端);
        let mut line = Vec::new();
        {
            let mut read = Box::pin(read_limited_line(&mut 缓冲读取器, &mut line, 16));
            tokio::select! {
                result = &mut read => panic!("incomplete line unexpectedly completed: {result:?}"),
                _ = tokio::task::yield_now() => {}
            }
        }
        assert_eq!(line, b"abc");
        写入端.write_all(b"def\n").await.unwrap();
        assert_eq!(
            read_limited_line(&mut 缓冲读取器, &mut line, 16)
                .await
                .unwrap(),
            Some("abcdef".into())
        );
    }

    #[tokio::test]
    async fn malformed_rpc_responses_terminate_the_app_server_process() {
        let mut process = malformed_response_server().await;
        let response = process.request(17, "test/request", json!({})).await;
        assert!(
            matches!(
                &response,
                Err(AppServerError::响应信封无效 {
                    请求编号: 17,
                    终止错误: None
                })
            ),
            "unexpected RPC result: {response:?}"
        );
        assert!(process.try_wait().await.unwrap().is_some());

        let mut process = malformed_response_server().await;
        assert!(matches!(
            process
                .request_with_event_handler(17, "test/request", json!({}), |_| Ok(None))
                .await,
            Err(AppServerError::响应信封无效 {
                请求编号: 17,
                终止错误: None
            })
        ));
        assert!(process.try_wait().await.unwrap().is_some());
    }

    #[tokio::test]
    async fn remote_rpc_errors_preserve_the_codex_error_object() {
        let expected = json!({ "code": -32000, "message": "denied" });

        let mut process = remote_error_server().await;
        let response = process.request(17, "test/request", json!({})).await;
        assert!(matches!(
            &response,
            Err(AppServerError::Remote { 错误 }) if 错误 == &expected
        ));
        assert!(!format!("{:?}", response.as_ref().unwrap_err()).contains("denied"));
        assert!(!response.unwrap_err().to_string().contains("denied"));
        process.terminate_and_wait().await.unwrap();

        let mut process = remote_error_server().await;
        let response = process
            .request_with_event_handler(17, "test/request", json!({}), |_| Ok(None))
            .await;
        assert!(matches!(
            &response,
            Err(AppServerError::Remote { 错误 }) if 错误 == &expected
        ));
        assert!(!format!("{:?}", response.as_ref().unwrap_err()).contains("denied"));
        assert!(!response.unwrap_err().to_string().contains("denied"));
        process.terminate_and_wait().await.unwrap();
    }

    #[tokio::test]
    async fn same_id_server_request_is_answered_before_its_rpc_response() {
        let mut process = same_id_server_request_server().await;
        let mut observed_requests = 0;
        let response = process
            .request_with_event_handler(17, "test/request", json!({}), |event| match event {
                AppServerEvent::ServerRequest(request) => {
                    observed_requests += 1;
                    assert_eq!(request["id"], 17);
                    Ok(Some(json!({ "accepted": true })))
                }
                other => panic!("unexpected event: {other:?}"),
            })
            .await
            .unwrap();
        assert_eq!(observed_requests, 1);
        assert_eq!(response["result"]["ok"], true);
        process.terminate_and_wait().await.unwrap();
    }

    #[tokio::test]
    async fn string_id_server_request_is_replied_with_the_original_identifier() {
        let mut process = string_id_server_request_server().await;
        let response = process
            .request_with_event_handler(17, "test/request", json!({}), |event| match event {
                AppServerEvent::ServerRequest(request) => {
                    assert_eq!(request["id"], "approval-7");
                    Ok(Some(json!({ "accepted": true })))
                }
                other => panic!("unexpected event: {other:?}"),
            })
            .await
            .unwrap();
        assert_eq!(response["result"]["ok"], true);
        process.terminate_and_wait().await.unwrap();
    }

    #[tokio::test]
    async fn unanswered_server_request_fails_and_terminates_the_session() {
        let mut process = unanswered_server_request_server().await;
        let response = process
            .request_with_event_handler(17, "test/request", json!({}), |_| Ok(None))
            .await;
        assert!(matches!(
            response,
            Err(AppServerError::EventHandler { source, .. })
                if matches!(*source, AppServerError::UnansweredServerRequest)
        ));
        assert!(process.try_wait().await.unwrap().is_some());
    }

    #[tokio::test]
    async fn app_server_exit_terminates_descendants_and_unblocks_rpc() {
        let mut process = test_app_server(
            r#"$child = Start-Process -FilePath "$PSHOME\pwsh.exe" -ArgumentList @('-NoProfile','-NonInteractive','-Command','Start-Sleep -Seconds 60') -PassThru -NoNewWindow; $null = [Console]::In.ReadLine(); exit 0"#,
            r#"sleep 60 & IFS= read -r request; exit 0"#,
        )
        .await;
        let response = tokio::time::timeout(
            Duration::from_secs(5),
            process.request(17, "test/request", json!({})),
        )
        .await
        .expect("RPC should end when the App Server exits");
        assert!(matches!(
            response,
            Err(AppServerError::ProcessExited(Some(0)))
        ));
        assert!(process.try_wait().await.unwrap().is_some());
    }

    #[tokio::test]
    async fn exit_event_alone_terminates_descendants_without_polling() {
        let mut process = test_app_server(
            r#"$child = Start-Process -FilePath "$PSHOME\pwsh.exe" -ArgumentList @('-NoProfile','-NonInteractive','-Command','Start-Sleep -Seconds 60') -PassThru -NoNewWindow; [Console]::Out.WriteLine('{"method":"test/descendant"}'); exit 23"#,
            r#"sleep 60 & printf '{"method":"test/descendant"}\n'; exit 23"#,
        )
        .await;
        assert!(matches!(
            process.next_event().await.unwrap(),
            AppServerEvent::Notification(message) if message["method"] == "test/descendant"
        ));

        let status = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let AppServerEvent::Exited(status) = process.next_event().await? {
                    break Ok::<_, AppServerError>(status);
                }
            }
        })
        .await
        .expect("consuming the exit event should terminate descendants")
        .unwrap();
        assert_eq!(status.code(), Some(23));
        assert_eq!(process.cleanup_error(), None);
        let mut remaining = Vec::new();
        tokio::time::timeout(
            Duration::from_secs(5),
            process.stdout.read_to_end(&mut remaining),
        )
        .await
        .expect("descendant kept App Server stdout open after root exit")
        .unwrap();
        assert!(remaining.is_empty());
    }

    #[tokio::test]
    async fn delivers_a_complete_response_that_was_written_before_root_exit() {
        let mut process = test_app_server(
            r#"$hold = Start-Process -FilePath "$PSHOME\pwsh.exe" -ArgumentList @('-NoProfile','-NonInteractive','-Command','Start-Sleep -Seconds 60') -PassThru -NoNewWindow; $null = [Console]::In.ReadLine(); [Console]::Out.WriteLine('{"id":17,"result":{"ok":true}}'); exit 0"#,
            r#"sleep 60 & IFS= read -r request; printf '{"id":17,"result":{"ok":true}}\n'; exit 0"#,
        )
        .await;
        let response = tokio::time::timeout(
            Duration::from_secs(5),
            process.request(17, "test/request", json!({})),
        )
        .await
        .expect("complete response should be delivered even when the root exits")
        .expect("the already-written response should remain valid");
        assert_eq!(response["result"]["ok"], true);
        process.terminate_and_wait().await.unwrap();
    }

    #[tokio::test]
    async fn root_exit_during_a_blocked_rpc_write_terminates_descendants() {
        let mut process = test_app_server(
            r#"$hold = Start-Process -FilePath "$PSHOME\pwsh.exe" -ArgumentList @('-NoProfile','-NonInteractive','-Command','Start-Sleep -Seconds 60') -PassThru -NoNewWindow; exit 0"#,
            "sleep 60 & exit 0",
        )
        .await;
        let result = tokio::time::timeout(
            Duration::from_secs(5),
            process.request(
                17,
                "test/request",
                json!({ "payload": "x".repeat(1024 * 1024) }),
            ),
        )
        .await
        .expect("RPC write should stop when the root process exits");
        assert!(
            matches!(
                result,
                Err(AppServerError::ProcessExited(_)) | Err(AppServerError::Io(_))
            ),
            "unexpected RPC result after root exit: {result:?}"
        );
        assert!(
            tokio::time::timeout(Duration::from_secs(5), process.child.wait_root())
                .await
                .is_ok(),
            "root process was not reaped after the blocked write"
        );
    }

    #[tokio::test]
    async fn events_during_a_partial_request_write_do_not_restart_the_jsonl_frame() {
        let mut process = test_app_server(
            r#"$stream = [Console]::OpenStandardInput(); $buffer = New-Object byte[] 4096; $read = 0; while ($read -lt $buffer.Length) { $count = $stream.Read($buffer, $read, $buffer.Length - $read); if ($count -eq 0) { exit 2 }; $read += $count }; [Console]::Out.WriteLine('{"method":"test/notice","params":{"ok":true}}'); [Console]::Out.Flush(); $first = $true; while (($byte = $stream.ReadByte()) -ge 0 -and $byte -ne 10) { if ($first -and $byte -ne 120) { exit 3 }; $first = $false }; [Console]::Out.WriteLine('{"id":17,"result":{"ok":true}}'); while ($stream.ReadByte() -ge 0) {}"#,
            r#"dd bs=4096 count=1 of=/dev/null 2>/dev/null; printf '{"method":"test/notice","params":{"ok":true}}\n'; IFS= read -r rest; case "$rest" in x*) printf '{"id":17,"result":{"ok":true}}\n'; while IFS= read -r rest; do :; done ;; *) exit 3 ;; esac"#,
        )
        .await;
        let mut observed = 0;
        let response = tokio::time::timeout(
            Duration::from_secs(10),
            process.request_with_event_handler(
                17,
                "test/request",
                json!({ "payload": "x".repeat(1024 * 1024) }),
                |event| {
                    if matches!(event, AppServerEvent::Notification(_)) {
                        observed += 1;
                    }
                    Ok(None)
                },
            ),
        )
        .await
        .expect("partial request write should complete")
        .expect("queued App Server response should be returned");
        assert_eq!(
            observed, 1,
            "the notification read during send must reach the callback"
        );
        assert_eq!(response["result"]["ok"], true);
        process.terminate_and_wait().await.unwrap();
    }

    #[tokio::test]
    async fn plain_rpc_rejects_a_server_request_received_during_its_write() {
        let mut process = test_app_server(
            r#"$stream = [Console]::OpenStandardInput(); $buffer = New-Object byte[] 4096; $read = 0; while ($read -lt $buffer.Length) { $count = $stream.Read($buffer, $read, $buffer.Length - $read); if ($count -eq 0) { exit 2 }; $read += $count }; [Console]::Out.WriteLine('{"id":"approval","method":"test/approval"}'); [Console]::Out.Flush(); while (($byte = $stream.ReadByte()) -ge 0 -and $byte -ne 10) {}; Start-Sleep -Milliseconds 1000"#,
            r#"dd bs=4096 count=1 of=/dev/null 2>/dev/null; printf '{"id":"approval","method":"test/approval"}\n'; IFS= read -r rest; sleep 1"#,
        )
        .await;
        let result = tokio::time::timeout(
            Duration::from_secs(10),
            process.request(
                17,
                "test/request",
                json!({ "payload": "x".repeat(1024 * 1024) }),
            ),
        )
        .await
        .expect("plain RPC should finish when its write completes");
        assert!(matches!(
            result,
            Err(AppServerError::服务端请求缺少处理器 { .. })
        ));
        assert!(process.try_wait().await.unwrap().is_some());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn stdout_eof_during_a_blocked_rpc_write_terminates_the_session() {
        let mut process = test_app_server(
            "[Console]::Out.Close(); Start-Sleep -Seconds 60",
            "exec 1>&-; sleep 60",
        )
        .await;
        let result = tokio::time::timeout(
            Duration::from_secs(5),
            process.request(
                17,
                "test/request",
                json!({ "payload": "x".repeat(1024 * 1024) }),
            ),
        )
        .await
        .expect("RPC write should stop when stdout closes");
        assert!(matches!(result, Err(AppServerError::StdoutClosed { .. })));
        assert!(process.try_wait().await.unwrap().is_some());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn closed_streams_do_not_wait_forever_for_a_descendant() {
        let mut process = test_app_server("", "sleep 60 >/dev/null 2>&1 </dev/null & exit 0").await;
        let result = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if matches!(process.next_event().await?, AppServerEvent::Exited(_)) {
                    return Ok::<_, AppServerError>(());
                }
            }
        })
        .await
        .expect("root exit should be detected after both streams close");
        result.unwrap();
        assert!(process.try_wait().await.unwrap().is_some());
    }

    #[tokio::test]
    async fn notification_handler_cannot_write_a_json_rpc_response() {
        let mut process = notification_server().await;
        let response = process
            .request_with_event_handler(17, "test/request", json!({}), |event| match event {
                AppServerEvent::Notification(message) => {
                    assert_eq!(message["method"], "turn/started");
                    Ok(Some(json!({ "should_not_be_sent": true })))
                }
                other => panic!("unexpected event: {other:?}"),
            })
            .await;
        assert!(matches!(
            response,
            Err(AppServerError::EventHandler { source, .. })
                if matches!(*source, AppServerError::InvalidEventResponse)
        ));
        assert!(process.try_wait().await.unwrap().is_some());
    }

    #[tokio::test]
    async fn cancelling_an_in_flight_rpc_makes_the_session_unusable() {
        let mut process = test_app_server(
            "$null = [Console]::In.ReadLine(); Start-Sleep -Seconds 60",
            "IFS= read -r request; exec sleep 60",
        )
        .await;
        let cancelled = tokio::time::timeout(
            Duration::from_secs(2),
            process.request(17, "test/request", json!({})),
        )
        .await;
        assert!(
            cancelled.is_err(),
            "RPC unexpectedly completed: {cancelled:?}"
        );
        let next = tokio::time::timeout(
            Duration::from_secs(2),
            process.request(18, "test/request", json!({})),
        )
        .await;
        assert!(matches!(next, Ok(Err(AppServerError::SessionUnusable))));
        assert!(
            tokio::time::timeout(Duration::from_secs(2), async {
                loop {
                    if process.try_wait().await.unwrap().is_some() {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .is_ok(),
            "cancelled RPC left its process tree running"
        );
        process.terminate_and_wait().await.unwrap();

        let mut process = test_app_server(
            "$null = [Console]::In.ReadLine(); Start-Sleep -Seconds 60",
            "IFS= read -r request; exec sleep 60",
        )
        .await;
        let cancelled = tokio::time::timeout(
            Duration::from_secs(2),
            process.request_with_event_handler(17, "test/request", json!({}), |_| Ok(None)),
        )
        .await;
        assert!(
            cancelled.is_err(),
            "RPC unexpectedly completed: {cancelled:?}"
        );
        let next = tokio::time::timeout(
            Duration::from_secs(2),
            process.request_with_event_handler(18, "test/request", json!({}), |_| Ok(None)),
        )
        .await;
        assert!(matches!(next, Ok(Err(AppServerError::SessionUnusable))));
        assert!(
            tokio::time::timeout(Duration::from_secs(2), async {
                loop {
                    if process.try_wait().await.unwrap().is_some() {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .is_ok(),
            "cancelled RPC left its process tree running"
        );
        process.terminate_and_wait().await.unwrap();
    }
}
