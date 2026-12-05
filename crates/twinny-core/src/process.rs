use std::ffi::OsString;
use std::io;
#[cfg(windows)]
use std::os::windows::io::AsHandle;
use std::path::{Path, PathBuf};
use std::process::{ExitStatus, Stdio};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};
use thiserror::Error;
#[cfg(not(windows))]
use tokio::process::Child;
use tokio::process::{ChildStderr, ChildStdin, ChildStdout, Command};

#[cfg(unix)]
use nix::{
    sys::signal::{Signal, kill},
    unistd::Pid,
};

#[cfg(windows)]
use process_wrap::tokio::{
    ChildWrapper, CommandWrap, CreationFlags, JobObject, JobObjectChild, JobObjectHandle,
    KillOnDrop,
};
#[cfg(any(unix, windows))]
use std::time::Duration;
#[cfg(windows)]
use std::time::Instant;
#[cfg(windows)]
use twinny_win_process::{DirectProcessHandle, job_is_empty, terminate_job_processes};
#[cfg(windows)]
type WrappedChild = Box<dyn ChildWrapper>;
#[cfg(not(windows))]
type WrappedChild = Child;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ShellFlavor {
    PowerShell,
    Cmd,
    GitBash,
    Posix,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ShellCommand {
    executable: PathBuf,
    flavor: ShellFlavor,
}

impl ShellCommand {
    pub fn new(executable: impl Into<PathBuf>, flavor: ShellFlavor) -> Self {
        Self {
            executable: executable.into(),
            flavor,
        }
    }

    pub async fn spawn(
        &self,
        script: &str,
        working_directory: impl AsRef<Path>,
    ) -> Result<ManagedProcess, ProcessError> {
        self.spawn_with_env(
            script,
            working_directory,
            std::iter::empty::<(OsString, OsString)>(),
        )
        .await
    }

    pub async fn spawn_with_env<I, K, V>(
        &self,
        script: &str,
        working_directory: impl AsRef<Path>,
        environment: I,
    ) -> Result<ManagedProcess, ProcessError>
    where
        I: IntoIterator<Item = (K, V)>,
        K: Into<OsString>,
        V: Into<OsString>,
    {
        let mut command = Command::new(&self.executable);
        command
            .current_dir(working_directory)
            .envs(
                environment
                    .into_iter()
                    .map(|(key, value)| (key.into(), value.into())),
            )
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());

        #[cfg(windows)]
        if self.flavor == ShellFlavor::Cmd {
            use std::os::windows::process::CommandExt;

            command.args(["/D", "/S"]);
            command.as_std_mut().raw_arg(format!("/C \"{script}\""));
        } else {
            command.args(self.arguments(script));
        }
        #[cfg(not(windows))]
        command.args(self.arguments(script));

        ManagedProcess::spawn(command).map_err(ProcessError::Io)
    }

    fn arguments(&self, script: &str) -> Vec<OsString> {
        let arguments: &[&str] = match self.flavor {
            ShellFlavor::PowerShell => &["-NoLogo", "-NoProfile", "-NonInteractive", "-Command"],
            ShellFlavor::Cmd => &["/D", "/S", "/C"],
            ShellFlavor::GitBash => &["--noprofile", "--norc", "-c"],
            ShellFlavor::Posix => &["-lc"],
        };
        arguments
            .iter()
            .map(OsString::from)
            .chain(std::iter::once(OsString::from(script)))
            .collect()
    }
}

/// A process invocation with each native argument and environment entry kept separate.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ProcessSpec {
    executable: PathBuf,
    arguments: Vec<OsString>,
    working_directory: PathBuf,
    environment: Vec<(OsString, OsString)>,
}

impl ProcessSpec {
    pub fn new(executable: impl Into<PathBuf>, working_directory: impl Into<PathBuf>) -> Self {
        Self {
            executable: executable.into(),
            arguments: Vec::new(),
            working_directory: working_directory.into(),
            environment: Vec::new(),
        }
    }

    pub fn arg(mut self, argument: impl Into<OsString>) -> Self {
        self.arguments.push(argument.into());
        self
    }

    pub fn args<I, S>(mut self, arguments: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<OsString>,
    {
        self.arguments.extend(arguments.into_iter().map(Into::into));
        self
    }

    pub fn env(mut self, key: impl Into<OsString>, value: impl Into<OsString>) -> Self {
        self.environment.push((key.into(), value.into()));
        self
    }

    pub fn spawn(self) -> Result<ManagedProcess, ProcessError> {
        let mut command = Command::new(self.executable);
        command
            .args(self.arguments)
            .current_dir(self.working_directory)
            .envs(self.environment)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        ManagedProcess::spawn(command).map_err(ProcessError::Io)
    }
}

#[derive(Debug, Error)]
pub enum ProcessError {
    #[error("failed to manage child process: {0}")]
    Io(#[from] io::Error),
    #[error("failed to terminate child process tree: {0}")]
    ProcessTreeTermination(String),
    #[error(transparent)]
    Poll(#[from] ProcessWaitError),
}

#[derive(Debug, Error)]
pub enum ProcessWaitError {
    #[error("failed to poll child process: {0}")]
    Io(#[from] io::Error),
    #[error("root process exited with {status:?}, but descendant cleanup failed: {cleanup_error}")]
    Cleanup {
        status: ExitStatus,
        cleanup_error: String,
    },
}

impl ProcessWaitError {
    pub fn root_exit_status(&self) -> Option<ExitStatus> {
        match self {
            Self::Io(_) => None,
            Self::Cleanup { status, .. } => Some(*status),
        }
    }
}

/// Owns a process and the platform-native boundary used to stop all of its descendants.
pub struct ManagedProcess {
    child: WrappedChild,
    process_id: Option<u32>,
    cleanup_error: Arc<Mutex<Option<String>>>,
    进程树终止已确认: Arc<AtomicBool>,
    #[cfg(windows)]
    清理回退已排队: Arc<AtomicBool>,
    #[cfg(windows)]
    job_handle: JobObjectHandle,
    #[cfg(windows)]
    direct_process_handle: Option<DirectProcessHandle>,
}

#[derive(Clone)]
pub(crate) struct ProcessTreeTerminationHandle {
    process_id: Option<u32>,
    #[cfg(windows)]
    job_handle: Option<JobObjectHandle>,
    #[cfg(windows)]
    direct_process_handle: Option<DirectProcessHandle>,
    cleanup_error: Arc<Mutex<Option<String>>>,
    进程树终止已确认: Arc<AtomicBool>,
    #[cfg(windows)]
    清理回退已排队: Arc<AtomicBool>,
}

impl ProcessTreeTerminationHandle {
    #[cfg(test)]
    pub(crate) fn from_process_id(process_id: Option<u32>) -> Self {
        Self {
            process_id,
            #[cfg(windows)]
            job_handle: None,
            #[cfg(windows)]
            direct_process_handle: None,
            cleanup_error: Arc::new(Mutex::new(None)),
            进程树终止已确认: Arc::new(AtomicBool::new(false)),
            #[cfg(windows)]
            清理回退已排队: Arc::new(AtomicBool::new(false)),
        }
    }

    pub(crate) fn terminate(&self) -> io::Result<()> {
        #[cfg(windows)]
        {
            let result = self
                .job_handle
                .as_ref()
                .ok_or_else(|| {
                    io::Error::other("managed process has no Windows Job Object handle")
                })?
                .terminate(1)
                .map_err(io::Error::other);
            if result.is_ok() {
                self.进程树终止已确认.store(true, Ordering::Release);
                self.clear_cleanup_error();
            }
            result
        }

        #[cfg(unix)]
        {
            let result = terminate_process_tree(self.process_id);
            if result.is_ok() {
                self.进程树终止已确认.store(true, Ordering::Release);
            }
            result
        }

        #[cfg(not(any(unix, windows)))]
        {
            Ok(())
        }
    }

    #[cfg(windows)]
    pub(crate) fn schedule_fallback(&self, job_error: String) -> io::Result<()> {
        if self
            .清理回退已排队
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Ok(());
        }
        let process_tree = self.clone();
        let result = std::thread::Builder::new()
            .name("twinny-process-tree-cleanup".to_owned())
            .spawn(move || {
                let taskkill_result = match (
                    &process_tree.direct_process_handle,
                    &process_tree.job_handle,
                ) {
                    (Some(root_process), Some(job)) => match root_process.has_exited() {
                        Ok(true) => Err(io::Error::other(
                            "root process exited; skipping PID-based taskkill",
                        )),
                        Ok(false) => match root_process.is_in_job(job.as_handle()) {
                            Ok(true) => 同步清理_windows_子进程树(process_tree.process_id),
                            Ok(false) => Err(io::Error::other(
                                "root process is no longer in its managed Job Object; skipping PID-based taskkill",
                            )),
                            Err(error) => Err(io::Error::other(format!(
                                "could not verify root process identity; skipping PID-based taskkill: {error}"
                            ))),
                        },
                        Err(error) => Err(io::Error::other(format!(
                            "could not verify root process state; skipping PID-based taskkill: {error}"
                        ))),
                    },
                    _ => Err(io::Error::other(
                        "root process identity is unavailable; skipping PID-based taskkill",
                    )),
                };
                let taskkill_summary = match taskkill_result {
                    Ok(()) => "taskkill succeeded".to_owned(),
                    Err(error) => format!("taskkill tree cleanup failed: {error}"),
                };
                let job_cleanup = process_tree
                    .job_handle
                    .as_ref()
                    .ok_or_else(|| {
                        io::Error::other("managed process has no Windows Job Object handle")
                    })
                    .and_then(|job| {
                        terminate_job_processes(job.as_handle(), Duration::from_secs(10))
                    });
                match job_cleanup {
                    Ok(()) => {
                        process_tree
                            .进程树终止已确认
                            .store(true, Ordering::Release);
                        process_tree.clear_cleanup_error();
                    }
                    Err(job_cleanup_error) => match process_tree.terminate_direct_child() {
                        Ok(()) => process_tree.record_cleanup_error(format!(
                            "{job_error}; {taskkill_summary}; Job Object descendant cleanup failed: {job_cleanup_error}; direct child was terminated and reaped but descendants were not confirmed"
                        )),
                        Err(root_error) => process_tree.record_cleanup_error(format!(
                            "{job_error}; {taskkill_summary}; Job Object descendant cleanup failed: {job_cleanup_error}; direct child cleanup failed: {root_error}"
                        )),
                    },
                }
            })
            .map(|_| ());
        if result.is_err() {
            self.清理回退已排队.store(false, Ordering::Release);
        }
        result
    }

    pub(crate) fn terminate_or_schedule_fallback(&self) {
        if let Err(error) = self.terminate() {
            #[cfg(windows)]
            if let Err(schedule_error) = self.schedule_fallback(error.to_string()) {
                self.record_cleanup_error(format!(
                    "{error}; scheduling process cleanup failed: {schedule_error}"
                ));
            }
            #[cfg(not(windows))]
            self.record_cleanup_error(error.to_string());
        }
    }

    fn record_cleanup_error(&self, error: String) {
        if let Ok(mut cleanup_error) = self.cleanup_error.lock() {
            *cleanup_error = Some(error);
        }
    }

    #[cfg(windows)]
    fn clear_cleanup_error(&self) {
        if let Ok(mut cleanup_error) = self.cleanup_error.lock() {
            *cleanup_error = None;
        }
    }

    #[cfg(windows)]
    fn terminate_direct_child(&self) -> io::Result<()> {
        match &self.direct_process_handle {
            Some(handle) => handle.terminate_and_wait(Duration::from_secs(10)),
            None => Err(io::Error::other(
                "verified direct process handle is unavailable; refusing PID-only cleanup",
            )),
        }
    }

    #[cfg(windows)]
    #[cfg(test)]
    fn cleanup_after_injected_tree_failure(
        &self,
        job_error: &str,
        taskkill_error: io::Error,
    ) -> io::Result<()> {
        match self.terminate_direct_child() {
            Ok(()) => Err(io::Error::other(format!(
                "{job_error}; taskkill tree cleanup failed: {taskkill_error}; direct child was terminated and reaped but descendants were not confirmed"
            ))),
            Err(root_error) => Err(io::Error::other(format!(
                "{job_error}; taskkill tree cleanup failed: {taskkill_error}; direct child cleanup failed: {root_error}"
            ))),
        }
    }
}

impl ManagedProcess {
    pub(crate) fn spawn(command: Command) -> io::Result<Self> {
        #[cfg(windows)]
        {
            use windows_sys::Win32::System::Threading::CREATE_NO_WINDOW;

            let mut command = CommandWrap::from(command);
            command
                .wrap(CreationFlags(CREATE_NO_WINDOW))
                .wrap(KillOnDrop)
                .wrap(JobObject);
            let child = command.spawn()?;
            let process_id = child
                .id()
                .ok_or_else(|| io::Error::other("managed Windows process has no process ID"))?;
            let job_handle = job_object_handle(&child).ok_or_else(|| {
                io::Error::other("managed Windows process was not assigned to a Job Object")
            })?;
            let direct_process_handle = match DirectProcessHandle::open(process_id) {
                Ok(handle) => handle,
                Err(open_error) => match child.process_handle() {
                    Some(handle) => DirectProcessHandle::duplicate(handle).map_err(|duplicate_error| {
                        io::Error::other(format!(
                            "opening the direct child handle failed: {open_error}; duplicating the child-owned handle failed: {duplicate_error}"
                        ))
                    })?,
                    None => {
                        return Err(io::Error::other(format!(
                            "opening the direct child handle failed: {open_error}; child wrapper exposes no process handle"
                        )));
                    }
                },
            };
            Ok(Self {
                child,
                process_id: Some(process_id),
                cleanup_error: Arc::new(Mutex::new(None)),
                进程树终止已确认: Arc::new(AtomicBool::new(false)),
                #[cfg(windows)]
                清理回退已排队: Arc::new(AtomicBool::new(false)),
                job_handle,
                direct_process_handle: Some(direct_process_handle),
            })
        }

        #[cfg(unix)]
        {
            let mut command = command;
            command.process_group(0);
            let child = command.spawn()?;
            let process_id = child.id();
            Ok(Self {
                child,
                process_id,
                cleanup_error: Arc::new(Mutex::new(None)),
                进程树终止已确认: Arc::new(AtomicBool::new(false)),
                #[cfg(windows)]
                清理回退已排队: Arc::new(AtomicBool::new(false)),
            })
        }

        #[cfg(not(any(unix, windows)))]
        {
            let child = command.spawn()?;
            let process_id = child.id();
            Ok(Self {
                child,
                process_id,
                cleanup_error: Arc::new(Mutex::new(None)),
                进程树终止已确认: Arc::new(AtomicBool::new(false)),
                #[cfg(windows)]
                清理回退已排队: Arc::new(AtomicBool::new(false)),
            })
        }
    }

    pub fn id(&self) -> Option<u32> {
        self.process_id
    }

    pub fn take_stdin(&mut self) -> Option<ChildStdin> {
        #[cfg(windows)]
        return self.child.stdin().take();
        #[cfg(not(windows))]
        return self.child.stdin.take();
    }

    pub fn take_stdout(&mut self) -> Option<ChildStdout> {
        #[cfg(windows)]
        return self.child.stdout().take();
        #[cfg(not(windows))]
        return self.child.stdout.take();
    }

    pub fn take_stderr(&mut self) -> Option<ChildStderr> {
        #[cfg(windows)]
        return self.child.stderr().take();
        #[cfg(not(windows))]
        return self.child.stderr.take();
    }

    pub fn try_wait(&mut self) -> Result<Option<ExitStatus>, ProcessWaitError> {
        let status = self.try_wait_root()?;
        #[cfg(windows)]
        if let Some(status) = status
            && self.清理回退已排队.load(Ordering::Acquire)
            && !self.进程树终止已确认.load(Ordering::Acquire)
            && let Some(cleanup_error) = self.cleanup_error()
        {
            return Err(ProcessWaitError::Cleanup {
                status,
                cleanup_error,
            });
        }
        #[cfg(windows)]
        if status.is_some_and(|status| status.success())
            && !self.进程树终止已确认.load(Ordering::Acquire)
        {
            if !job_is_empty(self.job_handle.as_handle())? {
                return Ok(None);
            }
            self.进程树终止已确认.store(true, Ordering::Release);
        }
        if let Some(status) = status
            && (!status.success() || cfg!(unix))
            && !self.进程树终止已确认.load(Ordering::Acquire)
            && !self.process_tree_cleanup_is_queued()
            && let Err(error) = self.start_kill()
        {
            let cleanup_error = error.to_string();
            self.record_cleanup_error(cleanup_error.clone());
            #[cfg(windows)]
            if let Err(schedule_error) = self
                .process_tree_termination_handle()
                .schedule_fallback(cleanup_error.clone())
            {
                self.record_cleanup_error(format!(
                    "{cleanup_error}; scheduling process cleanup failed: {schedule_error}"
                ));
            }
            return Err(ProcessWaitError::Cleanup {
                status,
                cleanup_error,
            });
        }
        #[cfg(windows)]
        if let Some(status) = status
            && self.清理回退已排队.load(Ordering::Acquire)
            && !self.进程树终止已确认.load(Ordering::Acquire)
        {
            if let Some(cleanup_error) = self.cleanup_error() {
                return Err(ProcessWaitError::Cleanup {
                    status,
                    cleanup_error,
                });
            }
            return Ok(None);
        }
        Ok(status)
    }

    fn process_tree_cleanup_is_queued(&self) -> bool {
        #[cfg(windows)]
        {
            self.清理回退已排队.load(Ordering::Acquire)
        }
        #[cfg(not(windows))]
        {
            false
        }
    }

    /// 仅检查根进程；Windows 下 `try_wait` 还会等待作业对象中的进程。
    pub fn try_wait_root(&mut self) -> io::Result<Option<ExitStatus>> {
        #[cfg(windows)]
        return self.child.inner_mut().try_wait();
        #[cfg(unix)]
        {
            let status = self.child.try_wait()?;
            if status.is_some() && !self.进程树终止已确认.load(Ordering::Acquire) {
                self.清理根进程退出后的进程组();
            }
            Ok(status)
        }
        #[cfg(not(any(unix, windows)))]
        return self.child.try_wait();
    }

    pub(crate) async fn wait_root(&mut self) -> io::Result<ExitStatus> {
        #[cfg(windows)]
        return self.child.inner_mut().wait().await;
        #[cfg(unix)]
        {
            let status = self.child.wait().await?;
            if !self.进程树终止已确认.load(Ordering::Acquire) {
                self.清理根进程退出后的进程组();
            }
            Ok(status)
        }
        #[cfg(not(any(unix, windows)))]
        return self.child.wait().await;
    }

    pub async fn wait(&mut self) -> io::Result<ExitStatus> {
        let 根进程退出状态 = self.wait_root().await?;
        #[cfg(unix)]
        let 需要清理进程树 = !self.进程树终止已确认.load(Ordering::Acquire);
        #[cfg(not(unix))]
        let 需要清理进程树 =
            !根进程退出状态.success() && !self.进程树终止已确认.load(Ordering::Acquire);
        if 需要清理进程树 && let Err(error) = self.terminate_and_wait().await {
            let cleanup_error = error.to_string();
            self.record_cleanup_error(cleanup_error.clone());
            #[cfg(windows)]
            if let Err(schedule_error) = self
                .process_tree_termination_handle()
                .schedule_fallback(cleanup_error.clone())
            {
                self.record_cleanup_error(format!(
                    "{cleanup_error}; scheduling process cleanup failed: {schedule_error}"
                ));
            }
        }
        #[cfg(windows)]
        if (根进程退出状态.success() || self.cleanup_error().is_none())
            && let Err(error) = self.child.wait().await
        {
            self.record_cleanup_error(format!("waiting for the Job Object failed: {error}"));
        }
        Ok(根进程退出状态)
    }

    fn record_cleanup_error(&self, error: String) {
        if let Ok(mut cleanup_error) = self.cleanup_error.lock() {
            *cleanup_error = Some(error);
        }
    }

    fn clear_cleanup_error(&self) {
        if let Ok(mut cleanup_error) = self.cleanup_error.lock() {
            *cleanup_error = None;
        }
    }

    #[cfg(unix)]
    fn 清理根进程退出后的进程组(&self) {
        match terminate_process_tree(self.process_id) {
            Ok(()) => {
                self.进程树终止已确认.store(true, Ordering::Release);
                self.clear_cleanup_error();
            }
            Err(error) => self.record_cleanup_error(error.to_string()),
        }
    }

    #[cfg(windows)]
    async fn 清理直接子进程回退(&mut self) -> io::Result<bool> {
        if let Some(process) = &self.direct_process_handle {
            return process
                .terminate_and_wait(Duration::from_secs(10))
                .map(|()| false);
        }

        if self.child.try_wait()?.is_none() {
            self.child.start_kill()?;
        }
        tokio::time::timeout(Duration::from_secs(10), self.child.wait())
            .await
            .map_err(|_| {
                io::Error::new(
                    io::ErrorKind::TimedOut,
                    "direct child did not exit before the cleanup deadline",
                )
            })??;
        Ok(true)
    }

    /// Returns a process-tree cleanup failure observed while waiting, without losing the root exit status.
    pub fn cleanup_error(&self) -> Option<String> {
        self.cleanup_error
            .lock()
            .ok()
            .and_then(|error| error.clone())
    }

    pub(crate) fn process_tree_termination_handle(&self) -> ProcessTreeTerminationHandle {
        ProcessTreeTerminationHandle {
            process_id: self.process_id,
            #[cfg(windows)]
            job_handle: Some(self.job_handle.clone()),
            #[cfg(windows)]
            direct_process_handle: self.direct_process_handle.clone(),
            cleanup_error: Arc::clone(&self.cleanup_error),
            进程树终止已确认: Arc::clone(&self.进程树终止已确认),
            #[cfg(windows)]
            清理回退已排队: Arc::clone(&self.清理回退已排队),
        }
    }

    pub fn start_kill(&mut self) -> io::Result<()> {
        if self.进程树终止已确认.load(Ordering::Acquire) {
            return Ok(());
        }
        #[cfg(windows)]
        {
            let job_result = self.job_handle.terminate(1).map_err(io::Error::other);
            self.finish_start_kill(job_result)
        }
        #[cfg(unix)]
        {
            match terminate_process_tree(self.process_id) {
                Ok(()) => {
                    self.进程树终止已确认.store(true, Ordering::Release);
                    self.clear_cleanup_error();
                    Ok(())
                }
                Err(group_error) => {
                    let cleanup_error = match self.child.start_kill() {
                        Ok(()) => format!(
                            "process group termination failed: {group_error}; direct child was terminated but descendant cleanup was not confirmed"
                        ),
                        Err(child_error) => format!(
                            "process group termination failed: {group_error}; direct child termination also failed: {child_error}"
                        ),
                    };
                    self.record_cleanup_error(cleanup_error.clone());
                    Err(io::Error::other(cleanup_error))
                }
            }
        }
        #[cfg(not(any(unix, windows)))]
        {
            self.child.start_kill()?;
            self.进程树终止已确认.store(true, Ordering::Release);
            self.clear_cleanup_error();
            Ok(())
        }
    }

    #[cfg(windows)]
    fn finish_start_kill(&self, job_result: io::Result<()>) -> io::Result<()> {
        match job_result {
            Ok(()) => {
                self.进程树终止已确认.store(true, Ordering::Release);
                self.clear_cleanup_error();
                Ok(())
            }
            Err(job_error) => {
                let process_tree = self.process_tree_termination_handle();
                process_tree
                    .schedule_fallback(job_error.to_string())
                    .map_err(|schedule_error| {
                        let error = format!(
                            "{job_error}; scheduling process cleanup failed: {schedule_error}"
                        );
                        self.record_cleanup_error(error.clone());
                        io::Error::other(error)
                    })
            }
        }
    }

    pub async fn terminate_and_wait(&mut self) -> Result<ExitStatus, ProcessError> {
        #[cfg(windows)]
        {
            let 根进程退出状态 = self.try_wait_root()?;
            if self.清理回退已排队.load(Ordering::Acquire) {
                self.wait_for_queued_cleanup()
                    .await
                    .map_err(ProcessError::ProcessTreeTermination)?;
                let wait_status = self.child.wait().await.map_err(ProcessError::Io)?;
                return Ok(根进程退出状态.unwrap_or(wait_status));
            }
            let job_result = if self.进程树终止已确认.load(Ordering::Acquire) {
                Ok(())
            } else {
                self.job_handle.terminate(1).map_err(io::Error::other)
            };
            if let Err(作业对象错误) = job_result {
                let taskkill_summary = match self.清理受管_windows_子进程树().await {
                    Ok(()) => "taskkill succeeded".to_owned(),
                    Err(error) => format!("taskkill tree cleanup failed: {error}"),
                };
                let job_handle = self.job_handle.clone();
                let job_cleanup = tokio::task::spawn_blocking(move || {
                    terminate_job_processes(job_handle.as_handle(), Duration::from_secs(10))
                })
                .await
                .map_err(|error| {
                    ProcessError::ProcessTreeTermination(format!(
                        "{作业对象错误}; {taskkill_summary}; waiting for Job Object descendant cleanup failed: {error}"
                    ))
                })?;
                if let Err(作业对象清理错误) = job_cleanup {
                    let 根进程已回收 = self
                        .清理直接子进程回退()
                        .await
                        .map_err(|根进程清理错误| {
                            ProcessError::ProcessTreeTermination(format!(
                                "{作业对象错误}; {taskkill_summary}; Job Object descendant cleanup failed: {作业对象清理错误}; direct child cleanup failed: {根进程清理错误}"
                            ))
                        })?;
                    if !根进程已回收 {
                        match tokio::time::timeout(
                            Duration::from_secs(10),
                            self.child.inner_mut().wait(),
                        )
                        .await
                        {
                            Ok(Ok(_)) => {}
                            Ok(Err(根进程回收错误)) => {
                                return Err(ProcessError::ProcessTreeTermination(format!(
                                    "{作业对象错误}; {taskkill_summary}; Job Object descendant cleanup failed: {作业对象清理错误}; waiting for the root process also failed: {根进程回收错误}"
                                )));
                            }
                            Err(_) => {
                                return Err(ProcessError::ProcessTreeTermination(format!(
                                    "{作业对象错误}; {taskkill_summary}; Job Object descendant cleanup failed: {作业对象清理错误}; waiting for the root process timed out"
                                )));
                            }
                        }
                    }
                    return Err(ProcessError::ProcessTreeTermination(format!(
                        "{作业对象错误}; {taskkill_summary}; Job Object descendant cleanup failed: {作业对象清理错误}"
                    )));
                } else {
                    self.进程树终止已确认.store(true, Ordering::Release);
                    self.clear_cleanup_error();
                }
            } else {
                self.进程树终止已确认.store(true, Ordering::Release);
                self.clear_cleanup_error();
            }
            let wait_status = self
                .child
                .wait()
                .await
                .map_err(|error| match 根进程退出状态 {
                    Some(status) => ProcessError::Poll(ProcessWaitError::Cleanup {
                        status,
                        cleanup_error: error.to_string(),
                    }),
                    None => ProcessError::Io(error),
                })?;
            Ok(根进程退出状态.unwrap_or(wait_status))
        }

        #[cfg(unix)]
        {
            let root_status = self.try_wait_root()?;
            if let Err(进程组错误) = self.start_kill() {
                if root_status.is_none() {
                    match tokio::time::timeout(Duration::from_secs(10), self.wait_root()).await {
                        Ok(Ok(_)) => {}
                        Ok(Err(根进程回收错误)) => {
                            return Err(ProcessError::ProcessTreeTermination(format!(
                                "{进程组错误}; waiting for the terminated root process failed: {根进程回收错误}"
                            )));
                        }
                        Err(_) => {
                            return Err(ProcessError::ProcessTreeTermination(format!(
                                "{进程组错误}; waiting for the terminated root process timed out"
                            )));
                        }
                    }
                }
                return Err(ProcessError::ProcessTreeTermination(进程组错误.to_string()));
            }
            match root_status {
                Some(status) => Ok(status),
                None => self.wait_root().await.map_err(ProcessError::Io),
            }
        }

        #[cfg(not(any(unix, windows)))]
        {
            if self.try_wait_root()?.is_none() {
                self.start_kill()?;
            }
            self.wait_root().await.map_err(ProcessError::Io)
        }
    }

    #[cfg(windows)]
    async fn 清理受管_windows_子进程树(&self) -> io::Result<()> {
        let Some(root_process) = &self.direct_process_handle else {
            return Err(io::Error::other(
                "root process identity is unavailable; skipping PID-based taskkill",
            ));
        };
        if root_process.has_exited()? {
            return Err(io::Error::other(
                "root process exited; skipping PID-based taskkill",
            ));
        }
        if !root_process.is_in_job(self.job_handle.as_handle())? {
            return Err(io::Error::other(
                "root process is no longer in its managed Job Object; skipping PID-based taskkill",
            ));
        }
        清理_windows_子进程树(self.process_id).await
    }

    #[cfg(windows)]
    async fn wait_for_queued_cleanup(&self) -> Result<(), String> {
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                if self.进程树终止已确认.load(Ordering::Acquire) {
                    return Ok(());
                }
                if let Some(error) = self.cleanup_error() {
                    return Err(error);
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .map_err(|_| "waiting for queued process-tree cleanup timed out".to_owned())?
    }
}

#[cfg(windows)]
async fn 清理_windows_子进程树(进程编号: Option<u32>) -> io::Result<()> {
    use windows_sys::Win32::System::Threading::CREATE_NO_WINDOW;

    let 进程编号 = 获取_windows_进程编号(进程编号)?;
    let mut command = Command::new(windows_taskkill_exe()?);
    command
        .args(["/PID", &进程编号.to_string(), "/T", "/F"])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    let mut child = CommandWrap::from(command)
        .wrap(CreationFlags(CREATE_NO_WINDOW))
        .wrap(KillOnDrop)
        .spawn()?;
    match tokio::time::timeout(Duration::from_secs(10), child.wait()).await {
        Ok(Ok(status)) if status.success() => Ok(()),
        Ok(Ok(status)) => Err(io::Error::other(format!(
            "taskkill exited with status {status}"
        ))),
        Ok(Err(error)) => Err(error),
        Err(_) => match child.start_kill() {
            Err(kill_error) => Err(io::Error::new(
                io::ErrorKind::TimedOut,
                format!("taskkill exceeded its deadline and could not be stopped: {kill_error}"),
            )),
            Ok(()) => match tokio::time::timeout(Duration::from_secs(1), child.wait()).await {
                Ok(Ok(_)) => Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "taskkill exceeded its 10-second deadline",
                )),
                Ok(Err(回收错误)) => Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    format!("taskkill exceeded its deadline and reaping failed: {回收错误}"),
                )),
                Err(_) => Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "taskkill exceeded its deadline and did not exit after termination",
                )),
            },
        },
    }
}

#[cfg(windows)]
pub(crate) fn 同步清理_windows_子进程树(进程编号: Option<u32>) -> io::Result<()> {
    同步运行_windows_taskkill(进程编号, true)
}

#[cfg(windows)]
#[cfg(test)]
fn 同步清理_windows_根进程(进程编号: Option<u32>) -> io::Result<()> {
    同步运行_windows_taskkill(进程编号, false)
}

#[cfg(windows)]
fn 同步运行_windows_taskkill(
    进程编号: Option<u32>, 包含子进程: bool
) -> io::Result<()> {
    use std::os::windows::process::CommandExt;
    use windows_sys::Win32::System::Threading::CREATE_NO_WINDOW;

    let 进程编号 = 获取_windows_进程编号(进程编号)?;
    let mut args = vec!["/PID".to_owned(), 进程编号.to_string()];
    if 包含子进程 {
        args.push("/T".to_owned());
    }
    args.push("/F".to_owned());
    let mut child = std::process::Command::new(windows_taskkill_exe()?)
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .creation_flags(CREATE_NO_WINDOW)
        .spawn()?;
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match child.try_wait()? {
            Some(status) if status.success() => return Ok(()),
            Some(status) => {
                return Err(io::Error::other(format!(
                    "taskkill exited with status {status}"
                )));
            }
            None if Instant::now() >= deadline => {
                child.kill().map_err(|error| {
                    io::Error::new(
                        io::ErrorKind::TimedOut,
                        format!("taskkill exceeded its deadline and could not be stopped: {error}"),
                    )
                })?;
                let reap_deadline = Instant::now() + Duration::from_secs(1);
                loop {
                    match child.try_wait() {
                        Ok(Some(_)) => {
                            return Err(io::Error::new(
                                io::ErrorKind::TimedOut,
                                "taskkill exceeded its deadline",
                            ));
                        }
                        Ok(None) if Instant::now() < reap_deadline => {
                            std::thread::sleep(Duration::from_millis(20));
                        }
                        Ok(None) => {
                            return Err(io::Error::new(
                                io::ErrorKind::TimedOut,
                                "taskkill did not exit after termination",
                            ));
                        }
                        Err(error) => {
                            return Err(io::Error::new(
                                io::ErrorKind::TimedOut,
                                format!("taskkill termination check failed: {error}"),
                            ));
                        }
                    }
                }
            }
            None => std::thread::sleep(Duration::from_millis(20)),
        }
    }
}

#[cfg(windows)]
fn 获取_windows_进程编号(进程编号: Option<u32>) -> io::Result<u32> {
    进程编号.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::NotFound,
            "managed process has no Windows process ID",
        )
    })
}

#[cfg(windows)]
fn windows_taskkill_exe() -> io::Result<PathBuf> {
    let system_root = std::env::var_os("SystemRoot")
        .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "SystemRoot is not configured"))?;
    Ok(PathBuf::from(system_root)
        .join("System32")
        .join("taskkill.exe"))
}

impl Drop for ManagedProcess {
    fn drop(&mut self) {
        #[cfg(unix)]
        if self.进程树终止已确认.load(Ordering::Acquire) {
            return;
        }
        let termination = self.process_tree_termination_handle();
        termination.terminate_or_schedule_fallback();
        #[cfg(unix)]
        if self.cleanup_error().is_some() {
            // Preserve the direct-child fallback if process-group termination fails during Drop.
            let _ = self.child.start_kill();
        }
    }
}

#[cfg(windows)]
fn job_object_handle(child: &WrappedChild) -> Option<JobObjectHandle> {
    use std::any::Any;

    (child.as_ref() as &dyn Any)
        .downcast_ref::<JobObjectChild>()
        .map(|child| child.job_handle().clone())
}

#[cfg(unix)]
pub(crate) fn terminate_process_tree(process_id: Option<u32>) -> io::Result<()> {
    let Some(process_id) = process_id else {
        return Ok(());
    };
    let process_group = i32::try_from(process_id)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "process ID is out of range"))?;
    match kill(Pid::from_raw(-process_group), Some(Signal::SIGKILL)) {
        Ok(()) | Err(nix::errno::Errno::ESRCH) => Ok(()),
        Err(error) => Err(io::Error::from(error)),
    }
}

#[cfg(test)]
mod tests {
    use std::path::{Path, PathBuf};
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    #[cfg(windows)]
    use tokio::io::AsyncWriteExt;
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};

    #[cfg(windows)]
    use super::同步清理_windows_根进程;
    use super::{ProcessSpec, ShellCommand, ShellFlavor};
    #[cfg(windows)]
    use std::os::windows::io::AsHandle;
    #[cfg(windows)]
    use twinny_win_process::{DirectProcessHandle, terminate_job_processes};

    fn test_directory() -> PathBuf {
        std::env::temp_dir().join(format!(
            "Twinny 测试 {}",
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ))
    }

    async fn read_descendant_pid<R: tokio::io::AsyncBufRead + Unpin>(reader: &mut R) -> u32 {
        let mut line = String::new();
        let bytes = tokio::time::timeout(Duration::from_secs(5), reader.read_line(&mut line))
            .await
            .expect("timed out waiting for the descendant process ID")
            .expect("failed to read the descendant process ID");
        assert!(
            bytes > 0,
            "the child closed stdout before writing its process ID"
        );
        line.trim()
            .parse()
            .expect("the child wrote an invalid process ID")
    }

    #[cfg(windows)]
    async fn assert_windows_process_exits(process_id: u32) {
        let script = format!(
            "$deadline = [Diagnostics.Stopwatch]::StartNew(); while ($deadline.Elapsed.TotalSeconds -lt 5) {{ if (-not (Get-Process -Id {process_id} -ErrorAction SilentlyContinue)) {{ exit 0 }}; Start-Sleep -Milliseconds 50 }}; exit 1"
        );
        let mut 后代进程检查 = ShellCommand::new("pwsh.exe", ShellFlavor::PowerShell)
            .spawn(&script, Path::new("."))
            .await
            .unwrap();
        let status = tokio::time::timeout(Duration::from_secs(7), 后代进程检查.wait())
            .await
            .expect("descendant process exit probe timed out")
            .unwrap();
        assert!(
            status.success(),
            "descendant process {process_id} is still running"
        );
    }

    #[cfg(unix)]
    async fn assert_unix_process_exits(process_id: u32) {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let status = std::process::Command::new("ps")
                    .args(["-o", "stat=", "-p", &process_id.to_string()])
                    .output()
                    .expect("ps should inspect the descendant process");
                let state = String::from_utf8_lossy(&status.stdout);
                if state.trim().is_empty() || state.trim_start().starts_with('Z') {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("descendant process remained active after root wait cleanup");
    }

    #[test]
    fn builds_native_shell_arguments_without_joining_user_arguments() {
        let cases = [
            (
                ShellFlavor::PowerShell,
                vec!["-NoLogo", "-NoProfile", "-NonInteractive", "-Command"],
            ),
            (ShellFlavor::Cmd, vec!["/D", "/S", "/C"]),
            (ShellFlavor::GitBash, vec!["--noprofile", "--norc", "-c"]),
            (ShellFlavor::Posix, vec!["-lc"]),
        ];

        for (flavor, prefix) in cases {
            let command = ShellCommand::new("shell.exe", flavor);
            let arguments = command.arguments("Write-Output '项目 路径'");
            assert_eq!(
                arguments,
                prefix
                    .into_iter()
                    .map(std::ffi::OsString::from)
                    .chain(std::iter::once(std::ffi::OsString::from(
                        "Write-Output '项目 路径'",
                    )))
                    .collect::<Vec<_>>()
            );
        }
    }

    #[tokio::test]
    async fn process_spec_preserves_arguments_environment_and_unicode_directory() {
        let directory = test_directory();
        std::fs::create_dir_all(&directory).unwrap();

        #[cfg(windows)]
        let process = {
            let script = directory.join("读取 参数.ps1");
            std::fs::write(
                &script,
                "[Console]::OutputEncoding = [Text.UTF8Encoding]::new($false); [Console]::Out.Write($args[0] + '|' + $env:TWINNY_TEST_VALUE + '|' + [Environment]::CurrentDirectory)",
            )
            .unwrap();
            ProcessSpec::new("pwsh.exe", &directory)
                .args(["-NoLogo", "-NoProfile", "-NonInteractive", "-File"])
                .arg(script.as_os_str())
                .arg("参数 含空格")
                .env("TWINNY_TEST_VALUE", "环境 含 Unicode λ")
                .spawn()
                .unwrap()
        };

        #[cfg(unix)]
        let process = ProcessSpec::new("sh", &directory)
            .args([
                "-c",
                "printf '%s|%s|%s' \"$1\" \"$TWINNY_TEST_VALUE\" \"$PWD\"",
                "twinny-test",
            ])
            .arg("参数 含空格")
            .env("TWINNY_TEST_VALUE", "环境 含 Unicode λ")
            .spawn()
            .unwrap();

        let mut process = process;
        let mut stdout = process.take_stdout().unwrap();
        let mut output = Vec::new();
        stdout.read_to_end(&mut output).await.unwrap();
        let status = process.wait().await.unwrap();
        let output = String::from_utf8(output).unwrap();
        let mut output_fields = output.splitn(3, '|');

        assert!(status.success());
        assert_eq!(output_fields.next(), Some("参数 含空格"));
        assert_eq!(output_fields.next(), Some("环境 含 Unicode λ"));
        let 实际工作目录 = Path::new(output_fields.next().unwrap());
        assert_eq!(
            std::fs::canonicalize(实际工作目录).unwrap(),
            std::fs::canonicalize(&directory).unwrap()
        );
        std::fs::remove_dir_all(directory).unwrap();
    }

    #[tokio::test]
    async fn shell_process_preserves_output_streams_and_exit_code() {
        #[cfg(windows)]
        let (shell, script) = (
            ShellCommand::new("pwsh.exe", ShellFlavor::PowerShell),
            "[Console]::Out.Write('stdout|' + $env:TWINNY_TEST_VALUE); [Console]::Error.Write('stderr'); exit 17",
        );
        #[cfg(not(windows))]
        let (shell, script) = (
            ShellCommand::new("sh", ShellFlavor::Posix),
            "printf 'stdout|%s' \"$TWINNY_TEST_VALUE\"; printf stderr >&2; exit 17",
        );

        let mut process = shell
            .spawn_with_env(script, Path::new("."), [("TWINNY_TEST_VALUE", "env")])
            .await
            .unwrap();
        let mut stdout = process.take_stdout().unwrap();
        let mut stderr = process.take_stderr().unwrap();
        let mut stdout_bytes = Vec::new();
        let mut stderr_bytes = Vec::new();
        stdout.read_to_end(&mut stdout_bytes).await.unwrap();
        stderr.read_to_end(&mut stderr_bytes).await.unwrap();
        let status = process.wait().await.unwrap();

        assert_eq!(stdout_bytes, b"stdout|env");
        assert_eq!(stderr_bytes, b"stderr");
        assert_eq!(status.code(), Some(17));
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn cmd_runs_a_quoted_script_path_with_environment() {
        let directory = test_directory();
        std::fs::create_dir_all(&directory).unwrap();
        let script = directory.join("script with spaces.cmd");
        std::fs::write(
            &script,
            "@if \"%TWINNY_TEST_VALUE%\"==\"present\" exit /b 23\r\n@exit /b 1\r\n",
        )
        .unwrap();
        let command = format!("call \"{}\"", script.display());
        let mut process = ShellCommand::new("cmd.exe", ShellFlavor::Cmd)
            .spawn_with_env(&command, &directory, [("TWINNY_TEST_VALUE", "present")])
            .await
            .unwrap();
        let status = process.wait().await.unwrap();

        assert_eq!(status.code(), Some(23));
        std::fs::remove_dir_all(directory).unwrap();
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn cmd_runs_a_direct_quoted_script_path_and_quoted_argument() {
        let directory = test_directory();
        std::fs::create_dir_all(&directory).unwrap();
        let script_path = directory.join("direct command with spaces.cmd");
        std::fs::write(
            &script_path,
            "@echo off\r\n@chcp 65001 >NUL\r\necho(%~1\r\n",
        )
        .unwrap();
        let command = format!(
            "\"{}\" \"中文 quoted argument with spaces\"",
            script_path.display()
        );
        let mut process = ShellCommand::new("cmd.exe", ShellFlavor::Cmd)
            .spawn(&command, &directory)
            .await
            .unwrap();
        let mut stdout = process.take_stdout().unwrap();
        let mut output = Vec::new();
        stdout.read_to_end(&mut output).await.unwrap();
        let status = process.wait().await.unwrap();

        assert!(status.success());
        assert_eq!(output, "中文 quoted argument with spaces\r\n".as_bytes());
        std::fs::remove_dir_all(directory).unwrap();
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn git_bash保留环境变量和带空格参数() {
        let git_bash路径 = std::env::var_os("TWINNY_TEST_GIT_BASH")
            .map(PathBuf::from)
            .or_else(|| {
                [
                    std::env::var_os("ProgramFiles").map(PathBuf::from),
                    std::env::var_os("LOCALAPPDATA").map(PathBuf::from),
                ]
                .into_iter()
                .flatten()
                .flat_map(|root| {
                    [
                        root.join("Git/bin/bash.exe"),
                        root.join("Programs/Git/bin/bash.exe"),
                    ]
                })
                .find(|candidate| candidate.is_file())
            })
            .expect("Set TWINNY_TEST_GIT_BASH or install Git for Windows for this test");
        assert!(
            git_bash路径.is_absolute(),
            "Git Bash test path must be absolute"
        );
        assert!(git_bash路径.is_file(), "Git Bash test path must exist");
        let mut 子进程 = ShellCommand::new(git_bash路径, ShellFlavor::GitBash)
            .spawn_with_env(
                "test \"$TWINNY_TEST_VALUE\" = present && printf '%s' \"test value with spaces\"",
                Path::new("."),
                [("TWINNY_TEST_VALUE", "present")],
            )
            .await
            .unwrap();
        let mut stdout = 子进程.take_stdout().unwrap();
        let mut 输出 = Vec::new();
        stdout.read_to_end(&mut 输出).await.unwrap();
        let mut stderr = 子进程.take_stderr().unwrap();
        let mut 错误输出 = Vec::new();
        stderr.read_to_end(&mut 错误输出).await.unwrap();
        let status = 子进程.wait().await.unwrap();

        assert!(
            status.success(),
            "Git Bash exited with {status}; stdout: {}; stderr: {}",
            String::from_utf8_lossy(&输出),
            String::from_utf8_lossy(&错误输出)
        );
        assert_eq!(输出, b"test value with spaces");
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows子进程完成执行并保留输出() {
        let mut 子进程 = ShellCommand::new("pwsh.exe", ShellFlavor::PowerShell)
            .spawn(
                "[Console]::Out.Write('started'); ping.exe -n 5 127.0.0.1 > $null; if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }; [Console]::Out.Write('done')",
                Path::new("."),
            )
            .await
            .unwrap();
        let mut stdout = 子进程.take_stdout().unwrap();
        let mut 输出 = Vec::new();
        stdout.read_to_end(&mut 输出).await.unwrap();
        let status = 子进程.wait().await.unwrap();

        assert!(status.success());
        assert_eq!(输出, b"starteddone");
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_shell_读取标准输入并回显到标准输出() {
        let mut 子进程 = ShellCommand::new("pwsh.exe", ShellFlavor::PowerShell)
            .spawn(
                "$line = [Console]::In.ReadLine(); [Console]::Out.Write($line)",
                Path::new("."),
            )
            .await
            .unwrap();
        let mut 标准输入 = 子进程.take_stdin().unwrap();
        标准输入.write_all(b"stdin input\n").await.unwrap();
        标准输入.shutdown().await.unwrap();

        let mut 标准输出 = 子进程.take_stdout().unwrap();
        let mut 输出 = Vec::new();
        标准输出.read_to_end(&mut 输出).await.unwrap();
        assert!(子进程.wait().await.unwrap().success());
        assert_eq!(输出, b"stdin input");
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn auxiliary_process_handle_can_be_duplicated_from_the_child_wrapper() {
        let mut process = ShellCommand::new("pwsh.exe", ShellFlavor::PowerShell)
            .spawn("Start-Sleep -Seconds 60", Path::new("."))
            .await
            .unwrap();
        let owned_handle =
            DirectProcessHandle::duplicate(process.child.process_handle().unwrap()).unwrap();

        assert!(!owned_handle.has_exited().unwrap());
        process.start_kill().unwrap();
        process.wait().await.unwrap();
        assert!(owned_handle.has_exited().unwrap());
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn explicit_cleanup_uses_original_child_when_auxiliary_handle_is_unavailable() {
        let mut process = ShellCommand::new("pwsh.exe", ShellFlavor::PowerShell)
            .spawn("Start-Sleep -Seconds 60", Path::new("."))
            .await
            .unwrap();
        process.direct_process_handle = None;

        assert!(process.清理直接子进程回退().await.unwrap());
        assert!(process.child.try_wait().unwrap().is_some());
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn taskkill回退会终止直接子进程并确认退出() {
        let mut 子进程 = ShellCommand::new("pwsh.exe", ShellFlavor::PowerShell)
            .spawn(
                "[Console]::Out.WriteLine('ready'); Start-Sleep -Seconds 60",
                Path::new("."),
            )
            .await
            .unwrap();
        let mut 标准输出 = 子进程.take_stdout().unwrap();
        let mut 启动确认 = [0; 7];
        tokio::time::timeout(Duration::from_secs(30), 标准输出.read_exact(&mut 启动确认))
            .await
            .expect("child should report readiness before taskkill")
            .unwrap();
        assert_eq!(&启动确认, b"ready\r\n");
        同步清理_windows_根进程(子进程.id()).unwrap();
        let 状态 = tokio::time::timeout(Duration::from_secs(5), 子进程.wait())
            .await
            .expect("direct child did not exit after taskkill")
            .unwrap();

        assert!(!状态.success());
    }

    #[tokio::test]
    #[cfg(windows)]
    async fn taskkill失败后使用直接子进程句柄终止并等待回收() {
        let mut 子进程 = ShellCommand::new("pwsh.exe", ShellFlavor::PowerShell)
            .spawn("Start-Sleep -Seconds 60", Path::new("."))
            .await
            .unwrap();
        let 进程树 = 子进程.process_tree_termination_handle();
        let 回退错误 = 进程树
            .cleanup_after_injected_tree_failure(
                "simulated job termination failure",
                std::io::Error::new(std::io::ErrorKind::NotFound, "simulated taskkill missing"),
            )
            .unwrap_err();
        assert!(
            回退错误
                .to_string()
                .contains("direct child was terminated and reaped")
        );

        let 状态 = tokio::time::timeout(Duration::from_secs(5), 子进程.wait())
            .await
            .expect("direct child should already be reaped")
            .unwrap();
        assert!(!状态.success());
    }

    #[tokio::test]
    #[cfg(windows)]
    async fn 公开取消入口在作业对象失败时异步回退并回收整个进程树() {
        let mut 子进程 = ProcessSpec::new("pwsh.exe", Path::new("."))
            .args([
                "-NoLogo",
                "-NoProfile",
                "-NonInteractive",
                "-Command",
                "$info = [Diagnostics.ProcessStartInfo]::new('pwsh.exe'); $info.UseShellExecute = $false; $info.CreateNoWindow = $true; foreach ($arg in @('-NoLogo','-NoProfile','-NonInteractive','-Command','Start-Sleep -Seconds 60')) { $info.ArgumentList.Add($arg) }; $descendant = [Diagnostics.Process]::Start($info); [Console]::Out.WriteLine($descendant.Id); Start-Sleep -Seconds 60",
            ])
            .spawn()
            .unwrap();
        let stdout = 子进程.take_stdout().unwrap();
        let mut reader = BufReader::new(stdout);
        let descendant_id = read_descendant_pid(&mut reader).await;

        let 开始时间 = std::time::Instant::now();
        子进程
            .finish_start_kill(Err(std::io::Error::other(
                "simulated Job Object termination failure",
            )))
            .unwrap();
        assert!(开始时间.elapsed() < Duration::from_millis(250));

        // 回退依次等待 taskkill 和作业对象回收，各自最长 10 秒。
        let 状态 = tokio::time::timeout(Duration::from_secs(25), 子进程.wait())
            .await
            .expect("background taskkill did not stop and reap the child")
            .unwrap();
        assert!(!状态.success());
        assert!(
            子进程
                .进程树终止已确认
                .load(std::sync::atomic::Ordering::Acquire)
        );
        assert_windows_process_exits(descendant_id).await;
    }

    #[tokio::test]
    #[cfg(windows)]
    async fn 根进程退出后仍可从作业对象枚举并回收后代() {
        let mut process = ProcessSpec::new("pwsh.exe", Path::new("."))
            .args([
                "-NoLogo",
                "-NoProfile",
                "-NonInteractive",
                "-Command",
                "$info = [Diagnostics.ProcessStartInfo]::new('pwsh.exe'); $info.UseShellExecute = $false; $info.CreateNoWindow = $true; foreach ($arg in @('-NoLogo','-NoProfile','-NonInteractive','-Command','Start-Sleep -Seconds 60')) { $info.ArgumentList.Add($arg) }; $descendant = [Diagnostics.Process]::Start($info); [Console]::Out.WriteLine($descendant.Id); exit 0",
            ])
            .spawn()
            .unwrap();
        let job_handle = process.job_handle.clone();
        let stdout = process.take_stdout().unwrap();
        let mut reader = BufReader::new(stdout);
        let descendant_id = read_descendant_pid(&mut reader).await;

        assert_eq!(process.wait_root().await.unwrap().code(), Some(0));
        assert!(process.try_wait().unwrap().is_none());
        let cleanup = tokio::task::spawn_blocking(move || {
            terminate_job_processes(job_handle.as_handle(), Duration::from_secs(5))
        })
        .await
        .unwrap();
        cleanup.expect("Job Object fallback should terminate descendants after root exit");
        assert_windows_process_exits(descendant_id).await;
    }

    #[tokio::test]
    #[cfg(windows)]
    async fn try_wait在后台进程树回退完成前不报告根进程退出() {
        let mut process = ProcessSpec::new("pwsh.exe", Path::new("."))
            .args([
                "-NoLogo",
                "-NoProfile",
                "-NonInteractive",
                "-Command",
                "$info = [Diagnostics.ProcessStartInfo]::new('pwsh.exe'); $info.UseShellExecute = $false; $info.CreateNoWindow = $true; foreach ($arg in @('-NoLogo','-NoProfile','-NonInteractive','-Command','Start-Sleep -Seconds 60')) { $info.ArgumentList.Add($arg) }; $descendant = [Diagnostics.Process]::Start($info); [Console]::Out.WriteLine($descendant.Id); exit 23",
            ])
            .spawn()
            .unwrap();
        let stdout = process.take_stdout().unwrap();
        let mut reader = BufReader::new(stdout);
        let descendant_id = read_descendant_pid(&mut reader).await;

        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if process.try_wait_root().unwrap().is_some() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("root process did not exit");

        let taskkill_guard = process.清理受管_windows_子进程树().await.unwrap_err();
        assert!(taskkill_guard.to_string().contains("root process exited"));
        process
            .finish_start_kill(Err(std::io::Error::other(
                "simulated Job Object termination failure",
            )))
            .unwrap();
        let root_status = tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                match process.try_wait() {
                    Ok(Some(status)) => break status,
                    Ok(None) => tokio::time::sleep(Duration::from_millis(20)).await,
                    Err(error) => panic!("process cleanup failed: {error}"),
                }
            }
        })
        .await
        .expect("try_wait did not report exit after process cleanup");
        assert_eq!(root_status.code(), Some(23));
        let descendant_exited = match twinny_win_process::DirectProcessHandle::open(descendant_id) {
            Ok(process) => process.has_exited().unwrap(),
            Err(error) if error.raw_os_error() == Some(87) => true,
            Err(error) => panic!("could not verify descendant state: {error}"),
        };
        assert!(
            descendant_exited,
            "try_wait reported root exit while the descendant was still running"
        );
        assert_windows_process_exits(descendant_id).await;
    }

    #[tokio::test]
    async fn termination_kills_descendants_after_the_root_exits() {
        #[cfg(windows)]
        let mut process = ProcessSpec::new("pwsh.exe", Path::new("."))
            .args([
                "-NoLogo",
                "-NoProfile",
                "-NonInteractive",
                "-Command",
                "$info = [Diagnostics.ProcessStartInfo]::new('pwsh.exe'); $info.UseShellExecute = $false; $info.CreateNoWindow = $true; foreach ($arg in @('-NoLogo','-NoProfile','-NonInteractive','-Command','Start-Sleep -Seconds 60')) { $info.ArgumentList.Add($arg) }; $descendant = [Diagnostics.Process]::Start($info); [Console]::Out.WriteLine($descendant.Id); exit 23",
            ])
            .spawn()
            .unwrap();

        #[cfg(unix)]
        let mut process = ProcessSpec::new("sh", Path::new("."))
            .args(["-c", "sleep 60 & printf '%s\\n' \"$!\"; exit 23"])
            .spawn()
            .unwrap();

        let stdout = process.take_stdout().unwrap();
        let mut reader = BufReader::new(stdout);
        let descendant_id = read_descendant_pid(&mut reader).await;
        #[cfg(unix)]
        let _ = descendant_id;

        let root_status = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if let Some(status) = process.try_wait_root().unwrap() {
                    break status;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("root process did not exit while its descendant remained active");

        let status = tokio::time::timeout(Duration::from_secs(10), process.terminate_and_wait())
            .await
            .expect("process tree termination timed out")
            .unwrap();
        assert_eq!(root_status.code(), Some(23));
        assert_eq!(status.code(), Some(23));

        #[cfg(windows)]
        assert_windows_process_exits(descendant_id).await;

        #[cfg(unix)]
        {
            assert!(
                process
                    .进程树终止已确认
                    .load(std::sync::atomic::Ordering::Acquire)
            );
            process.start_kill().unwrap();
        }

        #[cfg(unix)]
        tokio::time::timeout(Duration::from_secs(5), async {
            let mut remaining = Vec::new();
            reader.read_to_end(&mut remaining).await.unwrap();
        })
        .await
        .expect("descendant kept the process output pipe open after tree termination");
    }

    #[tokio::test]
    async fn dropping_process_kills_descendants_after_the_root_exits() {
        #[cfg(windows)]
        let mut process = ProcessSpec::new("pwsh.exe", Path::new("."))
            .args([
                "-NoLogo",
                "-NoProfile",
                "-NonInteractive",
                "-Command",
                "$info = [Diagnostics.ProcessStartInfo]::new('pwsh.exe'); $info.UseShellExecute = $false; $info.CreateNoWindow = $true; foreach ($arg in @('-NoLogo','-NoProfile','-NonInteractive','-Command','Start-Sleep -Seconds 60')) { $info.ArgumentList.Add($arg) }; $descendant = [Diagnostics.Process]::Start($info); [Console]::Out.WriteLine($descendant.Id); exit 23",
            ])
            .spawn()
            .unwrap();

        #[cfg(unix)]
        let mut process = ProcessSpec::new("sh", Path::new("."))
            .args(["-c", "sleep 60 & printf '%s\\n' \"$!\"; exit 23"])
            .spawn()
            .unwrap();

        let stdout = process.take_stdout().unwrap();
        let mut reader = BufReader::new(stdout);
        let descendant_id = read_descendant_pid(&mut reader).await;
        #[cfg(unix)]
        let _ = descendant_id;

        let root_status = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if let Some(status) = process.try_wait_root().unwrap() {
                    break status;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("root process did not exit while its descendant remained active");
        assert_eq!(root_status.code(), Some(23));

        drop(process);

        #[cfg(unix)]
        tokio::time::timeout(Duration::from_secs(5), async {
            let mut remaining = Vec::new();
            reader.read_to_end(&mut remaining).await.unwrap();
        })
        .await
        .expect("descendant kept the process output pipe open after process drop");

        #[cfg(windows)]
        assert_windows_process_exits(descendant_id).await;
    }

    #[tokio::test]
    async fn termination_reaps_a_running_shell_process() {
        #[cfg(windows)]
        let shell = ShellCommand::new("pwsh.exe", ShellFlavor::PowerShell);
        #[cfg(not(windows))]
        let shell = ShellCommand::new("sh", ShellFlavor::Posix);
        #[cfg(windows)]
        let script = "Start-Sleep -Seconds 60";
        #[cfg(not(windows))]
        let script = "sleep 60";

        let mut process = shell.spawn(script, Path::new(".")).await.unwrap();
        let status = process.terminate_and_wait().await.unwrap();

        assert!(!status.success());
    }

    #[tokio::test]
    async fn 等待异常退出后清理后代并保留根进程退出码() {
        #[cfg(windows)]
        let mut process = ProcessSpec::new("pwsh.exe", Path::new("."))
            .args([
                "-NoLogo",
                "-NoProfile",
                "-NonInteractive",
                "-Command",
                "$info = [Diagnostics.ProcessStartInfo]::new('pwsh.exe'); $info.UseShellExecute = $false; $info.CreateNoWindow = $true; foreach ($arg in @('-NoLogo','-NoProfile','-NonInteractive','-Command','Start-Sleep -Seconds 60')) { $info.ArgumentList.Add($arg) }; $descendant = [Diagnostics.Process]::Start($info); [Console]::Out.WriteLine($descendant.Id); exit 23",
            ])
            .spawn()
            .unwrap();

        #[cfg(unix)]
        let mut process = ProcessSpec::new("sh", Path::new("."))
            .args(["-c", "sleep 60 & printf '%s\\n' \"$!\"; exit 23"])
            .spawn()
            .unwrap();

        let stdout = process.take_stdout().unwrap();
        let mut reader = BufReader::new(stdout);
        let descendant_id = read_descendant_pid(&mut reader).await;

        let status = tokio::time::timeout(Duration::from_secs(10), process.wait())
            .await
            .expect("waiting for the failed root and its descendants timed out")
            .unwrap();
        assert_eq!(status.code(), Some(23));
        assert_eq!(process.cleanup_error(), None);

        #[cfg(windows)]
        assert_windows_process_exits(descendant_id).await;

        #[cfg(unix)]
        assert_unix_process_exits(descendant_id).await;
    }

    #[tokio::test]
    async fn 轮询发现异常退出后清理后代并保留根进程退出码() {
        #[cfg(windows)]
        let mut process = ProcessSpec::new("pwsh.exe", Path::new("."))
            .args([
                "-NoLogo",
                "-NoProfile",
                "-NonInteractive",
                "-Command",
                "$info = [Diagnostics.ProcessStartInfo]::new('pwsh.exe'); $info.UseShellExecute = $false; $info.CreateNoWindow = $true; foreach ($arg in @('-NoLogo','-NoProfile','-NonInteractive','-Command','Start-Sleep -Seconds 60')) { $info.ArgumentList.Add($arg) }; $descendant = [Diagnostics.Process]::Start($info); [Console]::Out.WriteLine($descendant.Id); exit 23",
            ])
            .spawn()
            .unwrap();

        #[cfg(unix)]
        let mut process = ProcessSpec::new("sh", Path::new("."))
            .args(["-c", "sleep 60 & printf '%s\\n' \"$!\"; exit 23"])
            .spawn()
            .unwrap();

        let stdout = process.take_stdout().unwrap();
        let mut reader = BufReader::new(stdout);
        let descendant_id = read_descendant_pid(&mut reader).await;

        let status = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if let Some(status) = process.try_wait().unwrap() {
                    break status;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("polling the failed root and its descendants timed out");
        assert_eq!(status.code(), Some(23));
        assert_eq!(process.cleanup_error(), None);

        #[cfg(windows)]
        assert_windows_process_exits(descendant_id).await;

        #[cfg(unix)]
        assert_unix_process_exits(descendant_id).await;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn unix_group_termination_failure_still_reaps_the_root_process() {
        let mut 子进程 = ShellCommand::new("sh", ShellFlavor::Posix)
            .spawn("sleep 60", Path::new("."))
            .await
            .unwrap();
        子进程.process_id = Some(u32::MAX);

        let error = 子进程.terminate_and_wait().await.unwrap_err();

        assert!(matches!(
            error,
            super::ProcessError::ProcessTreeTermination(_)
        ));
        assert!(子进程.child.try_wait().unwrap().is_some());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn unix_start_kill_failure_still_terminates_and_reaps_the_direct_child() {
        let mut child = ShellCommand::new("sh", ShellFlavor::Posix)
            .spawn("sleep 60", Path::new("."))
            .await
            .unwrap();
        child.process_id = Some(u32::MAX);

        let error = child.start_kill().unwrap_err();
        assert!(error.to_string().contains("direct child was terminated"));
        assert!(
            child
                .cleanup_error()
                .unwrap()
                .contains("descendant cleanup was not confirmed")
        );

        let status = tokio::time::timeout(Duration::from_secs(5), child.wait_root())
            .await
            .expect("direct child did not exit after the fallback kill")
            .unwrap();
        assert!(!status.success());
        assert!(child.child.try_wait().unwrap().is_some());
    }
}
