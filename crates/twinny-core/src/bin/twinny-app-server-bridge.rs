#![forbid(unsafe_code)]

//! 双向 JSONL：输入 `send` 包含原始 `message`，`close` 结束并回收进程；
//! 输出 `upstream` 按上游读取顺序保留完整消息，`stderr`、`exit` 和 `error`
//! 报告进程状态。写入 stdin 不表示请求已执行或已确认；客户端须处理未知结果。
//! `goal/start` 和 `goal/stop` 只管理本地跟踪；`goal/event` 交付派生事件。
//! 初始化由客户端负责；恢复流程、真实审批和生产调用链尚未验收。
//! 客户端须持续消费输出，超限或断开时会话失败并回收，不丢弃消息后继续运行。

use std::collections::{HashMap, HashSet, VecDeque};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::path::PathBuf;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use tokio::sync::{mpsc, oneshot};
use twinny_core::codex::app_server::{AppServerEvent, AppServerProcess};
use twinny_core::codex::connection::Codex连接;
use twinny_core::codex::goal_controller::{
    恢复请求错误, 目标启动参数, 目标控制事件, 目标控制器, 目标操作, 目标更新来源,
};

const 行上限: usize = 8 * 1024 * 1024;
const 队列上限: usize = 8;
const 输出条数上限: usize = 128;
const 输出字节上限: usize = 16 * 1024 * 1024;
const 写入超时: Duration = Duration::from_secs(10);

struct 配置 {
    codex: PathBuf,
    cwd: PathBuf,
    home: Option<PathBuf>,
    hook: Option<String>,
}

fn 解析参数() -> Result<配置, String> {
    let mut 参数 = std::env::args_os().skip(1);
    let (mut codex, mut cwd, mut home, mut hook) = (None, None, None, None);
    while let Some(键) = 参数.next() {
        let 值 = 参数.next().ok_or("missing option value")?;
        match 键.to_str() {
            Some("--codex") if codex.is_none() => codex = Some(PathBuf::from(值)),
            Some("--cwd") if cwd.is_none() => cwd = Some(PathBuf::from(值)),
            Some("--codex-home") if home.is_none() => home = Some(PathBuf::from(值)),
            Some("--bash-hook") if hook.is_none() => {
                hook = Some(值.into_string().map_err(|_| "invalid hook encoding")?)
            }
            _ => return Err("unknown or duplicate option".into()),
        }
    }
    Ok(配置 {
        codex: codex.ok_or("missing --codex")?,
        cwd: cwd.ok_or("missing --cwd")?,
        home,
        hook,
    })
}

// 单独的阻塞线程允许调用方关闭管道或停止读取时，异步运行时仍能回收子进程。
fn 输入线程(发送: mpsc::Sender<Result<Value, &'static str>>) {
    std::thread::spawn(move || {
        let mut 输入 = BufReader::new(io::stdin().lock());
        loop {
            let mut 行 = Vec::new();
            let 读取 = (&mut 输入)
                .take((行上限 + 1) as u64)
                .read_until(b'\n', &mut 行);
            let 消息 = match 读取 {
                Ok(0) => break,
                Ok(_) if 行.len() > 行上限 => Err("input line too large"),
                Ok(_) if 行.last() != Some(&b'\n') => Err("incomplete input line"),
                Ok(_) => serde_json::from_slice(&行).map_err(|_| "invalid input JSON"),
                Err(_) => Err("input read failed"),
            };
            let 失败 = 消息.is_err();
            if 发送.blocking_send(消息).is_err() || 失败 {
                break;
            }
        }
    });
}

fn 输出线程(
    mut 接收: mpsc::Receiver<Vec<u8>>,
    完成: oneshot::Sender<Result<(), ()>>,
    字节: Arc<AtomicUsize>,
) {
    std::thread::spawn(move || {
        let mut 输出 = io::stdout().lock();
        let 结果 = (|| -> io::Result<()> {
            while let Some(行) = 接收.blocking_recv() {
                输出.write_all(&行)?;
                输出.write_all(b"\n")?;
                输出.flush()?;
                字节.fetch_sub(行.len(), Ordering::AcqRel);
            }
            Ok(())
        })();
        let _ = 完成.send(结果.map_err(|_| ()));
    });
}

fn 输出(
    发送: &mpsc::Sender<Vec<u8>>,
    字节: &AtomicUsize,
    消息: Value,
) -> Result<(), &'static str> {
    let 行 = serde_json::to_vec(&消息).map_err(|_| "output encoding failed")?;
    let 大小 = 行.len();
    let mut 当前 = 字节.load(Ordering::Acquire);
    loop {
        let 新值 = 当前
            .checked_add(大小)
            .filter(|n| *n <= 输出字节上限)
            .ok_or("output backlog too large")?;
        match 字节.compare_exchange_weak(当前, 新值, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => break,
            Err(值) => 当前 = 值,
        }
    }
    if 发送.try_send(行).is_err() {
        字节.fetch_sub(大小, Ordering::AcqRel);
        return Err("output unavailable or backlog full");
    }
    Ok(())
}

fn 解析目标参数(消息: &Value) -> Result<目标启动参数, String> {
    let 对象 = 消息.as_object().ok_or("invalid goal command")?;
    if 对象.len() != 6 {
        return Err("invalid goal command".into());
    }
    let 字符串 = |键: &str| {
        对象
            .get(键)
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .ok_or_else(|| format!("invalid {键}"))
    };
    let 操作 = 字符串("operationId")?;
    let 线程 = 字符串("threadId")?;
    let 动作 = 对象
        .get("action")
        .and_then(Value::as_object)
        .ok_or("invalid action")?;
    let 动作 = match 动作.get("type").and_then(Value::as_str) {
        Some("get") if 动作.len() == 1 => 目标操作::获取,
        Some("recover") if 动作.len() == 1 => 目标操作::恢复跟踪,
        Some("set") if 动作.len() == 2 => 目标操作::设置 {
            objective: 动作
                .get("objective")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .ok_or("invalid objective")?
                .to_owned(),
        },
        _ => return Err("invalid action".into()),
    };
    let 超时 = |键: &str| {
        对象
            .get(键)
            .and_then(Value::as_u64)
            .filter(|n| *n > 0)
            .map(Duration::from_millis)
            .ok_or_else(|| format!("invalid {键}"))
    };
    Ok(目标启动参数 {
        操作,
        线程,
        动作,
        请求超时: 超时("requestTimeoutMs")?,
        完成超时: 对象
            .get("completionTimeoutMs")
            .and_then(Value::as_u64)
            .map(Duration::from_millis)
            .ok_or("invalid completionTimeoutMs")?,
    })
}

fn 转换目标事件(
    事件: 目标控制事件, 用时: Option<Duration>
) -> (String, String, bool, Value) {
    match 事件 {
        目标控制事件::轮次开始 {
            操作, 线程, 轮次
        } => (
            线程,
            操作,
            false,
            json!({"type":"turnStarted","turnId":轮次}),
        ),
        目标控制事件::目标变化 {
            操作,
            线程,
            目标,
            已清除,
            来源,
            轮次,
        } => (
            线程,
            操作,
            false,
            json!({"type":"changed","goal":目标,"cleared":已清除,"source":match 来源 { 目标更新来源::通知 => "notification", 目标更新来源::快照 => "snapshot" },"turnId":轮次}),
        ),
        目标控制事件::消息 {
            操作,
            线程,
            标识,
            内容,
            阶段,
        } => (
            线程,
            操作,
            false,
            json!({"type":"message","itemId":标识,"text":内容,"phase":阶段}),
        ),
        目标控制事件::结果 {
            操作,
            线程,
            状态,
            轮次,
            轮次状态,
            目标,
            文本,
        } => {
            let (结果状态, 错误) = match (状态.as_str(), 轮次状态.as_deref()) {
                ("complete", _) => ("completed", None),
                ("cleared", _) => ("interrupted", Some("Goal cleared".to_owned())),
                ("paused", Some("interrupted")) => ("interrupted", Some("Goal paused".to_owned())),
                ("paused", Some("completed")) => ("completed", None),
                ("paused", Some("failed")) => (
                    "failed",
                    Some("Turn failed while Goal was paused".to_owned()),
                ),
                ("paused", _) => (
                    "failed",
                    Some("Paused Goal turn status is unknown".to_owned()),
                ),
                ("blocked" | "usageLimited" | "budgetLimited", _) => {
                    ("failed", Some(format!("Goal ended with status {状态}")))
                }
                _ => {
                    return (
                        线程,
                        操作,
                        true,
                        json!({"type":"failure","message":"Unknown Goal terminal status"}),
                    );
                }
            };
            let mut 结果 = json!({"threadId":线程,"text":文本,"status":结果状态});
            if let Some(轮次) = &轮次 {
                结果["turnId"] = json!(轮次);
            }
            if let Some(错误) = 错误 {
                结果["error"] = json!(错误);
            }
            if let Some(用时) = 用时 {
                结果["durationMs"] = json!(u64::try_from(用时.as_millis()).unwrap_or(u64::MAX));
            }
            (
                线程,
                操作,
                true,
                json!({"type":"result","result":结果,"goalStatus":状态,"turnStatus":轮次状态,"goal":目标}),
            )
        }
        目标控制事件::失败 {
            操作,
            线程,
            代码,
            原因,
        } => (
            线程,
            操作,
            true,
            json!({"type":"failure","code":代码.as_str(),"message":原因}),
        ),
        目标控制事件::可重试错误 {
            操作, 线程, 参数
        } => (
            线程,
            操作,
            false,
            json!({"type":"retryableError","params":参数}),
        ),
        目标控制事件::上游错误 {
            操作, 线程, 参数
        } => {
            let 消息 = 参数
                .get("message")
                .and_then(Value::as_str)
                .or_else(|| 参数.pointer("/error/message").and_then(Value::as_str))
                .or_else(|| 参数.get("additionalDetails").and_then(Value::as_str))
                .or_else(|| 参数.get("additional_details").and_then(Value::as_str))
                .unwrap_or("Codex app-server reported an error");
            (
                线程,
                操作,
                true,
                json!({"type":"upstreamError","code":"CODEX_THREAD_GOAL_FAILED","message":消息,"params":参数}),
            )
        }
        目标控制事件::上游 { .. } | 目标控制事件::服务端请求 { .. } => {
            unreachable!("上游事件单独转发")
        }
    }
}

struct 跟踪 {
    操作: String,
    开始: Instant,
}

fn 恢复错误(错误: 恢复请求错误) -> Value {
    let 代码 = match 错误 {
        恢复请求错误::租约失权 => "GOAL_RECOVERY_LEASE_LOST",
        恢复请求错误::目标缺失 => "CODEX_THREAD_GOAL_MISSING",
        恢复请求错误::不支持 => "GOAL_RECOVERY_UNSUPPORTED",
        恢复请求错误::拒绝 => "CODEX_THREAD_GOAL_FAILED",
        恢复请求错误::结果未知 => "CODEX_THREAD_GOAL_OUTCOME_UNKNOWN",
        恢复请求错误::快照无效 => "GOAL_RECOVERY_INVALID_SNAPSHOT",
        恢复请求错误::不可用 => "GOAL_RECOVERY_UNAVAILABLE",
        恢复请求错误::已关闭 => "GOAL_RECOVERY_CLOSED",
    };
    json!({"code":代码,"message":错误.to_string()})
}

async fn 运行(
    配置: 配置,
    mut 输入: mpsc::Receiver<Result<Value, &'static str>>,
    输出队列: &mpsc::Sender<Vec<u8>>,
    字节: &AtomicUsize,
    输出结束: &mut oneshot::Receiver<Result<(), ()>>,
    输出已结束: &mut bool,
) -> Result<(), String> {
    let 进程 = AppServerProcess::启动并配置_bash_钩子(
        &配置.codex,
        &配置.cwd,
        配置.home.as_deref(),
        配置.hook.as_deref(),
    )
    .await
    .map_err(|e| e.to_string())?;
    let (连接, 上游) = Codex连接::启动(进程);
    let (控制, mut 事件流) = 目标控制器::启动(连接.clone(), 上游);
    let mut 初始化请求: Option<Value> = None;
    let mut 初始化成功 = false;
    let mut 已初始化 = false;
    let mut 活动 = HashMap::<String, 跟踪>::new();
    let mut 上游已结束 = false;
    let mut 关闭任务 = None;
    let mut 退出成功 = None;
    let mut 事件已结束 = false;
    let (恢复发送, mut 恢复接收) = mpsc::channel::<(String, Value)>(64);
    let mut 恢复请求编号 = HashSet::<String>::new();
    let mut 待输出恢复响应 = VecDeque::<(String, Value)>::new();
    let 结果 = loop {
        // 控制器在完成请求前已将水位内事件加入同一队列。先消费队列，
        // 不能把入队当作调用侧已处理；输入仍需公平调度以便回复审批。
        if 事件流.is_empty()
            && let Some((编号, 值)) = 待输出恢复响应.pop_front()
        {
            恢复请求编号.remove(&编号);
            if 值["command"] == "goal/recoveryLeaseLost"
                && 值["result"]["tracked"] == true
                && let (Some(线程), Some(操作)) =
                    (值["threadId"].as_str(), 值["operationId"].as_str())
                && 活动.get(线程).is_some_and(|项| 项.操作 == 操作)
            {
                活动.remove(线程);
            }
            if let Err(e) = 输出(输出队列, 字节, 值) {
                break Err(e.into());
            }
            if 事件已结束 && 恢复请求编号.is_empty() {
                break match 退出成功 {
                    Some(true) => Ok(()),
                    Some(false) => Err("upstream exited unsuccessfully".into()),
                    None if 关闭任务.is_some() => Ok(()),
                    None => Err("controller stopped; outcome unknown".into()),
                };
            }
            continue;
        }
        tokio::select! {
            _ = &mut *输出结束 => { *输出已结束 = true; break Err("output closed".to_owned()); },
            事件 = 事件流.recv(), if !事件已结束 => match 事件 {
                Some(目标控制事件::上游 { 事件: AppServerEvent::Response(v), .. }) => {
                    if 初始化请求.as_ref().is_some_and(|id| v.get("id") == Some(id)) {
                        初始化成功 = v.get("result").is_some() && v.get("error").is_none();
                        初始化请求 = None;
                    }
                    if let Err(e) = 输出(输出队列, 字节, json!({"type":"upstream","message":v})) { break Err(e.into()); }
                },
                Some(目标控制事件::上游 { 事件: AppServerEvent::Notification(v) | AppServerEvent::Message(v) | AppServerEvent::ServerRequest(v), .. })
                | Some(目标控制事件::服务端请求 { 请求: v, .. }) => {
                    if let Err(e) = 输出(输出队列, 字节, json!({"type":"upstream","message":v})) { break Err(e.into()); }
                },
                Some(目标控制事件::上游 { 事件: AppServerEvent::Stderr(s), .. }) => {
                    if let Err(e) = 输出(输出队列, 字节, json!({"type":"stderr","message":s})) { break Err(e.into()); }
                },
                Some(目标控制事件::上游 { 事件: AppServerEvent::StderrClosed, .. }) => {},
                Some(目标控制事件::上游 { 事件: AppServerEvent::StdoutClosed, .. }) => {},
                Some(目标控制事件::上游 { 事件: AppServerEvent::Exited(status), .. }) => {
                    if let Err(e) = 输出(输出队列, 字节, json!({"type":"exit","code":status.code()})) { break Err(e.into()); }
                    退出成功 = Some(status.success());
                },
                Some(事件) => {
                    let 用时 = match &事件 {
                        目标控制事件::结果 { 线程, 操作, .. } => 活动.get(线程).filter(|项| &项.操作 == 操作).map(|项| 项.开始.elapsed()),
                        _ => None,
                    };
                    let (线程, 操作, 已结束, 内容) = 转换目标事件(事件, 用时);
                    if 已结束 && 活动.get(&线程).is_some_and(|项| 项.操作 == 操作) { 活动.remove(&线程); }
                    if let Err(e) = 输出(输出队列, 字节, json!({"type":"goal/event","operationId":操作,"threadId":线程,"event":内容})) { break Err(e.into()); }
                },
                None => {
                    上游已结束 = true;
                    事件已结束 = true;
                    if !恢复请求编号.is_empty() { continue; }
                    break match 退出成功 {
                        Some(true) => Ok(()),
                        Some(false) => Err("upstream exited unsuccessfully".into()),
                        None if 关闭任务.is_some() => Ok(()),
                        None => Err("controller stopped; outcome unknown".into()),
                    };
                },
            },
            Some((编号, 值)) = 恢复接收.recv() => {
                待输出恢复响应.push_back((编号, 值));
            },
            消息 = 输入.recv(), if 关闭任务.is_none() && 退出成功.is_none() => match 消息 {
                None => { let 控制 = 控制.clone(); 关闭任务 = Some(tokio::spawn(async move { 控制.关闭().await })); },
                Some(Err(错误)) => break Err(错误.into()),
                Some(Ok(消息)) => match 消息.get("type").and_then(Value::as_str) {
                    Some("close") if 消息.as_object().is_some_and(|o| o.len() == 1) => { let 控制 = 控制.clone(); 关闭任务 = Some(tokio::spawn(async move { 控制.关闭().await })); },
                    Some("send") if 消息.as_object().is_some_and(|o| o.len() == 2) && 消息.get("message").is_some_and(Value::is_object) => {
                        let 原始 = 消息["message"].clone();
                        let 方法 = 原始.get("method").and_then(Value::as_str);
                        let 初始化编号 = if 方法 == Some("initialize") { 原始.get("id").cloned() } else { None };
                        let 完成初始化 = 方法 == Some("initialized") && 初始化成功;
                        let 写入 = tokio::select! {
                            _ = &mut *输出结束 => { *输出已结束 = true; break Err("output closed".into()); },
                            结果 = tokio::time::timeout(写入超时, 连接.发送原始(原始)) => 结果,
                        };
                        match 写入 {
                            Ok(Ok(())) => {
                                if 初始化编号.is_some() { 初始化请求 = 初始化编号; 初始化成功 = false; 已初始化 = false; }
                                if 完成初始化 { 已初始化 = true; }
                            },
                            Ok(Err(错误)) => break Err(错误.to_string()),
                            Err(_) => break Err("upstream write timed out; outcome unknown".into()),
                        }
                    },
                    Some("goal/start") => {
                        let 操作 = 消息.get("operationId").and_then(Value::as_str).unwrap_or("").to_owned();
                        let 线程 = 消息.get("threadId").and_then(Value::as_str).unwrap_or("").to_owned();
                        let 参数 = 解析目标参数(&消息);
                        let 开始 = Instant::now();
                        let 回应 = match 参数 {
                            Err(e) => Err(e),
                            Ok(_) if !已初始化 => Err("connection is not initialized".into()),
                            Ok(_) if 活动.contains_key(&线程) || 活动.values().any(|项| 项.操作 == 操作) => Err("operation or thread is already tracked".into()),
                            Ok(参数) => 控制.开始(参数).await,
                        };
                        let 输出值 = match 回应 {
                            Ok(()) => { 活动.insert(线程.clone(), 跟踪 { 操作: 操作.clone(), 开始 }); json!({"type":"goal/started","operationId":操作,"threadId":线程}) },
                            Err(e) => json!({"type":"goal/rejected","operationId":操作,"threadId":线程,"message":e}),
                        };
                        if let Err(e) = 输出(输出队列, 字节, 输出值) { break Err(e.into()); }
                    },
                    Some(种类 @ ("goal/recoveryRequest" | "goal/recoveryBegin" | "goal/recoveryReady" | "goal/recoveryLeaseLost")) => {
                        let 操作 = 消息.get("operationId").and_then(Value::as_str).unwrap_or("").to_owned();
                        let 线程 = 消息.get("threadId").and_then(Value::as_str).unwrap_or("").to_owned();
                        let 编号 = 消息.get("requestId").and_then(Value::as_str).unwrap_or("").to_owned();
                        if 编号.is_empty() || 编号.len() > 1024 { break Err("invalid recovery requestId".into()); }
                        if 恢复请求编号.contains(&编号) { break Err("duplicate recovery requestId".into()); }
                        let 长度正确 = 消息.as_object().is_some_and(|对象| 对象.len() == if 种类 == "goal/recoveryRequest" { 7 } else { 4 });
                        let 请求有效 = 种类 != "goal/recoveryRequest" || (消息.get("method").and_then(Value::as_str).is_some_and(|方法| !方法.is_empty()) && 消息.get("params").is_some_and(Value::is_object) && 消息.get("requestTimeoutMs").and_then(Value::as_u64).is_some_and(|超时| 超时 > 0));
                        let 错误 = if 操作.is_empty() || 线程.is_empty() || !长度正确 || !请求有效 { Some("invalid recovery command") }
                            else if !活动.get(&线程).is_some_and(|项| 项.操作 == 操作) { Some("operation is not tracked for this thread") }
                            else if 恢复请求编号.len() >= 64 { Some("too many recovery commands") } else { None };
                        if let Some(错误) = 错误 {
                            let 值 = json!({"type":"goal/recoveryResponse","requestId":编号,"operationId":操作,"threadId":线程,"command":种类,"error":{"code":"GOAL_RECOVERY_UNAVAILABLE","message":错误}});
                            if let Err(e) = 输出(输出队列, 字节, 值) { break Err(e.into()); }
                        } else {
                            恢复请求编号.insert(编号.clone());
                            let 控制 = 控制.clone();
                            let 发送 = 恢复发送.clone();
                            let 种类 = 种类.to_owned();
                            tokio::spawn(async move {
                                let 结果: Result<Value, Value> = match 种类.as_str() {
                                    "goal/recoveryRequest" => 控制.恢复请求(线程.clone(), 消息["method"].as_str().unwrap().to_owned(), 消息["params"].clone(), Duration::from_millis(消息["requestTimeoutMs"].as_u64().unwrap())).await.map_err(恢复错误),
                                    "goal/recoveryBegin" => 控制.开始恢复激活周期(线程.clone()).await.map(|()| json!({})).map_err(|_| json!({"code":"GOAL_RECOVERY_UNAVAILABLE","message":"Recovery activation is unavailable"})),
                                    "goal/recoveryReady" => 控制.恢复就绪(线程.clone()).await.map(|()| json!({})).map_err(|_| json!({"code":"GOAL_RECOVERY_UNAVAILABLE","message":"Recovery is not ready"})),
                                    "goal/recoveryLeaseLost" => 控制.恢复租约失权(线程.clone()).await.map(|已跟踪| json!({"tracked":已跟踪})).map_err(|_| json!({"code":"GOAL_RECOVERY_CLOSED","message":"Recovery controller is closed"})),
                                    _ => unreachable!(),
                                };
                                let mut 值 = json!({"type":"goal/recoveryResponse","requestId":编号,"operationId":操作,"threadId":线程,"command":种类});
                                match 结果 { Ok(结果) => 值["result"] = 结果, Err(错误) => 值["error"] = 错误 }
                                let _ = 发送.send((编号, 值)).await;
                            });
                        }
                    },
                    Some("goal/stop") => {
                        let 操作 = 消息.get("operationId").and_then(Value::as_str).unwrap_or("").to_owned();
                        let 线程 = 消息.get("threadId").and_then(Value::as_str).unwrap_or("").to_owned();
                        let 值 = if 操作.is_empty() || 线程.is_empty() || 消息.as_object().is_none_or(|o| o.len() != 3) {
                            json!({"type":"goal/rejected","operationId":操作,"threadId":线程,"message":"invalid stop command"})
                        } else if 活动.get(&线程).is_some_and(|当前| 当前.操作 != 操作) {
                            json!({"type":"goal/rejected","operationId":操作,"threadId":线程,"message":"operation does not match thread"})
                        } else {
                            let 已跟踪 = if 活动.contains_key(&线程) { match 控制.结束跟踪(线程.clone()).await { Ok(v) => v, Err(e) => break Err(e) } } else { false };
                            活动.remove(&线程);
                            json!({"type":"goal/stopped","operationId":操作,"threadId":线程,"tracked":已跟踪})
                        };
                        if let Err(e) = 输出(输出队列, 字节, 值) { break Err(e.into()); }
                    },
                    _ => break Err("invalid bridge command".into()),
                },
            },

        }
    };
    let 回收 = if let Some(任务) = 关闭任务 {
        任务
            .await
            .map_err(|e| e.to_string())
            .and_then(|结果| 结果.map_err(|e| e.to_string()))
    } else if 上游已结束 {
        Ok(())
    } else {
        控制.关闭().await.map_err(|e| e.to_string())
    };
    match (结果, 回收) {
        (Err(e), Err(回收错误)) => Err(format!("{e}; cleanup failed: {回收错误}")),
        (Err(e), _) => Err(e),
        (Ok(()), Err(e)) => Err(format!("cleanup failed: {e}")),
        (Ok(()), Ok(_)) => Ok(()),
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let (输入发送, 输入) = mpsc::channel(队列上限);
    输入线程(输入发送);
    let (输出发送, 输出接收) = mpsc::channel(输出条数上限);
    let 字节 = Arc::new(AtomicUsize::new(0));
    let (完成发送, mut 完成) = oneshot::channel();
    输出线程(输出接收, 完成发送, Arc::clone(&字节));
    let mut 输出已结束 = false;
    let 结果 = match 解析参数() {
        Ok(配置) => 运行(配置, 输入, &输出发送, &字节, &mut 完成, &mut 输出已结束).await,
        Err(e) => Err(e),
    };
    let 失败 = 结果.is_err();
    if let Err(e) = 结果 {
        let _ = 输出(&输出发送, &字节, json!({"type":"error","message":e}));
    }
    drop(输出发送);
    // 若客户端不再读取，不能无限等待输出线程。
    let 输出成功 =
        !输出已结束 && matches!(tokio::time::timeout(写入超时, 完成).await, Ok(Ok(Ok(()))));
    if 失败 || !输出成功 {
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn 零完成超时表示无限且请求超时必须为正() {
        let mut 命令 = json!({"type":"goal/start","operationId":"op","threadId":"thread","action":{"type":"get"},"requestTimeoutMs":1000,"completionTimeoutMs":0});
        let 参数 = 解析目标参数(&命令).unwrap();
        assert_eq!(参数.完成超时, Duration::ZERO);
        命令["requestTimeoutMs"] = json!(0);
        assert!(解析目标参数(&命令).is_err());
        命令["requestTimeoutMs"] = json!(1000);
        命令.as_object_mut().unwrap().remove("completionTimeoutMs");
        assert!(解析目标参数(&命令).is_err());
    }

    #[test]
    fn 目标终态映射为原有轮次结果() {
        for (目标状态, 轮次状态, 预期状态, 预期错误) in [
            ("complete", Some("failed"), "completed", None),
            ("paused", Some("completed"), "completed", None),
            (
                "paused",
                Some("interrupted"),
                "interrupted",
                Some("Goal paused"),
            ),
            (
                "paused",
                Some("failed"),
                "failed",
                Some("Turn failed while Goal was paused"),
            ),
            (
                "paused",
                None,
                "failed",
                Some("Paused Goal turn status is unknown"),
            ),
            ("cleared", None, "interrupted", Some("Goal cleared")),
            (
                "blocked",
                None,
                "failed",
                Some("Goal ended with status blocked"),
            ),
            (
                "usageLimited",
                None,
                "failed",
                Some("Goal ended with status usageLimited"),
            ),
            (
                "budgetLimited",
                None,
                "failed",
                Some("Goal ended with status budgetLimited"),
            ),
        ] {
            let 事件 = 目标控制事件::结果 {
                操作: "op".into(),
                线程: "thread".into(),
                状态: 目标状态.into(),
                轮次: Some("turn".into()),
                轮次状态: 轮次状态.map(str::to_owned),
                目标: None,
                文本: "answer".into(),
            };
            let (线程, 操作, 结束, 值) = 转换目标事件(事件, Some(Duration::from_millis(42)));
            assert_eq!((线程.as_str(), 操作.as_str(), 结束), ("thread", "op", true));
            assert_eq!(值["result"]["threadId"], "thread");
            assert_eq!(值["result"]["turnId"], "turn");
            assert_eq!(值["result"]["text"], "answer");
            assert_eq!(值["result"]["status"], 预期状态);
            assert_eq!(值["result"]["durationMs"], 42);
            assert_eq!(值["result"].get("error").and_then(Value::as_str), 预期错误);
        }
    }

    #[test]
    fn 不可重试上游错误保留为错误而非成功结果() {
        let (_, _, 结束, 值) = 转换目标事件(
            目标控制事件::上游错误 {
                操作: "op".into(),
                线程: "thread".into(),
                参数: json!({"error":{"message":"failure"},"willRetry":false}),
            },
            None,
        );
        assert!(结束);
        assert_eq!(值["type"], "upstreamError");
        assert_eq!(值["code"], "CODEX_THREAD_GOAL_FAILED");
        assert_eq!(值["message"], "failure");
        assert_eq!(值["params"]["error"]["message"], "failure");
        assert!(值.get("result").is_none());
    }
}
