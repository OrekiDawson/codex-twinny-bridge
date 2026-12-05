use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex};

use serde_json::{Value, json};
use thiserror::Error;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot};

use super::app_server::{AppServerEvent, AppServerProcess};

const 命令容量: usize = 64;
const 事件容量: usize = 16;
const 待回复上限: usize = 64;
const 外部待回复上限: usize = 32;
const 客户端编号字节上限: usize = 4096;
const 事件积压上限: usize = 64;
const 事件积压字节上限: usize = 8 * 1024 * 1024;

#[derive(Error)]
pub enum 连接错误 {
    #[error("Codex connection stopped; the request outcome may be unknown")]
    已断开,
    #[error("Codex rejected the request")]
    远端(Value),
    #[error("Codex returned an invalid response")]
    响应无效,
    #[error("Too many Codex requests are awaiting responses")]
    请求过多,
    #[error("Codex event backlog exceeded its limit; the connection was closed")]
    事件积压,
    #[error("The server request is no longer pending")]
    服务端请求不存在,
    #[error("Invalid or duplicate client message")]
    客户端消息无效,
    #[error("Failed to clean up Codex process")]
    回收失败(String),
}

impl std::fmt::Debug for 连接错误 {
    fn fmt(&self, 格式: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::已断开 => 格式.write_str("已断开"),
            Self::远端(_) => 格式.write_str("远端([REDACTED])"),
            Self::响应无效 => 格式.write_str("响应无效"),
            Self::请求过多 => 格式.write_str("请求过多"),
            Self::事件积压 => 格式.write_str("事件积压"),
            Self::服务端请求不存在 => 格式.write_str("服务端请求不存在"),
            Self::客户端消息无效 => 格式.write_str("客户端消息无效"),
            Self::回收失败(_) => 格式.write_str("回收失败([REDACTED])"),
        }
    }
}

enum 命令 {
    请求 {
        方法: String,
        参数: Value,
        回复: oneshot::Sender<Result<带事件水位的响应, 连接错误>>,
    },
    回复服务端 {
        编号: Value,
        内容: 服务端回复,
        回复: oneshot::Sender<Result<(), 连接错误>>,
    },
    原始发送 {
        消息: Value,
        回复: oneshot::Sender<Result<(), 连接错误>>,
    },
}

enum 待处理回复 {
    内部(oneshot::Sender<Result<带事件水位的响应, 连接错误>>),
    客户端(Value),
}

enum 服务端回复 {
    结果(Value),
    错误 {
        代码: i64,
        消息: String,
        数据: Option<Value>,
    },
}

/// 单一任务管理进程与并发请求；结果不确定的请求不会自动重试。
/// 从连接启动起持续消费有界事件队列，包括初始化期间的事件。
/// 消费者必须及时读取事件；积压超过限制时连接关闭，待处理请求失败。
#[derive(Clone)]
pub struct Codex连接 {
    命令: mpsc::Sender<命令>,
    关闭请求: mpsc::Sender<oneshot::Sender<Result<(), 连接错误>>>,
}

/// 未读事件在内部队列和接收通道中共享字节额度，读取或丢弃后释放。
pub struct Codex事件接收器(
    mpsc::Receiver<(u64, AppServerEvent, OwnedSemaphorePermit)>,
    Arc<Mutex<HashSet<String>>>,
);

/// 水位覆盖连接自启动以来、读取此响应之前已读取的全部事件。
pub struct 带事件水位的响应 {
    pub 结果: Result<Value, 连接错误>,
    pub 事件水位: u64,
}

impl Codex事件接收器 {
    pub async fn recv(&mut self) -> Option<AppServerEvent> {
        self.recv带序号().await.map(|(_, 事件)| 事件)
    }

    /// 从连接启动时开始调用；按序应用事件，并仅在应用完成后推进已应用水位。
    /// 不要与会丢弃序号的 `recv` 混用，否则无法证明水位连续。
    pub async fn recv带序号(&mut self) -> Option<(u64, AppServerEvent)> {
        self.0.recv().await.map(|(序号, 事件, _额度)| {
            if let AppServerEvent::Response(消息) = &事件
                && let Some(编号) = 消息.get("id")
            {
                self.1.lock().expect("client IDs").remove(&编号.to_string());
            }
            (序号, 事件)
        })
    }
}

impl Codex连接 {
    pub fn 启动(进程: AppServerProcess) -> (Self, Codex事件接收器) {
        let (命令发送, 命令接收) = mpsc::channel(命令容量);
        let (关闭发送, 关闭接收) = mpsc::channel(1);
        let (事件发送, 事件接收) = mpsc::channel(事件容量);
        let 客户端编号 = Arc::new(Mutex::new(HashSet::new()));
        tokio::spawn(运行连接(
            进程,
            命令接收,
            关闭接收,
            事件发送,
            客户端编号.clone(),
        ));
        (
            Self {
                命令: 命令发送,
                关闭请求: 关闭发送,
            },
            Codex事件接收器(事件接收, 客户端编号),
        )
    }

    pub async fn 请求(&self, 方法: &str, 参数: Value) -> Result<Value, 连接错误> {
        self.请求带事件水位(方法, 参数).await?.结果
    }

    /// 响应可先返回；控制器须在已应用水位达到响应水位后再应用响应。
    /// 等待屏障时须继续驱动事件，并处理需要回复的服务端请求；
    /// 调用方须限制尚未应用的响应数量。远端错误同样携带水位。
    pub async fn 请求带事件水位(
        &self,
        方法: &str,
        参数: Value,
    ) -> Result<带事件水位的响应, 连接错误> {
        let (发送, 接收) = oneshot::channel();
        self.命令
            .send(命令::请求 {
                方法: 方法.into(),
                参数,
                回复: 发送,
            })
            .await
            .map_err(|_| 连接错误::已断开)?;
        接收.await.map_err(|_| 连接错误::已断开)?
    }

    pub async fn 回复服务端(&self, 编号: Value, 结果: Value) -> Result<(), 连接错误> {
        let (发送, 接收) = oneshot::channel();
        self.命令
            .send(命令::回复服务端 {
                编号,
                内容: 服务端回复::结果(结果),
                回复: 发送,
            })
            .await
            .map_err(|_| 连接错误::已断开)?;
        接收.await.map_err(|_| 连接错误::已断开)?
    }

    /// 发送外部客户端的 JSON-RPC；客户端请求编号与内部请求隔离，响应按事件流顺序交付。
    pub async fn 发送原始(&self, 消息: Value) -> Result<(), 连接错误> {
        let (发送, 接收) = oneshot::channel();
        self.命令
            .send(命令::原始发送 {
                消息, 回复: 发送
            })
            .await
            .map_err(|_| 连接错误::已断开)?;
        接收.await.map_err(|_| 连接错误::已断开)?
    }

    /// 使用上游 JSON-RPC 错误回复拒绝或无法完成的服务端请求。
    pub async fn 回复服务端错误(
        &self,
        编号: Value,
        代码: i64,
        消息: String,
        数据: Option<Value>,
    ) -> Result<(), 连接错误> {
        let (发送, 接收) = oneshot::channel();
        self.命令
            .send(命令::回复服务端 {
                编号,
                内容: 服务端回复::错误 {
                    代码, 消息, 数据
                },
                回复: 发送,
            })
            .await
            .map_err(|_| 连接错误::已断开)?;
        接收.await.map_err(|_| 连接错误::已断开)?
    }

    pub async fn 关闭(&self) -> Result<(), 连接错误> {
        let (发送, 接收) = oneshot::channel();
        self.关闭请求
            .send(发送)
            .await
            .map_err(|_| 连接错误::已断开)?;
        接收.await.map_err(|_| 连接错误::已断开)?
    }
}

async fn 运行连接(
    mut 进程: AppServerProcess,
    mut 命令接收: mpsc::Receiver<命令>,
    mut 关闭接收: mpsc::Receiver<oneshot::Sender<Result<(), 连接错误>>>,
    事件发送: mpsc::Sender<(u64, AppServerEvent, OwnedSemaphorePermit)>,
    客户端编号: Arc<Mutex<HashSet<String>>>,
) {
    let mut 下一编号 = 1_u64;
    let mut 待回复: HashMap<u64, 待处理回复> = HashMap::new();
    let mut 待处理服务端请求 = HashSet::new();
    let mut 关闭回复 = None;
    let mut 待发送事件 = VecDeque::<(u64, AppServerEvent, OwnedSemaphorePermit)>::new();
    let mut 事件序号 = 0_u64;
    let 事件额度 = Arc::new(Semaphore::new(事件积压字节上限));
    let mut 事件溢出 = false;
    let mut 流已结束 = false;
    '连接循环: loop {
        tokio::select! {
            关闭 = 关闭接收.recv() => { 关闭回复 = 关闭; break; },
            命令 = 命令接收.recv() => match 命令 {
                Some(命令::请求 { 方法, 参数, mut 回复 }) => {
                    if 流已结束 {
                        let _ = 回复.send(Err(连接错误::已断开));
                        continue;
                    }
                    if 回复.is_closed() {
                        continue;
                    }
                    if 待回复.len() >= 待回复上限 {
                        let _ = 回复.send(Err(连接错误::请求过多));
                        // 已取消请求仍可能在上游执行。耗尽容量时关闭连接，避免永久占用。
                        if 待回复.values().any(|回复| matches!(回复, 待处理回复::内部(回复) if 回复.is_closed())) { break; }
                        continue;
                    }
                    let 编号 = 下一编号;
                    let Some(后续编号) = 下一编号.checked_add(1) else { break };
                    下一编号 = 后续编号;
                    let 消息 = json!({ "id": 编号, "method": 方法, "params": 参数 });
                    let 结果 = tokio::select! {
                        结果 = 进程.send(&消息) => 结果,
                        关闭 = 关闭接收.recv() => { 关闭回复 = 关闭; break '连接循环; },
                        _ = 事件发送.closed() => break '连接循环,
                        _ = 回复.closed() => break '连接循环,
                    };
                    if 结果.is_err() { break; }
                    待回复.insert(编号, 待处理回复::内部(回复));
                }
                Some(命令::原始发送 { mut 消息, mut 回复 }) => {
                    if 流已结束 { let _ = 回复.send(Err(连接错误::已断开)); continue; }
                    if 回复.is_closed() { continue; }
                    let Some(对象) = 消息.as_object_mut() else { let _ = 回复.send(Err(连接错误::客户端消息无效)); continue; };
                    let 方法 = 对象.get("method").and_then(Value::as_str).filter(|方法| !方法.is_empty()).is_some();
                    if 方法 && (对象.contains_key("result") || 对象.contains_key("error")) {
                        let _ = 回复.send(Err(连接错误::客户端消息无效)); continue;
                    }
                    if 方法 && 对象.get("id").and_then(Value::as_str).is_some_and(|编号| 编号.len() > 客户端编号字节上限) {
                        let _ = 回复.send(Err(连接错误::客户端消息无效)); continue;
                    }
                    let 原始编号 = 对象.get("id").cloned();
                    let 编号有效 = 原始编号.as_ref().is_some_and(|值| 值.is_string() || 值.is_i64() || 值.is_u64());
                    let mut 待登记 = None;
                    if 方法 && let Some(原始编号) = 原始编号.clone() {
                        if !编号有效 || 客户端编号.lock().expect("client IDs").contains(&原始编号.to_string()) {
                            let _ = 回复.send(Err(连接错误::客户端消息无效)); continue;
                        }
                        if 待回复.len() >= 待回复上限 || 待回复.values().filter(|项| matches!(项, 待处理回复::客户端(_))).count() >= 外部待回复上限 { let _ = 回复.send(Err(连接错误::请求过多)); continue; }
                        let 编号 = 下一编号;
                        let Some(后续编号) = 下一编号.checked_add(1) else { break };
                        下一编号 = 后续编号;
                        对象.insert("id".into(), json!(编号));
                        待登记 = Some((编号, 原始编号));
                    } else if !方法 {
                        let Some(编号) = 原始编号.filter(|_| 编号有效) else { let _ = 回复.send(Err(连接错误::客户端消息无效)); continue; };
                        let 合法 = (对象.contains_key("result") ^ 对象.contains_key("error"))
                            && (!对象.contains_key("error") || 对象.get("error").is_some_and(|错误| 错误.is_object() && 错误.get("code").is_some_and(Value::is_i64) && 错误.get("message").is_some_and(Value::is_string)));
                        if !合法 || !待处理服务端请求.remove(&编号.to_string()) {
                            let _ = 回复.send(Err(连接错误::客户端消息无效)); continue;
                        }
                    }
                    let 结果 = tokio::select! {
                        结果 = 进程.send(&消息) => 结果,
                        关闭 = 关闭接收.recv() => { 关闭回复 = 关闭; break '连接循环; },
                        _ = 事件发送.closed() => break '连接循环,
                        _ = 回复.closed() => break '连接循环,
                    };
                    if 结果.is_err() { let _ = 回复.send(Err(连接错误::已断开)); break; }
                    if let Some((编号, 原始编号)) = 待登记 {
                        客户端编号.lock().expect("client IDs").insert(原始编号.to_string());
                        待回复.insert(编号, 待处理回复::客户端(原始编号));
                    }
                    let _ = 回复.send(Ok(()));
                }
                Some(命令::回复服务端 { 编号, 内容, mut 回复 }) => {
                    if 流已结束 {
                        let _ = 回复.send(Err(连接错误::已断开));
                        continue;
                    }
                    if 回复.is_closed() {
                        continue;
                    }
                    if !待处理服务端请求.remove(&编号.to_string()) {
                        let _ = 回复.send(Err(连接错误::服务端请求不存在));
                        continue;
                    }
                    let 消息 = match 内容 {
                        服务端回复::结果(结果) => json!({ "id": 编号, "result": 结果 }),
                        服务端回复::错误 { 代码, 消息, 数据 } => {
                            let mut 错误 = json!({ "code": 代码, "message": 消息 });
                            if let Some(数据) = 数据 { 错误["data"] = 数据; }
                            json!({ "id": 编号, "error": 错误 })
                        }
                    };
                    let 结果 = tokio::select! {
                        结果 = 进程.send(&消息) => 结果,
                        关闭 = 关闭接收.recv() => { 关闭回复 = 关闭; break '连接循环; },
                        _ = 事件发送.closed() => break '连接循环,
                        _ = 回复.closed() => break '连接循环,
                    };
                    if 结果.is_err() { let _ = 回复.send(Err(连接错误::已断开)); break; }
                    let _ = 回复.send(Ok(()));
                }
                None => break,
            },
            许可 = 事件发送.reserve(), if !待发送事件.is_empty() => {
                let Ok(许可) = 许可 else { break };
                let 事件 = 待发送事件.pop_front().expect("pending event");
                许可.send(事件);
                if 流已结束 && 待发送事件.is_empty() { break; }
            },
            事件 = 进程.next_event(), if !流已结束 => match 事件 {
                Ok(AppServerEvent::Response(mut 消息)) => {
                    let Some(编号) = 消息.get("id").and_then(Value::as_u64) else { break };
                    let Some(回复) = 待回复.remove(&编号) else { break };
                    let Some(对象) = 消息.as_object_mut() else { break };
                    if let 待处理回复::客户端(原始编号) = 回复 {
                        if !(对象.contains_key("result") ^ 对象.contains_key("error")) { break; }
                        对象.insert("id".into(), 原始编号);
                        if !加入事件(&mut 待发送事件, &事件额度, &mut 事件序号, AppServerEvent::Response(消息)) { 事件溢出 = true; break; }
                        continue;
                    }
                    let 待处理回复::内部(回复) = 回复 else { unreachable!() };
                    let 结果 = match (对象.remove("result"), 对象.remove("error")) {
                        (Some(结果), None) => Ok(结果),
                        (None, Some(错误)) if 错误.is_object() => Err(连接错误::远端(错误)),
                        _ => { let _ = 回复.send(Err(连接错误::响应无效)); break; },
                    };
                    let _ = 回复.send(Ok(带事件水位的响应 { 结果, 事件水位: 事件序号 }));
                }
                Ok(AppServerEvent::ServerRequest(消息)) => {
                    let Some(编号) = 消息.get("id").filter(|id| id.is_string() || id.is_i64() || id.is_u64()) else { break };
                    if !待处理服务端请求.insert(编号.to_string()) || 待处理服务端请求.len() > 待回复上限 { break; }
                    let 事件 = AppServerEvent::ServerRequest(消息);
                    if !加入事件(&mut 待发送事件, &事件额度, &mut 事件序号, 事件) { 事件溢出 = true; break; }
                }
                Ok(事件) => {
                    if let AppServerEvent::Notification(消息) = &事件
                        && 消息.get("method").and_then(Value::as_str) == Some("serverRequest/resolved")
                        && let Some(编号) = 消息.pointer("/params/requestId")
                    {
                        待处理服务端请求.remove(&编号.to_string());
                    }
                    if matches!(事件, AppServerEvent::StdoutClosed) {
                        流已结束 = true;
                        待回复.clear();
                        if !加入事件(&mut 待发送事件, &事件额度, &mut 事件序号, 事件) { 事件溢出 = true; break; }
                        // stdout 关闭可能先于正常退出；短暂等待真实退出码，再回收仍存活的进程树。
                        let 状态 = tokio::time::timeout(std::time::Duration::from_millis(250), async {
                            loop {
                                if let Some(状态) = 进程.try_wait().await? { break Ok::<_, super::app_server::AppServerError>(状态); }
                                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                            }
                        }).await;
                        if let Ok(Ok(状态)) = 状态
                            && !加入事件(&mut 待发送事件, &事件额度, &mut 事件序号, AppServerEvent::Exited(状态))
                        { 事件溢出 = true; break; }
                        let _ = 进程.terminate_and_wait().await;
                        continue;
                    }
                    if matches!(事件, AppServerEvent::Exited(_)) {
                        流已结束 = true;
                        待回复.clear();
                        let _ = 进程.terminate_and_wait().await;
                    }
                    if !加入事件(&mut 待发送事件, &事件额度, &mut 事件序号, 事件) { 事件溢出 = true; break; }
                },
                Err(_) => break,
            },
            _ = 事件发送.closed() => break,
        }
    }
    if 事件溢出 {
        for (_, 回复) in 待回复.drain() {
            if let 待处理回复::内部(回复) = 回复 {
                let _ = 回复.send(Err(连接错误::事件积压));
            }
        }
    }
    drop(待回复);
    drop(命令接收);
    drop(关闭接收);
    let 清理结果 = 进程
        .terminate_and_wait()
        .await
        .map(|_| ())
        .map_err(|error| 连接错误::回收失败(error.to_string()));
    if let Some(回复) = 关闭回复 {
        let _ = 回复.send(清理结果);
    }
    // 已发布的响应水位可能覆盖内部队列；进程回收后仍按序交付这些事件。
    while let Some(事件) = 待发送事件.pop_front() {
        if 事件发送.send(事件).await.is_err() {
            break;
        }
    }
}

fn 加入事件(
    队列: &mut VecDeque<(u64, AppServerEvent, OwnedSemaphorePermit)>,
    额度: &Arc<Semaphore>,
    序号: &mut u64,
    事件: AppServerEvent,
) -> bool {
    let 字节 = match &事件 {
        AppServerEvent::Notification(值)
        | AppServerEvent::ServerRequest(值)
        | AppServerEvent::Response(值)
        | AppServerEvent::Message(值) => match serde_json::to_vec(值) {
            Ok(编码) => 编码.len(),
            Err(_) => return false,
        },
        AppServerEvent::Stderr(值) => 值.len(),
        _ => 0,
    };
    if 队列.len() >= 事件积压上限 || 字节 > 事件积压字节上限 {
        return false;
    }
    let Ok(许可) = Arc::clone(额度).try_acquire_many_owned(字节 as u32) else {
        return false;
    };
    let Some(下一序号) = 序号.checked_add(1) else {
        return false;
    };
    *序号 = 下一序号;
    队列.push_back((下一序号, 事件, 许可));
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::codex::app_server::tests::test_app_server;
    use std::time::Duration;

    #[tokio::test]
    async fn 溢出关闭仍交付已发布水位覆盖的事件() {
        let 进程 = test_app_server(
            r#"$req=[Console]::In.ReadLine(); for ($i=0; $i -lt 20; $i++) { [Console]::Out.WriteLine('{"method":"notice"}') }; [Console]::Out.WriteLine('{"id":1,"result":{}}'); for ($i=0; $i -lt 100; $i++) { [Console]::Out.WriteLine('{"method":"notice"}') }; Start-Sleep -Seconds 60"#,
            r#"IFS= read -r req; i=0; while [ "$i" -lt 20 ]; do printf '%s\n' '{"method":"notice"}'; i=$((i+1)); done; printf '%s\n' '{"id":1,"result":{}}'; i=0; while [ "$i" -lt 100 ]; do printf '%s\n' '{"method":"notice"}'; i=$((i+1)); done; exec sleep 60"#,
        ).await;
        let (连接, mut 事件) = Codex连接::启动(进程);
        let 响应 = tokio::time::timeout(
            Duration::from_secs(10),
            连接.请求带事件水位("target", json!({})),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(响应.事件水位, 20);
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert!(matches!(
            连接.请求("after-overflow", json!({})).await,
            Err(连接错误::已断开)
        ));
        for 序号 in 1..=响应.事件水位 {
            let (实际, _) = tokio::time::timeout(Duration::from_secs(10), 事件.recv带序号())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(实际, 序号);
        }
    }

    #[tokio::test]
    async fn 外部编号在事件取出前保持占用并限制长度() {
        let 进程 = test_app_server(
            r#"$first=[Console]::In.ReadLine() | ConvertFrom-Json; [Console]::Out.WriteLine('{"id":'+$first.id+',"result":{}}'); $barrier=[Console]::In.ReadLine() | ConvertFrom-Json; [Console]::Out.WriteLine('{"id":'+$barrier.id+',"result":{}}'); $last=[Console]::In.ReadLine() | ConvertFrom-Json; [Console]::Out.WriteLine('{"id":'+$last.id+',"result":{}}'); Start-Sleep -Seconds 60"#,
            r#"IFS= read -r first; printf '%s\n' '{"id":1,"result":{}}'; IFS= read -r barrier; printf '%s\n' '{"id":2,"result":{}}'; IFS= read -r last; printf '%s\n' '{"id":3,"result":{}}'; exec sleep 60"#,
        ).await;
        let (连接, mut 事件) = Codex连接::启动(进程);
        连接
            .发送原始(json!({"id":"same","method":"first"}))
            .await
            .unwrap();
        连接.请求("barrier", json!({})).await.unwrap();
        assert!(matches!(
            连接
                .发送原始(json!({"id":"same","method":"duplicate"}))
                .await,
            Err(连接错误::客户端消息无效)
        ));
        assert!(matches!(
            连接
                .发送原始(json!({"id":"x".repeat(4097),"method":"large"}))
                .await,
            Err(连接错误::客户端消息无效)
        ));
        assert!(
            matches!(事件.recv().await, Some(AppServerEvent::Response(值)) if 值["id"] == "same")
        );
        连接
            .发送原始(json!({"id":"same","method":"last"}))
            .await
            .unwrap();
        assert!(
            matches!(事件.recv().await, Some(AppServerEvent::Response(值)) if 值["id"] == "same")
        );
        连接.关闭().await.unwrap();
    }

    #[tokio::test]
    async fn 非法审批错误不消费待处理登记() {
        let 进程 = test_app_server(
            r#"[Console]::Out.WriteLine('{"id":"approval","method":"approval"}'); $reply=[Console]::In.ReadLine() | ConvertFrom-Json; if ($reply.error.code -ne -1 -or $reply.error.message -ne 'no') { exit 2 }; [Console]::Out.WriteLine('{"method":"verified"}'); Start-Sleep -Seconds 60"#,
            r#"printf '%s\n' '{"id":"approval","method":"approval"}'; IFS= read -r reply; case "$reply" in *'"code":-1'*'"message":"no"'*) ;; *) exit 2;; esac; printf '%s\n' '{"method":"verified"}'; exec sleep 60"#,
        ).await;
        let (连接, mut 事件) = Codex连接::启动(进程);
        assert!(matches!(
            事件.recv().await,
            Some(AppServerEvent::ServerRequest(_))
        ));
        for 错误 in [
            json!({}),
            json!({"code":1.5,"message":"no"}),
            json!({"code":-1,"message":1}),
        ] {
            assert!(matches!(
                连接.发送原始(json!({"id":"approval","error":错误})).await,
                Err(连接错误::客户端消息无效)
            ));
        }
        连接
            .发送原始(json!({"id":"approval","error":{"code":-1,"message":"no"}}))
            .await
            .unwrap();
        assert!(
            matches!(事件.recv().await, Some(AppServerEvent::Notification(值)) if 值["method"] == "verified")
        );
        连接.关闭().await.unwrap();
    }

    #[tokio::test]
    async fn 外部请求满额仍保留内部请求容量() {
        let 进程 = test_app_server(
            r#"for ($i=0; $i -lt 32; $i++) { $null=[Console]::In.ReadLine() }; $inner=[Console]::In.ReadLine() | ConvertFrom-Json; [Console]::Out.WriteLine('{"id":'+$inner.id+',"result":{"ok":true}}'); Start-Sleep -Seconds 60"#,
            r#"i=0; while [ "$i" -lt 32 ]; do IFS= read -r request; i=$((i+1)); done; IFS= read -r inner; printf '%s\n' '{"id":33,"result":{"ok":true}}'; exec sleep 60"#,
        ).await;
        let (连接, _事件) = Codex连接::启动(进程);
        for 编号 in 0..32 {
            连接
                .发送原始(json!({"id":编号,"method":"external"}))
                .await
                .unwrap();
        }
        assert!(matches!(
            连接.发送原始(json!({"id":99,"method":"external"})).await,
            Err(连接错误::请求过多)
        ));
        assert_eq!(
            连接.请求("internal", json!({})).await.unwrap(),
            json!({"ok":true})
        );
        连接.关闭().await.unwrap();
    }

    #[tokio::test]
    async fn 外部请求与内部请求共用连接并按序还原编号() {
        let 进程 = test_app_server(
            r#"$a=[Console]::In.ReadLine() | ConvertFrom-Json; $b=[Console]::In.ReadLine() | ConvertFrom-Json; [Console]::Out.WriteLine('{"method":"before"}'); [Console]::Out.WriteLine('{"id":' + $a.id + ',"error":{"code":-1,"message":"rejected"}}'); [Console]::Out.WriteLine('{"method":"after"}'); [Console]::Out.WriteLine('{"id":' + $b.id + ',"result":{"ok":true}}'); Start-Sleep -Seconds 60"#,
            r#"IFS= read -r a; IFS= read -r b; printf '%s\n' '{"method":"before"}' '{"id":1,"error":{"code":-1,"message":"rejected"}}' '{"method":"after"}' '{"id":2,"result":{"ok":true}}'; exec sleep 60"#,
        ).await;
        let (连接, mut 事件) = Codex连接::启动(进程);
        连接
            .发送原始(json!({"id":1,"method":"outer","params":{}}))
            .await
            .unwrap();
        assert!(matches!(
            连接.发送原始(json!({"id":1,"method":"duplicate"})).await,
            Err(连接错误::客户端消息无效)
        ));
        let 副本 = 连接.clone();
        let 内部 =
            tokio::spawn(async move { 副本.请求带事件水位("inner", json!({})).await.unwrap() });
        let 响应 = tokio::time::timeout(Duration::from_secs(10), 内部)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(响应.事件水位, 3);
        assert_eq!(响应.结果.unwrap(), json!({"ok":true}));
        let (_, 第一) = 事件.recv带序号().await.unwrap();
        let (_, 第二) = 事件.recv带序号().await.unwrap();
        let (_, 第三) = 事件.recv带序号().await.unwrap();
        assert!(matches!(第一, AppServerEvent::Notification(v) if v["method"] == "before"));
        assert!(
            matches!(第二, AppServerEvent::Response(v) if v == json!({"id":1,"error":{"code":-1,"message":"rejected"}}))
        );
        assert!(matches!(第三, AppServerEvent::Notification(v) if v["method"] == "after"));
        连接.关闭().await.unwrap();
    }

    #[tokio::test]
    async fn 原始通知和审批回复保留服务端编号() {
        let 进程 = test_app_server(
            r#"$n=[Console]::In.ReadLine() | ConvertFrom-Json; if ($n.method -ne 'initialized') { exit 3 }; [Console]::Out.WriteLine('{"id":"approval-1","method":"approve"}'); $r=[Console]::In.ReadLine() | ConvertFrom-Json; if ($r.id -ne 'approval-1' -or $r.result.decision -ne 'accept') { exit 4 }; [Console]::Out.WriteLine('{"method":"approved"}'); Start-Sleep -Seconds 60"#,
            r#"IFS= read -r n; case "$n" in *initialized*) ;; *) exit 3 ;; esac; printf '%s\n' '{"id":"approval-1","method":"approve"}'; IFS= read -r r; case "$r" in *approval-1*accept*) ;; *) exit 4 ;; esac; printf '%s\n' '{"method":"approved"}'; exec sleep 60"#,
        ).await;
        let (连接, mut 事件) = Codex连接::启动(进程);
        连接
            .发送原始(json!({"method":"initialized"}))
            .await
            .unwrap();
        let 请求 = tokio::time::timeout(Duration::from_secs(10), 事件.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(请求, AppServerEvent::ServerRequest(v) if v["id"] == "approval-1"));
        连接
            .发送原始(json!({"id":"approval-1","result":{"decision":"accept"}}))
            .await
            .unwrap();
        assert!(matches!(
            连接.发送原始(json!({"id":"approval-1","result":{}})).await,
            Err(连接错误::客户端消息无效)
        ));
        let 通知 = tokio::time::timeout(Duration::from_secs(10), 事件.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(通知, AppServerEvent::Notification(v) if v["method"] == "approved"));
        连接.关闭().await.unwrap();
    }

    #[tokio::test]
    async fn 标准输出关闭后保留真实退出码和已发送响应() {
        let 进程 = test_app_server(
            r#"$r=[Console]::In.ReadLine() | ConvertFrom-Json; [Console]::Out.WriteLine('{"id":' + $r.id + ',"result":{"ok":true}}'); exit 7"#,
            r#"IFS= read -r r; printf '%s\n' '{"id":1,"result":{"ok":true}}'; exit 7"#,
        ).await;
        let (连接, mut 事件) = Codex连接::启动(进程);
        连接
            .发送原始(json!({"id":"client","method":"probe"}))
            .await
            .unwrap();
        let mut 已响应 = false;
        let mut 退出码 = None;
        tokio::time::timeout(Duration::from_secs(10), async {
            while let Some(项) = 事件.recv().await {
                match 项 {
                    AppServerEvent::Response(v) => {
                        已响应 = v["id"] == "client" && v["result"]["ok"] == true
                    }
                    AppServerEvent::Exited(status) => {
                        退出码 = status.code();
                        break;
                    }
                    _ => {}
                }
            }
        })
        .await
        .unwrap();
        assert!(已响应);
        assert_eq!(退出码, Some(7));
    }

    #[tokio::test]
    async fn 接收通道未读事件占用额度直到读取或丢弃() {
        let 额度 = Arc::new(Semaphore::new(事件积压字节上限));
        let mut 队列 = VecDeque::new();
        let mut 序号 = 0;
        let (发送, 接收) = mpsc::channel(事件容量);
        let mut 接收 = Codex事件接收器(接收, Arc::new(Mutex::new(HashSet::new())));
        let 大事件 = || AppServerEvent::Stderr("x".repeat(5 * 1024 * 1024));
        assert!(加入事件(&mut 队列, &额度, &mut 序号, 大事件()));
        发送.send(队列.pop_front().unwrap()).await.unwrap();
        assert!(!加入事件(&mut 队列, &额度, &mut 序号, 大事件()));
        assert!(matches!(接收.recv().await, Some(AppServerEvent::Stderr(_))));
        assert!(加入事件(&mut 队列, &额度, &mut 序号, 大事件()));
        发送.send(队列.pop_front().unwrap()).await.unwrap();
        drop(接收);
        assert!(加入事件(&mut 队列, &额度, &mut 序号, 大事件()));
    }

    #[tokio::test]
    async fn 响应水位覆盖请求前积压和响应前通知() {
        let 进程 = test_app_server(
            r#"$prepare=[Console]::In.ReadLine() | ConvertFrom-Json; [Console]::Out.WriteLine('{"method":"before"}'); [Console]::Out.WriteLine('{"id":' + $prepare.id + ',"result":{}}'); $target=[Console]::In.ReadLine() | ConvertFrom-Json; for ($count=0; $count -lt 32; $count++) { [Console]::Out.WriteLine('{"method":"during"}') }; [Console]::Out.WriteLine('{"id":' + $target.id + ',"result":{"ok":true}}'); Start-Sleep -Seconds 60"#,
            r#"IFS= read -r prepare; printf '%s\n' '{"method":"before"}' '{"id":1,"result":{}}'; IFS= read -r target; count=0; while [ "$count" -lt 32 ]; do printf '%s\n' '{"method":"during"}'; count=$((count+1)); done; printf '%s\n' '{"id":2,"result":{"ok":true}}'; exec sleep 60"#,
        ).await;
        let (连接, mut 事件) = Codex连接::启动(进程);
        连接.请求("prepare", json!({})).await.unwrap();
        let 响应 = tokio::time::timeout(
            Duration::from_secs(10),
            连接.请求带事件水位("target", json!({})),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(响应.事件水位, 33);
        assert_eq!(响应.结果.unwrap(), json!({"ok":true}));
        for 预期 in 1..=响应.事件水位 {
            let (序号, 项) = tokio::time::timeout(Duration::from_secs(10), 事件.recv带序号())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(序号, 预期);
            assert!(matches!(项, AppServerEvent::Notification(_)));
        }
        连接.关闭().await.unwrap();
    }

    #[tokio::test]
    async fn 写入阻塞期间事件进入水位并保持先进先出() {
        let 进程 = test_app_server(
            r#"$stream=[Console]::OpenStandardInput(); $buffer=New-Object byte[] 4096; $read=0; while ($read -lt $buffer.Length) { $count=$stream.Read($buffer,$read,$buffer.Length-$read); if ($count -eq 0) { exit 2 }; $read += $count }; [Console]::Out.WriteLine('{"method":"notice","params":{"index":1}}'); [Console]::Out.WriteLine('{"method":"notice","params":{"index":2}}'); [Console]::Out.Flush(); Start-Sleep -Seconds 1; $remaining=New-Object byte[] 8192; do { $count=$stream.Read($remaining,0,$remaining.Length); if ($count -eq 0) { exit 3 } } while ($remaining[$count-1] -ne 10); [Console]::Out.WriteLine('{"method":"notice","params":{"index":3}}'); [Console]::Out.WriteLine('{"id":1,"result":{"ok":true}}'); Start-Sleep -Seconds 60"#,
            r#"dd bs=4096 count=1 of=/dev/null 2>/dev/null; printf '%s\n' '{"method":"notice","params":{"index":1}}' '{"method":"notice","params":{"index":2}}'; sleep 1; IFS= read -r rest; case "$rest" in x*) ;; *) exit 3;; esac; printf '%s\n' '{"method":"notice","params":{"index":3}}' '{"id":1,"result":{"ok":true}}'; exec sleep 60"#,
        ).await;
        let (连接, mut 事件) = Codex连接::启动(进程);
        let 请求连接 = 连接.clone();
        let 请求 = tokio::spawn(async move {
            请求连接
                .请求带事件水位("blocked", json!({"payload":"x".repeat(2 * 1024 * 1024)}))
                .await
        });
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(!请求.is_finished(), "夹具未阻塞请求写入");
        let 响应 = tokio::time::timeout(Duration::from_secs(15), 请求)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(响应.事件水位, 3);
        assert_eq!(响应.结果.unwrap(), json!({"ok":true}));
        for 预期 in 1..=3 {
            let (序号, 项) = tokio::time::timeout(Duration::from_secs(10), 事件.recv带序号())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(序号, 预期);
            assert!(
                matches!(项, AppServerEvent::Notification(value) if value["params"]["index"] == 预期)
            );
        }
        连接.关闭().await.unwrap();
    }

    #[tokio::test]
    #[ignore = "需要指定官方 Codex 可执行文件及隔离目录"]
    async fn 官方进程握手后可通过连接查询账户状态() {
        let 可执行文件 = std::env::var_os("TWINNY_TEST_CODEX").expect("Codex 可执行文件");
        let 主目录 = std::env::var_os("TWINNY_TEST_HOME").expect("隔离目录");
        let mut 进程 = AppServerProcess::spawn(
            &可执行文件,
            &std::env::temp_dir(),
            Some(std::path::Path::new(&主目录)),
        )
        .await
        .unwrap();
        进程
            .initialize(
                99,
                json!({"clientInfo":{"name":"twinny-test","version":"0.1.0"},"capabilities":null}),
            )
            .await
            .unwrap();
        let (连接, mut 事件) = Codex连接::启动(进程);
        let 消费者 = tokio::spawn(async move { while 事件.recv().await.is_some() {} });
        let 账户 = tokio::time::timeout(
            Duration::from_secs(20),
            连接.请求("account/read", json!({"refreshToken":false})),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(账户.get("account").is_some());
        连接.关闭().await.unwrap();
        消费者.await.unwrap();
    }

    #[tokio::test]
    async fn 并发请求按编号匹配乱序响应() {
        let 进程 = test_app_server(
            r#"$首个请求=[Console]::In.ReadLine() | ConvertFrom-Json; $第二个请求=[Console]::In.ReadLine() | ConvertFrom-Json; [Console]::Out.WriteLine('{"id":' + $第二个请求.id + ',"result":{"method":"' + $第二个请求.method + '"}}'); [Console]::Out.WriteLine('{"id":' + $首个请求.id + ',"result":{"method":"' + $首个请求.method + '"}}'); $第三个请求=[Console]::In.ReadLine() | ConvertFrom-Json; [Console]::Out.WriteLine('{"id":' + $第三个请求.id + ',"result":{"method":"' + $第三个请求.method + '"}}'); Start-Sleep -Seconds 60"#,
            r#"IFS= read -r first_request; IFS= read -r second_request; printf '%s\n' '{"id":2,"result":{"method":"second"}}' '{"id":1,"result":{"method":"first"}}'; IFS= read -r third_request; printf '%s\n' '{"id":3,"result":{"method":"third"}}'; exec sleep 60"#,
        ).await;
        let (连接, _事件) = Codex连接::启动(进程);
        let 第一连接 = 连接.clone();
        let 第一 = tokio::spawn(async move { 第一连接.请求("first", json!({})).await });
        tokio::time::sleep(Duration::from_millis(100)).await;
        let 第二连接 = 连接.clone();
        let 第二 = tokio::spawn(async move { 第二连接.请求("second", json!({})).await });
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(10), 第二)
                .await
                .unwrap()
                .unwrap()
                .unwrap(),
            json!({"method":"second"})
        );
        assert_eq!(第一.await.unwrap().unwrap(), json!({"method":"first"}));
        assert_eq!(
            连接.请求("third", json!({})).await.unwrap(),
            json!({"method":"third"})
        );
        连接.关闭().await.unwrap();
    }

    #[tokio::test]
    async fn 已发送请求的调用方取消后仍能处理后续响应() {
        let 进程 = test_app_server(
            r#"$首个请求=[Console]::In.ReadLine() | ConvertFrom-Json; [Console]::Out.WriteLine('{"method":"received"}'); $第二个请求=[Console]::In.ReadLine() | ConvertFrom-Json; [Console]::Out.WriteLine('{"id":' + $首个请求.id + ',"result":{}}'); [Console]::Out.WriteLine('{"id":' + $第二个请求.id + ',"result":{"ok":true}}'); Start-Sleep -Seconds 60"#,
            r#"IFS= read -r first_request; printf '%s\n' '{"method":"received"}'; IFS= read -r second_request; printf '%s\n' '{"id":1,"result":{}}' '{"id":2,"result":{"ok":true}}'; exec sleep 60"#,
        ).await;
        let (连接, mut 事件) = Codex连接::启动(进程);
        let 请求连接 = 连接.clone();
        let 请求 = tokio::spawn(async move { 请求连接.请求("first", json!({})).await });
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(10), 事件.recv())
                .await
                .unwrap(),
            Some(AppServerEvent::Notification(_))
        ));
        请求.abort();
        let _ = 请求.await;
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(10), 连接.请求("second", json!({})))
                .await
                .unwrap()
                .unwrap(),
            json!({"ok":true})
        );
        连接.关闭().await.unwrap();
    }

    #[tokio::test]
    async fn 无响应的已取消请求耗尽容量时关闭进程() {
        let 进程 = test_app_server(
            r#"for ($i=0; $i -lt 64; $i++) { $null=[Console]::In.ReadLine(); [Console]::Out.WriteLine('{"method":"received"}') }; Start-Sleep -Seconds 60"#,
            r#"i=0; while [ "$i" -lt 64 ]; do IFS= read -r request; printf '%s\n' '{"method":"received"}'; i=$((i+1)); done; exec sleep 60"#,
        ).await;
        let (连接, mut 事件) = Codex连接::启动(进程);
        for _ in 0..待回复上限 {
            let 请求连接 = 连接.clone();
            let 请求 = tokio::spawn(async move { 请求连接.请求("never", json!({})).await });
            assert!(matches!(
                tokio::time::timeout(Duration::from_secs(10), 事件.recv())
                    .await
                    .unwrap(),
                Some(AppServerEvent::Notification(_))
            ));
            请求.abort();
            let _ = 请求.await;
        }
        assert!(matches!(
            连接.请求("overflow", json!({})).await,
            Err(连接错误::请求过多)
        ));
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(10), 连接.请求("after", json!({})))
                .await
                .unwrap(),
            Err(连接错误::已断开)
        ));
    }

    #[tokio::test]
    async fn 关闭可中断阻塞的请求写入并回收进程() {
        let 进程 = test_app_server("Start-Sleep -Seconds 60", "exec sleep 60").await;
        let (连接, _事件) = Codex连接::启动(进程);
        let 请求连接 = 连接.clone();
        let 请求 = tokio::spawn(async move {
            请求连接
                .请求("test", json!({"payload":"x".repeat(2 * 1024 * 1024)}))
                .await
        });
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert!(!请求.is_finished(), "夹具未阻塞写入");
        tokio::time::timeout(Duration::from_secs(5), 连接.关闭())
            .await
            .expect("关闭被写入阻塞")
            .unwrap();
        assert!(matches!(请求.await.unwrap(), Err(连接错误::已断开)));
    }

    #[tokio::test]
    async fn 取消阻塞写入的请求会关闭不确定的连接() {
        let 进程 = test_app_server("Start-Sleep -Seconds 60", "exec sleep 60").await;
        let (连接, _事件) = Codex连接::启动(进程);
        let 请求连接 = 连接.clone();
        let 请求 = tokio::spawn(async move {
            请求连接
                .请求("test", json!({"payload":"x".repeat(2 * 1024 * 1024)}))
                .await
        });
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert!(!请求.is_finished(), "夹具未阻塞写入");
        请求.abort();
        let _ = 请求.await;
        let 结果 = tokio::time::timeout(Duration::from_secs(5), 连接.请求("other", json!({})))
            .await
            .expect("取消写入后连接仍被占用");
        assert!(matches!(结果, Err(连接错误::已断开)));
    }

    #[tokio::test]
    async fn 取消阻塞写入的审批回复会关闭不确定的连接() {
        let 进程 = test_app_server(
            r#"[Console]::Out.WriteLine('{"id":"approval-1","method":"item/commandExecution/requestApproval","params":{}}'); Start-Sleep -Seconds 60"#,
            r#"printf '%s\n' '{"id":"approval-1","method":"item/commandExecution/requestApproval","params":{}}'; exec sleep 60"#,
        ).await;
        let (连接, mut 事件) = Codex连接::启动(进程);
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(10), 事件.recv())
                .await
                .unwrap()
                .unwrap(),
            AppServerEvent::ServerRequest(_)
        ));
        let 回复连接 = 连接.clone();
        let 回复 = tokio::spawn(async move {
            回复连接
                .回复服务端(
                    json!("approval-1"),
                    json!({"payload":"x".repeat(2 * 1024 * 1024)}),
                )
                .await
        });
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert!(!回复.is_finished(), "夹具未阻塞写入");
        回复.abort();
        let _ = 回复.await;
        let 结果 = tokio::time::timeout(Duration::from_secs(5), 连接.请求("other", json!({})))
            .await
            .expect("取消审批回复后连接仍被占用");
        assert!(matches!(结果, Err(连接错误::已断开)));
    }

    #[tokio::test]
    async fn 已取消且尚未发送的请求不会执行() {
        let 进程 = test_app_server(
            r#"$request = [Console]::In.ReadLine() | ConvertFrom-Json; if ($request.method -ne 'safe' -or $request.id -ne 1) { exit 2 }; [Console]::Out.WriteLine('{"id":1,"result":{"ok":true}}'); Start-Sleep -Seconds 60"#,
            r#"IFS= read -r request; case "$request" in *'"method":"safe"'*'"id":1'*|*'"id":1'*'"method":"safe"'*) printf '%s\n' '{"id":1,"result":{"ok":true}}'; exec sleep 60 ;; *) exit 2 ;; esac"#,
        ).await;
        let (命令发送, 命令接收) = mpsc::channel(命令容量);
        let (关闭发送, 关闭接收) = mpsc::channel(1);
        let (事件发送, _事件接收) = mpsc::channel(事件容量);
        let (回复, 接收) = oneshot::channel();
        drop(接收);
        命令发送
            .send(命令::请求 {
                方法: "cancelled".into(),
                参数: json!({}),
                回复,
            })
            .await
            .unwrap();
        let 客户端编号 = Arc::new(Mutex::new(HashSet::new()));
        tokio::spawn(运行连接(
            进程,
            命令接收,
            关闭接收,
            事件发送,
            客户端编号.clone(),
        ));
        let 连接 = Codex连接 {
            命令: 命令发送,
            关闭请求: 关闭发送,
        };
        let 结果 = tokio::time::timeout(Duration::from_secs(10), 连接.请求("safe", json!({})))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(结果, json!({"ok": true}));
        连接.关闭().await.unwrap();
    }

    #[tokio::test]
    async fn 已取消且尚未发送的审批回复不会执行() {
        let 进程 = test_app_server(
            r#"[Console]::Out.WriteLine('{"id":"approval-1","method":"item/commandExecution/requestApproval","params":{}}'); $回复 = [Console]::In.ReadLine() | ConvertFrom-Json; if ($回复.id -ne 'approval-1' -or $回复.result.decision -ne 'decline') { exit 2 }; [Console]::Out.WriteLine('{"method":"verified"}'); Start-Sleep -Seconds 60"#,
            r#"printf '%s\n' '{"id":"approval-1","method":"item/commandExecution/requestApproval","params":{}}'; IFS= read -r reply; case "$reply" in *'"id":"approval-1"'*'"decision":"decline"'*|*'"decision":"decline"'*'"id":"approval-1"'*) ;; *) exit 2 ;; esac; printf '%s\n' '{"method":"verified"}'; exec sleep 60"#,
        ).await;
        let (连接, mut 事件) = Codex连接::启动(进程);
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(10), 事件.recv())
                .await
                .unwrap()
                .unwrap(),
            AppServerEvent::ServerRequest(_)
        ));
        let (回复, 接收) = oneshot::channel();
        连接
            .命令
            .try_send(命令::回复服务端 {
                编号: json!("approval-1"),
                内容: 服务端回复::结果(json!({"decision":"accept"})),
                回复,
            })
            .unwrap();
        drop(接收);
        连接
            .回复服务端(json!("approval-1"), json!({"decision":"decline"}))
            .await
            .unwrap();
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(10), 事件.recv()).await.unwrap().unwrap(),
            AppServerEvent::Notification(value) if value["method"] == "verified"
        ));
        连接.关闭().await.unwrap();
    }

    #[tokio::test]
    async fn 慢消费者不会丢失事件或中断连接() {
        let 进程 = test_app_server(
            r#"$null = [Console]::In.ReadLine(); for ($i=0; $i -lt 32; $i++) { [Console]::Out.WriteLine('{"method":"notice","params":{"index":' + $i + '}}') }; [Console]::Out.WriteLine('{"id":1,"result":{"ok":true}}'); Start-Sleep -Seconds 60"#,
            r#"IFS= read -r request; i=0; while [ "$i" -lt 32 ]; do printf '{"method":"notice","params":{"index":%s}}\n' "$i"; i=$((i+1)); done; printf '%s\n' '{"id":1,"result":{"ok":true}}'; exec sleep 60"#,
        ).await;
        let (连接, mut 事件) = Codex连接::启动(进程);
        let 请求连接 = 连接.clone();
        let 请求 = tokio::spawn(async move { 请求连接.请求("test", json!({})).await });
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(10), 请求)
                .await
                .unwrap()
                .unwrap()
                .unwrap(),
            json!({"ok":true})
        );
        for 索引 in 0..32 {
            let 消息 = tokio::time::timeout(Duration::from_secs(10), 事件.recv())
                .await
                .unwrap()
                .unwrap();
            assert!(
                matches!(消息, AppServerEvent::Notification(value) if value["params"]["index"] == 索引)
            );
        }
        连接.关闭().await.unwrap();
    }

    #[tokio::test]
    async fn 服务端已解决通知释放审批容量并拒绝迟到回复() {
        let 进程 = test_app_server(
            r#"for ($i=0; $i -lt 65; $i++) { [Console]::Out.WriteLine('{"id":' + $i + ',"method":"item/commandExecution/requestApproval","params":{}}'); [Console]::Out.WriteLine('{"method":"serverRequest/resolved","params":{"threadId":"t","requestId":' + $i + '}}'); $request=[Console]::In.ReadLine() | ConvertFrom-Json; if ($request.method -ne 'ack') { exit 2 }; [Console]::Out.WriteLine('{"id":' + $request.id + ',"result":{}}') }; $request=[Console]::In.ReadLine() | ConvertFrom-Json; [Console]::Out.WriteLine('{"id":' + $request.id + ',"result":{"ok":true}}'); Start-Sleep -Seconds 60"#,
            r#"i=0; while [ "$i" -lt 65 ]; do printf '{"id":%s,"method":"item/commandExecution/requestApproval","params":{}}\n' "$i"; printf '{"method":"serverRequest/resolved","params":{"threadId":"t","requestId":%s}}\n' "$i"; IFS= read -r request; case "$request" in *'"method":"ack"'*) ;; *) exit 2;; esac; printf '{"id":%s,"result":{}}\n' "$((i+1))"; i=$((i+1)); done; IFS= read -r request; printf '%s\n' '{"id":66,"result":{"ok":true}}'; exec sleep 60"#,
        ).await;
        let (连接, mut 事件) = Codex连接::启动(进程);
        for 索引 in 0..65 {
            for _ in 0..2 {
                tokio::time::timeout(Duration::from_secs(10), 事件.recv())
                    .await
                    .unwrap()
                    .expect("审批事件丢失");
            }
            tokio::time::timeout(
                Duration::from_secs(10),
                连接.请求("ack", json!({"index":索引})),
            )
            .await
            .unwrap()
            .unwrap();
        }
        assert!(matches!(
            连接.回复服务端(json!(0), json!({})).await,
            Err(连接错误::服务端请求不存在)
        ));
        assert_eq!(
            连接.请求("probe", json!({})).await.unwrap(),
            json!({"ok":true})
        );
        连接.关闭().await.unwrap();
    }

    #[tokio::test]
    async fn 未解决审批超过上限时关闭连接() {
        let 进程 = test_app_server(
            r#"for ($i=0; $i -lt 65; $i++) { [Console]::Out.WriteLine('{"id":' + $i + ',"method":"item/commandExecution/requestApproval","params":{}}') }; Start-Sleep -Seconds 60"#,
            r#"i=0; while [ "$i" -lt 65 ]; do printf '{"id":%s,"method":"item/commandExecution/requestApproval","params":{}}\n' "$i"; i=$((i+1)); done; exec sleep 60"#,
        ).await;
        let (连接, mut 事件) = Codex连接::启动(进程);
        tokio::time::timeout(Duration::from_secs(10), async {
            while 事件.recv().await.is_some() {}
        })
        .await
        .expect("审批超限后连接未关闭");
        assert!(matches!(
            连接.请求("after", json!({})).await,
            Err(连接错误::已断开)
        ));
    }

    #[tokio::test]
    async fn 事件积压超过上限时请求失败并清理连接() {
        let 进程 = test_app_server(
            r#"$null=[Console]::In.ReadLine(); for ($i=0; $i -lt 100; $i++) { [Console]::Out.WriteLine('{"method":"notice"}') }; Start-Sleep -Seconds 60"#,
            r#"IFS= read -r request; i=0; while [ "$i" -lt 100 ]; do printf '%s\n' '{"method":"notice"}'; i=$((i+1)); done; exec sleep 60"#,
        ).await;
        let (连接, _事件) = Codex连接::启动(进程);
        let 结果 = tokio::time::timeout(Duration::from_secs(10), 连接.请求("test", json!({})))
            .await
            .unwrap();
        assert!(matches!(结果, Err(连接错误::事件积压)));
        assert!(matches!(
            连接.请求("after", json!({})).await,
            Err(连接错误::已断开)
        ));
    }

    #[tokio::test]
    async fn 事件未消费时进程退出仍释放待处理请求() {
        let 进程 = test_app_server(
            r#"$null=[Console]::In.ReadLine(); for ($i=0; $i -lt 32; $i++) { [Console]::Out.WriteLine('{"method":"notice"}') }; exit 0"#,
            r#"IFS= read -r request; i=0; while [ "$i" -lt 32 ]; do printf '%s\n' '{"method":"notice"}'; i=$((i+1)); done; exit 0"#,
        ).await;
        let (连接, _事件) = Codex连接::启动(进程);
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(10), 连接.请求("test", json!({})))
                .await
                .unwrap(),
            Err(连接错误::已断开)
        ));
        tokio::time::timeout(Duration::from_secs(10), 连接.关闭())
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn 服务端请求可返回结构化错误且不可重复回复() {
        let 进程 = test_app_server(
            r#"[Console]::Out.WriteLine('{"id":"approval-1","method":"item/tool/call","params":{}}'); $回复 = [Console]::In.ReadLine() | ConvertFrom-Json; if ($回复.id -ne 'approval-1' -or $回复.error.code -ne -32603 -or $回复.error.data.reason -ne 'denied' -or $null -ne $回复.result) { exit 2 }; [Console]::Out.WriteLine('{"method":"verified"}'); Start-Sleep -Seconds 60"#,
            r#"printf '%s\n' '{"id":"approval-1","method":"item/tool/call","params":{}}'; IFS= read -r reply; case "$reply" in *'"id":"approval-1"'*'"code":-32603'*'"reason":"denied"'*|*'"code":-32603'*'"reason":"denied"'*'"id":"approval-1"'*) ;; *) exit 2 ;; esac; printf '%s\n' '{"method":"verified"}'; exec sleep 60"#,
        ).await;
        let (连接, mut 事件) = Codex连接::启动(进程);
        let 请求 = tokio::time::timeout(Duration::from_secs(10), 事件.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(请求, AppServerEvent::ServerRequest(_)));
        连接
            .回复服务端错误(
                json!("approval-1"),
                -32603,
                "failed".into(),
                Some(json!({"reason":"denied"})),
            )
            .await
            .unwrap();
        assert!(matches!(
            连接.回复服务端(json!("approval-1"), json!({})).await,
            Err(连接错误::服务端请求不存在)
        ));
        assert!(
            matches!(tokio::time::timeout(Duration::from_secs(10), 事件.recv()).await.unwrap().unwrap(), AppServerEvent::Notification(value) if value["method"] == "verified")
        );
        连接.关闭().await.unwrap();
    }

    #[tokio::test]
    async fn 远端错误保留结构但不向日志泄露内容() {
        let 进程 = test_app_server(
            r#"$null = [Console]::In.ReadLine(); [Console]::Out.WriteLine('{"id":1,"error":{"code":-32000,"message":"sensitive-token"}}'); Start-Sleep -Seconds 60"#,
            r#"IFS= read -r request; printf '%s\n' '{"id":1,"error":{"code":-32000,"message":"sensitive-token"}}'; exec sleep 60"#,
        ).await;
        let (连接, _事件) = Codex连接::启动(进程);
        let 错误 = tokio::time::timeout(Duration::from_secs(10), 连接.请求("test", json!({})))
            .await
            .unwrap()
            .unwrap_err();
        assert!(!错误.to_string().contains("sensitive-token"));
        assert!(!format!("{错误:?}").contains("sensitive-token"));
        assert!(matches!(错误, 连接错误::远端(value) if value["message"] == "sensitive-token"));
        let 清理错误 = 连接错误::回收失败("sensitive-token".into());
        assert!(!清理错误.to_string().contains("sensitive-token"));
        assert!(!format!("{清理错误:?}").contains("sensitive-token"));
        连接.关闭().await.unwrap();
    }
}
