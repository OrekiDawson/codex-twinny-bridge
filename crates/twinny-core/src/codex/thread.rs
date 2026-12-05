use serde_json::{Map, Value, json};
use thiserror::Error;

use super::connection::{Codex连接, 连接错误};

#[derive(Debug, Error)]
pub enum 会话错误 {
    #[error(transparent)]
    连接(#[from] 连接错误),
    #[error("Codex returned a missing or unexpected thread ID")]
    会话标识无效,
    #[error("Thread-bound parameters cannot override threadId")]
    会话参数冲突,
    #[error("A turn ID is required")]
    轮次标识无效,
    #[error("Steer parameters cannot override expectedTurnId")]
    轮次参数冲突,
    #[error("Codex selected a different model for the thread")]
    模型不匹配 { 会话: String },
    #[error("Codex selected a different provider for the thread")]
    供应商不匹配 { 会话: String },
    #[error("Codex selected a different reasoning effort for the thread")]
    推理强度不匹配 { 会话: String },
}

/// 绑定上游确认的 Thread；状态、事件和 Goal 语义仍以上游为准。
#[derive(Clone)]
pub struct Codex会话 {
    连接: Codex连接,
    标识: String,
}

impl Codex会话 {
    /// 返回上游原始响应，避免丢失新版本协议字段。
    /// 设置不匹配时，上游可能已创建会话；错误携带其标识供调用方处理，不自动重试。
    pub async fn 新建(
        连接: Codex连接,
        参数: Map<String, Value>,
    ) -> Result<(Self, Value), 会话错误> {
        let 预期设置 = 预期模型设置::读取(&参数, true);
        let 响应 = 连接.请求("thread/start", Value::Object(参数)).await?;
        let 标识 = 响应
            .pointer("/thread/id")
            .and_then(Value::as_str)
            .filter(|标识| !标识.is_empty())
            .ok_or(会话错误::会话标识无效)?
            .to_owned();
        预期设置.校验(&标识, &响应)?;
        Ok((Self { 连接, 标识 }, 响应))
    }

    /// 重新绑定已有 Thread 时，以官方响应确认会话身份及显式选择的模型、供应商和推理强度。
    pub async fn 恢复(
        连接: Codex连接,
        标识: &str,
        参数: Map<String, Value>,
    ) -> Result<(Self, Value), 会话错误> {
        if 标识.is_empty() {
            return Err(会话错误::会话标识无效);
        }
        let 预期设置 = 预期模型设置::读取(&参数, false);
        let 响应 = 连接.请求("thread/resume", 绑定参数(标识, 参数)?).await?;
        if 响应.pointer("/thread/id").and_then(Value::as_str) != Some(标识) {
            return Err(会话错误::会话标识无效);
        }
        预期设置.校验(标识, &响应)?;
        Ok((
            Self {
                连接,
                标识: 标识.to_owned(),
            },
            响应,
        ))
    }

    pub fn 标识(&self) -> &str {
        &self.标识
    }

    pub async fn 开始轮次(&self, 参数: Map<String, Value>) -> Result<Value, 会话错误> {
        self.会话请求("turn/start", 参数).await
    }

    pub async fn 读取(&self, 参数: Map<String, Value>) -> Result<Value, 会话错误> {
        self.会话请求("thread/read", 参数).await
    }

    pub async fn 引导轮次(
        &self,
        轮次: &str,
        mut 参数: Map<String, Value>,
    ) -> Result<Value, 会话错误> {
        if 轮次.is_empty() {
            return Err(会话错误::轮次标识无效);
        }
        if 参数.contains_key("expectedTurnId") {
            return Err(会话错误::轮次参数冲突);
        }
        参数.insert("expectedTurnId".into(), Value::String(轮次.into()));
        self.会话请求("turn/steer", 参数).await
    }

    pub async fn 取消轮次(&self, 轮次: &str) -> Result<Value, 会话错误> {
        if 轮次.is_empty() {
            return Err(会话错误::轮次标识无效);
        }
        self.连接
            .请求(
                "turn/interrupt",
                json!({"threadId": self.标识, "turnId": 轮次}),
            )
            .await
            .map_err(Into::into)
    }

    pub async fn 查询目标(&self) -> Result<Value, 会话错误> {
        self.会话请求("thread/goal/get", Map::new()).await
    }

    pub async fn 设置目标(&self, 参数: Map<String, Value>) -> Result<Value, 会话错误> {
        self.会话请求("thread/goal/set", 参数).await
    }

    pub async fn 清除目标(&self, 参数: Map<String, Value>) -> Result<Value, 会话错误> {
        self.会话请求("thread/goal/clear", 参数).await
    }

    async fn 会话请求(
        &self,
        方法: &str,
        参数: Map<String, Value>,
    ) -> Result<Value, 会话错误> {
        Ok(self.连接.请求(方法, 绑定参数(&self.标识, 参数)?).await?)
    }
}

struct 预期模型设置 {
    模型: Option<String>,
    供应商: Option<String>,
    推理强度: Option<String>,
    允许同供应商模型回退: bool,
}

impl 预期模型设置 {
    fn 读取(参数: &Map<String, Value>, 支持模型回退: bool) -> Self {
        let 配置 = 参数.get("config").and_then(Value::as_object);
        Self {
            模型: 参数
                .get("model")
                .and_then(Value::as_str)
                .or_else(|| 配置.and_then(|值| 值.get("model")).and_then(Value::as_str))
                .map(str::to_owned),
            供应商: 参数
                .get("modelProvider")
                .and_then(Value::as_str)
                .or_else(|| {
                    配置
                        .and_then(|值| 值.get("model_provider"))
                        .and_then(Value::as_str)
                })
                .map(str::to_owned),
            推理强度: 配置
                .and_then(|配置| 配置.get("model_reasoning_effort"))
                .and_then(Value::as_str)
                .map(str::to_owned),
            允许同供应商模型回退: 支持模型回退
                && 参数
                    .get("allowProviderModelFallback")
                    .and_then(Value::as_bool)
                    == Some(true),
        }
    }

    fn 校验(&self, 标识: &str, 响应: &Value) -> Result<(), 会话错误> {
        if self
            .供应商
            .as_deref()
            .is_some_and(|值| 响应["modelProvider"].as_str() != Some(值))
        {
            return Err(会话错误::供应商不匹配 {
                会话: 标识.into()
            });
        }
        if !self.允许同供应商模型回退
            && self
                .模型
                .as_deref()
                .is_some_and(|值| 响应["model"].as_str() != Some(值))
        {
            return Err(会话错误::模型不匹配 {
                会话: 标识.into()
            });
        }
        if self
            .推理强度
            .as_deref()
            .is_some_and(|值| 响应["reasoningEffort"].as_str() != Some(值))
        {
            return Err(会话错误::推理强度不匹配 {
                会话: 标识.into()
            });
        }
        Ok(())
    }
}

fn 绑定参数(标识: &str, mut 参数: Map<String, Value>) -> Result<Value, 会话错误> {
    if 参数.contains_key("threadId") {
        return Err(会话错误::会话参数冲突);
    }
    参数.insert("threadId".into(), Value::String(标识.into()));
    Ok(Value::Object(参数))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::codex::{
        app_server::{AppServerEvent, tests::test_app_server},
        connection::Codex事件接收器,
    };
    use std::time::Duration;

    async fn 等待并消费<F: std::future::Future>(
        事件: &mut Codex事件接收器,
        操作: F,
    ) -> Option<F::Output> {
        tokio::pin!(操作);
        loop {
            tokio::select! {
                结果 = &mut 操作 => return Some(结果),
                事件 = 事件.recv() => match 事件 {
                    Some(AppServerEvent::ServerRequest(_)) | None => return None,
                    _ => {},
                },
            }
        }
    }

    async fn 清理已创建会话(
        连接: &Codex连接,
        事件: &mut Codex事件接收器,
        标识: &str,
    ) -> bool {
        let 归档 = 连接.请求("thread/archive", json!({"threadId":标识}));
        let 结果 = tokio::time::timeout(Duration::from_secs(10), async {
            tokio::pin!(归档);
            loop {
                tokio::select! {
                    结果 = &mut 归档 => return 结果.is_ok(),
                    项 = 事件.recv() => if 项.is_none() { return false },
                }
            }
        })
        .await
        .unwrap_or(false);
        let _ = 连接.关闭().await;
        结果
    }

    type 双会话结果 = (String, String, String, bool);
    type 双会话观察器 = (
        tokio::sync::oneshot::Sender<String>,
        tokio::sync::oneshot::Receiver<String>,
        tokio::sync::oneshot::Receiver<双会话结果>,
        tokio::sync::oneshot::Receiver<()>,
        tokio::task::JoinHandle<()>,
    );

    fn 观察双会话(
        mut 事件: Codex事件接收器,
        甲: String,
        乙: String,
        确认: Option<tokio::sync::mpsc::Sender<String>>,
    ) -> 双会话观察器 {
        let (目标发送, mut 目标接收) = tokio::sync::oneshot::channel::<String>();
        let (开始发送, 开始接收) = tokio::sync::oneshot::channel();
        let (完成发送, 完成接收) = tokio::sync::oneshot::channel();
        let (失败发送, 失败接收) = tokio::sync::oneshot::channel();
        let 消费者 = tokio::spawn(async move {
            let mut 开始发送 = Some(开始发送);
            let mut 完成发送 = Some(完成发送);
            let mut 失败发送 = Some(失败发送);
            let mut 目标 = None::<String>;
            let mut 目标接收中 = true;
            let mut 轮次输出 = std::collections::HashMap::<
                (String, String),
                (std::collections::VecDeque<u8>, bool),
            >::new();
            let mut 轮次状态 = std::collections::HashMap::<String, String>::new();
            let mut 甲轮次 = None::<String>;
            let mut 甲状态 = None::<String>;
            let mut 乙状态 = None::<String>;
            const 标记: &[u8] = b"TWINNY_SECOND_OK";
            loop {
                let 事件 = tokio::select! {
                    结果 = &mut 目标接收, if 目标接收中 => {
                        目标接收中 = false;
                        match 结果 {
                            Ok(编号) => 目标 = Some(编号),
                            Err(_) => { if let Some(发送) = 失败发送.take() { let _ = 发送.send(()); } }
                        }
                        if let Some(编号) = &目标 {
                            乙状态 = 轮次状态.get(编号).cloned();
                            if let (Some(甲状态), Some(乙状态)) = (&甲状态, &乙状态)
                                && let Some(发送) = 完成发送.take()
                            {
                                let 匹配 = 轮次输出.iter().any(|((轮次, _), (_, 匹配))| 轮次 == 编号 && *匹配);
                                let _ = 发送.send((甲状态.clone(), 乙状态.clone(), 编号.clone(), 匹配));
                            }
                        }
                        continue;
                    }
                    事件 = 事件.recv() => 事件,
                };
                let Some(事件) = 事件 else { break };
                if matches!(事件, AppServerEvent::ServerRequest(_)) {
                    if let Some(发送) = 失败发送.take() {
                        let _ = 发送.send(());
                    }
                    continue;
                }
                let AppServerEvent::Notification(消息) = 事件 else {
                    continue;
                };
                if let Some(确认) = &确认
                    && 消息["method"] == "test/consume"
                    && let Some(阶段) = 消息["params"]["stage"].as_str()
                    && 确认.try_send(阶段.to_owned()).is_err()
                    && let Some(发送) = 失败发送.take()
                {
                    let _ = 发送.send(());
                }
                let 参数 = &消息["params"];
                if 参数["threadId"] == 甲
                    && 消息["method"] == "turn/started"
                    && 甲轮次.is_none()
                    && let Some(编号) = 参数["turn"]["id"].as_str()
                {
                    甲轮次 = Some(编号.to_owned());
                    if let Some(发送) = 开始发送.take() {
                        let _ = 发送.send(编号.to_owned());
                    }
                }
                if 参数["threadId"] == 乙
                    && 消息["method"] == "item/agentMessage/delta"
                    && let (Some(轮次), Some(条目), Some(片段)) = (
                        参数["turnId"].as_str(),
                        参数["itemId"].as_str(),
                        参数["delta"].as_str(),
                    )
                    && (目标.is_none() || Some(轮次) == 目标.as_deref())
                {
                    let 键 = (轮次.to_owned(), 条目.to_owned());
                    if 轮次.len() > 1024
                        || 条目.len() > 1024
                        || (轮次输出.len() >= 64 && !轮次输出.contains_key(&键))
                    {
                        if let Some(发送) = 失败发送.take() {
                            let _ = 发送.send(());
                        }
                    } else {
                        let (窗口, 匹配) = 轮次输出.entry(键).or_default();
                        for 字节 in 片段.bytes() {
                            窗口.push_back(字节);
                            if 窗口.len() > 标记.len() {
                                窗口.pop_front();
                            }
                            if 窗口.len() == 标记.len()
                                && 窗口.iter().copied().eq(标记.iter().copied())
                            {
                                *匹配 = true;
                            }
                        }
                    }
                }
                if 消息["method"] == "turn/completed" {
                    if 参数["threadId"] == 甲 && 参数["turn"]["id"].as_str() == 甲轮次.as_deref()
                    {
                        甲状态 = 参数["turn"]["status"].as_str().map(str::to_owned);
                    } else if 参数["threadId"] == 乙
                        && let (Some(轮次), Some(状态)) =
                            (参数["turn"]["id"].as_str(), 参数["turn"]["status"].as_str())
                    {
                        if 轮次.len() > 1024
                            || 状态.len() > 1024
                            || (轮次状态.len() >= 64 && !轮次状态.contains_key(轮次))
                        {
                            if let Some(发送) = 失败发送.take() {
                                let _ = 发送.send(());
                            }
                        } else {
                            轮次状态.insert(轮次.to_owned(), 状态.to_owned());
                            if Some(轮次) == 目标.as_deref() {
                                乙状态 = Some(状态.to_owned());
                            }
                        }
                    }
                }
                if let (Some(甲状态), Some(乙状态), Some(乙轮次)) = (&甲状态, &乙状态, &目标)
                    && let Some(发送) = 完成发送.take()
                {
                    let 匹配 = 轮次输出
                        .iter()
                        .any(|((轮次, _), (_, 匹配))| 轮次 == 乙轮次 && *匹配);
                    let _ = 发送.send((甲状态.clone(), 乙状态.clone(), 乙轮次.clone(), 匹配));
                }
            }
        });
        (目标发送, 开始接收, 完成接收, 失败接收, 消费者)
    }

    #[tokio::test]
    async fn 目标交付前短增量突发按轮次和条目聚合() {
        let 进程 = test_app_server(
            r#"for ($i=0; $i -lt 100; $i++) { [Console]::Out.WriteLine('{"method":"item/agentMessage/delta","params":{"threadId":"b","turnId":"tb","itemId":"ib","delta":"x"}}') }; [Console]::Out.WriteLine('{"method":"item/agentMessage/delta","params":{"threadId":"b","turnId":"tb","itemId":"ib","delta":"TWINNY_SECOND_OK"}}'); [Console]::Out.WriteLine('{"method":"test/consume","params":{"stage":"burst"}}'); $req=[Console]::In.ReadLine() | ConvertFrom-Json; [Console]::Out.WriteLine('{"method":"turn/started","params":{"threadId":"a","turn":{"id":"ta"}}}'); [Console]::Out.WriteLine('{"method":"turn/completed","params":{"threadId":"a","turn":{"id":"ta","status":"interrupted"}}}'); [Console]::Out.WriteLine('{"method":"turn/completed","params":{"threadId":"b","turn":{"id":"tb","status":"completed"}}}'); [Console]::Out.WriteLine('{"id":'+$req.id+',"result":{}}'); Start-Sleep -Seconds 60"#,
            r#"i=0; while [ "$i" -lt 100 ]; do printf '%s\n' '{"method":"item/agentMessage/delta","params":{"threadId":"b","turnId":"tb","itemId":"ib","delta":"x"}}'; i=$((i+1)); done; printf '%s\n' '{"method":"item/agentMessage/delta","params":{"threadId":"b","turnId":"tb","itemId":"ib","delta":"TWINNY_SECOND_OK"}}' '{"method":"test/consume","params":{"stage":"burst"}}'; IFS= read -r req; printf '%s\n' '{"method":"turn/started","params":{"threadId":"a","turn":{"id":"ta"}}}' '{"method":"turn/completed","params":{"threadId":"a","turn":{"id":"ta","status":"interrupted"}}}' '{"method":"turn/completed","params":{"threadId":"b","turn":{"id":"tb","status":"completed"}}}' '{"id":1,"result":{}}'; exec sleep 60"#,
        ).await;
        let (连接, 事件) = Codex连接::启动(进程);
        let (确认发送, mut 确认接收) = tokio::sync::mpsc::channel(1);
        let (目标, _开始, 完成, mut 失败, 消费者) =
            观察双会话(事件, "a".into(), "b".into(), Some(确认发送));
        tokio::time::timeout(Duration::from_secs(10), async {
            assert_eq!(确认接收.recv().await.as_deref(), Some("burst"));
            assert!(失败.try_recv().is_err());
            目标.send("tb".into()).unwrap();
            连接.请求("continue", json!({})).await.unwrap();
            assert_eq!(
                完成.await.unwrap(),
                ("interrupted".into(), "completed".into(), "tb".into(), true)
            );
        })
        .await
        .unwrap();
        连接.关闭().await.unwrap();
        消费者.await.unwrap();
    }

    #[tokio::test]
    async fn 多会话命令绑定对应的官方标识() {
        let 进程 = test_app_server(
            r#"$a=[Console]::In.ReadLine() | ConvertFrom-Json; if ($a.method -ne 'thread/start') { exit 2 }; [Console]::Out.WriteLine('{"id":1,"result":{"thread":{"id":"a"}}}'); $b=[Console]::In.ReadLine() | ConvertFrom-Json; if ($b.method -ne 'thread/start') { exit 2 }; [Console]::Out.WriteLine('{"id":2,"result":{"thread":{"id":"b"}}}'); $c=[Console]::In.ReadLine() | ConvertFrom-Json; if ($c.method -ne 'turn/start' -or $c.params.threadId -ne 'a') { exit 2 }; [Console]::Out.WriteLine('{"id":3,"result":{"turn":{"id":"t1"}}}'); $d=[Console]::In.ReadLine() | ConvertFrom-Json; if ($d.method -ne 'turn/steer' -or $d.params.threadId -ne 'b' -or $d.params.expectedTurnId -ne 't2') { exit 2 }; [Console]::Out.WriteLine('{"id":4,"result":{"turnId":"t2"}}'); $e=[Console]::In.ReadLine() | ConvertFrom-Json; if ($e.method -ne 'turn/interrupt' -or $e.params.threadId -ne 'a' -or $e.params.turnId -ne 't1') { exit 2 }; [Console]::Out.WriteLine('{"id":5,"result":{}}'); Start-Sleep -Seconds 60"#,
            r#"IFS= read -r a; case "$a" in *'"method":"thread/start"'*) ;; *) exit 2;; esac; printf '%s\n' '{"id":1,"result":{"thread":{"id":"a"}}}'; IFS= read -r b; case "$b" in *'"method":"thread/start"'*) ;; *) exit 2;; esac; printf '%s\n' '{"id":2,"result":{"thread":{"id":"b"}}}'; IFS= read -r c; case "$c" in *'"method":"turn/start"'*'"threadId":"a"'*|*'"threadId":"a"'*'"method":"turn/start"'*) ;; *) exit 2;; esac; printf '%s\n' '{"id":3,"result":{"turn":{"id":"t1"}}}'; IFS= read -r d; case "$d" in *'"expectedTurnId":"t2"'*'"threadId":"b"'*'"method":"turn/steer"'*|*'"method":"turn/steer"'*'"expectedTurnId":"t2"'*'"threadId":"b"'*) ;; *) exit 2;; esac; printf '%s\n' '{"id":4,"result":{"turnId":"t2"}}'; IFS= read -r e; case "$e" in *'"threadId":"a"'*'"turnId":"t1"'*'"method":"turn/interrupt"'*|*'"method":"turn/interrupt"'*'"threadId":"a"'*'"turnId":"t1"'*) ;; *) exit 2;; esac; printf '%s\n' '{"id":5,"result":{}}'; exec sleep 60"#,
        ).await;
        let (连接, _事件) = Codex连接::启动(进程);
        tokio::time::timeout(Duration::from_secs(10), async {
            let (甲, _) = Codex会话::新建(连接.clone(), Map::new()).await.unwrap();
            let (乙, _) = Codex会话::新建(连接.clone(), Map::new()).await.unwrap();
            assert_eq!(甲.标识(), "a");
            assert_eq!(乙.标识(), "b");
            let 冲突 = json!({"threadId":"b", "input":[]})
                .as_object()
                .unwrap()
                .clone();
            assert!(matches!(
                甲.开始轮次(冲突).await,
                Err(会话错误::会话参数冲突)
            ));
            let 冲突 = json!({"input":[], "expectedTurnId":"other"})
                .as_object()
                .unwrap()
                .clone();
            assert!(matches!(
                乙.引导轮次("t2", 冲突).await,
                Err(会话错误::轮次参数冲突)
            ));
            let 参数 = json!({"input":[]}).as_object().unwrap().clone();
            assert_eq!(甲.开始轮次(参数).await.unwrap()["turn"]["id"], "t1");
            乙.引导轮次("t2", json!({"input":[]}).as_object().unwrap().clone())
                .await
                .unwrap();
            甲.取消轮次("t1").await.unwrap();
            连接.关闭().await.unwrap();
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn 恢复时拒绝不匹配的官方会话标识() {
        let 进程 = test_app_server(
            r#"$请求=[Console]::In.ReadLine() | ConvertFrom-Json; if ($请求.method -ne 'thread/resume' -or $请求.params.threadId -ne 'original') { exit 2 }; [Console]::Out.WriteLine('{"id":1,"result":{"thread":{"id":"other"}}}'); Start-Sleep -Seconds 60"#,
            r#"IFS= read -r request; case "$request" in *'"method":"thread/resume"'*'"threadId":"original"'*) ;; *) exit 2;; esac; printf '%s\n' '{"id":1,"result":{"thread":{"id":"other"}}}'; exec sleep 60"#,
        ).await;
        let (连接, _事件) = Codex连接::启动(进程);
        let 结果 = tokio::time::timeout(
            Duration::from_secs(10),
            Codex会话::恢复(连接.clone(), "original", Map::new()),
        )
        .await
        .unwrap();
        assert!(matches!(结果, Err(会话错误::会话标识无效)));
        连接.关闭().await.unwrap();
    }

    #[tokio::test]
    async fn 显式选择的模型和供应商必须与官方响应一致() {
        let 进程 = test_app_server(
            r#"$a=[Console]::In.ReadLine() | ConvertFrom-Json; if ($a.method -ne 'thread/start') { exit 2 }; [Console]::Out.WriteLine('{"id":1,"result":{"thread":{"id":"model-mismatch"},"model":"other","modelProvider":"p"}}'); $b=[Console]::In.ReadLine() | ConvertFrom-Json; if ($b.method -ne 'thread/start') { exit 2 }; [Console]::Out.WriteLine('{"id":2,"result":{"thread":{"id":"provider-mismatch"},"model":"m","modelProvider":"other"}}'); $c=[Console]::In.ReadLine() | ConvertFrom-Json; if ($c.method -ne 'thread/resume') { exit 2 }; [Console]::Out.WriteLine('{"id":3,"result":{"thread":{"id":"resume"},"model":"m","modelProvider":"other"}}'); $d=[Console]::In.ReadLine() | ConvertFrom-Json; if ($d.method -ne 'thread/start') { exit 2 }; [Console]::Out.WriteLine('{"id":4,"result":{"thread":{"id":"valid"},"model":"m","modelProvider":"p"}}'); Start-Sleep -Seconds 60"#,
            r#"IFS= read -r a; case "$a" in *'"method":"thread/start"'*) ;; *) exit 2;; esac; printf '%s\n' '{"id":1,"result":{"thread":{"id":"model-mismatch"},"model":"other","modelProvider":"p"}}'; IFS= read -r b; case "$b" in *'"method":"thread/start"'*) ;; *) exit 2;; esac; printf '%s\n' '{"id":2,"result":{"thread":{"id":"provider-mismatch"},"model":"m","modelProvider":"other"}}'; IFS= read -r c; case "$c" in *'"method":"thread/resume"'*) ;; *) exit 2;; esac; printf '%s\n' '{"id":3,"result":{"thread":{"id":"resume"},"model":"m","modelProvider":"other"}}'; IFS= read -r d; case "$d" in *'"method":"thread/start"'*) ;; *) exit 2;; esac; printf '%s\n' '{"id":4,"result":{"thread":{"id":"valid"},"model":"m","modelProvider":"p"}}'; exec sleep 60"#,
        ).await;
        let (连接, _事件) = Codex连接::启动(进程);
        let 参数 = json!({"model":"m", "modelProvider":"p"})
            .as_object()
            .unwrap()
            .clone();
        let 结果 = Codex会话::新建(连接.clone(), 参数.clone()).await;
        assert!(matches!(结果, Err(会话错误::模型不匹配 { 会话 }) if 会话 == "model-mismatch"));
        let 结果 = Codex会话::新建(连接.clone(), 参数.clone()).await;
        assert!(
            matches!(结果, Err(会话错误::供应商不匹配 { 会话 }) if 会话 == "provider-mismatch")
        );
        let 结果 = Codex会话::恢复(连接.clone(), "resume", 参数.clone()).await;
        assert!(matches!(结果, Err(会话错误::供应商不匹配 { 会话 }) if 会话 == "resume"));
        let (会话, _) = Codex会话::新建(连接.clone(), 参数).await.unwrap();
        assert_eq!(会话.标识(), "valid");
        连接.关闭().await.unwrap();
    }

    #[tokio::test]
    async fn 用户显式启用的同供应商模型回退保持官方语义() {
        let 进程 = test_app_server(
            r#"$a=[Console]::In.ReadLine() | ConvertFrom-Json; if ($a.method -ne 'thread/start' -or $a.params.allowProviderModelFallback -ne $true) { exit 2 }; [Console]::Out.WriteLine('{"id":1,"result":{"thread":{"id":"fallback"},"model":"other","modelProvider":"p"}}'); $b=[Console]::In.ReadLine() | ConvertFrom-Json; if ($b.method -ne 'thread/start') { exit 2 }; [Console]::Out.WriteLine('{"id":2,"result":{"thread":{"id":"wrong-provider"},"model":"other","modelProvider":"other"}}'); Start-Sleep -Seconds 60"#,
            r#"IFS= read -r a; case "$a" in *'"allowProviderModelFallback":true'*) ;; *) exit 2;; esac; printf '%s\n' '{"id":1,"result":{"thread":{"id":"fallback"},"model":"other","modelProvider":"p"}}'; IFS= read -r b; case "$b" in *'"method":"thread/start"'*) ;; *) exit 2;; esac; printf '%s\n' '{"id":2,"result":{"thread":{"id":"wrong-provider"},"model":"other","modelProvider":"other"}}'; exec sleep 60"#,
        ).await;
        let (连接, _事件) = Codex连接::启动(进程);
        let 参数 = json!({"model":"m","modelProvider":"p","allowProviderModelFallback":true})
            .as_object()
            .unwrap()
            .clone();
        let (会话, 响应) = Codex会话::新建(连接.clone(), 参数.clone()).await.unwrap();
        assert_eq!(会话.标识(), "fallback");
        assert_eq!(响应["model"], "other");
        let 结果 = Codex会话::新建(连接.clone(), 参数).await;
        assert!(matches!(结果, Err(会话错误::供应商不匹配 { 会话 }) if 会话 == "wrong-provider"));
        连接.关闭().await.unwrap();
    }

    #[tokio::test]
    async fn 显式选择的推理强度必须与官方响应一致() {
        let 进程 = test_app_server(
            r#"$请求=[Console]::In.ReadLine() | ConvertFrom-Json; if ($请求.method -ne 'thread/start' -or $请求.params.config.model_reasoning_effort -ne 'high') { exit 2 }; [Console]::Out.WriteLine('{"id":1,"result":{"thread":{"id":"effort-mismatch"},"reasoningEffort":"low"}}'); Start-Sleep -Seconds 60"#,
            r#"IFS= read -r request; case "$request" in *'"model_reasoning_effort":"high"'*'"method":"thread/start"'*|*'"method":"thread/start"'*'"model_reasoning_effort":"high"'*) ;; *) exit 2;; esac; printf '%s\n' '{"id":1,"result":{"thread":{"id":"effort-mismatch"},"reasoningEffort":"low"}}'; exec sleep 60"#,
        ).await;
        let (连接, _事件) = Codex连接::启动(进程);
        let 参数 = json!({"config":{"model_reasoning_effort":"high"}})
            .as_object()
            .unwrap()
            .clone();
        let 结果 = Codex会话::新建(连接.clone(), 参数).await;
        assert!(
            matches!(结果, Err(会话错误::推理强度不匹配 { 会话 }) if 会话 == "effort-mismatch")
        );
        连接.关闭().await.unwrap();
    }

    #[tokio::test]
    async fn 配置中的模型供应商不会被静默替换() {
        let 进程 = test_app_server(
            r#"$请求=[Console]::In.ReadLine() | ConvertFrom-Json; if ($请求.method -ne 'thread/start' -or $请求.params.config.model_provider -ne 'custom') { exit 2 }; [Console]::Out.WriteLine('{"id":1,"result":{"thread":{"id":"config-mismatch"},"model":"m","modelProvider":"openai"}}'); Start-Sleep -Seconds 60"#,
            r#"IFS= read -r request; case "$request" in *'"method":"thread/start"'*'"model_provider":"custom"'*|*'"model_provider":"custom"'*'"method":"thread/start"'*) ;; *) exit 2;; esac; printf '%s\n' '{"id":1,"result":{"thread":{"id":"config-mismatch"},"model":"m","modelProvider":"openai"}}'; exec sleep 60"#,
        ).await;
        let (连接, _事件) = Codex连接::启动(进程);
        let 参数 = json!({"config":{"model":"m", "model_provider":"custom"}})
            .as_object()
            .unwrap()
            .clone();
        let 结果 = Codex会话::新建(连接.clone(), 参数).await;
        assert!(matches!(结果, Err(会话错误::供应商不匹配 { 会话 }) if 会话 == "config-mismatch"));
        连接.关闭().await.unwrap();
    }

    #[tokio::test]
    #[ignore = "requires official Codex and configured IKunCode home; no model request"]
    async fn 官方临时会话验证显式模型和供应商() {
        use crate::codex::app_server::AppServerProcess;
        use std::path::Path;

        let 可执行文件 = std::env::var_os("TWINNY_TEST_CODEX").expect("test Codex binary");
        let 主目录 = std::env::var_os("TWINNY_TEST_LIVE_HOME").expect("configured IKunCode home");
        let 工作目录 = std::env::temp_dir();
        let mut 进程 = AppServerProcess::spawn(&可执行文件, &工作目录, Some(Path::new(&主目录)))
            .await
            .unwrap();
        进程.initialize(99, json!({"clientInfo":{"name":"twinny-provider-smoke","version":"0.1.0"},"capabilities":null})).await.unwrap();
        let (连接, mut 事件) = Codex连接::启动(进程);
        let 消费者 = tokio::spawn(async move { while 事件.recv().await.is_some() {} });
        let (会话, 响应) = Codex会话::新建(连接.clone(), json!({"cwd":工作目录.to_str().unwrap(),"ephemeral":true,"model":"gpt-6.1-terra","modelProvider":"custom","config":{"model_reasoning_effort":"high"},"sandbox":"read-only","approvalPolicy":"never"}).as_object().unwrap().clone()).await.unwrap();
        assert!(!会话.标识().is_empty());
        assert_eq!(响应["reasoningEffort"], "high");
        let (_, 配置响应) = Codex会话::新建(连接.clone(), json!({"cwd":工作目录.to_str().unwrap(),"ephemeral":true,"config":{"model":"gpt-6.1-terra","model_provider":"custom","model_reasoning_effort":"high"},"sandbox":"read-only","approvalPolicy":"never"}).as_object().unwrap().clone()).await.unwrap();
        assert_eq!(配置响应["reasoningEffort"], "high");
        连接.关闭().await.unwrap();
        消费者.await.unwrap();
    }

    #[tokio::test]
    #[ignore = "requires official Codex binary and an isolated CODEX_HOME"]
    async fn 官方进程拒绝恢复未持久化的会话() {
        use crate::codex::app_server::AppServerProcess;
        use std::path::Path;

        let 可执行文件 = std::env::var_os("TWINNY_TEST_CODEX").expect("test Codex binary");
        let 主目录 = std::env::var_os("TWINNY_TEST_CODEX_HOME").expect("isolated test home");
        let 主目录 = Path::new(&主目录);
        let 初始化参数 = json!({"clientInfo":{"name":"twinny-recovery-smoke","version":"0.1.0"},"capabilities":null});
        let mut 进程 = AppServerProcess::spawn(&可执行文件, 主目录, Some(主目录))
            .await
            .unwrap();
        进程.initialize(99, 初始化参数.clone()).await.unwrap();
        let (连接, mut 事件) = Codex连接::启动(进程);
        let 消费者 = tokio::spawn(async move { while 事件.recv().await.is_some() {} });
        let (会话, _) = Codex会话::新建(
            连接.clone(),
            json!({"cwd": 主目录.to_str().unwrap(), "approvalPolicy":"never"})
                .as_object()
                .unwrap()
                .clone(),
        )
        .await
        .unwrap();
        let 标识 = 会话.标识().to_owned();
        连接.关闭().await.unwrap();
        消费者.await.unwrap();

        let mut 进程 = AppServerProcess::spawn(&可执行文件, 主目录, Some(主目录))
            .await
            .unwrap();
        进程.initialize(99, 初始化参数).await.unwrap();
        let (连接, mut 事件) = Codex连接::启动(进程);
        let 消费者 = tokio::spawn(async move { while 事件.recv().await.is_some() {} });
        let 结果 = Codex会话::恢复(连接.clone(), &标识, Map::new()).await;
        assert!(matches!(结果, Err(会话错误::连接(连接错误::远端(错误)))
            if 错误["code"] == -32600 && 错误["message"].as_str().is_some_and(|内容| 内容.contains("no rollout found"))));
        连接.关闭().await.unwrap();
        消费者.await.unwrap();
    }

    #[tokio::test]
    async fn 意外审批通知失败后仍可归档会话() {
        let 进程 = test_app_server(
            r#"[Console]::Out.WriteLine('{"id":"approval","method":"item/commandExecution/requestApproval","params":{}}'); for ($i=0; $i -lt 2; $i++) { $请求=[Console]::In.ReadLine() | ConvertFrom-Json; if ($请求.method -ne 'thread/archive') { exit 2 }; [Console]::Out.WriteLine('{"id":' + $请求.id + ',"result":{}}') }; Start-Sleep -Seconds 60"#,
            r#"printf '%s\n' '{"id":"approval","method":"item/commandExecution/requestApproval","params":{}}'; IFS= read -r a; IFS= read -r b; case "$a$b" in *'"method":"thread/archive"'*'"method":"thread/archive"'*) ;; *) exit 2;; esac; printf '%s\n' '{"id":1,"result":{}}' '{"id":2,"result":{}}'; exec sleep 60"#,
        ).await;
        let (连接, 事件) = Codex连接::启动(进程);
        let (_目标, _开始, _完成, 失败, 消费者) =
            观察双会话(事件, "a".into(), "b".into(), None);
        tokio::time::timeout(Duration::from_secs(10), 失败)
            .await
            .unwrap()
            .unwrap();
        // 夹具需要两次请求后才回复，故并发归档。
        let (甲, 乙) = tokio::join!(
            连接.请求("thread/archive", json!({"threadId":"a"})),
            连接.请求("thread/archive", json!({"threadId":"b"}))
        );
        assert!(甲.is_ok() && 乙.is_ok());
        连接.关闭().await.unwrap();
        消费者.await.unwrap();
    }

    #[tokio::test]
    async fn 乙验收只接受目标轮次且不拼接不同条目() {
        let 进程 = test_app_server(
            r#"$请求=[Console]::In.ReadLine() | ConvertFrom-Json; $消息=@('{"method":"turn/started","params":{"threadId":"a","turn":{"id":"ta"}}}','{"method":"item/agentMessage/delta","params":{"threadId":"b","turnId":"tb","itemId":"one","delta":"TWINNY_SECOND_"}}','{"method":"item/agentMessage/delta","params":{"threadId":"b","turnId":"tb","itemId":"two","delta":"OK"}}','{"method":"item/agentMessage/delta","params":{"threadId":"b","turnId":"old","itemId":"x","delta":"TWINNY_SECOND_OK"}}','{"method":"turn/completed","params":{"threadId":"a","turn":{"id":"ta","status":"interrupted"}}}','{"method":"turn/completed","params":{"threadId":"b","turn":{"id":"old","status":"failed"}}}','{"method":"turn/completed","params":{"threadId":"b","turn":{"id":"tb","status":"completed"}}}'); foreach ($行 in $消息) { [Console]::Out.WriteLine($行) }; [Console]::Out.WriteLine('{"id":' + $请求.id + ',"result":{}}'); Start-Sleep -Seconds 60"#,
            r#"IFS= read -r request; printf '%s\n' '{"method":"turn/started","params":{"threadId":"a","turn":{"id":"ta"}}}' '{"method":"item/agentMessage/delta","params":{"threadId":"b","turnId":"tb","itemId":"one","delta":"TWINNY_SECOND_"}}' '{"method":"item/agentMessage/delta","params":{"threadId":"b","turnId":"tb","itemId":"two","delta":"OK"}}' '{"method":"item/agentMessage/delta","params":{"threadId":"b","turnId":"old","itemId":"x","delta":"TWINNY_SECOND_OK"}}' '{"method":"turn/completed","params":{"threadId":"a","turn":{"id":"ta","status":"interrupted"}}}' '{"method":"turn/completed","params":{"threadId":"b","turn":{"id":"old","status":"failed"}}}' '{"method":"turn/completed","params":{"threadId":"b","turn":{"id":"tb","status":"completed"}}}' '{"id":1,"result":{}}'; exec sleep 60"#,
        ).await;
        let (连接, 事件) = Codex连接::启动(进程);
        let (目标, 开始, 完成, _失败, 消费者) = 观察双会话(事件, "a".into(), "b".into(), None);
        连接.请求("probe", json!({})).await.unwrap();
        assert_eq!(开始.await.unwrap(), "ta");
        目标.send("tb".into()).unwrap();
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(10), 完成)
                .await
                .unwrap()
                .unwrap(),
            ("interrupted".into(), "completed".into(), "tb".into(), false)
        );
        连接.关闭().await.unwrap();
        消费者.await.unwrap();
    }

    #[tokio::test]
    async fn 双会话验收在等待启动和取消响应时持续消费事件() {
        let 进程 = test_app_server(
            r#"$乙启动请求=[Console]::In.ReadLine() | ConvertFrom-Json; for ($通知计数=0; $通知计数 -lt 40; $通知计数++) { [Console]::Out.WriteLine('{"method":"notice"}') }; [Console]::Out.WriteLine('{"method":"test/consume","params":{"stage":"start"}}'); $ack=[Console]::In.ReadLine() | ConvertFrom-Json; if ($ack.method -ne 'test/ack' -or $ack.params.stage -ne 'start') { exit 3 }; [Console]::Out.WriteLine('{"id":' + $ack.id + ',"result":{}}'); [Console]::Out.WriteLine('{"id":' + $乙启动请求.id + ',"result":{"turn":{"id":"tb"}}}'); $甲启动请求=[Console]::In.ReadLine() | ConvertFrom-Json; [Console]::Out.WriteLine('{"method":"turn/started","params":{"threadId":"a","turn":{"id":"ta"}}}'); [Console]::Out.WriteLine('{"id":' + $甲启动请求.id + ',"result":{"turn":{"id":"ta"}}}'); $cancel=[Console]::In.ReadLine() | ConvertFrom-Json; if ($cancel.method -ne 'turn/interrupt' -or $cancel.params.threadId -ne 'a' -or $cancel.params.turnId -ne 'ta') { exit 2 }; for ($通知计数=0; $通知计数 -lt 40; $通知计数++) { [Console]::Out.WriteLine('{"method":"notice"}') }; [Console]::Out.WriteLine('{"method":"test/consume","params":{"stage":"cancel"}}'); $ack=[Console]::In.ReadLine() | ConvertFrom-Json; if ($ack.method -ne 'test/ack' -or $ack.params.stage -ne 'cancel') { exit 4 }; [Console]::Out.WriteLine('{"id":' + $ack.id + ',"result":{}}'); [Console]::Out.WriteLine('{"method":"item/agentMessage/delta","params":{"threadId":"b","turnId":"tb","itemId":"ib","delta":"TWINNY_SECOND_"}}'); [Console]::Out.WriteLine('{"method":"item/agentMessage/delta","params":{"threadId":"b","turnId":"tb","itemId":"ib","delta":"OK"}}'); [Console]::Out.WriteLine('{"method":"turn/completed","params":{"threadId":"a","turn":{"id":"ta","status":"interrupted"}}}'); [Console]::Out.WriteLine('{"method":"turn/completed","params":{"threadId":"b","turn":{"id":"tb","status":"completed"}}}'); [Console]::Out.WriteLine('{"id":' + $cancel.id + ',"result":{}}'); Start-Sleep -Seconds 60"#,
            r#"IFS= read -r second_turn_start_request; notice_count=0; while [ "$notice_count" -lt 40 ]; do printf '%s\n' '{"method":"notice"}'; notice_count=$((notice_count+1)); done; printf '%s\n' '{"method":"test/consume","params":{"stage":"start"}}'; IFS= read -r ack; case "$ack" in *'"method":"test/ack"'*'"stage":"start"'*|*'"stage":"start"'*'"method":"test/ack"'*) ;; *) exit 3;; esac; printf '%s\n' '{"id":2,"result":{}}' '{"id":1,"result":{"turn":{"id":"tb"}}}'; IFS= read -r first_turn_start_request; printf '%s\n' '{"method":"turn/started","params":{"threadId":"a","turn":{"id":"ta"}}}' '{"id":3,"result":{"turn":{"id":"ta"}}}'; IFS= read -r cancel; case "$cancel" in *'"method":"turn/interrupt"'*'"threadId":"a"'*'"turnId":"ta"'*|*'"threadId":"a"'*'"turnId":"ta"'*'"method":"turn/interrupt"'*) ;; *) exit 2;; esac; notice_count=0; while [ "$notice_count" -lt 40 ]; do printf '%s\n' '{"method":"notice"}'; notice_count=$((notice_count+1)); done; printf '%s\n' '{"method":"test/consume","params":{"stage":"cancel"}}'; IFS= read -r ack; case "$ack" in *'"method":"test/ack"'*'"stage":"cancel"'*|*'"stage":"cancel"'*'"method":"test/ack"'*) ;; *) exit 4;; esac; printf '%s\n' '{"id":5,"result":{}}' '{"method":"item/agentMessage/delta","params":{"threadId":"b","turnId":"tb","itemId":"ib","delta":"TWINNY_SECOND_"}}' '{"method":"item/agentMessage/delta","params":{"threadId":"b","turnId":"tb","itemId":"ib","delta":"OK"}}' '{"method":"turn/completed","params":{"threadId":"a","turn":{"id":"ta","status":"interrupted"}}}' '{"method":"turn/completed","params":{"threadId":"b","turn":{"id":"tb","status":"completed"}}}' '{"id":4,"result":{}}'; exec sleep 60"#,
        ).await;
        let (连接, 事件) = Codex连接::启动(进程);
        let 甲 = Codex会话 {
            连接: 连接.clone(),
            标识: "a".into(),
        };
        let 乙 = Codex会话 {
            连接: 连接.clone(),
            标识: "b".into(),
        };
        let (确认发送, mut 确认接收) = tokio::sync::mpsc::channel::<String>(2);
        let (目标, 开始, 完成, _失败, 消费者) =
            观察双会话(事件, "a".into(), "b".into(), Some(确认发送));
        let 确认连接 = 连接.clone();
        let 确认任务 = tokio::spawn(async move {
            while let Some(阶段) = 确认接收.recv().await {
                确认连接
                    .请求("test/ack", json!({"stage":阶段}))
                    .await
                    .unwrap();
            }
        });
        tokio::time::timeout(Duration::from_secs(10), async {
            assert_eq!(乙.开始轮次(Map::new()).await.unwrap()["turn"]["id"], "tb");
            目标.send("tb".into()).unwrap();
            assert_eq!(甲.开始轮次(Map::new()).await.unwrap()["turn"]["id"], "ta");
            let 轮次 = 开始.await.unwrap();
            甲.取消轮次(&轮次).await.unwrap();
            assert_eq!(
                完成.await.unwrap(),
                ("interrupted".into(), "completed".into(), "tb".into(), true)
            );
        })
        .await
        .expect("事件未与 RPC 并发消费");
        连接.关闭().await.unwrap();
        消费者.await.unwrap();
        确认任务.await.unwrap();
    }

    #[tokio::test]
    #[ignore = "requires configured IKunCode and two real model requests"]
    async fn 官方双会话轮次及取消竞态() {
        use crate::codex::app_server::AppServerProcess;
        use std::path::Path;

        let 可执行文件 = std::env::var_os("TWINNY_TEST_CODEX").expect("test Codex binary");
        let 主目录 = std::env::var_os("TWINNY_TEST_LIVE_HOME").expect("configured IKunCode home");
        let 工作目录 = std::env::temp_dir();
        let mut 进程 = AppServerProcess::spawn(&可执行文件, &工作目录, Some(Path::new(&主目录)))
            .await
            .unwrap();
        进程.initialize(99, json!({"clientInfo":{"name":"twinny-isolation-smoke","version":"0.1.0"},"capabilities":null})).await.unwrap();
        let (连接, mut 事件) = Codex连接::启动(进程);
        let 参数 = json!({"cwd":工作目录.to_str().unwrap(),"model":"gpt-6.1-terra","modelProvider":"custom","sandbox":"read-only","approvalPolicy":"never"}).as_object().unwrap().clone();
        let (甲, 甲响应) = 等待并消费(&mut 事件, Codex会话::新建(连接.clone(), 参数.clone()))
            .await
            .expect("事件流提前关闭")
            .unwrap();
        let (乙, 乙响应) = match 等待并消费(&mut 事件, Codex会话::新建(连接.clone(), 参数)).await
        {
            Some(Ok(结果)) => 结果,
            _ => {
                let 已归档 = 清理已创建会话(&连接, &mut 事件, 甲.标识()).await;
                panic!("创建乙会话失败或收到意外审批；甲归档结果: {已归档}");
            }
        };
        let 响应匹配 = [甲响应, 乙响应].iter().all(|响应| {
            响应["modelProvider"] == "custom"
                && 响应["model"] == "gpt-6.1-terra"
                && 响应["reasoningEffort"] == "high"
        });
        let (目标发送, 开始事件, 完成事件, mut 失败事件, 消费者) =
            观察双会话(事件, 甲.标识().to_owned(), 乙.标识().to_owned(), None);
        let mut 甲开始 = None;
        let 结果 = tokio::time::timeout(Duration::from_secs(90), async {
            tokio::select! {
                _ = &mut 失败事件 => None,
                结果 = async {
                    let 乙响应 = 乙.开始轮次(json!({"effort":"high","input":[{"type":"text","text":"Reply exactly TWINNY_SECOND_OK; do not use tools.","text_elements":[]}]}).as_object().unwrap().clone()).await.ok()?;
                    let 乙轮次 = 乙响应["turn"]["id"].as_str()?.to_owned();
                    目标发送.send(乙轮次.clone()).ok()?;
                    let 甲连接 = 甲.clone();
                    甲开始 = Some(tokio::spawn(async move {
                        甲连接.开始轮次(json!({"effort":"high","input":[{"type":"text","text":"Do not use tools. Consider the implications of safe cancellation for an asynchronous process, then reply ALPHA.","text_elements":[]}]}).as_object().unwrap().clone()).await
                    }));
                    let 甲轮次 = 开始事件.await.ok()?;
                    let 取消结果 = 甲.取消轮次(&甲轮次).await;
                    let (甲状态, 乙状态, 乙完成轮次, 乙输出匹配) = 完成事件.await.ok()?;
                    let 启动响应 = 甲开始.as_mut()?.await.ok()?.ok()?;
                    Some((甲轮次, 取消结果, 甲状态, 乙状态, 乙完成轮次, 乙输出匹配, 启动响应, 乙轮次))
                } => 结果,
            }
        }).await;
        if let Some(任务) = &甲开始
            && !任务.is_finished()
        {
            任务.abort();
        }
        let mut 已归档 = true;
        for 标识 in [甲.标识(), 乙.标识()] {
            已归档 &= matches!(
                tokio::time::timeout(
                    Duration::from_secs(10),
                    连接.请求("thread/archive", json!({"threadId":标识})),
                )
                .await,
                Ok(Ok(_))
            );
        }
        连接.关闭().await.unwrap();
        消费者.await.unwrap();
        assert!(已归档, "测试会话归档失败");
        assert!(响应匹配, "官方会话设置与预期不符");
        assert!(
            !matches!(失败事件.try_recv(), Ok(())),
            "收到意外服务端请求或事件积压"
        );
        let (甲轮次, 取消结果, 甲状态, 乙状态, 乙完成轮次, 乙输出匹配, 启动响应, 乙轮次) = 结果
            .expect("双会话轮次超时")
            .expect("事件流关闭、收到意外服务端请求或 RPC 失败");
        assert_eq!(启动响应["turn"]["id"].as_str(), Some(甲轮次.as_str()));
        取消结果.expect("活动轮次取消失败");
        assert_eq!(甲状态, "interrupted", "目标轮次未被取消");
        assert_eq!(乙状态, "completed");
        assert_eq!(乙完成轮次, 乙轮次);
        assert!(乙输出匹配);
    }

    #[tokio::test]
    #[ignore = "requires configured IKunCode and one real model request"]
    async fn 官方活动轮次接受原生引导() {
        use crate::codex::app_server::{AppServerEvent, AppServerProcess};
        use std::path::Path;

        let 可执行文件 = std::env::var_os("TWINNY_TEST_CODEX").expect("test Codex binary");
        let 主目录 = std::env::var_os("TWINNY_TEST_LIVE_HOME").expect("configured IKunCode home");
        let 工作目录 = std::env::temp_dir();
        let mut 进程 = AppServerProcess::spawn(&可执行文件, &工作目录, Some(Path::new(&主目录)))
            .await
            .unwrap();
        进程.initialize(99, json!({"clientInfo":{"name":"twinny-steer-smoke","version":"0.1.0"},"capabilities":null})).await.unwrap();
        let (连接, mut 事件) = Codex连接::启动(进程);
        let (发送, mut 接收) = tokio::sync::mpsc::unbounded_channel();
        let 消费者 = tokio::spawn(async move {
            while let Some(项) = 事件.recv().await {
                if 发送.send(项).is_err() {
                    break;
                }
            }
        });
        let (会话, _) = Codex会话::新建(连接.clone(), json!({"cwd":工作目录.to_str().unwrap(),"model":"gpt-6.1-terra","modelProvider":"custom","config":{"model_reasoning_effort":"high"},"sandbox":"read-only","approvalPolicy":"never"}).as_object().unwrap().clone()).await.unwrap();
        let 启动会话 = 会话.clone();
        let mut 启动 = tokio::spawn(async move {
            启动会话.开始轮次(json!({"effort":"high","input":[{"type":"text","text":"Do not use tools. Briefly consider safe asynchronous task control, then answer READY.","text_elements":[]}]}).as_object().unwrap().clone()).await
        });
        let mut 轮次 = None::<String>;
        let 结果 = tokio::time::timeout(Duration::from_secs(90), async {
            let mut 引导结果 = None;
            let mut 输出 = String::new();
            while let Some(事件) = 接收.recv().await {
                if let AppServerEvent::Notification(消息) = 事件 {
                    let 参数 = &消息["params"];
                    if 参数["threadId"] != 会话.标识() { continue; }
                    if 消息["method"] == "turn/started" && 引导结果.is_none()
                        && let Some(编号) = 参数["turn"]["id"].as_str() {
                        轮次 = Some(编号.to_owned());
                        引导结果 = Some(会话.引导轮次(编号, json!({"input":[{"type":"text","text":"Instead reply TWINNY_STEER_OK. Do not use tools.","text_elements":[]}]}).as_object().unwrap().clone()).await);
                    }
                    if 消息["method"] == "item/agentMessage/delta" && let Some(片段) = 参数["delta"].as_str() { 输出.push_str(片段); }
                    if 消息["method"] == "turn/completed" && 参数["turn"]["id"].as_str() == 轮次.as_deref() {
                        return Some((参数["turn"]["status"].clone(), 引导结果, 输出));
                    }
                }
            }
            None
        }).await;
        let 启动结果 = tokio::time::timeout(Duration::from_secs(10), &mut 启动).await;
        if 启动结果.is_err() {
            启动.abort();
        }
        if 结果.is_err()
            && let Some(编号) = &轮次
        {
            let _ = tokio::time::timeout(Duration::from_secs(10), 会话.取消轮次(编号)).await;
        }
        let 已归档 = matches!(
            tokio::time::timeout(
                Duration::from_secs(10),
                连接.请求("thread/archive", json!({"threadId":会话.标识()}))
            )
            .await,
            Ok(Ok(_))
        );
        连接.关闭().await.unwrap();
        消费者.await.unwrap();
        assert!(已归档, "测试会话归档失败");
        let 启动响应 = 启动结果
            .expect("启动请求超时")
            .expect("启动任务失败")
            .expect("启动轮次失败");
        assert_eq!(启动响应["turn"]["id"].as_str(), 轮次.as_deref());
        let (状态, 引导结果, 输出) = 结果.expect("引导轮次超时").expect("事件流提前关闭");
        引导结果
            .expect("未收到轮次开始事件")
            .expect("原生 Steer 未被接受");
        assert_eq!(状态, "completed");
        assert!(输出.contains("TWINNY_STEER_OK"), "流式回复未体现引导内容");
    }

    #[tokio::test]
    #[ignore = "requires official Codex and an isolated IKunCode test home"]
    async fn 官方持久会话读取设置恢复和清除暂停目标() {
        use crate::codex::app_server::AppServerProcess;
        use std::path::Path;

        let 可执行文件 = std::env::var_os("TWINNY_TEST_CODEX").expect("test Codex binary");
        let 主目录 = std::env::var_os("TWINNY_TEST_CODEX_HOME").expect("isolated IKunCode home");
        let 工作目录 = Path::new(&主目录);
        let mut 进程 = AppServerProcess::spawn(&可执行文件, &工作目录, Some(Path::new(&主目录)))
            .await
            .unwrap();
        进程.initialize(99, json!({"clientInfo":{"name":"twinny-goal-smoke","version":"0.1.0"},"capabilities":{"experimentalApi":true}})).await.unwrap();
        let (连接, mut 事件) = Codex连接::启动(进程);
        let 消费者 = tokio::spawn(async move { while 事件.recv().await.is_some() {} });
        let (临时会话, _) = Codex会话::新建(连接.clone(), json!({"cwd":工作目录.to_str().unwrap(),"ephemeral":true,"model":"gpt-6.1-terra","modelProvider":"custom","sandbox":"read-only","approvalPolicy":"never"}).as_object().unwrap().clone()).await.unwrap();
        let 错误 = 临时会话.查询目标().await.unwrap_err();
        assert!(matches!(错误, 会话错误::连接(连接错误::远端(错误))
            if 错误["message"].as_str().is_some_and(|内容| 内容.contains("ephemeral thread does not support goals"))));
        let (会话, 响应) = Codex会话::新建(连接.clone(), json!({"cwd":工作目录.to_str().unwrap(),"model":"gpt-6.1-terra","modelProvider":"custom","sandbox":"read-only","approvalPolicy":"never"}).as_object().unwrap().clone()).await.unwrap();
        assert_eq!(响应["modelProvider"], "custom");
        assert_eq!(响应["model"], "gpt-6.1-terra");
        assert!(会话.查询目标().await.unwrap()["goal"].is_null());
        let 目标 = 会话.设置目标(json!({"objective":"Twinny isolated protocol smoke test", "status":"paused", "origin":"user"}).as_object().unwrap().clone()).await.unwrap();
        assert_eq!(目标["goal"]["status"], "paused");
        assert_eq!(
            会话.查询目标().await.unwrap()["goal"]["objective"],
            "Twinny isolated protocol smoke test"
        );
        let 标识 = 会话.标识().to_owned();
        连接.关闭().await.unwrap();
        消费者.await.unwrap();

        let mut 进程 = AppServerProcess::spawn(&可执行文件, 工作目录, Some(Path::new(&主目录)))
            .await
            .unwrap();
        进程.initialize(99, json!({"clientInfo":{"name":"twinny-goal-smoke","version":"0.1.0"},"capabilities":{"experimentalApi":true}})).await.unwrap();
        let (连接, mut 事件) = Codex连接::启动(进程);
        let 消费者 = tokio::spawn(async move { while 事件.recv().await.is_some() {} });
        let (会话, _) = Codex会话::恢复(连接.clone(), &标识, Map::new())
            .await
            .unwrap();
        assert_eq!(会话.查询目标().await.unwrap()["goal"]["status"], "paused");
        会话
            .清除目标(json!({"origin":"user"}).as_object().unwrap().clone())
            .await
            .unwrap();
        assert!(会话.查询目标().await.unwrap()["goal"].is_null());
        连接.关闭().await.unwrap();
        消费者.await.unwrap();
    }
}
