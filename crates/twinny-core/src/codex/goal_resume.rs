//! WIP：恢复编排尚未接入生产。锁、持久状态和有序连接必须由兼容的适配器提供。
//! 激活前的状态检查和上游状态更新之间仍存在用户暂停竞态，不能用于生产。

use serde_json::{Map, Value, json};
use std::future::Future;
use thiserror::Error;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum 恢复错误 {
    #[error("Recovery ownership was lost; the outcome may be unknown")]
    租约失权,
    #[error("Goal recovery infrastructure failed")]
    基础设施,
    #[error("Goal is missing or the official response is invalid")]
    目标无效,
    #[error("Goal was paused by the user and cannot be automatically resumed")]
    用户暂停,
    #[error("Official thread identity or model settings do not match")]
    设置不匹配,
    #[error("The official settings could not be confirmed")]
    设置未确认,
    #[error("Recovery parameters are invalid")]
    参数无效,
}

/// WIP：在每次恢复 RPC、状态读写及配置操作的前后检查两把租约，等待时监听失权。
/// 检查和操作不是原子事务；已提交的文件写入或已发送的上游 RPC 仍可能生效。
/// 调用方需把失权处理绑定到控制器的 `恢复租约失权`，并在错误后持锁核对。
pub struct 双租约保护<'a> {
    运行检查: &'a (dyn Fn() -> bool + Send + Sync),
    恢复检查: &'a (dyn Fn() -> bool + Send + Sync),
    运行通知: tokio::sync::watch::Receiver<bool>,
    恢复通知: tokio::sync::watch::Receiver<bool>,
}

impl<'a> 双租约保护<'a> {
    pub fn 新建(
        运行检查: &'a (dyn Fn() -> bool + Send + Sync),
        恢复检查: &'a (dyn Fn() -> bool + Send + Sync),
        运行通知: tokio::sync::watch::Receiver<bool>,
        恢复通知: tokio::sync::watch::Receiver<bool>,
    ) -> Self {
        Self {
            运行检查,
            恢复检查,
            运行通知,
            恢复通知,
        }
    }

    fn 两锁有效(&self) -> bool {
        let 运行有效 = (self.运行检查)();
        let 恢复有效 = (self.恢复检查)();
        运行有效
            && 恢复有效
            && self.运行通知.has_changed().is_ok()
            && self.恢复通知.has_changed().is_ok()
            && !*self.运行通知.borrow()
            && !*self.恢复通知.borrow()
    }

    /// 失权回调须封存控制器线程；若操作已执行，错误不代表其未生效。
    pub async fn 执行<T, F, H, HF>(
        &mut self, 操作: F, 失权处理: H
    ) -> Result<T, 恢复错误>
    where
        F: Future<Output = Result<T, 恢复错误>>,
        H: FnOnce() -> HF,
        HF: Future<Output = ()>,
    {
        if !self.两锁有效() {
            失权处理().await;
            return Err(恢复错误::租约失权);
        }
        let 结果 = tokio::select! {
            biased;
            _ = 等待失权(&mut self.运行通知) => None,
            _ = 等待失权(&mut self.恢复通知) => None,
            值 = 操作 => Some(值),
        };
        if 结果.is_none() || !self.两锁有效() {
            失权处理().await;
            return Err(恢复错误::租约失权);
        }
        结果.expect("已检查操作结果")
    }
}

async fn 等待失权(通知: &mut tokio::sync::watch::Receiver<bool>) {
    loop {
        if *通知.borrow_and_update() {
            return;
        }
        if 通知.changed().await.is_err() {
            return;
        }
    }
}

/// 调用方必须提供与生产端兼容的跨进程锁和原子持久化实现。
/// 锁和跟踪守卫 drop 必须释放资源，包括任务取消；运行锁须保留到目标跟踪结束。
/// 所有请求和投影回调必须与唯一连接的通知保持同序。
pub trait 恢复环境: Send {
    type 锁: Send;
    type 跟踪守卫: Send;

    fn 获取运行锁(
        &mut self,
        线程: &str,
    ) -> impl Future<Output = Result<Self::锁, 恢复错误>> + Send;
    fn 获取恢复锁(
        &mut self,
        线程: &str,
    ) -> impl Future<Output = Result<Self::锁, 恢复错误>> + Send;
    fn 读取标记(
        &mut self,
        线程: &str,
    ) -> impl Future<Output = Result<Option<f64>, 恢复错误>> + Send;
    fn 写入标记(
        &mut self,
        线程: &str,
        值: f64,
    ) -> impl Future<Output = Result<(), 恢复错误>> + Send;
    fn 清除标记(
        &mut self, 线程: &str
    ) -> impl Future<Output = Result<(), 恢复错误>> + Send;
    fn 开始跟踪(
        &mut self,
        线程: &str,
    ) -> impl Future<Output = Result<Self::跟踪守卫, 恢复错误>> + Send;
    fn 确认新激活周期(
        &mut self,
        线程: &str,
    ) -> impl Future<Output = Result<(), 恢复错误>> + Send;
    fn 请求(
        &mut self,
        方法: &str,
        参数: Value,
    ) -> impl Future<Output = Result<Value, 恢复错误>> + Send;
    /// 返回 false 仅表示上游明确不支持该方法；其他失败必须返回错误。
    fn 更新设置(
        &mut self,
        线程: &str,
        模型: &str,
        强度: Option<&str>,
    ) -> impl Future<Output = Result<bool, 恢复错误>> + Send;
}

pub struct 恢复参数 {
    pub 线程: String,
    pub 模型: String,
    pub 供应商: String,
    pub 强度: Option<String>,
    /// 包含 cwd、配置、沙箱和 Bash 上下文；不得包含 threadId。
    pub 会话参数: Map<String, Value>,
}

/// 调用方必须持有运行锁直到该操作的事件流结束。
pub struct 恢复结果<锁, 跟踪> {
    pub 目标: Value,
    pub 运行锁: 锁,
    pub 跟踪: 跟踪,
}

/// WIP：调用方须提供与生产暂停操作共用的恢复锁及持久状态适配器。
/// 恢复意图先清除，再请求暂停；即使暂停响应丢失也不得自动复活。
pub async fn 用户暂停目标<E: 恢复环境>(
    环境: &mut E,
    线程: &str,
) -> Result<Option<Value>, 恢复错误> {
    if 线程.is_empty() {
        return Err(恢复错误::参数无效);
    }
    let _恢复锁 = 环境.获取恢复锁(线程).await?;
    环境.清除标记(线程).await?;
    let 快照 = 环境
        .请求("thread/goal/get", json!({"threadId":线程}))
        .await?;
    let 当前 = match 快照.get("goal") {
        Some(Value::Null) => None,
        Some(_) => Some(校验目标(&快照, 线程)?.clone()),
        None => return Err(恢复错误::目标无效),
    };
    if 当前.as_ref().is_none_or(|目标| 目标["status"] != "active") {
        return Ok(当前);
    }
    let 响应 = 环境
        .请求(
            "thread/goal/set",
            json!({"threadId":线程,"status":"paused"}),
        )
        .await?;
    let 目标 = 校验目标(&响应, 线程)?;
    if 目标["status"] != "paused" {
        return Err(恢复错误::目标无效);
    }
    Ok(Some(目标.clone()))
}

/// WIP：仅表达编排顺序；不能使用与现有 TS 锁不兼容的存储适配器。
pub async fn 恢复目标<E: 恢复环境>(
    环境: &mut E,
    mut 参数: 恢复参数,
) -> Result<恢复结果<E::锁, E::跟踪守卫>, 恢复错误> {
    if 参数.线程.is_empty()
        || 参数.模型.is_empty()
        || 参数.供应商.is_empty()
        || 参数.会话参数.contains_key("threadId")
    {
        return Err(恢复错误::参数无效);
    }
    if let Some(强度) = &参数.强度 {
        let 配置 = 参数.会话参数.entry("config").or_insert_with(|| json!({}));
        let 配置 = 配置.as_object_mut().ok_or(恢复错误::参数无效)?;
        if 配置
            .get("model_reasoning_effort")
            .is_some_and(|值| 值.as_str() != Some(强度))
        {
            return Err(恢复错误::设置不匹配);
        }
        配置.insert("model_reasoning_effort".into(), json!(强度));
    }
    let 运行锁 = 环境.获取运行锁(&参数.线程).await?;
    let 恢复锁 = 环境.获取恢复锁(&参数.线程).await?;
    let 跟踪 = 环境.开始跟踪(&参数.线程).await?;
    let 标记 = 环境.读取标记(&参数.线程).await?;
    let 快照 = 环境
        .请求("thread/goal/get", json!({"threadId":参数.线程}))
        .await?;
    let 目标 = 校验目标(&快照, &参数.线程)?;
    let 状态 = 目标["status"].as_str().ok_or(恢复错误::目标无效)?;
    let 临时暂停 =
        状态 == "paused" && 标记.is_some_and(|标记| 目标["updatedAt"].as_f64() == Some(标记));
    if 状态 == "paused" && !临时暂停 {
        return Err(恢复错误::用户暂停);
    }
    let 需激活 = 状态 == "active" || 临时暂停;
    if 需激活 {
        if !临时暂停 {
            环境.写入标记(&参数.线程, -1.0).await?;
        }
        let 暂停 = 环境
            .请求(
                "thread/goal/set",
                json!({"threadId":参数.线程,"status":"paused"}),
            )
            .await?;
        let 暂停目标 = 校验目标(&暂停, &参数.线程)?;
        let 暂停时间 = 暂停目标["updatedAt"]
            .as_f64()
            .filter(|值| 值.is_finite())
            .ok_or(恢复错误::目标无效)?;
        if 暂停目标["status"] != "paused" {
            return Err(恢复错误::目标无效);
        }
        环境.写入标记(&参数.线程, 暂停时间).await?;
    }
    let mut 会话参数 = 参数.会话参数;
    会话参数.insert("threadId".into(), json!(参数.线程));
    会话参数.insert("model".into(), json!(参数.模型));
    会话参数.insert("modelProvider".into(), json!(参数.供应商));
    let 响应 = 环境.请求("thread/resume", Value::Object(会话参数)).await?;
    if 响应.pointer("/thread/id").and_then(Value::as_str) != Some(&参数.线程)
        || 响应["modelProvider"].as_str() != Some(&参数.供应商)
    {
        return Err(恢复错误::设置不匹配);
    }
    let 已更新 = 环境
        .更新设置(&参数.线程, &参数.模型, 参数.强度.as_deref())
        .await?;
    let 强度匹配 = match 参数.强度.as_deref() {
        Some(强度) => 响应["reasoningEffort"].as_str() == Some(强度),
        None => 响应.get("reasoningEffort").is_none_or(Value::is_null),
    };
    if !已更新 && (响应["model"].as_str() != Some(&参数.模型) || !强度匹配) {
        return Err(恢复错误::设置未确认);
    }
    环境.请求("thread/settings/update", json!({"threadId":参数.线程,"collaborationMode":{"mode":"default","settings":{"model":参数.模型,"reasoning_effort":参数.强度,"developer_instructions":null}}})).await?;
    let 目标 = if 需激活 {
        // 状态变化时保守退出；上游若无条件更新，回读后仍需解决并发暂停竞态。
        let 标记 = 环境.读取标记(&参数.线程).await?;
        let 回读 = 环境
            .请求("thread/goal/get", json!({"threadId":参数.线程}))
            .await?;
        let 当前 = 校验目标(&回读, &参数.线程)?;
        if 当前["status"] != "paused" || 标记.is_none() || 当前["updatedAt"].as_f64() != 标记
        {
            return Err(恢复错误::用户暂停);
        }
        // 在上游写入前隔离历史轮次；写入失败时调用方必须重新核对，不得重复激活。
        环境.确认新激活周期(&参数.线程).await?;
        let 激活 = 环境
            .请求(
                "thread/goal/set",
                json!({"threadId":参数.线程,"status":"active"}),
            )
            .await?;
        let 目标 = 校验目标(&激活, &参数.线程)?.clone();
        if 目标["status"] != "active" {
            return Err(恢复错误::目标无效);
        }
        环境.清除标记(&参数.线程).await?;
        目标
    } else {
        let 回读 = 环境
            .请求("thread/goal/get", json!({"threadId":参数.线程}))
            .await?;
        校验目标(&回读, &参数.线程)?.clone()
    };
    drop(恢复锁);
    Ok(恢复结果 {
        目标, 运行锁, 跟踪
    })
}

fn 校验目标<'a>(响应: &'a Value, 线程: &str) -> Result<&'a Value, 恢复错误> {
    let 目标 = 响应
        .get("goal")
        .filter(|值| 值.is_object())
        .ok_or(恢复错误::目标无效)?;
    if 目标["threadId"].as_str() != Some(线程) || 目标["status"].as_str().is_none_or(str::is_empty)
    {
        return Err(恢复错误::目标无效);
    }
    Ok(目标)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};

    #[tokio::test]
    async fn 双租约任一失权中断等待并执行封存() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        for 失权运行锁 in [true, false] {
            let (运行, 运行通知) = tokio::sync::watch::channel(false);
            let (恢复, 恢复通知) = tokio::sync::watch::channel(false);
            let 已封存 = AtomicUsize::new(0);
            let mut 保护 = 双租约保护::新建(&|| true, &|| true, 运行通知, 恢复通知);
            let 操作 = async {
                if 失权运行锁 {
                    运行.send_replace(true);
                } else {
                    恢复.send_replace(true);
                }
                std::future::pending::<Result<(), 恢复错误>>().await
            };
            let 结果 = tokio::time::timeout(
                std::time::Duration::from_secs(1),
                保护.执行(操作, || async {
                    已封存.fetch_add(1, Ordering::SeqCst);
                }),
            )
            .await
            .unwrap();
            assert!(matches!(结果, Err(恢复错误::租约失权)));
            assert_eq!(已封存.load(Ordering::SeqCst), 1);
        }
    }

    #[tokio::test]
    async fn 租约通知通道关闭视为失权() {
        let (运行, 运行通知) = tokio::sync::watch::channel(false);
        let (恢复, 恢复通知) = tokio::sync::watch::channel(false);
        let mut 保护 = 双租约保护::新建(&|| true, &|| true, 运行通知, 恢复通知);
        let 结果 = 保护
            .执行(
                async {
                    drop(运行);
                    Ok(())
                },
                || async {},
            )
            .await;
        assert!(matches!(结果, Err(恢复错误::租约失权)));
        drop(恢复);
    }

    #[tokio::test]
    async fn 操作前后均检查两锁且失权后不启动下一操作() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        for 失权运行锁 in [true, false] {
            let (运行, 运行通知) = tokio::sync::watch::channel(false);
            let (恢复, 恢复通知) = tokio::sync::watch::channel(false);
            let 运行有效 = AtomicBool::new(true);
            let 恢复有效 = AtomicBool::new(true);
            let 运行检查次数 = AtomicUsize::new(0);
            let 恢复检查次数 = AtomicUsize::new(0);
            let 封存次数 = AtomicUsize::new(0);
            let 已执行 = AtomicUsize::new(0);
            let 检查运行 = || {
                运行检查次数.fetch_add(1, Ordering::SeqCst);
                运行有效.load(Ordering::SeqCst)
            };
            let 检查恢复 = || {
                恢复检查次数.fetch_add(1, Ordering::SeqCst);
                恢复有效.load(Ordering::SeqCst)
            };
            let mut 保护 = 双租约保护::新建(&检查运行, &检查恢复, 运行通知, 恢复通知);
            // 模拟响应或状态写入已经发生、但事后检查发现失权。
            let 结果 = 保护
                .执行(
                    async {
                        已执行.fetch_add(1, Ordering::SeqCst);
                        if 失权运行锁 {
                            运行有效.store(false, Ordering::SeqCst);
                        } else {
                            恢复有效.store(false, Ordering::SeqCst);
                        }
                        Ok(())
                    },
                    || async {
                        封存次数.fetch_add(1, Ordering::SeqCst);
                    },
                )
                .await;
            assert!(matches!(结果, Err(恢复错误::租约失权)));
            assert_eq!(已执行.load(Ordering::SeqCst), 1);
            assert_eq!(运行检查次数.load(Ordering::SeqCst), 2);
            assert_eq!(恢复检查次数.load(Ordering::SeqCst), 2);
            let 结果 = 保护
                .执行(
                    async {
                        已执行.fetch_add(1, Ordering::SeqCst);
                        Ok(())
                    },
                    || async {
                        封存次数.fetch_add(1, Ordering::SeqCst);
                    },
                )
                .await;
            assert!(matches!(结果, Err(恢复错误::租约失权)));
            assert_eq!(已执行.load(Ordering::SeqCst), 1);
            assert_eq!(封存次数.load(Ordering::SeqCst), 2);
            drop((运行, 恢复));
        }
    }

    struct 守卫(&'static str, Arc<Mutex<Vec<String>>>);
    impl Drop for 守卫 {
        fn drop(&mut self) {
            self.1.lock().unwrap().push(format!("释放:{}", self.0));
        }
    }

    struct 环境 {
        操作: Arc<Mutex<Vec<String>>>,
        标记: Option<f64>,
        状态: String,
        供应商: String,
        模型: String,
        强度: Option<String>,
        设置可用: bool,
        暂停请求: bool,
        修改暂停时间: bool,
        暂停失败: bool,
        恢复配置: Option<Value>,
        暂停时间: i64,
    }
    impl 环境 {
        fn 新建(状态: &str, 标记: Option<f64>) -> Self {
            Self {
                操作: Arc::new(Mutex::new(Vec::new())),
                标记,
                状态: 状态.into(),
                供应商: "provider".into(),
                模型: "model".into(),
                强度: Some("high".into()),
                设置可用: true,
                暂停请求: false,
                修改暂停时间: false,
                暂停失败: false,
                恢复配置: None,
                暂停时间: 42,
            }
        }
        fn 记录(&self, 名称: &str) {
            self.操作.lock().unwrap().push(名称.into());
        }
    }
    impl 恢复环境 for 环境 {
        type 锁 = 守卫;
        type 跟踪守卫 = 守卫;
        async fn 获取运行锁(&mut self, _: &str) -> Result<守卫, 恢复错误> {
            self.记录("运行锁");
            Ok(守卫("运行锁", self.操作.clone()))
        }
        async fn 获取恢复锁(&mut self, _: &str) -> Result<守卫, 恢复错误> {
            self.记录("恢复锁");
            Ok(守卫("恢复锁", self.操作.clone()))
        }
        async fn 读取标记(&mut self, _: &str) -> Result<Option<f64>, 恢复错误> {
            self.记录("读取标记");
            Ok(self.标记)
        }
        async fn 写入标记(&mut self, _: &str, 值: f64) -> Result<(), 恢复错误> {
            self.记录(&format!("标记:{值}"));
            self.标记 = Some(值);
            Ok(())
        }
        async fn 清除标记(&mut self, _: &str) -> Result<(), 恢复错误> {
            self.记录("清除标记");
            self.标记 = None;
            Ok(())
        }
        async fn 开始跟踪(&mut self, _: &str) -> Result<守卫, 恢复错误> {
            self.记录("跟踪");
            Ok(守卫("跟踪", self.操作.clone()))
        }
        async fn 确认新激活周期(&mut self, _: &str) -> Result<(), 恢复错误> {
            self.记录("新周期");
            Ok(())
        }
        async fn 更新设置(
            &mut self,
            _: &str,
            _: &str,
            _: Option<&str>,
        ) -> Result<bool, 恢复错误> {
            self.记录("确认设置");
            Ok(self.设置可用)
        }
        async fn 请求(&mut self, 方法: &str, 参数: Value) -> Result<Value, 恢复错误> {
            self.记录(&format!("{方法}:{}", 参数["status"].as_str().unwrap_or("")));
            if self.暂停请求 && 方法 == "thread/goal/get" {
                std::future::pending::<()>().await;
            }
            if self.修改暂停时间 && 方法 == "thread/settings/update" {
                self.暂停时间 = 43;
            }
            match 方法 {
                "thread/goal/get" => Ok(
                    json!({"goal":{"threadId":"t","status":self.状态,"updatedAt":self.暂停时间}}),
                ),
                "thread/goal/set" => {
                    if self.暂停失败 && 参数["status"] == "paused" {
                        return Err(恢复错误::基础设施);
                    }
                    self.状态 = 参数["status"].as_str().unwrap().into();
                    Ok(
                        json!({"goal":{"threadId":"t","status":self.状态,"updatedAt":self.暂停时间}}),
                    )
                }
                "thread/resume" => {
                    self.恢复配置 = 参数.get("config").cloned();
                    Ok(
                        json!({"thread":{"id":"t"},"model":self.模型,"modelProvider":self.供应商,"reasoningEffort":self.强度}),
                    )
                }
                "thread/settings/update" => Ok(json!({})),
                _ => Err(恢复错误::基础设施),
            }
        }
    }
    fn 参数() -> 恢复参数 {
        恢复参数 {
            线程: "t".into(),
            模型: "model".into(),
            供应商: "provider".into(),
            强度: Some("high".into()),
            会话参数: Map::new(),
        }
    }

    #[tokio::test]
    async fn 活动目标先持久暂停再确认设置和激活并保留运行锁() {
        let mut 环境 = 环境::新建("active", None);
        let 结果 = 恢复目标(&mut 环境, 参数()).await.unwrap();
        assert_eq!(结果.目标["status"], "active");
        assert_eq!(环境.标记, None);
        assert_eq!(
            环境.恢复配置.as_ref().unwrap()["model_reasoning_effort"],
            "high"
        );
        assert_eq!(
            *环境.操作.lock().unwrap(),
            [
                "运行锁",
                "恢复锁",
                "跟踪",
                "读取标记",
                "thread/goal/get:",
                "标记:-1",
                "thread/goal/set:paused",
                "标记:42",
                "thread/resume:",
                "确认设置",
                "thread/settings/update:",
                "读取标记",
                "thread/goal/get:",
                "新周期",
                "thread/goal/set:active",
                "清除标记",
                "释放:恢复锁"
            ]
        );
        drop(结果);
        let 日志 = 环境.操作.lock().unwrap();
        assert!(日志.contains(&"释放:运行锁".to_string()));
        assert!(日志.contains(&"释放:跟踪".to_string()));
    }

    #[tokio::test]
    async fn 用户暂停先持锁清除意图即使暂停响应失败也不保留恢复标记() {
        let mut 环境 = 环境::新建("active", Some(42.0));
        环境.暂停失败 = true;
        assert_eq!(用户暂停目标(&mut 环境, "t").await, Err(恢复错误::基础设施));
        assert_eq!(环境.标记, None);
        assert_eq!(
            *环境.操作.lock().unwrap(),
            [
                "恢复锁",
                "清除标记",
                "thread/goal/get:",
                "thread/goal/set:paused",
                "释放:恢复锁"
            ]
        );
    }

    #[tokio::test]
    async fn 用户暂停查询超时也先撤销持久恢复意图() {
        let mut 环境 = 环境::新建("paused", Some(42.0));
        环境.暂停请求 = true;
        assert!(
            tokio::time::timeout(
                std::time::Duration::from_millis(20),
                用户暂停目标(&mut 环境, "t")
            )
            .await
            .is_err()
        );
        assert_eq!(环境.标记, None);
        assert_eq!(
            *环境.操作.lock().unwrap(),
            ["恢复锁", "清除标记", "thread/goal/get:", "释放:恢复锁"]
        );
    }

    #[tokio::test]
    async fn 冲突推理强度在任何上游操作之前拒绝() {
        let mut 环境 = 环境::新建("active", None);
        let mut 参数 = 参数();
        参数
            .会话参数
            .insert("config".into(), json!({"model_reasoning_effort":"low"}));
        assert!(matches!(
            恢复目标(&mut 环境, 参数).await,
            Err(恢复错误::设置不匹配)
        ));
        assert!(环境.操作.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn 用户暂停或失配标记绝不激活() {
        for 标记 in [None, Some(41.0), Some(-1.0)] {
            let mut 环境 = 环境::新建("paused", 标记);
            assert!(matches!(
                恢复目标(&mut 环境, 参数()).await,
                Err(恢复错误::用户暂停)
            ));
            assert_eq!(环境.状态, "paused");
            assert_eq!(环境.标记, 标记);
            let 操作 = 环境.操作.lock().unwrap();
            assert!(!操作.iter().any(|项| 项.starts_with("thread/goal/set")));
            assert!(操作.contains(&"释放:跟踪".to_string()));
            assert!(操作.contains(&"释放:运行锁".to_string()));
        }
    }

    #[tokio::test]
    async fn 已确认的临时暂停可在检查设置后恢复() {
        let mut 环境 = 环境::新建("paused", Some(42.0));
        let 结果 = 恢复目标(&mut 环境, 参数()).await.unwrap();
        assert_eq!(结果.目标["status"], "active");
        assert!(!环境.操作.lock().unwrap().contains(&"标记:-1".to_string()));
    }

    #[tokio::test]
    async fn 设置不匹配时保留暂停标记且不激活() {
        for 修改 in ["provider", "model", "effort"] {
            let mut 环境 = 环境::新建("active", None);
            match 修改 {
                "provider" => 环境.供应商 = "other".into(),
                "model" => {
                    环境.模型 = "other".into();
                    环境.设置可用 = false;
                }
                _ => {
                    环境.强度 = Some("low".into());
                    环境.设置可用 = false;
                }
            }
            assert!(恢复目标(&mut 环境, 参数()).await.is_err());
            assert_eq!(环境.状态, "paused");
            assert_eq!(环境.标记, Some(42.0));
            assert!(
                !环境
                    .操作
                    .lock()
                    .unwrap()
                    .contains(&"thread/goal/set:active".into())
            );
        }
    }
    #[tokio::test]
    async fn 激活前发现暂停变化则拒绝恢复() {
        let mut 环境 = 环境::新建("active", None);
        环境.修改暂停时间 = true;
        assert!(matches!(
            恢复目标(&mut 环境, 参数()).await,
            Err(恢复错误::用户暂停)
        ));
        assert_eq!(环境.状态, "paused");
        assert_eq!(环境.标记, Some(42.0));
        assert!(
            !环境
                .操作
                .lock()
                .unwrap()
                .contains(&"thread/goal/set:active".into())
        );
    }

    #[tokio::test]
    async fn 取消等待时释放跟踪和两个锁() {
        let mut 环境 = 环境::新建("active", None);
        环境.暂停请求 = true;
        let 操作 = 环境.操作.clone();
        let 任务 = tokio::spawn(async move { 恢复目标(&mut 环境, 参数()).await });
        loop {
            if 操作.lock().unwrap().contains(&"thread/goal/get:".into()) {
                break;
            }
            tokio::task::yield_now().await;
        }
        任务.abort();
        assert!(matches!(任务.await, Err(错误) if 错误.is_cancelled()));
        let 操作 = 操作.lock().unwrap();
        for 名称 in ["释放:跟踪", "释放:恢复锁", "释放:运行锁"] {
            assert!(操作.contains(&名称.to_string()));
        }
    }
}
