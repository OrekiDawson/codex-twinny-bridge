use std::{
    collections::{HashMap, HashSet},
    time::Duration,
};

use serde_json::{Value, json};
use tokio::{
    sync::{mpsc, oneshot},
    time::Instant,
};

use super::{
    app_server::AppServerEvent,
    connection::{Codex事件接收器, Codex连接, 连接错误},
    goal_projection::{目标事件路由, 目标投影, 目标投影错误},
};

/// WIP：尚未接入生产，恢复流程也尚未迁移。
/// 必须从连接启动起独占并按序消费事件，不得先使用无序号接收接口。
/// 调用方必须持续消费事件；消费停止或积压时关闭唯一连接。
pub enum 目标控制事件 {
    上游 {
        序号: u64,
        操作: Option<String>,
        线程: Option<String>,
        事件: AppServerEvent,
    },
    服务端请求 {
        序号: u64,
        操作: Option<String>,
        线程: Option<String>,
        请求: Value,
    },
    /// 投影确认新的活动轮次；对应原始通知已先发送。
    轮次开始 {
        操作: String,
        线程: String,
        轮次: String,
    },
    目标变化 {
        操作: String,
        线程: String,
        目标: Option<Value>,
        已清除: bool,
        来源: 目标更新来源,
        轮次: Option<String>,
    },
    消息 {
        操作: String,
        线程: String,
        标识: String,
        内容: String,
        阶段: Option<String>,
    },
    结果 {
        操作: String,
        线程: String,
        状态: String,
        轮次: Option<String>,
        轮次状态: Option<String>,
        目标: Option<Value>,
        文本: String,
    },
    失败 {
        操作: String,
        线程: String,
        代码: 目标失败代码,
        原因: String,
    },
    可重试错误 {
        操作: String,
        线程: String,
        参数: Value,
    },
    上游错误 {
        操作: String,
        线程: String,
        参数: Value,
    },
}

/// 稳定错误码由结构化失败原因决定；远端错误内容不进入通用失败事件。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum 目标失败代码 {
    缺失,
    暂停,
    超时,
    结果未知,
    失败,
    聚合错误,
}

impl 目标失败代码 {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::缺失 => "CODEX_THREAD_GOAL_MISSING",
            Self::暂停 => "CODEX_THREAD_GOAL_PAUSED",
            Self::超时 => "CODEX_THREAD_GOAL_TIMEOUT",
            Self::结果未知 => "CODEX_THREAD_GOAL_OUTCOME_UNKNOWN",
            Self::失败 => "CODEX_THREAD_GOAL_FAILED",
            Self::聚合错误 => "CODEX_THREAD_GOAL_AGGREGATION_ERROR",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum 目标更新来源 {
    通知,
    快照,
}

/// 设置是显式的上游写入，可能覆盖已有目标；获取不会激活暂停的目标。
pub enum 目标操作 {
    设置 {
        objective: String,
    },
    获取,
    /// 只建立投影；恢复设置期间不发起上游请求或发布终态。
    恢复跟踪,
}

pub struct 目标启动参数 {
    pub 操作: String,
    pub 线程: String,
    pub 动作: 目标操作,
    pub 请求超时: Duration,
    /// 零表示不设置 Goal 完成期限；请求超时仍独立生效。
    pub 完成超时: Duration,
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum 恢复请求错误 {
    #[error("Recovery ownership was lost; the request outcome may be unknown")]
    租约失权,
    #[error("The Goal does not exist")]
    目标缺失,
    #[error("The official method is not supported")]
    不支持,
    #[error("The official request was rejected")]
    拒绝,
    #[error("The request outcome is unknown")]
    结果未知,
    #[error("The Goal snapshot is invalid or stale")]
    快照无效,
    #[error("The recovery request is invalid or unavailable")]
    不可用,
    #[error("The controller is closed")]
    已关闭,
}

enum 命令 {
    启动(目标启动参数, oneshot::Sender<Result<(), String>>),
    恢复请求 {
        线程: String,
        方法: String,
        参数: Value,
        超时: Duration,
        回复: oneshot::Sender<Result<Value, 恢复请求错误>>,
    },
    新激活周期(String, oneshot::Sender<Result<(), String>>),
    恢复就绪(String, oneshot::Sender<Result<(), String>>),
    租约失权(String, oneshot::Sender<bool>),
    停止(String, oneshot::Sender<bool>),
    关闭(oneshot::Sender<Result<(), 连接错误>>),
}

struct 运行中 {
    操作: String,
    代次: u64,
    截止: Option<Instant>,
    已响应: bool,
    最近快照相关通知序号: u64,
    请求超时: Duration,
    补充回读次数: u8,
    恢复准备中: bool,
    完成超时: Duration,
    恢复请求中: bool,
    恢复回复: Option<oneshot::Sender<Result<Value, 恢复请求错误>>>,
    激活周期已开始: bool,
    激活写入已发: bool,
}

struct 恢复响应 {
    线程: String,
    代次: u64,
    方法: String,
    结果: Result<Value, 恢复请求错误>,
    结果未知: bool,
    事件水位: u64,
}

struct 请求结果 {
    线程: String,
    代次: u64,
    结果: Result<Value, (目标失败代码, String)>,
    方法: &'static str,
    结果未知: bool,
    事件水位: u64,
}

#[derive(Clone)]
pub struct 目标控制器 {
    命令: mpsc::Sender<命令>,
    连接: Codex连接,
}

impl 目标控制器 {
    /// 接收已初始化连接的唯一事件接收器；不得再由其他任务读取该接收器。
    pub fn 启动(
        连接: Codex连接,
        上游: Codex事件接收器,
    ) -> (Self, mpsc::Receiver<目标控制事件>) {
        Self::启动于水位(连接, 上游, 0)
    }

    /// 握手阶段独占消费者须先按序处理并交付所有事件，再以最后处理序号移交接收器。
    /// 水位不得跳过、重放或与另一个消费者共享；移交后不再读取该接收器。
    pub fn 启动于水位(
        连接: Codex连接,
        上游: Codex事件接收器,
        已应用水位: u64,
    ) -> (Self, mpsc::Receiver<目标控制事件>) {
        let (命令发送, 命令接收) = mpsc::channel(64);
        let (事件发送, 事件接收) = mpsc::channel(128);
        tokio::spawn(运行(连接.clone(), 上游, 命令接收, 事件发送, 已应用水位));
        (
            Self {
                命令: 命令发送,
                连接,
            },
            事件接收,
        )
    }

    /// 确认跟踪已建立；上游请求和最终结果通过事件异步返回。
    pub async fn 开始(&self, 参数: 目标启动参数) -> Result<(), String> {
        let (发送, 接收) = oneshot::channel();
        self.命令
            .send(命令::启动(参数, 发送))
            .await
            .map_err(|_| "控制器已关闭".to_owned())?;
        接收.await.map_err(|_| "控制器已关闭".to_owned())?
    }

    /// 恢复期间仅允许指定线程的官方恢复方法；必须持续消费事件并回复审批。
    /// 只有处理完响应水位之前的所有事件后才返回；远端错误文本不会被转发。
    pub async fn 恢复请求(
        &self,
        线程: String,
        方法: String,
        参数: Value,
        超时: Duration,
    ) -> Result<Value, 恢复请求错误> {
        let (发送, 接收) = oneshot::channel();
        self.命令
            .send(命令::恢复请求 {
                线程,
                方法,
                参数,
                超时,
                回复: 发送,
            })
            .await
            .map_err(|_| 恢复请求错误::已关闭)?;
        接收.await.map_err(|_| 恢复请求错误::已关闭)?
    }

    /// 在发送激活写入之前调用；失败后不得继续使用原投影，须核对上游状态。
    pub async fn 开始恢复激活周期(&self, 线程: String) -> Result<(), String> {
        let (发送, 接收) = oneshot::channel();
        self.命令
            .send(命令::新激活周期(线程, 发送))
            .await
            .map_err(|_| "控制器已关闭".to_owned())?;
        接收.await.map_err(|_| "控制器已关闭".to_owned())?
    }

    /// 全部恢复 RPC 和持久状态操作成功后，开启终态输出及可选完成超时。
    pub async fn 恢复就绪(&self, 线程: String) -> Result<(), String> {
        let (发送, 接收) = oneshot::channel();
        self.命令
            .send(命令::恢复就绪(线程, 发送))
            .await
            .map_err(|_| "控制器已关闭".to_owned())?;
        接收.await.map_err(|_| "控制器已关闭".to_owned())?
    }

    /// 租约监视器发现失权时立即调用。已发送的 RPC 仍可能在上游执行；
    /// 本地等待立即返回租约失权，线程封存，迟到响应仅用于清理连接。
    /// 调用返回后不得继续持久化或激活；重新获取锁后须独立核对上游。
    pub async fn 恢复租约失权(&self, 线程: String) -> Result<bool, String> {
        let (发送, 接收) = oneshot::channel();
        self.命令
            .send(命令::租约失权(线程, 发送))
            .await
            .map_err(|_| "控制器已关闭".to_owned())?;
        接收.await.map_err(|_| "控制器已关闭".to_owned())
    }

    /// 只停止本地跟踪，不修改官方 Goal 或中断上游轮次。
    /// 结果未确认的线程在此控制器生命周期内不能重新跟踪。
    pub async fn 结束跟踪(&self, 线程: String) -> Result<bool, String> {
        let (发送, 接收) = oneshot::channel();
        self.命令
            .send(命令::停止(线程, 发送))
            .await
            .map_err(|_| "控制器已关闭".to_owned())?;
        接收.await.map_err(|_| "控制器已关闭".to_owned())
    }

    pub async fn 回复服务端(&self, 编号: Value, 结果: Value) -> Result<(), 连接错误> {
        self.连接.回复服务端(编号, 结果).await
    }

    pub async fn 回复服务端错误(
        &self,
        编号: Value,
        代码: i64,
        消息: String,
        数据: Option<Value>,
    ) -> Result<(), 连接错误> {
        self.连接.回复服务端错误(编号, 代码, 消息, 数据).await
    }

    pub async fn 关闭(&self) -> Result<(), 连接错误> {
        let (发送, 接收) = oneshot::channel();
        self.命令
            .send(命令::关闭(发送))
            .await
            .map_err(|_| 连接错误::已断开)?;
        接收.await.map_err(|_| 连接错误::已断开)?
    }
}

async fn 运行(
    连接: Codex连接,
    mut 上游: Codex事件接收器,
    mut 命令: mpsc::Receiver<命令>,
    事件: mpsc::Sender<目标控制事件>,
    mut 已应用水位: u64,
) {
    let mut 路由 = 目标事件路由::default();
    let mut 活动 = HashMap::<String, 运行中>::new();
    let mut 不确定线程 = HashSet::<String>::new();
    let (请求发送, mut 请求接收) = mpsc::channel::<请求结果>(64);
    let (恢复发送, mut 恢复接收) = mpsc::channel::<恢复响应>(64);
    let mut 待恢复响应 = Vec::<恢复响应>::new();
    let mut 代次 = 0_u64;
    let mut 未完成请求 = 0_usize;
    let mut 待应用响应 = Vec::<请求结果>::new();
    let mut 时钟 = tokio::time::interval(Duration::from_millis(50));
    let mut 关闭回复 = None;
    '控制循环: loop {
        while let Some(位置) = 待恢复响应
            .iter()
            .position(|响应| 响应.事件水位 <= 已应用水位)
        {
            let 响应 = 待恢复响应.swap_remove(位置);
            未完成请求 -= 1;
            let Some(项) = 活动
                .get_mut(&响应.线程)
                .filter(|项| 项.代次 == 响应.代次 && 项.恢复准备中)
            else {
                continue;
            };
            项.恢复请求中 = false;
            let Some(回复) = 项.恢复回复.take() else {
                continue;
            };
            if 回复.is_closed() {
                不确定线程.insert(响应.线程.clone());
                活动.remove(&响应.线程);
                路由.结束跟踪(&响应.线程);
                continue;
            }
            if 响应.结果未知 {
                不确定线程.insert(响应.线程.clone());
            }
            let 结果 = match 响应.结果 {
                Ok(值)
                    if matches!(响应.方法.as_str(), "thread/goal/get" | "thread/goal/set")
                        && 值.get("goal").is_some_and(|目标| !目标.is_null()) =>
                {
                    let 目标 = &值["goal"];
                    if 目标["threadId"] != 响应.线程
                        || 目标["status"].as_str().is_none_or(str::is_empty)
                    {
                        不确定线程.insert(响应.线程.clone());
                        Err(恢复请求错误::快照无效)
                    } else {
                        let 投影 = 路由.获取(&响应.线程).expect("活动跟踪必须有投影");
                        match 应用有序快照(
                            投影,
                            项.最近快照相关通知序号,
                            响应.事件水位,
                            目标.clone(),
                        ) {
                            Ok(true) => {
                                if 事件
                                    .try_send(目标控制事件::目标变化 {
                                        操作: 项.操作.clone(),
                                        线程: 响应.线程.clone(),
                                        目标: Some(目标.clone()),
                                        已清除: false,
                                        来源: 目标更新来源::快照,
                                        轮次: None,
                                    })
                                    .is_err()
                                {
                                    break '控制循环;
                                }
                                Ok(值)
                            }
                            _ => {
                                不确定线程.insert(响应.线程.clone());
                                Err(恢复请求错误::快照无效)
                            }
                        }
                    }
                }
                Ok(值)
                    if 响应.方法 == "thread/goal/get" && 值.get("goal") == Some(&Value::Null) =>
                {
                    Err(恢复请求错误::目标缺失)
                }
                Ok(_) if matches!(响应.方法.as_str(), "thread/goal/get" | "thread/goal/set") => {
                    不确定线程.insert(响应.线程.clone());
                    Err(恢复请求错误::快照无效)
                }
                结果 => 结果,
            };
            let 目标明确缺失 = matches!(结果, Err(恢复请求错误::目标缺失));
            if 回复.send(结果).is_err() {
                不确定线程.insert(响应.线程.clone());
            }
            if 目标明确缺失 {
                活动.remove(&响应.线程);
                路由.结束跟踪(&响应.线程);
            }
        }
        while let Some(位置) = 待应用响应
            .iter()
            .position(|响应| 响应.事件水位 <= 已应用水位)
        {
            let 响应 = 待应用响应.swap_remove(位置);
            未完成请求 -= 1;
            if 活动.get(&响应.线程).is_none_or(|项| 项.代次 != 响应.代次) {
                continue;
            }
            let mut 结果未知 = 响应.结果未知;
            let 错误 = match 响应.结果 {
                Ok(值) => match 值.get("goal").filter(|值| !值.is_null()) {
                    Some(目标)
                        if 目标["threadId"] == 响应.线程
                            && 目标["status"].as_str().is_some_and(|值| !值.is_empty()) =>
                    {
                        let 项 = 活动.get_mut(&响应.线程).unwrap();
                        项.已响应 = true;
                        let 投影 = 路由.获取(&响应.线程).unwrap();
                        let 回读 = 应用有序快照(
                            投影,
                            项.最近快照相关通知序号,
                            响应.事件水位,
                            目标.clone(),
                        );
                        match 回读 {
                            Ok(true) => {
                                if 事件
                                    .try_send(目标控制事件::目标变化 {
                                        操作: 项.操作.clone(),
                                        线程: 响应.线程.clone(),
                                        目标: Some(目标.clone()),
                                        已清除: false,
                                        来源: 目标更新来源::快照,
                                        轮次: None,
                                    })
                                    .is_err()
                                {
                                    break '控制循环;
                                }
                                None
                            }
                            Ok(false) if 投影.当前目标().is_none() && !投影.目标已清除() => {
                                if !允许补充回读(&mut 项.补充回读次数) {
                                    结果未知 = true;
                                    Some((
                                        目标失败代码::结果未知,
                                        "Goal 状态被更新，回读后仍无法确认".into(),
                                    ))
                                } else {
                                    项.已响应 = false;
                                    未完成请求 += 1;
                                    派发请求(
                                        连接.clone(),
                                        请求发送.clone(),
                                        响应.线程.clone(),
                                        响应.代次,
                                        项.请求超时,
                                        "thread/goal/get",
                                        json!({"threadId":响应.线程}),
                                    );
                                    None
                                }
                            }
                            Ok(false) => None,
                            Err(错误) => {
                                结果未知 = true;
                                Some((目标失败代码::聚合错误, 错误.to_string()))
                            }
                        }
                    }
                    _ if 响应.方法 == "thread/goal/get" && 值.get("goal") == Some(&Value::Null) => {
                        Some((目标失败代码::缺失, "未找到 Goal".into()))
                    }
                    _ => {
                        结果未知 = true;
                        Some((目标失败代码::结果未知, "上游未返回有效的 Goal".into()))
                    }
                },
                Err(错误) => Some(错误),
            };
            if let Some((代码, 错误)) = 错误 {
                if 结果未知 {
                    不确定线程.insert(响应.线程.clone());
                }
                if !失败(&mut 活动, &mut 路由, &事件, &响应.线程, 代码, 错误) {
                    break '控制循环;
                }
            } else if !输出(&mut 活动, &mut 不确定线程, &mut 路由, &事件, &响应.线程)
            {
                break '控制循环;
            }
        }
        tokio::select! {
            _ = 事件.closed() => break,
            命令值 = 命令.recv() => match 命令值 {
                Some(命令::启动(参数, 回复)) => {
                    if 回复.is_closed() { continue; }
                    if 不确定线程.len() >= 128 { let _ = 回复.send(Err("待核对线程过多".into())); continue; }
                    if 不确定线程.contains(&参数.线程) { let _ = 回复.send(Err("此线程的上游执行结果未知，必须先重新核对".into())); continue; }
                    if 参数.操作.is_empty() || 参数.操作.len() > 1024 || 活动.values().any(|项| 项.操作 == 参数.操作) || 参数.请求超时.is_zero() {
                        let _ = 回复.send(Err("操作标识或超时无效，或操作标识已被使用".into()));
                        continue;
                    }
                    if 未完成请求 >= 64 { let _ = 回复.send(Err("等待上游响应的请求过多".into())); continue; }
                    let 恢复准备中 = matches!(参数.动作, 目标操作::恢复跟踪);
                    let 截止 = if 参数.完成超时.is_zero() || 恢复准备中 { None } else { let Some(截止) = Instant::now().checked_add(参数.完成超时) else { let _ = 回复.send(Err("完成超时无效".into())); continue; }; Some(截止) };
                    if Instant::now().checked_add(参数.请求超时).is_none() { let _ = 回复.send(Err("请求超时无效".into())); continue; }
                    let Some(下个代次) = 代次.checked_add(1) else { let _ = 回复.send(Err("操作代次耗尽".into())); break; };
                    match 路由.开始跟踪(&参数.线程) {
                        Ok(_) => (),
                        Err(错误) => { let _ = 回复.send(Err(错误.to_string())); continue; }
                    };
                    代次 = 下个代次;
                    let (方法, 请求参数) = match 参数.动作 {
                        目标操作::设置 { objective } => (Some("thread/goal/set"), json!({"threadId":参数.线程,"objective":objective,"status":"active"})),
                        目标操作::获取 => (Some("thread/goal/get"), json!({"threadId":参数.线程})),
                        目标操作::恢复跟踪 => (None, Value::Null),
                    };
                    活动.insert(参数.线程.clone(), 运行中 { 操作: 参数.操作, 代次, 截止, 已响应: false, 最近快照相关通知序号: 0, 请求超时: 参数.请求超时, 补充回读次数: 0, 恢复准备中, 完成超时: 参数.完成超时, 恢复请求中: false, 恢复回复: None, 激活周期已开始: false, 激活写入已发: false });
                    if let Some(方法) = 方法 { 未完成请求 += 1; 派发请求(连接.clone(), 请求发送.clone(), 参数.线程, 下个代次, 参数.请求超时, 方法, 请求参数); }
                    let _ = 回复.send(Ok(()));
                }
                Some(命令::恢复请求 { 线程, 方法, 参数, 超时, 回复 }) => {
                    if 回复.is_closed() { continue; }
                    if 不确定线程.contains(&线程) { let _ = 回复.send(Err(恢复请求错误::结果未知)); continue; }
                    let Some(项) = 活动.get_mut(&线程).filter(|项| 项.恢复准备中) else { let _ = 回复.send(Err(恢复请求错误::不可用)); continue; };
                    if 项.恢复请求中 || 未完成请求 >= 64 || 超时.is_zero() || Instant::now().checked_add(超时).is_none()
                        || !matches!(方法.as_str(), "thread/goal/get" | "thread/goal/set" | "thread/resume" | "thread/settings/update")
                        || 参数.get("threadId").and_then(Value::as_str) != Some(线程.as_str())
                        || (方法 == "thread/goal/set" && 参数["status"] == "active" && (!项.激活周期已开始 || 项.激活写入已发))
                        || (方法 == "thread/goal/set" && (!matches!(参数.get("status").and_then(Value::as_str), Some("paused" | "active")) || 参数.as_object().is_none_or(|对象| 对象.len() != 2))) {
                        let _ = 回复.send(Err(恢复请求错误::不可用)); continue;
                    }
                    if 方法 == "thread/goal/set" && 参数["status"] == "active" { 项.激活写入已发 = true; }
                    项.恢复请求中 = true;
                    项.恢复回复 = Some(回复);
                    未完成请求 += 1;
                    派发恢复请求(连接.clone(), 恢复发送.clone(), 线程, 项.代次, (方法, 参数), 超时);
                }
                Some(命令::新激活周期(线程, 回复)) => {
                    if 回复.is_closed() { continue; }
                    let 结果 = if 不确定线程.contains(&线程) { Err("此线程的上游执行结果未知，必须先重新核对".into()) }
                    else if 活动.get(&线程).is_some_and(|项| 项.恢复准备中 && !项.恢复请求中 && !项.激活周期已开始)
                        && 路由.获取(&线程).is_some_and(|投影| 投影.目标状态() == Some("paused")) {
                        路由.获取(&线程).expect("活动跟踪必须有投影").开始新激活周期();
                        活动.get_mut(&线程).expect("活动跟踪必须存在").激活周期已开始 = true;
                        Ok(())
                    } else { Err("线程未处于可切换周期的恢复阶段".into()) };
                    let _ = 回复.send(结果);
                }
                Some(命令::恢复就绪(线程, 回复)) => {
                    if 回复.is_closed() { continue; }
                    let 结果 = if 不确定线程.contains(&线程) { Err("此线程的上游执行结果未知，必须先重新核对".into()) }
                    else if 路由.获取(&线程).is_none_or(|投影| 投影.当前目标().is_none() || 投影.目标状态() == Some("paused")) { Err("尚未确认可恢复的目标".into()) }
                    else if let Some(项) = 活动.get_mut(&线程).filter(|项| 项.恢复准备中 && !项.恢复请求中) {
                        let 截止 = if 项.完成超时.is_zero() { None } else { Instant::now().checked_add(项.完成超时) };
                        if !项.完成超时.is_zero() && 截止.is_none() { Err("完成超时无效".into()) }
                        else { 项.截止 = 截止; 项.已响应 = true; 项.恢复准备中 = false; Ok(()) }
                    } else { Err("线程未处于可完成的恢复阶段".into()) };
                    let 成功 = 结果.is_ok();
                    let _ = 回复.send(结果);
                    if 成功 && !输出(&mut 活动, &mut 不确定线程, &mut 路由, &事件, &线程) { break; }
                }
                Some(命令::租约失权(线程, 回复)) | Some(命令::停止(线程, 回复)) => {
                    let 项 = 活动.remove(&线程);
                    let 已存在 = 项.is_some();
                    if let Some(mut 项) = 项 {
                        不确定线程.insert(线程.clone());
                        if let Some(等待) = 项.恢复回复.take() { let _ = 等待.send(Err(恢复请求错误::租约失权)); }
                    }
                    路由.结束跟踪(&线程);
                    let _ = 回复.send(已存在);
                }
                Some(命令::关闭(回复)) => { 关闭回复 = Some(回复); break; }
                None => break,
            },
            Some(响应) = 请求接收.recv() => {
                待应用响应.push(响应);
            },
            Some(响应) = 恢复接收.recv() => { 待恢复响应.push(响应); },
            事件值 = 上游.recv带序号() => match 事件值 {
                Some((序号, 上游事件)) => {
                    if 已应用水位.checked_add(1) != Some(序号) { break; }
                    已应用水位 = 序号;
                    if let AppServerEvent::ServerRequest(请求) = 上游事件 {
                        let 线程 = 请求.pointer("/params/threadId").and_then(Value::as_str).map(str::to_owned);
                        let 操作 = 线程.as_ref().and_then(|线程| 活动.get(线程)).map(|项| 项.操作.clone());
                        if 事件.try_send(目标控制事件::服务端请求 { 序号, 操作, 线程, 请求 }).is_err() { break; }
                        continue;
                    }
                    let 事件线程 = match &上游事件 { AppServerEvent::Notification(消息) => 消息.pointer("/params/threadId").and_then(Value::as_str).map(str::to_owned), _ => None };
                    let 事件操作 = 事件线程.as_ref().and_then(|线程| 活动.get(线程)).map(|项| 项.操作.clone());
                    let 通知 = match &上游事件 { AppServerEvent::Notification(消息) => Some(消息.clone()), _ => None };
                    if 事件.try_send(目标控制事件::上游 { 序号, 操作: 事件操作, 线程: 事件线程, 事件: 上游事件 }).is_err() { break; }
                    if let Some(消息) = &通知 {
                        let 线程 = 消息.pointer("/params/threadId").and_then(Value::as_str).map(str::to_owned);
                        if let Some(项) = 线程.as_ref().and_then(|线程| 活动.get_mut(线程)) { 更新快照水位(&mut 项.最近快照相关通知序号, 消息, 序号); }
                        let 事件轮次 = 消息.pointer("/params/turn/id").and_then(Value::as_str);
                        let 先前已开始 = 线程.as_ref().and_then(|线程| 路由.获取(线程)).zip(事件轮次).is_some_and(|(投影, 轮次)| 投影.轮次已开始(轮次));
                        let 先前 = 线程.as_ref().and_then(|线程| 路由.获取(线程)).map(|投影| (投影.当前目标().cloned(), 投影.目标已清除()));
                        if let Err(错误) = 路由.处理通知(消息) {
                            if let Some(线程) = &线程 { 不确定线程.insert(线程.clone()); }
                            if let Some(线程) = &线程 && !失败(&mut 活动, &mut 路由, &事件, 线程, 目标失败代码::聚合错误, 错误.to_string()) { break; }
                        } else if let Some(线程) = &线程 {
                            if let (Some(项), Some(投影)) = (活动.get(线程), 路由.获取(线程)) {
                                let 当前轮次 = 投影.当前轮次();
                                if 消息["method"] == "turn/started" && !先前已开始 && 当前轮次 == 事件轮次
                                    && let Some(轮次) = 当前轮次
                                    && 事件.try_send(目标控制事件::轮次开始 { 操作: 项.操作.clone(), 线程: 线程.clone(), 轮次: 轮次.into() }).is_err() { break; }
                                let 当前 = (投影.当前目标().cloned(), 投影.目标已清除());
                                if 先前.as_ref().is_some_and(|先前| *先前 != 当前) && 事件.try_send(目标控制事件::目标变化 { 操作: 项.操作.clone(), 线程: 线程.clone(), 目标: 当前.0, 已清除: 当前.1, 来源: 目标更新来源::通知, 轮次: 消息.pointer("/params/turnId").or_else(|| 消息.pointer("/params/turn/id")).and_then(Value::as_str).map(str::to_owned) }).is_err() { break; }
                            }
                            if !输出(&mut 活动, &mut 不确定线程, &mut 路由, &事件, 线程) { break; }
                        }
                    }
                }
                None => {
                    for 线程 in 活动.keys().cloned().collect::<Vec<_>>() {
                        if !失败(&mut 活动, &mut 路由, &事件, &线程, 目标失败代码::结果未知, "连接已断开，执行结果未知".into()) { break; }
                    }
                    break;
                }
            },
            _ = 时钟.tick() => {
                let 取消: Vec<_> = 活动.iter().filter(|(_, 项)| 项.恢复回复.as_ref().is_some_and(|回复| 回复.is_closed())).map(|(线程, _)| 线程.clone()).collect();
                for 线程 in 取消 { 不确定线程.insert(线程.clone()); 活动.remove(&线程); 路由.结束跟踪(&线程); }
                let 过期: Vec<_> = 活动.iter().filter(|(_, 项)| 项.截止.is_some_and(|截止| Instant::now() >= 截止)).map(|(线程, _)| 线程.clone()).collect();
                for 线程 in 过期 { 不确定线程.insert(线程.clone()); if !失败(&mut 活动, &mut 路由, &事件, &线程, 目标失败代码::超时, "Goal 等待超时，执行结果未知".into()) { break '控制循环; } }
            }
        }
    }
    for 线程 in 活动.keys().cloned().collect::<Vec<_>>() {
        if !失败(
            &mut 活动,
            &mut 路由,
            &事件,
            &线程,
            目标失败代码::结果未知,
            "控制器关闭，执行结果未知".into(),
        ) {
            break;
        }
    }
    let 清理 = 连接.关闭().await;
    if let Some(回复) = 关闭回复 {
        let _ = 回复.send(清理);
    }
}

fn 允许补充回读(次数: &mut u8) -> bool {
    if *次数 >= 1 {
        return false;
    }
    *次数 += 1;
    true
}

fn 派发恢复请求(
    连接: Codex连接,
    发送: mpsc::Sender<恢复响应>,
    线程: String,
    代次: u64,
    请求: (String, Value),
    超时: Duration,
) {
    tokio::spawn(async move {
        let (方法, 参数) = 请求;
        let (结果, 结果未知, 事件水位) =
            match tokio::time::timeout(超时, 连接.请求带事件水位(&方法, 参数)).await
            {
                Ok(Ok(响应)) => match 响应.结果 {
                    Ok(值) => (Ok(值), false, 响应.事件水位),
                    Err(连接错误::远端(错误)) => (
                        Err(if 错误["code"] == -32601 {
                            恢复请求错误::不支持
                        } else {
                            恢复请求错误::拒绝
                        }),
                        false,
                        响应.事件水位,
                    ),
                    Err(_) => (Err(恢复请求错误::结果未知), true, 响应.事件水位),
                },
                Ok(Err(_)) => (Err(恢复请求错误::结果未知), true, 0),
                Err(_) => (Err(恢复请求错误::结果未知), true, 0),
            };
        let _ = 发送
            .send(恢复响应 {
                线程,
                代次,
                方法,
                结果,
                结果未知,
                事件水位,
            })
            .await;
    });
}

fn 派发请求(
    连接: Codex连接,
    发送: mpsc::Sender<请求结果>,
    线程: String,
    代次: u64,
    超时: Duration,
    方法: &'static str,
    参数: Value,
) {
    tokio::spawn(async move {
        let (结果, 结果未知, 事件水位) =
            match tokio::time::timeout(超时, 连接.请求带事件水位(方法, 参数)).await {
                Ok(Ok(响应)) => match 响应.结果 {
                    Ok(值) => (Ok(值), false, 响应.事件水位),
                    Err(连接错误::远端(_)) => (
                        Err((目标失败代码::失败, "上游拒绝请求".into())),
                        false,
                        响应.事件水位,
                    ),
                    Err(_) => (
                        Err((目标失败代码::结果未知, "上游请求结果未知".into())),
                        true,
                        响应.事件水位,
                    ),
                },
                Ok(Err(_)) => (
                    Err((目标失败代码::结果未知, "上游请求结果未知".into())),
                    true,
                    0,
                ),
                Err(_) => (
                    Err((目标失败代码::结果未知, "上游请求超时，执行结果未知".into())),
                    true,
                    0,
                ),
            };
        let _ = 发送
            .send(请求结果 {
                线程,
                代次,
                结果,
                方法,
                结果未知,
                事件水位,
            })
            .await;
    });
}

fn 影响快照(消息: &Value) -> bool {
    matches!(
        消息["method"].as_str(),
        Some("thread/goal/updated" | "thread/goal/cleared" | "turn/started" | "turn/completed")
    )
}

fn 更新快照水位(水位: &mut u64, 消息: &Value, 序号: u64) {
    if 影响快照(消息) {
        *水位 = 序号;
    }
}

fn 应用有序快照(
    投影: &mut 目标投影,
    最近通知: u64,
    水位: u64,
    目标: Value,
) -> Result<bool, 目标投影错误> {
    if 最近通知 > 水位 {
        return Ok(false);
    }
    let 标记 = 投影.捕获回读标记();
    投影.应用回读(标记, 目标)
}

fn 失败(
    活动: &mut HashMap<String, 运行中>,
    路由: &mut 目标事件路由,
    事件: &mpsc::Sender<目标控制事件>,
    线程: &str,
    代码: 目标失败代码,
    原因: String,
) -> bool {
    路由.结束跟踪(线程);
    活动.remove(线程).is_none_or(|项| {
        事件
            .try_send(目标控制事件::失败 {
                操作: 项.操作,
                线程: 线程.into(),
                代码,
                原因,
            })
            .is_ok()
    })
}

fn 输出(
    活动: &mut HashMap<String, 运行中>,
    不确定线程: &mut HashSet<String>,
    路由: &mut 目标事件路由,
    事件: &mpsc::Sender<目标控制事件>,
    线程: &str,
) -> bool {
    let Some(项) = 活动.get(线程) else {
        return true;
    };
    let Some(投影) = 路由.获取(线程) else {
        return true;
    };
    for 参数 in 投影.取出待发送可重试错误() {
        if 事件
            .try_send(目标控制事件::可重试错误 {
                操作: 项.操作.clone(),
                线程: 线程.into(),
                参数,
            })
            .is_err()
        {
            return false;
        }
    }
    if let Some(参数) = 投影.不可重试错误().cloned() {
        let 操作 = 项.操作.clone();
        活动.remove(线程);
        不确定线程.insert(线程.into());
        路由.结束跟踪(线程);
        return 事件
            .try_send(目标控制事件::上游错误 {
                操作,
                线程: 线程.into(),
                参数,
            })
            .is_ok();
    }
    for 消息 in 投影.取出待发送消息() {
        if 事件
            .try_send(目标控制事件::消息 {
                操作: 项.操作.clone(),
                线程: 线程.into(),
                标识: 消息.标识,
                内容: 消息.内容,
                阶段: 消息.阶段,
            })
            .is_err()
        {
            return false;
        }
    }
    if !项.已响应 {
        return true;
    }
    let 终态 = if 投影.目标已清除() {
        Some((
            "cleared".to_owned(),
            投影.当前轮次().map(str::to_owned),
            None,
        ))
    } else {
        投影.已确认终态().map(|(状态, 轮次, 轮次状态)| {
            (
                状态.to_owned(),
                轮次.map(str::to_owned),
                轮次状态.map(str::to_owned),
            )
        })
    };
    if let Some((状态, 轮次, 轮次状态)) = 终态 {
        let 结果 = 目标控制事件::结果 {
            操作: 项.操作.clone(),
            线程: 线程.into(),
            状态,
            轮次,
            轮次状态,
            目标: 投影.当前目标().cloned(),
            文本: 投影.输出文本(),
        };
        活动.remove(线程);
        路由.结束跟踪(线程);
        return 事件.try_send(结果).is_ok();
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::codex::app_server::tests::test_app_server;

    #[tokio::test]
    async fn 双租约监控可中断控制器恢复请求() {
        use crate::codex::goal_resume::{双租约保护, 恢复错误};
        for 失权运行锁 in [true, false] {
            let 进程 = test_app_server(
                r#"$null=[Console]::In.ReadLine(); [Console]::Out.WriteLine('{"method":"fixture/received"}'); Start-Sleep -Seconds 60"#,
                r#"IFS= read -r request; printf '%s\n' '{"method":"fixture/received"}'; exec sleep 60"#,
            ).await;
            let (连接, 上游) = Codex连接::启动(进程);
            let (控制, mut 事件) = 目标控制器::启动(连接, 上游);
            let mut 参数a = 参数("a", "op", Duration::ZERO);
            参数a.动作 = 目标操作::恢复跟踪;
            控制.开始(参数a).await.unwrap();
            let (运行, 运行通知) = tokio::sync::watch::channel(false);
            let (恢复, 恢复通知) = tokio::sync::watch::channel(false);
            let 请求控制 = 控制.clone();
            let 封存控制 = 控制.clone();
            let 任务 = tokio::spawn(async move {
                let mut 保护 = 双租约保护::新建(&|| true, &|| true, 运行通知, 恢复通知);
                保护
                    .执行(
                        async move {
                            请求控制
                                .恢复请求(
                                    "a".into(),
                                    "thread/goal/get".into(),
                                    json!({"threadId":"a"}),
                                    Duration::from_secs(10),
                                )
                                .await
                                .map_err(|_| 恢复错误::基础设施)
                        },
                        || async move {
                            let _ = 封存控制.恢复租约失权("a".into()).await;
                        },
                    )
                    .await
            });
            tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    if matches!(事件.recv().await, Some(目标控制事件::上游 { 事件: AppServerEvent::Notification(消息), .. }) if 消息["method"] == "fixture/received") { break; }
                }
            }).await.unwrap();
            if 失权运行锁 {
                运行.send_replace(true);
            } else {
                恢复.send_replace(true);
            }
            assert!(matches!(
                tokio::time::timeout(Duration::from_secs(1), 任务)
                    .await
                    .unwrap()
                    .unwrap(),
                Err(恢复错误::租约失权)
            ));
            assert!(
                控制
                    .开始(参数("a", "again", Duration::from_secs(5)))
                    .await
                    .is_err()
            );
            控制.关闭().await.unwrap();
        }
    }

    #[tokio::test]
    async fn 发起恢复请求前失权不向上游写入() {
        let 进程 = test_app_server(
            r#"$null=[Console]::In.ReadLine(); [Console]::Out.WriteLine('{"method":"fixture/unexpected"}'); Start-Sleep -Seconds 60"#,
            r#"IFS= read -r request; printf '%s\n' '{"method":"fixture/unexpected"}'; exec sleep 60"#,
        ).await;
        let (连接, 上游) = Codex连接::启动(进程);
        let (控制, mut 事件) = 目标控制器::启动(连接, 上游);
        let mut 参数 = 参数("a", "op", Duration::ZERO);
        参数.动作 = 目标操作::恢复跟踪;
        控制.开始(参数).await.unwrap();
        assert!(控制.恢复租约失权("a".into()).await.unwrap());
        assert!(matches!(
            控制
                .恢复请求(
                    "a".into(),
                    "thread/goal/set".into(),
                    json!({"threadId":"a","status":"paused"}),
                    Duration::from_secs(5)
                )
                .await,
            Err(恢复请求错误::结果未知)
        ));
        assert!(
            tokio::time::timeout(Duration::from_millis(250), 事件.recv())
                .await
                .is_err()
        );
        控制.关闭().await.unwrap();
    }

    #[tokio::test]
    async fn 恢复租约失权立即中止等待且迟到响应不影响其他线程() {
        恢复中断并隔离迟到响应(false).await;
    }

    #[tokio::test]
    async fn 恢复调用方取消后隔离线程与迟到响应() {
        恢复中断并隔离迟到响应(true).await;
    }

    async fn 恢复中断并隔离迟到响应(调用方取消: bool) {
        let 进程 = test_app_server(
            r#"$a=[Console]::In.ReadLine()|ConvertFrom-Json; [Console]::Out.WriteLine('{"method":"fixture/received","params":{"threadId":"a"}}'); $release=[Console]::In.ReadLine()|ConvertFrom-Json; if($release.method -ne 'fixture/release'){exit 2}; [Console]::Out.WriteLine((@{id=$a.id;result=@{goal=@{threadId='a';status='active'}}}|ConvertTo-Json -Compress -Depth 10)); $b=[Console]::In.ReadLine()|ConvertFrom-Json; [Console]::Out.WriteLine((@{id=$b.id;result=@{goal=@{threadId='b';status='blocked'}}}|ConvertTo-Json -Compress -Depth 10)); Start-Sleep -Seconds 60"#,
            r#"IFS= read -r a; printf '%s\n' '{"method":"fixture/received","params":{"threadId":"a"}}'; IFS= read -r release; case "$release" in *'"method":"fixture/release"'*) ;; *) exit 2 ;; esac; printf '%s\n' '{"id":1,"result":{"goal":{"threadId":"a","status":"active"}}}'; IFS= read -r b; printf '%s\n' '{"id":2,"result":{"goal":{"threadId":"b","status":"blocked"}}}'; exec sleep 60"#,
        ).await;
        let (连接, 上游) = Codex连接::启动(进程);
        let (控制, mut 事件) = 目标控制器::启动(连接.clone(), 上游);
        let mut 参数a = 参数("a", "op-a", Duration::ZERO);
        参数a.动作 = 目标操作::恢复跟踪;
        控制.开始(参数a).await.unwrap();
        let 副本 = 控制.clone();
        let 请求 = tokio::spawn(async move {
            副本
                .恢复请求(
                    "a".into(),
                    "thread/goal/get".into(),
                    json!({"threadId":"a"}),
                    Duration::from_secs(10),
                )
                .await
        });
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if matches!(事件.recv().await, Some(目标控制事件::上游 { 事件: AppServerEvent::Notification(消息), .. }) if 消息["method"] == "fixture/received") { break; }
            }
        }).await.unwrap();
        if 调用方取消 {
            请求.abort();
            assert!(请求.await.unwrap_err().is_cancelled());
            // 让控制器的周期性取消检查观察到关闭的回复通道。
            tokio::time::sleep(Duration::from_millis(150)).await;
        } else {
            assert!(控制.恢复租约失权("a".into()).await.unwrap());
            assert!(matches!(
                tokio::time::timeout(Duration::from_secs(1), 请求)
                    .await
                    .unwrap()
                    .unwrap(),
                Err(恢复请求错误::租约失权)
            ));
        }
        assert!(
            控制
                .开始(参数("a", "again", Duration::from_secs(2)))
                .await
                .is_err()
        );
        assert!(控制.恢复就绪("a".into()).await.is_err());
        连接
            .发送原始(json!({"method":"fixture/release"}))
            .await
            .unwrap();
        let mut 参数b = 参数("b", "op-b", Duration::from_secs(5));
        参数b.动作 = 目标操作::获取;
        控制.开始(参数b).await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                match 事件.recv().await.expect("事件流提前关闭") {
                    目标控制事件::目标变化 { 线程, .. } if 线程 == "a" => {
                        panic!("失权后不能应用迟到快照")
                    }
                    目标控制事件::结果 { 线程, 状态, .. } if 线程 == "b" => {
                        assert_eq!(状态, "blocked");
                        break;
                    }
                    目标控制事件::失败 { 原因, .. } => panic!("{原因}"),
                    _ => {}
                }
            }
        })
        .await
        .unwrap();
        控制.关闭().await.unwrap();
    }

    #[tokio::test]
    async fn 恢复跟踪不写入且请求等待审批与通知水位() {
        let 进程 = test_app_server(
            r#"$a=[Console]::In.ReadLine()|ConvertFrom-Json; if($a.method -ne 'thread/goal/get'){exit 2}; [Console]::Out.WriteLine('{"method":"turn/started","params":{"threadId":"a","turn":{"id":"old"}}}'); [Console]::Out.WriteLine('{"id":"approval","method":"approve","params":{"threadId":"a"}}'); $r=[Console]::In.ReadLine()|ConvertFrom-Json; if($r.id -ne 'approval' -or $r.result.ok -ne $true){exit 3}; [Console]::Out.WriteLine((@{id=$a.id;result=@{goal=@{threadId='a';status='paused';updatedAt=42}}}|ConvertTo-Json -Compress -Depth 10)); $b=[Console]::In.ReadLine()|ConvertFrom-Json; if($b.method -ne 'thread/goal/set' -or $b.params.status -ne 'active'){exit 4}; [Console]::Out.WriteLine((@{id=$b.id;result=@{goal=@{threadId='a';status='active';updatedAt=43}}}|ConvertTo-Json -Compress -Depth 10)); Start-Sleep -Seconds 60"#,
            r#"IFS= read -r a; case "$a" in *'thread/goal/get'*) ;; *) exit 2 ;; esac; printf '%s\n' '{"method":"turn/started","params":{"threadId":"a","turn":{"id":"old"}}}' '{"id":"approval","method":"approve","params":{"threadId":"a"}}'; IFS= read -r r; case "$r" in *approval*true*) ;; *) exit 3 ;; esac; printf '%s\n' '{"id":1,"result":{"goal":{"threadId":"a","status":"paused","updatedAt":42}}}'; IFS= read -r b; case "$b" in *'thread/goal/set'*'"status":"active"'*) ;; *) exit 4 ;; esac; printf '%s\n' '{"id":2,"result":{"goal":{"threadId":"a","status":"active","updatedAt":43}}}'; exec sleep 60"#,
        ).await;
        let (连接, 上游) = Codex连接::启动(进程);
        let (控制, mut 事件) = 目标控制器::启动(连接, 上游);
        let mut 参数 = 参数("a", "resume", Duration::from_secs(5));
        参数.动作 = 目标操作::恢复跟踪;
        控制.开始(参数).await.unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(150), 事件.recv())
                .await
                .is_err()
        );
        assert!(控制.恢复就绪("a".into()).await.is_err());
        let 副本 = 控制.clone();
        let 请求 = tokio::spawn(async move {
            副本
                .恢复请求(
                    "a".into(),
                    "thread/goal/get".into(),
                    json!({"threadId":"a"}),
                    Duration::from_secs(5),
                )
                .await
        });
        let mut 审批 = false;
        let mut 开始 = false;
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                match 事件.recv().await.expect("事件流提前关闭") {
                    目标控制事件::轮次开始 { 轮次, .. } => {
                        assert_eq!(轮次, "old");
                        开始 = true;
                    }
                    目标控制事件::服务端请求 { 请求, .. } => {
                        assert!(开始);
                        控制
                            .回复服务端(请求["id"].clone(), json!({"ok":true}))
                            .await
                            .unwrap();
                        审批 = true;
                    }
                    目标控制事件::目标变化 {
                        目标: Some(目标),
                        来源: 目标更新来源::快照,
                        ..
                    } => {
                        assert!(审批);
                        assert_eq!(目标["status"], "paused");
                        break;
                    }
                    目标控制事件::失败 { 原因, .. } => panic!("{原因}"),
                    _ => {}
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(请求.await.unwrap().unwrap()["goal"]["updatedAt"], 42);
        assert!(控制.恢复就绪("a".into()).await.is_err());
        控制.开始恢复激活周期("a".into()).await.unwrap();
        let 响应 = 控制
            .恢复请求(
                "a".into(),
                "thread/goal/set".into(),
                json!({"threadId":"a","status":"active"}),
                Duration::from_secs(5),
            )
            .await
            .unwrap();
        assert_eq!(响应["goal"]["status"], "active");
        assert!(matches!(
            控制
                .恢复请求(
                    "a".into(),
                    "thread/goal/set".into(),
                    json!({"threadId":"a","status":"active"}),
                    Duration::from_secs(5)
                )
                .await,
            Err(恢复请求错误::不可用)
        ));
        控制.恢复就绪("a".into()).await.unwrap();
        控制.关闭().await.unwrap();
    }

    #[tokio::test]
    async fn 零完成时限不限制已响应请求的目标等待() {
        let 进程 = test_app_server(
            r#"$a=[Console]::In.ReadLine()|ConvertFrom-Json; [Console]::Out.WriteLine((@{id=$a.id;result=@{goal=@{threadId='a';status='active'}}}|ConvertTo-Json -Compress -Depth 10)); Start-Sleep -Milliseconds 2500; [Console]::Out.WriteLine('{"method":"thread/goal/updated","params":{"threadId":"a","goal":{"threadId":"a","status":"blocked"}}}'); Start-Sleep -Seconds 60"#,
            r#"IFS= read -r a; printf '%s\n' '{"id":1,"result":{"goal":{"threadId":"a","status":"active"}}}'; sleep 2.5; printf '%s\n' '{"method":"thread/goal/updated","params":{"threadId":"a","goal":{"threadId":"a","status":"blocked"}}}'; exec sleep 60"#,
        ).await;
        let (连接, 上游) = Codex连接::启动(进程);
        let (控制, mut 事件) = 目标控制器::启动(连接, 上游);
        let mut 参数 = 参数("a", "op", Duration::ZERO);
        参数.请求超时 = Duration::from_secs(2);
        控制.开始(参数).await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                match 事件.recv().await.expect("事件流提前关闭") {
                    目标控制事件::结果 { 状态, .. } => {
                        assert_eq!(状态, "blocked");
                        break;
                    }
                    目标控制事件::失败 { 原因, .. } => panic!("{原因}"),
                    _ => {}
                }
            }
        })
        .await
        .unwrap();
        控制.关闭().await.unwrap();
    }

    #[tokio::test]
    async fn 原始事件先于过滤后的轮次和清除结果() {
        let 进程 = test_app_server(
            r#"$a=[Console]::In.ReadLine()|ConvertFrom-Json; [Console]::Out.WriteLine((@{id=$a.id;result=@{goal=@{threadId='a';status='active'}}}|ConvertTo-Json -Compress -Depth 10)); Start-Sleep -Milliseconds 100; foreach($s in @('{"method":"turn/started","params":{"threadId":"a","turn":{"id":"old"}}}','{"method":"turn/started","params":{"threadId":"a","turn":{"id":"old"}}}','{"method":"turn/completed","params":{"threadId":"a","turn":{"id":"old","status":"completed"}}}','{"method":"turn/started","params":{"threadId":"a","turn":{"id":"new"}}}','{"method":"turn/started","params":{"threadId":"a","turn":{"id":"old"}}}','{"method":"thread/goal/cleared","params":{"threadId":"a"}}')) {[Console]::Out.WriteLine($s)}; Start-Sleep -Seconds 60"#,
            r#"IFS= read -r a; printf '%s\n' '{"id":1,"result":{"goal":{"threadId":"a","status":"active"}}}'; sleep 0.1; printf '%s\n' '{"method":"turn/started","params":{"threadId":"a","turn":{"id":"old"}}}' '{"method":"turn/started","params":{"threadId":"a","turn":{"id":"old"}}}' '{"method":"turn/completed","params":{"threadId":"a","turn":{"id":"old","status":"completed"}}}' '{"method":"turn/started","params":{"threadId":"a","turn":{"id":"new"}}}' '{"method":"turn/started","params":{"threadId":"a","turn":{"id":"old"}}}' '{"method":"thread/goal/cleared","params":{"threadId":"a"}}'; exec sleep 60"#,
        ).await;
        let (连接, 上游) = Codex连接::启动(进程);
        let (控制, mut 事件) = 目标控制器::启动(连接, 上游);
        控制
            .开始(参数("a", "op", Duration::from_secs(5)))
            .await
            .unwrap();
        let mut 原始 = Vec::new();
        let mut 回调 = Vec::new();
        let mut 清除已见 = false;
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                match 事件.recv().await.expect("事件流提前关闭") {
                    目标控制事件::上游 {
                        事件: AppServerEvent::Notification(消息),
                        ..
                    } => {
                        if 消息["method"] == "turn/started" {
                            原始.push(消息["params"]["turn"]["id"].as_str().unwrap().to_owned());
                        }
                        if 消息["method"] == "thread/goal/cleared" {
                            清除已见 = true;
                        }
                    }
                    目标控制事件::轮次开始 { 操作, 轮次, .. } => {
                        assert_eq!(操作, "op");
                        assert_eq!(原始.last(), Some(&轮次));
                        回调.push(轮次);
                    }
                    目标控制事件::目标变化 {
                        已清除: true, ..
                    } => assert!(清除已见),
                    目标控制事件::结果 { 状态, 轮次, .. } => {
                        assert!(清除已见);
                        assert_eq!(状态, "cleared");
                        assert_eq!(轮次.as_deref(), Some("new"));
                        break;
                    }
                    目标控制事件::失败 { 原因, .. } => panic!("{原因}"),
                    _ => {}
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(原始, ["old", "old", "new", "old"]);
        assert_eq!(回调, ["old", "new"]);
        控制.关闭().await.unwrap();
    }

    #[tokio::test]
    async fn 原始握手移交后外部响应和审批与目标请求同序() {
        let 进程 = test_app_server(
            r#"$i=[Console]::In.ReadLine()|ConvertFrom-Json; [Console]::Out.WriteLine('{"method":"hello"}'); [Console]::Out.WriteLine('{"id":"early","method":"approve"}'); $r=[Console]::In.ReadLine()|ConvertFrom-Json; if($r.id -ne 'early' -or $r.result.ok -ne $true){exit 2}; [Console]::Out.WriteLine((@{id=$i.id;result=@{ready=$true}}|ConvertTo-Json -Compress)); $n=[Console]::In.ReadLine()|ConvertFrom-Json; if($n.method -ne 'initialized'){exit 3}; $o=[Console]::In.ReadLine()|ConvertFrom-Json; $g=[Console]::In.ReadLine()|ConvertFrom-Json; if($o.method -ne 'external' -or $g.method -ne 'thread/goal/get'){exit 4}; [Console]::Out.WriteLine('{"method":"before","params":{"threadId":"a"}}'); [Console]::Out.WriteLine((@{id=$o.id;result=@{external=$true}}|ConvertTo-Json -Compress)); [Console]::Out.WriteLine('{"id":"approval","method":"approve","params":{"threadId":"a"}}'); $r=[Console]::In.ReadLine()|ConvertFrom-Json; if($r.id -ne 'approval' -or $r.result.ok -ne $true){exit 5}; [Console]::Out.WriteLine((@{id=$g.id;result=@{goal=@{threadId='a';status='blocked'}}}|ConvertTo-Json -Compress -Depth 10)); Start-Sleep -Seconds 60"#,
            r#"IFS= read -r i; printf '%s\n' '{"method":"hello"}' '{"id":"early","method":"approve"}'; IFS= read -r r; case "$r" in *early*true*) ;; *) exit 2 ;; esac; printf '%s\n' '{"id":1,"result":{"ready":true}}'; IFS= read -r n; case "$n" in *initialized*) ;; *) exit 3 ;; esac; IFS= read -r o; IFS= read -r g; case "$o:$g" in *external*thread/goal/get*) ;; *) exit 4 ;; esac; printf '%s\n' '{"method":"before","params":{"threadId":"a"}}' '{"id":2,"result":{"external":true}}' '{"id":"approval","method":"approve","params":{"threadId":"a"}}'; IFS= read -r r; case "$r" in *approval*true*) ;; *) exit 5 ;; esac; printf '%s\n' '{"id":3,"result":{"goal":{"threadId":"a","status":"blocked"}}}'; exec sleep 60"#,
        ).await;
        let (连接, mut 接收) = Codex连接::启动(进程);
        连接
            .发送原始(json!({"id":"init-id","method":"initialize","params":{}}))
            .await
            .unwrap();
        let (序号, 项) = 接收.recv带序号().await.unwrap();
        assert_eq!(序号, 1);
        assert!(matches!(项, AppServerEvent::Notification(v) if v["method"] == "hello"));
        let (序号, 项) = 接收.recv带序号().await.unwrap();
        assert_eq!(序号, 2);
        assert!(matches!(项, AppServerEvent::ServerRequest(v) if v["id"] == "early"));
        连接
            .发送原始(json!({"id":"early","result":{"ok":true}}))
            .await
            .unwrap();
        let (序号, 项) = 接收.recv带序号().await.unwrap();
        assert_eq!(序号, 3);
        assert!(
            matches!(项, AppServerEvent::Response(v) if v == json!({"id":"init-id","result":{"ready":true}}))
        );
        连接
            .发送原始(json!({"method":"initialized"}))
            .await
            .unwrap();
        连接
            .发送原始(json!({"id":1,"method":"external","params":{}}))
            .await
            .unwrap();
        let (控制, mut 事件) = 目标控制器::启动于水位(连接.clone(), 接收, 序号);
        let mut 启动参数 = 参数("a", "op", Duration::from_secs(10));
        启动参数.动作 = 目标操作::获取;
        控制.开始(启动参数).await.unwrap();
        let mut 最近序号 = 3;
        let mut 审批次数 = 0;
        let mut 外部响应 = false;
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                match 事件.recv().await.expect("事件流提前关闭") {
                    目标控制事件::上游 { 序号, 事件, .. } => {
                        assert_eq!(序号, 最近序号 + 1);
                        最近序号 = 序号;
                        if let AppServerEvent::Response(值) = 事件 {
                            assert_eq!(值, json!({"id":1,"result":{"external":true}}));
                            assert!(!外部响应);
                            外部响应 = true;
                        }
                    }
                    目标控制事件::服务端请求 {
                        序号,
                        操作,
                        线程,
                        请求,
                    } => {
                        assert_eq!(序号, 最近序号 + 1);
                        最近序号 = 序号;
                        assert_eq!(操作.as_deref(), Some("op"));
                        assert_eq!(线程.as_deref(), Some("a"));
                        assert_eq!(请求["id"], "approval");
                        审批次数 += 1;
                        连接
                            .发送原始(json!({"id":"approval","result":{"ok":true}}))
                            .await
                            .unwrap();
                    }
                    目标控制事件::结果 { 操作, 状态, .. } => {
                        assert_eq!(操作, "op");
                        assert_eq!(状态, "blocked");
                        assert!(外部响应);
                        assert_eq!(审批次数, 1);
                        assert_eq!(最近序号, 6);
                        break;
                    }
                    目标控制事件::失败 { 原因, .. } => panic!("{原因}"),
                    _ => {}
                }
            }
        })
        .await
        .unwrap();
        控制.关闭().await.unwrap();
    }

    #[tokio::test]
    async fn 握手事件消费后从原水位移交并继续处理积压() {
        let 进程 = test_app_server(
            r#"$p=[Console]::In.ReadLine()|ConvertFrom-Json; [Console]::Out.WriteLine('{"method":"handshake-notice","params":{}}'); [Console]::Out.WriteLine('{"id":"handshake-approval","method":"approval","params":{}}'); $r=[Console]::In.ReadLine()|ConvertFrom-Json; if($r.id -ne 'handshake-approval' -or $r.result.ok -ne $true){exit 2}; [Console]::Out.WriteLine('{"method":"handoff-backlog","params":{}}'); [Console]::Out.WriteLine((@{id=$p.id;result=@{}}|ConvertTo-Json -Compress)); $a=[Console]::In.ReadLine()|ConvertFrom-Json; [Console]::Out.WriteLine((@{id=$a.id;result=@{goal=@{threadId='a';status='blocked'}}}|ConvertTo-Json -Compress -Depth 10)); Start-Sleep -Seconds 60"#,
            r#"IFS= read -r p; printf '%s\n' '{"method":"handshake-notice","params":{}}' '{"id":"handshake-approval","method":"approval","params":{}}'; IFS= read -r r; case "$r" in *'"handshake-approval"'*'"ok":true'*|*'"ok":true'*'"handshake-approval"'*) ;; *) exit 2 ;; esac; printf '%s\n' '{"method":"handoff-backlog","params":{}}' '{"id":1,"result":{}}'; IFS= read -r a; printf '%s\n' '{"id":2,"result":{"goal":{"threadId":"a","status":"blocked"}}}'; exec sleep 60"#,
        ).await;
        let (连接, mut 上游) = Codex连接::启动(进程);
        let 请求连接 = 连接.clone();
        let 握手 = tokio::spawn(async move {
            请求连接.请求带事件水位("handshake", json!({})).await
        });
        let (序号, 通知) = 上游.recv带序号().await.unwrap();
        assert_eq!(序号, 1);
        assert!(
            matches!(通知, AppServerEvent::Notification(值) if 值["method"] == "handshake-notice")
        );
        let (序号, 审批) = 上游.recv带序号().await.unwrap();
        assert_eq!(序号, 2);
        assert!(
            matches!(审批, AppServerEvent::ServerRequest(值) if 值["id"] == "handshake-approval")
        );
        连接
            .回复服务端(json!("handshake-approval"), json!({"ok":true}))
            .await
            .unwrap();
        let 响应 = 握手.await.unwrap().unwrap();
        assert_eq!(响应.事件水位, 3);
        let (控制, mut 事件) = 目标控制器::启动于水位(连接, 上游, 2);
        控制
            .开始(参数("a", "op", Duration::from_secs(5)))
            .await
            .unwrap();
        let mut 已见积压 = false;
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                match 事件.recv().await.expect("事件流提前关闭") {
                    目标控制事件::上游 {
                        序号: 3,
                        事件: AppServerEvent::Notification(值),
                        ..
                    } if 值["method"] == "handoff-backlog" => 已见积压 = true,
                    目标控制事件::结果 { 状态, .. } => {
                        assert!(已见积压);
                        assert_eq!(状态, "blocked");
                        break;
                    }
                    目标控制事件::失败 { 原因, .. } => panic!("{原因}"),
                    _ => {}
                }
            }
        })
        .await
        .unwrap();
        控制.关闭().await.unwrap();
    }

    #[test]
    fn 水位之后的通知不会被较旧快照覆盖() {
        let mut 投影 = 目标投影::新建("a".into());
        投影.处理通知(&json!({"method":"thread/goal/updated","params":{"threadId":"a","goal":{"threadId":"a","status":"active"}}})).unwrap();
        assert!(
            !应用有序快照(&mut 投影, 3, 2, json!({"threadId":"a","status":"blocked"})).unwrap()
        );
        assert_eq!(投影.目标状态(), Some("active"));
        assert!(应用有序快照(&mut 投影, 3, 3, json!({"threadId":"a","status":"blocked"})).unwrap());
        assert_eq!(投影.目标状态(), Some("blocked"));
    }

    #[test]
    fn 水位之后的用量和消息不阻止首次目标快照() {
        for 方法 in [
            "thread/tokenUsage/updated",
            "item/completed",
            "item/agentMessage/delta",
        ] {
            let mut 投影 = 目标投影::新建("a".into());
            let 消息 = json!({"method":方法,"params":{"threadId":"a"}});
            let mut 最近相关通知 = 0;
            投影.处理通知(&消息).unwrap();
            更新快照水位(&mut 最近相关通知, &消息, 2);
            assert!(
                应用有序快照(
                    &mut 投影,
                    最近相关通知,
                    1,
                    json!({"threadId":"a","status":"blocked"})
                )
                .unwrap()
            );
            assert_eq!(投影.目标状态(), Some("blocked"));
        }
        for 方法 in [
            "thread/goal/updated",
            "thread/goal/cleared",
            "turn/started",
            "turn/completed",
        ] {
            assert!(影响快照(&json!({"method":方法})));
        }
    }

    #[tokio::test]
    async fn 轮次更新丢弃旧快照后只允许一次官方只读回读() {
        let mut 投影 = 目标投影::新建("a".into());
        let 轮次 = json!({"method":"turn/started","params":{"threadId":"a","turn":{"id":"t","status":"inProgress"}}});
        let mut 水位 = 0;
        投影.处理通知(&轮次).unwrap();
        更新快照水位(&mut 水位, &轮次, 2);
        assert!(
            !应用有序快照(
                &mut 投影,
                水位,
                1,
                json!({"threadId":"a","status":"blocked"})
            )
            .unwrap()
        );
        assert!(投影.当前目标().is_none());
        let mut 次数 = 0;
        assert!(允许补充回读(&mut 次数));
        assert!(!允许补充回读(&mut 次数));
        let 进程 = test_app_server(
            r#"$a=[Console]::In.ReadLine()|ConvertFrom-Json; if($a.method -ne 'thread/goal/get' -or $a.params.threadId -ne 'a'){exit 2}; [Console]::Out.WriteLine((@{id=$a.id;result=@{goal=@{threadId='a';status='blocked'}}}|ConvertTo-Json -Compress -Depth 10)); Start-Sleep -Seconds 60"#,
            r#"IFS= read -r a; case "$a" in *'thread/goal/get'*'"threadId":"a"'*) ;; *) exit 2 ;; esac; printf '%s\n' '{"id":1,"result":{"goal":{"threadId":"a","status":"blocked"}}}'; exec sleep 60"#,
        ).await;
        let (连接, _事件) = Codex连接::启动(进程);
        let (发送, mut 接收) = mpsc::channel(1);
        派发请求(
            连接.clone(),
            发送,
            "a".into(),
            1,
            Duration::from_secs(5),
            "thread/goal/get",
            json!({"threadId":"a"}),
        );
        let 响应 = tokio::time::timeout(Duration::from_secs(5), 接收.recv())
            .await
            .unwrap()
            .unwrap();
        let 目标 = 响应.结果.unwrap()["goal"].clone();
        assert_eq!(目标["status"], "blocked");
        assert!(应用有序快照(&mut 投影, 水位, 水位, 目标).unwrap());
        assert_eq!(投影.目标状态(), Some("blocked"));
        连接.关闭().await.unwrap();
    }

    #[tokio::test]
    async fn 启动前积压和审批先于响应水位被处理() {
        let 进程 = test_app_server(
            r#"$p=[Console]::In.ReadLine()|ConvertFrom-Json; [Console]::Out.WriteLine('{"method":"backlog","params":{}}'); [Console]::Out.WriteLine((@{id=$p.id;result=@{}}|ConvertTo-Json -Compress)); $a=[Console]::In.ReadLine()|ConvertFrom-Json; [Console]::Out.WriteLine('{"method":"thread/goal/updated","params":{"threadId":"a","turnId":"turn-a","goal":{"threadId":"a","status":"active"}}}'); [Console]::Out.WriteLine('{"id":"approval","method":"item/commandExecution/requestApproval","params":{"threadId":"a"}}'); $r=[Console]::In.ReadLine()|ConvertFrom-Json; if($r.id -ne 'approval' -or $r.result.decision -ne 'accept'){exit 2}; [Console]::Out.WriteLine((@{id=$a.id;result=@{goal=@{threadId='a';status='blocked'}}}|ConvertTo-Json -Compress -Depth 10)); Start-Sleep -Seconds 60"#,
            r#"IFS= read -r p; printf '%s\n' '{"method":"backlog","params":{}}' '{"id":1,"result":{}}'; IFS= read -r a; printf '%s\n' '{"method":"thread/goal/updated","params":{"threadId":"a","turnId":"turn-a","goal":{"threadId":"a","status":"active"}}}' '{"id":"approval","method":"item/commandExecution/requestApproval","params":{"threadId":"a"}}'; IFS= read -r r; case "$r" in *'"approval"'*'"accept"'*|*'"accept"'*'"approval"'*) ;; *) exit 2 ;; esac; printf '%s\n' '{"id":2,"result":{"goal":{"threadId":"a","status":"blocked"}}}'; exec sleep 60"#,
        ).await;
        let (连接, 上游) = Codex连接::启动(进程);
        连接.请求("prepare", json!({})).await.unwrap();
        let (控制, mut 事件) = 目标控制器::启动(连接, 上游);
        控制
            .开始(参数("a", "op", Duration::from_secs(10)))
            .await
            .unwrap();
        let mut 已见积压 = false;
        let mut 已见审批 = false;
        let mut 通知来源 = false;
        let mut 快照来源 = false;
        let mut 最近序号 = 0;
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                match 事件.recv().await.expect("事件流提前关闭") {
                    目标控制事件::上游 {
                        序号,
                        事件: AppServerEvent::Notification(消息),
                        ..
                    } => {
                        assert_eq!(序号, 最近序号 + 1);
                        最近序号 = 序号;
                        if 消息["method"] == "backlog" {
                            已见积压 = true;
                        }
                    }
                    目标控制事件::目标变化 { 来源, 轮次, .. } => match 来源 {
                        目标更新来源::通知 => {
                            assert_eq!(轮次.as_deref(), Some("turn-a"));
                            通知来源 = true;
                        }
                        目标更新来源::快照 => {
                            assert_eq!(轮次, None);
                            快照来源 = true;
                        }
                    },
                    目标控制事件::服务端请求 { 序号, 请求, .. } => {
                        assert_eq!(序号, 最近序号 + 1);
                        最近序号 = 序号;
                        assert!(已见积压);
                        控制
                            .回复服务端(请求["id"].clone(), json!({"decision":"accept"}))
                            .await
                            .unwrap();
                        已见审批 = true;
                    }
                    目标控制事件::结果 { 状态, .. } => {
                        assert!(已见审批 && 通知来源 && 快照来源);
                        assert_eq!(状态, "blocked");
                        break;
                    }
                    目标控制事件::失败 { 原因, .. } => panic!("{原因}"),
                    _ => {}
                }
            }
        })
        .await
        .unwrap();
        控制.关闭().await.unwrap();
    }

    #[tokio::test]
    async fn 获取缺失目标返回稳定代码() {
        let 进程 = test_app_server(
            r#"$a=[Console]::In.ReadLine()|ConvertFrom-Json; [Console]::Out.WriteLine((@{id=$a.id;result=@{goal=$null}}|ConvertTo-Json -Compress -Depth 10)); $b=[Console]::In.ReadLine()|ConvertFrom-Json; if($b.method -ne 'thread/goal/set'){exit 2}; [Console]::Out.WriteLine((@{id=$b.id;result=@{goal=@{threadId='a';status='blocked'}}}|ConvertTo-Json -Compress -Depth 10)); Start-Sleep -Seconds 60"#,
            r#"IFS= read -r a; printf '%s\n' '{"id":1,"result":{"goal":null}}'; IFS= read -r b; case "$b" in *thread/goal/set*) ;; *) exit 2 ;; esac; printf '%s\n' '{"id":2,"result":{"goal":{"threadId":"a","status":"blocked"}}}'; exec sleep 60"#,
        ).await;
        let (连接, 上游) = Codex连接::启动(进程);
        let (控制, mut 事件) = 目标控制器::启动(连接, 上游);
        let mut 获取参数 = 参数("a", "op", Duration::from_secs(5));
        获取参数.动作 = 目标操作::获取;
        控制.开始(获取参数).await.unwrap();
        let 代码 = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Some(目标控制事件::失败 { 代码, .. }) = 事件.recv().await {
                    break 代码;
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(代码.as_str(), "CODEX_THREAD_GOAL_MISSING");
        控制
            .开始(参数("a", "set-after-null", Duration::from_secs(5)))
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                match 事件.recv().await.expect("事件流提前关闭") {
                    目标控制事件::结果 { 操作, 状态, .. } => {
                        assert_eq!(操作, "set-after-null");
                        assert_eq!(状态, "blocked");
                        break;
                    }
                    目标控制事件::失败 { 原因, .. } => panic!("{原因}"),
                    _ => {}
                }
            }
        })
        .await
        .unwrap();
        控制.关闭().await.unwrap();
    }

    #[tokio::test]
    async fn 恢复查询明确缺失后允许同线程显式设置() {
        let 进程 = test_app_server(
            r#"$a=[Console]::In.ReadLine()|ConvertFrom-Json; [Console]::Out.WriteLine((@{id=$a.id;result=@{goal=$null}}|ConvertTo-Json -Compress -Depth 10)); $b=[Console]::In.ReadLine()|ConvertFrom-Json; if($b.method -ne 'thread/goal/set'){exit 2}; [Console]::Out.WriteLine((@{id=$b.id;result=@{goal=@{threadId='a';status='blocked'}}}|ConvertTo-Json -Compress -Depth 10)); Start-Sleep -Seconds 60"#,
            r#"IFS= read -r a; printf '%s\n' '{"id":1,"result":{"goal":null}}'; IFS= read -r b; case "$b" in *thread/goal/set*) ;; *) exit 2 ;; esac; printf '%s\n' '{"id":2,"result":{"goal":{"threadId":"a","status":"blocked"}}}'; exec sleep 60"#,
        ).await;
        let (连接, 上游) = Codex连接::启动(进程);
        let (控制, mut 事件) = 目标控制器::启动(连接, 上游);
        let mut 恢复 = 参数("a", "resume", Duration::from_secs(5));
        恢复.动作 = 目标操作::恢复跟踪;
        控制.开始(恢复).await.unwrap();
        assert!(matches!(
            控制
                .恢复请求(
                    "a".into(),
                    "thread/goal/get".into(),
                    json!({"threadId":"a"}),
                    Duration::from_secs(5)
                )
                .await,
            Err(恢复请求错误::目标缺失)
        ));
        控制
            .开始(参数("a", "set-after-resume-null", Duration::from_secs(5)))
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                match 事件.recv().await.expect("事件流提前关闭") {
                    目标控制事件::结果 { 操作, 状态, .. } => {
                        assert_eq!(操作, "set-after-resume-null");
                        assert_eq!(状态, "blocked");
                        break;
                    }
                    目标控制事件::失败 { 原因, .. } => panic!("{原因}"),
                    _ => {}
                }
            }
        })
        .await
        .unwrap();
        控制.关闭().await.unwrap();
    }

    #[tokio::test]
    async fn 远端错误也等待此前通知被处理() {
        let 进程 = test_app_server(
            r#"$a=[Console]::In.ReadLine()|ConvertFrom-Json; [Console]::Out.WriteLine('{"method":"before-error","params":{"threadId":"a"}}'); [Console]::Out.WriteLine((@{id=$a.id;error=@{code=-32000;message='test-secret-token'}}|ConvertTo-Json -Compress)); Start-Sleep -Seconds 60"#,
            r#"IFS= read -r a; printf '%s\n' '{"method":"before-error","params":{"threadId":"a"}}' '{"id":1,"error":{"code":-32000,"message":"test-secret-token"}}'; exec sleep 60"#,
        ).await;
        let (连接, 上游) = Codex连接::启动(进程);
        let (控制, mut 事件) = 目标控制器::启动(连接, 上游);
        控制
            .开始(参数("a", "op", Duration::from_secs(10)))
            .await
            .unwrap();
        let mut 已见通知 = false;
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                match 事件.recv().await.expect("事件流提前关闭") {
                    目标控制事件::上游 {
                        事件: AppServerEvent::Notification(消息),
                        ..
                    } if 消息["method"] == "before-error" => 已见通知 = true,
                    目标控制事件::失败 {
                        操作, 代码, 原因,
                    ..
                    } => {
                        assert_eq!(代码, 目标失败代码::失败);
                        assert!(已见通知);
                        assert_eq!(操作, "op");
                        assert_eq!(原因, "上游拒绝请求");
                        assert!(!原因.contains("test-secret-token"));
                        break;
                    }
                    _ => {}
                }
            }
        })
        .await
        .unwrap();
        控制.关闭().await.unwrap();
    }

    #[tokio::test]
    #[ignore = "需要指定官方 Codex 与隔离测试目录"]
    async fn 官方进程两个新线程的事件进入同一控制器() {
        use crate::codex::app_server::AppServerProcess;
        let 程序 = std::env::var_os("TWINNY_TEST_CODEX").unwrap();
        let 目录 = std::env::var_os("TWINNY_TEST_HOME").unwrap();
        let mut 进程 = AppServerProcess::spawn(
            &程序,
            std::env::temp_dir(),
            Some(std::path::Path::new(&目录)),
        )
        .await
        .unwrap();
        进程.initialize(99, json!({"clientInfo":{"name":"twinny-controller-test","version":"0.1.0"},"capabilities":{"experimentalApi":true}})).await.unwrap();
        let (连接, 上游) = Codex连接::启动(进程);
        let (控制, mut 事件) = 目标控制器::启动(连接.clone(), 上游);
        let 一 = 连接.请求("thread/start", json!({"cwd":std::env::temp_dir()}));
        let 二 = 连接.请求("thread/start", json!({"cwd":std::env::temp_dir()}));
        let (一, 二) = tokio::join!(一, 二);
        let 一 = 一.unwrap()["thread"]["id"].as_str().unwrap().to_owned();
        let 二 = 二.unwrap()["thread"]["id"].as_str().unwrap().to_owned();
        assert_ne!(一, 二);
        let mut 已见 = std::collections::HashSet::new();
        tokio::time::timeout(Duration::from_secs(10), async {
            while 已见.len() < 2 {
                if let Some(目标控制事件::上游 {
                    事件: AppServerEvent::Notification(消息),
                    ..
                }) = 事件.recv().await
                    && 消息["method"] == "thread/started"
                    && let Some(线程) = 消息.pointer("/params/thread/id").and_then(Value::as_str)
                    && (线程 == 一 || 线程 == 二)
                {
                    已见.insert(线程.to_owned());
                }
            }
        })
        .await
        .unwrap();
        for (线程, 操作) in [(一, "one"), (二, "two")] {
            let mut 参数 = 参数(&线程, 操作, Duration::from_secs(10));
            参数.动作 = 目标操作::获取;
            控制.开始(参数).await.unwrap();
        }
        let mut 失败 = std::collections::HashSet::new();
        tokio::time::timeout(Duration::from_secs(10), async {
            while 失败.len() < 2 {
                if let Some(目标控制事件::失败 { 操作, 原因, .. }) = 事件.recv().await
                {
                    assert!(原因.contains("Goal"));
                    失败.insert(操作);
                }
            }
        })
        .await
        .unwrap();
        控制.关闭().await.unwrap();
    }

    fn 参数(线程: &str, 操作: &str, 超时: Duration) -> 目标启动参数 {
        目标启动参数 {
            操作: 操作.into(),
            线程: 线程.into(),
            动作: 目标操作::设置 {
                objective: "test".into(),
            },
            请求超时: Duration::from_secs(5),
            完成超时: 超时,
        }
    }

    #[tokio::test]
    async fn 连接响应可以先于已在上游发送的通知被消费() {
        let 进程 = test_app_server(
            r#"$请求=[Console]::In.ReadLine()|ConvertFrom-Json; for($i=0;$i -lt 32;$i++){ [Console]::Out.WriteLine('{"method":"thread/goal/updated","params":{"threadId":"a","goal":{"threadId":"a","status":"active"}}}') }; [Console]::Out.WriteLine((@{id=$请求.id;result=@{goal=@{threadId='a';status='blocked'}}}|ConvertTo-Json -Compress -Depth 10)); Start-Sleep -Seconds 60"#,
            r#"IFS= read -r a; i=0; while [ "$i" -lt 32 ]; do printf '%s\n' '{"method":"thread/goal/updated","params":{"threadId":"a","goal":{"threadId":"a","status":"active"}}}'; i=$((i+1)); done; printf '%s\n' '{"id":1,"result":{"goal":{"threadId":"a","status":"blocked"}}}'; exec sleep 60"#,
        ).await;
        let (连接, mut 事件) = Codex连接::启动(进程);
        let 响应 = tokio::time::timeout(
            Duration::from_secs(10),
            连接.请求("thread/goal/get", json!({"threadId":"a"})),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(响应["goal"]["status"], "blocked");
        for _ in 0..32 {
            assert!(
                matches!(事件.recv().await, Some(AppServerEvent::Notification(消息)) if 消息["params"]["goal"]["status"] == "active")
            );
        }
        连接.关闭().await.unwrap();
    }

    #[tokio::test]
    async fn 单连接隔离两个线程并透传审批及真实协议形状的交错事件() {
        双线程交错(false).await;
        双线程交错(true).await;
    }

    async fn 双线程交错(先启动b: bool) {
        let 进程 = test_app_server(
            r#"$a=[Console]::In.ReadLine()|ConvertFrom-Json; $b=[Console]::In.ReadLine()|ConvertFrom-Json; foreach($x in @($b,$a)) { $t=$x.params.threadId; [Console]::Out.WriteLine((@{id=$x.id;result=@{goal=@{threadId=$t;status='active'}}}|ConvertTo-Json -Compress -Depth 10)) }; $ready=[Console]::In.ReadLine()|ConvertFrom-Json; if($ready.method -ne 'fixture/ready'){exit 6}; foreach($x in @($a,$b)) { $t=$x.params.threadId; [Console]::Out.WriteLine((@{method='turn/started';params=@{threadId=$t;turn=@{id=('turn-'+$t);status='inProgress'}}}|ConvertTo-Json -Compress -Depth 10)); [Console]::Out.WriteLine((@{method='item/completed';params=@{threadId=$t;turnId=('turn-'+$t);item=@{type='agentMessage';id=('item-'+$t);text=('answer-'+$t);phase='final_answer'}}}|ConvertTo-Json -Compress -Depth 10)) }; $t=$a.params.threadId; [Console]::Out.WriteLine((@{id='approve-1';method='item/commandExecution/requestApproval';params=@{threadId=$t}}|ConvertTo-Json -Compress -Depth 10)); $reply=[Console]::In.ReadLine()|ConvertFrom-Json; if($reply.id -ne 'approve-1' -or $reply.result.decision -ne 'accept') {exit 2}; foreach($x in @($b,$a)) { $t=$x.params.threadId; [Console]::Out.WriteLine((@{method='thread/goal/updated';params=@{threadId=$t;turnId=('turn-'+$t);goal=@{threadId=$t;status='complete'}}}|ConvertTo-Json -Compress -Depth 10)); [Console]::Out.WriteLine((@{method='turn/completed';params=@{threadId=$t;turn=@{id=('turn-'+$t);status='completed';items=@()}}}|ConvertTo-Json -Compress -Depth 10)) }; Start-Sleep -Seconds 60"#,
            r#"IFS= read -r a; IFS= read -r b; aid=$(printf '%s' "$a" | sed -n 's/.*"id":\([0-9][0-9]*\).*/\1/p'); bid=$(printf '%s' "$b" | sed -n 's/.*"id":\([0-9][0-9]*\).*/\1/p'); case "$a:$b" in *'"threadId":"a"'*':'*'"threadId":"b"'*) at=a; bt=b ;; *'"threadId":"b"'*':'*'"threadId":"a"'*) at=b; bt=a ;; *) exit 3 ;; esac; test -n "$aid" && test -n "$bid" && test "$aid" != "$bid" || exit 4; printf '{"id":%s,"result":{"goal":{"threadId":"%s","status":"active"}}}\n' "$bid" "$bt" "$aid" "$at"; IFS= read -r ready; case "$ready" in *'"method":"fixture/ready"'*) ;; *) exit 6 ;; esac; printf '%s\n' '{"method":"turn/started","params":{"threadId":"a","turn":{"id":"turn-a","status":"inProgress"}}}' '{"method":"item/completed","params":{"threadId":"a","turnId":"turn-a","item":{"type":"agentMessage","id":"item-a","text":"answer-a","phase":"final_answer"}}}' '{"method":"turn/started","params":{"threadId":"b","turn":{"id":"turn-b","status":"inProgress"}}}' '{"method":"item/completed","params":{"threadId":"b","turnId":"turn-b","item":{"type":"agentMessage","id":"item-b","text":"answer-b","phase":"final_answer"}}}' '{"id":"approve-1","method":"item/commandExecution/requestApproval","params":{"threadId":"a"}}'; IFS= read -r reply; case "$reply" in *'"id":"approve-1"'*'"decision":"accept"'*|*'"decision":"accept"'*'"id":"approve-1"'*) ;; *) exit 2 ;; esac; printf '%s\n' '{"method":"thread/goal/updated","params":{"threadId":"b","turnId":"turn-b","goal":{"threadId":"b","status":"complete"}}}' '{"method":"turn/completed","params":{"threadId":"b","turn":{"id":"turn-b","status":"completed","items":[]}}}' '{"method":"thread/goal/updated","params":{"threadId":"a","turnId":"turn-a","goal":{"threadId":"a","status":"complete"}}}' '{"method":"turn/completed","params":{"threadId":"a","turn":{"id":"turn-a","status":"completed","items":[]}}}'; exec sleep 60"#,
        ).await;
        let (连接, 上游) = Codex连接::启动(进程);
        let (控制, mut 事件) = 目标控制器::启动(连接.clone(), 上游);
        for 线程 in if 先启动b { ["b", "a"] } else { ["a", "b"] } {
            控制
                .开始(参数(线程, &format!("op-{线程}"), Duration::from_secs(10)))
                .await
                .unwrap();
        }
        assert!(
            控制
                .开始(参数("a", "duplicate", Duration::from_secs(10)))
                .await
                .is_err()
        );
        let mut 消息 = HashMap::new();
        let mut 结果 = HashMap::new();
        let mut 已审批 = false;
        let mut 已确认快照 = HashSet::new();
        tokio::time::timeout(Duration::from_secs(10), async {
            while 结果.len() < 2 {
                match 事件.recv().await.expect("事件流提前结束") {
                    目标控制事件::目标变化 {
                        线程,
                        目标: Some(目标),
                        来源: 目标更新来源::快照,
                        ..
                    } => {
                        assert_eq!(目标["threadId"], 线程);
                        assert_eq!(目标["status"], "active");
                        assert!(已确认快照.insert(线程));
                        if 已确认快照.len() == 2 {
                            连接
                                .发送原始(json!({"method":"fixture/ready","params":{}}))
                                .await
                                .unwrap();
                        }
                    }
                    目标控制事件::消息 {
                        操作, 线程, 内容,
                    ..
                    } => {
                        消息.insert(线程, (操作, 内容));
                    }
                    目标控制事件::服务端请求 {
                        操作, 线程, 请求,
                    ..
                    } => {
                        let 线程 = 线程.unwrap();
                        assert_eq!(
                            操作.as_deref(),
                            Some(if 线程 == "a" { "op-a" } else { "op-b" })
                        );
                        控制
                            .回复服务端(请求["id"].clone(), json!({"decision":"accept"}))
                            .await
                            .unwrap();
                        已审批 = true;
                    }
                    目标控制事件::结果 {
                        操作,
                        线程,
                        状态,
                        轮次,
                        轮次状态,
                        文本,
                        ..
                    } => {
                        结果.insert(线程, (操作, 状态, 轮次, 轮次状态, 文本));
                    }
                    目标控制事件::失败 { 原因, .. } => panic!("{原因}"),
                    _ => {}
                }
            }
        })
        .await
        .unwrap();
        assert!(已审批);
        for 线程 in ["a", "b"] {
            assert_eq!(消息[线程], (format!("op-{线程}"), format!("answer-{线程}")));
            assert_eq!(
                结果[线程],
                (
                    format!("op-{线程}"),
                    "complete".into(),
                    Some(format!("turn-{线程}")),
                    Some("completed".into()),
                    format!("answer-{线程}")
                )
            );
        }
        控制.关闭().await.unwrap();
    }

    #[tokio::test]
    async fn 终态先于开始时控制器按原始通知和轮次顺序输出() {
        let 进程 = test_app_server(
            r#"$request=[Console]::In.ReadLine()|ConvertFrom-Json; [Console]::Out.WriteLine((@{id=$request.id;result=@{goal=@{threadId='a';status='active'}}}|ConvertTo-Json -Compress -Depth 10)); $ready=[Console]::In.ReadLine()|ConvertFrom-Json; if($ready.method -ne 'fixture/ready'){exit 2}; [Console]::Out.WriteLine('{"method":"turn/completed","params":{"threadId":"a","turn":{"id":"new","status":"completed"}}}'); [Console]::Out.WriteLine('{"method":"thread/goal/updated","params":{"threadId":"a","turnId":"new","goal":{"threadId":"a","status":"complete"}}}'); [Console]::Out.WriteLine('{"method":"turn/started","params":{"threadId":"a","turn":{"id":"new"}}}'); Start-Sleep -Seconds 60"#,
            r#"IFS= read -r request; printf '%s\n' '{"id":1,"result":{"goal":{"threadId":"a","status":"active"}}}'; IFS= read -r ready; case "$ready" in *fixture/ready*) ;; *) exit 2 ;; esac; printf '%s\n' '{"method":"turn/completed","params":{"threadId":"a","turn":{"id":"new","status":"completed"}}}' '{"method":"thread/goal/updated","params":{"threadId":"a","turnId":"new","goal":{"threadId":"a","status":"complete"}}}' '{"method":"turn/started","params":{"threadId":"a","turn":{"id":"new"}}}'; exec sleep 60"#,
        ).await;
        let (连接, 上游) = Codex连接::启动(进程);
        let (控制, mut 事件) = 目标控制器::启动(连接.clone(), 上游);
        控制
            .开始(参数("a", "op", Duration::from_secs(10)))
            .await
            .unwrap();
        let (mut 原始开始, mut 开始, mut 更新) = (false, false, false);
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                match 事件.recv().await.expect("事件流提前关闭") {
                    目标控制事件::目标变化 {
                        来源: 目标更新来源::快照,
                        ..
                    } => {
                        连接
                            .发送原始(json!({"method":"fixture/ready"}))
                            .await
                            .unwrap();
                    }
                    目标控制事件::上游 {
                        事件: AppServerEvent::Notification(值),
                        ..
                    } if 值["method"] == "turn/started" => 原始开始 = true,
                    目标控制事件::轮次开始 { 轮次, .. } => {
                        assert!(原始开始);
                        assert_eq!(轮次, "new");
                        开始 = true;
                    }
                    目标控制事件::目标变化 {
                        来源: 目标更新来源::通知,
                        轮次,
                        ..
                    } => {
                        assert!(开始);
                        assert_eq!(轮次.as_deref(), Some("new"));
                        更新 = true;
                    }
                    目标控制事件::结果 {
                        状态,
                        轮次,
                        轮次状态,
                        ..
                    } => {
                        assert!(原始开始 && 开始 && 更新);
                        assert_eq!(状态, "complete");
                        assert_eq!(轮次.as_deref(), Some("new"));
                        assert_eq!(轮次状态.as_deref(), Some("completed"));
                        break;
                    }
                    目标控制事件::失败 { 原因, .. } => panic!("{原因}"),
                    _ => {}
                }
            }
        })
        .await
        .unwrap();
        控制.关闭().await.unwrap();
    }

    #[tokio::test]
    async fn 暂停轮次先完成后开始仍先发布有效轮次回调() {
        let 进程 = test_app_server(
            r#"$request=[Console]::In.ReadLine()|ConvertFrom-Json; [Console]::Out.WriteLine((@{id=$request.id;result=@{goal=@{threadId='a';status='paused'}}}|ConvertTo-Json -Compress -Depth 10)); $ready=[Console]::In.ReadLine()|ConvertFrom-Json; if($ready.method -ne 'fixture/ready'){exit 2}; [Console]::Out.WriteLine('{"method":"turn/completed","params":{"threadId":"a","turn":{"id":"turn","status":"interrupted"}}}'); [Console]::Out.WriteLine('{"method":"turn/started","params":{"threadId":"a","turn":{"id":"turn"}}}'); Start-Sleep -Seconds 60"#,
            r#"IFS= read -r request; printf '%s\n' '{"id":1,"result":{"goal":{"threadId":"a","status":"paused"}}}'; IFS= read -r ready; case "$ready" in *fixture/ready*) ;; *) exit 2 ;; esac; printf '%s\n' '{"method":"turn/completed","params":{"threadId":"a","turn":{"id":"turn","status":"interrupted"}}}' '{"method":"turn/started","params":{"threadId":"a","turn":{"id":"turn"}}}'; exec sleep 60"#,
        ).await;
        let (连接, 上游) = Codex连接::启动(进程);
        let (控制, mut 事件) = 目标控制器::启动(连接.clone(), 上游);
        控制
            .开始(参数("a", "op", Duration::from_secs(10)))
            .await
            .unwrap();
        let mut 开始 = false;
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                match 事件.recv().await.expect("事件流提前关闭") {
                    目标控制事件::目标变化 {
                        来源: 目标更新来源::快照,
                        ..
                    } => 连接
                        .发送原始(json!({"method":"fixture/ready"}))
                        .await
                        .unwrap(),
                    目标控制事件::轮次开始 { 轮次, .. } => {
                        assert_eq!(轮次, "turn");
                        开始 = true;
                    }
                    目标控制事件::结果 {
                        状态,
                        轮次,
                        轮次状态,
                        ..
                    } => {
                        assert!(开始);
                        assert_eq!(状态, "paused");
                        assert_eq!(轮次.as_deref(), Some("turn"));
                        assert_eq!(轮次状态.as_deref(), Some("interrupted"));
                        break;
                    }
                    目标控制事件::失败 { 原因, .. } => panic!("{原因}"),
                    _ => {}
                }
            }
        })
        .await
        .unwrap();
        控制.关闭().await.unwrap();
    }

    #[tokio::test]
    async fn 双线程第二个快照之前的轮次和消息不丢失() {
        let 进程 = test_app_server(
            r#"$first=[Console]::In.ReadLine()|ConvertFrom-Json; $second=[Console]::In.ReadLine()|ConvertFrom-Json; if($first.params.threadId -ne 'a' -or $second.params.threadId -ne 'b'){exit 2}; [Console]::Out.WriteLine((@{id=$first.id;result=@{goal=@{threadId='a';status='active'}}}|ConvertTo-Json -Compress -Depth 10)); [Console]::Out.WriteLine('{"method":"turn/started","params":{"threadId":"b","turn":{"id":"turn-b"}}}'); [Console]::Out.WriteLine('{"method":"item/completed","params":{"threadId":"b","turnId":"turn-b","item":{"id":"item-b","type":"agentMessage","text":"answer-b","phase":"final_answer"}}}'); [Console]::Out.WriteLine((@{id=$second.id;result=@{goal=@{threadId='b';status='active'}}}|ConvertTo-Json -Compress -Depth 10)); $readback=[Console]::In.ReadLine()|ConvertFrom-Json; if($readback.method -ne 'thread/goal/get' -or $readback.params.threadId -ne 'b'){exit 3}; [Console]::Out.WriteLine((@{id=$readback.id;result=@{goal=@{threadId='b';status='active'}}}|ConvertTo-Json -Compress -Depth 10)); Start-Sleep -Seconds 60"#,
            r#"IFS= read -r first; IFS= read -r second; case "$first:$second" in *'"threadId":"a"'*':'*'"threadId":"b"'*) ;; *) exit 2 ;; esac; printf '%s\n' '{"id":1,"result":{"goal":{"threadId":"a","status":"active"}}}' '{"method":"turn/started","params":{"threadId":"b","turn":{"id":"turn-b"}}}' '{"method":"item/completed","params":{"threadId":"b","turnId":"turn-b","item":{"id":"item-b","type":"agentMessage","text":"answer-b","phase":"final_answer"}}}' '{"id":2,"result":{"goal":{"threadId":"b","status":"active"}}}'; IFS= read -r readback; case "$readback" in *thread/goal/get*'"threadId":"b"'*) ;; *) exit 3 ;; esac; printf '%s\n' '{"id":3,"result":{"goal":{"threadId":"b","status":"active"}}}'; exec sleep 60"#,
        ).await;
        let (连接, 上游) = Codex连接::启动(进程);
        let (控制, mut 事件) = 目标控制器::启动(连接, 上游);
        for 线程 in ["a", "b"] {
            控制
                .开始(参数(线程, &format!("op-{线程}"), Duration::from_secs(10)))
                .await
                .unwrap();
        }
        let (mut 开始, mut 消息, mut 快照a, mut 快照b) = (false, false, false, false);
        tokio::time::timeout(Duration::from_secs(10), async {
            while !(开始 && 消息 && 快照a && 快照b) {
                match 事件.recv().await.expect("事件流提前关闭") {
                    目标控制事件::轮次开始 {
                        操作, 线程, 轮次
                    } => {
                        assert_eq!(
                            (操作.as_str(), 线程.as_str(), 轮次.as_str()),
                            ("op-b", "b", "turn-b")
                        );
                        assert!(!快照b);
                        开始 = true;
                    }
                    目标控制事件::消息 {
                        操作, 线程, 内容,
                    ..
                    } => {
                        assert_eq!(
                            (操作.as_str(), 线程.as_str(), 内容.as_str()),
                            ("op-b", "b", "answer-b")
                        );
                        assert!(!快照b);
                        消息 = true;
                    }
                    目标控制事件::目标变化 {
                        操作,
                        线程,
                        来源: 目标更新来源::快照,
                        ..
                    } => {
                        assert_eq!(操作, format!("op-{线程}"));
                        match 线程.as_str() {
                            "a" => 快照a = true,
                            "b" => 快照b = true,
                            _ => panic!("未知线程"),
                        }
                    }
                    目标控制事件::失败 { 原因, .. } => panic!("{原因}"),
                    _ => {}
                }
            }
        })
        .await
        .unwrap();
        控制.关闭().await.unwrap();
    }

    #[tokio::test]
    async fn 超时只结束本地跟踪并允许其他线程继续() {
        let 进程 = test_app_server(
            r#"$a=[Console]::In.ReadLine()|ConvertFrom-Json; [Console]::Out.WriteLine((@{id=$a.id;result=@{goal=@{threadId=$a.params.threadId;status='active'}}}|ConvertTo-Json -Compress -Depth 10)); $b=[Console]::In.ReadLine()|ConvertFrom-Json; [Console]::Out.WriteLine((@{id=$b.id;result=@{goal=@{threadId=$b.params.threadId;status='blocked'}}}|ConvertTo-Json -Compress -Depth 10)); Start-Sleep -Seconds 60"#,
            r#"IFS= read -r a; printf '%s\n' '{"id":1,"result":{"goal":{"threadId":"a","status":"active"}}}'; IFS= read -r b; printf '%s\n' '{"id":2,"result":{"goal":{"threadId":"b","status":"blocked"}}}'; exec sleep 60"#,
        ).await;
        let (连接, 上游) = Codex连接::启动(进程);
        let (控制, mut 事件) = 目标控制器::启动(连接, 上游);
        控制
            .开始(参数("a", "op-a", Duration::from_millis(150)))
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Some(目标控制事件::失败 {
                    操作, 代码, 原因,
                ..
                }) = 事件.recv().await
                {
                    assert_eq!(代码, 目标失败代码::超时);
                    assert_eq!(操作, "op-a");
                    assert!(原因.contains("超时"));
                    break;
                }
            }
        })
        .await
        .unwrap();
        assert!(!控制.结束跟踪("a".into()).await.unwrap());
        控制
            .开始(参数("b", "op-b", Duration::from_secs(5)))
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Some(目标控制事件::结果 { 操作, 状态, .. }) = 事件.recv().await
                {
                    assert_eq!(操作, "op-b");
                    assert_eq!(状态, "blocked");
                    break;
                }
            }
        })
        .await
        .unwrap();
        控制.关闭().await.unwrap();
    }

    #[tokio::test]
    async fn 请求超时后拒绝重试该线程但其他线程仍可运行() {
        let 进程 = test_app_server(
            r#"$a=[Console]::In.ReadLine()|ConvertFrom-Json; Start-Sleep -Milliseconds 600; [Console]::Out.WriteLine((@{id=$a.id;result=@{goal=@{threadId='a';status='complete'}}}|ConvertTo-Json -Compress -Depth 10)); $b=[Console]::In.ReadLine()|ConvertFrom-Json; [Console]::Out.WriteLine((@{id=$b.id;result=@{goal=@{threadId='b';status='blocked'}}}|ConvertTo-Json -Compress -Depth 10)); Start-Sleep -Seconds 60"#,
            r#"IFS= read -r a; sleep 0.6; printf '%s\n' '{"id":1,"result":{"goal":{"threadId":"a","status":"complete"}}}'; IFS= read -r b; printf '%s\n' '{"id":2,"result":{"goal":{"threadId":"b","status":"blocked"}}}'; exec sleep 60"#,
        ).await;
        let (连接, 上游) = Codex连接::启动(进程);
        let (控制, mut 事件) = 目标控制器::启动(连接, 上游);
        let mut 首次 = 参数("a", "old", Duration::from_secs(5));
        首次.请求超时 = Duration::from_millis(200);
        控制.开始(首次).await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Some(目标控制事件::失败 { 操作, 原因, .. }) = 事件.recv().await
                {
                    assert_eq!(操作, "old");
                    assert!(原因.contains("超时"));
                    break;
                }
            }
        })
        .await
        .unwrap();
        assert!(
            控制
                .开始(参数("a", "retry", Duration::from_secs(5)))
                .await
                .is_err()
        );
        控制
            .开始(参数("b", "new", Duration::from_secs(5)))
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                match 事件.recv().await.expect("连接中断") {
                    目标控制事件::结果 { 操作, 状态, .. } => {
                        assert_eq!(操作, "new");
                        assert_eq!(状态, "blocked");
                        break;
                    }
                    目标控制事件::失败 { 原因, .. } => panic!("{原因}"),
                    _ => {}
                }
            }
        })
        .await
        .unwrap();
        控制.关闭().await.unwrap();
    }

    #[tokio::test]
    async fn 上游断线时通知每个活动操作结果未知() {
        let 进程 = test_app_server(
            r#"$null=[Console]::In.ReadLine(); Start-Sleep -Milliseconds 300; exit 0"#,
            r#"IFS= read -r a; sleep 0.3; exit 0"#,
        )
        .await;
        let (连接, 上游) = Codex连接::启动(进程);
        let (控制, mut 事件) = 目标控制器::启动(连接, 上游);
        控制
            .开始(参数("a", "op-a", Duration::from_secs(5)))
            .await
            .unwrap();
        控制
            .开始(参数("b", "op-b", Duration::from_secs(5)))
            .await
            .unwrap();
        let mut 失败操作 = Vec::new();
        tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(事件) = 事件.recv().await {
                if let 目标控制事件::失败 { 操作, 代码, .. } = 事件 {
                    assert_eq!(代码, 目标失败代码::结果未知);
                    失败操作.push(操作);
                }
            }
        })
        .await
        .unwrap();
        失败操作.sort();
        assert_eq!(失败操作, ["op-a", "op-b"]);
    }

    #[tokio::test]
    async fn 不可重试的匹配轮次错误返回原始参数且不伪造完成() {
        let 进程 = test_app_server(
            r#"$a=[Console]::In.ReadLine()|ConvertFrom-Json; $b=[Console]::In.ReadLine()|ConvertFrom-Json; foreach($x in @($a,$b)) { [Console]::Out.WriteLine((@{id=$x.id;result=@{goal=@{threadId=$x.params.threadId;status='active'}}}|ConvertTo-Json -Compress -Depth 10)) }; [Console]::Out.WriteLine('{"method":"turn/started","params":{"threadId":"a","turn":{"id":"turn-a","status":"inProgress"}}}'); [Console]::Out.WriteLine('{"method":"error","params":{"threadId":"a","turnId":"other","willRetry":false,"error":{"message":"stale"}}}'); [Console]::Out.WriteLine('{"method":"error","params":{"threadId":"a","turnId":"turn-a","willRetry":true,"error":{"message":"retry"}}}'); [Console]::Out.WriteLine('{"method":"error","params":{"threadId":"a","turnId":"turn-a","willRetry":false,"error":{"message":"fatal","code":"example"}}}'); [Console]::Out.WriteLine('{"method":"thread/goal/updated","params":{"threadId":"b","goal":{"threadId":"b","status":"blocked"}}}'); Start-Sleep -Seconds 60"#,
            r#"IFS= read -r a; IFS= read -r b; printf '%s\n' '{"id":1,"result":{"goal":{"threadId":"a","status":"active"}}}' '{"id":2,"result":{"goal":{"threadId":"b","status":"active"}}}' '{"method":"turn/started","params":{"threadId":"a","turn":{"id":"turn-a","status":"inProgress"}}}' '{"method":"error","params":{"threadId":"a","turnId":"other","willRetry":false,"error":{"message":"stale"}}}' '{"method":"error","params":{"threadId":"a","turnId":"turn-a","willRetry":true,"error":{"message":"retry"}}}' '{"method":"error","params":{"threadId":"a","turnId":"turn-a","willRetry":false,"error":{"message":"fatal","code":"example"}}}' '{"method":"thread/goal/updated","params":{"threadId":"b","goal":{"threadId":"b","status":"blocked"}}}'; exec sleep 60"#,
        ).await;
        let (连接, 上游) = Codex连接::启动(进程);
        let (控制, mut 事件) = 目标控制器::启动(连接, 上游);
        控制
            .开始(参数("a", "op-a", Duration::from_secs(5)))
            .await
            .unwrap();
        控制
            .开始(参数("b", "op-b", Duration::from_secs(5)))
            .await
            .unwrap();
        let mut 错误 = false;
        let mut 原始错误 = false;
        let mut 原始重试 = false;
        let mut 已重试 = false;
        let mut 原始阻塞 = false;
        let mut 完成 = false;
        tokio::time::timeout(Duration::from_secs(5), async {
            while !错误 || !完成 {
                match 事件.recv().await.expect("连接中断") {
                    目标控制事件::上游 {
                        事件: AppServerEvent::Notification(消息),
                        ..
                    } => {
                        if 消息["method"] == "error"
                            && 消息["params"]["error"]["message"] == "retry"
                        {
                            原始重试 = true;
                        }
                        if 消息["method"] == "error"
                            && 消息["params"]["error"]["message"] == "fatal"
                        {
                            原始错误 = true;
                        }
                        if 消息["method"] == "thread/goal/updated"
                            && 消息["params"]["threadId"] == "b"
                        {
                            原始阻塞 = true;
                        }
                    }
                    目标控制事件::可重试错误 {
                        操作, 线程, 参数
                    } => {
                        assert!(原始重试);
                        assert!(!已重试);
                        assert_eq!((操作.as_str(), 线程.as_str()), ("op-a", "a"));
                        assert_eq!(参数["turnId"], "turn-a");
                        assert_eq!(参数["error"]["message"], "retry");
                        已重试 = true;
                    }
                    目标控制事件::上游错误 {
                        操作, 线程, 参数
                    } => {
                        assert!(原始错误 && 已重试);
                        assert_eq!((操作.as_str(), 线程.as_str()), ("op-a", "a"));
                        assert_eq!(参数["turnId"], "turn-a");
                        assert_eq!(参数["error"]["message"], "fatal");
                        assert_eq!(参数["error"]["code"], "example");
                        错误 = true;
                    }
                    目标控制事件::结果 { 操作, 状态, .. } => {
                        assert!(原始阻塞);
                        assert_eq!(操作, "op-b");
                        assert_eq!(状态, "blocked");
                        完成 = true;
                    }
                    目标控制事件::失败 { 原因, .. } => panic!("{原因}"),
                    _ => {}
                }
            }
        })
        .await
        .unwrap();
        assert!(
            控制
                .开始(参数("a", "retry", Duration::from_secs(5)))
                .await
                .is_err()
        );
        控制.关闭().await.unwrap();
    }
}
