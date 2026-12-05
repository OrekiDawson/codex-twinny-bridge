use std::collections::{HashMap, HashSet};

use serde_json::Value;
use thiserror::Error;

const 轮次记录上限: usize = 4096;
const 轮次标识字节上限: usize = 1024;
const 消息记录上限: usize = 4096;
const 消息字节上限: usize = 8 * 1024 * 1024;
const 同时跟踪上限: usize = 128;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum 目标投影错误 {
    #[error("Goal event history exceeded its limit; reconcile with Codex before continuing")]
    轮次记录超限,
    #[error("Goal output exceeded its limit; reconcile with Codex before continuing")]
    消息记录超限,
    #[error("Goal is already being tracked for this thread")]
    重复跟踪,
    #[error("Too many Goals are being tracked")]
    跟踪数量超限,
    #[error("A thread ID is required")]
    线程标识无效,
}

#[derive(Clone, PartialEq, Eq)]
pub struct 助手消息 {
    pub 标识: String,
    pub 内容: String,
    pub 阶段: Option<String>,
}

/// 由同一 App Server 事件接收任务持有，按官方 Thread ID 分发通知。
#[derive(Default)]
pub struct 目标事件路由 {
    会话: HashMap<String, 目标投影>,
}

impl 目标事件路由 {
    pub fn 开始跟踪(&mut self, 线程: &str) -> Result<&mut 目标投影, 目标投影错误> {
        if 线程.is_empty() || 线程.len() > 1024 {
            return Err(目标投影错误::线程标识无效);
        }
        if self.会话.contains_key(线程) {
            return Err(目标投影错误::重复跟踪);
        }
        if self.会话.len() >= 同时跟踪上限 {
            return Err(目标投影错误::跟踪数量超限);
        }
        Ok(self
            .会话
            .entry(线程.to_owned())
            .or_insert_with(|| 目标投影::新建(线程.to_owned())))
    }

    pub fn 获取(&mut self, 线程: &str) -> Option<&mut 目标投影> {
        self.会话.get_mut(线程)
    }

    pub fn 结束跟踪(&mut self, 线程: &str) -> Option<目标投影> {
        self.会话.remove(线程)
    }

    pub fn 处理通知(&mut self, 消息: &Value) -> Result<bool, 目标投影错误> {
        let Some(线程) = 消息.pointer("/params/threadId").and_then(Value::as_str) else {
            return Ok(false);
        };
        let Some(投影) = self.会话.get_mut(线程) else {
            return Ok(false);
        };
        投影.处理通知(消息)?;
        Ok(true)
    }
}

/// 回读发起时的状态，用于丢弃已经过时的异步响应。
pub struct 回读标记 {
    代次: u64,
    版本: u64,
    轮次: Option<String>,
}

/// 只关联官方事件，不推断 Goal 何时应推进或完成。
pub struct 目标投影 {
    线程: String,
    当前轮次: Option<String>,
    已观察: HashSet<String>,
    轮次顺序: HashMap<String, usize>,
    已开始: HashSet<String>,
    轮次最终消息: HashMap<String, usize>,
    已完成: HashMap<String, String>,
    暂停前已完成: HashSet<String>,
    暂停轮次: Option<String>,
    终态轮次: Option<String>,
    目标状态: Option<String>,
    当前目标: Option<Value>,
    目标已清除: bool,
    代次: u64,
    版本: u64,
    退役轮次: HashSet<String>,
    消息: Vec<助手消息>,
    消息索引: HashMap<String, usize>,
    待发送消息: Vec<助手消息>,
    消息字节: usize,
    最终消息索引: Option<usize>,
    最终消息轮次: usize,
    不可重试错误: Option<Value>,
    待发送可重试错误: Vec<Value>,
    待发送可重试错误字节: usize,
    待确认通知: Vec<(Value, u64)>,
    待确认通知字节: usize,
}

impl 目标投影 {
    pub fn 新建(线程: String) -> Self {
        Self {
            线程,
            当前轮次: None,
            已观察: HashSet::new(),
            轮次顺序: HashMap::new(),
            已开始: HashSet::new(),
            轮次最终消息: HashMap::new(),
            已完成: HashMap::new(),
            暂停前已完成: HashSet::new(),
            暂停轮次: None,
            终态轮次: None,
            目标状态: None,
            当前目标: None,
            目标已清除: false,
            代次: 0,
            版本: 0,
            退役轮次: HashSet::new(),
            消息: Vec::new(),
            消息索引: HashMap::new(),
            待发送消息: Vec::new(),
            消息字节: 0,
            最终消息索引: None,
            最终消息轮次: 0,
            不可重试错误: None,
            待发送可重试错误: Vec::new(),
            待发送可重试错误字节: 0,
            待确认通知: Vec::new(),
            待确认通知字节: 0,
        }
    }

    pub fn 当前轮次(&self) -> Option<&str> {
        self.当前轮次.as_deref()
    }

    pub fn 轮次已开始(&self, 轮次: &str) -> bool {
        self.已开始.contains(轮次) && !self.退役轮次.contains(轮次)
    }

    pub fn 目标状态(&self) -> Option<&str> {
        self.目标状态.as_deref()
    }

    pub fn 当前目标(&self) -> Option<&Value> {
        self.当前目标.as_ref()
    }

    pub fn 目标已清除(&self) -> bool {
        self.目标已清除
    }

    /// 错误来自官方通知；不会将它转换成伪造的 Goal 状态。
    pub fn 不可重试错误(&self) -> Option<&Value> {
        self.不可重试错误.as_ref()
    }

    /// 每条通过过滤的上游通知只取出一次；调用方应在处理每条通知后及时取出。
    pub fn 取出待发送可重试错误(&mut self) -> Vec<Value> {
        self.待发送可重试错误字节 = 0;
        std::mem::take(&mut self.待发送可重试错误)
    }

    /// 每个上游消息 ID 只发送一次；重放的完成事件不会重复触发回调。
    pub fn 取出待发送消息(&mut self) -> Vec<助手消息> {
        std::mem::take(&mut self.待发送消息)
    }

    pub fn 输出文本(&self) -> String {
        self.最终消息索引
            .map(|索引| self.消息[索引].内容.clone())
            .unwrap_or_else(|| {
                self.消息
                    .iter()
                    .map(|消息| 消息.内容.trim())
                    .filter(|文本| !文本.is_empty())
                    .collect::<Vec<_>>()
                    .join("\n\n")
            })
    }

    /// 仅在调用方已确认重新激活 Goal 后，隔离此前激活周期的事件。
    pub fn 开始新激活周期(&mut self) {
        self.退役轮次.extend(self.已观察.iter().cloned());
        self.当前轮次 = None;
        self.暂停轮次 = None;
        self.终态轮次 = None;
        self.暂停前已完成.clear();
        self.目标状态 = None;
        self.当前目标 = None;
        self.目标已清除 = false;
        self.不可重试错误 = None;
        self.待发送可重试错误.clear();
        self.待发送可重试错误字节 = 0;
        self.待确认通知.clear();
        self.待确认通知字节 = 0;
        self.消息.clear();
        self.消息索引.clear();
        self.待发送消息.clear();
        self.消息字节 = 0;
        self.最终消息索引 = None;
        self.最终消息轮次 = 0;
        self.轮次最终消息.clear();
        self.代次 = self.代次.wrapping_add(1);
        self.版本 = self.版本.wrapping_add(1);
    }

    pub fn 捕获回读标记(&self) -> 回读标记 {
        回读标记 {
            代次: self.代次,
            版本: self.版本,
            轮次: self.当前轮次.clone(),
        }
    }

    /// 只接受与发起回读时相同激活周期和状态版本的官方 Goal 快照。
    pub fn 应用回读(
        &mut self,
        标记: 回读标记,
        目标: Value,
    ) -> Result<bool, 目标投影错误> {
        if 标记.代次 != self.代次
            || 标记.版本 != self.版本
            || 标记.轮次 != self.当前轮次
            || 目标["threadId"].as_str() != Some(&self.线程)
            || 目标["status"].as_str().is_none_or(str::is_empty)
        {
            return Ok(false);
        }
        self.处理通知(
            &serde_json::json!({"method": "thread/goal/updated", "params": {
                "threadId": self.线程, "turnId": 标记.轮次, "goal": 目标
            }}),
        )?;
        Ok(true)
    }

    /// 暂停只有在已确认关联轮次及其结果时才可报告结束。
    pub fn 暂停结果(&self) -> Option<(&str, &str)> {
        if self.目标状态.as_deref() != Some("paused") {
            return None;
        }
        let 轮次 = self.暂停轮次.as_deref()?;
        Some((轮次, self.已完成.get(轮次)?.as_str()))
    }

    /// Goal 终态与关联 Turn 都由 Codex 事件确认；Turn 完成不意味着 Goal 完成。
    pub fn 已确认终态(&self) -> Option<(&str, Option<&str>, Option<&str>)> {
        let 状态 = self.目标状态.as_deref()?;
        if 状态 == "paused" {
            let (轮次, 结果) = self.暂停结果()?;
            return Some((状态, Some(轮次), Some(结果)));
        }
        if !matches!(
            状态,
            "complete" | "blocked" | "usageLimited" | "budgetLimited"
        ) {
            return None;
        }
        let 轮次 = self.终态轮次.as_deref();
        let 结果 = match 轮次 {
            Some(编号) => Some(self.已完成.get(编号)?.as_str()),
            None => None,
        };
        Some((状态, 轮次, 结果))
    }

    pub fn 处理通知(&mut self, 消息: &Value) -> Result<(), 目标投影错误> {
        let 参数 = &消息["params"];
        if 参数["threadId"].as_str() != Some(&self.线程) {
            return Ok(());
        }
        let 方法 = 消息["method"].as_str();
        let 轮次标识 = match 方法 {
            Some("turn/started" | "turn/completed") => 参数.pointer("/turn/id"),
            Some("item/completed" | "thread/goal/updated" | "error") => 参数.get("turnId"),
            _ => None,
        };
        if 轮次标识
            .and_then(Value::as_str)
            .is_some_and(|值| 值.len() > 轮次标识字节上限)
        {
            return Err(目标投影错误::轮次记录超限);
        }
        match 方法 {
            Some("turn/started") => {
                let Some(轮次) = 参数
                    .pointer("/turn/id")
                    .and_then(Value::as_str)
                    .filter(|值| !值.is_empty())
                else {
                    return Ok(());
                };
                if self.退役轮次.contains(轮次) {
                    return Ok(());
                }
                if self.已开始.contains(轮次) {
                    return Ok(());
                }
                self.检查容量(轮次)?;
                self.已开始.insert(轮次.to_owned());
                let 顺序 = self.轮次顺序.len() + 1;
                self.轮次顺序.insert(轮次.to_owned(), 顺序);
                if let Some(&索引) = self.轮次最终消息.get(轮次)
                    && 顺序 > self.最终消息轮次
                {
                    self.最终消息索引 = Some(索引);
                    self.最终消息轮次 = 顺序;
                }
                if self.已完成.contains_key(轮次) {
                    if self.目标状态.as_deref() != Some("paused") {
                        self.当前轮次 = Some(轮次.to_owned());
                    }
                    if self.目标状态.as_deref() == Some("paused")
                        && self.暂停轮次.is_none()
                        && self.当前轮次.as_deref() == Some(轮次)
                        && !self.暂停前已完成.contains(轮次)
                    {
                        self.暂停轮次 = Some(轮次.to_owned());
                    }
                } else {
                    if self.当前轮次.as_deref() != Some(轮次)
                        && self
                            .不可重试错误
                            .as_ref()
                            .and_then(|错误| 错误["turnId"].as_str())
                            .is_some_and(|编号| 编号 != 轮次)
                    {
                        self.不可重试错误 = None;
                    }
                    self.当前轮次 = Some(轮次.to_owned());
                    if self.目标状态.as_deref() == Some("paused") && self.暂停轮次.is_none()
                    {
                        self.暂停轮次 = Some(轮次.to_owned());
                    }
                }
                let 待确认 = std::mem::take(&mut self.待确认通知);
                self.待确认通知字节 = 0;
                let 确认前版本 = self.版本;
                for (待处理, 捕获版本) in 待确认 {
                    if 待处理["method"] == "thread/goal/updated" && 捕获版本 != 确认前版本
                    {
                        continue;
                    }
                    if 待处理["params"]["turnId"].as_str() == Some(轮次) {
                        self.处理通知(&待处理)?;
                    } else {
                        self.暂存待确认版本(&待处理, 捕获版本)?;
                    }
                }
            }
            Some("turn/completed") => {
                let Some(轮次) = 参数
                    .pointer("/turn/id")
                    .and_then(Value::as_str)
                    .filter(|值| !值.is_empty())
                else {
                    return Ok(());
                };
                if self.退役轮次.contains(轮次) {
                    return Ok(());
                }
                self.检查容量(轮次)?;
                if self.目标状态.as_deref() == Some("paused")
                    && (self.当前轮次.is_none()
                        || (self.目标状态.as_deref() == Some("paused")
                            && self.暂停轮次.is_none()
                            && self
                                .当前轮次
                                .as_ref()
                                .is_some_and(|编号| self.暂停前已完成.contains(编号))
                            && !self.暂停前已完成.contains(轮次)))
                {
                    self.当前轮次 = Some(轮次.to_owned());
                }
                if let Some(状态) = 参数.pointer("/turn/status").and_then(Value::as_str) {
                    self.已完成
                        .entry(轮次.to_owned())
                        .or_insert_with(|| 状态.to_owned());
                }
                if let Some(条目) = 参数.pointer("/turn/items").and_then(Value::as_array) {
                    for 项 in 条目 {
                        self.记录助手消息(项, Some(轮次))?;
                    }
                }
            }
            Some("item/completed") => {
                let 轮次 = 参数["turnId"].as_str().filter(|值| !值.is_empty());
                if let Some(轮次) = 轮次 {
                    if self.退役轮次.contains(轮次) {
                        return Ok(());
                    }
                    self.检查容量(轮次)?;
                }
                self.记录助手消息(&参数["item"], 轮次)?;
            }
            Some("thread/goal/updated") => {
                if 参数.pointer("/goal/threadId").and_then(Value::as_str) != Some(&self.线程) {
                    return Ok(());
                }
                if let Some(轮次) = 参数["turnId"].as_str().filter(|值| !值.is_empty()) {
                    if self.退役轮次.contains(轮次) {
                        return Ok(());
                    }
                    if !self.已开始.contains(轮次)
                        && matches!(
                            参数.pointer("/goal/status").and_then(Value::as_str),
                            Some("complete" | "blocked" | "usageLimited" | "budgetLimited")
                        )
                    {
                        return self.暂存待确认(消息);
                    }
                }
                if 参数["turnId"]
                    .as_str()
                    .is_some_and(|轮次| self.轮次已过期(轮次))
                {
                    return Ok(());
                }
                if 参数.pointer("/goal/threadId").and_then(Value::as_str) != Some(&self.线程) {
                    return Ok(());
                }
                let Some(状态) = 参数.pointer("/goal/status").and_then(Value::as_str) else {
                    return Ok(());
                };
                if serde_json::to_vec(&参数["goal"])
                    .ok()
                    .is_none_or(|目标| 目标.len() > 消息字节上限)
                {
                    return Err(目标投影错误::消息记录超限);
                }
                self.版本 = self.版本.wrapping_add(1);
                if 状态 == "paused" && self.目标状态.as_deref() != Some("paused") {
                    self.暂停前已完成 = self.已完成.keys().cloned().collect();
                    self.暂停轮次 = 参数["turnId"]
                        .as_str()
                        .filter(|值| !值.is_empty() && !self.暂停前已完成.contains(*值))
                        .map(str::to_owned)
                        .or_else(|| {
                            self.当前轮次
                                .as_ref()
                                .filter(|值| !self.已完成.contains_key(*值))
                                .cloned()
                        });
                } else if 状态 != "paused" {
                    self.暂停轮次 = None;
                    self.暂停前已完成.clear();
                }
                self.终态轮次 = if matches!(
                    状态,
                    "complete" | "blocked" | "usageLimited" | "budgetLimited"
                ) {
                    参数["turnId"]
                        .as_str()
                        .filter(|值| !值.is_empty() && !self.退役轮次.contains(*值))
                        .map(str::to_owned)
                        .or_else(|| self.当前轮次.clone())
                } else {
                    None
                };
                self.目标状态 = Some(状态.to_owned());
                self.当前目标 = Some(参数["goal"].clone());
                self.目标已清除 = false;
            }
            Some("thread/goal/cleared") => {
                self.版本 = self.版本.wrapping_add(1);
                self.目标状态 = None;
                self.当前目标 = None;
                self.目标已清除 = true;
                self.暂停轮次 = None;
                self.终态轮次 = None;
                self.暂停前已完成.clear();
            }
            Some("error") => {
                let 轮次 = 参数["turnId"].as_str().filter(|值| !值.is_empty());
                if let Some(编号) = 轮次
                    && !self.退役轮次.contains(编号)
                    && !self.已开始.contains(编号)
                {
                    return self.暂存待确认(消息);
                }
                if 轮次.is_some_and(|编号| self.退役轮次.contains(编号))
                    || 轮次
                        .zip(self.当前轮次.as_deref())
                        .is_some_and(|(错误轮次, 当前)| 错误轮次 != 当前)
                {
                    return Ok(());
                }
                let 大小 = serde_json::to_vec(参数).map_or(usize::MAX, |错误| 错误.len());
                if 大小 > 消息字节上限 {
                    return Err(目标投影错误::消息记录超限);
                }
                if 参数["willRetry"] == true {
                    let 字节 = self
                        .待发送可重试错误字节
                        .checked_add(大小)
                        .filter(|字节| *字节 <= 消息字节上限)
                        .ok_or(目标投影错误::消息记录超限)?;
                    if self.待发送可重试错误.len() >= 消息记录上限 {
                        return Err(目标投影错误::消息记录超限);
                    }
                    self.待发送可重试错误.push(参数.clone());
                    self.待发送可重试错误字节 = 字节;
                    return Ok(());
                }
                self.不可重试错误 = Some(参数.clone());
            }
            _ => {}
        }
        Ok(())
    }

    fn 暂存待确认(&mut self, 消息: &Value) -> Result<(), 目标投影错误> {
        self.暂存待确认版本(消息, self.版本)
    }

    fn 暂存待确认版本(
        &mut self, 消息: &Value, 版本: u64
    ) -> Result<(), 目标投影错误> {
        let 大小 = serde_json::to_vec(消息).map_or(usize::MAX, |值| 值.len());
        let 字节 = self
            .待确认通知字节
            .checked_add(大小)
            .filter(|值| *值 <= 消息字节上限)
            .ok_or(目标投影错误::消息记录超限)?;
        if self.待确认通知.len() >= 消息记录上限 {
            return Err(目标投影错误::消息记录超限);
        }
        self.待确认通知.push((消息.clone(), 版本));
        self.待确认通知字节 = 字节;
        Ok(())
    }

    fn 轮次已过期(&self, 轮次: &str) -> bool {
        self.退役轮次.contains(轮次)
            || (self.已完成.contains_key(轮次)
                && self.当前轮次.as_deref().is_some_and(|当前| 当前 != 轮次))
    }

    fn 检查容量(&mut self, 轮次: &str) -> Result<(), 目标投影错误> {
        if !self.已观察.contains(轮次) && self.已观察.len() >= 轮次记录上限 {
            return Err(目标投影错误::轮次记录超限);
        }
        self.已观察.insert(轮次.to_owned());
        Ok(())
    }

    fn 记录助手消息(
        &mut self,
        条目: &Value,
        轮次: Option<&str>,
    ) -> Result<(), 目标投影错误> {
        if 条目["type"] != "agentMessage" {
            return Ok(());
        }
        let (Some(标识), Some(内容)) = (
            条目["id"].as_str().filter(|值| !值.is_empty()),
            条目["text"].as_str(),
        ) else {
            return Ok(());
        };
        let 阶段 = 条目["phase"]
            .as_str()
            .filter(|值| matches!(*值, "commentary" | "final_answer"));
        let 消息 = 助手消息 {
            标识: 标识.to_owned(),
            内容: 内容.to_owned(),
            阶段: 阶段.map(str::to_owned),
        };
        let 索引 = if let Some(&索引) = self.消息索引.get(标识) {
            if self.消息[索引].阶段.as_deref() == Some("final_answer")
                && 阶段 != Some("final_answer")
            {
                return Ok(());
            }
            let 旧字节 = self.消息[索引].内容.len();
            let 新字节 = self
                .消息字节
                .saturating_sub(旧字节)
                .saturating_add(内容.len());
            if 新字节 > 消息字节上限 {
                return Err(目标投影错误::消息记录超限);
            }
            self.消息字节 = 新字节;
            self.消息[索引] = 消息;
            索引
        } else {
            let 新字节 = self
                .消息字节
                .saturating_add(标识.len())
                .saturating_add(内容.len());
            if self.消息.len() >= 消息记录上限 || 新字节 > 消息字节上限 {
                return Err(目标投影错误::消息记录超限);
            }
            self.消息字节 = 新字节;
            let 索引 = self.消息.len();
            self.消息索引.insert(标识.to_owned(), 索引);
            self.消息.push(消息.clone());
            self.待发送消息.push(消息);
            索引
        };
        if 阶段 == Some("final_answer")
            && let Some(轮次) = 轮次
        {
            self.轮次最终消息.insert(轮次.to_owned(), 索引);
        }
        let 顺序 = 轮次
            .and_then(|值| self.轮次顺序.get(值))
            .copied()
            .unwrap_or(0);
        if 阶段 == Some("final_answer")
            && (顺序 > self.最终消息轮次
                || (顺序 == self.最终消息轮次
                    && self.最终消息索引.is_none_or(|已有| 索引 >= 已有)))
        {
            self.最终消息索引 = Some(索引);
            self.最终消息轮次 = 顺序;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn 轮次事件(方法: &str, 线程: &str, 轮次: &str, 状态: &str) -> Value {
        json!({"method": 方法, "params": {"threadId": 线程, "turn": {"id": 轮次, "status": 状态}}})
    }

    #[test]
    fn 最终答案按确认开始顺序而非首次观察排序() {
        let mut 投影 = 目标投影::新建("a".into());
        let item = |轮次: &str, 标识: &str, 文本: &str, 阶段: &str| {
            json!({
                "method":"item/completed", "params":{"threadId":"a", "turnId":轮次,
                "item":{"id":标识,"type":"agentMessage","text":文本,"phase":阶段}}
            })
        };
        for 事件 in [
            item("b", "b-pre", "comment", "commentary"),
            轮次事件("turn/started", "a", "a", "inProgress"),
            item("a", "a-final", "A", "final_answer"),
            轮次事件("turn/started", "a", "b", "inProgress"),
            item("b", "b-final", "B", "final_answer"),
            item("a", "a-final", "A", "final_answer"),
        ] {
            投影.处理通知(&事件).unwrap();
        }
        assert_eq!(投影.输出文本(), "B");
    }

    #[test]
    fn 各轮次事件在复制前限制超长标识() {
        let 长标识 = "x".repeat(轮次标识字节上限 + 1);
        let mut 投影 = 目标投影::新建("a".into());
        let 事件 = [
            轮次事件("turn/started", "a", &长标识, "inProgress"),
            轮次事件("turn/completed", "a", &长标识, "completed"),
            json!({"method":"item/completed","params":{"threadId":"a","turnId":长标识}}),
            json!({"method":"thread/goal/updated","params":{"threadId":"a","turnId":长标识}}),
            json!({"method":"error","params":{"threadId":"a","turnId":长标识}}),
        ];
        for 值 in 事件 {
            assert_eq!(投影.处理通知(&值), Err(目标投影错误::轮次记录超限));
        }
        assert!(投影.已观察.is_empty());
        assert!(投影.当前轮次().is_none());
    }

    #[test]
    fn 未确认轮次的旧错误不会终止新轮次() {
        let mut 投影 = 目标投影::新建("a".into());
        投影.开始新激活周期();
        for 重试 in [true, false] {
            投影.处理通知(&json!({"method":"error","params":{"threadId":"a","turnId":"old","willRetry":重试}})).unwrap();
        }
        assert!(投影.不可重试错误().is_none());
        assert!(投影.取出待发送可重试错误().is_empty());
        投影
            .处理通知(&轮次事件("turn/started", "a", "new", "inProgress"))
            .unwrap();
        assert!(投影.不可重试错误().is_none());
        assert!(投影.取出待发送可重试错误().is_empty());
    }

    #[test]
    fn 新轮次完成与目标终态先于开始后仍可确认() {
        let mut 投影 = 目标投影::新建("a".into());
        for 事件 in [
            轮次事件("turn/started", "a", "old", "inProgress"),
            json!({"method":"thread/goal/updated","params":{"threadId":"a","turnId":"old","goal":{"threadId":"a","status":"active"}}}),
            轮次事件("turn/completed", "a", "new", "completed"),
            json!({"method":"thread/goal/updated","params":{"threadId":"a","turnId":"new","goal":{"threadId":"a","status":"complete"}}}),
        ] {
            投影.处理通知(&事件).unwrap();
        }
        assert_eq!(投影.已确认终态(), None);
        投影
            .处理通知(&轮次事件("turn/started", "a", "new", "inProgress"))
            .unwrap();
        assert_eq!(
            投影.已确认终态(),
            Some(("complete", Some("new"), Some("completed")))
        );
    }

    #[test]
    fn 确认轮次后交付该轮此前的错误并保持有界() {
        let mut 投影 = 目标投影::新建("a".into());
        let 错误 = json!({"method":"error","params":{"threadId":"a","turnId":"new","willRetry":true,"error":{"message":"retry"}}});
        投影.处理通知(&错误).unwrap();
        assert!(投影.取出待发送可重试错误().is_empty());
        投影
            .处理通知(&轮次事件("turn/started", "a", "new", "inProgress"))
            .unwrap();
        assert_eq!(投影.取出待发送可重试错误(), vec![错误["params"].clone()]);
        let 超大 = json!({"method":"error","params":{"threadId":"a","turnId":"other","willRetry":true,"error":{"message":"x".repeat(消息字节上限)}}});
        assert_eq!(投影.处理通知(&超大), Err(目标投影错误::消息记录超限));
        assert!(投影.待确认通知.is_empty());
    }

    #[test]
    fn 待确认终态不能覆盖其后的目标更新() {
        let mut 投影 = 目标投影::新建("a".into());
        投影.处理通知(&json!({"method":"thread/goal/updated","params":{"threadId":"a","turnId":"later","goal":{"threadId":"a","status":"complete"}}})).unwrap();
        投影.处理通知(&json!({"method":"thread/goal/updated","params":{"threadId":"a","goal":{"threadId":"a","status":"active"}}})).unwrap();
        投影
            .处理通知(&轮次事件("turn/started", "a", "later", "inProgress"))
            .unwrap();
        assert_eq!(投影.目标状态(), Some("active"));
    }

    fn 暂停事件(线程: &str) -> Value {
        json!({"method": "thread/goal/updated", "params": {"threadId": 线程, "goal": {"threadId": 线程, "status": "paused"}}})
    }

    #[test]
    fn 历史重复事件不能覆盖当前轮次() {
        let mut 投影 = 目标投影::新建("a".into());
        for 事件 in [
            轮次事件("turn/started", "a", "old", "inProgress"),
            轮次事件("turn/completed", "a", "old", "completed"),
            轮次事件("turn/started", "a", "new", "inProgress"),
            轮次事件("turn/started", "a", "old", "inProgress"),
            轮次事件("turn/completed", "a", "old", "completed"),
        ] {
            投影.处理通知(&事件).unwrap();
        }
        assert_eq!(投影.当前轮次(), Some("new"));
    }

    #[test]
    fn 已完成历史轮次重放未见过的消息不会覆盖当前答案() {
        let mut 投影 = 目标投影::新建("a".into());
        for 事件 in [
            轮次事件("turn/started", "a", "old", "inProgress"),
            轮次事件("turn/completed", "a", "old", "completed"),
            轮次事件("turn/started", "a", "new", "inProgress"),
            json!({"method":"item/completed", "params":{"threadId":"a", "turnId":"new", "item":{"id":"new-answer", "type":"agentMessage", "text":"new", "phase":"final_answer"}}}),
            json!({"method":"turn/completed", "params":{"threadId":"a", "turn":{"id":"old", "status":"completed", "items":[{"id":"old-answer", "type":"agentMessage", "text":"stale", "phase":"final_answer"}]}}}),
            json!({"method":"item/completed", "params":{"threadId":"a", "turnId":"old", "item":{"id":"another-old", "type":"agentMessage", "text":"stale too", "phase":"final_answer"}}}),
        ] {
            投影.处理通知(&事件).unwrap();
        }
        assert_eq!(投影.输出文本(), "new");
        assert_eq!(投影.取出待发送消息().len(), 3);
    }

    #[test]
    fn 非最终快照不能降级已确认的最终消息() {
        let mut 投影 = 目标投影::新建("a".into());
        投影
            .处理通知(&轮次事件("turn/started", "a", "one", "inProgress"))
            .unwrap();
        for 项 in [
            json!({"id":"answer", "type":"agentMessage", "text":"完整答案", "phase":"final_answer"}),
            json!({"id":"answer", "type":"agentMessage", "text":"不完整"}),
        ] {
            投影.处理通知(&json!({"method":"item/completed", "params":{"threadId":"a", "turnId":"one", "item":项}})).unwrap();
        }
        assert_eq!(投影.输出文本(), "完整答案");
    }

    #[test]
    fn 新轮次不继承旧轮次的不可重试错误() {
        let mut 投影 = 目标投影::新建("a".into());
        投影
            .处理通知(&轮次事件("turn/started", "a", "old", "inProgress"))
            .unwrap();
        投影.处理通知(&json!({"method":"error", "params":{"threadId":"a", "turnId":"old", "willRetry":false}})).unwrap();
        assert!(投影.不可重试错误().is_some());
        投影
            .处理通知(&轮次事件("turn/started", "a", "new", "inProgress"))
            .unwrap();
        assert!(投影.不可重试错误().is_none());
    }

    #[test]
    fn 不带轮次的上游错误不会因新轮次开始而丢失() {
        let mut 投影 = 目标投影::新建("a".into());
        投影
            .处理通知(&json!({"method":"error", "params":{"threadId":"a", "willRetry":false}}))
            .unwrap();
        投影
            .处理通知(&轮次事件("turn/started", "a", "new", "inProgress"))
            .unwrap();
        assert!(投影.不可重试错误().is_some());
    }

    #[test]
    fn 仅观察过条目的轮次也会在新周期退役() {
        let mut 投影 = 目标投影::新建("a".into());
        let 事件 = json!({"method":"item/completed", "params":{"threadId":"a", "turnId":"old", "item":{"id":"answer", "type":"agentMessage", "text":"old"}}});
        投影.处理通知(&事件).unwrap();
        assert_eq!(投影.取出待发送消息().len(), 1);
        投影.开始新激活周期();
        投影.处理通知(&事件).unwrap();
        assert!(投影.取出待发送消息().is_empty());
    }

    #[test]
    fn 已完成历史轮次的目标事件不能覆盖当前状态() {
        let mut 投影 = 目标投影::新建("a".into());
        for 事件 in [
            轮次事件("turn/started", "a", "old", "inProgress"),
            轮次事件("turn/completed", "a", "old", "completed"),
            轮次事件("turn/started", "a", "new", "inProgress"),
            json!({"method":"thread/goal/updated", "params":{"threadId":"a", "turnId":"new", "goal":{"threadId":"a", "status":"active"}}}),
            json!({"method":"thread/goal/updated", "params":{"threadId":"a", "turnId":"old", "goal":{"threadId":"a", "status":"complete"}}}),
        ] {
            投影.处理通知(&事件).unwrap();
        }
        assert_eq!(投影.目标状态(), Some("active"));
        assert_eq!(投影.已确认终态(), None);
    }

    #[test]
    fn 暂停后的完成先于开始仍能关联轮次() {
        let mut 投影 = 目标投影::新建("a".into());
        投影.处理通知(&暂停事件("a")).unwrap();
        投影
            .处理通知(&轮次事件("turn/completed", "a", "one", "interrupted"))
            .unwrap();
        assert_eq!(投影.暂停结果(), None);
        投影
            .处理通知(&轮次事件("turn/started", "a", "one", "inProgress"))
            .unwrap();
        assert_eq!(投影.暂停结果(), Some(("one", "interrupted")));
    }

    #[test]
    fn 暂停前完成的旧轮次不能绑定暂停() {
        let mut 投影 = 目标投影::新建("a".into());
        投影
            .处理通知(&轮次事件("turn/completed", "a", "old", "completed"))
            .unwrap();
        投影.处理通知(&暂停事件("a")).unwrap();
        投影
            .处理通知(&轮次事件("turn/started", "a", "old", "inProgress"))
            .unwrap();
        assert_eq!(投影.暂停结果(), None);
        投影
            .处理通知(&轮次事件("turn/started", "a", "new", "inProgress"))
            .unwrap();
        投影
            .处理通知(&轮次事件("turn/completed", "a", "new", "interrupted"))
            .unwrap();
        assert_eq!(投影.暂停结果(), Some(("new", "interrupted")));
    }

    #[test]
    fn 暂停事件携带已完成的旧轮次时不能绑定它() {
        let mut 投影 = 目标投影::新建("a".into());
        投影
            .处理通知(&轮次事件("turn/completed", "a", "old", "completed"))
            .unwrap();
        投影
            .处理通知(&json!({"method":"thread/goal/updated", "params": {
                "threadId":"a", "turnId":"old", "goal":{"threadId":"a", "status":"paused"}
            }}))
            .unwrap();
        assert_eq!(投影.暂停结果(), None);
        投影
            .处理通知(&轮次事件("turn/started", "a", "new", "inProgress"))
            .unwrap();
        投影
            .处理通知(&轮次事件("turn/completed", "a", "new", "interrupted"))
            .unwrap();
        assert_eq!(投影.暂停结果(), Some(("new", "interrupted")));
    }

    #[test]
    fn 旧轮次已完成时暂停后的新轮次可以先完成再开始() {
        let mut 投影 = 目标投影::新建("a".into());
        投影
            .处理通知(&轮次事件("turn/completed", "a", "old", "completed"))
            .unwrap();
        投影.处理通知(&暂停事件("a")).unwrap();
        投影
            .处理通知(&轮次事件("turn/completed", "a", "new", "interrupted"))
            .unwrap();
        assert_eq!(投影.暂停结果(), None);
        投影
            .处理通知(&轮次事件("turn/started", "a", "new", "inProgress"))
            .unwrap();
        assert_eq!(投影.暂停结果(), Some(("new", "interrupted")));
    }

    #[test]
    fn 不同线程事件隔离且状态记录有界() {
        let mut 投影 = 目标投影::新建("a".into());
        投影
            .处理通知(&轮次事件("turn/started", "b", "other", "inProgress"))
            .unwrap();
        assert_eq!(投影.当前轮次(), None);
        for 数字 in 0..轮次记录上限 {
            投影
                .处理通知(&轮次事件(
                    "turn/started",
                    "a",
                    &数字.to_string(),
                    "inProgress",
                ))
                .unwrap();
        }
        assert_eq!(
            投影.处理通知(&轮次事件("turn/started", "a", "overflow", "inProgress")),
            Err(目标投影错误::轮次记录超限)
        );
    }

    #[test]
    fn 开始和完成事件共同占用一个轮次记录() {
        let mut 投影 = 目标投影::新建("a".into());
        for 数字 in 0..轮次记录上限 {
            let 轮次 = 数字.to_string();
            投影
                .处理通知(&轮次事件("turn/started", "a", &轮次, "inProgress"))
                .unwrap();
            投影
                .处理通知(&轮次事件("turn/completed", "a", &轮次, "completed"))
                .unwrap();
        }
        assert_eq!(
            投影.处理通知(&轮次事件("turn/started", "a", "overflow", "inProgress")),
            Err(目标投影错误::轮次记录超限)
        );
    }

    #[test]
    fn 上个激活周期的延迟事件不会影响当前轮次() {
        let mut 投影 = 目标投影::新建("a".into());
        投影
            .处理通知(&轮次事件("turn/started", "a", "old", "inProgress"))
            .unwrap();
        let 旧回读 = 投影.捕获回读标记();
        投影.开始新激活周期();
        投影
            .处理通知(&轮次事件("turn/started", "a", "new", "inProgress"))
            .unwrap();
        投影
            .处理通知(&轮次事件("turn/completed", "a", "old", "interrupted"))
            .unwrap();
        assert!(
            !投影
                .应用回读(旧回读, json!({"threadId":"a", "status":"paused"}))
                .unwrap()
        );
        assert_eq!(投影.当前轮次(), Some("new"));
        assert_eq!(投影.暂停结果(), None);
    }

    #[test]
    fn 退役轮次的暂停通知不能覆盖新激活周期() {
        let mut 投影 = 目标投影::新建("a".into());
        投影
            .处理通知(&轮次事件("turn/started", "a", "old", "inProgress"))
            .unwrap();
        投影
            .处理通知(&轮次事件("turn/completed", "a", "old", "interrupted"))
            .unwrap();
        投影.开始新激活周期();
        投影
            .处理通知(&轮次事件("turn/started", "a", "new", "inProgress"))
            .unwrap();
        投影
            .处理通知(&json!({"method":"thread/goal/updated", "params":{
                "threadId":"a", "turnId":"old", "goal":{"threadId":"a", "status":"paused"}
            }}))
            .unwrap();
        assert_eq!(投影.当前轮次(), Some("new"));
        assert_eq!(投影.目标状态(), None);
        assert_eq!(投影.暂停结果(), None);
    }

    #[test]
    fn 回读期间开始首个轮次后拒绝旧快照() {
        let mut 投影 = 目标投影::新建("a".into());
        let 标记 = 投影.捕获回读标记();
        投影
            .处理通知(&轮次事件("turn/started", "a", "new", "inProgress"))
            .unwrap();
        assert!(
            !投影
                .应用回读(标记, json!({"threadId":"a", "status":"paused"}))
                .unwrap()
        );
        assert_eq!(投影.目标状态(), None);
    }

    #[test]
    fn 过期或其他线程的回读不会覆盖新的目标状态() {
        let mut 投影 = 目标投影::新建("a".into());
        let 过期 = 投影.捕获回读标记();
        投影.处理通知(&暂停事件("a")).unwrap();
        assert!(
            !投影
                .应用回读(过期, json!({"threadId":"a", "status":"active"}))
                .unwrap()
        );
        let 当前 = 投影.捕获回读标记();
        assert!(
            !投影
                .应用回读(当前, json!({"threadId":"b", "status":"active"}))
                .unwrap()
        );
        投影
            .处理通知(&轮次事件("turn/started", "a", "one", "inProgress"))
            .unwrap();
        投影
            .处理通知(&轮次事件("turn/completed", "a", "one", "interrupted"))
            .unwrap();
        assert_eq!(投影.暂停结果(), Some(("one", "interrupted")));
    }

    #[test]
    fn 当前轮次暂停后完成只与该轮次关联() {
        let mut 投影 = 目标投影::新建("a".into());
        投影
            .处理通知(&轮次事件("turn/started", "a", "current", "inProgress"))
            .unwrap();
        投影.处理通知(&暂停事件("a")).unwrap();
        投影
            .处理通知(&轮次事件("turn/completed", "a", "old", "interrupted"))
            .unwrap();
        assert_eq!(投影.暂停结果(), None);
        投影
            .处理通知(&轮次事件("turn/completed", "a", "current", "completed"))
            .unwrap();
        assert_eq!(投影.暂停结果(), Some(("current", "completed")));
    }

    #[test]
    fn 清除目标与别的线程事件不会制造暂停结果() {
        let mut 投影 = 目标投影::新建("a".into());
        投影
            .处理通知(&轮次事件("turn/started", "a", "current", "inProgress"))
            .unwrap();
        投影.处理通知(&暂停事件("a")).unwrap();
        投影
            .处理通知(&轮次事件(
                "turn/completed",
                "b",
                "current",
                "interrupted",
            ))
            .unwrap();
        assert_eq!(投影.暂停结果(), None);
        投影
            .处理通知(&json!({"method":"thread/goal/cleared", "params":{"threadId":"a"}}))
            .unwrap();
        投影
            .处理通知(&轮次事件(
                "turn/completed",
                "a",
                "current",
                "interrupted",
            ))
            .unwrap();
        assert_eq!(投影.目标状态(), None);
        assert!(投影.目标已清除());
        assert_eq!(投影.暂停结果(), None);
    }

    #[test]
    fn 目标终态需要等待上游关联轮次完成() {
        let mut 投影 = 目标投影::新建("a".into());
        投影
            .处理通知(&轮次事件("turn/started", "a", "one", "inProgress"))
            .unwrap();
        投影
            .处理通知(&json!({"method":"thread/goal/updated", "params":{
                "threadId":"a", "turnId":"one", "goal":{"threadId":"a", "status":"complete"}
            }}))
            .unwrap();
        assert_eq!(投影.已确认终态(), None);
        投影
            .处理通知(&轮次事件("turn/completed", "a", "one", "completed"))
            .unwrap();
        assert_eq!(
            投影.已确认终态(),
            Some(("complete", Some("one"), Some("completed")))
        );
    }

    #[test]
    fn 单轮完成不会让活动目标结束() {
        let mut 投影 = 目标投影::新建("a".into());
        投影
            .处理通知(&json!({"method":"thread/goal/updated", "params":{
                "threadId":"a", "turnId":null, "goal":{"threadId":"a", "status":"active"}
            }}))
            .unwrap();
        投影
            .处理通知(&轮次事件("turn/started", "a", "one", "inProgress"))
            .unwrap();
        投影
            .处理通知(&轮次事件("turn/completed", "a", "one", "completed"))
            .unwrap();
        assert_eq!(投影.已确认终态(), None);
    }

    #[test]
    fn 仅记录当前线程当前轮次不可重试的上游错误() {
        let mut 投影 = 目标投影::新建("a".into());
        投影
            .处理通知(&轮次事件("turn/started", "a", "one", "inProgress"))
            .unwrap();
        let 错误 = |线程, 轮次, 重试| {
            json!({"method":"error", "params":{
                "threadId":线程, "turnId":轮次, "willRetry":重试, "error":{"message":"failed"}
            }})
        };
        for 事件 in [
            错误("b", "one", false),
            错误("a", "old", false),
            错误("a", "one", true),
        ] {
            投影.处理通知(&事件).unwrap();
            assert!(投影.不可重试错误().is_none());
        }
        投影.处理通知(&错误("a", "one", false)).unwrap();
        assert_eq!(投影.不可重试错误().unwrap()["error"]["message"], "failed");
        投影.开始新激活周期();
        assert!(投影.不可重试错误().is_none());
        投影.处理通知(&错误("a", "one", false)).unwrap();
        assert!(投影.不可重试错误().is_none());
    }

    #[test]
    fn 可重试错误按现有轮次规则过滤并逐次取出原参数() {
        let mut 投影 = 目标投影::新建("a".into());
        投影
            .处理通知(&轮次事件("turn/started", "a", "retired", "inProgress"))
            .unwrap();
        投影.开始新激活周期();
        投影
            .处理通知(&轮次事件("turn/started", "a", "current", "inProgress"))
            .unwrap();
        let 错误 = |线程: &str, 轮次: &str, 消息: &str| {
            json!({"method":"error", "params":{
                "threadId":线程, "turnId":轮次, "willRetry":true,
                "error":{"message":消息,"details":{"attempt":2}}, "extra":[1,2]
            }})
        };
        for 事件 in [
            错误("b", "current", "other"),
            错误("a", "retired", "retired"),
            错误("a", "old", "old"),
        ] {
            投影.处理通知(&事件).unwrap();
            assert!(投影.取出待发送可重试错误().is_empty());
        }
        let 一 = 错误("a", "current", "first");
        let 二 = 错误("a", "current", "second");
        投影.处理通知(&一).unwrap();
        投影.处理通知(&二).unwrap();
        assert_eq!(
            投影.取出待发送可重试错误(),
            vec![一["params"].clone(), 二["params"].clone()]
        );
        assert!(投影.取出待发送可重试错误().is_empty());
        assert!(投影.不可重试错误().is_none());
        投影.处理通知(&一).unwrap();
        投影.开始新激活周期();
        assert!(投影.取出待发送可重试错误().is_empty());
        投影.处理通知(&一).unwrap();
        assert!(投影.取出待发送可重试错误().is_empty());
    }

    #[test]
    fn 可重试错误积压超限明确失败且可取出已接收内容() {
        let mut 投影 = 目标投影::新建("a".into());
        let 事件 = json!({"method":"error", "params":{"threadId":"a", "willRetry":true, "error":{"message":"retry"}}});
        for _ in 0..消息记录上限 {
            投影.处理通知(&事件).unwrap();
        }
        assert_eq!(投影.处理通知(&事件), Err(目标投影错误::消息记录超限));
        assert_eq!(投影.取出待发送可重试错误().len(), 消息记录上限);
        投影.处理通知(&事件).unwrap();
        assert_eq!(投影.取出待发送可重试错误().len(), 1);
    }

    #[test]
    fn 消息及轮次完成重复投递只产生一次回调() {
        let mut 投影 = 目标投影::新建("a".into());
        let 消息 =
            json!({"type":"agentMessage", "id":"msg", "text":"结果", "phase":"final_answer"});
        let 条目 = json!({"method":"item/completed", "params":{"threadId":"a", "turnId":"one", "item":消息}});
        投影.处理通知(&条目).unwrap();
        投影.处理通知(&条目).unwrap();
        投影.处理通知(&json!({"method":"turn/completed", "params":{"threadId":"a", "turn":{"id":"one", "status":"completed", "items":[消息]}}})).unwrap();
        assert_eq!(投影.取出待发送消息().len(), 1);
        assert!(投影.取出待发送消息().is_empty());
        assert_eq!(投影.输出文本(), "结果");
    }

    #[test]
    fn 旧轮次消息重放不覆盖新答案() {
        let mut 投影 = 目标投影::新建("a".into());
        let 完成 = |轮次, 标识, 内容| {
            json!({"method":"turn/completed", "params":{
                "threadId":"a", "turn":{"id":轮次,"status":"completed","items":[
                    {"type":"agentMessage","id":标识,"text":内容,"phase":"final_answer"}
                ]}
            }})
        };
        投影.处理通知(&完成("one", "old", "旧答案")).unwrap();
        投影.处理通知(&完成("two", "new", "新答案")).unwrap();
        投影.处理通知(&完成("one", "old", "旧答案")).unwrap();
        assert_eq!(投影.输出文本(), "新答案");
        assert_eq!(投影.取出待发送消息().len(), 2);
    }

    #[test]
    fn 新激活周期清理旧输出及未发送回调() {
        let mut 投影 = 目标投影::新建("a".into());
        let 条目 = |轮次, 标识, 内容| {
            json!({"method":"item/completed", "params":{
                "threadId":"a", "turnId":轮次, "item":{"type":"agentMessage","id":标识,"text":内容,"phase":"final_answer"}
            }})
        };
        投影.处理通知(&条目("old-turn", "old", "旧答案")).unwrap();
        投影.开始新激活周期();
        assert!(投影.取出待发送消息().is_empty());
        assert_eq!(投影.输出文本(), "");
        投影.处理通知(&条目("new-turn", "new", "新答案")).unwrap();
        assert_eq!(投影.输出文本(), "新答案");
    }

    #[test]
    fn 别的线程或已退役轮次的消息不进入输出() {
        let mut 投影 = 目标投影::新建("a".into());
        投影
            .处理通知(&轮次事件("turn/started", "a", "old", "inProgress"))
            .unwrap();
        投影.开始新激活周期();
        for (线程, 轮次) in [("b", "new"), ("a", "old")] {
            投影
                .处理通知(&json!({"method":"item/completed", "params":{
                    "threadId":线程, "turnId":轮次,
                    "item":{"type":"agentMessage", "id":"msg", "text":"不应出现"}
                }}))
                .unwrap();
        }
        assert!(投影.取出待发送消息().is_empty());
        assert_eq!(投影.输出文本(), "");
    }

    #[test]
    fn 超大输出被拒绝且不污染已有结果() {
        let mut 投影 = 目标投影::新建("a".into());
        let 消息 = |文本: String| {
            json!({"method":"item/completed", "params":{
                "threadId":"a", "turnId":"one", "item":{"type":"agentMessage", "id":"msg", "text":文本}
            }})
        };
        投影.处理通知(&消息("保留".to_owned())).unwrap();
        assert_eq!(
            投影.处理通知(&消息("x".repeat(消息字节上限))),
            Err(目标投影错误::消息记录超限)
        );
        assert_eq!(投影.输出文本(), "保留");
        assert_eq!(投影.取出待发送消息().len(), 1);
    }

    #[test]
    fn 路由隔离并回收多个目标() {
        let mut 路由 = 目标事件路由::default();
        路由.开始跟踪("a").unwrap();
        路由.开始跟踪("b").unwrap();
        assert!(matches!(路由.开始跟踪("a"), Err(目标投影错误::重复跟踪)));
        路由
            .处理通知(&轮次事件("turn/started", "a", "a1", "inProgress"))
            .unwrap();
        路由
            .处理通知(&轮次事件("turn/started", "b", "b1", "inProgress"))
            .unwrap();
        assert_eq!(路由.获取("a").unwrap().当前轮次(), Some("a1"));
        assert_eq!(路由.获取("b").unwrap().当前轮次(), Some("b1"));
        drop(路由.结束跟踪("a"));
        assert!(
            !路由
                .处理通知(&轮次事件("turn/started", "a", "a2", "inProgress"))
                .unwrap()
        );
        assert_eq!(路由.获取("b").unwrap().当前轮次(), Some("b1"));
        路由.开始跟踪("a").unwrap();
        assert_eq!(路由.获取("a").unwrap().当前轮次(), None);
    }

    #[tokio::test]
    #[ignore = "requires explicitly configured IKunCode test home and a real Goal request"]
    async fn 官方目标事件经过原生连接投影() {
        use crate::codex::app_server::{AppServerEvent, AppServerProcess};
        use crate::codex::connection::Codex连接;
        use crate::codex::thread::Codex会话;
        use std::time::Duration;

        let 程序 = std::env::var_os("TWINNY_TEST_CODEX").expect("test Codex binary");
        let 主目录 = std::env::var_os("TWINNY_TEST_LIVE_HOME").expect("configured IKunCode home");
        let 工作目录 = std::env::temp_dir();
        let mut 进程 =
            AppServerProcess::spawn(&程序, &工作目录, Some(std::path::Path::new(&主目录)))
                .await
                .unwrap();
        进程.initialize(99, json!({"clientInfo":{"name":"twinny-goal-smoke","version":"0.1.0"},"capabilities":{"experimentalApi":true}})).await.unwrap();
        let (连接, mut 事件) = Codex连接::启动(进程);
        let (会话, 设置) = Codex会话::新建(连接.clone(), json!({"cwd":工作目录.to_str().unwrap(),"model":"gpt-6.1-terra","modelProvider":"custom","approvalPolicy":"never","sandbox":"read-only"}).as_object().unwrap().clone()).await.unwrap();
        assert_eq!(设置["model"], "gpt-6.1-terra");
        assert_eq!(设置["modelProvider"], "custom");
        assert_eq!(设置["reasoningEffort"], "high");
        let 线程 = 会话.标识().to_owned();
        let 响应 = 会话.设置目标(json!({"objective":"Reply TWINNY_GOAL_OK and mark the goal complete using the available goal tool.","status":"active","origin":"user"}).as_object().unwrap().clone()).await.unwrap();
        let mut 投影 = 目标投影::新建(线程.clone());
        let 标记 = 投影.捕获回读标记();
        assert!(投影.应用回读(标记, 响应["goal"].clone()).unwrap());
        let 结果 = tokio::time::timeout(Duration::from_secs(90), async {
            let mut 文本 = String::new();
            let mut 完成轮次 = None;
            while let Some(事件) = 事件.recv().await {
                if let AppServerEvent::Notification(消息) = 事件 {
                    投影.处理通知(&消息).unwrap();
                    if 消息["params"]["threadId"] == 线程.as_str() {
                        if 消息["method"] == "item/agentMessage/delta" {
                            if let Some(片段) = 消息["params"]["delta"].as_str() {
                                文本.push_str(片段);
                            }
                        } else if 消息["method"] == "turn/completed" {
                            完成轮次 = 消息
                                .pointer("/params/turn/id")
                                .and_then(Value::as_str)
                                .map(str::to_owned);
                        }
                    }
                    if matches!(
                        投影.目标状态(),
                        Some("blocked" | "usageLimited" | "budgetLimited")
                    ) {
                        return (投影.目标状态().map(str::to_owned), 文本, 完成轮次);
                    }
                    if matches!(投影.已确认终态(), Some(("complete", _, Some("completed"))))
                        && 完成轮次.as_deref() == 投影.当前轮次()
                        && 完成轮次.is_some()
                    {
                        return (Some("complete".to_owned()), 文本, 完成轮次);
                    }
                }
            }
            (None, 文本, 完成轮次)
        })
        .await;
        let 消费者 = tokio::spawn(async move { while 事件.recv().await.is_some() {} });
        if let Some(轮次) = 投影.当前轮次()
            && !投影.已完成.contains_key(轮次)
        {
            let _ = tokio::time::timeout(Duration::from_secs(5), 会话.取消轮次(轮次)).await;
        }
        let 清除 =
            tokio::time::timeout(Duration::from_secs(5), 会话.清除目标(Default::default())).await;
        let 归档 = tokio::time::timeout(
            Duration::from_secs(5),
            连接.请求("thread/archive", json!({"threadId":线程})),
        )
        .await;
        let 关闭 = tokio::time::timeout(Duration::from_secs(10), 连接.关闭()).await;
        消费者.abort();
        assert!(
            matches!(清除, Ok(Ok(_))) && matches!(归档, Ok(Ok(_))) && matches!(关闭, Ok(Ok(_))),
            "Goal 验收测试清理失败"
        );
        let (状态, 文本, 轮次) = 结果.expect("Goal event stream timed out");
        assert_eq!(状态.as_deref(), Some("complete"));
        assert!(轮次.is_some());
        assert!(文本.contains("TWINNY_GOAL_OK"));
        assert!(投影.输出文本().contains("TWINNY_GOAL_OK"));
    }
}
