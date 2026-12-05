//! WIP：恢复状态写入使用跨进程租约；接入生产前须完成失权和恢复链路验收。

use super::goal_resume_lock::{目标租约, 锁范围, 锁错误};
use serde_json::Value;
use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum 状态错误 {
    #[error("无法读取恢复状态")]
    文件(#[from] io::Error),
    #[error("恢复状态 JSON 无效")]
    Json(#[from] serde_json::Error),
    #[error("恢复状态文件冲突")]
    文件冲突,
    #[error("恢复状态格式无效")]
    格式无效,
    #[error("线程存在需要人工处理的旧恢复记录")]
    旧记录,
    #[error("恢复状态锁失败")]
    锁(#[from] 锁错误),
}

static 临时文件编号: AtomicU64 = AtomicU64::new(0);

/// 与现有状态文件兼容的只读快照；它不能证明跨进程锁已持有。
pub struct 恢复状态 {
    文件: PathBuf,
    旧记录: Vec<String>,
    待恢复: BTreeMap<String, f64>,
}

impl 恢复状态 {
    pub fn 文件(&self) -> &Path {
        &self.文件
    }

    pub fn 标记(&self, 线程: &str) -> Result<Option<f64>, 状态错误> {
        if self.旧记录.iter().any(|记录| 记录 == 线程) {
            return Err(状态错误::旧记录);
        }
        Ok(self.待恢复.get(线程).copied())
    }
}

/// 原文件和 v2 同时存在时，仅原文件是旧字符串数组才允许选择 v2。
pub fn 读取状态(目录: &Path) -> Result<恢复状态, 状态错误> {
    let 原文件 = 目录.join("twinny-pending-goal-resumes.json");
    let 新文件 = 目录.join("twinny-pending-goal-resumes.json.v2");
    let 原值 = 读取文件(&原文件)?;
    let 新值 = 读取文件(&新文件)?;
    let 旧数组 = 原值
        .as_ref()
        .and_then(Value::as_array)
        .filter(|数组| 数组.iter().all(Value::is_string));
    let 旧记录 = 旧数组
        .map(|数组| {
            数组
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default();
    if 旧数组.is_none() && 原值.is_some() && 新值.is_some() {
        return Err(状态错误::文件冲突);
    }
    let (文件, 值) = if 旧数组.is_some() || 新值.is_some() {
        (新文件, 新值)
    } else {
        (原文件, 原值)
    };
    let mut 待恢复 = BTreeMap::new();
    if let Some(值) = 值 {
        let 对象 = 值.as_object().ok_or(状态错误::格式无效)?;
        for (线程, 值) in 对象 {
            let 时间 = 值
                .as_f64()
                .filter(|值| 值.is_finite())
                .ok_or(状态错误::格式无效)?;
            待恢复.insert(线程.clone(), 时间);
        }
    }
    Ok(恢复状态 {
        文件,
        旧记录,
        待恢复,
    })
}

/// 使用与旧进程共享的状态锁进行读改写；旧数组和冲突文件保持不变。
pub async fn 更新标记(
    目录: &Path, 线程: &str, 标记: Option<f64>
) -> Result<(), 状态错误> {
    if 线程.is_empty() || 标记.is_some_and(|值| !值.is_finite()) {
        return Err(状态错误::格式无效);
    }
    let 锁 = {
        let mut 次数 = 0;
        loop {
            match 目标租约::获取(目录, 锁范围::状态, "") {
                Ok(锁) => break 锁,
                Err(锁错误::忙碌) if 次数 < 100 => {
                    次数 += 1;
                    tokio::time::sleep(Duration::from_millis((20 * 次数).min(100))).await;
                }
                Err(错误) => return Err(错误.into()),
            }
        }
    };
    锁.检查()?;
    let mut 状态 = 读取状态(目录)?;
    状态.标记(线程)?;
    let 原值 = 状态.待恢复.get(线程).copied();
    if 原值 == 标记 {
        return Ok(());
    }
    match 标记 {
        Some(值) => {
            状态.待恢复.insert(线程.to_owned(), 值);
        }
        None => {
            状态.待恢复.remove(线程);
        }
    }
    let 内容 = serde_json::to_vec(&状态.待恢复)?;
    let mut 已创建 = None;
    for _ in 0..100 {
        let 临时 = 状态.文件.with_file_name(format!(
            "{}.{}.{}.tmp",
            状态
                .文件
                .file_name()
                .ok_or(状态错误::格式无效)?
                .to_string_lossy(),
            std::process::id(),
            临时文件编号.fetch_add(1, Ordering::Relaxed)
        ));
        let mut 选项 = fs::OpenOptions::new();
        选项.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            选项.mode(0o600);
        }
        match 选项.open(&临时) {
            Ok(文件) => {
                已创建 = Some((临时, 文件));
                break;
            }
            Err(错误) if 错误.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(错误) => return Err(错误.into()),
        }
    }
    let (临时, mut 文件) = 已创建.ok_or_else(|| {
        io::Error::new(io::ErrorKind::AlreadyExists, "无法创建唯一恢复状态临时文件")
    })?;
    let 结果 = (|| -> Result<(), 状态错误> {
        文件.write_all(&内容)?;
        文件.sync_all()?;
        drop(文件);
        锁.检查()?;
        fs::rename(&临时, &状态.文件)?;
        Ok(())
    })();
    if 结果.is_err() {
        let _ = fs::remove_file(&临时);
    }
    结果
}

fn 读取文件(文件: &Path) -> Result<Option<Value>, 状态错误> {
    match fs::read(文件) {
        Ok(字节) => Ok(Some(serde_json::from_slice(&字节)?)),
        Err(错误) if 错误.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(错误) => Err(错误.into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    static 编号: AtomicU64 = AtomicU64::new(0);
    struct 临时目录(PathBuf);
    impl 临时目录 {
        fn 新建() -> Self {
            let 路径 = std::env::temp_dir().join(format!(
                "twinny-goal-store-{}-{}",
                std::process::id(),
                编号.fetch_add(1, Ordering::Relaxed)
            ));
            fs::create_dir(&路径).unwrap();
            Self(路径)
        }
        fn 写(&self, 文件: &str, 内容: &str) {
            fs::write(self.0.join(文件), 内容).unwrap();
        }
    }
    impl Drop for 临时目录 {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn 空状态与正常状态() {
        let 目录 = 临时目录::新建();
        let 状态 = 读取状态(&目录.0).unwrap();
        assert!(状态.文件().ends_with("twinny-pending-goal-resumes.json"));
        assert_eq!(状态.标记("t").unwrap(), None);
        目录.写("twinny-pending-goal-resumes.json", r#"{"t":42,"other":-1}"#);
        let 状态 = 读取状态(&目录.0).unwrap();
        assert_eq!(状态.标记("t").unwrap(), Some(42.0));
        assert_eq!(状态.标记("other").unwrap(), Some(-1.0));
    }

    #[test]
    fn 旧数组保留且阻止对应线程() {
        let 目录 = 临时目录::新建();
        let 原文 = r#"["legacy"]"#;
        目录.写("twinny-pending-goal-resumes.json", 原文);
        目录.写(
            "twinny-pending-goal-resumes.json.v2",
            r#"{"other":7,"legacy":9}"#,
        );
        let 状态 = 读取状态(&目录.0).unwrap();
        assert!(状态.文件().ends_with("twinny-pending-goal-resumes.json.v2"));
        assert!(matches!(状态.标记("legacy"), Err(状态错误::旧记录)));
        assert_eq!(状态.标记("other").unwrap(), Some(7.0));
        assert_eq!(
            fs::read_to_string(目录.0.join("twinny-pending-goal-resumes.json")).unwrap(),
            原文
        );
    }

    #[test]
    fn 冲突或损坏时拒绝读取且保留文件() {
        let 目录 = 临时目录::新建();
        let 文件 = "twinny-pending-goal-resumes.json";
        目录.写(文件, r#"{"a":1}"#);
        目录.写("twinny-pending-goal-resumes.json.v2", "{}");
        assert!(matches!(读取状态(&目录.0), Err(状态错误::文件冲突)));
        fs::remove_file(目录.0.join("twinny-pending-goal-resumes.json.v2")).unwrap();
        for 内容 in ["[1]", "null", r#"{"a":"1"}"#, "{"] {
            目录.写(文件, 内容);
            assert!(读取状态(&目录.0).is_err());
            assert_eq!(fs::read_to_string(目录.0.join(文件)).unwrap(), 内容);
        }
    }

    #[tokio::test]
    async fn 并发更新不丢失其他线程且清除持久生效() {
        let 目录 = 临时目录::新建();
        let (一, 二) = tokio::join!(
            更新标记(&目录.0, "a", Some(12.0)),
            更新标记(&目录.0, "b", Some(34.0))
        );
        一.unwrap();
        二.unwrap();
        let 状态 = 读取状态(&目录.0).unwrap();
        assert_eq!(状态.标记("a").unwrap(), Some(12.0));
        assert_eq!(状态.标记("b").unwrap(), Some(34.0));
        更新标记(&目录.0, "a", None).await.unwrap();
        let 状态 = 读取状态(&目录.0).unwrap();
        assert_eq!(状态.标记("a").unwrap(), None);
        assert_eq!(状态.标记("b").unwrap(), Some(34.0));
    }

    #[tokio::test]
    async fn 写入保留旧数组并拒绝修改旧记录和冲突文件() {
        let 目录 = 临时目录::新建();
        let 旧文件 = "twinny-pending-goal-resumes.json";
        let 原文 = r#"["legacy"]"#;
        目录.写(旧文件, 原文);
        更新标记(&目录.0, "new", Some(7.0)).await.unwrap();
        assert_eq!(fs::read_to_string(目录.0.join(旧文件)).unwrap(), 原文);
        assert!(matches!(
            更新标记(&目录.0, "legacy", None).await,
            Err(状态错误::旧记录)
        ));
        assert_eq!(读取状态(&目录.0).unwrap().标记("new").unwrap(), Some(7.0));
        目录.写(旧文件, "{}");
        assert!(matches!(
            更新标记(&目录.0, "new", None).await,
            Err(状态错误::文件冲突)
        ));
        assert_eq!(fs::read_to_string(目录.0.join(旧文件)).unwrap(), "{}");
    }
}
