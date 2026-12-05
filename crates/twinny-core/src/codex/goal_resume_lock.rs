//! WIP：与旧进程互斥的目录租约；接入生产前须验证失权及恢复调用链。

use sha2::{Digest, Sha256};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use thiserror::Error;
use tokio::sync::watch;
use tokio::task::JoinHandle;

const 过期毫秒: i64 = 10_000;
const 刷新间隔: Duration = Duration::from_secs(5);

#[derive(Debug, Error)]
pub enum 锁错误 {
    #[error("Goal 锁已被持有")]
    忙碌,
    #[error("Goal 锁已失权")]
    失权,
    #[error("Goal 锁文件操作失败")]
    文件(#[from] io::Error),
}

#[derive(Clone, Copy)]
pub enum 锁范围 {
    运行,
    恢复,
    状态,
}

struct 锁状态 {
    目录: PathBuf,
    毫秒: i64,
    秒精度: bool,
    有效: bool,
}

pub struct 目标租约 {
    状态: Arc<Mutex<锁状态>>,
    刷新: JoinHandle<()>,
    失权: watch::Sender<bool>,
}

fn 毫秒(时间: SystemTime) -> io::Result<i64> {
    let 时长 = 时间.duration_since(UNIX_EPOCH).map_err(io::Error::other)?;
    i64::try_from(时长.as_millis()).map_err(io::Error::other)
}

fn 修改时间(目录: &Path) -> io::Result<i64> {
    毫秒(fs::metadata(目录)?.modified()?)
}

fn 设定时间(目录: &Path, 毫秒数: i64) -> io::Result<()> {
    let 时间 = UNIX_EPOCH + Duration::from_millis(u64::try_from(毫秒数).map_err(io::Error::other)?);
    fs::set_times(目录, fs::FileTimes::new().set_modified(时间))
}

fn 锁目录(根: &Path, 范围: 锁范围, 线程: &str) -> PathBuf {
    let 名称 = match 范围 {
        锁范围::状态 => "twinny-goal-resume-state.locktarget.lock".to_owned(),
        范围 => {
            let 范围 = match 范围 {
                锁范围::运行 => "running",
                锁范围::恢复 => "resume",
                锁范围::状态 => unreachable!(),
            };
            format!(
                "twinny-goal-{范围}-{:x}.locktarget.lock",
                Sha256::digest(线程.as_bytes())
            )
        }
    };
    根.join(名称)
}

impl 目标租约 {
    /// 与 proper-lockfile 使用相同的目录名、10 秒失效和 5 秒心跳。
    pub fn 获取(根: &Path, 范围: 锁范围, 线程: &str) -> Result<Self, 锁错误> {
        tokio::runtime::Handle::try_current()
            .map_err(|_| io::Error::other("Goal 锁需要 Tokio 运行时"))?;
        if !matches!(范围, 锁范围::状态) && 线程.is_empty() {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "线程不能为空").into());
        }
        fs::create_dir_all(根)?;
        let 目录 = 锁目录(根, 范围, 线程);
        match fs::create_dir(&目录) {
            Ok(()) => (),
            Err(错误) if 错误.kind() == io::ErrorKind::AlreadyExists => {
                let 旧时间 = 修改时间(&目录)?;
                if 旧时间 >= 毫秒(SystemTime::now())? - 过期毫秒 {
                    return Err(锁错误::忙碌);
                }
                // 与 proper-lockfile 相同：仅空目录可回收，随后重新竞争 mkdir。
                fs::remove_dir(&目录)?;
                fs::create_dir(&目录).map_err(|错误| {
                    if 错误.kind() == io::ErrorKind::AlreadyExists {
                        锁错误::忙碌
                    } else {
                        锁错误::文件(错误)
                    }
                })?;
            }
            Err(错误) => return Err(错误.into()),
        }
        let 初始化 = (|| -> io::Result<(i64, bool)> {
            let 当前 = 毫秒(SystemTime::now())?;
            let 探测 = (当前.div_euclid(1000) + 1) * 1000 + 5;
            设定时间(&目录, 探测)?;
            let 实际 = 修改时间(&目录)?;
            Ok((实际, 实际 % 1000 == 0))
        })();
        let (时间, 秒精度) = match 初始化 {
            Ok(值) => 值,
            Err(错误) => {
                let _ = fs::remove_dir(&目录);
                return Err(错误.into());
            }
        };
        let 状态 = Arc::new(Mutex::new(锁状态 {
            目录,
            毫秒: 时间,
            秒精度,
            有效: true,
        }));
        let 后台状态 = 状态.clone();
        let (失权, _) = watch::channel(false);
        let 后台通知 = 失权.clone();
        let 刷新 = tokio::spawn(async move {
            loop {
                tokio::time::sleep(刷新间隔).await;
                let Ok(mut 状态) = 后台状态.lock() else {
                    break;
                };
                if !状态.有效 {
                    break;
                }
                if 刷新锁(&mut 状态).is_err() {
                    状态.有效 = false;
                    后台通知.send_replace(true);
                    break;
                }
            }
        });
        Ok(Self {
            状态, 刷新, 失权
        })
    }

    /// 每次依赖租约执行外部操作前均需确认；失权后不得继续恢复。
    pub fn 检查(&self) -> Result<(), 锁错误> {
        let mut 状态 = self.状态.lock().map_err(|_| 锁错误::失权)?;
        if !状态.有效
            || 修改时间(&状态.目录).ok() != Some(状态.毫秒)
            || 毫秒(SystemTime::now()).map_or(true, |现在| 现在 - 状态.毫秒 > 过期毫秒)
        {
            状态.有效 = false;
            self.失权.send_replace(true);
            return Err(锁错误::失权);
        }
        Ok(())
    }

    /// 在等待远端请求期间订阅失权；后台心跳最多每五秒检查一次。
    pub fn 订阅失权(&self) -> watch::Receiver<bool> {
        self.失权.subscribe()
    }
}

fn 刷新锁(状态: &mut 锁状态) -> Result<(), 锁错误> {
    if 修改时间(&状态.目录)? != 状态.毫秒 {
        return Err(锁错误::失权);
    }
    let 当前 = 毫秒(SystemTime::now())?;
    if 当前 - 状态.毫秒 > 过期毫秒 {
        return Err(锁错误::失权);
    }
    let 时间 = if 状态.秒精度 {
        ((当前 + 999) / 1000) * 1000
    } else {
        当前
    };
    设定时间(&状态.目录, 时间)?;
    状态.毫秒 = 修改时间(&状态.目录)?;
    Ok(())
}

impl Drop for 目标租约 {
    fn drop(&mut self) {
        self.刷新.abort();
        if let Ok(mut 状态) = self.状态.lock() {
            if 状态.有效
                && 修改时间(&状态.目录).ok() == Some(状态.毫秒)
                && 毫秒(SystemTime::now()).is_ok_and(|现在| 现在 - 状态.毫秒 <= 过期毫秒)
            {
                let _ = fs::remove_dir(&状态.目录);
            }
            状态.有效 = false;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    static 序号: AtomicU64 = AtomicU64::new(0);
    struct 测试目录(PathBuf);
    impl 测试目录 {
        fn 新建() -> Self {
            let 路径 = std::env::temp_dir().join(format!(
                "twinny-goal-lock-{}-{}",
                std::process::id(),
                序号.fetch_add(1, Ordering::Relaxed)
            ));
            fs::create_dir(&路径).unwrap();
            Self(路径)
        }
    }
    impl Drop for 测试目录 {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[tokio::test]
    async fn 锁按线程和范围隔离并释放() {
        let 目录 = 测试目录::新建();
        let 锁 = 目标租约::获取(&目录.0, 锁范围::恢复, "a").unwrap();
        assert!(matches!(
            目标租约::获取(&目录.0, 锁范围::恢复, "a"),
            Err(锁错误::忙碌)
        ));
        let 另一线程 = 目标租约::获取(&目录.0, 锁范围::恢复, "b").unwrap();
        let 另一范围 = 目标租约::获取(&目录.0, 锁范围::运行, "a").unwrap();
        锁.检查().unwrap();
        drop(锁);
        let 新锁 = 目标租约::获取(&目录.0, 锁范围::恢复, "a").unwrap();
        drop((另一线程, 另一范围, 新锁));
    }

    #[tokio::test]
    async fn 失权后不得删除替换锁() {
        let 目录 = 测试目录::新建();
        let 锁 = 目标租约::获取(&目录.0, 锁范围::恢复, "a").unwrap();
        let mut 通知 = 锁.订阅失权();
        let 路径 = 锁目录(&目录.0, 锁范围::恢复, "a");
        let 原时间 = 修改时间(&路径).unwrap();
        fs::remove_dir(&路径).unwrap();
        fs::create_dir(&路径).unwrap();
        设定时间(&路径, 原时间 + 2_000).unwrap();
        assert!(matches!(锁.检查(), Err(锁错误::失权)));
        通知.changed().await.unwrap();
        assert!(*通知.borrow());
        drop(锁);
        assert!(路径.is_dir());
    }

    #[tokio::test]
    async fn 空过期目录可重新竞争() {
        let 目录 = 测试目录::新建();
        let 路径 = 锁目录(&目录.0, 锁范围::恢复, "a");
        fs::create_dir(&路径).unwrap();
        设定时间(&路径, 毫秒(SystemTime::now()).unwrap() - 20_000).unwrap();
        let 锁 = 目标租约::获取(&目录.0, 锁范围::恢复, "a").unwrap();
        锁.检查().unwrap();
    }

    #[tokio::test]
    #[ignore = "需要已安装 Node 和 proper-lockfile；仅用于与旧版本跨进程互斥验收"]
    async fn 与旧进程互斥且心跳跨越过期时间() {
        use std::io::{BufRead, BufReader, Write};
        use std::process::{Command, Stdio};
        let 目录 = 测试目录::新建();
        let 仓库 = Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap()
            .parent()
            .unwrap();
        let 锁路径 = 锁目录(&目录.0, 锁范围::恢复, "a");
        let 目标 = 锁路径.to_str().unwrap().strip_suffix(".lock").unwrap();
        let 锁 = 目标租约::获取(&目录.0, 锁范围::恢复, "a").unwrap();
        tokio::time::sleep(Duration::from_secs(12)).await;
        锁.检查().unwrap();
        let 结果 = Command::new("node").current_dir(仓库).args([
            "-e", "require('proper-lockfile').lock(process.argv[1],{realpath:false}).then(r=>r().then(()=>process.exit(2))).catch(e=>process.exit(e.code==='ELOCKED'?0:3))", 目标
        ]).status().unwrap();
        assert!(结果.success());
        drop(锁);
        let mut 子进程 = Command::new("node").current_dir(仓库).args([
            "-e", "require('proper-lockfile').lock(process.argv[1],{realpath:false}).then(r=>{console.log('ready');process.stdin.once('data',()=>r().then(()=>process.exit(0)))})", 目标
        ]).stdin(Stdio::piped()).stdout(Stdio::piped()).spawn().unwrap();
        let mut 输出 = BufReader::new(子进程.stdout.take().unwrap());
        let mut 行 = String::new();
        输出.read_line(&mut 行).unwrap();
        assert_eq!(行.trim(), "ready");
        assert!(matches!(
            目标租约::获取(&目录.0, 锁范围::恢复, "a"),
            Err(锁错误::忙碌)
        ));
        子进程.stdin.as_mut().unwrap().write_all(b"stop\n").unwrap();
        assert!(子进程.wait().unwrap().success());
    }
}
