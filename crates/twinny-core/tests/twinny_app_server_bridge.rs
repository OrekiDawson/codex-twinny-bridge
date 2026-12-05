use std::io::{BufRead, BufReader, Write};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::{Value, json};

static 夹具编号: AtomicU64 = AtomicU64::new(0);

// 独立可执行夹具使用真实管道，不依赖模型、认证或网络。
const 夹具: &str = r##"
use std::io::{self, BufRead, Write};
fn request_id(line: &str) -> &str {
 line.split("\"id\":").nth(1).unwrap().split(|c: char| !c.is_ascii_digit()).next().unwrap()
}
fn main() {
 let input = io::stdin();
 let mut out = io::stdout().lock();
 let mut pending_recovery: Option<String> = None;
 for line in input.lock().lines() {
  let line = line.unwrap();
  if line.contains("initialize\"") {
   if line.contains("fail-init") {
    writeln!(out, "{{\"id\":{},\"error\":{{\"code\":-32000,\"message\":\"init failed\"}}}}", request_id(&line)).unwrap();
   } else {
    writeln!(out, "{{\"id\":{},\"result\":{{\"ready\":true}}}}", request_id(&line)).unwrap();
   }
  } else if line.contains("initialized\"") {
   writeln!(out, "{{\"method\":\"turn/started\",\"params\":{{\"threadId\":\"t\",\"turn\":{{\"id\":\"u\"}}}}}}").unwrap();
   writeln!(out, "{{\"method\":\"test/pid\",\"params\":{{\"pid\":{}}}}}", std::process::id()).unwrap();
  } else if line.contains("test/first") {
   for n in 0..32 { writeln!(out, "{{\"method\":\"thread/tokenUsage/updated\",\"params\":{{\"threadId\":\"t\",\"turnId\":\"u\",\"n\":{n}}}}}").unwrap(); }
   writeln!(out, "{{\"id\":{},\"result\":{{\"first\":true}}}}", request_id(&line)).unwrap();
  } else if line.contains("test/stderr") {
   eprintln!("fixture stderr");
   writeln!(out, "{{\"id\":{},\"result\":\"stderr-written\"}}", request_id(&line)).unwrap();
  } else if line.contains("test/environment") {
   let home = std::env::var("CODEX_HOME").unwrap_or_default();
   let args: Vec<_> = std::env::args().collect();
   let hook = args.iter().any(|arg| arg.contains("test-hook-command"));
   writeln!(out, "{{\"method\":\"test/environment\",\"params\":{{\"inherited\":{},\"explicit\":{},\"hook\":{}}}}}", home == "inherited-home", std::path::Path::new(&home).ends_with("explicit-home"), hook).unwrap();
  } else if line.contains("test/flood") {
   let payload = "x".repeat(4096);
   for n in 0..2048 { writeln!(out, "{{\"method\":\"test/flood\",\"params\":{{\"n\":{n},\"payload\":\"{payload}\"}}}}").unwrap(); }
  } else if line.contains("test/retry-errors") {
   for turn in ["old", "current"] {
    writeln!(out, "{{\"method\":\"turn/started\",\"params\":{{\"threadId\":\"t\",\"turn\":{{\"id\":\"{turn}\",\"status\":\"inProgress\"}}}}}}").unwrap();
   }
   for (thread, turn, marker) in [("other", "current", "other-thread"), ("t", "old", "old-turn"), ("t", "current", "accepted")] {
    writeln!(out, "{{\"method\":\"error\",\"params\":{{\"threadId\":\"{thread}\",\"turnId\":\"{turn}\",\"willRetry\":true,\"error\":{{\"message\":\"{marker}\",\"codexErrorInfo\":{{\"kind\":\"network\"}}}},\"extra\":{{\"attempt\":2}}}}}}").unwrap();
   }
   writeln!(out, "{{\"method\":\"thread/goal/cleared\",\"params\":{{\"threadId\":\"t\"}}}}").unwrap();
  } else if line.contains("test/scenario") {
   writeln!(out, "{{\"method\":\"turn/started\",\"params\":{{\"threadId\":\"t\",\"turn\":{{\"id\":\"scenario-turn\",\"status\":\"inProgress\"}}}}}}").unwrap();
   if line.contains("cleared") {
    writeln!(out, "{{\"method\":\"thread/goal/cleared\",\"params\":{{\"threadId\":\"t\"}}}}").unwrap();
   } else if line.contains("upstream-error") {
    writeln!(out, "{{\"method\":\"error\",\"params\":{{\"threadId\":\"t\",\"turnId\":\"scenario-turn\",\"willRetry\":false,\"error\":{{\"message\":\"boom\"}}}}}}").unwrap();
   } else {
    let status = if line.contains("blocked") { "blocked" } else { "paused" };
    let turn_status = if line.contains("completed") { "completed" } else if line.contains("interrupted") { "interrupted" } else { "failed" };
    writeln!(out, "{{\"method\":\"thread/goal/updated\",\"params\":{{\"threadId\":\"t\",\"turnId\":\"scenario-turn\",\"goal\":{{\"threadId\":\"t\",\"status\":\"{status}\"}}}}}}").unwrap();
    writeln!(out, "{{\"method\":\"turn/completed\",\"params\":{{\"threadId\":\"t\",\"turn\":{{\"id\":\"scenario-turn\",\"status\":\"{turn_status}\",\"items\":[]}}}}}}").unwrap();
   }
  } else if line.contains("thread/goal/get") {
   let id = request_id(&line);
   if line.contains("recover-thread") {
    pending_recovery = Some(id.to_owned());
    writeln!(out, "{{\"method\":\"turn/started\",\"params\":{{\"threadId\":\"recover-thread\",\"turn\":{{\"id\":\"recovery-turn\",\"status\":\"inProgress\"}}}}}}").unwrap();
    writeln!(out, "{{\"id\":\"recover-approval\",\"method\":\"item/commandExecution/requestApproval\",\"params\":{{\"threadId\":\"recover-thread\"}}}}").unwrap();
   } else if line.contains("lease-thread") {
    pending_recovery = Some(id.to_owned());
    writeln!(out, "{{\"method\":\"test/recovery-pending\"}}").unwrap();
   } else if line.contains("missing-thread") {
    writeln!(out, "{{\"id\":{id},\"result\":{{\"goal\":null}}}}").unwrap();
   } else if line.contains("rejected-thread") {
    writeln!(out, "{{\"id\":{id},\"error\":{{\"code\":-32000,\"message\":\"test-secret-token\"}}}}").unwrap();
   } else {
    writeln!(out, "{{\"id\":{id},\"result\":{{\"goal\":{{\"threadId\":\"t\",\"status\":\"active\"}}}}}}").unwrap();
    writeln!(out, "{{\"id\":\"goal-approval\",\"method\":\"item/commandExecution/requestApproval\",\"params\":{{\"threadId\":\"t\"}}}}").unwrap();
   }
  } else if line.contains("thread/goal/set") {
   if line.contains("recover-thread") {
    let status = if line.contains("paused") { "paused" } else { "active" };
    writeln!(out, "{{\"id\":{},\"result\":{{\"goal\":{{\"threadId\":\"recover-thread\",\"status\":\"{status}\"}}}}}}", request_id(&line)).unwrap();
   } else {
    if !line.contains("my objective") || !line.contains("\"status\":\"active\"") { std::process::exit(8); }
    writeln!(out, "{{\"id\":{},\"result\":{{\"goal\":{{\"threadId\":\"s\",\"status\":\"blocked\"}}}}}}", request_id(&line)).unwrap();
   }
  } else if line.contains("recover-approval") && line.contains("accept") {
   let id = pending_recovery.take().unwrap();
   writeln!(out, "{{\"id\":{id},\"result\":{{\"goal\":{{\"threadId\":\"recover-thread\",\"status\":\"paused\"}}}}}}").unwrap();
  } else if line.contains("test/release-recovery") {
   let id = pending_recovery.take().unwrap();
   writeln!(out, "{{\"id\":{id},\"result\":{{\"goal\":{{\"threadId\":\"lease-thread\",\"status\":\"paused\"}}}}}}").unwrap();
   writeln!(out, "{{\"method\":\"test/recovery-released\"}}").unwrap();
  } else if line.contains("goal-approval") && line.contains("accept") {
   writeln!(out, "{{\"method\":\"turn/started\",\"params\":{{\"threadId\":\"t\",\"turn\":{{\"id\":\"goal-turn\",\"status\":\"inProgress\"}}}}}}").unwrap();
   writeln!(out, "{{\"method\":\"thread/goal/updated\",\"params\":{{\"threadId\":\"t\",\"turnId\":\"goal-turn\",\"goal\":{{\"threadId\":\"t\",\"status\":\"complete\"}}}}}}").unwrap();
   writeln!(out, "{{\"method\":\"turn/completed\",\"params\":{{\"threadId\":\"t\",\"turn\":{{\"id\":\"goal-turn\",\"status\":\"completed\",\"items\":[]}}}}}}").unwrap();
  } else if line.contains("test/second") {
   writeln!(out, "{{\"id\":3,\"error\":{{\"code\":-32000,\"message\":\"original\",\"data\":{{\"x\":1}}}}}}").unwrap();
   writeln!(out, "{{\"id\":\"approval-7\",\"method\":\"item/commandExecution/requestApproval\",\"params\":{{\"threadId\":\"t\",\"turnId\":\"u\"}}}}").unwrap();
  } else if line.contains("approval-7") && line.contains("accept") {
   writeln!(out, "{{\"method\":\"test/approval-received\"}}").unwrap();
  } else if line.contains("test/exit") {
   writeln!(out, "{{\"id\":{},\"result\":\"before-exit\"}}", request_id(&line)).unwrap();
   out.flush().unwrap();
   std::process::exit(7);
  }
  out.flush().unwrap();
 }
}
"##;

struct 桥接 {
    child: Child,
    input: ChildStdin,
    lines: mpsc::Receiver<Value>,
}
impl Drop for 桥接 {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}
impl 桥接 {
    fn send(&mut self, v: Value) {
        writeln!(self.input, "{v}").unwrap();
        self.input.flush().unwrap();
    }
    fn next(&self) -> Value {
        self.lines
            .recv_timeout(Duration::from_secs(15))
            .expect("bridge output timed out")
    }
}

fn 启动() -> (桥接, std::path::PathBuf) {
    启动配置(false, Duration::ZERO)
}

fn 启动配置(显式配置: bool, 读取延迟: Duration) -> (桥接, std::path::PathBuf) {
    let dir = std::env::temp_dir().join(format!(
        "twinny-bridge-test-{}-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos(),
        夹具编号.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir(&dir).unwrap();
    let source = dir.join("fixture.rs");
    let exe = dir.join(format!("fixture{}", std::env::consts::EXE_SUFFIX));
    std::fs::write(&source, 夹具).unwrap();
    assert!(
        Command::new("rustc")
            .arg(&source)
            .arg("-o")
            .arg(&exe)
            .status()
            .unwrap()
            .success()
    );
    let mut command = Command::new(env!("CARGO_BIN_EXE_twinny-app-server-bridge"));
    command
        .args([
            "--codex",
            exe.to_str().unwrap(),
            "--cwd",
            dir.to_str().unwrap(),
        ])
        .env("CODEX_HOME", "inherited-home");
    if 显式配置 {
        command.args([
            "--codex-home",
            "explicit-home",
            "--bash-hook",
            "test-hook-command",
        ]);
    }
    let mut child = command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let input = child.stdin.take().unwrap();
    let stdout = child.stdout.take().unwrap();
    let (tx, lines) = mpsc::channel();
    std::thread::spawn(move || {
        std::thread::sleep(读取延迟);
        for line in BufReader::new(stdout).lines() {
            let Ok(line) = line else { break };
            if let Ok(value) = serde_json::from_str(&line)
                && tx.send(value).is_err()
            {
                break;
            }
        }
    });
    (
        桥接 {
            child,
            input,
            lines,
        },
        dir,
    )
}

#[test]
fn 子进程继承或显式覆盖环境并接收_hook() {
    for 显式配置 in [false, true] {
        let (mut 桥, dir) = 启动配置(显式配置, Duration::ZERO);
        桥.send(json!({"type":"send","message":{"id":10,"method":"test/environment"}}));
        let params = 桥.next()["message"]["params"].clone();
        assert_eq!(params["inherited"], !显式配置);
        assert_eq!(params["explicit"], 显式配置);
        assert_eq!(params["hook"], 显式配置);
        桥.send(json!({"type":"close"}));
        assert!(桥.child.wait().unwrap().success());
        drop(桥);
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[test]
fn 握手多路请求审批与顺序() {
    let (mut 桥, dir) = 启动();
    桥.send(json!({"type":"send","message":{"id":1,"method":"initialize","params":{}}}));
    assert_eq!(
        桥.next()["message"],
        json!({"id":1,"result":{"ready":true}})
    );
    桥.send(json!({"type":"send","message":{"method":"initialized"}}));
    assert_eq!(桥.next()["message"]["params"]["turn"]["id"], "u");
    let pid = 桥.next()["message"]["params"]["pid"].as_u64().unwrap();
    桥.send(json!({"type":"send","message":{"id":2,"method":"test/first"}}));
    桥.send(json!({"type":"send","message":{"id":3,"method":"test/second"}}));
    for n in 0..32 {
        let 消息 = 桥.next();
        assert_eq!(消息["message"]["params"]["n"], n);
    }
    assert_eq!(
        桥.next()["message"],
        json!({"id":2,"result":{"first":true}})
    );
    assert_eq!(
        桥.next()["message"]["error"],
        json!({"code":-32000,"message":"original","data":{"x":1}})
    );
    let 审批 = 桥.next();
    assert_eq!(审批["message"]["id"], "approval-7");
    assert_eq!(审批["message"]["params"]["turnId"], "u");
    桥.send(json!({"type":"send","message":{"id":"approval-7","result":{"decision":"accept"}}}));
    assert_eq!(桥.next()["message"]["method"], "test/approval-received");
    桥.send(json!({"type":"close"}));
    assert!(桥.child.wait().unwrap().success());
    #[cfg(windows)]
    {
        let output = Command::new("tasklist")
            .args(["/FI", &format!("PID eq {pid}"), "/FO", "CSV", "/NH"])
            .output()
            .unwrap();
        assert!(!String::from_utf8_lossy(&output.stdout).contains("fixture.exe"));
    }
    #[cfg(unix)]
    assert!(
        !Command::new("kill")
            .args(["-0", &pid.to_string()])
            .status()
            .unwrap()
            .success()
    );
    drop(桥);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn 单连接握手后追踪目标并透传审批() {
    let (mut 桥, dir) = 启动();
    桥.send(json!({"type":"goal/start","operationId":"early","threadId":"t","action":{"type":"get"},"requestTimeoutMs":10000,"completionTimeoutMs":10000}));
    assert_eq!(桥.next()["type"], "goal/rejected");
    桥.send(
        json!({"type":"send","message":{"id":"init-client","method":"initialize","params":{}}}),
    );
    assert_eq!(
        桥.next()["message"],
        json!({"id":"init-client","result":{"ready":true}})
    );
    桥.send(json!({"type":"send","message":{"method":"initialized"}}));
    assert_eq!(桥.next()["message"]["method"], "turn/started");
    let pid = 桥.next()["message"]["params"]["pid"].as_u64().unwrap();
    桥.send(json!({"type":"goal/start","operationId":"op","threadId":"t","action":{"type":"get"},"requestTimeoutMs":10000,"completionTimeoutMs":0}));
    let mut 开始 = false;
    let mut 审批 = false;
    let mut 完成 = false;
    let mut 普通响应 = false;
    let mut 通知数 = 0;
    let mut 停止拒绝 = false;
    let mut 已见轮次开始 = false;
    let mut 已见目标通知 = false;
    let mut 已见轮次完成 = false;
    let mut 已见派生轮次 = false;
    while !开始 || !审批 || !完成 || !普通响应 || !停止拒绝 {
        let 事件 = 桥.next();
        match 事件["type"].as_str() {
            Some("goal/started") => {
                assert_eq!(事件["operationId"], "op");
                assert_eq!(事件["threadId"], "t");
                开始 = true;
                std::thread::sleep(Duration::from_millis(250));
                桥.send(json!({"type":"goal/stop","operationId":"wrong","threadId":"t"}));
                桥.send(json!({"type":"send","message":{"id":2,"method":"test/first"}}));
            }
            Some("goal/rejected") if 事件["operationId"] == "wrong" => {
                停止拒绝 = true;
            }
            Some("upstream") if 事件["message"]["method"] == "thread/tokenUsage/updated" => {
                assert_eq!(事件["message"]["params"]["n"], 通知数);
                通知数 += 1;
            }
            Some("upstream")
                if 事件["message"]["method"] == "turn/started"
                    && 事件["message"]["params"]["turn"]["id"] == "goal-turn" =>
            {
                已见轮次开始 = true;
            }
            Some("upstream") if 事件["message"]["method"] == "thread/goal/updated" => {
                已见目标通知 = true;
            }
            Some("upstream") if 事件["message"]["method"] == "turn/completed" => {
                已见轮次完成 = true;
            }
            Some("goal/event") if 事件["event"]["type"] == "turnStarted" => {
                assert!(已见轮次开始, "原始轮次开始必须先于派生事件");
                assert_eq!(事件["event"]["turnId"], "goal-turn");
                已见派生轮次 = true;
            }
            Some("goal/event")
                if 事件["event"]["type"] == "changed"
                    && 事件["event"]["goal"]["status"] == "complete" =>
            {
                assert!(已见目标通知, "原始目标通知必须先于派生事件");
            }
            Some("upstream") if 事件["message"]["id"] == 2 => {
                assert_eq!(通知数, 32);
                assert_eq!(事件["message"]["result"], json!({"first":true}));
                普通响应 = true;
            }
            Some("upstream") if 事件["message"]["id"] == "goal-approval" => {
                assert!(!审批, "审批请求不得重复交付");
                桥.send(json!({"type":"send","message":{"id":"goal-approval","result":{"decision":"accept"}}}));
                审批 = true;
            }
            Some("goal/event") if 事件["event"]["type"] == "failure" => panic!("{事件}"),
            Some("goal/event") if 事件["event"]["type"] == "result" => {
                assert!(已见轮次开始, "轮次开始必须在 Goal 结果之前交付");
                assert!(
                    已见派生轮次 && 已见轮次完成,
                    "原始完成通知及轮次开始事件必须先于结果"
                );
                assert_eq!(事件["operationId"], "op");
                assert_eq!(事件["threadId"], "t");
                assert_eq!(事件["event"]["result"]["status"], "completed");
                assert_eq!(事件["event"]["result"]["turnId"], "goal-turn");
                完成 = true;
            }
            Some("error" | "goal/rejected") => panic!("{事件}"),
            _ => {}
        }
    }
    桥.send(json!({"type":"close"}));
    assert!(桥.child.wait().unwrap().success());
    #[cfg(windows)]
    assert!(
        !String::from_utf8_lossy(
            &Command::new("tasklist")
                .args(["/FI", &format!("PID eq {pid}"), "/FO", "CSV", "/NH"])
                .output()
                .unwrap()
                .stdout
        )
        .contains("fixture.exe")
    );
    #[cfg(unix)]
    assert!(
        !Command::new("kill")
            .args(["-0", &pid.to_string()])
            .status()
            .unwrap()
            .success()
    );
    drop(桥);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn 目标设置和停止本地跟踪() {
    let (mut 桥, dir) = 启动();
    桥.send(json!({"type":"send","message":{"id":1,"method":"initialize","params":{}}}));
    assert_eq!(桥.next()["message"]["id"], 1);
    桥.send(json!({"type":"send","message":{"method":"initialized"}}));
    桥.next();
    桥.next();
    桥.send(json!({"type":"goal/start","operationId":"set-op","threadId":"s","action":{"type":"set","objective":"my objective"},"requestTimeoutMs":10000,"completionTimeoutMs":10000}));
    let mut 启动 = false;
    let mut 结果 = false;
    while !启动 || !结果 {
        let event = 桥.next();
        match event["type"].as_str() {
            Some("goal/started") => {
                assert_eq!(event["operationId"], "set-op");
                启动 = true;
            }
            Some("goal/event") if event["event"]["type"] == "result" => {
                assert_eq!(event["operationId"], "set-op");
                assert_eq!(event["event"]["result"]["status"], "failed");
                assert_eq!(
                    event["event"]["result"]["error"],
                    "Goal ended with status blocked"
                );
                结果 = true;
            }
            Some("error" | "goal/rejected") => panic!("{event}"),
            _ => {}
        }
    }
    桥.send(json!({"type":"goal/start","operationId":"stop-op","threadId":"t","action":{"type":"get"},"requestTimeoutMs":10000,"completionTimeoutMs":10000}));
    loop {
        let event = 桥.next();
        if event["type"] == "goal/started" {
            assert_eq!(event["operationId"], "stop-op");
            break;
        }
        assert_ne!(event["type"], "goal/rejected");
    }
    桥.send(json!({"type":"goal/stop","operationId":"stop-op","threadId":"t"}));
    loop {
        let event = 桥.next();
        if event["type"] == "goal/stopped" {
            assert_eq!(event["tracked"], true);
            break;
        }
        assert_ne!(event["type"], "goal/rejected");
    }
    桥.send(json!({"type":"close"}));
    assert!(桥.child.wait().unwrap().success());
    drop(桥);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn 原始通知先于目标终态且结果符合旧语义() {
    for (场景, 状态, 错误) in [
        ("paused-completed", "completed", None),
        ("paused-interrupted", "interrupted", Some("Goal paused")),
        (
            "paused-failed",
            "failed",
            Some("Turn failed while Goal was paused"),
        ),
        ("cleared", "interrupted", Some("Goal cleared")),
        ("blocked", "failed", Some("Goal ended with status blocked")),
        ("upstream-error", "error", Some("boom")),
    ] {
        let (mut 桥, dir) = 启动();
        桥.send(json!({"type":"send","message":{"id":1,"method":"initialize","params":{}}}));
        assert_eq!(桥.next()["message"]["id"], 1);
        桥.send(json!({"type":"send","message":{"method":"initialized"}}));
        桥.next();
        桥.next();
        桥.send(json!({"type":"goal/start","operationId":"op","threadId":"t","action":{"type":"get"},"requestTimeoutMs":10000,"completionTimeoutMs":0}));
        let (mut 启动, mut 审批) = (false, false);
        while !启动 || !审批 {
            let event = 桥.next();
            if event["type"] == "goal/started" {
                启动 = true;
            }
            if event["type"] == "upstream" && event["message"]["id"] == "goal-approval" {
                审批 = true;
            }
            assert_ne!(event["type"], "goal/rejected");
        }
        桥.send(
            json!({"type":"send","message":{"method":"test/scenario","params":{"scenario":场景}}}),
        );
        let (mut 原始开始, mut 派生开始, mut 原始目标, mut 原始完成) = (false, false, false, false);
        loop {
            let event = 桥.next();
            if event["type"] == "upstream" {
                match event["message"]["method"].as_str() {
                    Some("turn/started") => 原始开始 = true,
                    Some("thread/goal/updated" | "thread/goal/cleared" | "error") => {
                        原始目标 = true
                    }
                    Some("turn/completed") => 原始完成 = true,
                    _ => {}
                }
            }
            if event["type"] != "goal/event" {
                continue;
            }
            match event["event"]["type"].as_str() {
                Some("turnStarted") => {
                    assert!(原始开始, "{场景}");
                    派生开始 = true;
                }
                Some("changed") if event["event"]["source"] == "notification" => {
                    assert!(原始目标, "{场景}")
                }
                Some("result") => {
                    assert!(原始开始 && 派生开始 && 原始目标, "{场景}");
                    if 场景 != "cleared" {
                        assert!(原始完成, "{场景}");
                    }
                    let result = &event["event"]["result"];
                    assert_eq!(result["threadId"], "t");
                    assert_eq!(result["turnId"], "scenario-turn");
                    assert_eq!(result["status"], 状态);
                    assert_eq!(result.get("error").and_then(Value::as_str), 错误);
                    assert!(result["durationMs"].is_u64());
                    break;
                }
                Some("upstreamError") => {
                    assert_eq!(场景, "upstream-error");
                    assert!(原始开始 && 派生开始 && 原始目标);
                    assert_eq!(event["event"]["message"], "boom");
                    assert_eq!(event["event"]["code"], "CODEX_THREAD_GOAL_FAILED");
                    assert!(event["event"].get("result").is_none());
                    break;
                }
                Some("failure") => panic!("{场景}: {event}"),
                _ => {}
            }
        }
        桥.send(json!({"type":"close"}));
        assert!(桥.child.wait().unwrap().success());
        drop(桥);
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[test]
fn 可重试错误保留参数且仅转发当前线程当前轮次() {
    let (mut 桥, dir) = 启动();
    桥.send(json!({"type":"send","message":{"id":1,"method":"initialize","params":{}}}));
    assert_eq!(桥.next()["message"]["id"], 1);
    桥.send(json!({"type":"send","message":{"method":"initialized"}}));
    桥.send(json!({"type":"goal/start","operationId":"op","threadId":"t","action":{"type":"get"},"requestTimeoutMs":10000,"completionTimeoutMs":0}));
    loop {
        let 事件 = 桥.next();
        assert_ne!(事件["type"], "goal/rejected");
        if 事件["type"] == "goal/event" && 事件["event"]["type"] == "changed" {
            break;
        }
    }
    桥.send(json!({"type":"send","message":{"method":"test/retry-errors"}}));
    let mut 原始错误 = Vec::new();
    let mut 回调参数 = Vec::new();
    loop {
        let 事件 = 桥.next();
        if 事件["type"] == "upstream" && 事件["message"]["method"] == "error" {
            原始错误.push(事件["message"]["params"].clone());
        }
        if 事件["type"] != "goal/event" {
            continue;
        }
        match 事件["event"]["type"].as_str() {
            Some("retryableError") => {
                assert_eq!(事件["operationId"], "op");
                assert_eq!(事件["threadId"], "t");
                let 参数 = 事件["event"]["params"].clone();
                assert_eq!(原始错误.last(), Some(&参数));
                回调参数.push(参数);
            }
            Some("result") => break,
            Some("failure" | "upstreamError") => panic!("意外终止: {事件}"),
            _ => {}
        }
    }
    assert_eq!(原始错误.len(), 3);
    assert_eq!(回调参数.len(), 1);
    assert_eq!(
        回调参数[0],
        json!({"threadId":"t","turnId":"current","willRetry":true,"error":{"message":"accepted","codexErrorInfo":{"kind":"network"}},"extra":{"attempt":2}})
    );
    桥.send(json!({"type":"close"}));
    assert!(桥.child.wait().unwrap().success());
    drop(桥);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn 目标完成超时通过桥接保留稳定错误码() {
    let (mut 桥, dir) = 启动();
    桥.send(json!({"type":"send","message":{"id":1,"method":"initialize","params":{}}}));
    assert_eq!(桥.next()["message"]["id"], 1);
    桥.send(json!({"type":"send","message":{"method":"initialized"}}));
    桥.send(json!({"type":"goal/start","operationId":"timeout-op","threadId":"t","action":{"type":"get"},"requestTimeoutMs":10000,"completionTimeoutMs":300}));
    loop {
        let 事件 = 桥.next();
        assert_ne!(事件["type"], "goal/rejected");
        if 事件["type"] == "goal/event" && 事件["event"]["type"] == "failure" {
            assert_eq!(事件["operationId"], "timeout-op");
            assert_eq!(事件["event"]["code"], "CODEX_THREAD_GOAL_TIMEOUT");
            break;
        }
    }
    桥.send(json!({"type":"close"}));
    assert!(桥.child.wait().unwrap().success());
    drop(桥);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn 缺失及上游拒绝按稳定错误码报告且不泄露远端错误() {
    let (mut 桥, dir) = 启动();
    桥.send(json!({"type":"send","message":{"id":1,"method":"initialize","params":{}}}));
    assert_eq!(桥.next()["message"]["id"], 1);
    桥.send(json!({"type":"send","message":{"method":"initialized"}}));
    for (线程, 代码) in [
        ("missing-thread", "CODEX_THREAD_GOAL_MISSING"),
        ("rejected-thread", "CODEX_THREAD_GOAL_FAILED"),
    ] {
        桥.send(json!({"type":"goal/start","operationId":线程,"threadId":线程,"action":{"type":"get"},"requestTimeoutMs":10000,"completionTimeoutMs":0}));
        loop {
            let 事件 = 桥.next();
            assert_ne!(事件["type"], "goal/rejected");
            assert!(!事件.to_string().contains("test-secret-token"));
            if 事件["type"] == "goal/event" && 事件["event"]["type"] == "failure" {
                assert_eq!(事件["operationId"], 线程);
                assert_eq!(事件["event"]["code"], 代码);
                break;
            }
        }
    }
    桥.send(json!({"type":"close"}));
    assert!(桥.child.wait().unwrap().success());
    drop(桥);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn 恢复请求期间透传审批并先输出水位内事件() {
    let (mut 桥, dir) = 启动();
    桥.send(json!({"type":"send","message":{"id":1,"method":"initialize","params":{}}}));
    assert_eq!(桥.next()["message"]["id"], 1);
    桥.send(json!({"type":"send","message":{"method":"initialized"}}));
    桥.send(json!({"type":"goal/start","operationId":"recover-op","threadId":"recover-thread","action":{"type":"recover"},"requestTimeoutMs":10000,"completionTimeoutMs":0}));
    loop {
        if 桥.next()["type"] == "goal/started" {
            break;
        }
    }
    桥.send(json!({"type":"goal/recoveryRequest","requestId":"get","operationId":"recover-op","threadId":"recover-thread","method":"thread/goal/get","params":{"threadId":"recover-thread"},"requestTimeoutMs":10000}));
    let (mut 原始开始, mut 派生开始, mut 审批, mut 暂停快照) = (false, false, false, false);
    loop {
        let 事件 = 桥.next();
        if 事件["type"] == "upstream"
            && 事件["message"]["method"] == "turn/started"
            && 事件["message"]["params"]["threadId"] == "recover-thread"
        {
            原始开始 = true;
        }
        if 事件["type"] == "goal/event" && 事件["event"]["type"] == "turnStarted" {
            assert!(原始开始);
            派生开始 = true;
        }
        if 事件["type"] == "upstream" && 事件["message"]["id"] == "recover-approval" {
            审批 = true;
            桥.send(json!({"type":"send","message":{"id":"recover-approval","result":{"decision":"accept"}}}));
        }
        if 事件["type"] == "goal/event"
            && 事件["event"]["type"] == "changed"
            && 事件["event"]["goal"]["status"] == "paused"
        {
            暂停快照 = true;
        }
        if 事件["type"] == "goal/recoveryResponse" && 事件["requestId"] == "get" {
            assert!(原始开始 && 派生开始 && 审批 && 暂停快照);
            assert_eq!(事件["result"]["goal"]["status"], "paused");
            break;
        }
    }
    桥.send(json!({"type":"goal/recoveryBegin","requestId":"begin","operationId":"recover-op","threadId":"recover-thread"}));
    loop {
        let 事件 = 桥.next();
        if 事件["type"] == "goal/recoveryResponse" && 事件["requestId"] == "begin" {
            assert!(事件.get("error").is_none());
            break;
        }
    }
    桥.send(json!({"type":"goal/recoveryRequest","requestId":"activate","operationId":"recover-op","threadId":"recover-thread","method":"thread/goal/set","params":{"threadId":"recover-thread","status":"active"},"requestTimeoutMs":10000}));
    let mut 活动快照 = false;
    loop {
        let 事件 = 桥.next();
        if 事件["type"] == "goal/event"
            && 事件["event"]["type"] == "changed"
            && 事件["event"]["goal"]["status"] == "active"
        {
            活动快照 = true;
        }
        if 事件["type"] == "goal/recoveryResponse" && 事件["requestId"] == "activate" {
            assert!(活动快照);
            assert_eq!(事件["result"]["goal"]["status"], "active");
            break;
        }
    }
    桥.send(json!({"type":"goal/recoveryReady","requestId":"ready","operationId":"recover-op","threadId":"recover-thread"}));
    loop {
        let 事件 = 桥.next();
        if 事件["type"] == "goal/recoveryResponse" && 事件["requestId"] == "ready" {
            assert!(事件.get("error").is_none());
            break;
        }
    }
    桥.send(json!({"type":"close"}));
    assert!(桥.child.wait().unwrap().success());
    drop(桥);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn 恢复租约失权中断等待并隔离迟到响应() {
    let (mut 桥, dir) = 启动();
    桥.send(json!({"type":"send","message":{"id":1,"method":"initialize","params":{}}}));
    assert_eq!(桥.next()["message"]["id"], 1);
    桥.send(json!({"type":"send","message":{"method":"initialized"}}));
    桥.send(json!({"type":"goal/start","operationId":"lease-op","threadId":"lease-thread","action":{"type":"recover"},"requestTimeoutMs":10000,"completionTimeoutMs":0}));
    loop {
        if 桥.next()["type"] == "goal/started" {
            break;
        }
    }
    桥.send(json!({"type":"goal/recoveryRequest","requestId":"pending","operationId":"lease-op","threadId":"lease-thread","method":"thread/goal/get","params":{"threadId":"lease-thread"},"requestTimeoutMs":10000}));
    loop {
        if 桥.next()["message"]["method"] == "test/recovery-pending" {
            break;
        }
    }
    桥.send(json!({"type":"goal/recoveryLeaseLost","requestId":"lost","operationId":"lease-op","threadId":"lease-thread"}));
    let (mut 失权, mut 等待失败) = (false, false);
    while !失权 || !等待失败 {
        let 事件 = 桥.next();
        if 事件["type"] == "goal/recoveryResponse" && 事件["requestId"] == "lost" {
            assert_eq!(事件["result"]["tracked"], true);
            失权 = true;
        }
        if 事件["type"] == "goal/recoveryResponse" && 事件["requestId"] == "pending" {
            assert_eq!(事件["error"]["code"], "GOAL_RECOVERY_LEASE_LOST");
            等待失败 = true;
        }
    }
    桥.send(json!({"type":"send","message":{"method":"test/release-recovery"}}));
    loop {
        let 事件 = 桥.next();
        assert_ne!(事件["type"], "goal/recoveryResponse");
        if 事件["message"]["method"] == "test/recovery-released" {
            break;
        }
    }
    桥.send(json!({"type":"close"}));
    assert!(桥.child.wait().unwrap().success());
    drop(桥);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn 恢复命令拒绝错误操作并返回稳定缺失码() {
    let (mut 桥, dir) = 启动();
    桥.send(json!({"type":"send","message":{"id":1,"method":"initialize","params":{}}}));
    assert_eq!(桥.next()["message"]["id"], 1);
    桥.send(json!({"type":"send","message":{"method":"initialized"}}));
    桥.send(json!({"type":"goal/start","operationId":"op","threadId":"missing-thread","action":{"type":"recover"},"requestTimeoutMs":10000,"completionTimeoutMs":0}));
    loop {
        if 桥.next()["type"] == "goal/started" {
            break;
        }
    }
    桥.send(json!({"type":"goal/recoveryRequest","requestId":"invalid","operationId":"other","threadId":"missing-thread","method":"thread/goal/get","params":{"threadId":"missing-thread"},"requestTimeoutMs":10000}));
    loop {
        let 事件 = 桥.next();
        if 事件["type"] == "goal/recoveryResponse" && 事件["requestId"] == "invalid" {
            assert_eq!(事件["error"]["code"], "GOAL_RECOVERY_UNAVAILABLE");
            break;
        }
    }
    桥.send(json!({"type":"goal/recoveryRequest","requestId":"missing","operationId":"op","threadId":"missing-thread","method":"thread/goal/get","params":{"threadId":"missing-thread"},"requestTimeoutMs":10000}));
    loop {
        let 事件 = 桥.next();
        if 事件["type"] == "goal/recoveryResponse" && 事件["requestId"] == "missing" {
            assert_eq!(事件["error"]["code"], "CODEX_THREAD_GOAL_MISSING");
            break;
        }
    }
    桥.send(json!({"type":"close"}));
    assert!(桥.child.wait().unwrap().success());
    drop(桥);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn 输出持续阻塞时关闭连接且不无限积压() {
    let (mut 桥, dir) = 启动配置(false, Duration::from_secs(20));
    桥.send(json!({"type":"send","message":{"method":"test/flood"}}));
    let 截止 = std::time::Instant::now() + Duration::from_secs(18);
    let 状态 = loop {
        if let Some(status) = 桥.child.try_wait().unwrap() {
            break status;
        }
        assert!(std::time::Instant::now() < 截止, "桥接未在超时内结束");
        std::thread::sleep(Duration::from_millis(50));
    };
    assert!(!状态.success());
    drop(桥);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn 初始化失败保留原始错误并拒绝目标() {
    let (mut 桥, dir) = 启动();
    桥.send(json!({"type":"send","message":{"id":"client-init","method":"initialize","params":{"mode":"fail-init"}}}));
    let 回应 = 桥.next();
    assert_eq!(回应["message"]["id"], "client-init");
    assert_eq!(回应["message"]["error"]["message"], "init failed");
    桥.send(json!({"type":"send","message":{"method":"initialized"}}));
    桥.send(json!({"type":"goal/start","operationId":"op","threadId":"t","action":{"type":"get"},"requestTimeoutMs":1000,"completionTimeoutMs":0}));
    loop {
        let 事件 = 桥.next();
        if 事件["type"] == "goal/rejected" {
            assert_eq!(事件["message"], "connection is not initialized");
            break;
        }
    }
    桥.send(json!({"type":"close"}));
    assert!(桥.child.wait().unwrap().success());
    drop(桥);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn 活动目标在进程退出或主动关闭时收到失败() {
    for 主动关闭 in [false, true] {
        let (mut 桥, dir) = 启动();
        桥.send(json!({"type":"send","message":{"id":1,"method":"initialize","params":{}}}));
        assert_eq!(桥.next()["message"]["id"], 1);
        桥.send(json!({"type":"send","message":{"method":"initialized"}}));
        桥.send(json!({"type":"goal/start","operationId":"op","threadId":"t","action":{"type":"get"},"requestTimeoutMs":10000,"completionTimeoutMs":0}));
        loop {
            let 事件 = 桥.next();
            if 事件["type"] == "goal/event" && 事件["event"]["type"] == "changed" {
                break;
            }
        }
        if 主动关闭 {
            桥.send(json!({"type":"close"}));
        } else {
            桥.send(json!({"type":"send","message":{"id":9,"method":"test/exit"}}));
        }
        let mut 失败 = false;
        let mut 退出码 = None;
        while let Ok(事件) = 桥.lines.recv_timeout(Duration::from_secs(15)) {
            if 事件["type"] == "goal/event" && 事件["event"]["type"] == "failure" {
                assert_eq!(事件["operationId"], "op");
                assert_eq!(事件["event"]["code"], "CODEX_THREAD_GOAL_OUTCOME_UNKNOWN");
                失败 = true;
            }
            if 事件["type"] == "exit" {
                退出码 = 事件["code"].as_i64();
            }
        }
        let 状态 = 桥.child.wait().unwrap();
        assert!(失败, "活动 Goal 的失败事件丢失");
        if 主动关闭 {
            assert!(状态.success());
        } else {
            assert_eq!(退出码, Some(7));
            assert!(!状态.success());
        }
        drop(桥);
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[test]
fn 标准错误与协议响应均被转发() {
    let (mut 桥, dir) = 启动();
    桥.send(json!({"type":"send","message":{"id":4,"method":"test/stderr"}}));
    let (mut 标准错误, mut 响应) = (false, false);
    while !标准错误 || !响应 {
        let 事件 = 桥.next();
        标准错误 |= 事件["type"] == "stderr"
            && 事件["message"]
                .as_str()
                .is_some_and(|s| s.contains("fixture stderr"));
        响应 |= 事件["type"] == "upstream" && 事件["message"]["result"] == "stderr-written";
    }
    桥.send(json!({"type":"close"}));
    assert!(桥.child.wait().unwrap().success());
    drop(桥);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn 非法输入关闭桥接() {
    let (mut 桥, dir) = 启动();
    桥.send(json!({"type":"send","message":null}));
    assert_eq!(桥.next()["type"], "error");
    assert!(!桥.child.wait().unwrap().success());
    drop(桥);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn 上游退出前结果和状态可见() {
    let (mut 桥, dir) = 启动();
    桥.send(json!({"type":"send","message":{"id":9,"method":"test/exit"}}));
    assert_eq!(桥.next()["message"]["result"], "before-exit");
    let 退出 = 桥.next();
    assert_eq!(退出["type"], "exit");
    assert_eq!(退出["code"], 7);
    assert!(!桥.child.wait().unwrap().success());
    drop(桥);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn 超大输入关闭桥接() {
    let (mut 桥, dir) = 启动();
    let _ = 桥.input.write_all(&vec![b'x'; 8 * 1024 * 1024 + 1]);
    assert_eq!(桥.next()["message"], "input line too large");
    assert!(!桥.child.wait().unwrap().success());
    drop(桥);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
#[ignore = "需要通过 TWINNY_TEST_CODEX 指定官方 Codex 可执行文件"]
fn 官方服务隔离握手() {
    let dir = std::env::temp_dir().join(format!(
        "twinny-bridge-live-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir(&dir).unwrap();
    let home = dir.join("codex-home");
    std::fs::create_dir(&home).unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_twinny-app-server-bridge"))
        .arg("--codex")
        .arg(std::env::var_os("TWINNY_TEST_CODEX").expect("TWINNY_TEST_CODEX"))
        .arg("--cwd")
        .arg(&dir)
        .arg("--codex-home")
        .arg(&home)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let input = child.stdin.take().unwrap();
    let stdout = child.stdout.take().unwrap();
    let (tx, lines) = mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines() {
            let Ok(line) = line else { break };
            if let Ok(value) = serde_json::from_str(&line)
                && tx.send(value).is_err()
            {
                break;
            }
        }
    });
    let mut 桥 = 桥接 {
        child,
        input,
        lines,
    };
    桥.send(json!({"type":"send","message":{"id":1,"method":"initialize","params":{"clientInfo":{"name":"twinny-bridge-test","version":"0.1.0"},"capabilities":{"experimentalApi":true}}}}));
    loop {
        let event = 桥.next();
        assert_ne!(event["type"], "error");
        if event["message"]["id"] == 1 {
            assert!(event["message"].get("result").is_some());
            break;
        }
    }
    桥.send(json!({"type":"send","message":{"method":"initialized"}}));
    桥.send(json!({"type":"send","message":{"id":2,"method":"model/list","params":{}}}));
    loop {
        let event = 桥.next();
        assert_ne!(event["type"], "error");
        if event["message"]["id"] == 2 {
            assert!(event["message"].get("result").is_some());
            break;
        }
    }
    桥.send(
        json!({"type":"send","message":{"id":3,"method":"thread/start","params":{"cwd":dir}}}),
    );
    let 线程 = loop {
        let event = 桥.next();
        assert_ne!(event["type"], "error");
        if event["message"]["id"] == 3 {
            break event["message"]["result"]["thread"]["id"]
                .as_str()
                .expect("thread ID")
                .to_owned();
        }
    };
    桥.send(json!({"type":"send","message":{"id":4,"method":"thread/goal/get","params":{"threadId":线程}}}));
    loop {
        let event = 桥.next();
        assert_ne!(event["type"], "error");
        if event["type"] == "upstream" && event["message"]["id"] == 4 {
            assert!(
                event["message"].get("error").is_none(),
                "Goal 查询失败: {event}"
            );
            assert_eq!(
                event["message"].pointer("/result/goal"),
                Some(&Value::Null),
                "新线程应无 Goal: {event}"
            );
            break;
        }
    }
    桥.send(json!({"type":"goal/start","operationId":"live-get","threadId":线程,"action":{"type":"get"},"requestTimeoutMs":10000,"completionTimeoutMs":10000}));
    let mut 已启动 = false;
    loop {
        let event = 桥.next();
        assert_ne!(event["type"], "error");
        assert_ne!(event["type"], "goal/rejected");
        if event["type"] == "goal/started" {
            已启动 = true;
        }
        if event["type"] == "goal/event" && event["event"]["type"] == "failure" {
            assert!(已启动);
            assert_eq!(event["operationId"], "live-get");
            assert_eq!(
                event["event"]["code"], "CODEX_THREAD_GOAL_MISSING",
                "Goal 查询未返回预期的缺失结果: {event}"
            );
            break;
        }
    }
    桥.send(json!({"type":"close"}));
    assert!(桥.child.wait().unwrap().success());
    drop(桥);
    std::fs::remove_dir_all(dir).unwrap();
}
