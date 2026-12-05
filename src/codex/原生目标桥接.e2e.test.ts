import { execFileSync, spawn } from "node:child_process";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { once } from "node:events";
import { describe, expect, it } from "vitest";
import { CodexProtocolClient } from "./protocol.js";
import { 原生桥接传输 } from "./原生桥接传输.js";
import { 原生目标调用 } from "./原生目标调用.js";

// Use an explicitly built bridge; the upstream fixture is not Codex and needs no credentials.
const bridge = process.env.TWINNY_TEST_BRIDGE;
const fixture = String.raw`
use std::io::{self, BufRead, Write};
fn main() {
 let mut out = io::stdout().lock();
 for line in io::stdin().lock().lines() {
  let line = line.unwrap();
  if line.contains("\"method\":\"initialize\"") || line.contains("\"method\":\"thread/goal/get\"") {
   let id = line.split("\"id\":").nth(1).unwrap().split(|c: char| !c.is_ascii_digit()).next().unwrap();
   if line.contains("initialize") { writeln!(out, "{{\"id\":{id},\"result\":{{}}}}").unwrap(); }
   else { writeln!(out, "{{\"id\":{id},\"result\":{{\"goal\":{{\"threadId\":\"t\",\"status\":\"active\"}}}}}}").unwrap(); }
  } else if line.contains("test/errors") {
   for turn in ["old", "current"] { writeln!(out, "{{\"method\":\"turn/started\",\"params\":{{\"threadId\":\"t\",\"turn\":{{\"id\":\"{turn}\",\"status\":\"inProgress\"}}}}}}").unwrap(); }
   for (thread, turn, message) in [("other", "current", "other-thread"), ("t", "old", "old-turn"), ("t", "current", "accepted")] {
    writeln!(out, "{{\"method\":\"error\",\"params\":{{\"threadId\":\"{thread}\",\"turnId\":\"{turn}\",\"willRetry\":true,\"error\":{{\"message\":\"{message}\",\"codexErrorInfo\":{{\"kind\":\"network\"}}}},\"extra\":{{\"attempt\":2}}}}}}").unwrap();
   }
   writeln!(out, "{{\"method\":\"thread/goal/cleared\",\"params\":{{\"threadId\":\"t\"}}}}").unwrap();
  }
  out.flush().unwrap();
 }
}`;

describe.skipIf(!bridge)("Rust bridge and native Goal adapter", () => {
  it("delivers only the current retryable error once, retaining params and continuing to result", async () => {
    const dir = mkdtempSync(join(tmpdir(), "twinny-goal-e2e-"));
    const source = join(dir, "fixture.rs");
    const exe = join(dir, process.platform === "win32" ? "fixture.exe" : "fixture");
    writeFileSync(source, fixture);
    execFileSync("rustc", [source, "-o", exe]);
    const child = spawn(bridge!, ["--codex", exe, "--cwd", dir], { stdio: ["pipe", "pipe", "pipe"] });
    let stderr = "";
    child.stderr.on("data", (part) => { stderr += String(part); });
    const transport = new 原生桥接传输(child.stdout, child.stdin);
    let goal!: 原生目标调用;
    const protocol = new CodexProtocolClient(transport.协议输入, transport.协议输出, {
      bridgeControl: { method: transport.控制方法, onEvent: (event) => goal.处理事件(event) }
    });
    goal = new 原生目标调用(transport, protocol);
    protocol.start();
    try {
      await protocol.initialize({ clientInfo: { name: "test", title: null, version: "1" }, capabilities: { experimentalApi: true } });
      let ready!: () => void;
      const snapshot = new Promise<void>((resolve) => { ready = resolve; });
      const errors: unknown[] = [];
      const result = goal.运行目标({ threadId: "t", cwd: dir, onGoalUpdated: () => { ready(); }, onCodexError: (error) => { errors.push(error); } });
      await snapshot;
      protocol.notify("test/errors");
      expect(await result).toMatchObject({ threadId: "t", turnId: "current" });
      expect(errors).toHaveLength(1);
      expect(errors[0]).toMatchObject({ message: "accepted", willRetry: true, raw: { threadId: "t", turnId: "current", willRetry: true, error: { message: "accepted", codexErrorInfo: { kind: "network" } }, extra: { attempt: 2 } } });
      protocol.close();
      const [code] = await once(child, "exit");
      expect(code, stderr).toBe(0);
    } finally {
      if (child.exitCode === null) child.kill();
      rmSync(dir, { recursive: true, force: true });
    }
  }, 30000);
});
