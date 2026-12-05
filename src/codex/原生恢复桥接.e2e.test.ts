import { execFileSync, spawn } from "node:child_process";
import { once } from "node:events";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it } from "vitest";
import { CodexProtocolClient } from "./protocol.js";
import { 原生桥接传输 } from "./原生桥接传输.js";

const bridge = process.env.TWINNY_TEST_BRIDGE;
// A fake app server, compiled as an executable so the bridge starts it normally.
const fixture = String.raw`
use std::io::{self, BufRead, Write};
fn main() {
 let mut out = io::stdout().lock();
 let mut pending = String::new();
 for line in io::stdin().lock().lines() {
  let line = line.unwrap();
  let id = || line.split("\"id\":").nth(1).unwrap().split(|c:char| !c.is_ascii_digit()).next().unwrap();
  if line.contains("\"method\":\"initialize\"") { writeln!(out,"{{\"id\":{},\"result\":{{}}}}",id()).unwrap(); }
  else if line.contains("thread/goal/get") {
   pending = id().to_owned();
   writeln!(out,"{{\"method\":\"turn/started\",\"params\":{{\"threadId\":\"t\",\"turn\":{{\"id\":\"turn\",\"status\":\"inProgress\"}}}}}}").unwrap();
   writeln!(out,"{{\"id\":\"approval-original\",\"method\":\"item/commandExecution/requestApproval\",\"params\":{{\"threadId\":\"t\"}}}}").unwrap();
   writeln!(out,"{{\"method\":\"test/pending\"}}").unwrap();
  } else if line.contains("thread/goal/set") {
   writeln!(out,"{{\"id\":{},\"result\":{{\"goal\":{{\"threadId\":\"t\",\"status\":\"active\"}}}}}}",id()).unwrap();
  } else if line.contains("approval-original") { writeln!(out,"{{\"method\":\"test/approval-received\"}}").unwrap(); }
  else if line.contains("test/release") {
   writeln!(out,"{{\"id\":{},\"result\":{{\"goal\":{{\"threadId\":\"t\",\"status\":\"paused\"}}}}}}",pending).unwrap();
   writeln!(out,"{{\"method\":\"test/released\"}}").unwrap();
  } else if line.contains("test/ping") { writeln!(out,"{{\"id\":{},\"result\":{{\"ok\":true}}}}",id()).unwrap(); }
  out.flush().unwrap();
 }
}`;

type Frame = Record<string, unknown>;

describe.skipIf(!bridge)("recovery over the actual TS transport and Rust bridge", () => {
  for (const action of ["complete", "cancel", "leaseLost"] as const) {
    it(`${action} preserves recovery ordering and ownership`, async () => {
      const dir = mkdtempSync(join(tmpdir(), "twinny-recovery-e2e-"));
      const source = join(dir, "fixture.rs");
      const exe = join(dir, process.platform === "win32" ? "fixture.exe" : "fixture");
      writeFileSync(source, fixture);
      execFileSync("rustc", [source, "-o", exe]);
      const child = spawn(bridge!, ["--codex", exe, "--cwd", dir], { stdio: ["pipe", "pipe", "pipe"] });
      let stderr = "";
      child.stderr.on("data", (part) => { stderr += String(part); });
      const transport = new 原生桥接传输(child.stdout, child.stdin);
      const frames: Frame[] = [];
      let wake = () => {};
      const record = (frame: Frame) => { frames.push(frame); wake(); };
      const protocol = new CodexProtocolClient(transport.协议输入, transport.协议输出, {
        bridgeControl: { method: transport.控制方法, onEvent: (event) => record(event as Frame) }
      });
      protocol.on("notification", (message) => record({ type: "notification", ...message }));
      protocol.on("serverRequest", (message) => {
        record({ type: "approval", ...message });
        protocol.respond(message.id, { decision: "accept" });
      });
      const wait = async (match: (frame: Frame) => boolean) => {
        for (;;) {
          const found = frames.find(match);
          if (found) return found;
          await new Promise<void>((resolve, reject) => {
            const timeout = setTimeout(() => reject(new Error(`timed out: ${JSON.stringify(frames)} stderr=${stderr}`)), 10000);
            wake = () => { clearTimeout(timeout); resolve(); };
          });
        }
      };
      const control = (value: Frame) => transport.发送控制(value);
      const response = (id: string) => wait((frame) => frame.type === "goal/recoveryResponse" && frame.requestId === id);
      protocol.start();
      try {
        await protocol.initialize({ clientInfo: { name: "test", title: null, version: "1" }, capabilities: { experimentalApi: true } });
        await control({ type: "goal/start", operationId: "op", threadId: "t", action: { type: "recover" }, requestTimeoutMs: 10000, completionTimeoutMs: 0 });
        await wait((frame) => frame.type === "goal/started");
        await control({ type: "goal/recoveryRequest", requestId: "pending", operationId: "op", threadId: "t", method: "thread/goal/get", params: { threadId: "t" }, requestTimeoutMs: 10000 });
        await wait((frame) => frame.method === "test/pending");
        await wait((frame) => frame.method === "test/approval-received");
        expect(frames.find((frame) => frame.type === "approval")?.id).toBe("approval-original");
        const raw = frames.findIndex((frame) => frame.method === "turn/started");
        const derived = frames.findIndex((frame) => frame.type === "goal/event" && (frame.event as Frame)?.type === "turnStarted");
        expect(raw).toBeGreaterThanOrEqual(0);
        expect(derived).toBeGreaterThan(raw);
        if (action === "complete") {
          protocol.notify("test/release");
          expect(await response("pending")).toMatchObject({ result: { goal: { status: "paused" } } });
          const paused = frames.findIndex((frame) => frame.type === "goal/event" && (frame.event as Frame)?.type === "changed" && ((frame.event as Frame).goal as Frame)?.status === "paused");
          expect(paused).toBeGreaterThan(derived);
          expect(frames.findIndex((frame) => frame.requestId === "pending")).toBeGreaterThan(paused);
          await control({ type: "goal/recoveryBegin", requestId: "begin", operationId: "op", threadId: "t" });
          expect(await response("begin")).toMatchObject({ result: {} });
          await control({ type: "goal/recoveryRequest", requestId: "active", operationId: "op", threadId: "t", method: "thread/goal/set", params: { threadId: "t", status: "active" }, requestTimeoutMs: 10000 });
          expect(await response("active")).toMatchObject({ result: { goal: { status: "active" } } });
          const active = frames.findIndex((frame) => frame.type === "goal/event" && (frame.event as Frame)?.type === "changed" && ((frame.event as Frame).goal as Frame)?.status === "active");
          expect(active).toBeGreaterThan(paused);
          expect(frames.findIndex((frame) => frame.requestId === "active")).toBeGreaterThan(active);
          await control({ type: "goal/recoveryReady", requestId: "ready", operationId: "op", threadId: "t" });
          expect(await response("ready")).toMatchObject({ result: {} });
        } else if (action === "cancel") {
          await control({ type: "goal/stop", operationId: "op", threadId: "t" });
          expect(await wait((frame) => frame.type === "goal/stopped")).toMatchObject({ tracked: true });
        } else {
          await control({ type: "goal/recoveryLeaseLost", requestId: "lost", operationId: "op", threadId: "t" });
          expect(await response("lost")).toMatchObject({ result: { tracked: true } });
        }
        if (action !== "complete") {
          expect(await response("pending")).toMatchObject({ error: { code: "GOAL_RECOVERY_LEASE_LOST" } });
          const count = frames.filter((frame) => frame.type === "goal/event").length;
          protocol.notify("test/release");
          await wait((frame) => frame.method === "test/released");
          expect(frames.filter((frame) => frame.type === "goal/event")).toHaveLength(count);
          await control({ type: "goal/start", operationId: "op2", threadId: "t", action: { type: "recover" }, requestTimeoutMs: 10000, completionTimeoutMs: 0 });
          expect(await wait((frame) => frame.type === "goal/rejected" && frame.operationId === "op2")).toBeDefined();
        }
        expect(await protocol.request("test/ping")).toEqual({ ok: true });
        protocol.close();
        const [code] = await once(child, "exit");
        expect(code, stderr).toBe(0);
      } finally {
        if (child.exitCode === null && child.signalCode === null) {
          const exited = once(child, "exit");
          child.kill();
          await exited;
        }
        rmSync(dir, { recursive: true, force: true });
      }
    }, 30000);
  }
});
