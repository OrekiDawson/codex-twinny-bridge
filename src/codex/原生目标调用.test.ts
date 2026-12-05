import { PassThrough } from "node:stream";
import { describe, expect, it } from "vitest";
import { CodexProtocolClient } from "./protocol.js";
import { 原生桥接传输 } from "./原生桥接传输.js";
import { 原生目标调用 } from "./原生目标调用.js";

describe("原生目标调用", () => {
  it("保持回调顺序并等待回调后返回 Rust 结果", async () => {
    const 输出 = new PassThrough();
    const 输入 = new PassThrough();
    const 命令: Record<string, unknown>[] = [];
    输入.on("data", (块) => 命令.push(JSON.parse(块.toString())));
    const 传输 = new 原生桥接传输(输出, 输入);
    let 调用!: 原生目标调用;
    const 协议 = new CodexProtocolClient(传输.协议输入, 传输.协议输出, {
      bridgeControl: { method: 传输.控制方法, onEvent: (事件) => 调用.处理事件(事件) }
    });
    调用 = new 原生目标调用(传输, 协议);
    协议.start();
    const 顺序: string[] = [];
    let 放行!: () => void;
    const 等待 = new Promise<void>((完成) => { 放行 = 完成; });
    const 结果 = 调用.运行目标({ threadId: "thread", cwd: ".", objective: "任务", onTurnStarted: () => { 顺序.push("turn"); }, onAgentMessage: async () => { await 等待; 顺序.push("message"); } });
    await new Promise((完成) => setImmediate(完成));
    const operationId = 命令[0]?.operationId;
    expect(命令[0]?.completionTimeoutMs).toBe(0);
    const 发送 = (event: unknown) => 输出.write(`${JSON.stringify({ type: "goal/event", operationId, threadId: "thread", event })}\n`);
    发送({ type: "turnStarted", turnId: "turn" });
    发送({ type: "message", itemId: "item", text: "hello", phase: "final_answer" });
    发送({ type: "result", result: { threadId: "thread", turnId: "turn", text: "hello", status: "completed" } });
    await new Promise((完成) => setImmediate(完成));
    expect(顺序).toEqual(["turn"]);
    放行();
    expect(await 结果).toMatchObject({ status: "completed", text: "hello" });
    expect(顺序).toEqual(["turn", "message"]);
    协议.close();
    输出.end();
  });

  it("回调失败时停止本地跟踪并拒绝结果", async () => {
    const 输出 = new PassThrough();
    const 输入 = new PassThrough();
    const 命令: Record<string, unknown>[] = [];
    输入.on("data", (块) => 命令.push(JSON.parse(块.toString())));
    const 传输 = new 原生桥接传输(输出, 输入);
    let 调用!: 原生目标调用;
    const 协议 = new CodexProtocolClient(传输.协议输入, 传输.协议输出, {
      bridgeControl: { method: 传输.控制方法, onEvent: (事件) => 调用.处理事件(事件) }
    });
    调用 = new 原生目标调用(传输, 协议);
    协议.start();
    const 结果 = 调用.运行目标({ threadId: "thread", cwd: ".", onTurnStarted: () => { throw new Error("callback failed"); } });
    await new Promise((完成) => setImmediate(完成));
    输出.write(`${JSON.stringify({ type: "goal/event", operationId: 命令[0]?.operationId, threadId: "thread", event: { type: "turnStarted", turnId: "turn" } })}\n`);
    await expect(结果).rejects.toThrow("callback failed");
    expect(命令[1]).toMatchObject({ type: "goal/stop", threadId: "thread" });
    协议.close();
    输出.end();
  });

  it("同一线程不能重复跟踪且可重试错误不结束目标", async () => {
    const 输出 = new PassThrough();
    const 输入 = new PassThrough();
    const 命令: Record<string, unknown>[] = [];
    输入.on("data", (块) => 命令.push(JSON.parse(块.toString())));
    const 传输 = new 原生桥接传输(输出, 输入);
    let 调用!: 原生目标调用;
    const 协议 = new CodexProtocolClient(传输.协议输入, 传输.协议输出, {
      bridgeControl: { method: 传输.控制方法, onEvent: (事件) => 调用.处理事件(事件) }
    });
    调用 = new 原生目标调用(传输, 协议);
    协议.start();
    const 错误: unknown[] = [];
    const 结果 = 调用.运行目标({ threadId: "thread", cwd: ".", onCodexError: (事件) => { 错误.push(事件); } });
    await expect(调用.运行目标({ threadId: "thread", cwd: "." })).rejects.toMatchObject({ code: "CODEX_THREAD_GOAL_BUSY" });
    await new Promise((完成) => setImmediate(完成));
    const 发送 = (event: unknown) => 输出.write(`${JSON.stringify({ type: "goal/event", operationId: 命令[0]?.operationId, threadId: "thread", event })}\n`);
    发送({ type: "retryableError", params: { threadId: "thread", error: { message: "temporary" }, willRetry: true } });
    发送({ type: "result", result: { threadId: "thread", text: "完成", status: "completed" } });
    expect(await 结果).toMatchObject({ status: "completed" });
    expect(错误).toHaveLength(1);
    expect(命令).toHaveLength(1);
    协议.close();
    输出.end();
  });

  it("收到结果后断线仍等待已排队回调", async () => {
    const 输出 = new PassThrough();
    const 输入 = new PassThrough();
    const 命令: Record<string, unknown>[] = [];
    输入.on("data", (块) => 命令.push(JSON.parse(块.toString())));
    const 传输 = new 原生桥接传输(输出, 输入);
    let 调用!: 原生目标调用;
    const 协议 = new CodexProtocolClient(传输.协议输入, 传输.协议输出, {
      bridgeControl: { method: 传输.控制方法, onEvent: (事件) => 调用.处理事件(事件) }
    });
    调用 = new 原生目标调用(传输, 协议);
    协议.start();
    let 放行!: () => void;
    const 等待 = new Promise<void>((完成) => { 放行 = 完成; });
    const 结果 = 调用.运行目标({ threadId: "thread", cwd: ".", onAgentMessage: () => 等待 });
    await new Promise((完成) => setImmediate(完成));
    const 发送 = (event: unknown) => 输出.write(`${JSON.stringify({ type: "goal/event", operationId: 命令[0]?.operationId, threadId: "thread", event })}\n`);
    发送({ type: "message", itemId: "item", text: "hello" });
    发送({ type: "result", result: { threadId: "thread", text: "hello", status: "completed" } });
    await new Promise((完成) => setImmediate(完成));
    协议.close();
    放行();
    expect(await 结果).toMatchObject({ text: "hello", status: "completed" });
    输出.end();
  });

  it("失败不等待挂起回调且不执行已排队的用量回调", async () => {
    const 输出 = new PassThrough();
    const 输入 = new PassThrough();
    const 命令: Record<string, unknown>[] = [];
    输入.on("data", (块) => 命令.push(JSON.parse(块.toString())));
    const 传输 = new 原生桥接传输(输出, 输入);
    let 调用!: 原生目标调用;
    const 协议 = new CodexProtocolClient(传输.协议输入, 传输.协议输出, {
      bridgeControl: { method: 传输.控制方法, onEvent: (事件) => 调用.处理事件(事件) }
    });
    调用 = new 原生目标调用(传输, 协议);
    协议.start();
    let 放行!: () => void;
    const 等待 = new Promise<void>((完成) => { 放行 = 完成; });
    let 用量调用 = 0;
    const 结果 = 调用.运行目标({ threadId: "thread", cwd: ".", onAgentMessage: () => 等待, onTokenUsage: () => { 用量调用++; } });
    const 拒绝 = expect(结果).rejects.toMatchObject({ code: "CODEX_THREAD_GOAL_FAILED" });
    await new Promise((完成) => setImmediate(完成));
    const 发送 = (event: unknown) => 输出.write(`${JSON.stringify({ type: "goal/event", operationId: 命令[0]?.operationId, threadId: "thread", event })}\n`);
    发送({ type: "message", itemId: "item", text: "hello" });
    输出.write(`${JSON.stringify({ type: "upstream", message: { method: "thread/tokenUsage/updated", params: { threadId: "thread", tokenUsage: { total: { totalTokens: 3 } } } } })}\n`);
    发送({ type: "failure", code: "CODEX_THREAD_GOAL_FAILED" });
    await 拒绝;
    放行();
    await new Promise((完成) => setImmediate(完成));
    expect(用量调用).toBe(0);
    协议.close();
    输出.end();
  });

  it("缓慢回调的积压超出字节预算时停止跟踪", async () => {
    const 输出 = new PassThrough();
    const 输入 = new PassThrough();
    const 命令: Record<string, unknown>[] = [];
    输入.on("data", (块) => 命令.push(JSON.parse(块.toString())));
    const 传输 = new 原生桥接传输(输出, 输入);
    let 调用!: 原生目标调用;
    const 协议 = new CodexProtocolClient(传输.协议输入, 传输.协议输出, {
      bridgeControl: { method: 传输.控制方法, onEvent: (事件) => 调用.处理事件(事件) }
    });
    调用 = new 原生目标调用(传输, 协议);
    协议.start();
    let 放行!: () => void;
    const 等待 = new Promise<void>((完成) => { 放行 = 完成; });
    const 结果 = 调用.运行目标({ threadId: "thread", cwd: ".", onAgentMessage: () => 等待 });
    const 拒绝 = expect(结果).rejects.toMatchObject({ code: "CODEX_THREAD_GOAL_BACKLOG" });
    await new Promise((完成) => setImmediate(完成));
    const 信封 = { type: "goal/event", operationId: 命令[0]?.operationId, threadId: "thread", event: { type: "message", itemId: "item", text: "a".repeat(4 * 1024 * 1024) } };
    输出.write(`${JSON.stringify(信封)}\n`);
    输出.write(`${JSON.stringify(信封)}\n`);
    await 拒绝;
    放行();
    协议.close();
    输出.end();
  });
});
