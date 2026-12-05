import { PassThrough } from "node:stream";
import { describe, expect, it } from "vitest";
import { 原生桥接传输 } from "./原生桥接传输.js";
import { CodexProtocolClient } from "./protocol.js";

describe("原生桥接传输", () => {
  it("封装协议请求并按顺序转发响应和控制事件", async () => {
    const 上游输出 = new PassThrough();
    const 上游输入 = new PassThrough();
    const 已写入: string[] = [];
    const 协议: string[] = [];
    上游输入.on("data", (块) => 已写入.push(块.toString()));
    const 传输 = new 原生桥接传输(上游输出, 上游输入);
    传输.协议输入.on("data", (块) => 协议.push(块.toString()));
    传输.协议输出.write('{"id":"client","method":"initialize"}\n');
    await 传输.发送控制({ type: "goal/start", operationId: "one" });
    expect(已写入.map((行) => JSON.parse(行))).toEqual([
      { type: "send", message: { id: "client", method: "initialize" } },
      { type: "goal/start", operationId: "one" }
    ]);
    const 行 = Buffer.from('{"type":"upstream","message":{"id":"client","result":{"text":"中文"}}}\n');
    const 分界 = 行.indexOf(Buffer.from("中")) + 1;
    上游输出.write(行.subarray(0, 分界));
    上游输出.write(行.subarray(分界));
    上游输出.write('{"type":"goal/started","operationId":"one"}\n');
    expect(协议.map((项) => JSON.parse(项))).toEqual([
      { id: "client", result: { text: "中文" } },
      { method: 传输.控制方法, params: { type: "goal/started", operationId: "one" } }
    ]);
    上游输出.end();
  });

  it("消费端变慢时保留全部有序消息并等待排空", async () => {
    const 上游输出 = new PassThrough();
    const 传输 = new 原生桥接传输(上游输出, new PassThrough());
    const 行 = Array.from({ length: 512 }, (_, id) => JSON.stringify({ type: "upstream", message: { id, text: "x".repeat(100) } }) + "\n").join("");
    上游输出.end(行);
    const 块: Buffer[] = [];
    for await (const 项 of 传输.协议输入) 块.push(Buffer.from(项));
    const 消息 = Buffer.concat(块).toString("utf8").trim().split("\n").map((项) => JSON.parse(项));
    expect(消息.map((项) => 项.id)).toEqual(Array.from({ length: 512 }, (_, id) => id));
  });

  it("拒绝不完整的信封而不把原文写入错误", async () => {
    const 上游输出 = new PassThrough();
    const 上游输入 = new PassThrough();
    const 传输 = new 原生桥接传输(上游输出, 上游输入);
    const 失败 = new Promise<Error>((完成) => 传输.协议输入.once("error", 完成));
    传输.协议输出.on("error", () => undefined);
    上游输出.end('{"secret":"private"');
    expect((await 失败).message).toBe("invalid or unavailable bridge stream");
  });

  it("协议通知先于后续控制结果分发", async () => {
    const 上游输出 = new PassThrough();
    const 传输 = new 原生桥接传输(上游输出, new PassThrough());
    const 顺序: string[] = [];
    const 客户端 = new CodexProtocolClient(传输.协议输入, 传输.协议输出, {
      bridgeControl: { method: 传输.控制方法, onEvent: () => 顺序.push("goal") }
    });
    客户端.on("notification", () => 顺序.push("turn"));
    客户端.start();
    上游输出.write('{"type":"upstream","message":{"method":"turn/started","params":{}}}\n{"type":"goal/event","event":{"type":"result"}}\n');
    上游输出.end();
    await 客户端.waitForClose();
    expect(顺序).toEqual(["turn", "goal"]);
  });
});
