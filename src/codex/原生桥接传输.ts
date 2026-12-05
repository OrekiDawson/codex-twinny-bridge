import { PassThrough, Writable, type Readable } from "node:stream";
import { randomUUID } from "node:crypto";

const 消息上限 = 8 * 1024 * 1024;

/** 将桥接信封还原为现有协议流；生命周期状态由 Rust 控制器处理。 */
export class 原生桥接传输 {
  readonly 协议输入 = new PassThrough();
  readonly 协议输出: Writable;
  readonly 控制方法 = `$/twinny-bridge/${randomUUID()}`;
  private 缓冲 = Buffer.alloc(0);
  private 结束 = false;
  private 上游已结束 = false;
  private 等待排空 = false;

  constructor(
    private readonly 上游输出: Readable,
    private readonly 上游输入: Writable
  ) {
    this.协议输出 = new Writable({
      write: (块: Buffer, _编码, 完成) => {
        try {
          const 消息: unknown = JSON.parse(块.toString("utf8"));
          if (!是对象(消息)) throw new Error("invalid protocol message");
          this.写入({ type: "send", message: 消息 }, 完成);
        } catch {
          完成(new Error("invalid protocol message"));
        }
      },
      final: (完成) => {
        this.写入({ type: "close" }, (错误) => {
          this.上游输入.end();
          完成(错误);
        });
      }
    });
    上游输出.on("data", (块: Buffer) => {
      if (this.结束) return;
      this.缓冲 = Buffer.concat([this.缓冲, 块]);
      this.消费();
    });
    上游输出.on("end", () => {
      this.上游已结束 = true;
      this.消费();
    });
    上游输出.on("error", () => this.失败());
    上游输入.on("error", () => this.失败());
    this.协议输入.on("drain", () => {
      this.等待排空 = false;
      this.消费();
      if (!this.等待排空 && !this.结束) this.上游输出.resume();
    });
  }

  发送控制(命令: Record<string, unknown>): Promise<void> {
    return new Promise((完成, 拒绝) => this.写入(命令, (错误) => 错误 ? 拒绝(错误) : 完成()));
  }

  private 写入(消息: Record<string, unknown>, 完成: (错误?: Error | null) => void): void {
    if (this.结束 || this.上游输入.destroyed || this.上游输入.writableEnded) return 完成(new Error("bridge closed"));
    let 行: string;
    try { 行 = `${JSON.stringify(消息)}\n`; } catch { return 完成(new Error("invalid bridge message")); }
    const 大小 = Buffer.byteLength(行);
    if (大小 > 消息上限 || this.上游输入.writableLength + 大小 > 消息上限) return 完成(new Error("bridge input backlog exceeded"));
    this.上游输入.write(行, 完成);
  }

  private 消费(): void {
    while (!this.等待排空 && !this.结束) {
      const 末尾 = this.缓冲.indexOf(10);
      if (末尾 < 0) {
        if (this.缓冲.length > 消息上限 || (this.上游已结束 && this.缓冲.length !== 0)) this.失败();
        else if (this.上游已结束) {
          this.结束 = true;
          this.协议输入.end();
        }
        return;
      }
      if (末尾 + 1 > 消息上限) return this.失败();
      const 行 = this.缓冲.subarray(0, 末尾);
      this.缓冲 = this.缓冲.subarray(末尾 + 1);
      try {
        const 事件: unknown = JSON.parse(行.toString("utf8"));
        if (!是对象(事件) || typeof 事件.type !== "string") return this.失败();
        if (事件.type === "upstream" && !是对象(事件.message)) return this.失败();
        const 消息 = 事件.type === "upstream"
          ? 事件.message
          : { method: this.控制方法, params: 事件 };
        if (!this.协议输入.write(`${JSON.stringify(消息)}\n`)) {
          this.等待排空 = true;
          this.上游输出.pause();
        }
      } catch {
        return this.失败();
      }
    }
  }

  private 失败(): void {
    if (this.结束) return;
    this.结束 = true;
    const 错误 = new Error("invalid or unavailable bridge stream");
    this.协议输入.destroy(错误);
    this.协议输出.destroy(错误);
    this.上游输出.destroy();
    this.上游输入.destroy();
  }
}

function 是对象(值: unknown): 值 is Record<string, unknown> {
  return typeof 值 === "object" && 值 !== null && !Array.isArray(值);
}
