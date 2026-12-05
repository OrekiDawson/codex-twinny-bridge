import { EventEmitter } from "node:events";
import { describe, expect, it, vi } from "vitest";
import type { CodexProtocolClient } from "./protocol.js";
import { resumeCodexThreadGoal, runCodexThreadGoal, type ThreadGoal } from "./goal.js";

class FakeGoalProtocol extends EventEmitter {
  readonly requests: Array<{ method: string; params: unknown }> = [];
  currentGoal = goal({ threadId: "thread_1", objective: "calculate pi", status: "active" });

  async request<TResult = unknown, TParams = unknown>(method: string, params?: TParams): Promise<TResult> {
    this.requests.push({ method, params });
    if (method === "thread/goal/set") {
      this.currentGoal = { ...this.currentGoal, ...(params as Partial<ThreadGoal>) };
      return {
        goal: this.currentGoal
      } as TResult;
    }
    if (method === "thread/goal/get") return { goal: this.currentGoal } as TResult;
    if (method === "thread/resume") {
      if (this.currentGoal.status === "active") throw new Error("active Goal scheduled before settings sync");
      return { thread: { id: "thread_1" }, model: "gpt-6.1-terra", modelProvider: "custom" } as TResult;
    }
    if (method === "thread/settings/update") return {} as TResult;
    throw new Error(`Unexpected request: ${method}`);
  }
}

describe("runCodexThreadGoal", () => {
  it("does not bind an unbound pause to a turn completed before the pause", async () => {
    const protocol = new FakeGoalProtocol();
    const result = runCodexThreadGoal(protocol as unknown as CodexProtocolClient, { threadId: "thread_1", cwd: "/tmp" }, { completionTimeoutMs: 1000 });
    await new Promise((resolve) => setTimeout(resolve, 0));
    const emit = (method: string, params: unknown) => protocol.emit("notification", { method, params });
    emit("turn/completed", { threadId: "thread_1", turn: { id: "old", status: "completed", items: [] } });
    emit("thread/goal/updated", { threadId: "thread_1", goal: { ...protocol.currentGoal, status: "paused" } });
    emit("turn/started", { threadId: "thread_1", turn: { id: "old" } });
    let done = false;
    void result.then(() => { done = true; }, () => { done = true; });
    await new Promise((resolve) => setTimeout(resolve, 0));
    expect(done).toBe(false);
    emit("turn/started", { threadId: "thread_1", turn: { id: "new" } });
    emit("turn/completed", { threadId: "thread_1", turn: { id: "new", status: "interrupted", items: [] } });
    await expect(result).resolves.toMatchObject({ status: "interrupted", turnId: "new" });
  });

  it("resolves an unbound pause when turn completion precedes turn start", async () => {
    const protocol = new FakeGoalProtocol();
    const result = runCodexThreadGoal(protocol as unknown as CodexProtocolClient, { threadId: "thread_1", cwd: "/tmp" }, { completionTimeoutMs: 1000 });
    await new Promise((resolve) => setTimeout(resolve, 0));
    protocol.emit("notification", { method: "thread/goal/updated", params: { threadId: "thread_1", goal: { ...protocol.currentGoal, status: "paused" } } });
    protocol.emit("notification", { method: "turn/completed", params: { threadId: "thread_1", turn: { id: "turn_1", status: "interrupted", items: [] } } });
    protocol.emit("notification", { method: "turn/started", params: { threadId: "thread_1", turn: { id: "turn_1" } } });
    await expect(result).resolves.toMatchObject({ status: "interrupted", turnId: "turn_1" });
  });

  it("keeps the current turn when completed-turn events are repeated", async () => {
    const protocol = new FakeGoalProtocol();
    const onTurnStarted = vi.fn();
    const result = runCodexThreadGoal(protocol as unknown as CodexProtocolClient, {
      threadId: "thread_1", cwd: "/tmp", onTurnStarted
    }, { completionTimeoutMs: 1000 });
    await new Promise((resolve) => setTimeout(resolve, 0));
    const emit = (method: string, params: unknown) => protocol.emit("notification", { method, params });
    emit("turn/started", { threadId: "thread_1", turn: { id: "old" } });
    emit("turn/completed", { threadId: "thread_1", turn: { id: "old", status: "completed", items: [] } });
    emit("turn/started", { threadId: "thread_1", turn: { id: "current" } });
    emit("turn/started", { threadId: "thread_1", turn: { id: "old" } });
    emit("item/completed", { threadId: "thread_1", turnId: "old", item: {} });
    emit("thread/goal/updated", { threadId: "thread_1", goal: { ...protocol.currentGoal, status: "paused" } });
    let done = false;
    void result.then(() => { done = true; }, () => { done = true; });
    await new Promise((resolve) => setTimeout(resolve, 0));
    expect(done).toBe(false);
    expect(onTurnStarted.mock.calls).toEqual([["old"], ["current"]]);
    emit("turn/completed", { threadId: "thread_1", turn: { id: "current", status: "interrupted", items: [] } });
    await expect(result).resolves.toMatchObject({ status: "interrupted", turnId: "current" });
  });

  it("finishes a paused Goal only after its active turn completes", async () => {
    const protocol = new FakeGoalProtocol();
    const result = runCodexThreadGoal(protocol as unknown as CodexProtocolClient, { threadId: "thread_1", cwd: "/tmp" }, { completionTimeoutMs: 1000 });
    await new Promise((resolve) => setTimeout(resolve, 0));
    protocol.emit("notification", { method: "turn/started", params: { threadId: "thread_1", turn: { id: "turn_1" } } });
    protocol.emit("notification", { method: "thread/goal/updated", params: { threadId: "thread_1", goal: { ...protocol.currentGoal, status: "paused" } } });
    let done = false;
    void result.then(() => { done = true; });
    await new Promise((resolve) => setTimeout(resolve, 0));
    expect(done).toBe(false);
    protocol.emit("notification", { method: "turn/completed", params: { threadId: "thread_1", turn: { id: "turn_1", status: "interrupted", items: [] } } });
    await expect(result).resolves.toMatchObject({ status: "interrupted", turnId: "turn_1" });
  });

  it("waits for turn identity when a pause notification arrives before turn start", async () => {
    const protocol = new FakeGoalProtocol();
    const result = runCodexThreadGoal(protocol as unknown as CodexProtocolClient, { threadId: "thread_1", cwd: "/tmp" }, { completionTimeoutMs: 1000 });
    await new Promise((resolve) => setTimeout(resolve, 0));
    protocol.emit("notification", { method: "thread/goal/updated", params: { threadId: "thread_1", goal: { ...protocol.currentGoal, status: "paused" } } });
    let done = false;
    void result.then(() => { done = true; });
    await new Promise((resolve) => setTimeout(resolve, 0));
    expect(done).toBe(false);
    protocol.emit("notification", { method: "turn/started", params: { threadId: "thread_1", turn: { id: "turn_1" } } });
    expect(done).toBe(false);
    protocol.emit("notification", { method: "turn/completed", params: { threadId: "thread_1", turn: { id: "turn_1", status: "interrupted", items: [] } } });
    await expect(result).resolves.toMatchObject({ status: "interrupted", turnId: "turn_1" });
  });

  it("ignores the temporary pause before activation and verifies delayed paused notifications", async () => {
    const protocol = new FakeGoalProtocol();
    const original = protocol.request.bind(protocol);
    let releaseActivation!: () => void;
    const activation = new Promise<void>((resolve) => { releaseActivation = resolve; });
    let setupFinished!: () => void;
    const setup = new Promise<void>((resolve) => { setupFinished = resolve; });
    protocol.request = async (method, params) => {
      if (method === "thread/goal/set" && (params as { status?: string }).status === "paused") {
        const response = await original(method, params);
        protocol.emit("notification", { method: "thread/goal/updated", params: { threadId: "thread_1", goal: protocol.currentGoal } });
        protocol.emit("notification", { method: "turn/started", params: { threadId: "thread_1", turn: { id: "old_turn" } } });
        protocol.emit("notification", { method: "turn/completed", params: { threadId: "thread_1", turn: { id: "old_turn", status: "interrupted", items: [] } } });
        return response as never;
      }
      if (method === "thread/goal/set" && (params as { status?: string }).status === "active") await activation;
      return original(method, params) as never;
    };
    const updates = vi.fn();
    let done = false;
    const result = resumeCodexThreadGoal(protocol as unknown as CodexProtocolClient, {
      threadId: "thread_1", cwd: "/tmp", model: "gpt-6.1-terra", modelProvider: "custom",
      onGoalUpdated: updates, afterResumeSetup: () => setupFinished()
    }, { completionTimeoutMs: 2000 });
    void result.then(() => { done = true; });
    await new Promise((resolve) => setTimeout(resolve, 0));
    expect(done).toBe(false);
    expect(updates).not.toHaveBeenCalledWith(expect.objectContaining({ status: "paused" }), expect.anything());
    const stale = { ...protocol.currentGoal };
    releaseActivation();
    await setup;
    protocol.emit("notification", { method: "thread/goal/updated", params: { threadId: "thread_1", goal: stale } });
    await new Promise((resolve) => setTimeout(resolve, 0));
    expect(done).toBe(false);
    expect(updates.mock.calls.some(([goal]) => goal.status === "paused")).toBe(false);
    protocol.emit("notification", { method: "turn/started", params: { threadId: "thread_1", turn: { id: "new_turn" } } });
    protocol.currentGoal = { ...protocol.currentGoal, status: "paused" };
    // A delayed old notification reads the current pause, but must not reuse the old turn ID.
    protocol.emit("notification", { method: "thread/goal/updated", params: { threadId: "thread_1", goal: stale, turnId: "old_turn" } });
    await new Promise((resolve) => setTimeout(resolve, 0));
    expect(done).toBe(false);
    protocol.emit("notification", { method: "thread/goal/updated", params: { threadId: "thread_1", goal: protocol.currentGoal, turnId: "new_turn" } });
    await new Promise((resolve) => setTimeout(resolve, 0));
    expect(done).toBe(false);
    protocol.emit("notification", { method: "turn/completed", params: { threadId: "thread_1", turn: { id: "new_turn", status: "interrupted", items: [] } } });
    await expect(result).resolves.toMatchObject({ status: "interrupted", turnId: "new_turn" });
  });

  it("uses the activation turn when a paused Goal readback arrives after turn completion", async () => {
    const protocol = new FakeGoalProtocol();
    const original = protocol.request.bind(protocol);
    let holdReadback = false;
    let resolveReadback!: (value: { goal: ThreadGoal }) => void;
    const readback = new Promise<{ goal: ThreadGoal }>((resolve) => { resolveReadback = resolve; });
    protocol.request = async (method, params) => {
      if (method === "thread/goal/set" && (params as { status?: string }).status === "active") {
        const response = await original(method, params);
        holdReadback = true;
        return response as never;
      }
      if (method === "thread/goal/get" && holdReadback) return await readback as never;
      return original(method, params) as never;
    };
    let setupFinished!: () => void;
    const setup = new Promise<void>((resolve) => { setupFinished = resolve; });
    const result = resumeCodexThreadGoal(protocol as unknown as CodexProtocolClient, {
      threadId: "thread_1", cwd: "/tmp", model: "gpt-6.1-terra", modelProvider: "custom",
      afterResumeSetup: () => setupFinished()
    }, { completionTimeoutMs: 1000 });
    await setup;
    protocol.emit("notification", { method: "turn/started", params: { threadId: "thread_1", turn: { id: "active_turn" } } });
    protocol.currentGoal = { ...protocol.currentGoal, status: "paused" };
    protocol.emit("notification", { method: "thread/goal/updated", params: { threadId: "thread_1", goal: protocol.currentGoal } });
    await new Promise((resolve) => setTimeout(resolve, 0));
    protocol.emit("notification", { method: "turn/completed", params: { threadId: "thread_1", turn: { id: "active_turn", status: "interrupted", items: [] } } });
    resolveReadback({ goal: protocol.currentGoal });
    await expect(result).resolves.toMatchObject({ status: "interrupted", turnId: "active_turn" });
  });

  it("ignores a paused Goal readback after a newer state notification", async () => {
    const protocol = new FakeGoalProtocol();
    const original = protocol.request.bind(protocol);
    const updates = vi.fn();
    let holdReadback = false;
    let resolveReadback!: (value: { goal: ThreadGoal }) => void;
    const readback = new Promise<{ goal: ThreadGoal }>((resolve) => { resolveReadback = resolve; });
    protocol.request = async (method, params) => {
      if (method === "thread/goal/set" && (params as { status?: string }).status === "active") {
        const response = await original(method, params);
        holdReadback = true;
        return response as never;
      }
      if (method === "thread/goal/get" && holdReadback) return await readback as never;
      return original(method, params) as never;
    };
    let setupFinished!: () => void;
    const setup = new Promise<void>((resolve) => { setupFinished = resolve; });
    const result = resumeCodexThreadGoal(protocol as unknown as CodexProtocolClient, {
      threadId: "thread_1", cwd: "/tmp", model: "gpt-6.1-terra", modelProvider: "custom",
      onGoalUpdated: updates,
      afterResumeSetup: () => setupFinished()
    }, { completionTimeoutMs: 1000 });
    await setup;
    protocol.emit("notification", { method: "turn/started", params: { threadId: "thread_1", turn: { id: "active_turn" } } });
    const staleReadback = { ...protocol.currentGoal, status: "paused" as const };
    protocol.emit("notification", { method: "thread/goal/updated", params: { threadId: "thread_1", goal: staleReadback } });
    await new Promise((resolve) => setTimeout(resolve, 0));
    protocol.emit("notification", {
      method: "thread/goal/updated",
      params: { threadId: "thread_1", turnId: "active_turn", goal: { ...staleReadback, status: "complete" } }
    });
    resolveReadback({ goal: staleReadback });
    await new Promise((resolve) => setTimeout(resolve, 0));
    expect(updates.mock.calls.some(([goal, , source]) => goal.status === "paused" && source === "snapshot")).toBe(false);
    expect(updates.mock.calls.at(-1)?.[0]).toMatchObject({ status: "complete" });
    protocol.emit("notification", {
      method: "turn/completed",
      params: { threadId: "thread_1", turn: { id: "active_turn", status: "completed", items: [] } }
    });
    await expect(result).resolves.toMatchObject({ status: "completed", turnId: "active_turn" });
  });

  it.each(["completed", "failed"] as const)("does not report an interrupted turn when a paused Goal turn ended %s", async (status) => {
    const protocol = new FakeGoalProtocol();
    const result = runCodexThreadGoal(protocol as unknown as CodexProtocolClient, { threadId: "thread_1", cwd: "/tmp" }, { completionTimeoutMs: 1000 });
    await new Promise((resolve) => setTimeout(resolve, 0));
    protocol.emit("notification", { method: "turn/started", params: { threadId: "thread_1", turn: { id: "turn_1" } } });
    protocol.emit("notification", { method: "thread/goal/updated", params: { threadId: "thread_1", goal: { ...protocol.currentGoal, status: "paused" } } });
    protocol.emit("notification", { method: "turn/completed", params: { threadId: "thread_1", turn: { id: "turn_1", status, items: [] } } });
    await expect(result).resolves.toMatchObject({ status, turnId: "turn_1" });
  });

  it("invalidates requested thread settings before a resume response can time out", async () => {
    const protocol = new FakeGoalProtocol();
    const original = protocol.request.bind(protocol);
    const cached = new Map([["thread_1", "old signature"]]);
    protocol.request = async (method, params) => {
      if (method === "thread/resume") {
        expect(cached.has("thread_1")).toBe(false);
        throw new Error("resume timed out");
      }
      return original(method, params);
    };
    await expect(resumeCodexThreadGoal(protocol as unknown as CodexProtocolClient, {
      threadId: "thread_1", cwd: "/tmp", model: "gpt-6.1-terra", modelProvider: "custom",
      beforeThreadResume: (threadId) => { cached.delete(threadId); }
    })).rejects.toThrow("resume timed out");
    expect(cached.has("thread_1")).toBe(false);
  });

  it("does not reactivate a Goal if resume returns another thread", async () => {
    const protocol = new FakeGoalProtocol();
    const cached = new Map<string, string>();
    const original = protocol.request.bind(protocol);
    protocol.request = async (method, params) => {
      if (method === "thread/resume") {
        protocol.requests.push({ method, params });
        cached.set("different-thread", "concurrently refreshed signature");
        return { thread: { id: "different-thread" }, model: "gpt-6.1-terra", modelProvider: "custom" } as never;
      }
      return original(method, params);
    };
    await expect(resumeCodexThreadGoal(protocol as unknown as CodexProtocolClient, {
      threadId: "thread_1", cwd: "/tmp", model: "gpt-6.1-terra", modelProvider: "custom",
      onThreadResumed: (threadId) => { cached.delete(threadId); }
    })).rejects.toThrow("different thread");
    expect(cached.has("different-thread")).toBe(false);
    expect(protocol.currentGoal.status).toBe("paused");
    expect(protocol.requests.map((request) => request.method)).toEqual(["thread/goal/get", "thread/goal/set", "thread/resume"]);
  });

  it("pauses an active Goal until the resumed thread has the current model settings", async () => {
    const protocol = new FakeGoalProtocol();
    const resultPromise = resumeCodexThreadGoal(protocol as unknown as CodexProtocolClient, {
      threadId: "thread_1",
      cwd: "/tmp/twinny/workspaces/p2p_ou_1",
      model: "gpt-6.1-terra",
      effort: "high",
      modelProvider: "custom",
      config: { model_provider: "custom" }
    }, { completionTimeoutMs: 1_000 });

    for (let index = 0; index < 8 && protocol.requests.length < 5; index += 1) {
      await new Promise((resolve) => setTimeout(resolve, 0));
    }
    const sequence = protocol.requests.map((request) => request.method === "thread/goal/set"
      ? `${request.method}:${(request.params as { status: string }).status}`
      : request.method);
    expect(sequence).toEqual([
      "thread/goal/get",
      "thread/goal/set:paused",
      "thread/resume",
      "thread/settings/update",
      "thread/goal/set:active"
    ]);

    protocol.emit("notification", {
      method: "turn/started",
      params: { threadId: "thread_1", turn: { id: "turn_1" } }
    });
    protocol.emit("notification", {
      method: "item/completed",
      params: { threadId: "thread_1", turnId: "turn_1", item: { type: "agentMessage", id: "final_1", text: "done", phase: "final_answer" } }
    });
    protocol.emit("notification", {
      method: "turn/completed",
      params: { threadId: "thread_1", turn: { id: "turn_1", status: "completed", durationMs: 1, items: [] } }
    });
    protocol.emit("notification", {
      method: "thread/goal/updated",
      params: { threadId: "thread_1", goal: goal({ threadId: "thread_1", objective: "calculate pi", status: "complete" }) }
    });
    await expect(resultPromise).resolves.toMatchObject({ status: "completed" });
  });

  it("does not pause a Goal when the recovery intent cannot be persisted", async () => {
    const protocol = new FakeGoalProtocol();
    await expect(resumeCodexThreadGoal(protocol as unknown as CodexProtocolClient, {
      threadId: "thread_1", cwd: "/tmp", model: "gpt-6.1-terra", modelProvider: "custom",
      beforeGoalPause: async () => { throw new Error("storage unavailable"); }
    })).rejects.toThrow("storage unavailable");
    expect(protocol.currentGoal.status).toBe("active");
    expect(protocol.requests.map((request) => request.method)).toEqual(["thread/goal/get"]);
  });

  it("fails closed when a pause succeeds but its response is lost", async () => {
    const protocol = new FakeGoalProtocol();
    const original = protocol.request.bind(protocol);
    const intent = vi.fn();
    protocol.request = async (method, params) => {
      if (method === "thread/goal/set" && (params as { status?: string }).status === "paused") {
        await original(method, params);
        throw new Error("response lost");
      }
      return original(method, params);
    };
    const options = { threadId: "thread_1", cwd: "/tmp", model: "gpt-6.1-terra", modelProvider: "custom", beforeGoalPause: intent };
    await expect(resumeCodexThreadGoal(protocol as unknown as CodexProtocolClient, options)).rejects.toThrow("response lost");
    expect(intent).toHaveBeenCalledOnce();
    expect(protocol.currentGoal.status).toBe("paused");
    await expect(resumeCodexThreadGoal(protocol as unknown as CodexProtocolClient, {
      ...options, goalResumeWasPending: true, goalResumePausedAt: -1
    })).rejects.toMatchObject({ code: "CODEX_THREAD_GOAL_PAUSED" });
    expect(protocol.requests.filter((request) => request.method === "thread/goal/set")).toHaveLength(1);
  });

  it("waits for the current turn final answer when a terminal goal update has no turn id", async () => {
    const protocol = new FakeGoalProtocol();
    const resultPromise = runCodexThreadGoal(
      protocol as unknown as CodexProtocolClient,
      { threadId: "thread_1", cwd: "/tmp/twinny/workspaces/p2p_ou_1", objective: "calculate pi" },
      { completionTimeoutMs: 1_000 }
    );

    await Promise.resolve();
    expect(protocol.requests.map((request) => request.method)).toEqual(["thread/goal/set"]);

    protocol.emit("notification", {
      method: "turn/started",
      params: { threadId: "thread_1", turn: { id: "turn_1" } }
    });
    protocol.emit("notification", {
      method: "thread/goal/updated",
      params: {
        threadId: "thread_1",
        goal: goal({
          threadId: "thread_1",
          objective: "calculate pi",
          status: "complete"
        })
      }
    });
    protocol.emit("notification", {
      method: "item/completed",
      params: {
        threadId: "thread_1",
        turnId: "turn_1",
        item: { type: "agentMessage", id: "final_1", text: "3.14159", phase: "final_answer" }
      }
    });
    protocol.emit("notification", {
      method: "turn/completed",
      params: {
        threadId: "thread_1",
        turn: {
          id: "turn_1",
          status: "completed",
          durationMs: 1,
          items: [{ type: "agentMessage", id: "final_1", text: "3.14159", phase: "final_answer" }]
        }
      }
    });

    await expect(resultPromise).resolves.toMatchObject({
      status: "completed",
      text: "3.14159"
    });
  });

  it("ignores Codex errors from another thread while a goal is active", async () => {
    const protocol = new FakeGoalProtocol();
    const resultPromise = runCodexThreadGoal(
      protocol as unknown as CodexProtocolClient,
      { threadId: "thread_1", cwd: "/tmp/twinny/workspaces/p2p_ou_1", objective: "calculate pi" },
      { completionTimeoutMs: 1_000 }
    );

    await Promise.resolve();
    protocol.emit("notification", {
      method: "turn/started",
      params: { threadId: "thread_1", turn: { id: "turn_1" } }
    });
    protocol.emit("notification", {
      method: "error",
      params: {
        threadId: "thread_other",
        turnId: "turn_other",
        message: "other thread failed",
        willRetry: false
      }
    });
    protocol.emit("notification", {
      method: "item/completed",
      params: {
        threadId: "thread_1",
        turnId: "turn_1",
        item: { type: "agentMessage", id: "final_1", text: "3.14159", phase: "final_answer" }
      }
    });
    protocol.emit("notification", {
      method: "turn/completed",
      params: {
        threadId: "thread_1",
        turn: {
          id: "turn_1",
          status: "completed",
          durationMs: 1,
          items: [{ type: "agentMessage", id: "final_1", text: "3.14159", phase: "final_answer" }]
        }
      }
    });
    protocol.emit("notification", {
      method: "thread/goal/updated",
      params: {
        threadId: "thread_1",
        turnId: "turn_1",
        goal: goal({
          threadId: "thread_1",
          objective: "calculate pi",
          status: "complete"
        })
      }
    });

    await expect(resultPromise).resolves.toMatchObject({
      status: "completed",
      text: "3.14159"
    });
  });

  it("keeps waiting when Codex reports a retryable goal turn error", async () => {
    const protocol = new FakeGoalProtocol();
    const codexError = vi.fn();
    const resultPromise = runCodexThreadGoal(
      protocol as unknown as CodexProtocolClient,
      { threadId: "thread_1", cwd: "/tmp/twinny/workspaces/p2p_ou_1", objective: "calculate pi", onCodexError: codexError },
      { completionTimeoutMs: 1_000 }
    );

    await Promise.resolve();
    protocol.emit("notification", {
      method: "turn/started",
      params: { threadId: "thread_1", turn: { id: "turn_1" } }
    });
    protocol.emit("notification", {
      method: "error",
      params: {
        threadId: "thread_1",
        turnId: "turn_1",
        error: {
          message: "Reconnecting... 2/5",
          codexErrorInfo: {
            responseStreamDisconnected: {
              httpStatusCode: null
            }
          }
        },
        additionalDetails: "request timed out",
        willRetry: true
      }
    });
    protocol.emit("notification", {
      method: "item/completed",
      params: {
        threadId: "thread_1",
        turnId: "turn_1",
        item: { type: "agentMessage", id: "final_1", text: "3.14159", phase: "final_answer" }
      }
    });
    protocol.emit("notification", {
      method: "turn/completed",
      params: {
        threadId: "thread_1",
        turn: {
          id: "turn_1",
          status: "completed",
          durationMs: 1,
          items: [{ type: "agentMessage", id: "final_1", text: "3.14159", phase: "final_answer" }]
        }
      }
    });
    protocol.emit("notification", {
      method: "thread/goal/updated",
      params: {
        threadId: "thread_1",
        turnId: "turn_1",
        goal: goal({
          threadId: "thread_1",
          objective: "calculate pi",
          status: "complete"
        })
      }
    });

    await expect(resultPromise).resolves.toMatchObject({
      status: "completed",
      text: "3.14159"
    });
    expect(codexError).toHaveBeenCalledWith(expect.objectContaining({
      threadId: "thread_1",
      turnId: "turn_1",
      message: "Reconnecting... 2/5",
      willRetry: true,
      codexErrorInfo: "responseStreamDisconnected",
      additionalDetails: "request timed out"
    }));
  });

  it("fails with the nested Codex error message for non-retryable goal errors", async () => {
    const protocol = new FakeGoalProtocol();
    const resultPromise = runCodexThreadGoal(
      protocol as unknown as CodexProtocolClient,
      { threadId: "thread_1", cwd: "/tmp/twinny/workspaces/p2p_ou_1", objective: "calculate pi" },
      { completionTimeoutMs: 1_000 }
    );

    await Promise.resolve();
    protocol.emit("notification", {
      method: "turn/started",
      params: { threadId: "thread_1", turn: { id: "turn_1" } }
    });
    protocol.emit("notification", {
      method: "error",
      params: {
        threadId: "thread_1",
        turnId: "turn_1",
        error: { message: "terminal stream failure" },
        additionalDetails: "request timed out",
        willRetry: false
      }
    });

    await expect(resultPromise).rejects.toMatchObject({
      code: "CODEX_THREAD_GOAL_FAILED",
      message: "terminal stream failure"
    });
  });
});

function goal(values: Pick<ThreadGoal, "threadId" | "objective" | "status">): ThreadGoal {
  return {
    ...values,
    tokenBudget: null,
    tokensUsed: 0,
    timeUsedSeconds: 0,
    createdAt: 1,
    updatedAt: 1
  };
}
