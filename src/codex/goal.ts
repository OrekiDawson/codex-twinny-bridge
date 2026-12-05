import { TwinnyError, toErrorMessage } from "../errors.js";
import type {
  CodexAgentMessage,
  CodexErrorNotification,
  CodexRequestUserInputRequest,
  CodexThreadMode,
  CodexThreadTokenUsageUpdate,
  CodexTurnResult
} from "../types.js";
import type {
  CodexDynamicToolCallResponse,
  CodexRequestUserInputResponder,
  CodexSetThreadNameToolRequest,
  CodexTwinnyDynamicToolRequest,
  CodexSandboxPolicy
} from "./turn.js";
import {
  codexErrorMatchesRun,
  extractTotalTokens,
  handleTurnServerRequest,
  isRetryableTurnError,
  parseCodexErrorNotification
} from "./turn.js";
import type { CodexNotificationMessage, CodexProtocolClient, CodexRequestMessage } from "./protocol.js";
import { resumeCodexThread, updateCodexThreadSettings, type ThreadRuntimeOptions } from "./thread.js";

export type ThreadGoalStatus = "active" | "paused" | "blocked" | "usageLimited" | "budgetLimited" | "complete";
export type CodexGoalUpdateSource = "snapshot" | "notification";

export interface ThreadGoal {
  threadId: string;
  objective: string;
  status: ThreadGoalStatus;
  tokenBudget: number | null;
  tokensUsed: number;
  timeUsedSeconds: number;
  createdAt: number;
  updatedAt: number;
}

export interface ThreadGoalSetParams {
  threadId: string;
  objective?: string | null;
  status?: ThreadGoalStatus | null;
  tokenBudget?: number | null;
}

export interface ThreadGoalSetResponse {
  goal: ThreadGoal;
}

export interface ThreadGoalGetParams {
  threadId: string;
}

export interface ThreadGoalGetResponse {
  goal: ThreadGoal | null;
}

export interface ThreadGoalClearParams {
  threadId: string;
}

export interface GoalRunOptions {
  threadId: string;
  triggerOpenId?: string;
  cwd: string;
  model?: string;
  effort?: string | null;
  modelProvider?: string;
  sandbox?: ThreadRuntimeOptions["sandbox"];
  sandboxPolicy?: CodexSandboxPolicy;
  objective?: string;
  onTurnStarted?: (turnId: string) => Promise<void> | void;
  onAgentMessage?: (message: CodexAgentMessage) => Promise<void> | void;
  onCodexError?: (error: CodexErrorNotification) => Promise<void> | void;
  onTokenUsage?: (usage: CodexThreadTokenUsageUpdate) => Promise<void> | void;
  onGoalUpdated?: (goal: ThreadGoal, turnId: string | null, source?: CodexGoalUpdateSource) => Promise<void> | void;
  onGoalCleared?: () => Promise<void> | void;
  onRequestUserInput?: (
    request: CodexRequestUserInputRequest,
    responder: CodexRequestUserInputResponder
  ) => Promise<void> | void;
  onSetThreadName?: (request: CodexSetThreadNameToolRequest) => Promise<CodexDynamicToolCallResponse> | CodexDynamicToolCallResponse;
  onDynamicToolCall?: (request: CodexTwinnyDynamicToolRequest) => Promise<CodexDynamicToolCallResponse> | CodexDynamicToolCallResponse;
  beforeRun?: () => Promise<void>;
}

export interface GoalResumeOptions extends GoalRunOptions, ThreadRuntimeOptions {
  objective?: undefined;
  beforeThreadResume?: (threadId: string) => void;
  onThreadResumed?: (threadId: string) => void;
  afterResume?: () => Promise<boolean>;
  afterSettingsValidated?: () => Promise<void> | void;
  goalResumeWasPending?: boolean;
  goalResumePausedAt?: number;
  beforeGoalPause?: () => Promise<void> | void;
  afterGoalPaused?: (goal: ThreadGoal) => Promise<void> | void;
  afterGoalActivated?: () => Promise<void> | void;
  afterResumeSetup?: () => Promise<void> | void;
}

export interface GoalRequestOptions {
  requestTimeoutMs?: number;
  completionTimeoutMs?: number;
}

export function buildThreadGoalSetParams(options: { threadId: string; objective: string }): ThreadGoalSetParams {
  return {
    threadId: options.threadId,
    objective: options.objective,
    status: "active"
  };
}

export async function setCodexThreadGoal(
  protocol: CodexProtocolClient,
  options: { threadId: string; objective: string },
  requestOptions: GoalRequestOptions = {}
): Promise<ThreadGoal> {
  const response = await protocol.request<ThreadGoalSetResponse, ThreadGoalSetParams>(
    "thread/goal/set",
    buildThreadGoalSetParams(options),
    { timeoutMs: requestOptions.requestTimeoutMs }
  );
  return response.goal;
}

export async function getCodexThreadGoal(
  protocol: CodexProtocolClient,
  threadId: string,
  requestOptions: GoalRequestOptions = {}
): Promise<ThreadGoal | null> {
  const response = await protocol.request<ThreadGoalGetResponse, ThreadGoalGetParams>(
    "thread/goal/get",
    { threadId },
    { timeoutMs: requestOptions.requestTimeoutMs }
  );
  return response.goal;
}

export async function setCodexThreadGoalStatus(
  protocol: CodexProtocolClient,
  threadId: string,
  status: ThreadGoalStatus,
  requestOptions: GoalRequestOptions = {}
): Promise<ThreadGoal> {
  const response = await protocol.request<ThreadGoalSetResponse, ThreadGoalSetParams>(
    "thread/goal/set",
    { threadId, status },
    { timeoutMs: requestOptions.requestTimeoutMs }
  );
  return response.goal;
}

export async function clearCodexThreadGoal(
  protocol: CodexProtocolClient,
  threadId: string,
  requestOptions: GoalRequestOptions = {}
): Promise<void> {
  await protocol.request<Record<string, never>, ThreadGoalClearParams>(
    "thread/goal/clear",
    { threadId },
    { timeoutMs: requestOptions.requestTimeoutMs }
  );
}

export async function runCodexThreadGoal(
  protocol: CodexProtocolClient,
  options: GoalRunOptions,
  requestOptions: GoalRequestOptions = {}
): Promise<CodexTurnResult> {
  const accumulator = new GoalOutputAccumulator(options.threadId, options);
  const onNotification = (notification: CodexNotificationMessage): void => {
    accumulator.record(notification);
  };
  const onServerRequest = (request: CodexRequestMessage): void => {
    handleTurnServerRequest(protocol, goalOptionsAsTurnOptions(options), request);
  };

  protocol.on("notification", onNotification);
  protocol.on("serverRequest", onServerRequest);
  try {
    await options.beforeRun?.();
    if (options.objective !== undefined) {
      const goal = await setCodexThreadGoal(protocol, {
        threadId: options.threadId,
        objective: options.objective
      }, requestOptions);
      accumulator.recordGoal(goal, null, "snapshot");
    } else {
      const goal = await getCodexThreadGoal(protocol, options.threadId, requestOptions);
      if (!goal) {
        throw new TwinnyError("Goal missed after relaunching", "CODEX_THREAD_GOAL_MISSING");
      }
      accumulator.recordGoal(goal, null, "snapshot");
    }
    return await accumulator.wait(requestOptions.completionTimeoutMs);
  } catch (error) {
    throw error instanceof Error
      ? error
      : new TwinnyError(toErrorMessage(error), "CODEX_THREAD_GOAL_FAILED", error);
  } finally {
    protocol.off("notification", onNotification);
    protocol.off("serverRequest", onServerRequest);
  }
}

export async function resumeCodexThreadGoal(
  protocol: CodexProtocolClient,
  options: GoalResumeOptions,
  requestOptions: GoalRequestOptions = {}
): Promise<CodexTurnResult> {
  const accumulator = new GoalOutputAccumulator(options.threadId, options);
  let setupComplete = false;
  const onNotification = (notification: CodexNotificationMessage): void => {
    const params = notification.params;
    if (notification.method === "thread/goal/updated" && isRecord(params) &&
        params.threadId === options.threadId && isThreadGoal(params.goal) && params.goal.status === "paused") {
      if (!setupComplete) return;
      // A delayed notification for the internal pause can arrive after activation.
      // Read the current state; timestamps can have insufficient resolution to distinguish pauses.
      const readbackTurn = accumulator.captureActivationTurn();
      void getCodexThreadGoal(protocol, options.threadId, requestOptions).then((goal) => {
        // The read describes the current Goal, not the notification that triggered it.
        if (goal?.status === "paused") accumulator.recordGoalReadback(goal, readbackTurn);
      }).catch((error: unknown) => accumulator.fail(error));
      return;
    }
    accumulator.record(notification);
  };
  const onServerRequest = (request: CodexRequestMessage): void => {
    handleTurnServerRequest(protocol, goalOptionsAsTurnOptions(options), request);
  };

  protocol.on("notification", onNotification);
  protocol.on("serverRequest", onServerRequest);
  let goalWasActive = false;
  try {
    const persistedGoal = await getCodexThreadGoal(protocol, options.threadId, requestOptions);
    if (!persistedGoal) {
      throw new TwinnyError("Goal missed after relaunching", "CODEX_THREAD_GOAL_MISSING");
    }
    const isTemporaryPause = persistedGoal.status === "paused" && options.goalResumeWasPending === true &&
      options.goalResumePausedAt === persistedGoal.updatedAt;
    if (persistedGoal.status === "paused" && !isTemporaryPause) {
      throw new TwinnyError("This Goal is paused and was not resumed.", "CODEX_THREAD_GOAL_PAUSED", persistedGoal);
    }
    goalWasActive = persistedGoal.status === "active" || isTemporaryPause;
    if (goalWasActive) {
      if (!isTemporaryPause) await options.beforeGoalPause?.();
      const pausedGoal = await setCodexThreadGoalStatus(protocol, options.threadId, "paused", requestOptions);
      await options.afterGoalPaused?.(pausedGoal);
    }
    options.beforeThreadResume?.(options.threadId);
    const resumed = await resumeCodexThread(protocol, options.threadId, {
      cwd: options.cwd,
      model: options.model,
      effort: options.effort,
      modelProvider: options.modelProvider,
      config: options.config,
      sandbox: options.sandbox
    });
    options.onThreadResumed?.(resumed.thread.id);
    if (resumed.thread.id !== options.threadId) {
      throw new TwinnyError("Codex resumed a different thread; the Goal was not continued.", "CODEX_THREAD_RESUME_MISMATCH");
    }
    if (resumed.modelProvider !== options.modelProvider) {
      throw new TwinnyError("Codex resumed this Goal with a different provider; it was not continued.", "CODEX_MODEL_SETTINGS_MISMATCH");
    }
    let settingsUpdated: boolean;
    if (options.afterResume) {
      settingsUpdated = await options.afterResume();
    } else {
      await updateCodexThreadSettings(protocol, {
        threadId: options.threadId,
        model: options.model,
        effort: options.effort ?? null
      });
      settingsUpdated = true;
    }
    if (
      resumed.modelProvider !== options.modelProvider ||
      (!settingsUpdated && (resumed.model !== options.model ||
        !(resumed.reasoningEffort === (options.effort ?? null) || ((options.effort ?? null) === null &&
          (resumed.reasoningEffort === null || resumed.reasoningEffort === undefined)))))
    ) {
      throw new TwinnyError("Codex could not confirm the active model and provider for this Goal; it was not continued.", "CODEX_MODEL_SETTINGS_MISMATCH");
    }
    await options.afterSettingsValidated?.();
    if (goalWasActive) {
      accumulator.retireObservedTurns();
      const goal = await setCodexThreadGoalStatus(protocol, options.threadId, "active", requestOptions);
      accumulator.recordGoal(goal, null, "snapshot");
      await options.afterGoalActivated?.();
    } else {
      const goal = await getCodexThreadGoal(protocol, options.threadId, requestOptions);
      if (!goal) {
        throw new TwinnyError("Goal missed after relaunching", "CODEX_THREAD_GOAL_MISSING");
      }
      accumulator.recordGoal(goal, null, "snapshot");
    }
    setupComplete = true;
    await options.afterResumeSetup?.();
    return await accumulator.wait(requestOptions.completionTimeoutMs);
  } catch (error) {
    throw error instanceof Error
      ? error
      : new TwinnyError(toErrorMessage(error), "CODEX_THREAD_GOAL_FAILED", error);
  } finally {
    protocol.off("notification", onNotification);
    protocol.off("serverRequest", onServerRequest);
  }
}

class GoalOutputAccumulator {
  private readonly assistantMessages = new Map<string, string>();
  private readonly emittedAgentMessageIds = new Set<string>();
  private readonly pendingAgentMessageCallbacks: Promise<void>[] = [];
  private readonly completedTurnStatuses = new Map<string, string | undefined>();
  private completedBeforePause = new Set<string>();
  private readonly startedTurnIds = new Set<string>();
  private readonly retiredTurnIds = new Set<string>();
  private activationGeneration = 0;
  private goalStateRevision = 0;
  private agentMessageCallbackChain = Promise.resolve();
  private readonly startedAt = Date.now();
  private turnId: string | undefined;
  private finalAnswerText: string | undefined;
  private terminalGoal: ThreadGoal | undefined;
  private terminalTurnId: string | null | undefined;
  private completionError: Error | undefined;
  private resolved = false;
  private resolveWait: ((result: CodexTurnResult) => void) | undefined;
  private rejectWait: ((error: Error) => void) | undefined;

  constructor(
    private readonly threadId: string,
    private readonly callbacks: GoalRunOptions
  ) {}

  record(notification: CodexNotificationMessage): void {
    try {
      if (notification.method === "turn/started") {
        this.recordTurnStarted(notification.params);
        return;
      }
      if (notification.method === "item/completed") {
        this.recordItemCompleted(notification.params);
        return;
      }
      if (notification.method === "turn/completed") {
        this.recordTurnCompleted(notification.params);
        return;
      }
      if (notification.method === "thread/tokenUsage/updated") {
        this.recordTokenUsage(notification.params);
        return;
      }
      if (notification.method === "thread/goal/updated") {
        this.recordGoalUpdated(notification.params);
        return;
      }
      if (notification.method === "thread/goal/cleared") {
        this.recordGoalCleared(notification.params);
        return;
      }
      if (notification.method === "error") {
        this.recordError(notification.params);
      }
    } catch (error) {
      this.completionError =
        error instanceof Error ? error : new TwinnyError(toErrorMessage(error), "CODEX_THREAD_GOAL_AGGREGATION_ERROR");
      this.rejectWait?.(this.completionError);
    }
  }

  fail(error: unknown): void {
    this.completionError = error instanceof Error ? error : new TwinnyError(toErrorMessage(error), "CODEX_THREAD_GOAL_FAILED", error);
    this.rejectWait?.(this.completionError);
  }

  retireObservedTurns(): void {
    for (const id of this.completedTurnStatuses.keys()) this.retiredTurnIds.add(id);
    if (this.turnId) this.retiredTurnIds.add(this.turnId);
    this.turnId = undefined;
    this.activationGeneration += 1;
  }

  captureActivationTurn(): { generation: number; turnId: string | undefined; goalStateRevision: number } {
    return { generation: this.activationGeneration, turnId: this.turnId, goalStateRevision: this.goalStateRevision };
  }

  recordGoalReadback(
    goal: ThreadGoal,
    observed: { generation: number; turnId: string | undefined; goalStateRevision: number }
  ): void {
    if (
      observed.generation !== this.activationGeneration ||
      observed.goalStateRevision !== this.goalStateRevision ||
      (observed.turnId && this.turnId !== observed.turnId)
    ) {
      return;
    }
    this.recordGoal(goal, observed.turnId ?? null, "snapshot");
  }

  recordGoal(goal: ThreadGoal, turnId: string | null, source: CodexGoalUpdateSource = "notification"): void {
    if (goal.threadId !== this.threadId) {
      return;
    }
    this.goalStateRevision += 1;
    void Promise.resolve(this.callbacks.onGoalUpdated?.(goal, turnId, source)).catch((error: unknown) => {
      const parsedError =
        error instanceof Error ? error : new TwinnyError(toErrorMessage(error), "CODEX_THREAD_GOAL_CALLBACK_FAILED");
      this.completionError = parsedError;
      this.rejectWait?.(parsedError);
    });
    if (goal.status === "active" && this.terminalGoal?.status === "paused") {
      this.terminalGoal = undefined;
      this.terminalTurnId = undefined;
    }
    if (isTerminalGoalStatus(goal.status) || goal.status === "paused") {
      const previousPausedTurnId = this.terminalGoal?.status === "paused" ? this.terminalTurnId : null;
      if (goal.status === "paused" && this.terminalGoal?.status !== "paused") {
        this.completedBeforePause = new Set(this.completedTurnStatuses.keys());
      }
      this.terminalGoal = goal;
      // Missing identity is not proof that no turn exists. Only bind a pause
      // to an explicit ID or an observed, still-active turn.
      const observedTurnId = this.turnId;
      this.terminalTurnId = goal.status === "paused"
        ? (turnId && !this.retiredTurnIds.has(turnId) ? turnId :
          previousPausedTurnId ?? (observedTurnId && !this.completedTurnStatuses.has(observedTurnId) ? observedTurnId : null))
        : turnId ?? observedTurnId ?? null;
      this.resolveTerminalIfReady();
    }
  }

  wait(timeoutMs = 0): Promise<CodexTurnResult> {
    if (this.completionError) {
      return Promise.reject(this.completionError);
    }
    if (this.terminalGoal && this.terminalReady()) {
      return this.resolveTerminal();
    }

    return new Promise<CodexTurnResult>((resolve, reject) => {
      let timeout: NodeJS.Timeout | undefined;
      this.resolveWait = (result) => {
        if (timeout) {
          clearTimeout(timeout);
        }
        resolve(result);
      };
      this.rejectWait = (error) => {
        if (timeout) {
          clearTimeout(timeout);
        }
        reject(error);
      };

      if (timeoutMs > 0) {
        timeout = setTimeout(() => {
          reject(new TwinnyError("Timed out waiting for Codex goal completion", "CODEX_THREAD_GOAL_TIMEOUT"));
        }, timeoutMs);
      }
      this.resolveTerminalIfReady();
    });
  }

  private recordTurnStarted(params: unknown): void {
    if (!isRecord(params) || params.threadId !== this.threadId || !isRecord(params.turn)) {
      return;
    }
    const turnId = stringValue(params.turn.id);
    if (!turnId || this.retiredTurnIds.has(turnId) || this.startedTurnIds.has(turnId)) {
      return;
    }
    if (this.completedTurnStatuses.has(turnId)) {
      if (this.terminalGoal?.status === "paused" && !this.terminalTurnId && this.turnId === turnId && !this.completedBeforePause.has(turnId)) {
        this.terminalTurnId = turnId;
        this.resolveTerminalIfReady();
      }
      return;
    }
    this.startedTurnIds.add(turnId);
    this.turnId = turnId;
    if (this.terminalGoal?.status === "paused" && !this.terminalTurnId) {
      this.terminalTurnId = turnId;
    }
    void Promise.resolve(this.callbacks.onTurnStarted?.(turnId)).catch((error: unknown) => {
      const parsedError =
        error instanceof Error ? error : new TwinnyError(toErrorMessage(error), "CODEX_TURN_STARTED_CALLBACK_FAILED");
      this.completionError = parsedError;
      this.rejectWait?.(parsedError);
    });
    this.resolveTerminalIfReady();
  }

  private recordItemCompleted(params: unknown): void {
    if (!isItemCompletedParams(params) || params.threadId !== this.threadId) {
      return;
    }
    if (params.turnId) {
      if (this.retiredTurnIds.has(params.turnId)) return;
      if (!this.completedTurnStatuses.has(params.turnId)) this.turnId = params.turnId;
    }
    const item = extractAgentMessage(params.item);
    if (!item) {
      return;
    }
    this.assistantMessages.set(item.id, item.text);
    if (item.phase === "final_answer") {
      this.finalAnswerText = item.text;
    }
    this.emitAgentMessageOnce(item);
  }

  private recordTurnCompleted(params: unknown): void {
    if (!isTurnCompletedParams(params) || params.threadId !== this.threadId) {
      return;
    }
    const completedTurnId = stringValue(params.turn.id);
    if (completedTurnId) {
      if (this.retiredTurnIds.has(completedTurnId)) return;
      if (!this.turnId || this.turnId === completedTurnId) this.turnId = completedTurnId;
      this.completedTurnStatuses.set(completedTurnId, params.turn.status);
    }
    for (const item of params.turn.items ?? []) {
      const message = extractAgentMessage(item);
      if (message) {
        this.assistantMessages.set(message.id, message.text);
        if (message.phase === "final_answer") {
          this.finalAnswerText = message.text;
        }
        this.emitAgentMessageOnce(message);
      }
    }
    this.resolveTerminalIfReady();
  }

  private recordTokenUsage(params: unknown): void {
    if (!isRecord(params) || params.threadId !== this.threadId) {
      return;
    }
    const totalTokens = extractTotalTokens(params);
    if (totalTokens === undefined) {
      return;
    }
    const usage: CodexThreadTokenUsageUpdate = {
      threadId: this.threadId,
      turnId: stringValue(params.turnId),
      totalTokens,
      raw: params
    };
    void Promise.resolve(this.callbacks.onTokenUsage?.(usage)).catch((error: unknown) => {
      const parsedError =
        error instanceof Error ? error : new TwinnyError(toErrorMessage(error), "CODEX_TOKEN_USAGE_CALLBACK_FAILED");
      this.completionError = parsedError;
      this.rejectWait?.(parsedError);
    });
  }

  private recordGoalUpdated(params: unknown): void {
    if (!isRecord(params) || params.threadId !== this.threadId || !isThreadGoal(params.goal)) {
      return;
    }
    this.recordGoal(params.goal, stringValue(params.turnId) ?? null, "notification");
  }

  private recordGoalCleared(params: unknown): void {
    if (!isRecord(params) || params.threadId !== this.threadId) {
      return;
    }
    void Promise.resolve(this.callbacks.onGoalCleared?.()).catch((error: unknown) => {
      const parsedError =
        error instanceof Error ? error : new TwinnyError(toErrorMessage(error), "CODEX_THREAD_GOAL_CALLBACK_FAILED");
      this.completionError = parsedError;
      this.rejectWait?.(parsedError);
    });
    this.resolveInterrupted("Goal cleared");
  }

  private recordError(params: unknown): void {
    if (!codexErrorMatchesRun(params, { threadId: this.threadId, turnId: this.turnId })) {
      return;
    }
    const error = parseCodexErrorNotification(params);
    this.emitCodexError(error);
    if (isRetryableTurnError(params)) {
      return;
    }
    this.completionError = new TwinnyError(error.message, "CODEX_THREAD_GOAL_FAILED", params);
    this.rejectWait?.(this.completionError);
  }

  private emitAgentMessage(message: CodexAgentMessage): void {
    if (!this.callbacks.onAgentMessage) {
      return;
    }
    const pending = this.agentMessageCallbackChain
      .then(() => this.callbacks.onAgentMessage?.(message))
      .catch((error: unknown) => {
        const parsedError =
          error instanceof Error ? error : new TwinnyError(toErrorMessage(error), "CODEX_AGENT_MESSAGE_CALLBACK_FAILED");
        this.completionError = parsedError;
        this.rejectWait?.(parsedError);
      });
    this.agentMessageCallbackChain = pending.then(() => undefined);
    this.pendingAgentMessageCallbacks.push(pending);
  }

  private emitAgentMessageOnce(message: CodexAgentMessage): void {
    if (this.emittedAgentMessageIds.has(message.id)) {
      return;
    }
    this.emittedAgentMessageIds.add(message.id);
    this.emitAgentMessage(message);
  }

  private emitCodexError(error: CodexErrorNotification): void {
    void Promise.resolve(this.callbacks.onCodexError?.(error)).catch(() => undefined);
  }

  private terminalReady(): boolean {
    if (this.terminalGoal?.status === "paused" && !this.terminalTurnId) return false;
    return this.terminalTurnId === null ||
      this.terminalTurnId === undefined ||
      this.completedTurnStatuses.has(this.terminalTurnId);
  }

  private resolveTerminalIfReady(): void {
    if (!this.terminalGoal || this.resolved) {
      return;
    }
    if (this.terminalReady()) {
      if (!this.resolveWait) {
        return;
      }
      void this.resolveTerminal().then((result) => this.resolveWait?.(result), (error) => this.rejectWait?.(error));
      return;
    }
  }

  private async resolveTerminal(): Promise<CodexTurnResult> {
    if (this.resolved) {
      return this.toResult("interrupted", "Goal already resolved");
    }
    this.resolved = true;
    await Promise.all(this.pendingAgentMessageCallbacks);
    if (this.completionError) {
      throw this.completionError;
    }
    const goal = this.terminalGoal;
    if (!goal) {
      return this.toResult("interrupted", "Goal ended");
    }
    if (goal.status === "paused") {
      const status = this.terminalTurnId ? this.completedTurnStatuses.get(this.terminalTurnId) : undefined;
      if (status === "interrupted") return this.toResult("interrupted", "Goal paused");
      if (status === "completed") return this.toResult("completed");
      return this.toResult("failed", status === "failed" ? "Turn failed while Goal was paused" : "Paused Goal turn status is unknown");
    }
    return goal.status === "complete"
      ? this.toResult("completed")
      : this.toResult("failed", `Goal ended with status ${goal.status}`);
  }

  private resolveInterrupted(error: string): void {
    if (this.resolved) {
      return;
    }
    this.resolved = true;
    void Promise.all(this.pendingAgentMessageCallbacks).then(() => {
      this.resolveWait?.(this.toResult("interrupted", error));
    }, (callbackError) => {
      const parsedError =
        callbackError instanceof Error ? callbackError : new TwinnyError(toErrorMessage(callbackError), "CODEX_AGENT_MESSAGE_CALLBACK_FAILED");
      this.rejectWait?.(parsedError);
    });
  }

  private toResult(status: CodexTurnResult["status"], error?: string): CodexTurnResult {
    return {
      threadId: this.threadId,
      turnId: this.terminalGoal?.status === "paused" ? this.terminalTurnId ?? undefined : this.turnId,
      text: this.finalAnswerText ?? this.text,
      status,
      error,
      durationMs: Date.now() - this.startedAt
    };
  }

  private get text(): string {
    return Array.from(this.assistantMessages.values())
      .map((text) => text.trim())
      .filter((text) => text.length > 0)
      .join("\n\n");
  }
}

function goalOptionsAsTurnOptions(options: GoalRunOptions): {
  threadId: string;
  cwd: string;
  mode: CodexThreadMode;
  sandboxPolicy?: CodexSandboxPolicy;
  onRequestUserInput?: (
    request: CodexRequestUserInputRequest,
    responder: CodexRequestUserInputResponder
  ) => Promise<void> | void;
  onSetThreadName?: (request: CodexSetThreadNameToolRequest) => Promise<CodexDynamicToolCallResponse> | CodexDynamicToolCallResponse;
  onDynamicToolCall?: (request: CodexTwinnyDynamicToolRequest) => Promise<CodexDynamicToolCallResponse> | CodexDynamicToolCallResponse;
} {
  return {
    threadId: options.threadId,
    cwd: options.cwd,
    mode: "default",
    sandboxPolicy: options.sandboxPolicy,
    onRequestUserInput: options.onRequestUserInput,
    onSetThreadName: options.onSetThreadName,
    onDynamicToolCall: options.onDynamicToolCall
  };
}

function isTerminalGoalStatus(status: ThreadGoalStatus): boolean {
  return status === "complete" || status === "blocked" || status === "usageLimited" || status === "budgetLimited";
}

export function isThreadGoal(value: unknown): value is ThreadGoal {
  return isRecord(value) &&
    typeof value.threadId === "string" &&
    typeof value.objective === "string" &&
    isThreadGoalStatus(value.status);
}

function isThreadGoalStatus(value: unknown): value is ThreadGoalStatus {
  return value === "active" ||
    value === "paused" ||
    value === "blocked" ||
    value === "usageLimited" ||
    value === "budgetLimited" ||
    value === "complete";
}

interface ItemCompletedParams {
  threadId: string;
  turnId?: string;
  item?: unknown;
}

interface TurnCompletedParams {
  threadId: string;
  turn: {
    id?: string;
    items?: unknown[];
    status?: string;
    error?: unknown;
    durationMs?: number | null;
  };
}

function isItemCompletedParams(value: unknown): value is ItemCompletedParams {
  return isRecord(value) && typeof value.threadId === "string";
}

function isTurnCompletedParams(value: unknown): value is TurnCompletedParams {
  return isRecord(value) && typeof value.threadId === "string" && isRecord(value.turn);
}

function extractAgentMessage(item: unknown): CodexAgentMessage | undefined {
  if (!isRecord(item) || item.type !== "agentMessage") {
    return undefined;
  }
  const id = stringValue(item.id);
  const text = stringValue(item.text);
  if (!id || text === undefined) {
    return undefined;
  }
  const phase = agentMessagePhaseValue(item.phase);
  return phase === undefined ? { id, text } : { id, text, phase };
}

function agentMessagePhaseValue(value: unknown): CodexAgentMessage["phase"] | undefined {
  return value === "commentary" || value === "final_answer" ? value : undefined;
}

function stringValue(value: unknown): string | undefined {
  return typeof value === "string" ? value : undefined;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}
