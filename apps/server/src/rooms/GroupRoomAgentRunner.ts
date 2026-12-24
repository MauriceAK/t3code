// oxlint-disable effecttsgo/node-builtin-import -- SHA-256 prompt integrity hash stays a synchronous helper.
import * as NodeCrypto from "node:crypto";

import {
  CommandId,
  GroupRoomError,
  MessageId,
  ThreadId,
  type GroupRoomAgentProgressPhase,
  type GroupRoomDispatchId,
  type GroupRoomId,
  type ModelSelection,
  type OrchestrationV2TurnItem,
  type ProjectId,
  type RunId,
  type RuntimeMode,
} from "@t3tools/contracts";
import { randomUuidV4 } from "@t3tools/provider-core/server/randomUuid";
import * as Context from "effect/Context";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";

import * as ThreadLaunchService from "../orchestration-v2/ThreadLaunchService.ts";
import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as ServerConfig from "../config.ts";
import {
  extractHtmlRendersFromTurnItems,
  extractLocalImagesFromReply,
  type RoomRawImage,
} from "./roomMedia.ts";

export interface GroupRoomAgentProgressUpdate {
  readonly phase: GroupRoomAgentProgressPhase;
  readonly summary: string | null;
  readonly reasoningText: string | null;
  readonly streamingText?: string | null;
}

export interface GroupRoomAgentRunInput {
  readonly roomId: GroupRoomId;
  readonly roomTitle: string;
  readonly dispatchId: GroupRoomDispatchId;
  readonly agentHandle: string;
  readonly promptText: string;
  readonly projectId: ProjectId | null;
  readonly modelSelection: ModelSelection | null;
  readonly runtimeMode: RuntimeMode;
  readonly backingThreadId: ThreadId | null;
  readonly loadExpectedPromptHashes?: () => Effect.Effect<
    ReadonlyMap<string, string>,
    GroupRoomError
  >;
  readonly resumeRun?: { readonly threadId: ThreadId; readonly runId: RunId | null } | null;
  readonly isCancelled?: () => boolean;
  readonly onTurnStarted?: (info: {
    readonly threadId: ThreadId;
    readonly runId: RunId | null;
  }) => Effect.Effect<void>;
  readonly onInterruptFailed?: (info: {
    readonly threadId: ThreadId | null;
    readonly runId: RunId | null;
  }) => Effect.Effect<void>;
  readonly onProgress?: (progress: GroupRoomAgentProgressUpdate) => Effect.Effect<void>;
  readonly shareReasoning?: boolean;
}

export interface GroupRoomAgentRunResult {
  readonly text: string;
  readonly backingThreadId: ThreadId | null;
  readonly attachments?: ReadonlyArray<RoomRawImage>;
}

export interface GroupRoomAgentCancelInput {
  readonly roomId: GroupRoomId;
  readonly dispatchId: GroupRoomDispatchId;
  readonly projectId: ProjectId | null;
  readonly backingThreadId: ThreadId | null;
  readonly runId: RunId | null;
}

export class GroupRoomAgentRunner extends Context.Service<
  GroupRoomAgentRunner,
  {
    readonly runTurn: (
      input: GroupRoomAgentRunInput,
    ) => Effect.Effect<GroupRoomAgentRunResult, GroupRoomError>;
    readonly cancelTurn: (input: GroupRoomAgentCancelInput) => Effect.Effect<boolean>;
  }
>()("t3/rooms/GroupRoomAgentRunner") {}

const WAIT_SLICE_MS = 30_000;
const PROGRESS_POLL_INTERVAL = Duration.millis(350);
const PROGRESS_REASONING_MAX_CHARS = 3_500;
const PROGRESS_STREAMING_TEXT_MAX_CHARS = 16_000;

function summarizeTurnItemActivity(item: OrchestrationV2TurnItem): string | null {
  switch (item.type) {
    case "reasoning":
      return "Thinking...";
    case "command_execution":
      return "Running command...";
    case "file_change":
      return "Editing files...";
    case "file_search":
      return "Searching files...";
    case "web_search":
      return "Searching the web...";
    case "subagent":
      return "Running subagent...";
    case "dynamic_tool":
      return item.toolName ? `Using ${item.toolName}...` : "Using tool...";
    case "assistant_message":
      return "Writing reply...";
    default:
      return null;
  }
}

function extractProgressFromTurnItems(
  turnItems: ReadonlyArray<OrchestrationV2TurnItem>,
  runId: RunId | null,
  shareReasoning: boolean,
): GroupRoomAgentProgressUpdate | null {
  const relevant = runId === null ? turnItems : turnItems.filter((item) => item.runId === runId);
  if (relevant.length === 0) return null;

  const reasoningParts: Array<string> = [];
  let latestSummary: string | null = null;
  let latestAssistantText: string | null = null;
  let phase: GroupRoomAgentProgressPhase = "thinking";

  for (const item of relevant) {
    if (shareReasoning && item.type === "reasoning" && item.text.trim().length > 0) {
      reasoningParts.push(item.text.trim());
    }
    if (item.type === "assistant_message" && item.text.trim().length > 0) {
      latestAssistantText = item.text;
    }
    const label = summarizeTurnItemActivity(item);
    if (label !== null) {
      latestSummary = label;
      if (item.type === "assistant_message") {
        phase = "streaming";
      } else if (item.type !== "reasoning") {
        phase = "working";
      }
    }
  }

  const combinedReasoning = reasoningParts.join("\n\n").trim();
  const clippedReasoning =
    shareReasoning && combinedReasoning.length > PROGRESS_REASONING_MAX_CHARS
      ? `${combinedReasoning.slice(0, PROGRESS_REASONING_MAX_CHARS)}...`
      : shareReasoning && combinedReasoning.length > 0
        ? combinedReasoning
        : null;

  const clippedStreaming =
    latestAssistantText && latestAssistantText.length > PROGRESS_STREAMING_TEXT_MAX_CHARS
      ? `${latestAssistantText.slice(0, PROGRESS_STREAMING_TEXT_MAX_CHARS)}…`
      : latestAssistantText;

  if (latestSummary === null && clippedReasoning === null && clippedStreaming === null) return null;
  return {
    phase,
    summary: latestSummary ?? "Thinking...",
    reasoningText: clippedReasoning,
    ...(clippedStreaming !== null ? { streamingText: clippedStreaming } : {}),
  };
}

const mapRunError =
  (detail: string) =>
  <A, E, R>(effect: Effect.Effect<A, E, R>) =>
    effect.pipe(
      Effect.tapError((cause) => Effect.logWarning(detail).pipe(Effect.annotateLogs({ cause }))),
      Effect.mapError(() => new GroupRoomError({ reason: "invalid_request", detail })),
    );

function sameModelSelection(left: ModelSelection, right: ModelSelection): boolean {
  return (
    left.instanceId === right.instanceId &&
    left.model === right.model &&
    JSON.stringify(left.options ?? null) === JSON.stringify(right.options ?? null)
  );
}

function roomDispatchMessageId(roomId: GroupRoomId, dispatchId: GroupRoomDispatchId): MessageId {
  return MessageId.make(`room-msg:${encodeURIComponent(roomId)}:${encodeURIComponent(dispatchId)}`);
}

function hashPromptText(text: string): string {
  return NodeCrypto.createHash("sha256").update(text).digest("hex");
}

function hasTaintedBackingThreadContext(
  threadId: ThreadId,
  records: {
    readonly messages?: ReadonlyArray<{
      readonly id: string;
      readonly role: string;
      readonly text?: string;
      readonly attachments?: ReadonlyArray<unknown>;
      readonly context?: unknown;
    }>;
    readonly runs?: ReadonlyArray<{
      readonly id: string;
      readonly userMessageId: string;
      readonly restartContinuationOfRunId?: string | undefined;
    }>;
    readonly contextTransfers?: ReadonlyArray<{
      readonly type: string;
      readonly status: string;
      readonly targetThreadId: string;
    }>;
  },
  expectedPromptHashes?: ReadonlyMap<string, string>,
): boolean {
  const hasInboundTransfer = (records.contextTransfers ?? []).some(
    (transfer) =>
      transfer.type === "merge_back" &&
      transfer.targetThreadId === threadId &&
      (transfer.status === "pending" || transfer.status === "consumed"),
  );
  if (hasInboundTransfer) {
    return true;
  }

  const runsById = new Map((records.runs ?? []).map((run) => [run.id, run]));
  const roomContinuationMessageIds = new Set<string>();
  for (const run of records.runs ?? []) {
    if (run.restartContinuationOfRunId === undefined) continue;
    const seen = new Set<string>([run.id]);
    let cursor: string | undefined = run.restartContinuationOfRunId;
    while (cursor !== undefined && !seen.has(cursor)) {
      seen.add(cursor);
      const ancestor = runsById.get(cursor);
      if (ancestor === undefined) break;
      if (ancestor.userMessageId.startsWith("room-msg:")) {
        roomContinuationMessageIds.add(run.userMessageId);
        break;
      }
      cursor = ancestor.restartContinuationOfRunId;
    }
  }
  return (records.messages ?? []).some((message) => {
    if (message.role !== "user") return false;
    if (roomContinuationMessageIds.has(message.id)) return false;
    if (!message.id.startsWith("room-msg:")) return true;
    // Detect in-place edits to queued room prompts (attachments, context, or altered text).
    if ((message.attachments?.length ?? 0) > 0 || message.context !== undefined) {
      return true;
    }
    const expectedHash = expectedPromptHashes?.get(message.id);
    if (
      expectedHash === undefined ||
      typeof message.text !== "string" ||
      hashPromptText(message.text) !== expectedHash
    ) {
      return true;
    }
    return false;
  });
}

const makeFromOrchestration = Effect.gen(function* () {
  const threadLaunch = yield* ThreadLaunchService.ThreadLaunchService;
  const threadManagement = yield* ThreadManagementService.ThreadManagementService;

  const interruptSpecificRun = Effect.fnUntraced(function* (input: {
    readonly roomId: GroupRoomId;
    readonly projectId: ProjectId | null;
    readonly threadId: ThreadId;
    readonly runId: RunId | null;
    readonly dispatchId: GroupRoomDispatchId;
  }) {
    // Never issue an unscoped interruptThread without a specific runId, which could
    // interrupt an unrelated run active in the backing thread.
    if (input.runId === null) {
      return false;
    }

    // Resolve the thread's actual owning projectId so changing a room's project setting
    // never breaks cancellation of a run on an earlier backing thread.
    let targetProjectId = input.projectId;
    if (typeof threadManagement.getThreadRecords === "function") {
      const lookup = yield* threadManagement
        .getThreadRecords(input.threadId, [])
        .pipe(Effect.result);
      if (lookup._tag === "Success") {
        if (lookup.success.thread.deletedAt !== null) {
          return true;
        }
        targetProjectId = lookup.success.thread.projectId;
      } else if (
        lookup.failure._tag === "OrchestratorProjectionError" &&
        typeof lookup.failure.cause === "object" &&
        lookup.failure.cause !== null &&
        "_tag" in lookup.failure.cause &&
        lookup.failure.cause._tag === "ProjectionStoreThreadNotFoundError"
      ) {
        return true;
      } else if (targetProjectId === null) {
        return false;
      }
    }

    if (targetProjectId === null) {
      return false;
    }

    const cancelCommandId = CommandId.make(
      `room-cancel:${input.roomId}:${input.dispatchId}:${yield* randomUuidV4}`,
    );
    return yield* threadManagement
      .interruptThread({
        projectId: targetProjectId,
        threadId: input.threadId,
        runId: input.runId,
        followRestart: true,
        commandId: cancelCommandId,
        reason: "Stopped from group chat room",
      })
      .pipe(
        Effect.as(true),
        Effect.catch((cause) => {
          if (
            cause._tag === "ThreadManagementThreadNotFoundError" ||
            cause._tag === "ThreadManagementRunNotFoundError"
          ) {
            return Effect.succeed(true);
          }
          return Effect.logWarning("Failed to interrupt group room backing thread run.").pipe(
            Effect.annotateLogs({
              threadId: input.threadId,
              runId: input.runId,
              dispatchId: input.dispatchId,
              cause,
            }),
            Effect.as(false),
          );
        }),
      );
  });

  const resolveLiveBackingThread = Effect.fnUntraced(function* (input: {
    readonly roomId: GroupRoomId;
    readonly backingThreadId: ThreadId | null;
    readonly projectId: ProjectId;
    readonly runtimeMode: RuntimeMode;
    readonly modelSelection: ModelSelection;
    readonly dispatchId: GroupRoomDispatchId;
    readonly expectedPromptHashes: ReadonlyMap<string, string>;
  }): Effect.fn.Return<ThreadId | null, GroupRoomError> {
    if (input.backingThreadId === null) return null;
    const existing = yield* threadManagement
      .getThreadRecords(input.backingThreadId, ["messages", "runs", "contextTransfers"])
      .pipe(Effect.option);
    if (existing._tag === "None") return null;
    const thread = existing.value.thread;
    if (
      thread.deletedAt !== null ||
      thread.archivedAt !== null ||
      thread.projectId !== input.projectId ||
      hasTaintedBackingThreadContext(
        input.backingThreadId,
        existing.value,
        input.expectedPromptHashes,
      )
    ) {
      return null;
    }

    if (thread.runtimeMode !== input.runtimeMode) {
      const cmdId = CommandId.make(
        `room-mode:${input.roomId}:${input.dispatchId}:${yield* randomUuidV4}`,
      );
      yield* threadManagement
        .dispatch({
          type: "thread.runtime-mode.set",
          commandId: cmdId,
          threadId: input.backingThreadId,
          runtimeMode: input.runtimeMode,
        })
        .pipe(mapRunError("Failed to update backing thread approval mode."));
    }

    if (!sameModelSelection(thread.modelSelection, input.modelSelection)) {
      const cmdId = CommandId.make(
        `room-model:${input.roomId}:${input.dispatchId}:${yield* randomUuidV4}`,
      );
      yield* threadManagement
        .dispatch({
          type: "thread.model-selection.set",
          commandId: cmdId,
          threadId: input.backingThreadId,
          modelSelection: input.modelSelection,
        })
        .pipe(mapRunError("Failed to update backing thread model selection."));
    }

    return input.backingThreadId;
  });

  const resolveAndInterruptByDispatchMessage = Effect.fnUntraced(function* (input: {
    readonly roomId: GroupRoomId;
    readonly dispatchId: GroupRoomDispatchId;
    readonly projectId: ProjectId | null;
    readonly backingThreadId: ThreadId | null;
  }) {
    const messageId = roomDispatchMessageId(input.roomId, input.dispatchId);
    const isThreadNotFound = (cause: unknown): boolean =>
      typeof cause === "object" &&
      cause !== null &&
      "_tag" in cause &&
      cause._tag === "OrchestratorProjectionError" &&
      "cause" in cause &&
      typeof cause.cause === "object" &&
      cause.cause !== null &&
      "_tag" in cause.cause &&
      cause.cause._tag === "ProjectionStoreThreadNotFoundError";

    if (input.backingThreadId !== null && typeof threadManagement.getThreadRecords === "function") {
      const lookup = yield* threadManagement
        .getThreadRecords(input.backingThreadId, ["runs"])
        .pipe(Effect.result);
      if (lookup._tag === "Success") {
        if (lookup.success.thread.deletedAt === null) {
          const matched = lookup.success.runs.find((run) => run.userMessageId === messageId);
          if (matched !== undefined) {
            return yield* interruptSpecificRun({
              roomId: input.roomId,
              projectId: lookup.success.thread.projectId,
              threadId: input.backingThreadId,
              runId: matched.id,
              dispatchId: input.dispatchId,
            });
          }
        }
      } else if (!isThreadNotFound(lookup.failure)) {
        return false;
      }
    }

    if (
      input.projectId !== null &&
      typeof threadManagement.listProjectThreads === "function" &&
      typeof threadManagement.getThreadRecords === "function"
    ) {
      const listed = yield* threadManagement
        .listProjectThreads({ projectId: input.projectId, includeSubagents: false })
        .pipe(Effect.result);
      if (listed._tag === "Failure") {
        return false;
      }
      for (const thread of listed.success) {
        if (thread.id === input.backingThreadId) continue;
        const records = yield* threadManagement
          .getThreadRecords(thread.id, ["runs"])
          .pipe(Effect.result);
        if (records._tag === "Failure") {
          if (isThreadNotFound(records.failure)) continue;
          return false;
        }
        const matched = records.success.runs.find((run) => run.userMessageId === messageId);
        if (matched !== undefined) {
          return yield* interruptSpecificRun({
            roomId: input.roomId,
            projectId: records.success.thread.projectId,
            threadId: thread.id,
            runId: matched.id,
            dispatchId: input.dispatchId,
          });
        }
      }
    }

    return true;
  });

  const runTurn = Effect.fn("GroupRoomAgentRunner.runTurn")(function* (
    input: GroupRoomAgentRunInput,
  ) {
    if (!input.resumeRun && (input.projectId === null || input.modelSelection === null)) {
      return yield* new GroupRoomError({
        reason: "agent_not_configured",
        detail: `Configure a local project and model for @${input.agentHandle} in this room's settings before running turns.`,
      });
    }

    if (input.isCancelled?.()) {
      return yield* new GroupRoomError({
        reason: "invalid_request",
        detail: `Turn cancelled for @${input.agentHandle}.`,
      });
    }

    const commandId = CommandId.make(
      `room-dispatch:${encodeURIComponent(input.roomId)}:${encodeURIComponent(input.dispatchId)}`,
    );
    const messageId = roomDispatchMessageId(input.roomId, input.dispatchId);
    const loadFreshPromptHashes = Effect.fnUntraced(function* () {
      const hashes = new Map<string, string>(
        input.loadExpectedPromptHashes ? yield* input.loadExpectedPromptHashes() : [],
      );
      hashes.set(messageId, hashPromptText(input.promptText));
      return hashes;
    });

    const started = yield* Effect.uninterruptible(
      Effect.gen(function* () {
        if (input.isCancelled?.()) {
          return yield* new GroupRoomError({
            reason: "invalid_request",
            detail: `Turn cancelled for @${input.agentHandle}.`,
          });
        }

        let effectiveProjectId: ProjectId | null = input.projectId;
        let threadId: ThreadId;
        let runId: RunId | null;

        if (input.resumeRun) {
          threadId = input.resumeRun.threadId;
          runId = input.resumeRun.runId;
          if (typeof threadManagement.getThreadRecords === "function") {
            const lookup = yield* threadManagement
              .getThreadRecords(threadId, [])
              .pipe(Effect.result);
            if (lookup._tag === "Success") {
              effectiveProjectId = lookup.success.thread.projectId;
            } else if (effectiveProjectId === null) {
              const interrupted = yield* interruptSpecificRun({
                roomId: input.roomId,
                projectId: null,
                threadId,
                runId,
                dispatchId: input.dispatchId,
              });
              if (!interrupted && input.onInterruptFailed) {
                yield* input.onInterruptFailed({ threadId, runId });
              }
              return yield* new GroupRoomError({
                reason: "invalid_request",
                detail: `Failed to resume run for @${input.agentHandle}.`,
              });
            }
          }
          if (effectiveProjectId === null) {
            const interrupted = yield* interruptSpecificRun({
              roomId: input.roomId,
              projectId: null,
              threadId,
              runId,
              dispatchId: input.dispatchId,
            });
            if (!interrupted && input.onInterruptFailed) {
              yield* input.onInterruptFailed({ threadId, runId });
            }
            return yield* new GroupRoomError({
              reason: "agent_not_configured",
              detail: `Configure a local project for @${input.agentHandle} in this room's settings.`,
            });
          }
        } else {
          const freshPromptHashes = yield* loadFreshPromptHashes();
          const reusableThreadId = yield* resolveLiveBackingThread({
            roomId: input.roomId,
            backingThreadId: input.backingThreadId,
            projectId: input.projectId!,
            runtimeMode: input.runtimeMode,
            modelSelection: input.modelSelection!,
            dispatchId: input.dispatchId,
            expectedPromptHashes: freshPromptHashes,
          });

          let failedLaunchThreadId: ThreadId | null = null;
          const submitted = yield* Effect.gen(function* () {
            if (reusableThreadId === null) {
              const launched = yield* threadLaunch
                .launch({
                  commandId,
                  projectId: input.projectId!,
                  title: `Room: ${input.roomTitle} (@${input.agentHandle})`,
                  titleRenamed: true,
                  hiddenInThreadList: true,
                  modelSelection: input.modelSelection!,
                  runtimeMode: input.runtimeMode,
                  interactionMode: "default",
                  workspaceStrategy: { type: "root" },
                  initialMessage: {
                    messageId,
                    text: input.promptText,
                    attachments: [],
                  },
                  createdBy: "user",
                  creationSource: "web",
                })
                .pipe(
                  Effect.tapError((cause) =>
                    Effect.sync(() => {
                      if (
                        typeof cause === "object" &&
                        cause !== null &&
                        "threadId" in cause &&
                        typeof cause.threadId === "string" &&
                        cause.threadId.length > 0
                      ) {
                        failedLaunchThreadId = ThreadId.make(cause.threadId);
                      }
                    }),
                  ),
                  mapRunError(`Failed to launch backing thread for @${input.agentHandle}.`),
                );
              const matchedRun = launched.projection.runs.find(
                (run) => run.userMessageId === messageId,
              );
              if (matchedRun === undefined) {
                failedLaunchThreadId = launched.threadId;
                return yield* new GroupRoomError({
                  reason: "invalid_request",
                  detail: `Failed to identify launched run for @${input.agentHandle}.`,
                });
              }
              return {
                threadId: launched.threadId,
                runId: matchedRun.id as RunId | null,
                steeredIntoLocalRun: false,
              };
            }
            const sent = yield* threadManagement
              .sendToThread({
                projectId: input.projectId!,
                commandId,
                threadId: reusableThreadId,
                messageId,
                text: input.promptText,
                attachments: [],
                modelSelection: input.modelSelection!,
                mode: "queue",
                createdBy: "user",
                creationSource: "web",
              })
              .pipe(mapRunError(`Failed to send turn to @${input.agentHandle}.`));
            return {
              threadId: reusableThreadId,
              runId: sent.run.id as RunId | null,
              steeredIntoLocalRun: sent.run.userMessageId !== messageId,
            };
          }).pipe(Effect.result);

          if (submitted._tag === "Failure") {
            // launch/sendToThread read projections after committing the run; cancel any
            // accepted run by deterministic messageId so a post-commit read error cannot orphan it.
            const lookupThreadId =
              failedLaunchThreadId ?? reusableThreadId ?? input.backingThreadId;
            const interrupted = yield* resolveAndInterruptByDispatchMessage({
              roomId: input.roomId,
              dispatchId: input.dispatchId,
              projectId: input.projectId,
              backingThreadId: lookupThreadId,
            });
            if (!interrupted && input.onInterruptFailed) {
              yield* input.onInterruptFailed({ threadId: lookupThreadId, runId: null });
            }
            return yield* submitted.failure;
          }

          if (submitted.success.steeredIntoLocalRun) {
            return yield* new GroupRoomError({
              reason: "invalid_request",
              detail: `Turn for @${input.agentHandle} was steered into a separate local backing-thread turn; mention the agent again to reply in this room.`,
            });
          }

          threadId = submitted.success.threadId;
          runId = submitted.success.runId;
        }

        if (input.onTurnStarted) {
          yield* input.onTurnStarted({ threadId, runId });
        }

        // If Stop All arrived while the thread was launching, interrupt the accepted run immediately.
        if (input.isCancelled?.()) {
          yield* interruptSpecificRun({
            roomId: input.roomId,
            projectId: effectiveProjectId,
            threadId,
            runId,
            dispatchId: input.dispatchId,
          });
          return yield* new GroupRoomError({
            reason: "invalid_request",
            detail: `Turn cancelled for @${input.agentHandle}.`,
          });
        }

        return { effectiveProjectId: effectiveProjectId!, threadId, runId };
      }),
    );

    const { effectiveProjectId, threadId, runId } = started;

    let lastProgressDigest = "";
    const emitProgress = (update: GroupRoomAgentProgressUpdate) => {
      if (!input.onProgress) return Effect.void;
      const digest = `${update.phase}|${update.summary ?? ""}|${update.reasoningText ?? ""}|${update.streamingText ?? ""}`;
      if (digest === lastProgressDigest) return Effect.void;
      lastProgressDigest = digest;
      return input.onProgress(update).pipe(Effect.ignore);
    };

    const progressFiber =
      input.onProgress && typeof threadManagement.getThreadRecords === "function"
        ? yield* Effect.gen(function* () {
            yield* emitProgress({
              phase: "thinking",
              summary: "Thinking...",
              reasoningText: null,
            });
            while (!input.isCancelled?.()) {
              yield* Effect.sleep(PROGRESS_POLL_INTERVAL);
              if (input.isCancelled?.()) break;
              const polled = yield* threadManagement
                .getThreadRecords(threadId, ["turnItems"])
                .pipe(Effect.result);
              if (polled._tag !== "Success") continue;
              const extracted = extractProgressFromTurnItems(
                polled.success.turnItems ?? [],
                runId,
                input.shareReasoning === true,
              );
              if (extracted !== null) {
                yield* emitProgress(extracted);
              }
            }
          }).pipe(Effect.ignore, Effect.forkChild)
        : null;

    const waitLoop = Effect.gen(function* () {
      let finalRun = null;
      let timedOut = true;
      // Wait across 30s slices until the run settles or is explicitly cancelled — no hard 10m cutoff.
      while (!input.isCancelled?.()) {
        const waited = yield* threadManagement
          .waitForThread({
            projectId: effectiveProjectId,
            threadId,
            ...(runId === null ? {} : { runId }),
            timeoutMs: WAIT_SLICE_MS,
          })
          .pipe(mapRunError(`Failed while waiting for @${input.agentHandle}.`));
        finalRun = waited.run;
        timedOut = waited.timedOut;
        if (!timedOut) break;
      }
      return { finalRun, timedOut };
    }).pipe(
      Effect.ensuring(
        Effect.gen(function* () {
          if (progressFiber !== null) {
            yield* Fiber.interrupt(progressFiber);
          }
          if (input.onProgress) {
            yield* emitProgress({
              phase: "done",
              summary: null,
              reasoningText: null,
            });
          }
        }).pipe(Effect.ignore),
      ),
      Effect.onInterrupt(() =>
        interruptSpecificRun({
          roomId: input.roomId,
          projectId: effectiveProjectId,
          threadId,
          runId,
          dispatchId: input.dispatchId,
        }).pipe(Effect.asVoid),
      ),
    );

    const waitOutcome = yield* waitLoop.pipe(Effect.result);
    if (waitOutcome._tag === "Failure") {
      const interrupted = yield* interruptSpecificRun({
        roomId: input.roomId,
        projectId: effectiveProjectId,
        threadId,
        runId,
        dispatchId: input.dispatchId,
      });
      if (!interrupted && runId !== null && input.onInterruptFailed) {
        yield* input.onInterruptFailed({ threadId, runId });
      }
      return yield* waitOutcome.failure;
    }
    const { finalRun, timedOut } = waitOutcome.success;

    if (timedOut || finalRun === null) {
      const interrupted = yield* interruptSpecificRun({
        roomId: input.roomId,
        projectId: effectiveProjectId,
        threadId,
        runId,
        dispatchId: input.dispatchId,
      });
      if (!interrupted && runId !== null && input.onInterruptFailed) {
        yield* input.onInterruptFailed({ threadId, runId });
      }
      return yield* new GroupRoomError({
        reason: "invalid_request",
        detail: `Timed out waiting for @${input.agentHandle} to finish.`,
      });
    }
    if (finalRun.status === "failed") {
      return yield* new GroupRoomError({
        reason: "invalid_request",
        detail: `Turn failed for @${input.agentHandle}.`,
      });
    }
    if (finalRun.status === "interrupted" || finalRun.status === "cancelled") {
      return yield* new GroupRoomError({
        reason: "invalid_request",
        detail: `Turn cancelled for @${input.agentHandle}.`,
      });
    }
    if (finalRun.status !== "completed") {
      const interrupted = yield* interruptSpecificRun({
        roomId: input.roomId,
        projectId: effectiveProjectId,
        threadId,
        runId,
        dispatchId: input.dispatchId,
      });
      if (!interrupted && runId !== null && input.onInterruptFailed) {
        yield* input.onInterruptFailed({ threadId, runId });
      }
      return yield* new GroupRoomError({
        reason: "invalid_request",
        detail: `Turn for @${input.agentHandle} ended in unexpected state "${finalRun.status}".`,
      });
    }

    const records = yield* threadManagement
      .getThreadRecords(threadId, ["messages", "runs", "contextTransfers", "turnItems"])
      .pipe(mapRunError(`Failed to read reply from @${input.agentHandle}.`));

    // Verify finalRun belongs to this dispatch's own run (or a restart continuation of it).
    // If "Send now" steered the queued prompt into a local backing-thread turn, never publish
    // that local turn's output to the shared room.
    const runsById = new Map((records.runs ?? []).map((run) => [run.id, run]));
    const matchingRunIds = new Set<string>([finalRun.id]);
    if (runId !== null) matchingRunIds.add(runId);
    const allowedUserMessageIds = new Set<string>([messageId]);
    let ownsFinalRun = finalRun.userMessageId === messageId;
    if (!ownsFinalRun) {
      if (finalRun.restartContinuationOfRunId !== undefined) {
        allowedUserMessageIds.add(finalRun.userMessageId);
      }
      const seen = new Set<string>([finalRun.id]);
      let cursor: RunId | undefined = finalRun.restartContinuationOfRunId;
      while (cursor !== undefined && !seen.has(cursor)) {
        seen.add(cursor);
        matchingRunIds.add(cursor);
        const ancestor = runsById.get(cursor);
        if (ancestor === undefined) break;
        if (ancestor.userMessageId === messageId) {
          ownsFinalRun = true;
          break;
        }
        if (ancestor.restartContinuationOfRunId !== undefined) {
          allowedUserMessageIds.add(ancestor.userMessageId);
        }
        cursor = ancestor.restartContinuationOfRunId;
      }
    }
    if (!ownsFinalRun) {
      return yield* new GroupRoomError({
        reason: "invalid_request",
        detail: `Turn for @${input.agentHandle} was steered into a separate local backing-thread turn; mention the agent again to reply in this room.`,
      });
    }

    // Reload prompt hashes fresh before publication so concurrently queued and reordered
    // room turns cannot slip an unverified or edited prompt past a stale admission snapshot.
    const latestPromptHashes = yield* loadFreshPromptHashes();
    // Reject publishing if the backing thread has received any local user input, edited
    // room prompt, or inbound merge-back transfer, since the reply may disclose private content.
    const hasSteeredLocalInput =
      hasTaintedBackingThreadContext(threadId, records, latestPromptHashes) ||
      records.messages.some(
        (message) =>
          message.role === "user" &&
          message.runId !== null &&
          matchingRunIds.has(message.runId) &&
          !allowedUserMessageIds.has(message.id),
      );
    if (hasSteeredLocalInput) {
      return yield* new GroupRoomError({
        reason: "invalid_request",
        detail: `Turn for @${input.agentHandle} ran on a backing thread with private local input or fork context; reply was not published to this room.`,
      });
    }

    const assistantMessages = records.messages.filter(
      (message) =>
        message.role === "assistant" && message.runId !== null && matchingRunIds.has(message.runId),
    );
    const latestAssistant = assistantMessages.at(-1);
    const rawReply = latestAssistant?.text ?? "";
    const serverConfig = yield* Effect.serviceOption(ServerConfig.ServerConfig);
    const attachmentsDir = serverConfig._tag === "Some" ? serverConfig.value.attachmentsDir : null;
    const extracted = extractLocalImagesFromReply({
      text: rawReply,
      attachments: latestAssistant?.attachments,
      attachmentsDir,
    });
    const htmlCards = extractHtmlRendersFromTurnItems({
      turnItems: records.turnItems ?? [],
      matchingRunIds,
      attachmentsDir,
    });
    const combinedAttachments: ReadonlyArray<RoomRawImage> = [...htmlCards, ...extracted.images];
    // Preserve leading spaces/tabs so indented Markdown code blocks in agent replies are not stripped.
    const replyText =
      extracted.cleanedText.trim().length > 0 ? extracted.cleanedText.replace(/\s+$/, "") : "";

    return {
      text:
        replyText.length > 0
          ? replyText
          : combinedAttachments.length > 0
            ? ""
            : "(Completed with no text output.)",
      backingThreadId: threadId,
      ...(combinedAttachments.length > 0 ? { attachments: combinedAttachments } : {}),
    };
  });

  const cancelTurn = Effect.fn("GroupRoomAgentRunner.cancelTurn")(function* (
    input: GroupRoomAgentCancelInput,
  ) {
    if (input.backingThreadId !== null && input.runId !== null) {
      return yield* interruptSpecificRun({
        roomId: input.roomId,
        projectId: input.projectId,
        threadId: input.backingThreadId,
        runId: input.runId,
        dispatchId: input.dispatchId,
      });
    }
    return yield* resolveAndInterruptByDispatchMessage({
      roomId: input.roomId,
      dispatchId: input.dispatchId,
      projectId: input.projectId,
      backingThreadId: input.backingThreadId,
    });
  });

  return GroupRoomAgentRunner.of({ runTurn, cancelTurn });
});

export const layerFromOrchestration = Layer.effect(GroupRoomAgentRunner, makeFromOrchestration);
