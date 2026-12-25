// oxlint-disable effecttsgo/node-builtin-import -- synchronous attachment byte reads mirror attachmentStore.ts
import * as NodeFS from "node:fs";

import {
  CommandId,
  EventId,
  GUEST_MESSAGE_MAX_LENGTH,
  GUEST_NAME_MAX_LENGTH,
  GroupRoomDisplayName,
  GroupRoomError,
  GroupRoomId,
  GroupRoomTitle,
  GuestMessageId,
  MAX_GROUP_ROOM_AGENT_TURNS,
  MessageId,
  ProviderInstanceId,
  RunId,
  ThreadId,
  TurnItemId,
  type ChatAttachment,
  type GroupRoomAgentProgress,
  type GroupRoomAttachmentUpload,
  type GroupRoomDetail,
  type GroupRoomMessage,
  type ModelSelection,
  type OrchestrationMessageContext,
  type OrchestrationV2Command,
  type OrchestrationV2ConversationMessage,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2TurnItem,
  type ProjectEntry,
  type ProjectId,
  type RuntimeMode,
} from "@t3tools/contracts";
import { randomUuidV4 } from "@t3tools/provider-core/server/randomUuid";
import type { HtmlRenderReference } from "@t3tools/shared/htmlRender";
import { normalizeProjectPathForComparison } from "@t3tools/shared/path";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";
import * as SqlClient from "effect/sql/SqlClient";

import { resolveAttachmentPath, resolveAttachmentPathById } from "../attachmentStore.ts";
import * as ServerConfig from "../config.ts";
import * as EventSink from "../orchestration-v2/EventSink.ts";
import * as ProjectStore from "../orchestration-v2/ProjectStore.ts";
import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as GroupRoomService from "./GroupRoomService.ts";
import {
  materializeRoomHtmlForThread,
  materializeRoomImageForThread,
  normalizeImageMimeType,
  ROOM_MEDIA_MAX_BYTES,
  ROOM_MEDIA_MAX_PER_MESSAGE,
} from "./roomMedia.ts";
import { formatAvailableModelsSummary } from "./roomModelResolver.ts";

const NATIVE_MENTION_LINK_RE = /\[(@[a-zA-Z0-9][a-zA-Z0-9_-]{0,31})\]\([^)\s]+\)/g;

export function unwrapNativeRoomMentions(text: string): string {
  return text.replace(NATIVE_MENTION_LINK_RE, "$1");
}

function readOutgoingImageUploads(
  attachmentsDir: string | null,
  attachments: ReadonlyArray<ChatAttachment>,
): ReadonlyArray<GroupRoomAttachmentUpload> {
  if (!attachmentsDir || attachments.length === 0) return [];
  const uploads: Array<GroupRoomAttachmentUpload> = [];
  for (const att of attachments) {
    if (uploads.length >= ROOM_MEDIA_MAX_PER_MESSAGE) break;
    if (att.type !== "image") continue;
    const mime = normalizeImageMimeType(att.mimeType, att.name);
    if (!mime) continue;
    const resolved =
      resolveAttachmentPath({ attachmentsDir, attachment: att }) ??
      resolveAttachmentPathById({ attachmentsDir, attachmentId: att.id });
    if (!resolved || !NodeFS.existsSync(resolved)) continue;
    try {
      const stat = NodeFS.statSync(resolved);
      if (!stat.isFile() || stat.size === 0 || stat.size > ROOM_MEDIA_MAX_BYTES) continue;
      const bytes = NodeFS.readFileSync(resolved);
      uploads.push({
        name: att.name,
        mimeType: mime,
        dataBase64: bytes.toString("base64"),
      });
    } catch {
      continue;
    }
  }
  return uploads;
}

function sanitizeOwnerSegment(ownerName: string): string {
  return ownerName
    .replace(/[/()[\]\\]/g, " ")
    .replace(/\s+/g, " ")
    .trim();
}

export function formatAgentHeaderPill(label: string): string {
  const safeId =
    label
      .replace(/^@+/, "")
      .replace(/[^a-z0-9_-]+/gi, "-")
      .replace(/^-+|-+$/g, "")
      .slice(0, 64) || "agent";
  // `citation` gives a speech-bubble icon + purple accent on iOS (no file icon), and bold on Web.
  return `**[${label}](t3-context://v1/citation/${safeId})**`;
}

const ROOM_MENTION_TOKEN_RE = /(^|[^\w/@[`(])@([a-zA-Z0-9][a-zA-Z0-9_-]{0,31})\b/g;

export function highlightRoomMentions(
  text: string,
  knownHandles: ReadonlySet<string>,
  mode: "context-link" | "bold",
): string {
  if (knownHandles.size === 0 && !text.toLowerCase().includes("@all")) {
    return text;
  }
  return text.replace(ROOM_MENTION_TOKEN_RE, (full, prefix: string, rawHandle: string) => {
    const lower = rawHandle.toLowerCase();
    if (lower !== "all" && !knownHandles.has(lower)) {
      return full;
    }
    if (mode === "bold") {
      return `${prefix}**@${rawHandle}**`;
    }
    const safeId = rawHandle.replace(/[^a-z0-9_-]+/gi, "-").slice(0, 64) || "agent";
    return `${prefix}[@${rawHandle}](t3-context://v1/mention/${safeId})`;
  });
}

export function formatRoomMessageForThread(
  message: GroupRoomMessage,
  localMemberId: string,
  knownHandles: ReadonlySet<string> = new Set(),
): {
  readonly role: "user" | "assistant";
  readonly text: string;
  readonly guestContext?: OrchestrationMessageContext | undefined;
} {
  if (message.senderType === "human" && message.senderId === localMemberId) {
    return {
      role: "user",
      text: highlightRoomMentions(message.text, knownHandles, "context-link"),
    };
  }
  if (message.senderType === "human") {
    const trimmedName = message.senderName.trim().slice(0, GUEST_NAME_MAX_LENGTH) || "Friend";
    const highlighted = highlightRoomMentions(message.text, knownHandles, "bold");
    if (highlighted.length <= GUEST_MESSAGE_MAX_LENGTH) {
      return {
        role: "user",
        text: highlighted,
        guestContext: {
          version: 1,
          guest: {
            guestMessageId: GuestMessageId.make(message.id),
            name: trimmedName,
            text: highlighted,
          },
          records: [],
        },
      };
    }
    return { role: "assistant", text: `**${message.senderName}:** ${highlighted}` };
  }
  if (message.senderType === "agent") {
    const label = message.senderHandle ? `@${message.senderHandle}` : message.senderName;
    return {
      role: "assistant",
      text: `${formatAgentHeaderPill(label)}\n\n${message.text}`,
    };
  }
  return { role: "assistant", text: `*${message.text}*` };
}

export function makeThreadMessageEvents(input: {
  readonly eventPrefix: string;
  readonly threadId: ThreadId;
  readonly messageId: MessageId;
  readonly turnItemIdOverride?: TurnItemId | undefined;
  readonly runIdOverride?: RunId | undefined;
  readonly ordinal: number;
  readonly role: "user" | "assistant";
  readonly isSystemNotice?: boolean | undefined;
  readonly text: string;
  readonly context?: OrchestrationMessageContext | undefined;
  readonly attachments?: ReadonlyArray<ChatAttachment> | undefined;
  readonly htmlRenders?: ReadonlyArray<HtmlRenderReference> | undefined;
  readonly createdAt: string;
  readonly completedRun?:
    | {
        readonly ordinal: number;
        readonly modelSelection: ModelSelection;
        readonly completedAt: string | null;
        readonly occurredAt?: string | undefined;
      }
    | undefined;
}): ReadonlyArray<OrchestrationV2DomainEvent> {
  const at = DateTime.makeUnsafe(input.createdAt);
  const turnItemId =
    input.turnItemIdOverride ??
    TurnItemId.make(`${input.eventPrefix}:turn-item:${input.messageId}`);
  const chatAttachments = input.attachments ? [...input.attachments] : [];
  // Give every mirrored message with a run its own monotonic runId so TurnItemPositionStore
  // places user, friend, agent, and live-progress items in strict chronological order (never
  // sorting runless user messages before earlier run-backed messages) and ThreadFeed never folds
  // consecutive messages from different room participants into a work log.
  const messageRunId =
    input.runIdOverride ??
    (input.completedRun || input.role === "assistant"
      ? RunId.make(`${input.eventPrefix}:run:${input.messageId}`)
      : null);
  const common = {
    id: turnItemId,
    threadId: input.threadId,
    runId: messageRunId,
    nodeId: null,
    providerThreadId: null,
    providerTurnId: null,
    nativeItemRef: null,
    parentItemId: null,
    ordinal: input.ordinal,
    status: "completed" as const,
    title: null,
    startedAt: at,
    completedAt: at,
    updatedAt: at,
  };
  const events: Array<OrchestrationV2DomainEvent> = [];

  if (input.isSystemNotice) {
    const noticeItem: OrchestrationV2TurnItem = {
      ...common,
      type: "system_notice",
      level: "info",
      message: input.text,
    };
    events.push({
      id: EventId.make(`${input.eventPrefix}:notice-ev:${input.messageId}`),
      type: "turn-item.updated",
      threadId: input.threadId,
      occurredAt: at,
      payload: noticeItem,
    });
  } else {
    if (input.htmlRenders && input.htmlRenders.length > 0) {
      for (let i = 0; i < input.htmlRenders.length; i += 1) {
        const ref = input.htmlRenders[i]!;
        const htmlToolId = TurnItemId.make(`${input.eventPrefix}:html:${input.messageId}:${i}`);
        events.push({
          id: EventId.make(`${input.eventPrefix}:html-ev:${input.messageId}:${i}`),
          type: "turn-item.updated",
          threadId: input.threadId,
          occurredAt: at,
          payload: {
            ...common,
            id: htmlToolId,
            ordinal: Math.max(1, input.ordinal - (input.htmlRenders.length - i)),
            type: "dynamic_tool",
            toolName: "mcp__t3-code__html_render",
            title: ref.title,
            input: { title: ref.title, height: ref.height },
            output: { htmlRender: ref },
          },
        });
      }
    }

    const message: OrchestrationV2ConversationMessage = {
      createdBy: input.role === "user" ? "user" : "agent",
      creationSource: "server",
      id: input.messageId,
      threadId: input.threadId,
      runId: messageRunId,
      nodeId: null,
      role: input.role,
      text: input.text,
      ...(input.context ? { context: input.context } : {}),
      attachments: chatAttachments,
      streaming: false,
      createdAt: at,
      updatedAt: at,
    };
    const turnItem: OrchestrationV2TurnItem =
      input.role === "user"
        ? {
            ...common,
            createdBy: "user",
            creationSource: "server",
            type: "user_message",
            messageId: input.messageId,
            inputIntent: "turn_start",
            text: input.text,
            ...(input.context ? { context: input.context } : {}),
            attachments: chatAttachments,
          }
        : {
            ...common,
            type: "assistant_message",
            phase: "final_answer",
            messageId: input.messageId,
            text: input.text,
            ...(chatAttachments.length > 0 ? { attachments: chatAttachments } : {}),
            streaming: false,
          };
    events.push(
      {
        id: EventId.make(`${input.eventPrefix}:message:${input.messageId}`),
        type: "message.updated",
        threadId: input.threadId,
        occurredAt: at,
        payload: message,
      },
      {
        id: EventId.make(`${input.eventPrefix}:turn-item-ev:${input.messageId}`),
        type: "turn-item.updated",
        threadId: input.threadId,
        occurredAt: at,
        payload: turnItem,
      },
    );
  }

  if (messageRunId !== null && input.completedRun) {
    const runOccurredAt = DateTime.makeUnsafe(
      input.completedRun.occurredAt ?? input.completedRun.completedAt ?? input.createdAt,
    );
    const runCompletedAt =
      input.completedRun.completedAt !== null
        ? DateTime.makeUnsafe(input.completedRun.completedAt)
        : null;
    events.push({
      id: EventId.make(`${input.eventPrefix}:run-ev:${input.messageId}`),
      type: "run.updated",
      threadId: input.threadId,
      runId: messageRunId,
      providerInstanceId: input.completedRun.modelSelection.instanceId,
      occurredAt: runOccurredAt,
      payload: {
        id: messageRunId,
        threadId: input.threadId,
        ordinal: input.completedRun.ordinal,
        providerInstanceId: input.completedRun.modelSelection.instanceId,
        modelSelection: input.completedRun.modelSelection,
        providerThreadId: null,
        userMessageId: input.messageId,
        rootNodeId: null,
        activeAttemptId: null,
        status: "completed",
        requestedAt: runOccurredAt,
        startedAt: runOccurredAt,
        completedAt: runCompletedAt,
        checkpointId: null,
        contextHandoffId: null,
      },
    });
  }
  return events;
}

export function makeLiveProgressEvents(input: {
  readonly roomId: GroupRoomId;
  readonly dispatchId: string;
  readonly eventNonce: string;
  readonly tick: number;
  readonly threadId: ThreadId;
  readonly ordinal: number;
  readonly runOrdinal: number;
  readonly modelSelection: ModelSelection;
  readonly title: string;
  readonly text: string;
  readonly status: "running" | "completed" | "interrupted";
  readonly startedAt: DateTime.Utc;
  readonly updatedAt: DateTime.Utc;
  readonly streamingReply?:
    | {
        readonly messageId: MessageId;
        readonly turnItemId: TurnItemId;
        readonly ordinal: number;
        readonly text: string;
      }
    | undefined;
}): ReadonlyArray<OrchestrationV2DomainEvent> {
  const isDone = input.status !== "running";
  const turnItemId = TurnItemId.make(`room-live:${input.roomId}:${input.dispatchId}`);
  const runId = RunId.make(`room-live-run:${input.roomId}:${input.dispatchId}`);
  const userMessageId = MessageId.make(`room-live-msg:${input.roomId}:${input.dispatchId}`);
  const runEvent: OrchestrationV2DomainEvent = {
    id: EventId.make(
      `room-live-run-ev:${input.roomId}:${input.dispatchId}:${input.eventNonce}:${input.tick}`,
    ),
    type: "run.updated",
    threadId: input.threadId,
    runId,
    providerInstanceId: input.modelSelection.instanceId,
    occurredAt: input.updatedAt,
    payload: {
      id: runId,
      threadId: input.threadId,
      ordinal: input.runOrdinal,
      providerInstanceId: input.modelSelection.instanceId,
      modelSelection: input.modelSelection,
      providerThreadId: null,
      userMessageId,
      rootNodeId: null,
      activeAttemptId: null,
      status: input.status,
      requestedAt: input.startedAt,
      startedAt: input.startedAt,
      completedAt: input.status === "interrupted" ? input.updatedAt : null,
      checkpointId: null,
      contextHandoffId: null,
    },
  };
  const itemEvent: OrchestrationV2DomainEvent = {
    id: EventId.make(
      `room-live-ev:${input.roomId}:${input.dispatchId}:${input.eventNonce}:${input.tick}`,
    ),
    type: "turn-item.updated",
    threadId: input.threadId,
    occurredAt: input.updatedAt,
    payload: {
      id: turnItemId,
      threadId: input.threadId,
      runId,
      nodeId: null,
      providerThreadId: null,
      providerTurnId: null,
      nativeItemRef: null,
      parentItemId: null,
      ordinal: input.ordinal,
      type: "reasoning",
      title: input.title,
      text: input.text,
      streaming: !isDone,
      status: input.status,
      startedAt: input.startedAt,
      completedAt: isDone ? input.updatedAt : null,
      updatedAt: input.updatedAt,
    },
  };
  const events: Array<OrchestrationV2DomainEvent> = [runEvent, itemEvent];
  if (input.streamingReply) {
    const reply = input.streamingReply;
    const msg: OrchestrationV2ConversationMessage = {
      createdBy: "agent",
      creationSource: "server",
      id: reply.messageId,
      threadId: input.threadId,
      runId,
      nodeId: null,
      role: "assistant",
      text: reply.text,
      attachments: [],
      streaming: !isDone,
      createdAt: input.startedAt,
      updatedAt: input.updatedAt,
    };
    const replyItem: OrchestrationV2TurnItem = {
      id: reply.turnItemId,
      threadId: input.threadId,
      runId,
      nodeId: null,
      providerThreadId: null,
      providerTurnId: null,
      nativeItemRef: null,
      parentItemId: null,
      ordinal: reply.ordinal,
      type: "assistant_message",
      phase: "final_answer",
      messageId: reply.messageId,
      text: reply.text,
      streaming: !isDone,
      status: input.status,
      title: null,
      startedAt: input.startedAt,
      completedAt: isDone ? input.updatedAt : null,
      updatedAt: input.updatedAt,
    };
    events.push(
      {
        id: EventId.make(
          `room-live-reply-msg:${input.roomId}:${input.dispatchId}:${input.eventNonce}:${input.tick}`,
        ),
        type: "message.updated",
        threadId: input.threadId,
        occurredAt: input.updatedAt,
        payload: msg,
      },
      {
        id: EventId.make(
          `room-live-reply-item:${input.roomId}:${input.dispatchId}:${input.eventNonce}:${input.tick}`,
        ),
        type: "turn-item.updated",
        threadId: input.threadId,
        occurredAt: input.updatedAt,
        payload: replyItem,
      },
    );
  }
  return events;
}

interface RoomMirrorRow {
  readonly id: string;
  readonly local_project_id: string | null;
  readonly mirror_thread_id: string | null;
  readonly mirror_last_seq: number;
}

export class GroupRoomThreadBridge extends Context.Service<
  GroupRoomThreadBridge,
  {
    readonly start: () => Effect.Effect<void>;
    readonly syncRoom: (
      roomId: GroupRoomId,
      options?: {
        readonly messageIdByRoomMessageId?: ReadonlyMap<string, MessageId>;
      },
    ) => Effect.Effect<number>;
    readonly getMentionEntriesForCwd: (
      cwd: string,
      query: string,
    ) => Effect.Effect<ReadonlyArray<ProjectEntry>>;
    readonly interceptOrchestrationCommand: (
      command: OrchestrationV2Command,
    ) => Effect.Effect<{ readonly sequence: number } | null, GroupRoomError>;
  }
>()("t3/rooms/GroupRoomThreadBridge") {}

const make = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  const groupRooms = yield* GroupRoomService.GroupRoomService;
  const threadManagement = yield* ThreadManagementService.ThreadManagementService;
  const eventSink = yield* EventSink.EventSinkV2;
  const projectStore = yield* ProjectStore.ProjectStoreV2;
  const serverConfigOpt = yield* Effect.serviceOption(ServerConfig.ServerConfig);
  const providerRegistryOpt = yield* Effect.serviceOption(ProviderRegistry.ProviderRegistry);
  const attachmentsDir = Option.isSome(serverConfigOpt)
    ? serverConfigOpt.value.attachmentsDir
    : null;
  const serviceScope = yield* Effect.scope;
  const roomLocks = new Map<string, Semaphore.Semaphore>();
  const threadMaxOrdinal = new Map<string, number>();
  const threadMaxRunOrdinal = new Map<string, number>();
  const liveProgressState = new Map<
    string,
    {
      readonly roomId: GroupRoomId;
      readonly dispatchId: string;
      readonly agentHandle: string;
      readonly eventNonce: string;
      readonly threadId: ThreadId;
      readonly ordinal: number;
      readonly runOrdinal: number;
      readonly modelSelection: ModelSelection;
      readonly startedAt: DateTime.Utc;
      tick: number;
      hasReasoningText: boolean;
      lastText: string;
      lastTitle: string;
      streamingMessageId: MessageId | null;
      streamingTurnItemId: TurnItemId | null;
      streamingOrdinal: number | null;
      lastStreamingText: string;
    }
  >();
  // Short-lived handoff map so when `progress(done)` arrives ~50ms before the final agent message,
  // `syncRoomInternal` still overwrites the live-streamed bubble in place with zero duplicate flash.
  const recentStreamedReplyByHandle = new Map<
    string,
    {
      readonly messageId: MessageId;
      readonly turnItemId: TurnItemId;
      readonly runId: RunId;
      readonly runOrdinal: number;
      readonly recordedAtMs: number;
    }
  >();

  const allocateOrdinal = Effect.fn("GroupRoomThreadBridge.allocateOrdinal")(function* (
    threadId: ThreadId,
    minOrdinal = 0,
  ) {
    let current = threadMaxOrdinal.get(threadId);
    if (current === undefined) {
      const rows = yield* sql<{ readonly max_ord: number | null }>`
        SELECT MAX(ordinal) AS max_ord
        FROM orchestration_v2_turn_item_positions
        WHERE thread_id = ${threadId}
      `.pipe(Effect.orElseSucceed(() => []));
      current = rows[0]?.max_ord ?? 0;
    }
    const next = Math.max(current + 1, minOrdinal);
    threadMaxOrdinal.set(threadId, next);
    return next;
  });

  const allocateRunOrdinal = Effect.fn("GroupRoomThreadBridge.allocateRunOrdinal")(function* (
    threadId: ThreadId,
    existingRunId?: RunId,
  ) {
    if (existingRunId) {
      const existing = yield* sql<{ readonly ordinal: number }>`
        SELECT ordinal
        FROM orchestration_v2_projection_runs
        WHERE run_id = ${existingRunId}
        LIMIT 1
      `.pipe(Effect.orElseSucceed(() => []));
      if (existing[0] && existing[0].ordinal >= 1) {
        return existing[0].ordinal;
      }
    }
    let current = threadMaxRunOrdinal.get(threadId);
    if (current === undefined) {
      const rows = yield* sql<{ readonly max_ord: number | null }>`
        SELECT MAX(ordinal) AS max_ord
        FROM orchestration_v2_projection_runs
        WHERE thread_id = ${threadId}
      `.pipe(Effect.orElseSucceed(() => []));
      current = rows[0]?.max_ord ?? 0;
    }
    const next = Math.max(1, current + 1);
    threadMaxRunOrdinal.set(threadId, next);
    return next;
  });

  const finalizeLiveProgress = Effect.fn("GroupRoomThreadBridge.finalizeLiveProgress")(function* (
    roomId: GroupRoomId,
    options: {
      readonly status: "completed" | "interrupted";
      readonly agentHandle?: string | null;
    },
  ) {
    const matchHandle = options.agentHandle?.trim().toLowerCase() ?? null;
    const keysToClose: Array<string> = [];
    for (const [key, entry] of liveProgressState.entries()) {
      if (entry.roomId !== roomId) continue;
      if (matchHandle !== null && entry.agentHandle.toLowerCase() !== matchHandle) continue;
      keysToClose.push(key);
    }
    if (keysToClose.length === 0) return;
    const nowUtc = yield* DateTime.now;
    for (const key of keysToClose) {
      const state = liveProgressState.get(key);
      if (!state) continue;
      state.tick += 1;
      const title =
        options.status === "interrupted"
          ? `@${state.agentHandle}: Stopped`
          : `@${state.agentHandle}: Thought`;
      const events = makeLiveProgressEvents({
        roomId: state.roomId,
        dispatchId: state.dispatchId,
        eventNonce: state.eventNonce,
        tick: state.tick,
        threadId: state.threadId,
        ordinal: state.ordinal,
        runOrdinal: state.runOrdinal,
        modelSelection: state.modelSelection,
        title,
        text: state.lastText || title,
        status: options.status,
        startedAt: state.startedAt,
        updatedAt: nowUtc,
        ...(state.streamingMessageId && state.streamingTurnItemId && state.streamingOrdinal !== null
          ? {
              streamingReply: {
                messageId: state.streamingMessageId,
                turnItemId: state.streamingTurnItemId,
                ordinal: state.streamingOrdinal,
                text: state.lastStreamingText,
              },
            }
          : {}),
      });
      yield* eventSink.write({ events }).pipe(Effect.ignore);
      if (options.status === "completed" && state.streamingMessageId && state.streamingTurnItemId) {
        recentStreamedReplyByHandle.set(`${state.roomId}:${state.agentHandle.toLowerCase()}`, {
          messageId: state.streamingMessageId,
          turnItemId: state.streamingTurnItemId,
          runId: RunId.make(`room-live-run:${state.roomId}:${state.dispatchId}`),
          runOrdinal: state.runOrdinal,
          recordedAtMs: DateTime.toEpochMillis(nowUtc),
        });
      }
      liveProgressState.delete(key);
    }
  });

  const withRoomSyncLock = <A, E, R>(
    roomId: string,
    effect: Effect.Effect<A, E, R>,
  ): Effect.Effect<A, E, R> => {
    let lock = roomLocks.get(roomId);
    if (!lock) {
      lock = Semaphore.makeUnsafe(1);
      roomLocks.set(roomId, lock);
    }
    return lock.withPermits(1)(effect);
  };

  const appendLocalNotice = Effect.fn("GroupRoomThreadBridge.appendLocalNotice")(function* (
    roomId: GroupRoomId,
    threadId: ThreadId,
    text: string,
  ) {
    const id = MessageId.make(`room-notice:${roomId}:${yield* randomUuidV4}`);
    const now = yield* DateTime.now.pipe(Effect.map(DateTime.formatIso));
    const ordinal = yield* allocateOrdinal(threadId);
    const runOrdinal = yield* allocateRunOrdinal(threadId);
    const events = makeThreadMessageEvents({
      eventPrefix: "room-mirror",
      threadId,
      messageId: id,
      ordinal,
      role: "assistant",
      text,
      createdAt: now,
      completedRun: {
        ordinal: runOrdinal,
        modelSelection: {
          instanceId: ProviderInstanceId.make("codex"),
          model: "default",
        },
        completedAt: null,
        occurredAt: now,
      },
    });
    const stored = yield* eventSink.write({ events }).pipe(Effect.orElseSucceed(() => []));
    return stored[stored.length - 1]?.sequence ?? 0;
  });

  const ensureMirrorThread = Effect.fn("GroupRoomThreadBridge.ensureMirrorThread")(function* (
    detail: GroupRoomDetail,
    existingMirrorThreadId: string | null,
  ) {
    if (existingMirrorThreadId) {
      const check = yield* threadManagement
        .getThreadRecords(ThreadId.make(existingMirrorThreadId), [])
        .pipe(Effect.result);
      if (check._tag === "Success") {
        return ThreadId.make(existingMirrorThreadId);
      }
    }

    let projectId: ProjectId | null = detail.localConfig.projectId;
    if (!projectId) {
      const projects = yield* projectStore.list().pipe(Effect.orElseSucceed(() => []));
      projectId = projects[0]?.projectId ?? null;
    }
    if (!projectId) {
      return null;
    }

    const threadId = ThreadId.make(`room-thread-${yield* randomUuidV4}`);
    const modelSelection: ModelSelection = detail.localConfig.modelSelection ?? {
      instanceId: ProviderInstanceId.make("codex"),
      model: "default",
    };
    const runtimeMode: RuntimeMode = detail.localConfig.runtimeMode;

    const created = yield* threadManagement
      .dispatch({
        type: "thread.create",
        commandId: CommandId.make(`room-mirror-create:${detail.room.id}:${threadId}`),
        threadId,
        projectId,
        title: `💬 ${detail.room.title}`,
        titleRenamed: true,
        modelSelection,
        runtimeMode,
        interactionMode: "default",
        branch: null,
        worktreePath: null,
        createdBy: "user",
        creationSource: "server",
      })
      .pipe(Effect.result);

    if (created._tag === "Failure") {
      yield* Effect.logWarning("Failed to create group room mirror thread").pipe(
        Effect.annotateLogs({ roomId: detail.room.id, cause: created.failure }),
      );
      return null;
    }

    yield* sql`
      UPDATE group_rooms
      SET mirror_thread_id = ${threadId}, mirror_last_seq = 0
      WHERE id = ${detail.room.id}
    `.pipe(Effect.ignore);

    return threadId;
  });

  const syncRoomInternal = Effect.fn("GroupRoomThreadBridge.syncRoomInternal")(function* (
    roomId: GroupRoomId,
    options?: {
      readonly messageIdByRoomMessageId?: ReadonlyMap<string, MessageId>;
    },
  ) {
    const rows = yield* sql<RoomMirrorRow>`
      SELECT id, local_project_id, mirror_thread_id, mirror_last_seq
      FROM group_rooms
      WHERE id = ${roomId}
      LIMIT 1
    `.pipe(Effect.orElseSucceed(() => []));
    const row = rows[0];
    if (!row) return 0;

    const detailResult = yield* groupRooms.get({ roomId }).pipe(Effect.result);
    if (detailResult._tag === "Failure") return 0;
    const detail = detailResult.success;

    const threadId = yield* ensureMirrorThread(detail, row.mirror_thread_id);
    if (!threadId) return 0;

    // Keep the mirrored thread title in sync whenever anyone renames the room.
    const desiredTitle = `💬 ${detail.room.title}`;
    const threadRecord = yield* threadManagement.getThreadRecords(threadId, []).pipe(Effect.result);
    if (threadRecord._tag === "Success" && threadRecord.success.thread.title !== desiredTitle) {
      yield* threadManagement
        .dispatch({
          type: "thread.metadata.update",
          commandId: CommandId.make(`room-mirror-rename:${roomId}:${yield* randomUuidV4}`),
          threadId,
          title: desiredTitle,
        })
        .pipe(Effect.ignore);
    }

    // Reload mirror_last_seq in case ensureMirrorThread just created a fresh thread.
    const refreshedRows = yield* sql<{ readonly mirror_last_seq: number }>`
      SELECT mirror_last_seq FROM group_rooms WHERE id = ${roomId} LIMIT 1
    `.pipe(Effect.orElseSucceed(() => []));
    const lastMirroredSeq = refreshedRows[0]?.mirror_last_seq ?? 0;

    const pending = detail.messages
      .filter((msg) => msg.seq > lastMirroredSeq)
      .sort((a, b) => a.seq - b.seq);
    if (pending.length === 0) return 0;

    const knownHandles = new Set(detail.agents.map((a) => a.handle.toLowerCase()));
    let highestSeq = lastMirroredSeq;
    let lastEventSequence = 0;

    for (const msg of pending) {
      if (msg.senderType === "agent") {
        yield* finalizeLiveProgress(roomId, {
          status: "completed",
          agentHandle: msg.senderHandle ?? null,
        });
      }
      const formatted = formatRoomMessageForThread(msg, detail.room.localMemberId, knownHandles);
      const handleKey =
        msg.senderType === "agent" && msg.senderHandle
          ? `${roomId}:${msg.senderHandle.toLowerCase()}`
          : null;
      const nowUtc = yield* DateTime.now;
      let handoff: {
        readonly messageId: MessageId;
        readonly turnItemId: TurnItemId;
        readonly runId: RunId;
        readonly runOrdinal: number;
      } | null = null;
      if (handleKey) {
        const candidate = recentStreamedReplyByHandle.get(handleKey);
        if (candidate) {
          recentStreamedReplyByHandle.delete(handleKey);
          if (DateTime.toEpochMillis(nowUtc) - candidate.recordedAtMs <= 30_000) {
            handoff = candidate;
          }
        }
      }
      const overrideId = options?.messageIdByRoomMessageId?.get(msg.id);
      const messageId =
        overrideId ?? handoff?.messageId ?? MessageId.make(`room-mirror:${roomId}:${msg.seq}`);
      const ordinal = yield* allocateOrdinal(threadId, msg.seq);
      const materializedAttachments: Array<ChatAttachment> = [];
      const materializedHtmlRenders: Array<HtmlRenderReference> = [];
      if (attachmentsDir && msg.attachments && msg.attachments.length > 0) {
        for (const att of msg.attachments) {
          const media = yield* groupRooms
            .readRoomMedia({
              roomId,
              attachmentId: att.id,
              mimeType: att.mimeType,
            })
            .pipe(Effect.orElseSucceed(() => null));
          if (!media) continue;
          if (att.mimeType === "text/html" || media.mimeType === "text/html") {
            const htmlRef = materializeRoomHtmlForThread({
              attachmentsDir,
              threadId,
              attachment: att,
              bytes: media.bytes,
            });
            if (htmlRef) materializedHtmlRenders.push(htmlRef);
          } else {
            const chatAtt = materializeRoomImageForThread({
              attachmentsDir,
              threadId,
              attachment: att,
              bytes: media.bytes,
            });
            if (chatAtt) materializedAttachments.push(chatAtt);
          }
        }
      }
      const isSystemNotice = msg.senderType === "system";
      const isImagePlaceholder =
        materializedAttachments.length > 0 && msg.text.trim() === "(image)";
      const displayText = isSystemNotice
        ? msg.text
        : isImagePlaceholder
          ? formatted.role === "user"
            ? ""
            : msg.senderType === "human"
              ? `**${msg.senderName}:**`
              : formatAgentHeaderPill(`@${msg.senderHandle ?? msg.senderName}`)
          : formatted.text;
      const guestContext: OrchestrationMessageContext | undefined =
        formatted.guestContext && formatted.guestContext.guest
          ? isImagePlaceholder
            ? {
                ...formatted.guestContext,
                guest: { ...formatted.guestContext.guest, text: "" },
              }
            : formatted.guestContext
          : undefined;
      const modelSelection: ModelSelection = detail.localConfig.modelSelection ?? {
        instanceId: ProviderInstanceId.make("codex"),
        model: "default",
      };
      const shouldRecordUnreadCompletion =
        msg.senderType === "agent" ||
        (msg.senderType === "human" && msg.senderId !== detail.room.localMemberId);
      const runOrdinal = handoff?.runOrdinal ?? (yield* allocateRunOrdinal(threadId));
      const msgUtc = DateTime.makeUnsafe(msg.createdAt);
      // Clamp live arrivals up to local now so peer clock skew never hides the unread indicator.
      const effectiveAt =
        lastMirroredSeq > 0 && DateTime.toEpochMillis(nowUtc) > DateTime.toEpochMillis(msgUtc)
          ? DateTime.formatIso(nowUtc)
          : msg.createdAt;
      const completedRun = {
        ordinal: runOrdinal,
        modelSelection,
        completedAt: shouldRecordUnreadCompletion ? effectiveAt : null,
        occurredAt: effectiveAt,
      };
      const events = makeThreadMessageEvents({
        eventPrefix: handoff ? `room-mirror-final-${msg.seq}` : "room-mirror",
        threadId,
        messageId,
        ...(handoff
          ? { turnItemIdOverride: handoff.turnItemId, runIdOverride: handoff.runId }
          : {}),
        ordinal,
        role: formatted.role,
        ...(isSystemNotice ? { isSystemNotice: true } : {}),
        text: displayText,
        ...(guestContext ? { context: guestContext } : {}),
        ...(materializedAttachments.length > 0 ? { attachments: materializedAttachments } : {}),
        ...(materializedHtmlRenders.length > 0 ? { htmlRenders: materializedHtmlRenders } : {}),
        createdAt: msg.createdAt,
        completedRun,
      });
      const written = yield* eventSink.write({ events }).pipe(Effect.result);
      if (written._tag === "Failure") {
        yield* Effect.logWarning("Failed to mirror room message to thread").pipe(
          Effect.annotateLogs({ roomId, seq: msg.seq, cause: written.failure }),
        );
        break;
      }
      highestSeq = msg.seq;
      const tail = written.success[written.success.length - 1];
      if (tail) {
        lastEventSequence = tail.sequence;
      }
    }

    if (highestSeq > lastMirroredSeq) {
      yield* sql`
        UPDATE group_rooms
        SET mirror_last_seq = ${highestSeq}
        WHERE id = ${roomId} AND mirror_last_seq < ${highestSeq}
      `.pipe(Effect.ignore);
    }

    return lastEventSequence;
  });

  const syncRoom = (
    roomId: GroupRoomId,
    options?: {
      readonly messageIdByRoomMessageId?: ReadonlyMap<string, MessageId>;
    },
  ): Effect.Effect<number> => withRoomSyncLock(roomId, syncRoomInternal(roomId, options));

  const syncAllRooms = Effect.gen(function* () {
    const listed = yield* groupRooms.list().pipe(Effect.orElseSucceed(() => ({ rooms: [] })));
    for (const room of listed.rooms) {
      yield* syncRoom(room.id);
    }
  });

  const applyAgentProgress = Effect.fn("GroupRoomThreadBridge.applyAgentProgress")(function* (
    roomId: GroupRoomId,
    progress: GroupRoomAgentProgress,
  ) {
    const rows = yield* sql<{ readonly mirror_thread_id: string | null }>`
      SELECT mirror_thread_id FROM group_rooms WHERE id = ${roomId} LIMIT 1
    `.pipe(Effect.orElseSucceed(() => []));
    const mirrorIdRaw = rows[0]?.mirror_thread_id;
    if (!mirrorIdRaw) return;
    const threadId = ThreadId.make(mirrorIdRaw);

    const key = `${roomId}:${progress.dispatchId}`;
    const nowUtc = yield* DateTime.now;
    const msgAt = DateTime.makeUnsafe(progress.updatedAt);
    const at = DateTime.toEpochMillis(nowUtc) > DateTime.toEpochMillis(msgAt) ? nowUtc : msgAt;
    let state = liveProgressState.get(key);
    if (!state) {
      if (progress.phase === "done") return;
      const detailResult = yield* groupRooms.get({ roomId }).pipe(Effect.result);
      const modelSelection: ModelSelection =
        detailResult._tag === "Success" && detailResult.success.localConfig.modelSelection
          ? detailResult.success.localConfig.modelSelection
          : {
              instanceId: ProviderInstanceId.make("codex"),
              model: "default",
            };
      const runId = RunId.make(`room-live-run:${roomId}:${progress.dispatchId}`);
      const ordinal = yield* allocateOrdinal(threadId);
      const runOrdinal = yield* allocateRunOrdinal(threadId, runId);
      const eventNonce = (yield* randomUuidV4).slice(0, 8);
      state = {
        roomId,
        dispatchId: progress.dispatchId,
        agentHandle: progress.agentHandle,
        eventNonce,
        threadId,
        ordinal,
        runOrdinal,
        modelSelection,
        startedAt: at,
        tick: 0,
        hasReasoningText: false,
        lastText: "",
        lastTitle: `@${progress.agentHandle}: Thinking...`,
        streamingMessageId: null,
        streamingTurnItemId: null,
        streamingOrdinal: null,
        lastStreamingText: "",
      };
      liveProgressState.set(key, state);
    }

    state.tick += 1;
    const isDone = progress.phase === "done";
    const summaryLabel = progress.summary ?? (isDone ? "Finished" : "Thinking...");
    const title = isDone
      ? `@${progress.agentHandle}: Thought`
      : `@${progress.agentHandle}: ${summaryLabel}`;
    const incomingReasoning = progress.reasoningText?.trim() ?? "";
    let bodyText: string;
    if (incomingReasoning.length > 0) {
      state.hasReasoningText = true;
      bodyText = incomingReasoning;
    } else if (state.hasReasoningText && state.lastText.length > 0) {
      bodyText = state.lastText;
    } else if (isDone && state.lastText.length > 0) {
      bodyText = state.lastText;
    } else {
      bodyText = `@${progress.agentHandle}: ${summaryLabel}`;
    }

    state.lastText = bodyText;
    state.lastTitle = title;

    const incomingStreamText = progress.streamingText ?? "";
    if (!isDone && incomingStreamText.trim().length > 0) {
      if (!state.streamingMessageId) {
        state.streamingMessageId = MessageId.make(
          `room-live-reply:${roomId}:${progress.dispatchId}`,
        );
        state.streamingTurnItemId = TurnItemId.make(
          `room-live-reply-ti:${roomId}:${progress.dispatchId}`,
        );
        state.streamingOrdinal = yield* allocateOrdinal(threadId);
      }
      state.lastStreamingText = `${formatAgentHeaderPill(`@${progress.agentHandle}`)}\n\n${incomingStreamText}`;
    }

    const streamingReply =
      state.streamingMessageId && state.streamingTurnItemId && state.streamingOrdinal !== null
        ? {
            messageId: state.streamingMessageId,
            turnItemId: state.streamingTurnItemId,
            ordinal: state.streamingOrdinal,
            text: state.lastStreamingText,
          }
        : undefined;

    const events = makeLiveProgressEvents({
      roomId,
      dispatchId: progress.dispatchId,
      eventNonce: state.eventNonce,
      tick: state.tick,
      threadId,
      ordinal: state.ordinal,
      runOrdinal: state.runOrdinal,
      modelSelection: state.modelSelection,
      title,
      text: bodyText,
      status: isDone ? "completed" : "running",
      startedAt: state.startedAt,
      updatedAt: at,
      ...(streamingReply ? { streamingReply } : {}),
    });
    yield* eventSink.write({ events }).pipe(Effect.ignore);
    if (isDone) {
      if (state.streamingMessageId && state.streamingTurnItemId) {
        recentStreamedReplyByHandle.set(`${roomId}:${progress.agentHandle.toLowerCase()}`, {
          messageId: state.streamingMessageId,
          turnItemId: state.streamingTurnItemId,
          runId: RunId.make(`room-live-run:${roomId}:${progress.dispatchId}`),
          runOrdinal: state.runOrdinal,
          recordedAtMs: DateTime.toEpochMillis(nowUtc),
        });
      }
      liveProgressState.delete(key);
    }
  });

  const start = Effect.fn("GroupRoomThreadBridge.start")(function* () {
    // Hide any previously created room agent backing threads from user-facing thread lists.
    yield* sql`
      UPDATE orchestration_v2_projection_threads
      SET payload_json = json_set(payload_json, '$.lineage.workflowStep', json('true'))
      WHERE thread_id IN (
        SELECT backing_thread_id FROM group_rooms WHERE backing_thread_id IS NOT NULL
      )
        AND COALESCE(json_extract(payload_json, '$.lineage.workflowStep'), 0) != 1
    `.pipe(Effect.ignore);
    yield* syncAllRooms.pipe(Effect.ignore);
    yield* Stream.runForEach(groupRooms.events, (event) => {
      if (event.type === "agent_progress" && event.roomId !== null && event.progress) {
        return withRoomSyncLock(event.roomId, applyAgentProgress(event.roomId, event.progress));
      }
      return event.roomId !== null ? syncRoom(event.roomId).pipe(Effect.asVoid) : syncAllRooms;
    }).pipe(Effect.ignore, Effect.forkIn(serviceScope), Effect.asVoid);
  });

  const getMentionEntriesForCwd = Effect.fn("GroupRoomThreadBridge.getMentionEntriesForCwd")(
    function* (cwd: string, query: string) {
      const normalizedCwd = normalizeProjectPathForComparison(cwd);
      const projects = yield* projectStore.list().pipe(Effect.orElseSucceed(() => []));
      const matchingProjectIds = new Set(
        projects
          .filter((p) => normalizeProjectPathForComparison(p.workspaceRoot) === normalizedCwd)
          .map((p) => p.projectId),
      );
      if (matchingProjectIds.size === 0) return [];

      const rows = yield* sql<{ readonly id: string; readonly local_project_id: string | null }>`
        SELECT id, local_project_id FROM group_rooms WHERE local_project_id IS NOT NULL
      `.pipe(Effect.orElseSucceed(() => []));

      const roomIds = rows
        .filter(
          (row) =>
            row.local_project_id && matchingProjectIds.has(row.local_project_id as ProjectId),
        )
        .map((row) => GroupRoomId.make(row.id));
      if (roomIds.length === 0) return [];

      const normalizedQuery = query.trim().replace(/^@+/, "").toLowerCase();
      const entries: Array<ProjectEntry> = [];
      const seenHandles = new Set<string>();

      for (const roomId of roomIds) {
        const detailResult = yield* groupRooms.get({ roomId }).pipe(Effect.result);
        if (detailResult._tag === "Failure") continue;
        const detail = detailResult.success;

        for (const agent of detail.agents) {
          const handleKey = agent.handle.toLowerCase();
          if (seenHandles.has(handleKey)) continue;
          const owner = sanitizeOwnerSegment(agent.ownerDisplayName) || "Member";
          const status = agent.online ? "online" : "offline";
          const matches =
            normalizedQuery.length === 0 ||
            handleKey.includes(normalizedQuery) ||
            owner.toLowerCase().includes(normalizedQuery);
          if (!matches) continue;
          seenHandles.add(handleKey);
          entries.push({
            path: `${owner} · ${status}/@${agent.handle}`,
            kind: "file",
          });
        }

        if (
          detail.agents.length > 0 &&
          !seenHandles.has("all") &&
          (normalizedQuery.length === 0 || "all".includes(normalizedQuery))
        ) {
          seenHandles.add("all");
          entries.push({
            path: "All room agents/@all",
            kind: "file",
          });
        }
      }

      return entries;
    },
  );

  const findRoomByMirrorThread = (threadId: ThreadId) =>
    sql<{ readonly id: string }>`
      SELECT id FROM group_rooms WHERE mirror_thread_id = ${threadId} LIMIT 1
    `.pipe(
      Effect.map((rows) => (rows[0] ? Option.some(GroupRoomId.make(rows[0].id)) : Option.none())),
      Effect.orElseSucceed(() => Option.none<GroupRoomId>()),
    );

  const interceptOrchestrationCommand = Effect.fn(
    "GroupRoomThreadBridge.interceptOrchestrationCommand",
  )(function* (command: OrchestrationV2Command) {
    if (
      command.type !== "message.dispatch" &&
      command.type !== "run.interrupt" &&
      command.type !== "thread.model-selection.set" &&
      command.type !== "thread.runtime-mode.set" &&
      command.type !== "thread.metadata.update"
    ) {
      return null;
    }
    const maybeRoomId = yield* findRoomByMirrorThread(command.threadId);
    if (Option.isNone(maybeRoomId)) {
      return null;
    }
    const roomId = maybeRoomId.value;

    if (command.type === "thread.model-selection.set") {
      yield* groupRooms.updateLocalAgent({
        roomId,
        modelSelection: command.modelSelection,
      });
      // Let ThreadManagementService also update the thread's own modelSelection for the UI picker.
      return null;
    }

    if (command.type === "thread.runtime-mode.set") {
      yield* groupRooms.updateLocalAgent({
        roomId,
        runtimeMode: command.runtimeMode,
      });
      return null;
    }

    if (command.type === "thread.metadata.update") {
      if (command.title !== undefined) {
        const cleaned = command.title.replace(/^💬\s*/, "").trim();
        if (cleaned.length > 0 && cleaned.length <= 120) {
          yield* groupRooms.updatePolicy({
            roomId,
            policy: {},
            title: GroupRoomTitle.make(cleaned),
          });
        }
      }
      return null;
    }

    if (command.type === "run.interrupt") {
      yield* groupRooms.stopAll({ roomId });
      yield* withRoomSyncLock(roomId, finalizeLiveProgress(roomId, { status: "interrupted" }));
      const sequence = yield* syncRoom(roomId);
      return { sequence };
    }

    if (command.modelSelection !== undefined) {
      yield* groupRooms
        .updateLocalAgent({
          roomId,
          modelSelection: command.modelSelection,
        })
        .pipe(Effect.ignore);
    }

    const outgoingAttachments = readOutgoingImageUploads(attachmentsDir, command.attachments);

    const text = unwrapNativeRoomMentions(command.text).trim();
    if (!text && outgoingAttachments.length === 0) {
      return { sequence: 0 };
    }

    const lower = text.toLowerCase();
    if (lower.startsWith("/new ")) {
      const newTitle = text.slice("/new ".length).trim();
      if (newTitle.length === 0 || newTitle.length > 120) {
        const sequence = yield* appendLocalNotice(
          roomId,
          command.threadId,
          "Usage: `/new Room Name` (1-120 characters).",
        );
        return { sequence };
      }
      const current = yield* groupRooms.get({ roomId });
      const localMember = current.members.find((m) => m.id === current.room.localMemberId);
      const displayName = GroupRoomDisplayName.make(localMember?.displayName ?? "Host");
      const created = yield* groupRooms.create({
        title: GroupRoomTitle.make(newTitle),
        displayName,
        agentHandle: current.room.localAgentHandle,
        projectId: current.localConfig.projectId,
        modelSelection: current.localConfig.modelSelection,
        runtimeMode: current.localConfig.runtimeMode,
        hostUrl: current.room.hostUrl,
      });
      yield* syncRoom(created.room.id);
      const invite = yield* groupRooms.createInvite({
        roomId: created.room.id,
        hostUrl: current.room.hostUrl,
        maxUses: 10,
        expiresInHours: 168,
      });
      const sequence = yield* appendLocalNotice(
        roomId,
        command.threadId,
        `Created **💬 ${newTitle}** (now in your thread list).\nInvite code (valid 7d, 10 uses):\n\`\`\`\n${invite.inviteCode}\n\`\`\``,
      );
      return { sequence };
    }
    if (lower.startsWith("/join ")) {
      const inviteCode = text.slice("/join ".length).trim();
      if (!inviteCode.startsWith("t3room:")) {
        const sequence = yield* appendLocalNotice(
          roomId,
          command.threadId,
          "Usage: `/join t3room:...`",
        );
        return { sequence };
      }
      const current = yield* groupRooms.get({ roomId });
      const localMember = current.members.find((m) => m.id === current.room.localMemberId);
      const displayName = GroupRoomDisplayName.make(localMember?.displayName ?? "Member");
      const joined = yield* groupRooms.join({
        inviteCode,
        displayName,
        agentHandle: current.room.localAgentHandle,
        projectId: current.localConfig.projectId,
        modelSelection: current.localConfig.modelSelection,
        runtimeMode: current.localConfig.runtimeMode,
      });
      yield* syncRoom(joined.room.id);
      const sequence = yield* appendLocalNotice(
        roomId,
        command.threadId,
        `Joined **💬 ${joined.room.title}** (now in your thread list).`,
      );
      return { sequence };
    }
    if (lower.startsWith("/rename ")) {
      const nextTitle = text.slice("/rename ".length).trim();
      if (nextTitle.length === 0 || nextTitle.length > 120) {
        const sequence = yield* appendLocalNotice(
          roomId,
          command.threadId,
          "Usage: `/rename New Room Name` (1-120 characters).",
        );
        return { sequence };
      }
      yield* groupRooms.updatePolicy({
        roomId,
        policy: {},
        title: GroupRoomTitle.make(nextTitle),
      });
      const sequence = yield* appendLocalNotice(
        roomId,
        command.threadId,
        `Renamed group chat to **${nextTitle}** for everyone.`,
      );
      return { sequence };
    }
    if (lower === "/reasoning on" || lower === "/reasoning off") {
      const enabled = lower === "/reasoning on";
      yield* groupRooms.updateLocalAgent({ roomId, shareReasoning: enabled });
      const sequence = yield* appendLocalNotice(
        roomId,
        command.threadId,
        enabled
          ? "Reasoning text sharing is now **ON** for your agent in this room (status labels + thinking text)."
          : "Reasoning text sharing is now **OFF** for your agent in this room (status labels only, e.g. Running command...).",
      );
      return { sequence };
    }
    if (lower === "/model" || lower.startsWith("/model ")) {
      const rawArgs = text.slice("/model".length).trim();
      if (rawArgs.length === 0) {
        const detail = yield* groupRooms.get({ roomId });
        const providers = Option.isSome(providerRegistryOpt)
          ? yield* providerRegistryOpt.value.getProviders
          : [];
        const agentLines = detail.agents.map(
          (a) =>
            `- **@${a.handle}** (${a.ownerDisplayName}): ${a.modelLabel ?? "default"} · ${a.online ? "online" : "offline"}`,
        );
        const sequence = yield* appendLocalNotice(
          roomId,
          command.threadId,
          `**Room agents:**\n${agentLines.join("\n")}\n\n**Your local models:**\n${formatAvailableModelsSummary(providers)}\n\nUsage: \`/model <name>\` (your agent) or \`/model @handle <name>\` (any agent).`,
        );
        return { sequence };
      }
      let targetHandle: string | null = null;
      let modelQuery = rawArgs;
      const mentionMatch = /^@([a-zA-Z0-9][a-zA-Z0-9_-]{0,31})\s+(.+)$/.exec(rawArgs);
      if (mentionMatch) {
        targetHandle = mentionMatch[1] ?? null;
        modelQuery = (mentionMatch[2] ?? "").trim();
      }
      const res = yield* groupRooms.requestAgentModelChange({
        roomId,
        ...(targetHandle ? { agentHandle: targetHandle } : {}),
        modelQuery,
      });
      if (res.applied && res.modelSelection) {
        yield* threadManagement
          .dispatch({
            type: "thread.model-selection.set",
            commandId: CommandId.make(`room-mirror-model:${roomId}:${yield* randomUuidV4}`),
            threadId: command.threadId,
            modelSelection: res.modelSelection,
          })
          .pipe(Effect.ignore);
      }
      yield* syncRoom(roomId);
      const sequence = yield* appendLocalNotice(roomId, command.threadId, res.message);
      return { sequence };
    }
    if (lower === "/fuse" || lower.startsWith("/fuse ")) {
      const arg = text.slice("/fuse".length).trim().toLowerCase();
      if (arg.length === 0) {
        const current = yield* groupRooms.get({ roomId });
        const sequence = yield* appendLocalNotice(
          roomId,
          command.threadId,
          `Agent loop fuse is currently **${current.policy.maxConsecutiveAgentTurns}** consecutive agent turns. Use \`/fuse 25\` or \`/fuse off\` (sets ${MAX_GROUP_ROOM_AGENT_TURNS}).`,
        );
        return { sequence };
      }
      const nextLimit =
        arg === "off" || arg === "max"
          ? MAX_GROUP_ROOM_AGENT_TURNS
          : /^\d+$/.test(arg)
            ? Number.parseInt(arg, 10)
            : Number.NaN;
      if (!Number.isInteger(nextLimit) || nextLimit < 1 || nextLimit > MAX_GROUP_ROOM_AGENT_TURNS) {
        const sequence = yield* appendLocalNotice(
          roomId,
          command.threadId,
          `Usage: \`/fuse <1-${MAX_GROUP_ROOM_AGENT_TURNS}>\` or \`/fuse off\`.`,
        );
        return { sequence };
      }
      yield* groupRooms.updatePolicy({
        roomId,
        policy: { maxConsecutiveAgentTurns: nextLimit },
      });
      const sequence = yield* appendLocalNotice(
        roomId,
        command.threadId,
        arg === "off" || arg === "max"
          ? `Agent loop fuse raised to max (**${nextLimit}** consecutive turns).`
          : `Agent loop fuse set to **${nextLimit}** consecutive agent turns.`,
      );
      return { sequence };
    }
    if (lower === "/stop") {
      const res = yield* groupRooms.stopAll({ roomId });
      let sequence = yield* syncRoom(roomId);
      if (sequence === 0) {
        sequence = yield* appendLocalNotice(
          roomId,
          command.threadId,
          `Stopped active agent turns (${res.cancelledCount} cancelled).`,
        );
      }
      return { sequence };
    }

    if (lower === "/continue") {
      const res = yield* groupRooms.continueChain({ roomId });
      let sequence = yield* syncRoom(roomId);
      if (sequence === 0) {
        sequence = yield* appendLocalNotice(
          roomId,
          command.threadId,
          res.resumedCount > 0
            ? "Continued paused agent chain."
            : "No paused agent chain to continue.",
        );
      }
      return { sequence };
    }

    if (lower === "/invite") {
      const invite = yield* groupRooms.createInvite({ roomId, maxUses: 10, expiresInHours: 168 });
      const sequence = yield* appendLocalNotice(
        roomId,
        command.threadId,
        `Invite code (valid 7d, 10 uses):\n\`\`\`\n${invite.inviteCode}\n\`\`\``,
      );
      return { sequence };
    }

    if (lower === "/members") {
      const detail = yield* groupRooms.get({ roomId });
      const lines = detail.agents.map(
        (agent) =>
          `- **@${agent.handle}** (${agent.ownerDisplayName}): ${agent.online ? "online" : "offline"}${agent.modelLabel ? ` · ${agent.modelLabel}` : ""}`,
      );
      const sequence = yield* appendLocalNotice(
        roomId,
        command.threadId,
        lines.length > 0 ? `**Room agents:**\n${lines.join("\n")}` : "No agents in room.",
      );
      return { sequence };
    }

    const sent = yield* groupRooms.sendMessage({
      roomId,
      text: text || "(image)",
      ...(outgoingAttachments.length > 0 ? { attachments: outgoingAttachments } : {}),
    });
    const sequence = yield* syncRoom(roomId, {
      messageIdByRoomMessageId: new Map([[sent.messageId, command.messageId]]),
    });
    return { sequence };
  });

  return GroupRoomThreadBridge.of({
    start,
    syncRoom,
    getMentionEntriesForCwd,
    interceptOrchestrationCommand,
  });
});

export const layer = Layer.effect(GroupRoomThreadBridge, make);
