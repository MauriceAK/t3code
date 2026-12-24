// oxlint-disable effecttsgo/node-builtin-import -- SHA-256 token hashing and timingSafeEqual stay synchronous helpers.
import * as NodeCrypto from "node:crypto";

import {
  DEFAULT_GROUP_ROOM_INVITE_MAX_USES,
  DEFAULT_GROUP_ROOM_INVITE_TTL_HOURS,
  DEFAULT_GROUP_ROOM_POLICY,
  GROUP_ROOM_INVITE_PREFIX,
  GROUP_ROOM_PEER_ROUTE_PREFIX,
  GroupRoomAgentId,
  GroupRoomAttachment,
  GroupRoomDispatchId,
  GroupRoomError,
  GroupRoomId,
  GroupRoomInvitePayload,
  GroupRoomMemberId,
  GroupRoomMessageId,
  GroupRoomPeerJoinResponse,
  GroupRoomPeerMessageRequest,
  GroupRoomPeerSnapshot,
  GroupRoomPeerStreamFrame,
  GroupRoomPolicy,
  ModelSelection,
  ProjectId,
  RuntimeMode,
  ThreadId,
  type GroupRoomAgent,
  type GroupRoomConnectionStatus,
  type GroupRoomContinueChainInput,
  type GroupRoomContinueChainResult,
  type GroupRoomCreateInput,
  type GroupRoomCreateInviteInput,
  type GroupRoomCreateInviteResult,
  type GroupRoomDetail,
  type GroupRoomEvent,
  type GroupRoomGetInput,
  type GroupRoomJoinInput,
  type GroupRoomLeaveInput,
  type GroupRoomLeaveResult,
  type GroupRoomListResult,
  type GroupRoomLocalAgentConfig,
  type GroupRoomMember,
  type GroupRoomMessage,
  type GroupRoomPeerControlRequest,
  type GroupRoomPeerDispatchPayload,
  type GroupRoomPeerJoinRequest,
  type GroupRoomRevokeMemberInput,
  type GroupRoomRevokeMemberResult,
  type GroupRoomSendMessageInput,
  type GroupRoomSendMessageResult,
  type GroupRoomStopAllInput,
  type GroupRoomStopAllResult,
  type GroupRoomSummary,
  type GroupRoomUpdateLocalAgentInput,
  type GroupRoomUpdatePolicyInput,
  type RunId,
} from "@t3tools/contracts";
import { randomUuidV4 } from "@t3tools/provider-core/server/randomUuid";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as PubSub from "effect/PubSub";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";
import { FetchHttpClient, HttpClient, HttpClientRequest } from "effect/http";
import * as SqlClient from "effect/sql/SqlClient";

import { base64UrlDecodeUtf8, base64UrlEncode } from "../auth/utils.ts";
import * as ServerConfig from "../config.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as GroupRoomAgentRunner from "./GroupRoomAgentRunner.ts";
import {
  fallbackRoomMediaRoot,
  normalizeRoomMediaMimeType,
  readRoomMediaFile,
  ROOM_MEDIA_MAX_BYTES,
  ROOM_MEDIA_MAX_PER_MESSAGE,
  saveRoomMediaFile,
  type RoomRawImage,
} from "./roomMedia.ts";
import {
  formatAvailableModelsSummary,
  resolveModelSelectionFromProviders,
} from "./roomModelResolver.ts";
import { buildRoomAgentPrompt, normalizeAgentHandle, routeRoomMessage } from "./roomRouter.ts";

const PEER_QUEUE_CAPACITY = 64;
const MAX_GROUP_ROOM_MEMBERS = 64;
const SNAPSHOT_MESSAGE_LIMIT = 500;
const DELTA_PAGE_SIZE = 50;
const SNAPSHOT_MAX_BYTES = 256 * 1024;
const PEER_STREAM_FRAME_MAX_BYTES = 512 * 1024;
const PEER_DISPATCH_MAX_BYTES = SNAPSHOT_MAX_BYTES;
const MIN_MESSAGE_HEADROOM_BYTES = 16 * 1024;
const AGENT_LAST_ERROR_MAX_CHARS = 1024;
const PEER_POST_TIMEOUT = Duration.seconds(15);
// Host SSE emits `: ping` heartbeats every 20s; fail stalled connections after 45s of silence.
const PEER_STREAM_IDLE_TIMEOUT = Duration.seconds(45);
const PEER_RESPONSE_MAX_BYTES = 1024 * 1024;
const PEER_REQUEST_MAX_BYTES = 240 * 1024;
// Every message accepted by the host must fit inside a 512 KiB peer delta frame alongside a
// compacted 64-member roster so joined peers can always retrieve the complete message text.
const HOST_MESSAGE_MAX_SERIALIZED_BYTES = 384 * 1024;
const COMPLETED_DISPATCH_CACHE_LIMIT = 500;
const DISPATCH_EXPIRY_DURATION = Duration.minutes(15);
const isGroupRoomError = Schema.is(GroupRoomError);

interface RoomRow {
  readonly id: string;
  readonly title: string;
  readonly role: "host" | "joined";
  readonly host_url: string | null;
  readonly member_token: string | null;
  readonly local_member_id: string;
  readonly local_agent_id: string;
  readonly local_project_id: string | null;
  readonly local_model_selection_json: string | null;
  readonly local_runtime_mode: string;
  readonly share_reasoning: number;
  readonly backing_thread_id: string | null;
  readonly policy_json: string;
  readonly policy_version: number;
  readonly state_version: number;
  readonly active_chain_id: string | null;
  readonly last_seq: number;
  readonly created_at: string;
  readonly updated_at: string;
}

interface InviteRow {
  readonly id: string;
  readonly room_id: string;
  readonly secret_hash: string;
  readonly expires_at: string;
  readonly max_uses: number;
  readonly uses: number;
  readonly revoked_at: string | null;
  readonly created_at: string;
}

interface ChainRow {
  readonly room_id: string;
  readonly id: string;
  readonly consecutive_agent_turns: number;
  readonly paused_by_fuse: number;
  readonly paused_pending_targets_json: string;
  readonly pause_token: string | null;
  readonly updated_at: string;
}

interface MemberRow {
  readonly room_id: string;
  readonly id: string;
  readonly role: "host" | "member";
  readonly display_name: string;
  readonly token_hash: string | null;
  readonly online?: number | undefined;
  readonly joined_at: string;
}

interface AgentRow {
  readonly room_id: string;
  readonly id: string;
  readonly handle: string;
  readonly display_name: string;
  readonly owner_member_id: string;
  readonly status: "idle" | "running" | "error";
  readonly model_label: string | null;
  readonly last_error: string | null;
  readonly last_seen_seq: number;
}

interface MessageRow {
  readonly room_id: string;
  readonly seq: number;
  readonly id: string;
  readonly sender_type: "human" | "agent" | "system";
  readonly sender_id: string;
  readonly sender_name: string;
  readonly sender_handle: string | null;
  readonly text: string;
  readonly mentions_json: string;
  readonly attachments_json?: string;
  readonly chain_id: string | null;
  readonly hop_count: number;
  readonly created_at: string;
}

interface DispatchRow {
  readonly room_id: string;
  readonly id: string;
  readonly chain_id: string;
  readonly target_agent_id: string;
  readonly trigger_message_id: string;
  readonly hop_count: number;
  readonly prompt_text: string;
  readonly delivered_up_to_seq: number;
  readonly status: string;
  readonly created_at: string;
  readonly completed_at: string | null;
}

interface PeerOutboxRow {
  readonly room_id: string;
  readonly dispatch_id: string;
  readonly kind: "agent_reply" | "agent_error";
  readonly payload_text: string;
  readonly attachments_json?: string;
  readonly created_at: string;
}

interface LocalDispatchRow {
  readonly room_id: string;
  readonly dispatch_id: string;
  readonly status: "started" | "cancelling" | "completed" | "cancelled";
  readonly project_id: string | null;
  readonly fallback_thread_id: string | null;
  readonly thread_id: string | null;
  readonly run_id: string | null;
  readonly prompt_hash: string | null;
  readonly updated_at: string;
}

type PeerQueueItem = GroupRoomPeerStreamFrame | null;

interface ActiveLocalDispatch {
  readonly roomId: GroupRoomId;
  readonly dispatchId: GroupRoomDispatchId;
  fiber: Fiber.Fiber<void, never> | null;
  threadId: ThreadId | null;
  runId: RunId | null;
  cancelled: boolean;
  cancelPending: boolean;
}

interface PendingDispatchOutboxItem {
  readonly isHostLocal: boolean;
  readonly ownerMemberId: GroupRoomMemberId;
  readonly payload: GroupRoomPeerDispatchPayload;
}

const StringArrayJson = Schema.fromJsonString(Schema.Array(Schema.String));
const PolicyJson = Schema.fromJsonString(GroupRoomPolicy);
const ModelSelectionJson = Schema.fromJsonString(ModelSelection);
const InvitePayloadJson = Schema.fromJsonString(GroupRoomInvitePayload);
const PeerSnapshotJson = Schema.fromJsonString(GroupRoomPeerSnapshot);
const PeerJoinResponseJson = Schema.fromJsonString(GroupRoomPeerJoinResponse);
const PeerMessageRequestJson = Schema.fromJsonString(GroupRoomPeerMessageRequest);
const PeerStreamFrameJson = Schema.fromJsonString(GroupRoomPeerStreamFrame);
const PeerErrorBodyJson = Schema.fromJsonString(
  Schema.Struct({
    message: Schema.optionalKey(Schema.String),
    detail: Schema.optionalKey(Schema.String),
  }),
);
const PeerStopAllResponseJson = Schema.fromJsonString(
  Schema.Struct({
    ok: Schema.Literal(true),
    cancelledDispatchIds: Schema.optionalKey(Schema.Array(GroupRoomDispatchId)),
  }),
);
const PeerUpdatePolicyResponseJson = Schema.fromJsonString(
  Schema.Struct({
    ok: Schema.Literal(true),
    policy: Schema.optionalKey(GroupRoomPolicy),
    policyVersion: Schema.optionalKey(Schema.Number),
  }),
);
const PeerSendMessageResponseJson = Schema.fromJsonString(
  Schema.Struct({
    ok: Schema.Literal(true),
    messageId: Schema.optionalKey(GroupRoomMessageId),
  }),
);

const encodeStringArrayJson = Schema.encodeSync(StringArrayJson);
const decodeStringArrayJson = Schema.decodeUnknownOption(StringArrayJson);
const encodePolicyJson = Schema.encodeSync(PolicyJson);
const decodePolicyJson = Schema.decodeUnknownOption(PolicyJson);
const encodeModelSelectionJson = Schema.encodeSync(ModelSelectionJson);
const decodeModelSelectionJson = Schema.decodeUnknownOption(ModelSelectionJson);
const encodeInvitePayloadJson = Schema.encodeSync(InvitePayloadJson);
const decodeInvitePayloadJson = Schema.decodeUnknownOption(InvitePayloadJson);
const encodePeerSnapshotJson = Schema.encodeSync(PeerSnapshotJson);
const encodePeerJoinResponseJson = Schema.encodeSync(PeerJoinResponseJson);
const encodePeerMessageRequestJson = Schema.encodeSync(PeerMessageRequestJson);
const encodePeerStreamFrameJson = Schema.encodeSync(PeerStreamFrameJson);
const decodePeerJoinResponseJson = Schema.decodeUnknownOption(PeerJoinResponseJson);
const decodePeerStreamFrameJson = Schema.decodeUnknownOption(PeerStreamFrameJson);
const decodePeerErrorBodyJson = Schema.decodeUnknownOption(PeerErrorBodyJson);
const decodePeerStopAllResponseJson = Schema.decodeUnknownOption(PeerStopAllResponseJson);
const decodePeerUpdatePolicyResponseJson = Schema.decodeUnknownOption(PeerUpdatePolicyResponseJson);
const decodePeerSendMessageResponseJson = Schema.decodeUnknownOption(PeerSendMessageResponseJson);
const decodeRuntimeMode = Schema.decodeUnknownOption(RuntimeMode);

const nowIso = DateTime.now.pipe(Effect.map(DateTime.formatIso));

export const readBoundedResponseText = <E, R>(
  stream: Stream.Stream<Uint8Array, E, R>,
  maxBytes: number,
): Effect.Effect<string, E | GroupRoomError, R> =>
  Effect.suspend(() => {
    const chunks: Array<Uint8Array> = [];
    let totalBytes = 0;
    return stream.pipe(
      Stream.runForEach((chunk) => {
        totalBytes += chunk.byteLength;
        if (totalBytes > maxBytes) {
          return Effect.fail(
            new GroupRoomError({
              reason: "peer_unreachable",
              detail: "Room host response exceeded maximum allowed size.",
            }),
          );
        }
        if (chunk.byteLength > 0) {
          chunks.push(chunk.slice());
        }
        return Effect.void;
      }),
      Effect.map(() => {
        const first = chunks[0];
        if (first === undefined) return "";
        if (chunks.length === 1) return new TextDecoder("utf-8").decode(first);
        const merged = new Uint8Array(totalBytes);
        let offset = 0;
        for (const part of chunks) {
          merged.set(part, offset);
          offset += part.byteLength;
        }
        return new TextDecoder("utf-8").decode(merged);
      }),
    );
  });

export const splitBoundedUtf8Lines = <E, R>(
  stream: Stream.Stream<Uint8Array, E, R>,
  maxLineBytes: number,
): Stream.Stream<string, E | GroupRoomError, R> =>
  Stream.suspend(() => {
    const decoder = new TextDecoder("utf-8");
    let pendingChunks: Array<Uint8Array> = [];
    let pendingBytes = 0;

    const flushPending = (extra?: Uint8Array): string => {
      let lineBytes: Uint8Array;
      if (pendingChunks.length === 0) {
        lineBytes = extra ?? new Uint8Array(0);
      } else {
        const extraLen = extra?.byteLength ?? 0;
        lineBytes = new Uint8Array(pendingBytes + extraLen);
        let offset = 0;
        for (const part of pendingChunks) {
          lineBytes.set(part, offset);
          offset += part.byteLength;
        }
        if (extra && extraLen > 0) {
          lineBytes.set(extra, offset);
        }
        pendingChunks = [];
        pendingBytes = 0;
      }
      if (lineBytes.byteLength > 0 && lineBytes[lineBytes.byteLength - 1] === 0x0d) {
        lineBytes = lineBytes.subarray(0, lineBytes.byteLength - 1);
      }
      return decoder.decode(lineBytes);
    };

    const bodyLines = stream.pipe(
      Stream.mapEffect((chunk) =>
        Effect.suspend(() => {
          const lines: Array<string> = [];
          let start = 0;
          for (let i = 0; i < chunk.byteLength; i += 1) {
            if (chunk[i] !== 0x0a) continue;
            const segmentLen = i - start;
            if (pendingBytes + segmentLen > maxLineBytes) {
              pendingChunks = [];
              pendingBytes = 0;
              return Effect.fail(
                new GroupRoomError({
                  reason: "peer_unreachable",
                  detail: "Room host stream line exceeded maximum allowed size.",
                }),
              );
            }
            lines.push(flushPending(chunk.subarray(start, i)));
            start = i + 1;
          }
          if (start < chunk.byteLength) {
            const remainderLen = chunk.byteLength - start;
            if (pendingBytes + remainderLen > maxLineBytes) {
              pendingChunks = [];
              pendingBytes = 0;
              return Effect.fail(
                new GroupRoomError({
                  reason: "peer_unreachable",
                  detail: "Room host stream line exceeded maximum allowed size.",
                }),
              );
            }
            pendingChunks.push(chunk.slice(start));
            pendingBytes += remainderLen;
          }
          return Effect.succeed(lines);
        }),
      ),
      Stream.flatMap((lines) => Stream.fromIterable(lines)),
    );

    const trailingLine = Stream.suspend(() =>
      pendingBytes > 0 ? Stream.succeed(flushPending()) : Stream.empty,
    );

    return Stream.concat(bodyLines, trailingLine);
  });

function randomSecret(): string {
  return base64UrlEncode(NodeCrypto.randomBytes(24));
}

function hashToken(token: string): string {
  return NodeCrypto.createHash("sha256").update(token).digest("hex");
}

function timingSafeEqualHex(left: string, right: string): boolean {
  const leftBuf = Buffer.from(left, "utf8");
  const rightBuf = Buffer.from(right, "utf8");
  return leftBuf.length === rightBuf.length && NodeCrypto.timingSafeEqual(leftBuf, rightBuf);
}

/** Validates an outbound room host URL and normalizes it to a bare `http(s)` origin with no credentials or path. */
export function validateRoomHostUrl(raw: string | null | undefined): string | null {
  if (!raw) return null;
  const trimmed = raw.trim();
  if (trimmed.length === 0 || trimmed.length > 2_048) return null;
  try {
    const parsed = new URL(trimmed);
    if (parsed.protocol !== "http:" && parsed.protocol !== "https:") return null;
    if (parsed.username !== "" || parsed.password !== "") return null;
    if (parsed.search !== "" || parsed.hash !== "") return null;
    if (parsed.pathname !== "/" && parsed.pathname !== "") return null;
    return parsed.origin;
  } catch {
    return null;
  }
}

function formatModelLabel(selection: ModelSelection | null | undefined): string | null {
  if (!selection) return null;
  return selection.model;
}

const PEER_TRUNCATION_SUFFIX = "\n\n[Truncated to fit peer message limit]";

function truncateAgentLastError(errorText: string | null): string | null {
  if (errorText === null) return null;
  if (errorText.length <= AGENT_LAST_ERROR_MAX_CHARS) return errorText;
  return `${errorText.slice(0, AGENT_LAST_ERROR_MAX_CHARS - 3)}...`;
}

function serializedStringByteLength(text: string): number {
  return Buffer.byteLength(JSON.stringify(text), "utf8");
}

function clampHostMessageText(text: string): string {
  const fits = (candidate: string) =>
    serializedStringByteLength(candidate) <= HOST_MESSAGE_MAX_SERIALIZED_BYTES;
  if (fits(text)) return text;
  let low = 0;
  let high = text.length;
  while (low < high) {
    const mid = Math.ceil((low + high) / 2);
    if (fits(`${text.slice(0, mid)}${PEER_TRUNCATION_SUFFIX}`)) {
      low = mid;
    } else {
      high = mid - 1;
    }
  }
  return `${text.slice(0, low)}${PEER_TRUNCATION_SUFFIX}`;
}

function clampPeerMessagePayloadText(input: {
  readonly roomId: GroupRoomId;
  readonly dispatchId: GroupRoomDispatchId;
  readonly kind: "agent_reply" | "agent_error";
  readonly text: string;
}): string {
  const buildBody = (candidate: string): GroupRoomPeerMessageRequest =>
    input.kind === "agent_reply"
      ? {
          kind: "agent_reply",
          roomId: input.roomId,
          dispatchId: input.dispatchId,
          text: candidate,
        }
      : {
          kind: "agent_error",
          roomId: input.roomId,
          dispatchId: input.dispatchId,
          error: candidate,
        };
  const fits = (candidate: string) =>
    Buffer.byteLength(encodePeerMessageRequestJson(buildBody(candidate)), "utf8") <=
    PEER_REQUEST_MAX_BYTES;
  if (fits(input.text)) {
    return input.text;
  }
  let low = 0;
  let high = input.text.length;
  while (low < high) {
    const mid = Math.ceil((low + high) / 2);
    if (fits(`${input.text.slice(0, mid)}${PEER_TRUNCATION_SUFFIX}`)) {
      low = mid;
    } else {
      high = mid - 1;
    }
  }
  return `${input.text.slice(0, low)}${PEER_TRUNCATION_SUFFIX}`;
}

function peerStreamFrameByteLength(frame: GroupRoomPeerStreamFrame): number {
  return Buffer.byteLength(encodePeerStreamFrameJson(frame), "utf8");
}

function clampDispatchPayload(payload: GroupRoomPeerDispatchPayload): GroupRoomPeerDispatchPayload {
  const fits = (promptText: string) =>
    peerStreamFrameByteLength({
      type: "dispatch",
      dispatch: { ...payload, promptText },
    }) <= PEER_DISPATCH_MAX_BYTES;
  if (fits(payload.promptText)) {
    return payload;
  }
  let low = 0;
  let high = payload.promptText.length;
  while (low < high) {
    const mid = Math.ceil((low + high) / 2);
    if (fits(`${payload.promptText.slice(0, mid)}${PEER_TRUNCATION_SUFFIX}`)) {
      low = mid;
    } else {
      high = mid - 1;
    }
  }
  const truncated = `${payload.promptText.slice(0, low)}${PEER_TRUNCATION_SUFFIX}`;
  return {
    ...payload,
    promptText: fits(truncated) ? truncated : payload.promptText.slice(0, low),
  };
}

function buildBoundedDispatchPayload(input: {
  readonly basePayload: Omit<GroupRoomPeerDispatchPayload, "promptText">;
  readonly roomTitle: string;
  readonly selfAgent: GroupRoomAgent;
  readonly members: ReadonlyArray<GroupRoomMember>;
  readonly agents: ReadonlyArray<GroupRoomAgent>;
  readonly deliveredMessages: ReadonlyArray<GroupRoomMessage>;
  readonly isFirstTurn: boolean;
}): GroupRoomPeerDispatchPayload {
  // Filter out system notices up front so a trailing fuse notice can never crowd out
  // the triggering human/agent message during prompt size budgeting.
  const promptMessages = input.deliveredMessages.filter(
    (message) => message.senderType !== "system",
  );
  const compactSelfAgent: GroupRoomAgent = {
    ...input.selfAgent,
    displayName: input.selfAgent.displayName.slice(0, 64),
    ownerDisplayName: input.selfAgent.ownerDisplayName.slice(0, 64),
    modelLabel: null,
    lastError: null,
  };
  const makeCandidate = (
    messagesSlice: ReadonlyArray<GroupRoomMessage>,
    omittedMessageCount = 0,
    compactHeader = false,
  ): GroupRoomPeerDispatchPayload => ({
    ...input.basePayload,
    promptText: buildRoomAgentPrompt({
      roomTitle: compactHeader ? input.roomTitle.slice(0, 80) : input.roomTitle,
      selfAgent: compactHeader ? compactSelfAgent : input.selfAgent,
      members: compactHeader ? [] : input.members,
      agents: compactHeader ? [compactSelfAgent] : input.agents,
      newMessages: messagesSlice,
      isFirstTurn: input.isFirstTurn,
      ...(omittedMessageCount > 0 ? { omittedMessageCount } : {}),
    }),
  });
  const fits = (payload: GroupRoomPeerDispatchPayload) =>
    peerStreamFrameByteLength({ type: "dispatch", dispatch: payload }) <= PEER_DISPATCH_MAX_BYTES;

  const full = makeCandidate(promptMessages, 0, false);
  if (fits(full)) {
    return full;
  }

  // If the full room title/roster header leaves insufficient headroom for the transcript,
  // switch to a compact header so prompt metadata can never crowd out the triggering message.
  const useCompactHeader =
    peerStreamFrameByteLength({ type: "dispatch", dispatch: makeCandidate([], 0, false) }) >
    PEER_DISPATCH_MAX_BYTES - MIN_MESSAGE_HEADROOM_BYTES;
  if (useCompactHeader) {
    const fullWithCompactHeader = makeCandidate(promptMessages, 0, true);
    if (fits(fullWithCompactHeader)) {
      return fullWithCompactHeader;
    }
  }

  const triggerIdx = promptMessages.findIndex(
    (message) => message.id === input.basePayload.triggerMessageId,
  );
  const clampSingleMessage = (
    targetMessage: GroupRoomMessage,
    omitted: number,
  ): GroupRoomPeerDispatchPayload => {
    const compact =
      useCompactHeader ||
      (!fits(makeCandidate([targetMessage], omitted, false)) &&
        fits(makeCandidate([targetMessage], omitted, true)));
    if (compact && fits(makeCandidate([targetMessage], omitted, true))) {
      return makeCandidate([targetMessage], omitted, true);
    }
    const effectiveCompact =
      compact ||
      !fits(makeCandidate([{ ...targetMessage, text: PEER_TRUNCATION_SUFFIX }], omitted, false));
    let textLow = 0;
    let textHigh = targetMessage.text.length;
    while (textLow < textHigh) {
      const mid = Math.ceil((textLow + textHigh) / 2);
      const clamped: GroupRoomMessage = {
        ...targetMessage,
        text: `${targetMessage.text.slice(0, mid)}${PEER_TRUNCATION_SUFFIX}`,
      };
      if (fits(makeCandidate([clamped], omitted, effectiveCompact))) {
        textLow = mid;
      } else {
        textHigh = mid - 1;
      }
    }
    return clampDispatchPayload(
      makeCandidate(
        [
          {
            ...targetMessage,
            text: `${targetMessage.text.slice(0, textLow)}${PEER_TRUNCATION_SUFFIX}`,
          },
        ],
        omitted,
        effectiveCompact,
      ),
    );
  };

  if (triggerIdx >= 0) {
    const triggerMsg = promptMessages[triggerIdx]!;
    const fromTrigger = promptMessages.slice(triggerIdx);
    if (fits(makeCandidate(fromTrigger, triggerIdx, useCompactHeader))) {
      // Binary search how many earlier messages before `triggerIdx` also fit.
      let extraLow = 0;
      let extraHigh = triggerIdx;
      while (extraLow < extraHigh) {
        const mid = Math.ceil((extraLow + extraHigh) / 2);
        const start = triggerIdx - mid;
        if (fits(makeCandidate(promptMessages.slice(start), start, useCompactHeader))) {
          extraLow = mid;
        } else {
          extraHigh = mid - 1;
        }
      }
      const start = triggerIdx - extraLow;
      return clampDispatchPayload(
        makeCandidate(promptMessages.slice(start), start, useCompactHeader),
      );
    }
    // Messages from trigger onward exceed the cap: reserve room for the trigger itself first,
    // compacting the header if needed before ever truncating the trigger message.
    const omittedBeforeTrigger = triggerIdx;
    const triggerCompact =
      useCompactHeader || !fits(makeCandidate([triggerMsg], omittedBeforeTrigger, false));
    if (fits(makeCandidate([triggerMsg], omittedBeforeTrigger, triggerCompact))) {
      const afterTrigger = promptMessages.slice(triggerIdx + 1);
      let afterLow = 0;
      let afterHigh = afterTrigger.length;
      while (afterLow < afterHigh) {
        const mid = Math.ceil((afterLow + afterHigh) / 2);
        const omittedTotal = omittedBeforeTrigger + (afterTrigger.length - mid);
        const slice = [triggerMsg, ...afterTrigger.slice(afterTrigger.length - mid)];
        if (fits(makeCandidate(slice, omittedTotal, triggerCompact))) {
          afterLow = mid;
        } else {
          afterHigh = mid - 1;
        }
      }
      const omittedTotal = omittedBeforeTrigger + (afterTrigger.length - afterLow);
      const slice =
        afterLow > 0
          ? [triggerMsg, ...afterTrigger.slice(afterTrigger.length - afterLow)]
          : [triggerMsg];
      return clampDispatchPayload(makeCandidate(slice, omittedTotal, triggerCompact));
    }
    return clampSingleMessage(triggerMsg, Math.max(0, promptMessages.length - 1));
  }

  // Fallback when the trigger message is not in the non-system slice (e.g. resumed chain):
  // keep the largest suffix of newest non-system messages.
  let low = 0;
  let high = promptMessages.length;
  while (low < high) {
    const mid = Math.ceil((low + high) / 2);
    const omitted = promptMessages.length - mid;
    const candidate = makeCandidate(
      promptMessages.slice(promptMessages.length - mid),
      omitted,
      useCompactHeader,
    );
    if (fits(candidate)) {
      low = mid;
    } else {
      high = mid - 1;
    }
  }
  if (low > 0) {
    const omitted = promptMessages.length - low;
    return clampDispatchPayload(
      makeCandidate(promptMessages.slice(promptMessages.length - low), omitted, useCompactHeader),
    );
  }
  const latest = promptMessages.at(-1);
  if (latest) {
    return clampSingleMessage(latest, Math.max(0, promptMessages.length - 1));
  }
  return clampDispatchPayload(makeCandidate([], 0, useCompactHeader));
}

export function encodeGroupRoomInvite(payload: GroupRoomInvitePayload): string {
  return `${GROUP_ROOM_INVITE_PREFIX}${base64UrlEncode(encodeInvitePayloadJson(payload))}`;
}

export function decodeGroupRoomInvite(raw: string): GroupRoomInvitePayload | null {
  const trimmed = raw.trim();
  const body = trimmed.startsWith(GROUP_ROOM_INVITE_PREFIX)
    ? trimmed.slice(GROUP_ROOM_INVITE_PREFIX.length)
    : trimmed;
  try {
    const decoded = decodeInvitePayloadJson(base64UrlDecodeUtf8(body));
    return decoded._tag === "Some" ? decoded.value : null;
  } catch {
    return null;
  }
}

function parseJsonStringArray(raw: string | null | undefined): ReadonlyArray<string> {
  if (!raw) return [];
  const decoded = decodeStringArrayJson(raw);
  return decoded._tag === "Some" ? decoded.value : [];
}

function parseStoredPolicy(raw: string): GroupRoomPolicy {
  const decoded = decodePolicyJson(raw);
  return decoded._tag === "Some" ? decoded.value : DEFAULT_GROUP_ROOM_POLICY;
}

function parseStoredModelSelection(raw: string | null): ModelSelection | null {
  if (!raw) return null;
  const decoded = decodeModelSelectionJson(raw);
  return decoded._tag === "Some" ? decoded.value : null;
}

function parseStoredRuntimeMode(raw: string): RuntimeMode {
  const decoded = decodeRuntimeMode(raw);
  return decoded._tag === "Some" ? decoded.value : "approval-required";
}

const decodeAttachmentsJson = Schema.decodeUnknownOption(
  Schema.fromJsonString(Schema.Array(GroupRoomAttachment)),
);
const encodeAttachmentsJson = Schema.encodeSync(
  Schema.fromJsonString(Schema.Array(GroupRoomAttachment)),
);
const decodeUploadedAttachmentJson = Schema.decodeUnknownOption(
  Schema.fromJsonString(GroupRoomAttachment),
);

function parseJsonAttachments(raw: string | undefined): ReadonlyArray<GroupRoomAttachment> {
  if (!raw || raw === "[]") return [];
  const decoded = decodeAttachmentsJson(raw);
  return decoded._tag === "Some" ? decoded.value : [];
}

function decodeBase64Bytes(dataBase64: string): Uint8Array | null {
  try {
    const cleaned = dataBase64.replace(/^data:[^;]+;base64,/i, "").trim();
    const buf = Buffer.from(cleaned, "base64");
    return buf.byteLength > 0 && buf.byteLength <= ROOM_MEDIA_MAX_BYTES
      ? new Uint8Array(buf)
      : null;
  } catch {
    return null;
  }
}

export class GroupRoomService extends Context.Service<
  GroupRoomService,
  {
    readonly start: () => Effect.Effect<void>;
    readonly list: () => Effect.Effect<GroupRoomListResult, GroupRoomError>;
    readonly get: (input: GroupRoomGetInput) => Effect.Effect<GroupRoomDetail, GroupRoomError>;
    readonly create: (
      input: GroupRoomCreateInput,
    ) => Effect.Effect<GroupRoomDetail, GroupRoomError>;
    readonly createInvite: (
      input: GroupRoomCreateInviteInput,
    ) => Effect.Effect<GroupRoomCreateInviteResult, GroupRoomError>;
    readonly revokeMember: (
      input: GroupRoomRevokeMemberInput,
    ) => Effect.Effect<GroupRoomRevokeMemberResult, GroupRoomError>;
    readonly join: (input: GroupRoomJoinInput) => Effect.Effect<GroupRoomDetail, GroupRoomError>;
    readonly sendMessage: (
      input: GroupRoomSendMessageInput,
    ) => Effect.Effect<GroupRoomSendMessageResult, GroupRoomError>;
    readonly stopAll: (
      input: GroupRoomStopAllInput,
    ) => Effect.Effect<GroupRoomStopAllResult, GroupRoomError>;
    readonly continueChain: (
      input: GroupRoomContinueChainInput,
    ) => Effect.Effect<GroupRoomContinueChainResult, GroupRoomError>;
    readonly updatePolicy: (
      input: GroupRoomUpdatePolicyInput,
    ) => Effect.Effect<GroupRoomDetail, GroupRoomError>;
    readonly updateLocalAgent: (
      input: GroupRoomUpdateLocalAgentInput,
    ) => Effect.Effect<GroupRoomDetail, GroupRoomError>;
    readonly requestAgentModelChange: (input: {
      readonly roomId: GroupRoomId;
      readonly agentHandle?: string | null;
      readonly modelQuery: string;
    }) => Effect.Effect<
      {
        readonly ok: true;
        readonly applied: boolean;
        readonly modelSelection: ModelSelection | null;
        readonly modelLabel: string | null;
        readonly message: string;
      },
      GroupRoomError
    >;
    readonly leave: (
      input: GroupRoomLeaveInput,
    ) => Effect.Effect<GroupRoomLeaveResult, GroupRoomError>;
    readonly events: Stream.Stream<GroupRoomEvent>;
    readonly acceptPeerJoin: (
      input: GroupRoomPeerJoinRequest,
    ) => Effect.Effect<GroupRoomPeerJoinResponse, GroupRoomError>;
    readonly peerStream: (input: {
      readonly roomId: GroupRoomId;
      readonly memberToken: string;
      readonly afterSeq?: number | undefined;
      readonly preferDelta?: boolean | undefined;
    }) => Effect.Effect<Stream.Stream<GroupRoomPeerStreamFrame>, GroupRoomError>;
    readonly handlePeerMessage: (input: {
      readonly memberToken: string;
      readonly request: GroupRoomPeerMessageRequest;
    }) => Effect.Effect<{ readonly ok: true }, GroupRoomError>;
    readonly handlePeerControl: (input: {
      readonly memberToken: string;
      readonly request: GroupRoomPeerControlRequest;
    }) => Effect.Effect<
      {
        readonly ok: true;
        readonly cancelledDispatchIds?: ReadonlyArray<GroupRoomDispatchId>;
      },
      GroupRoomError
    >;
    readonly uploadPeerMedia: (input: {
      readonly memberToken: string;
      readonly roomId: GroupRoomId;
      readonly name: string;
      readonly mimeType: string;
      readonly bytes: Uint8Array;
    }) => Effect.Effect<GroupRoomAttachment, GroupRoomError>;
    readonly downloadPeerMedia: (input: {
      readonly memberToken: string;
      readonly roomId: GroupRoomId;
      readonly attachmentId: string;
    }) => Effect.Effect<{ readonly bytes: Uint8Array; readonly mimeType: string }, GroupRoomError>;
    readonly readRoomMedia: (input: {
      readonly roomId: GroupRoomId;
      readonly attachmentId: string;
      readonly mimeType: string;
    }) => Effect.Effect<{ readonly bytes: Uint8Array; readonly mimeType: string } | null>;
  }
>()("t3/rooms/GroupRoomService") {}

const make = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  const httpClient = yield* HttpClient.HttpClient;
  const agentRunner = yield* GroupRoomAgentRunner.GroupRoomAgentRunner;
  const serviceScope = yield* Scope.Scope;
  const serverConfigOpt = yield* Effect.serviceOption(ServerConfig.ServerConfig);
  const providerRegistryOpt = yield* Effect.serviceOption(ProviderRegistry.ProviderRegistry);
  const mediaAttachmentsDir =
    serverConfigOpt._tag === "Some"
      ? serverConfigOpt.value.attachmentsDir
      : fallbackRoomMediaRoot();

  const getLocalProviders = () =>
    providerRegistryOpt._tag === "Some"
      ? providerRegistryOpt.value.getProviders
      : Effect.succeed([] as const);

  const uiPubSub = yield* PubSub.unbounded<GroupRoomEvent>();

  // Reference-counted per-room mutexes so concurrent join/leave calls always share one semaphore
  // and unused entries are cleaned up automatically once the last waiter exits.
  const roomLocks = new Map<string, { readonly sem: Semaphore.Semaphore; refs: number }>();
  const withRoomLock = <A, E, R>(roomId: string, effect: Effect.Effect<A, E, R>) =>
    Effect.acquireUseRelease(
      Effect.sync(() => {
        let entry = roomLocks.get(roomId);
        if (!entry) {
          entry = { sem: Semaphore.makeUnsafe(1), refs: 0 };
          roomLocks.set(roomId, entry);
        }
        entry.refs += 1;
        return entry;
      }),
      (entry) => entry.sem.withPermits(1)(effect),
      (entry) =>
        Effect.sync(() => {
          entry.refs -= 1;
          if (entry.refs === 0 && roomLocks.get(roomId) === entry) {
            roomLocks.delete(roomId);
          }
        }),
    );

  // Separate per-room mutex for serializing host delta build+enqueue so concurrent metadata
  // or presence updates at the same `last_seq` can never overtake each other onto peer queues.
  const broadcastLocks = new Map<string, { readonly sem: Semaphore.Semaphore; refs: number }>();
  const withRoomBroadcastLock = <A, E, R>(roomId: string, effect: Effect.Effect<A, E, R>) =>
    Effect.acquireUseRelease(
      Effect.sync(() => {
        let entry = broadcastLocks.get(roomId);
        if (!entry) {
          entry = { sem: Semaphore.makeUnsafe(1), refs: 0 };
          broadcastLocks.set(roomId, entry);
        }
        entry.refs += 1;
        return entry;
      }),
      (entry) => entry.sem.withPermits(1)(effect),
      (entry) =>
        Effect.sync(() => {
          entry.refs -= 1;
          if (entry.refs === 0 && broadcastLocks.get(roomId) === entry) {
            broadcastLocks.delete(roomId);
          }
        }),
    );

  // Host-side peer SSE queues: roomId -> memberId -> Set<Queue> (null sentinel = graceful EOF after drain)
  const peerQueues = new Map<string, Map<string, Set<Queue.Queue<PeerQueueItem>>>>();
  const dispatchKey = (roomId: string, dispatchId: string): string =>
    JSON.stringify([roomId, dispatchId]);
  // Active local agent execution state keyed by `${roomId}:${dispatchId}`
  const activeDispatches = new Map<string, ActiveLocalDispatch>();
  // Bounded cache of recently finished/cancelled local dispatches keyed by `${roomId}:${dispatchId}`
  const completedLocalDispatches = new Set<string>();
  const recordCompletedLocalDispatch = (roomId: string, dispatchId: string) => {
    completedLocalDispatches.add(dispatchKey(roomId, dispatchId));
    if (completedLocalDispatches.size > COMPLETED_DISPATCH_CACHE_LIMIT) {
      const oldest = completedLocalDispatches.values().next().value;
      if (oldest !== undefined) completedLocalDispatches.delete(oldest);
    }
  };
  // Joined-room SSE sync fibers keyed by roomId
  const joinedSyncFibers = new Map<string, Fiber.Fiber<void, never>>();
  // Per-room background retry fibers for transient peer outbox delivery failures
  const outboxRetryFibers = new Map<string, Fiber.Fiber<void, never>>();
  // Per-dispatch background retry fibers keyed by `${roomId}:${dispatchId}`
  const cancelRetryFibers = new Map<string, Fiber.Fiber<void, never>>();
  // Per-room background retry fibers for pending leaves when the host was unreachable
  const pendingLeaveFibers = new Map<string, Fiber.Fiber<void, never>>();
  // Live connection status for joined rooms
  const joinedConnectionStatus = new Map<string, GroupRoomConnectionStatus>();

  const sqlError =
    (detail: string) =>
    <A, E, R>(effect: Effect.Effect<A, E, R>) =>
      effect.pipe(
        Effect.tapError((cause) => Effect.logWarning(detail).pipe(Effect.annotateLogs({ cause }))),
        Effect.mapError(() => new GroupRoomError({ reason: "internal_error", detail })),
      );

  const inTransaction = <A, R>(detail: string, effect: Effect.Effect<A, GroupRoomError, R>) =>
    sql.withTransaction(effect).pipe(
      Effect.catchIf(
        (error): error is Exclude<typeof error, GroupRoomError> => !isGroupRoomError(error),
        (cause) =>
          Effect.logWarning(detail).pipe(
            Effect.annotateLogs({ cause }),
            Effect.andThen(Effect.fail(new GroupRoomError({ reason: "internal_error", detail }))),
          ),
      ),
    );

  const notifyUi = (event: GroupRoomEvent) => PubSub.publish(uiPubSub, event).pipe(Effect.asVoid);

  const isPeerMemberOnline = (room: RoomRow, memberId: string): boolean => {
    if (room.role === "host") {
      if (memberId === room.local_member_id) return true;
      const roomMap = peerQueues.get(room.id);
      const memberSet = roomMap?.get(memberId);
      return memberSet !== undefined && memberSet.size > 0;
    }
    return joinedConnectionStatus.get(room.id) === "connected";
  };

  const loadRoomRow = Effect.fnUntraced(function* (roomId: GroupRoomId) {
    const rows = yield* sql<RoomRow>`SELECT * FROM group_rooms WHERE id = ${roomId}`.pipe(
      sqlError("Failed to load group room."),
    );
    const row = rows[0];
    if (!row) {
      return yield* new GroupRoomError({
        reason: "not_found",
        detail: `Group room ${roomId} was not found.`,
      });
    }
    return row;
  });

  const loadActiveChainSummary = Effect.fnUntraced(function* (room: RoomRow) {
    const chains = yield* sql<ChainRow>`
      SELECT * FROM group_room_chains WHERE room_id = ${room.id} ORDER BY updated_at DESC
    `.pipe(sqlError("Failed to load room chains."));
    const activeChain =
      room.active_chain_id === null
        ? null
        : (chains.find((chain) => chain.id === room.active_chain_id) ?? null);
    const pausedChain =
      (activeChain && activeChain.paused_by_fuse === 1 ? activeChain : null) ??
      chains.find((chain) => chain.paused_by_fuse === 1) ??
      null;
    return {
      consecutiveAgentTurns: activeChain?.consecutive_agent_turns ?? 0,
      pausedByFuse: pausedChain !== null,
      pausedChainId: pausedChain?.id ?? null,
      pausedPendingTargets: pausedChain
        ? [...parseJsonStringArray(pausedChain.paused_pending_targets_json)]
        : [],
    };
  });

  const loadRoomComponents = Effect.fnUntraced(function* (
    room: RoomRow,
    options?: {
      readonly afterSeq?: number | undefined;
      readonly upToSeq?: number | undefined;
      readonly limit?: number | undefined;
    },
  ) {
    const [memberRows, agentRows, messageRows, chainState] = yield* Effect.all([
      sql<MemberRow>`
        SELECT * FROM group_room_members WHERE room_id = ${room.id} ORDER BY joined_at ASC
      `.pipe(sqlError("Failed to load room members.")),
      sql<AgentRow>`
        SELECT * FROM group_room_agents WHERE room_id = ${room.id} ORDER BY handle ASC
      `.pipe(sqlError("Failed to load room agents.")),
      options?.afterSeq !== undefined &&
      options?.upToSeq !== undefined &&
      options?.limit !== undefined
        ? sql<MessageRow>`
            SELECT * FROM group_room_messages
            WHERE room_id = ${room.id} AND seq > ${options.afterSeq} AND seq <= ${options.upToSeq}
            ORDER BY seq ASC
            LIMIT ${options.limit}
          `.pipe(sqlError("Failed to load room message delta page."))
        : options?.afterSeq !== undefined && options?.limit !== undefined
          ? sql<MessageRow>`
              SELECT * FROM group_room_messages
              WHERE room_id = ${room.id} AND seq > ${options.afterSeq}
              ORDER BY seq ASC
              LIMIT ${options.limit}
            `.pipe(sqlError("Failed to load room message delta page."))
          : options?.afterSeq !== undefined
            ? sql<MessageRow>`
                SELECT * FROM group_room_messages
                WHERE room_id = ${room.id} AND seq > ${options.afterSeq}
                ORDER BY seq ASC
              `.pipe(sqlError("Failed to load room message delta."))
            : options?.limit !== undefined
              ? sql<MessageRow>`
                  SELECT * FROM (
                    SELECT * FROM group_room_messages
                    WHERE room_id = ${room.id}
                    ORDER BY seq DESC
                    LIMIT ${options.limit}
                  ) ORDER BY seq ASC
                `.pipe(sqlError("Failed to load bounded room messages."))
              : sql<MessageRow>`
                  SELECT * FROM group_room_messages WHERE room_id = ${room.id} ORDER BY seq ASC
                `.pipe(sqlError("Failed to load room messages.")),
      loadActiveChainSummary(room),
    ]);

    const memberNameById = new Map<string, string>();
    const memberOnlineById = new Map<string, boolean>();
    const joinedConnected =
      room.role === "joined" && joinedConnectionStatus.get(room.id) === "connected";
    const members: Array<GroupRoomMember> = memberRows.map((row) => {
      memberNameById.set(row.id, row.display_name);
      const online =
        room.role === "host"
          ? isPeerMemberOnline(room, row.id)
          : joinedConnected && (row.id === room.local_member_id || (row.online ?? 1) === 1);
      memberOnlineById.set(row.id, online);
      return {
        id: GroupRoomMemberId.make(row.id),
        role: row.role,
        displayName: row.display_name,
        joinedAt: row.joined_at,
        online,
      };
    });

    const agents: Array<GroupRoomAgent> = agentRows.map((row) => ({
      id: GroupRoomAgentId.make(row.id),
      handle: row.handle,
      displayName: row.display_name,
      ownerMemberId: GroupRoomMemberId.make(row.owner_member_id),
      ownerDisplayName: memberNameById.get(row.owner_member_id) ?? "Member",
      status: row.status,
      modelLabel: row.model_label,
      lastError: truncateAgentLastError(row.last_error),
      online: memberOnlineById.get(row.owner_member_id) ?? false,
    }));

    const messages: Array<GroupRoomMessage> = messageRows.map((row) => {
      const attachments = parseJsonAttachments(row.attachments_json);
      return {
        id: GroupRoomMessageId.make(row.id),
        seq: row.seq,
        senderType: row.sender_type,
        senderId: row.sender_id,
        senderName: row.sender_name,
        senderHandle: row.sender_handle,
        text: row.text,
        mentions: [...parseJsonStringArray(row.mentions_json)],
        ...(attachments.length > 0 ? { attachments: [...attachments] } : {}),
        chainId: row.chain_id,
        hopCount: row.hop_count,
        createdAt: row.created_at,
      };
    });

    const agentById = new Map<string, GroupRoomAgent>(agents.map((agent) => [agent.id, agent]));
    const resolvedChainState =
      room.role === "host"
        ? {
            ...chainState,
            pausedPendingTargets: chainState.pausedPendingTargets
              .map((entry) => agentById.get(entry)?.handle ?? null)
              .filter((handle): handle is string => handle !== null),
          }
        : chainState;

    return { members, agents, messages, memberRows, agentRows, chainState: resolvedChainState };
  });

  // Lossless optional-field roster compaction: strips optional error/model metadata and shortens
  // display names if needed, while NEVER dropping members or agents (room size is capped at
  // MAX_GROUP_ROOM_MEMBERS so compacted rosters always fit well within snapshot/delta budgets).
  const compactRosterForBudget = (
    members: ReadonlyArray<GroupRoomMember>,
    agents: ReadonlyArray<GroupRoomAgent>,
    fits: (
      candidateMembers: ReadonlyArray<GroupRoomMember>,
      candidateAgents: ReadonlyArray<GroupRoomAgent>,
    ) => boolean,
  ): {
    readonly members: ReadonlyArray<GroupRoomMember>;
    readonly agents: ReadonlyArray<GroupRoomAgent>;
    readonly fits: boolean;
  } => {
    if (fits(members, agents)) return { members, agents, fits: true };
    const agentsNoError = agents.map((agent) => ({ ...agent, lastError: null }));
    if (fits(members, agentsNoError)) {
      return { members, agents: agentsNoError, fits: true };
    }
    const agentsMinimal = agentsNoError.map((agent) => ({ ...agent, modelLabel: null }));
    if (fits(members, agentsMinimal)) {
      return { members, agents: agentsMinimal, fits: true };
    }
    const membersShort = members.map((member) => ({
      ...member,
      displayName: member.displayName.slice(0, 32),
    }));
    const agentsShort = agentsMinimal.map((agent) => ({
      ...agent,
      displayName: agent.displayName.slice(0, 32),
      ownerDisplayName: agent.ownerDisplayName.slice(0, 32),
    }));
    return {
      members: membersShort,
      agents: agentsShort,
      fits: fits(membersShort, agentsShort),
    };
  };

  const buildSnapshot = Effect.fnUntraced(function* (roomId: GroupRoomId) {
    const room = yield* loadRoomRow(roomId);
    const { members, agents, messages, chainState } = yield* loadRoomComponents(room, {
      limit: SNAPSHOT_MESSAGE_LIMIT,
    });
    const makeBaseSnapshot = (
      candidateMembers: ReadonlyArray<GroupRoomMember>,
      candidateAgents: ReadonlyArray<GroupRoomAgent>,
    ) => ({
      id: GroupRoomId.make(room.id),
      title: room.title,
      policy: parseStoredPolicy(room.policy_json),
      policyVersion: room.policy_version,
      stateVersion: room.state_version,
      members: candidateMembers,
      agents: candidateAgents,
      activeChainId: room.active_chain_id,
      consecutiveAgentTurns: chainState.consecutiveAgentTurns,
      pausedByFuse: chainState.pausedByFuse,
      pausedChainId: chainState.pausedChainId,
      pausedPendingTargets: chainState.pausedPendingTargets,
      lastSeq: room.last_seq,
      updatedAt: room.updated_at,
    });
    const snapshotBytes = (
      candidateMembers: ReadonlyArray<GroupRoomMember>,
      candidateAgents: ReadonlyArray<GroupRoomAgent>,
      slice: ReadonlyArray<GroupRoomMessage>,
    ) =>
      Buffer.byteLength(
        encodePeerSnapshotJson({
          ...makeBaseSnapshot(candidateMembers, candidateAgents),
          messages: slice,
        }),
        "utf8",
      );

    const boundedRoster = compactRosterForBudget(
      members,
      agents,
      (m, a) => snapshotBytes(m, a, []) <= SNAPSHOT_MAX_BYTES - MIN_MESSAGE_HEADROOM_BYTES,
    );
    let baseSnapshot = makeBaseSnapshot(boundedRoster.members, boundedRoster.agents);

    // Measure the complete serialized snapshot (including JSON escaping, members, and agents)
    // using binary search over newest messages so it stays strictly within SNAPSHOT_MAX_BYTES.
    let keptMessages: ReadonlyArray<GroupRoomMessage> = messages;
    const fitsBudget = (slice: ReadonlyArray<GroupRoomMessage>) =>
      Buffer.byteLength(encodePeerSnapshotJson({ ...baseSnapshot, messages: slice }), "utf8") <=
      SNAPSHOT_MAX_BYTES;

    if (!fitsBudget(keptMessages)) {
      let low = 0;
      let high = messages.length;
      while (low < high) {
        const mid = Math.ceil((low + high) / 2);
        const candidate = messages.slice(messages.length - mid);
        if (fitsBudget(candidate)) {
          low = mid;
        } else {
          high = mid - 1;
        }
      }
      if (low > 0) {
        keptMessages = messages.slice(messages.length - low);
      } else if (messages.length > 0) {
        const latest = messages.at(-1)!;
        // Try compacting optional roster fields first (without ever dropping members/agents)
        // so we don't truncate `latest` unnecessarily.
        const compactedForLatest = compactRosterForBudget(
          members,
          agents,
          (m, a) => snapshotBytes(m, a, [latest]) <= SNAPSHOT_MAX_BYTES,
        );
        if (compactedForLatest.fits) {
          baseSnapshot = makeBaseSnapshot(compactedForLatest.members, compactedForLatest.agents);
          keptMessages = [latest];
        } else if (fitsBudget([])) {
          // Even with compacted optional roster fields, the single latest message exceeds
          // SNAPSHOT_MAX_BYTES: clamp its text and validate the final frame strictly before emitting.
          let textLow = 0;
          let textHigh = latest.text.length;
          while (textLow < textHigh) {
            const mid = Math.ceil((textLow + textHigh) / 2);
            const candidate: GroupRoomMessage = {
              ...latest,
              text: `${latest.text.slice(0, mid)}${PEER_TRUNCATION_SUFFIX}`,
              truncated: true,
            };
            if (fitsBudget([candidate])) {
              textLow = mid;
            } else {
              textHigh = mid - 1;
            }
          }
          const candidateLatest: GroupRoomMessage = {
            ...latest,
            text: `${latest.text.slice(0, textLow)}${PEER_TRUNCATION_SUFFIX}`,
            truncated: true,
          };
          keptMessages = fitsBudget([candidateLatest]) ? [candidateLatest] : [];
        } else {
          keptMessages = [];
        }
      } else {
        keptMessages = [];
      }
    }

    const snapshot: GroupRoomPeerSnapshot = {
      ...baseSnapshot,
      messages: keptMessages,
    };
    return { room, snapshot };
  });

  const buildBoundedDeltaFramesForPage = Effect.fnUntraced(function* (
    roomId: GroupRoomId,
    afterSeq: number,
    options?: {
      readonly upToSeq?: number | undefined;
      readonly limit?: number | undefined;
      readonly finalLastSeq?: number | undefined;
    },
  ) {
    const room = yield* loadRoomRow(roomId);
    const { members, agents, messages, chainState } = yield* loadRoomComponents(room, {
      afterSeq,
      upToSeq: options?.upToSeq,
      limit: options?.limit,
    });
    const effectiveFinalLastSeq = options?.finalLastSeq ?? room.last_seq;
    const makeDeltaFrame = (
      candidateMembers: ReadonlyArray<GroupRoomMember>,
      candidateAgents: ReadonlyArray<GroupRoomAgent>,
      baseSeq: number,
      newMessages: ReadonlyArray<GroupRoomMessage>,
      lastSeq: number,
    ): GroupRoomPeerStreamFrame => ({
      type: "delta",
      delta: {
        roomId: GroupRoomId.make(room.id),
        baseSeq,
        title: room.title,
        policy: parseStoredPolicy(room.policy_json),
        policyVersion: room.policy_version,
        stateVersion: room.state_version,
        members: candidateMembers,
        agents: candidateAgents,
        newMessages,
        activeChainId: room.active_chain_id,
        consecutiveAgentTurns: chainState.consecutiveAgentTurns,
        pausedByFuse: chainState.pausedByFuse,
        pausedChainId: chainState.pausedChainId,
        pausedPendingTargets: chainState.pausedPendingTargets,
        lastSeq,
        updatedAt: room.updated_at,
      },
    });
    const boundedRoster = compactRosterForBudget(
      members,
      agents,
      (m, a) =>
        peerStreamFrameByteLength(makeDeltaFrame(m, a, afterSeq, [], effectiveFinalLastSeq)) <=
        PEER_STREAM_FRAME_MAX_BYTES - MIN_MESSAGE_HEADROOM_BYTES,
    );

    if (messages.length === 0) {
      const emptyFrame = makeDeltaFrame(
        boundedRoster.members,
        boundedRoster.agents,
        afterSeq,
        [],
        effectiveFinalLastSeq,
      );
      return {
        room,
        frames: [emptyFrame] as ReadonlyArray<GroupRoomPeerStreamFrame>,
        lastDeliveredSeq: effectiveFinalLastSeq,
        messageCount: 0,
      };
    }

    // Only attempt a single-frame fast path when the raw character sum is plausibly within cap;
    // avoid ever serializing an oversized multi-megabyte backlog just to test its size.
    let approxChars = 0;
    for (const message of messages) {
      approxChars += message.text.length + 256;
      if (approxChars > PEER_STREAM_FRAME_MAX_BYTES) break;
    }
    const pageEndSeq =
      options?.limit !== undefined && messages.length === options.limit
        ? messages.at(-1)!.seq
        : effectiveFinalLastSeq;
    if (approxChars <= PEER_STREAM_FRAME_MAX_BYTES) {
      const singleFrame = makeDeltaFrame(
        boundedRoster.members,
        boundedRoster.agents,
        afterSeq,
        messages,
        pageEndSeq,
      );
      if (peerStreamFrameByteLength(singleFrame) <= PEER_STREAM_FRAME_MAX_BYTES) {
        return {
          room,
          frames: [singleFrame] as ReadonlyArray<GroupRoomPeerStreamFrame>,
          lastDeliveredSeq: pageEndSeq,
          messageCount: messages.length,
        };
      }
    }

    // Split large message pages into contiguous bounded delta frames so every missed
    // message is delivered in order without exceeding the SSE line cap or skipping history.
    const frames: Array<GroupRoomPeerStreamFrame> = [];
    let cursorSeq = afterSeq;
    let index = 0;
    while (index < messages.length) {
      const batch: Array<GroupRoomMessage> = [];
      let frameMembers = boundedRoster.members;
      let frameAgents = boundedRoster.agents;
      while (index < messages.length) {
        const nextMessage = messages[index]!;
        const candidateBatch = [...batch, nextMessage];
        const candidateLastSeq = index === messages.length - 1 ? pageEndSeq : nextMessage.seq;
        const candidateFrame = makeDeltaFrame(
          frameMembers,
          frameAgents,
          cursorSeq,
          candidateBatch,
          candidateLastSeq,
        );
        if (peerStreamFrameByteLength(candidateFrame) <= PEER_STREAM_FRAME_MAX_BYTES) {
          batch.push(nextMessage);
          index += 1;
          continue;
        }
        if (batch.length > 0) {
          break;
        }
        // Try compacting optional roster fields first so `nextMessage` is not truncated if its
        // full text fits with optional fields stripped.
        const compactedForMessage = compactRosterForBudget(
          members,
          agents,
          (m, a) =>
            peerStreamFrameByteLength(
              makeDeltaFrame(m, a, cursorSeq, [nextMessage], candidateLastSeq),
            ) <= PEER_STREAM_FRAME_MAX_BYTES,
        );
        if (compactedForMessage.fits) {
          frameMembers = compactedForMessage.members;
          frameAgents = compactedForMessage.agents;
          batch.push(nextMessage);
          index += 1;
          break;
        }
        // Single message alone exceeds the frame cap even with compacted optional roster fields:
        // clamp its text and validate the resulting frame strictly against PEER_STREAM_FRAME_MAX_BYTES.
        const minimalRoster = compactRosterForBudget(
          members,
          agents,
          (m, a) =>
            peerStreamFrameByteLength(
              makeDeltaFrame(
                m,
                a,
                cursorSeq,
                [{ ...nextMessage, text: PEER_TRUNCATION_SUFFIX, truncated: true }],
                candidateLastSeq,
              ),
            ) <= PEER_STREAM_FRAME_MAX_BYTES,
        );
        frameMembers = minimalRoster.members;
        frameAgents = minimalRoster.agents;
        let textLow = 0;
        let textHigh = nextMessage.text.length;
        while (textLow < textHigh) {
          const mid = Math.ceil((textLow + textHigh) / 2);
          const clampedMsg: GroupRoomMessage = {
            ...nextMessage,
            text: `${nextMessage.text.slice(0, mid)}${PEER_TRUNCATION_SUFFIX}`,
            truncated: true,
          };
          if (
            peerStreamFrameByteLength(
              makeDeltaFrame(frameMembers, frameAgents, cursorSeq, [clampedMsg], candidateLastSeq),
            ) <= PEER_STREAM_FRAME_MAX_BYTES
          ) {
            textLow = mid;
          } else {
            textHigh = mid - 1;
          }
        }
        const withSuffix: GroupRoomMessage = {
          ...nextMessage,
          text: `${nextMessage.text.slice(0, textLow)}${PEER_TRUNCATION_SUFFIX}`,
          truncated: true,
        };
        const emptyFallback: GroupRoomMessage = {
          ...nextMessage,
          text: "",
          truncated: true,
        };
        if (
          peerStreamFrameByteLength(
            makeDeltaFrame(frameMembers, frameAgents, cursorSeq, [withSuffix], candidateLastSeq),
          ) <= PEER_STREAM_FRAME_MAX_BYTES
        ) {
          batch.push(withSuffix);
        } else if (
          peerStreamFrameByteLength(
            makeDeltaFrame(frameMembers, frameAgents, cursorSeq, [emptyFallback], candidateLastSeq),
          ) <= PEER_STREAM_FRAME_MAX_BYTES
        ) {
          batch.push(emptyFallback);
        }
        index += 1;
        break;
      }
      const chunkLastSeq =
        index === messages.length
          ? pageEndSeq
          : (batch.at(-1)?.seq ?? messages[index - 1]?.seq ?? pageEndSeq);
      frames.push(makeDeltaFrame(frameMembers, frameAgents, cursorSeq, batch, chunkLastSeq));
      cursorSeq = chunkLastSeq;
    }

    return {
      room,
      frames: frames as ReadonlyArray<GroupRoomPeerStreamFrame>,
      lastDeliveredSeq: cursorSeq,
      messageCount: messages.length,
    };
  });

  const buildSummary = (
    room: RoomRow,
    members: ReadonlyArray<GroupRoomMember>,
    agents: ReadonlyArray<GroupRoomAgent>,
    messages: ReadonlyArray<GroupRoomMessage>,
    pausedByFuse: boolean,
  ): GroupRoomSummary => {
    const localAgent = agents.find((a) => a.id === room.local_agent_id);
    const lastMessage = messages.at(-1);
    const activeAgentCount = agents.filter((a) => a.status === "running").length;
    return {
      id: GroupRoomId.make(room.id),
      title: room.title,
      role: room.role,
      hostUrl: room.host_url,
      localMemberId: GroupRoomMemberId.make(room.local_member_id),
      localAgentId: GroupRoomAgentId.make(room.local_agent_id),
      localAgentHandle: localAgent?.handle ?? "agent",
      memberCount: members.length,
      agentCount: agents.length,
      activeAgentCount,
      pausedByFuse,
      lastMessagePreview: lastMessage ? lastMessage.text.slice(0, 120) : null,
      lastMessageSender: lastMessage ? lastMessage.senderName : null,
      updatedAt: room.updated_at,
      connectionStatus:
        room.role === "host"
          ? "connected"
          : (joinedConnectionStatus.get(room.id) ?? "disconnected"),
    };
  };

  const buildDetail = Effect.fnUntraced(function* (
    roomId: GroupRoomId,
  ): Effect.fn.Return<GroupRoomDetail, GroupRoomError> {
    const room = yield* loadRoomRow(roomId);
    const { members, agents, messages, chainState } = yield* loadRoomComponents(room, {
      limit: SNAPSHOT_MESSAGE_LIMIT,
    });
    const localConfig: GroupRoomLocalAgentConfig = {
      projectId: room.local_project_id ? ProjectId.make(room.local_project_id) : null,
      modelSelection: parseStoredModelSelection(room.local_model_selection_json),
      runtimeMode: parseStoredRuntimeMode(room.local_runtime_mode),
      backingThreadId: room.backing_thread_id ? ThreadId.make(room.backing_thread_id) : null,
    };
    return {
      room: buildSummary(room, members, agents, messages, chainState.pausedByFuse),
      policy: parseStoredPolicy(room.policy_json),
      canIssueInvite: room.role === "host",
      members,
      agents,
      messages,
      activeChainId: room.active_chain_id,
      consecutiveAgentTurns: chainState.consecutiveAgentTurns,
      pausedByFuse: chainState.pausedByFuse,
      pausedChainId: chainState.pausedChainId,
      pausedPendingTargets: chainState.pausedPendingTargets,
      localConfig,
    };
  });

  const detachPeerQueue = (
    roomId: GroupRoomId,
    memberId: string,
    queue: Queue.Queue<PeerQueueItem>,
  ) => {
    const currentRoomMap = peerQueues.get(roomId);
    const currentMemberSet = currentRoomMap?.get(memberId);
    currentMemberSet?.delete(queue);
    if (currentMemberSet && currentMemberSet.size === 0) {
      currentRoomMap?.delete(memberId);
    }
    if (currentRoomMap && currentRoomMap.size === 0) {
      peerQueues.delete(roomId);
    }
  };

  // Never silently drop frames on a live peer stream: if a bounded queue overflows,
  // detach it immediately (so catch-up stops via isQueueActive) and shut it down so
  // the peer immediately reconnects and catches up cleanly from `afterSeq`.
  const offerOrDisconnectQueue = Effect.fnUntraced(function* (
    roomId: GroupRoomId,
    memberId: string,
    queue: Queue.Queue<PeerQueueItem>,
    item: PeerQueueItem,
  ) {
    const accepted = Queue.offerUnsafe(queue, item);
    if (!accepted) {
      detachPeerQueue(roomId, memberId, queue);
      yield* Queue.shutdown(queue);
    }
    return accepted;
  });

  const pushToAllPeers = Effect.fnUntraced(function* (
    roomId: GroupRoomId,
    frame: GroupRoomPeerStreamFrame,
  ) {
    const roomMap = peerQueues.get(roomId);
    if (!roomMap) return;
    for (const [memberId, queues] of Array.from(roomMap.entries())) {
      for (const queue of Array.from(queues)) {
        yield* offerOrDisconnectQueue(roomId, memberId, queue, frame);
      }
    }
  });

  const pushToMemberPeers = Effect.fnUntraced(function* (
    roomId: GroupRoomId,
    memberId: GroupRoomMemberId,
    frame: GroupRoomPeerStreamFrame,
  ) {
    const queues = peerQueues.get(roomId)?.get(memberId);
    if (!queues || queues.size === 0) return false;
    let delivered = false;
    for (const queue of Array.from(queues)) {
      if (yield* offerOrDisconnectQueue(roomId, memberId, queue, frame)) {
        delivered = true;
      }
    }
    return delivered;
  });

  const broadcastRoomDelta = Effect.fnUntraced(function* (
    roomId: GroupRoomId,
    fromSeqExclusive: number,
  ) {
    // Runs strictly AFTER state commits: a read hiccup here must never fail the committed
    // operation or strand outbox dispatches. Serialize build + enqueue per room so concurrent
    // metadata/presence updates at the same `last_seq` never overtake each other.
    yield* withRoomBroadcastLock(
      roomId,
      Effect.gen(function* () {
        const built = yield* buildBoundedDeltaFramesForPage(roomId, fromSeqExclusive).pipe(
          Effect.tapError((cause) =>
            Effect.logWarning(
              "Failed to build room delta after commit; disconnecting peer streams to force resync.",
            ).pipe(Effect.annotateLogs({ roomId, fromSeqExclusive, cause })),
          ),
          Effect.option,
        );
        if (built._tag === "Some") {
          if (built.value.room.role === "host") {
            for (const frame of built.value.frames) {
              yield* pushToAllPeers(roomId, frame);
            }
          }
        } else {
          const roomMap = peerQueues.get(roomId);
          if (roomMap) {
            for (const queues of roomMap.values()) {
              for (const queue of queues) {
                yield* Queue.shutdown(queue);
              }
            }
          }
        }
      }),
    );
    yield* notifyUi({ type: "rooms_changed", roomId });
  });

  const authenticatePeerToken = Effect.fnUntraced(function* (
    roomId: GroupRoomId,
    memberToken: string,
  ) {
    const room = yield* loadRoomRow(roomId);
    if (room.role !== "host") {
      return yield* new GroupRoomError({
        reason: "unauthorized",
        detail: "This server is not the host for that room.",
      });
    }
    const tokenHash = hashToken(memberToken);
    const members = yield* sql<MemberRow>`
      SELECT * FROM group_room_members WHERE room_id = ${roomId} AND token_hash IS NOT NULL
    `.pipe(sqlError("Failed to authenticate peer token."));
    const matched = members.find(
      (member) => member.token_hash !== null && timingSafeEqualHex(member.token_hash, tokenHash),
    );
    if (!matched) {
      return yield* new GroupRoomError({
        reason: "unauthorized",
        detail: "Invalid room member token.",
      });
    }
    return { room, member: matched };
  });

  const appendMessageOnHost = Effect.fnUntraced(function* (input: {
    readonly roomId: GroupRoomId;
    readonly senderType: "human" | "agent" | "system";
    readonly senderId: string;
    readonly senderName: string;
    readonly senderHandle: string | null;
    readonly text: string;
    readonly mentions: ReadonlyArray<string>;
    readonly attachments?: ReadonlyArray<GroupRoomAttachment> | undefined;
    readonly chainId: string | null;
    readonly hopCount: number;
    readonly clientMessageId?: string | undefined;
  }) {
    const room = yield* loadRoomRow(input.roomId);
    const seq = room.last_seq + 1;
    const messageId = GroupRoomMessageId.make(`rmsg-${yield* randomUuidV4}`);
    const createdAt = yield* nowIso;
    const mentionsJson = encodeStringArrayJson(input.mentions);
    const attachmentsJson =
      input.attachments && input.attachments.length > 0
        ? encodeAttachmentsJson([...input.attachments].slice(0, ROOM_MEDIA_MAX_PER_MESSAGE))
        : "[]";
    const clientMessageId = input.clientMessageId ?? null;
    yield* sql`
      INSERT INTO group_room_messages (
        room_id, seq, id, sender_type, sender_id, sender_name, sender_handle,
        text, mentions_json, attachments_json, chain_id, hop_count, client_message_id, created_at
      ) VALUES (
        ${input.roomId}, ${seq}, ${messageId}, ${input.senderType}, ${input.senderId},
        ${input.senderName}, ${input.senderHandle}, ${input.text},
        ${mentionsJson}, ${attachmentsJson}, ${input.chainId}, ${input.hopCount}, ${clientMessageId}, ${createdAt}
      )
    `.pipe(sqlError("Failed to persist room message."));
    yield* sql`
      UPDATE group_rooms
      SET last_seq = ${seq}, state_version = state_version + 1, updated_at = ${createdAt}
      WHERE id = ${input.roomId}
    `.pipe(sqlError("Failed to update room sequence."));
    return { messageId, seq, createdAt };
  });

  const postToHostPeer = Effect.fnUntraced(function* (input: {
    readonly hostUrl: string;
    readonly path: string;
    readonly memberToken?: string;
    readonly body: unknown;
  }) {
    const validatedOrigin = validateRoomHostUrl(input.hostUrl);
    if (!validatedOrigin) {
      return yield* new GroupRoomError({
        reason: "invalid_invite",
        detail: "Room host URL must be a valid http:// or https:// origin with no credentials.",
      });
    }
    const baseRequest = HttpClientRequest.post(
      `${validatedOrigin}${GROUP_ROOM_PEER_ROUTE_PREFIX}${input.path}`,
    );
    const authedRequest = input.memberToken
      ? HttpClientRequest.setHeader(baseRequest, "authorization", `Bearer ${input.memberToken}`)
      : baseRequest;
    const request = yield* HttpClientRequest.bodyJson(authedRequest, input.body).pipe(
      Effect.tapError((cause) =>
        Effect.logWarning("Failed to encode peer request body.").pipe(
          Effect.annotateLogs({ cause }),
        ),
      ),
      Effect.mapError(
        () =>
          new GroupRoomError({
            reason: "invalid_request",
            detail: "Failed to encode room peer request.",
          }),
      ),
    );
    const response = yield* httpClient.execute(request).pipe(
      Effect.provideService(FetchHttpClient.RequestInit, { redirect: "manual" }),
      Effect.timeout(PEER_POST_TIMEOUT),
      Effect.tapError((cause) =>
        Effect.logWarning("Failed to reach room host.").pipe(Effect.annotateLogs({ cause })),
      ),
      Effect.mapError(
        () =>
          new GroupRoomError({
            reason: "peer_unreachable",
            detail: `Could not reach room host at ${validatedOrigin}.`,
          }),
      ),
    );
    if (response.status >= 300 && response.status < 400) {
      yield* Effect.scoped(Effect.asVoid(Stream.toPull(response.stream))).pipe(Effect.ignore);
      return yield* new GroupRoomError({
        reason: "peer_unreachable",
        detail: "Room host redirected the peer request; redirects are not allowed.",
      });
    }
    const contentLengthHeader = response.headers["content-length"];
    if (contentLengthHeader !== undefined) {
      const contentLength = Number(contentLengthHeader);
      if (
        !Number.isFinite(contentLength) ||
        contentLength < 0 ||
        contentLength > PEER_RESPONSE_MAX_BYTES
      ) {
        yield* Effect.scoped(Effect.asVoid(Stream.toPull(response.stream))).pipe(Effect.ignore);
        return yield* new GroupRoomError({
          reason: "peer_unreachable",
          detail: "Room host response exceeded maximum allowed size.",
        });
      }
    }
    const text = yield* readBoundedResponseText(response.stream, PEER_RESPONSE_MAX_BYTES).pipe(
      Effect.timeout(PEER_POST_TIMEOUT),
      Effect.tapError((cause) =>
        Effect.logWarning("Failed to read peer response text.").pipe(
          Effect.annotateLogs({ cause }),
        ),
      ),
      Effect.mapError((cause) =>
        isGroupRoomError(cause)
          ? cause
          : new GroupRoomError({
              reason: "peer_unreachable",
              detail: "Failed to read response from room host.",
            }),
      ),
    );
    if (response.status < 200 || response.status >= 300) {
      let detail = `Room host returned HTTP ${response.status}.`;
      const decodedError = decodePeerErrorBodyJson(text);
      if (decodedError._tag === "Some") {
        detail = decodedError.value.message ?? decodedError.value.detail ?? detail;
      }
      return yield* new GroupRoomError({
        reason:
          response.status >= 500 || response.status === 429 || response.status === 408
            ? "peer_unreachable"
            : response.status === 401 || response.status === 403
              ? "unauthorized"
              : response.status === 404
                ? "not_found"
                : response.status === 409
                  ? "handle_taken"
                  : "invalid_request",
        detail,
      });
    }
    return text;
  });

  // Forward declarations so dispatch execution and host routing can reference each other cleanly.
  let completeHostDispatchFn: (input: {
    readonly roomId: GroupRoomId;
    readonly dispatchId: GroupRoomDispatchId;
    readonly text: string;
    readonly backingThreadId?: ThreadId | null;
    readonly attachments?: ReadonlyArray<GroupRoomAttachment> | undefined;
  }) => Effect.Effect<void, GroupRoomError>;

  const uploadImageToHostPeer = Effect.fnUntraced(function* (input: {
    readonly hostUrl: string;
    readonly memberToken: string;
    readonly roomId: GroupRoomId;
    readonly name: string;
    readonly mimeType: string;
    readonly bytes: Uint8Array;
  }) {
    const validatedOrigin = validateRoomHostUrl(input.hostUrl);
    if (!validatedOrigin) return null;
    const uploadReq = HttpClientRequest.post(
      `${validatedOrigin}${GROUP_ROOM_PEER_ROUTE_PREFIX}/media`,
    ).pipe(
      HttpClientRequest.setHeader("authorization", `Bearer ${input.memberToken}`),
      HttpClientRequest.setHeader("x-room-id", input.roomId),
      HttpClientRequest.setHeader("x-file-name", input.name),
      HttpClientRequest.bodyUint8Array(input.bytes, input.mimeType),
    );
    const bodyText = yield* Effect.scoped(
      Effect.gen(function* () {
        const res = yield* httpClient.execute(uploadReq).pipe(Effect.timeout(PEER_POST_TIMEOUT));
        if (res.status < 200 || res.status >= 300) return null;
        return yield* res.text;
      }),
    ).pipe(Effect.orElseSucceed(() => null));
    if (bodyText === null) return null;
    const parsed = decodeUploadedAttachmentJson(bodyText);
    if (parsed._tag !== "Some") return null;
    saveRoomMediaFile({
      attachmentsDir: mediaAttachmentsDir,
      roomId: input.roomId,
      id: parsed.value.id,
      name: parsed.value.name,
      mimeType: parsed.value.mimeType,
      bytes: input.bytes,
    });
    return parsed.value;
  });

  let failHostDispatchFn: (input: {
    readonly roomId: GroupRoomId;
    readonly dispatchId: GroupRoomDispatchId;
    readonly errorMessage: string;
    readonly keepLocalStarted?: boolean;
  }) => Effect.Effect<void, GroupRoomError>;

  const cancelOutboxRetry = Effect.fnUntraced(function* (roomId: GroupRoomId) {
    const existing = outboxRetryFibers.get(roomId);
    if (existing) {
      outboxRetryFibers.delete(roomId);
      yield* Fiber.interrupt(existing);
    }
  });

  let scheduleOutboxRetryFn: (roomId: GroupRoomId) => Effect.Effect<void>;

  const flushJoinedPeerOutbox = Effect.fnUntraced(function* (roomId: GroupRoomId) {
    const roomResult = yield* loadRoomRow(roomId).pipe(Effect.result);
    if (roomResult._tag === "Failure") {
      if (roomResult.failure.reason === "not_found") return false;
      // Transient local SQLite read failure: keep the retry loop alive instead of stranding the outbox.
      yield* scheduleOutboxRetryFn(roomId);
      return true;
    }
    const room = roomResult.success;
    if (room.role !== "joined") return false;
    if (!room.host_url || !room.member_token) return false;

    const pendingResult = yield* sql<PeerOutboxRow>`
      SELECT * FROM group_room_peer_outbox WHERE room_id = ${roomId} ORDER BY created_at ASC
    `.pipe(sqlError("Failed to read peer outbox."), Effect.result);
    if (pendingResult._tag === "Failure") {
      yield* scheduleOutboxRetryFn(roomId);
      return true;
    }
    const pending = pendingResult.success;

    let needsRetry = false;
    for (const item of pending) {
      const dispatchId = GroupRoomDispatchId.make(item.dispatch_id);
      const itemAttachments = parseJsonAttachments(item.attachments_json);
      const body: GroupRoomPeerMessageRequest =
        item.kind === "agent_reply"
          ? {
              kind: "agent_reply",
              roomId,
              dispatchId,
              text: item.payload_text,
              ...(itemAttachments.length > 0 ? { attachments: [...itemAttachments] } : {}),
            }
          : {
              kind: "agent_error",
              roomId,
              dispatchId,
              error: item.payload_text,
            };
      const postOutcome = yield* postToHostPeer({
        hostUrl: room.host_url,
        path: "/messages",
        memberToken: room.member_token,
        body,
      }).pipe(
        Effect.as("delivered" as const),
        Effect.catch((error) => {
          if (error.reason === "peer_unreachable") {
            return Effect.succeed("retry_later" as const);
          }
          if (error.reason === "unauthorized" || error.reason === "not_found") {
            return Effect.succeed("drop_room" as const);
          }
          return Effect.logWarning(
            "Dropping permanently rejected peer outbox item so subsequent results can advance.",
          ).pipe(
            Effect.annotateLogs({
              roomId,
              dispatchId: item.dispatch_id,
              reason: error.reason,
              detail: error.detail,
            }),
            Effect.as("drop_item" as const),
          );
        }),
      );
      if (postOutcome === "retry_later") {
        needsRetry = true;
        break;
      }
      if (postOutcome === "drop_room") {
        yield* withRoomLock(
          roomId,
          inTransaction(
            "Failed to clear stale peer outbox.",
            Effect.gen(function* () {
              const currentRoom = yield* loadRoomRow(roomId);
              if (currentRoom.member_token !== room.member_token) {
                return;
              }
              yield* sql`DELETE FROM group_room_peer_outbox WHERE room_id = ${roomId}`.pipe(
                sqlError("Failed to delete peer outbox."),
              );
            }),
          ),
        ).pipe(Effect.ignore);
        break;
      }
      yield* sql`
        DELETE FROM group_room_peer_outbox WHERE room_id = ${roomId} AND dispatch_id = ${item.dispatch_id}
      `.pipe(Effect.ignore);
    }
    if (needsRetry) {
      yield* scheduleOutboxRetryFn(roomId);
    }
    return needsRetry;
  });

  scheduleOutboxRetryFn = Effect.fnUntraced(function* (roomId: GroupRoomId) {
    if (outboxRetryFibers.has(roomId)) return;
    let fiber: Fiber.Fiber<void> | null = null;
    const retryProgram = Effect.gen(function* () {
      let delayMs = 1_000;
      while (true) {
        yield* Effect.sleep(Duration.millis(delayMs));
        const stillPending = yield* flushJoinedPeerOutbox(roomId);
        if (!stillPending) return;
        delayMs = Math.min(delayMs * 2, 15_000);
      }
    }).pipe(
      Effect.ensuring(
        Effect.sync(() => {
          if (fiber !== null && outboxRetryFibers.get(roomId) === fiber) {
            outboxRetryFibers.delete(roomId);
          }
        }),
      ),
    );
    fiber = yield* Effect.forkIn(retryProgram, serviceScope);
    outboxRetryFibers.set(roomId, fiber);
  });

  const runLocalDispatch = Effect.fnUntraced(function* (dispatch: GroupRoomPeerDispatchPayload) {
    // Perform admission, host running-status check, durable local-dispatch deduplication,
    // config snapshotting, and activeDispatches registration atomically under the per-room lock
    // so Stop All cannot race dispatch delivery and restarts cannot submit the same turn twice.
    const admitted = yield* withRoomLock(
      dispatch.roomId,
      Effect.gen(function* () {
        const key = dispatchKey(dispatch.roomId, dispatch.dispatchId);
        if (activeDispatches.has(key) || completedLocalDispatches.has(key)) {
          return { kind: "skip" as const };
        }

        const roomResult = yield* loadRoomRow(dispatch.roomId).pipe(Effect.result);
        if (roomResult._tag === "Failure") {
          if (roomResult.failure.reason === "not_found") {
            return { kind: "skip" as const };
          }
          return yield* roomResult.failure;
        }
        const room = roomResult.success;

        if (room.role === "host") {
          const statusRows = yield* sql<{ readonly status: string }>`
            SELECT status FROM group_room_dispatches
            WHERE room_id = ${dispatch.roomId} AND id = ${dispatch.dispatchId}
            LIMIT 1
          `.pipe(sqlError("Failed to verify host dispatch status."));
          if (statusRows[0]?.status !== "running") {
            recordCompletedLocalDispatch(dispatch.roomId, dispatch.dispatchId);
            return { kind: "skip" as const };
          }
        }

        const existingLocalRows = yield* sql<LocalDispatchRow>`
          SELECT * FROM group_room_local_dispatches
          WHERE room_id = ${dispatch.roomId} AND dispatch_id = ${dispatch.dispatchId}
          LIMIT 1
        `.pipe(sqlError("Failed to check local dispatch deduplication state."));
        const existingLocal = existingLocalRows[0];

        const existingOutbox = yield* sql<{ readonly dispatch_id: string }>`
          SELECT dispatch_id FROM group_room_peer_outbox
          WHERE room_id = ${dispatch.roomId} AND dispatch_id = ${dispatch.dispatchId}
          LIMIT 1
        `.pipe(sqlError("Failed to check peer outbox before local dispatch."));
        if (existingOutbox.length > 0) {
          // If the local row is still 'started' or 'cancelling' (e.g. peer restarted after
          // a failed timeout/recovery interrupt), restore its cancel retry while preserving the outbox.
          if (existingLocal?.status === "started" || existingLocal?.status === "cancelling") {
            return {
              kind: "flush_outbox_with_cancel_retry" as const,
              projectId: existingLocal.project_id
                ? ProjectId.make(existingLocal.project_id)
                : room.local_project_id
                  ? ProjectId.make(room.local_project_id)
                  : null,
              threadId: existingLocal.thread_id
                ? ThreadId.make(existingLocal.thread_id)
                : existingLocal.fallback_thread_id
                  ? ThreadId.make(existingLocal.fallback_thread_id)
                  : room.backing_thread_id
                    ? ThreadId.make(room.backing_thread_id)
                    : null,
              runId: existingLocal.run_id ? (existingLocal.run_id as RunId) : null,
            };
          }
          recordCompletedLocalDispatch(dispatch.roomId, dispatch.dispatchId);
          return { kind: "flush_outbox" as const };
        }

        let resumeRun: { readonly threadId: ThreadId; readonly runId: RunId | null } | null = null;
        if (existingLocal) {
          if (existingLocal.status === "completed") {
            recordCompletedLocalDispatch(dispatch.roomId, dispatch.dispatchId);
            return { kind: "flush_outbox" as const };
          }
          if (existingLocal.status === "cancelled") {
            recordCompletedLocalDispatch(dispatch.roomId, dispatch.dispatchId);
            return { kind: "skip" as const };
          }
          if (existingLocal.status === "cancelling") {
            return {
              kind: "cancel_retry_only" as const,
              projectId: existingLocal.project_id
                ? ProjectId.make(existingLocal.project_id)
                : room.local_project_id
                  ? ProjectId.make(room.local_project_id)
                  : null,
              threadId: existingLocal.thread_id
                ? ThreadId.make(existingLocal.thread_id)
                : existingLocal.fallback_thread_id
                  ? ThreadId.make(existingLocal.fallback_thread_id)
                  : room.backing_thread_id
                    ? ThreadId.make(room.backing_thread_id)
                    : null,
              runId: existingLocal.run_id ? (existingLocal.run_id as RunId) : null,
            };
          }
          if (existingLocal.thread_id !== null && existingLocal.run_id !== null) {
            resumeRun = {
              threadId: ThreadId.make(existingLocal.thread_id),
              runId: existingLocal.run_id as RunId,
            };
          } else {
            // Peer crashed mid-launch before recording thread/run; cancel any accepted run by
            // deterministic messageId before reporting recovery failure.
            const errorMessage =
              "Peer restarted while starting this turn; mention the agent again to retry.";
            return {
              kind: "recover_interrupted" as const,
              roomRole: room.role,
              projectId: existingLocal.project_id
                ? ProjectId.make(existingLocal.project_id)
                : room.local_project_id
                  ? ProjectId.make(room.local_project_id)
                  : null,
              backingThreadId: existingLocal.thread_id
                ? ThreadId.make(existingLocal.thread_id)
                : existingLocal.fallback_thread_id
                  ? ThreadId.make(existingLocal.fallback_thread_id)
                  : room.backing_thread_id
                    ? ThreadId.make(room.backing_thread_id)
                    : null,
              errorMessage,
            };
          }
        }

        // Load room components BEFORE inserting the 'started' row so a transient read failure
        // never leaves a phantom 'started' row that a retry would mistake for an interrupted launch.
        const { agents } = yield* loadRoomComponents(room, { limit: 1 });
        const localAgent = agents.find((agent) => agent.id === room.local_agent_id);
        const launchConfig = {
          roomRole: room.role,
          roomTitle: room.title,
          agentHandle: localAgent?.handle ?? "agent",
          projectId:
            resumeRun !== null && existingLocal?.project_id
              ? ProjectId.make(existingLocal.project_id)
              : room.local_project_id
                ? ProjectId.make(room.local_project_id)
                : null,
          modelSelection: parseStoredModelSelection(room.local_model_selection_json),
          runtimeMode: parseStoredRuntimeMode(room.local_runtime_mode),
          shareReasoning: room.share_reasoning === 1,
          backingThreadId: room.backing_thread_id ? ThreadId.make(room.backing_thread_id) : null,
        };

        const promptHash = hashToken(dispatch.promptText);
        if (!existingLocal) {
          const now = yield* nowIso;
          yield* sql`
            INSERT INTO group_room_local_dispatches (
              room_id, dispatch_id, status, project_id, fallback_thread_id, thread_id, run_id, prompt_hash, updated_at
            ) VALUES (
              ${dispatch.roomId}, ${dispatch.dispatchId}, 'started',
              ${launchConfig.projectId}, ${launchConfig.backingThreadId}, NULL, NULL, ${promptHash}, ${now}
            )
          `.pipe(sqlError("Failed to record started local dispatch."));
        }

        const entry: ActiveLocalDispatch = {
          roomId: dispatch.roomId,
          dispatchId: dispatch.dispatchId,
          fiber: null,
          threadId: resumeRun?.threadId ?? null,
          runId: resumeRun?.runId ?? null,
          cancelled: false,
          cancelPending: false,
        };
        activeDispatches.set(key, entry);
        return { kind: "run" as const, entry, launchConfig, resumeRun };
      }),
    );

    if (admitted.kind === "skip") return;
    if (admitted.kind === "flush_outbox") {
      yield* flushJoinedPeerOutbox(dispatch.roomId);
      return;
    }
    if (admitted.kind === "flush_outbox_with_cancel_retry") {
      yield* scheduleCancelRetry({
        roomId: dispatch.roomId,
        dispatchId: dispatch.dispatchId,
        projectId: admitted.projectId,
        threadId: admitted.threadId,
        runId: admitted.runId,
        preserveOutbox: true,
      });
      yield* flushJoinedPeerOutbox(dispatch.roomId);
      return;
    }
    if (admitted.kind === "cancel_retry_only") {
      yield* scheduleCancelRetry({
        roomId: dispatch.roomId,
        dispatchId: dispatch.dispatchId,
        projectId: admitted.projectId,
        threadId: admitted.threadId,
        runId: admitted.runId,
      });
      return;
    }
    if (admitted.kind === "recover_interrupted") {
      const cancelled = yield* agentRunner.cancelTurn({
        roomId: dispatch.roomId,
        dispatchId: dispatch.dispatchId,
        projectId: admitted.projectId,
        backingThreadId: admitted.backingThreadId,
        runId: null,
      });
      if (!cancelled) {
        yield* scheduleCancelRetry({
          roomId: dispatch.roomId,
          dispatchId: dispatch.dispatchId,
          projectId: admitted.projectId,
          threadId: admitted.backingThreadId,
          runId: null,
          preserveOutbox: true,
        });
      }
      if (admitted.roomRole === "joined") {
        const clampedError = clampPeerMessagePayloadText({
          roomId: dispatch.roomId,
          dispatchId: dispatch.dispatchId,
          kind: "agent_error",
          text: admitted.errorMessage,
        });
        yield* withRoomLock(
          dispatch.roomId,
          inTransaction(
            "Failed to record interrupted joined dispatch recovery.",
            Effect.gen(function* () {
              const now = yield* nowIso;
              const nextStatus = cancelled ? "completed" : "cancelling";
              yield* sql`
                UPDATE group_room_local_dispatches
                SET status = ${nextStatus}, updated_at = ${now}
                WHERE room_id = ${dispatch.roomId} AND dispatch_id = ${dispatch.dispatchId}
              `.pipe(sqlError("Failed to update interrupted local dispatch status."));
              yield* sql`
                INSERT OR REPLACE INTO group_room_peer_outbox (
                  room_id, dispatch_id, kind, payload_text, created_at
                ) VALUES (
                  ${dispatch.roomId}, ${dispatch.dispatchId}, 'agent_error', ${clampedError}, ${now}
                )
              `.pipe(sqlError("Failed to enqueue interrupted recovery error in outbox."));
            }),
          ),
        );
        if (cancelled) {
          recordCompletedLocalDispatch(dispatch.roomId, dispatch.dispatchId);
        }
        yield* flushJoinedPeerOutbox(dispatch.roomId);
        return;
      }
      yield* failHostDispatchFn({
        roomId: dispatch.roomId,
        dispatchId: dispatch.dispatchId,
        errorMessage: admitted.errorMessage,
        keepLocalStarted: !cancelled,
      });
      if (cancelled) {
        recordCompletedLocalDispatch(dispatch.roomId, dispatch.dispatchId);
      }
      return;
    }

    const { entry, launchConfig, resumeRun } = admitted;

    let persistedTerminal = false;
    let interruptPending = false;

    const runProgram = Effect.gen(function* () {
      if (entry.cancelled) return;

      const onTurnStarted = Effect.fn("GroupRoomService.onTurnStarted")(function* (started: {
        readonly threadId: ThreadId;
        readonly runId: RunId | null;
      }) {
        entry.threadId = started.threadId;
        entry.runId = started.runId;
        // Retry transient SQLite failures when persisting thread/run IDs so startup
        // recovery and cancellation always have the accepted run identifiers.
        let delayMs = 100;
        for (let attempt = 0; attempt < 5; attempt++) {
          const saved = yield* withRoomLock(
            dispatch.roomId,
            Effect.gen(function* () {
              const now = yield* nowIso;
              yield* sql`
                UPDATE group_room_local_dispatches
                SET thread_id = ${started.threadId}, run_id = ${started.runId}, updated_at = ${now}
                WHERE room_id = ${dispatch.roomId} AND dispatch_id = ${dispatch.dispatchId}
              `.pipe(sqlError("Failed to persist started local dispatch run IDs."));
              if (started.threadId !== launchConfig.backingThreadId) {
                yield* sql`
                  UPDATE group_rooms
                  SET backing_thread_id = ${started.threadId}, updated_at = ${now}
                  WHERE id = ${dispatch.roomId}
                `.pipe(Effect.ignore);
              }
            }),
          ).pipe(Effect.result);
          if (saved._tag === "Success") break;
          yield* Effect.sleep(Duration.millis(delayMs));
          delayMs = Math.min(delayMs * 2, 500);
        }
        if (started.threadId !== launchConfig.backingThreadId) {
          yield* notifyUi({ type: "rooms_changed", roomId: dispatch.roomId });
        }
      });

      const onInterruptFailed = Effect.fn("GroupRoomService.onInterruptFailed")(function* (failed: {
        readonly threadId: ThreadId | null;
        readonly runId: RunId | null;
      }) {
        interruptPending = true;
        entry.cancelPending = true;
        if (failed.threadId !== null) entry.threadId = failed.threadId;
        if (failed.runId !== null) entry.runId = failed.runId;
        const now = yield* nowIso;
        yield* sql`
          UPDATE group_room_local_dispatches
          SET
            status = 'cancelling',
            thread_id = COALESCE(${failed.threadId}, thread_id),
            run_id = COALESCE(${failed.runId}, run_id),
            updated_at = ${now}
          WHERE room_id = ${dispatch.roomId} AND dispatch_id = ${dispatch.dispatchId}
        `.pipe(Effect.ignore);
        yield* scheduleCancelRetry({
          roomId: dispatch.roomId,
          dispatchId: dispatch.dispatchId,
          projectId: launchConfig.projectId,
          threadId: failed.threadId ?? launchConfig.backingThreadId,
          runId: failed.runId,
          preserveOutbox: true,
        });
      });

      const loadExpectedPromptHashes = Effect.fn("GroupRoomService.loadExpectedPromptHashes")(
        function* () {
          const rows = yield* sql<{
            readonly dispatch_id: string;
            readonly prompt_hash: string | null;
          }>`
            SELECT dispatch_id, prompt_hash FROM group_room_local_dispatches
            WHERE room_id = ${dispatch.roomId} AND prompt_hash IS NOT NULL
          `.pipe(sqlError("Failed to load room prompt integrity hashes."));
          const hashes = new Map<string, string>();
          for (const row of rows) {
            if (row.prompt_hash !== null) {
              hashes.set(
                `room-msg:${encodeURIComponent(dispatch.roomId)}:${encodeURIComponent(row.dispatch_id)}`,
                row.prompt_hash,
              );
            }
          }
          return hashes as ReadonlyMap<string, string>;
        },
      );

      const onProgress = Effect.fn("GroupRoomService.onProgress")(
        function* (update: GroupRoomAgentRunner.GroupRoomAgentProgressUpdate) {
          if (entry.cancelled) return;
          const progress = {
            roomId: dispatch.roomId,
            dispatchId: dispatch.dispatchId,
            agentHandle: launchConfig.agentHandle,
            phase: update.phase,
            summary: update.summary,
            reasoningText: update.reasoningText,
            ...(update.streamingText !== undefined ? { streamingText: update.streamingText } : {}),
            updatedAt: yield* nowIso,
          };
          yield* notifyUi({
            type: "agent_progress",
            roomId: dispatch.roomId,
            progress,
          });
          if (launchConfig.roomRole === "host") {
            yield* pushToAllPeers(dispatch.roomId, {
              type: "progress",
              progress,
            });
          } else {
            const roomRow = yield* loadRoomRow(dispatch.roomId);
            if (roomRow.host_url && roomRow.member_token) {
              yield* postToHostPeer({
                hostUrl: roomRow.host_url,
                path: "/messages",
                memberToken: roomRow.member_token,
                body: {
                  kind: "agent_progress",
                  roomId: dispatch.roomId,
                  dispatchId: dispatch.dispatchId,
                  phase: update.phase,
                  summary: update.summary,
                  reasoningText: update.reasoningText,
                  ...(update.streamingText !== undefined
                    ? { streamingText: update.streamingText }
                    : {}),
                } satisfies GroupRoomPeerMessageRequest,
              });
            }
          }
        },
        (effect) => Effect.ignore(effect),
      );

      const result = yield* agentRunner.runTurn({
        roomId: dispatch.roomId,
        roomTitle: launchConfig.roomTitle,
        dispatchId: dispatch.dispatchId,
        agentHandle: launchConfig.agentHandle,
        promptText: dispatch.promptText,
        projectId: launchConfig.projectId,
        modelSelection: launchConfig.modelSelection,
        runtimeMode: launchConfig.runtimeMode,
        backingThreadId: launchConfig.backingThreadId,
        loadExpectedPromptHashes,
        resumeRun,
        isCancelled: () => entry.cancelled,
        onTurnStarted,
        onInterruptFailed,
        onProgress,
        shareReasoning: launchConfig.shareReasoning,
      });

      if (entry.cancelled) return;

      const clampedReplyText =
        launchConfig.roomRole === "joined"
          ? clampPeerMessagePayloadText({
              roomId: dispatch.roomId,
              dispatchId: dispatch.dispatchId,
              kind: "agent_reply",
              text: result.text,
            })
          : result.text;

      const retryTerminalCommit = Effect.fnUntraced(function* (
        attempt: Effect.Effect<void, GroupRoomError>,
      ) {
        let delayMs = 250;
        while (!entry.cancelled) {
          const outcome = yield* attempt.pipe(Effect.result);
          if (outcome._tag === "Success") {
            persistedTerminal = true;
            return true;
          }
          if (outcome.failure.reason === "not_found") {
            persistedTerminal = true;
            return false;
          }
          yield* Effect.sleep(Duration.millis(delayMs));
          delayMs = Math.min(delayMs * 2, 5_000);
        }
        return false;
      });

      const storeOrUploadImages = Effect.fn("GroupRoomService.storeOrUploadImages")(function* (
        images: ReadonlyArray<RoomRawImage>,
      ) {
        const stored: Array<GroupRoomAttachment> = [];
        const limited = images.slice(0, ROOM_MEDIA_MAX_PER_MESSAGE);
        if (limited.length === 0) return stored;
        if (launchConfig.roomRole === "host") {
          for (const img of limited) {
            const saved = saveRoomMediaFile({
              attachmentsDir: mediaAttachmentsDir,
              roomId: dispatch.roomId,
              name: img.name,
              mimeType: img.mimeType,
              bytes: img.bytes,
              ...(img.htmlRender ? { htmlRender: img.htmlRender } : {}),
            });
            if (saved) stored.push(saved);
          }
          return stored;
        }
        const roomRow = yield* loadRoomRow(dispatch.roomId).pipe(Effect.option);
        if (roomRow._tag !== "Some" || !roomRow.value.host_url || !roomRow.value.member_token) {
          return stored;
        }
        for (const img of limited) {
          const uploaded = yield* uploadImageToHostPeer({
            hostUrl: roomRow.value.host_url,
            memberToken: roomRow.value.member_token,
            roomId: dispatch.roomId,
            name: img.name,
            mimeType: img.mimeType,
            bytes: img.bytes,
          });
          if (uploaded) {
            stored.push(img.htmlRender ? { ...uploaded, htmlRender: img.htmlRender } : uploaded);
          }
        }
        return stored;
      });

      const replyAttachments =
        result.attachments && result.attachments.length > 0
          ? yield* storeOrUploadImages(result.attachments).pipe(Effect.orElseSucceed(() => []))
          : [];

      if (launchConfig.roomRole === "host") {
        // Host-local completion commits group_room_dispatches, group_room_local_dispatches,
        // backing_thread_id, and the room reply in a single atomic transaction, retrying
        // transient SQLite failures until committed or cancelled.
        yield* retryTerminalCommit(
          completeHostDispatchFn({
            roomId: dispatch.roomId,
            dispatchId: dispatch.dispatchId,
            text: result.text,
            backingThreadId: result.backingThreadId,
            ...(replyAttachments.length > 0 ? { attachments: replyAttachments } : {}),
          }),
        );
      } else {
        const replyAttachmentsJson =
          replyAttachments.length > 0 ? encodeAttachmentsJson(replyAttachments) : "[]";
        const committedJoined = yield* retryTerminalCommit(
          withRoomLock(
            dispatch.roomId,
            inTransaction(
              "Failed to commit completed local dispatch.",
              Effect.gen(function* () {
                const now = yield* nowIso;
                yield* sql`
                  UPDATE group_room_local_dispatches
                  SET status = 'completed', updated_at = ${now}
                  WHERE room_id = ${dispatch.roomId} AND dispatch_id = ${dispatch.dispatchId}
                `.pipe(sqlError("Failed to update local dispatch status."));
                if (
                  result.backingThreadId !== null &&
                  result.backingThreadId !== launchConfig.backingThreadId
                ) {
                  yield* sql`
                    UPDATE group_rooms
                    SET backing_thread_id = ${result.backingThreadId}, updated_at = ${now}
                    WHERE id = ${dispatch.roomId}
                  `.pipe(sqlError("Failed to save backing thread id."));
                }
                yield* sql`
                  INSERT OR REPLACE INTO group_room_peer_outbox (
                    room_id, dispatch_id, kind, payload_text, attachments_json, created_at
                  ) VALUES (
                    ${dispatch.roomId}, ${dispatch.dispatchId}, 'agent_reply', ${clampedReplyText}, ${replyAttachmentsJson}, ${now}
                  )
                `.pipe(sqlError("Failed to enqueue peer reply in outbox."));
              }),
            ),
          ),
        );
        if (committedJoined) {
          yield* flushJoinedPeerOutbox(dispatch.roomId);
        }
      }
    }).pipe(
      Effect.catch((error) =>
        Effect.gen(function* () {
          if (entry.cancelled) return;
          const clampedErrorText = clampPeerMessagePayloadText({
            roomId: dispatch.roomId,
            dispatchId: dispatch.dispatchId,
            kind: "agent_error",
            text: error.message,
          });

          let delayMs = 250;
          while (!entry.cancelled) {
            const roomResult = yield* loadRoomRow(dispatch.roomId).pipe(Effect.result);
            if (roomResult._tag === "Failure") {
              if (roomResult.failure.reason === "not_found") {
                persistedTerminal = true;
                return;
              }
              yield* Effect.sleep(Duration.millis(delayMs));
              delayMs = Math.min(delayMs * 2, 5_000);
              continue;
            }
            const roomRole = roomResult.success.role;
            if (roomRole === "host") {
              const failed = yield* failHostDispatchFn({
                roomId: dispatch.roomId,
                dispatchId: dispatch.dispatchId,
                errorMessage: error.message,
                keepLocalStarted: interruptPending,
              }).pipe(Effect.result);
              if (failed._tag === "Success" || failed.failure.reason === "not_found") {
                persistedTerminal = true;
                return;
              }
            } else {
              const committed = yield* withRoomLock(
                dispatch.roomId,
                inTransaction(
                  "Failed to commit failed local dispatch.",
                  Effect.gen(function* () {
                    const now = yield* nowIso;
                    const nextLocalStatus = interruptPending ? "cancelling" : "completed";
                    yield* sql`
                      UPDATE group_room_local_dispatches
                      SET status = ${nextLocalStatus}, updated_at = ${now}
                      WHERE room_id = ${dispatch.roomId} AND dispatch_id = ${dispatch.dispatchId}
                    `.pipe(sqlError("Failed to update failed local dispatch status."));
                    yield* sql`
                      INSERT OR REPLACE INTO group_room_peer_outbox (
                        room_id, dispatch_id, kind, payload_text, created_at
                      ) VALUES (
                        ${dispatch.roomId}, ${dispatch.dispatchId}, 'agent_error', ${clampedErrorText}, ${now}
                      )
                    `.pipe(sqlError("Failed to enqueue peer error in outbox."));
                  }),
                ),
              ).pipe(Effect.result);
              if (committed._tag === "Success") {
                persistedTerminal = true;
                yield* flushJoinedPeerOutbox(dispatch.roomId);
                return;
              }
              if (committed.failure.reason === "not_found") {
                persistedTerminal = true;
                return;
              }
            }
            yield* Effect.sleep(Duration.millis(delayMs));
            delayMs = Math.min(delayMs * 2, 5_000);
          }
        }),
      ),
      Effect.ensuring(
        Effect.sync(() => {
          if ((persistedTerminal && !interruptPending) || entry.cancelled) {
            recordCompletedLocalDispatch(dispatch.roomId, dispatch.dispatchId);
          }
          activeDispatches.delete(dispatchKey(dispatch.roomId, dispatch.dispatchId));
        }),
      ),
    );

    entry.fiber = yield* Effect.forkIn(runProgram, serviceScope);
  });

  const deliverOutboxDispatches = Effect.fnUntraced(function* (
    roomId: GroupRoomId,
    items: ReadonlyArray<PendingDispatchOutboxItem>,
  ) {
    // Runs strictly AFTER state commits: transient read hiccups must never escape and fail
    // the committed write or silently drop follow-up turns.
    for (const item of items) {
      if (item.isHostLocal) {
        const started = yield* runLocalDispatch(item.payload).pipe(
          Effect.as(true),
          Effect.catch((cause) =>
            Effect.logWarning(
              "Transient error starting host-local follow-up dispatch; scheduling retry.",
            ).pipe(
              Effect.annotateLogs({ roomId, dispatchId: item.payload.dispatchId, cause }),
              Effect.as(false),
            ),
          ),
        );
        if (!started) {
          const retryLocal = Effect.gen(function* () {
            let delayMs = 1_000;
            while (true) {
              yield* Effect.sleep(Duration.millis(delayMs));
              const ok = yield* runLocalDispatch(item.payload).pipe(
                Effect.as(true),
                Effect.orElseSucceed(() => false),
              );
              if (ok) return;
              delayMs = Math.min(delayMs * 2, 5_000);
            }
          });
          yield* Effect.forkIn(retryLocal, serviceScope);
        }
      } else {
        // Re-verify running status under the per-room lock before pushing to peer SSE
        // so Stop All cannot be overtaken by a stale dispatch frame. On transient DB read
        // failure, disconnect the member's live SSE queues so reconnect replay delivers the turn.
        yield* withRoomLock(
          roomId,
          Effect.gen(function* () {
            const rowsResult = yield* sql<{ readonly status: string }>`
              SELECT status FROM group_room_dispatches
              WHERE room_id = ${roomId} AND id = ${item.payload.dispatchId}
              LIMIT 1
            `.pipe(sqlError("Failed to check dispatch status before delivery."), Effect.result);
            if (rowsResult._tag === "Failure") {
              const queues = peerQueues.get(roomId)?.get(item.ownerMemberId);
              if (queues) {
                for (const queue of queues) {
                  yield* Queue.shutdown(queue);
                }
              }
              return;
            }
            if (rowsResult.success[0]?.status !== "running") return;
            yield* pushToMemberPeers(roomId, item.ownerMemberId, {
              type: "dispatch",
              dispatch: item.payload,
            });
          }),
        );
      }
    }
  });

  const prepareDispatchesInTx = Effect.fnUntraced(function* (input: {
    readonly roomId: GroupRoomId;
    readonly chainId: string;
    readonly triggerMessageId: GroupRoomMessageId;
    readonly hopCount: number;
    readonly targetAgents: ReadonlyArray<GroupRoomAgent>;
  }): Effect.fn.Return<ReadonlyArray<PendingDispatchOutboxItem>, GroupRoomError> {
    const room = yield* loadRoomRow(input.roomId);
    const { members, agents, messages, agentRows } = yield* loadRoomComponents(room, {
      limit: SNAPSHOT_MESSAGE_LIMIT,
    });
    const agentRowById = new Map<string, AgentRow>(agentRows.map((row) => [row.id, row]));
    const outbox: Array<PendingDispatchOutboxItem> = [];

    for (const target of input.targetAgents) {
      const dispatchId = GroupRoomDispatchId.make(`rdisp-${yield* randomUuidV4}`);
      const row = agentRowById.get(target.id);
      const lastSeenSeq = row?.last_seen_seq ?? 0;
      const isFirstTurn = lastSeenSeq === 0;
      // Exclude the agent's own messages so advancing `last_seen_seq` only to `delivered_up_to_seq`
      // never causes an agent to miss intervening messages or re-read its own replies.
      const deltaMessages = messages.filter(
        (message) => message.seq > lastSeenSeq && message.senderId !== target.id,
      );
      const deliveredMessages =
        deltaMessages.length > 0
          ? deltaMessages
          : messages.filter((message) => message.senderId !== target.id).slice(-10);
      const deliveredUpToSeq = deliveredMessages.at(-1)?.seq ?? room.last_seq;

      const boundedPayload = buildBoundedDispatchPayload({
        basePayload: {
          dispatchId,
          roomId: input.roomId,
          chainId: input.chainId,
          targetAgentId: target.id,
          triggerMessageId: input.triggerMessageId,
          hopCount: input.hopCount,
          lastSeenSeq: deliveredUpToSeq,
        },
        roomTitle: room.title,
        selfAgent: target,
        members,
        agents,
        deliveredMessages,
        isFirstTurn,
      });
      const promptText = boundedPayload.promptText;

      const isHostLocal = target.ownerMemberId === room.local_member_id;
      if (!isHostLocal && !isPeerMemberOnline(room, target.ownerMemberId)) {
        const remainingRows = yield* sql<{ readonly count: number }>`
          SELECT COUNT(*) AS count FROM group_room_dispatches
          WHERE room_id = ${input.roomId} AND target_agent_id = ${target.id} AND status = 'running'
        `.pipe(sqlError("Failed to count running dispatches for offline agent."));
        const nextStatus = (remainingRows[0]?.count ?? 0) > 0 ? "running" : "error";
        yield* sql`
          UPDATE group_room_agents
          SET status = ${nextStatus}, last_error = ${`@${target.handle} is offline right now.`}
          WHERE room_id = ${input.roomId} AND id = ${target.id}
        `.pipe(sqlError("Failed to update offline agent status."));
        yield* appendMessageOnHost({
          roomId: input.roomId,
          senderType: "system",
          senderId: "system",
          senderName: "System",
          senderHandle: null,
          text: `@${target.handle} (${target.ownerDisplayName}'s T3) is currently offline and could not respond.`,
          mentions: [],
          chainId: input.chainId,
          hopCount: input.hopCount,
        });
        continue;
      }

      const createdAt = yield* nowIso;
      yield* sql`
        INSERT INTO group_room_dispatches (
          room_id, id, chain_id, target_agent_id, trigger_message_id, hop_count,
          prompt_text, delivered_up_to_seq, status, created_at, completed_at
        ) VALUES (
          ${input.roomId}, ${dispatchId}, ${input.chainId}, ${target.id}, ${input.triggerMessageId},
          ${input.hopCount}, ${promptText}, ${deliveredUpToSeq}, 'running', ${createdAt}, NULL
        )
      `.pipe(sqlError("Failed to record dispatch."));
      yield* sql`
        UPDATE group_room_agents
        SET status = 'running', last_error = NULL
        WHERE room_id = ${input.roomId} AND id = ${target.id}
      `.pipe(sqlError("Failed to mark agent running."));
      yield* sql`
        UPDATE group_rooms
        SET state_version = state_version + 1, updated_at = ${createdAt}
        WHERE id = ${input.roomId}
      `.pipe(sqlError("Failed to bump room state version on dispatch."));

      outbox.push({
        isHostLocal,
        ownerMemberId: target.ownerMemberId,
        payload: boundedPayload,
      });
    }

    return outbox;
  });

  const routeAndPersistMessageInTx = Effect.fnUntraced(function* (input: {
    readonly roomId: GroupRoomId;
    readonly senderType: "human" | "agent";
    readonly senderId: string;
    readonly senderName: string;
    readonly senderHandle: string | null;
    readonly senderAgentId: GroupRoomAgentId | null;
    readonly text: string;
    readonly attachments?: ReadonlyArray<GroupRoomAttachment> | undefined;
    readonly chainIdOverride?: string | null;
    readonly clientMessageId?: string | undefined;
  }) {
    if (input.clientMessageId !== undefined) {
      const duplicateRows = yield* sql<{ readonly id: string }>`
        SELECT id FROM group_room_messages
        WHERE room_id = ${input.roomId}
          AND sender_id = ${input.senderId}
          AND client_message_id = ${input.clientMessageId}
        LIMIT 1
      `.pipe(sqlError("Failed to check for duplicate client message id."));
      if (duplicateRows[0]) {
        return {
          messageId: GroupRoomMessageId.make(duplicateRows[0].id),
          outbox: [] as ReadonlyArray<PendingDispatchOutboxItem>,
          deduplicated: true as const,
        };
      }
    }
    const room = yield* loadRoomRow(input.roomId);
    const { agents } = yield* loadRoomComponents(room, { limit: 1 });
    const policy = parseStoredPolicy(room.policy_json);

    const effectiveChainId =
      input.senderType === "agent" ? (input.chainIdOverride ?? room.active_chain_id) : null;

    let currentChainTurns = 0;
    if (effectiveChainId !== null) {
      const chainRows = yield* sql<ChainRow>`
        SELECT * FROM group_room_chains WHERE room_id = ${input.roomId} AND id = ${effectiveChainId}
      `.pipe(sqlError("Failed to load chain state."));
      currentChainTurns = chainRows[0]?.consecutive_agent_turns ?? 0;
    }

    const runningDispatches = yield* sql<DispatchRow>`
      SELECT * FROM group_room_dispatches
      WHERE room_id = ${input.roomId} AND status = 'running'
    `.pipe(sqlError("Failed to inspect running dispatches."));

    const runningAgentIdsInChain = new Set<GroupRoomAgentId>(
      runningDispatches
        .filter((dispatch) => effectiveChainId !== null && dispatch.chain_id === effectiveChainId)
        .map((dispatch) => GroupRoomAgentId.make(dispatch.target_agent_id)),
    );

    const freshChainId = `chain-${yield* randomUuidV4}`;
    const decision = routeRoomMessage({
      senderType: input.senderType,
      senderAgentId: input.senderAgentId,
      text: input.text,
      agents,
      policy,
      chainId: effectiveChainId,
      consecutiveAgentTurns: currentChainTurns,
      runningAgentIdsInChain,
      nextChainId: () => freshChainId,
    });

    const { messageId } = yield* appendMessageOnHost({
      roomId: input.roomId,
      senderType: input.senderType,
      senderId: input.senderId,
      senderName: input.senderName,
      senderHandle: input.senderHandle,
      text: input.text,
      mentions: decision.mentions,
      ...(input.attachments && input.attachments.length > 0
        ? { attachments: input.attachments }
        : {}),
      chainId: decision.chainId,
      hopCount: decision.hopCount,
      clientMessageId: input.clientMessageId,
    });

    const now = yield* nowIso;
    if (decision.createsNewChain && decision.chainId !== null) {
      yield* sql`
        INSERT INTO group_room_chains (
          room_id, id, consecutive_agent_turns, paused_by_fuse,
          paused_pending_targets_json, pause_token, updated_at
        ) VALUES (
          ${input.roomId}, ${decision.chainId}, 0, 0, '[]', NULL, ${now}
        )
      `.pipe(sqlError("Failed to create room chain."));
      yield* sql`
        UPDATE group_rooms
        SET active_chain_id = ${decision.chainId}, updated_at = ${now}
        WHERE id = ${input.roomId}
      `.pipe(sqlError("Failed to update active chain id."));
    } else if (decision.updatesChainState && decision.chainId !== null) {
      // Preserve any already-deferred fuse targets on this chain so a second reply hitting
      // the fuse appends to the pending queue instead of silently overwriting earlier targets.
      const existingChainRows = yield* sql<ChainRow>`
        SELECT * FROM group_room_chains WHERE room_id = ${input.roomId} AND id = ${decision.chainId}
        LIMIT 1
      `.pipe(sqlError("Failed to load existing chain pause state."));
      const existingChain = existingChainRows[0];
      const existingPendingIds = existingChain
        ? parseJsonStringArray(existingChain.paused_pending_targets_json)
        : [];
      const mergedPaused = existingChain?.paused_by_fuse === 1 || decision.pausedByFuse;
      // Persist stable agent IDs so renaming or swapping handles before Continue never drops or misroutes turns.
      const mergedPendingTargetIds = mergedPaused
        ? [...new Set([...existingPendingIds, ...decision.pausedPendingTargetIds])]
        : [];
      const pauseToken = mergedPaused ? (existingChain?.pause_token ?? randomSecret()) : null;
      yield* sql`
        INSERT INTO group_room_chains (
          room_id, id, consecutive_agent_turns, paused_by_fuse,
          paused_pending_targets_json, pause_token, updated_at
        ) VALUES (
          ${input.roomId}, ${decision.chainId}, ${decision.consecutiveAgentTurns},
          ${mergedPaused ? 1 : 0},
          ${encodeStringArrayJson(mergedPendingTargetIds)},
          ${pauseToken}, ${now}
        )
        ON CONFLICT (room_id, id) DO UPDATE SET
          consecutive_agent_turns = excluded.consecutive_agent_turns,
          paused_by_fuse = excluded.paused_by_fuse,
          paused_pending_targets_json = excluded.paused_pending_targets_json,
          pause_token = excluded.pause_token,
          updated_at = excluded.updated_at
      `.pipe(sqlError("Failed to update chain fuse state."));
    }

    if (decision.systemNotice) {
      yield* appendMessageOnHost({
        roomId: input.roomId,
        senderType: "system",
        senderId: "system",
        senderName: "System",
        senderHandle: null,
        text: decision.systemNotice,
        mentions: [],
        chainId: decision.chainId,
        hopCount: decision.hopCount,
      });
    }

    const outbox =
      decision.targetAgents.length > 0 && decision.chainId !== null
        ? yield* prepareDispatchesInTx({
            roomId: input.roomId,
            chainId: decision.chainId,
            triggerMessageId: messageId,
            hopCount: decision.hopCount,
            targetAgents: decision.targetAgents,
          })
        : [];

    return { messageId, outbox };
  });

  completeHostDispatchFn = Effect.fnUntraced(function* (input: {
    readonly roomId: GroupRoomId;
    readonly dispatchId: GroupRoomDispatchId;
    readonly text: string;
    readonly backingThreadId?: ThreadId | null;
    readonly attachments?: ReadonlyArray<GroupRoomAttachment> | undefined;
  }) {
    yield* Effect.uninterruptible(
      Effect.gen(function* () {
        const committed = yield* withRoomLock(
          input.roomId,
          inTransaction(
            "Failed to commit agent dispatch completion.",
            Effect.gen(function* () {
              const roomBefore = yield* loadRoomRow(input.roomId);
              const beforeSeq = roomBefore.last_seq;
              const completedAt = yield* nowIso;

              if (
                input.backingThreadId !== undefined &&
                input.backingThreadId !== null &&
                input.backingThreadId !== roomBefore.backing_thread_id
              ) {
                yield* sql`
                  UPDATE group_rooms
                  SET backing_thread_id = ${input.backingThreadId}, updated_at = ${completedAt}
                  WHERE id = ${input.roomId}
                `.pipe(sqlError("Failed to save backing thread id."));
              }
              yield* sql`
                UPDATE group_room_local_dispatches
                SET status = 'completed', updated_at = ${completedAt}
                WHERE room_id = ${input.roomId} AND dispatch_id = ${input.dispatchId}
              `.pipe(sqlError("Failed to mark host local dispatch completed."));

              // Atomically claim the dispatch only while still running so Stop All cannot race completion.
              const claimed = yield* sql<DispatchRow>`
                UPDATE group_room_dispatches
                SET status = 'completed', completed_at = ${completedAt}
                WHERE room_id = ${input.roomId} AND id = ${input.dispatchId} AND status = 'running'
                RETURNING *
              `.pipe(sqlError("Failed to claim dispatch completion."));
              const dispatch = claimed[0];
              if (!dispatch) return null;

              const agentRows = yield* sql<AgentRow>`
                SELECT * FROM group_room_agents
                WHERE room_id = ${input.roomId} AND id = ${dispatch.target_agent_id}
              `.pipe(sqlError("Failed to load completing agent."));
              const agent = agentRows[0];
              if (!agent) return null;

              // Advance the agent's cursor only to what was actually delivered in its prompt,
              // and keep the agent marked 'running' if another dispatch for it is still active.
              const remainingRows = yield* sql<{ readonly count: number }>`
                SELECT COUNT(*) AS count FROM group_room_dispatches
                WHERE room_id = ${input.roomId} AND target_agent_id = ${agent.id} AND status = 'running'
              `.pipe(sqlError("Failed to count remaining running dispatches."));
              const nextStatus = (remainingRows[0]?.count ?? 0) > 0 ? "running" : "idle";
              const nextSeenSeq = Math.max(agent.last_seen_seq, dispatch.delivered_up_to_seq);
              yield* sql`
                UPDATE group_room_agents
                SET status = ${nextStatus}, last_error = NULL, last_seen_seq = ${nextSeenSeq}
                WHERE room_id = ${input.roomId} AND id = ${agent.id}
              `.pipe(sqlError("Failed to update completing agent status."));

              if (
                input.text.trim().length === 0 &&
                (!input.attachments || input.attachments.length === 0)
              ) {
                yield* sql`
                  UPDATE group_rooms
                  SET state_version = state_version + 1, updated_at = ${completedAt}
                  WHERE id = ${input.roomId}
                `.pipe(sqlError("Failed to bump room state version on empty reply."));
                return { beforeSeq, outbox: [] as ReadonlyArray<PendingDispatchOutboxItem> };
              }
              // Preserve leading indentation so indented Markdown code blocks in agent replies stay code,
              // and bound serialized size so every joined peer can receive the full stored reply.
              const replyText = clampHostMessageText(input.text.replace(/\s+$/, ""));

              const routed = yield* routeAndPersistMessageInTx({
                roomId: input.roomId,
                senderType: "agent",
                senderId: agent.id,
                senderName: agent.display_name,
                senderHandle: agent.handle,
                senderAgentId: GroupRoomAgentId.make(agent.id),
                text: replyText,
                ...(input.attachments && input.attachments.length > 0
                  ? { attachments: input.attachments }
                  : {}),
                chainIdOverride: dispatch.chain_id,
              });
              return { beforeSeq, outbox: routed.outbox };
            }),
          ),
        );

        if (!committed) return;
        yield* deliverOutboxDispatches(input.roomId, committed.outbox);
        yield* broadcastRoomDelta(input.roomId, committed.beforeSeq);
      }),
    );
  });

  failHostDispatchFn = Effect.fnUntraced(function* (input: {
    readonly roomId: GroupRoomId;
    readonly dispatchId: GroupRoomDispatchId;
    readonly errorMessage: string;
    readonly keepLocalStarted?: boolean;
  }) {
    const beforeSeq = yield* withRoomLock(
      input.roomId,
      inTransaction(
        "Failed to commit agent dispatch failure.",
        Effect.gen(function* () {
          const roomBefore = yield* loadRoomRow(input.roomId);
          const completedAt = yield* nowIso;
          const nextLocalStatus = input.keepLocalStarted ? "cancelling" : "completed";
          yield* sql`
            UPDATE group_room_local_dispatches
            SET status = ${nextLocalStatus}, updated_at = ${completedAt}
            WHERE room_id = ${input.roomId} AND dispatch_id = ${input.dispatchId}
          `.pipe(sqlError("Failed to update failed host local dispatch status."));
          const claimed = yield* sql<DispatchRow>`
            UPDATE group_room_dispatches
            SET status = 'failed', completed_at = ${completedAt}
            WHERE room_id = ${input.roomId} AND id = ${input.dispatchId} AND status = 'running'
            RETURNING *
          `.pipe(sqlError("Failed to claim dispatch failure."));
          const dispatch = claimed[0];
          if (!dispatch) return null;

          const agentRows = yield* sql<AgentRow>`
            SELECT * FROM group_room_agents
            WHERE room_id = ${input.roomId} AND id = ${dispatch.target_agent_id}
          `.pipe(sqlError("Failed to load failed agent."));
          const agent = agentRows[0];
          if (agent) {
            const remainingRows = yield* sql<{ readonly count: number }>`
              SELECT COUNT(*) AS count FROM group_room_dispatches
              WHERE room_id = ${input.roomId} AND target_agent_id = ${agent.id} AND status = 'running'
            `.pipe(sqlError("Failed to count remaining running dispatches on failure."));
            const nextStatus = (remainingRows[0]?.count ?? 0) > 0 ? "running" : "error";
            const boundedError = truncateAgentLastError(input.errorMessage) ?? "Unknown error";
            yield* sql`
              UPDATE group_room_agents
              SET status = ${nextStatus}, last_error = ${boundedError}
              WHERE room_id = ${input.roomId} AND id = ${agent.id}
            `.pipe(sqlError("Failed to update agent error."));
            yield* appendMessageOnHost({
              roomId: input.roomId,
              senderType: "system",
              senderId: "system",
              senderName: "System",
              senderHandle: null,
              text: `@${agent.handle} hit an error: ${boundedError}`,
              mentions: [],
              chainId: dispatch.chain_id,
              hopCount: dispatch.hop_count,
            });
          }
          return roomBefore.last_seq;
        }),
      ),
    );
    if (beforeSeq === null) return;
    yield* broadcastRoomDelta(input.roomId, beforeSeq);
  });

  const scheduleCancelRetry = Effect.fnUntraced(function* (input: {
    readonly roomId: GroupRoomId;
    readonly dispatchId: GroupRoomDispatchId;
    readonly projectId: ProjectId | null;
    readonly threadId: ThreadId | null;
    readonly runId: RunId | null;
    readonly preserveOutbox?: boolean;
  }) {
    const retryKey = dispatchKey(input.roomId, input.dispatchId);
    if (cancelRetryFibers.has(retryKey)) return;
    const fiber = yield* Effect.gen(function* () {
      let delayMs = 500;
      while (true) {
        yield* Effect.sleep(Duration.millis(delayMs));
        const cancelled = yield* agentRunner.cancelTurn({
          roomId: input.roomId,
          dispatchId: input.dispatchId,
          projectId: input.projectId,
          backingThreadId: input.threadId,
          runId: input.runId,
        });
        if (cancelled) {
          recordCompletedLocalDispatch(input.roomId, input.dispatchId);
          const now = yield* nowIso;
          if (!input.preserveOutbox) {
            yield* sql`
              DELETE FROM group_room_peer_outbox
              WHERE room_id = ${input.roomId} AND dispatch_id = ${input.dispatchId}
            `.pipe(Effect.ignore);
          }
          const roomExists = yield* sql<{ readonly id: string }>`
            SELECT id FROM group_rooms WHERE id = ${input.roomId} LIMIT 1
          `.pipe(Effect.orElseSucceed(() => [] as ReadonlyArray<{ readonly id: string }>));
          if (roomExists.length > 0) {
            const nextLocalStatus = input.preserveOutbox ? "completed" : "cancelled";
            yield* sql`
              UPDATE group_room_local_dispatches
              SET status = ${nextLocalStatus}, updated_at = ${now}
              WHERE room_id = ${input.roomId} AND dispatch_id = ${input.dispatchId}
            `.pipe(Effect.ignore);
            if (input.preserveOutbox) {
              yield* flushJoinedPeerOutbox(input.roomId);
            }
          } else {
            yield* sql`
              DELETE FROM group_room_local_dispatches
              WHERE room_id = ${input.roomId} AND dispatch_id = ${input.dispatchId}
            `.pipe(Effect.ignore);
          }
          return;
        }
        delayMs = Math.min(delayMs * 2, 10_000);
      }
    }).pipe(
      Effect.ensuring(
        Effect.sync(() => {
          cancelRetryFibers.delete(retryKey);
        }),
      ),
      Effect.forkIn(serviceScope),
    );
    cancelRetryFibers.set(retryKey, fiber);
  });

  const cancelLocalDispatches = Effect.fnUntraced(function* (
    roomId: GroupRoomId,
    dispatchIds?: ReadonlyArray<GroupRoomDispatchId>,
  ) {
    if (dispatchIds !== undefined && dispatchIds.length === 0) {
      return 0;
    }
    const roomOpt = yield* loadRoomRow(roomId).pipe(Effect.option);
    const projectId =
      roomOpt._tag === "Some" && roomOpt.value.local_project_id
        ? ProjectId.make(roomOpt.value.local_project_id)
        : null;
    const roomBackingThreadId =
      roomOpt._tag === "Some" && roomOpt.value.backing_thread_id
        ? ThreadId.make(roomOpt.value.backing_thread_id)
        : null;

    const filterSet = dispatchIds ? new Set<string>(dispatchIds) : null;
    const matching: Array<ActiveLocalDispatch> = [];
    for (const entry of activeDispatches.values()) {
      if (entry.roomId !== roomId) continue;
      if (filterSet && !filterSet.has(entry.dispatchId)) continue;
      entry.cancelled = true;
      matching.push(entry);
    }

    const failedInterruptIds = new Set<string>();
    let interruptedCount = 0;

    // Interrupt in-memory active dispatches first so transient SQLite errors can never
    // delay or prevent stopping live local turns.
    for (const entry of matching) {
      let didCancel = false;
      let cancelAttempted = false;
      if (entry.threadId !== null && entry.runId !== null) {
        cancelAttempted = true;
        didCancel = yield* agentRunner.cancelTurn({
          roomId,
          dispatchId: entry.dispatchId,
          projectId,
          backingThreadId: entry.threadId,
          runId: entry.runId,
        });
      }
      if (entry.fiber) {
        yield* Fiber.interrupt(entry.fiber);
      }
      // Mid-launch turns populate threadId/runId inside their uninterruptible launch block;
      // verify/retry interrupt after the fiber exits so failed mid-launch interrupts are retried.
      if (!didCancel && entry.threadId !== null && entry.runId !== null) {
        cancelAttempted = true;
        didCancel = yield* agentRunner.cancelTurn({
          roomId,
          dispatchId: entry.dispatchId,
          projectId,
          backingThreadId: entry.threadId,
          runId: entry.runId,
        });
      }
      if (
        (cancelAttempted && !didCancel && entry.threadId !== null && entry.runId !== null) ||
        (!didCancel && entry.cancelPending)
      ) {
        failedInterruptIds.add(entry.dispatchId);
        yield* scheduleCancelRetry({
          roomId,
          dispatchId: entry.dispatchId,
          projectId,
          threadId: entry.threadId ?? roomBackingThreadId,
          runId: entry.runId,
        });
      }
      activeDispatches.delete(dispatchKey(roomId, entry.dispatchId));
      interruptedCount += 1;
    }

    // Read persisted started rows before updating status so a transient SQLite read failure
    // never marks a crash-persisted row cancelled without sending its interrupt.
    const persistedMap = new Map<string, LocalDispatchRow>();
    const targetIds = new Set<GroupRoomDispatchId>();
    for (const entry of matching) {
      targetIds.add(entry.dispatchId);
    }
    if (dispatchIds && dispatchIds.length > 0) {
      for (const id of dispatchIds) {
        targetIds.add(id);
        const rows = yield* sql<LocalDispatchRow>`
          SELECT * FROM group_room_local_dispatches
          WHERE room_id = ${roomId} AND dispatch_id = ${id}
          LIMIT 1
        `.pipe(sqlError("Failed to read local dispatch state for cancellation."));
        if (rows[0]) {
          persistedMap.set(id, rows[0]);
        }
      }
    } else {
      const rows = yield* sql<LocalDispatchRow>`
        SELECT * FROM group_room_local_dispatches
        WHERE room_id = ${roomId} AND status IN ('started', 'cancelling')
      `.pipe(sqlError("Failed to read started local dispatches for cancellation."));
      for (const row of rows) {
        const id = GroupRoomDispatchId.make(row.dispatch_id);
        targetIds.add(id);
        persistedMap.set(row.dispatch_id, row);
      }
    }

    for (const [id, row] of persistedMap) {
      if (
        (row.status === "started" || row.status === "cancelling") &&
        !matching.some((entry) => entry.dispatchId === id)
      ) {
        const dispatchId = GroupRoomDispatchId.make(id);
        const rowProjectId = row.project_id ? ProjectId.make(row.project_id) : projectId;
        const threadId = row.thread_id
          ? ThreadId.make(row.thread_id)
          : row.fallback_thread_id
            ? ThreadId.make(row.fallback_thread_id)
            : roomBackingThreadId;
        const runId = row.run_id ? (row.run_id as RunId) : null;
        const cancelled = yield* agentRunner.cancelTurn({
          roomId,
          dispatchId,
          projectId: rowProjectId,
          backingThreadId: threadId,
          runId,
        });
        if (!cancelled) {
          failedInterruptIds.add(id);
          yield* scheduleCancelRetry({
            roomId,
            dispatchId,
            projectId: rowProjectId,
            threadId,
            runId,
          });
          continue;
        }
        interruptedCount += 1;
      }
    }

    const now = yield* nowIso;
    if (dispatchIds === undefined) {
      yield* sql`
        DELETE FROM group_room_peer_outbox WHERE room_id = ${roomId}
      `.pipe(sqlError("Failed to clear peer outbox during cancellation."));
    }

    for (const id of targetIds) {
      if (failedInterruptIds.has(id)) {
        yield* sql`
          UPDATE group_room_local_dispatches
          SET status = 'cancelling', updated_at = ${now}
          WHERE room_id = ${roomId} AND dispatch_id = ${id}
        `.pipe(Effect.ignore);
        continue;
      }
      recordCompletedLocalDispatch(roomId, id);
      yield* sql`
        DELETE FROM group_room_peer_outbox
        WHERE room_id = ${roomId} AND dispatch_id = ${id}
      `.pipe(sqlError("Failed to delete cancelled dispatch outbox entry."));
      yield* sql`
        INSERT INTO group_room_local_dispatches (
          room_id, dispatch_id, status, thread_id, run_id, updated_at
        ) VALUES (${roomId}, ${id}, 'cancelled', NULL, NULL, ${now})
        ON CONFLICT (room_id, dispatch_id) DO UPDATE SET
          status = 'cancelled',
          updated_at = excluded.updated_at
      `.pipe(sqlError("Failed to persist local dispatch cancellation."));
    }

    return interruptedCount;
  });

  const cancelLocalDispatchesExcept = Effect.fnUntraced(function* (
    roomId: GroupRoomId,
    activeDispatchIds: ReadonlyArray<GroupRoomDispatchId>,
  ) {
    const keepSet = new Set<string>(activeDispatchIds);
    const staleIdSet = new Set<GroupRoomDispatchId>();

    for (const entry of activeDispatches.values()) {
      if (entry.roomId === roomId && !keepSet.has(entry.dispatchId)) {
        staleIdSet.add(entry.dispatchId);
      }
    }

    const persistedStarted = yield* sql<LocalDispatchRow>`
      SELECT * FROM group_room_local_dispatches
      WHERE room_id = ${roomId} AND status IN ('started', 'cancelling')
    `.pipe(sqlError("Failed to load started local dispatches for reconnect reconciliation."));
    for (const row of persistedStarted) {
      if (!keepSet.has(row.dispatch_id)) {
        staleIdSet.add(GroupRoomDispatchId.make(row.dispatch_id));
      }
    }

    const outboxRows = yield* sql<{ readonly dispatch_id: string }>`
      SELECT dispatch_id FROM group_room_peer_outbox
      WHERE room_id = ${roomId}
    `.pipe(sqlError("Failed to load peer outbox rows for reconnect reconciliation."));
    for (const row of outboxRows) {
      if (!keepSet.has(row.dispatch_id)) {
        staleIdSet.add(GroupRoomDispatchId.make(row.dispatch_id));
      }
    }

    const staleIds = [...staleIdSet];
    if (staleIds.length === 0) return 0;
    return yield* cancelLocalDispatches(roomId, staleIds);
  });

  const stopAllOnHost = Effect.fnUntraced(function* (
    roomId: GroupRoomId,
    requirePeerToken?: string,
  ) {
    return yield* Effect.uninterruptible(
      Effect.gen(function* () {
        const committed = yield* withRoomLock(
          roomId,
          Effect.gen(function* () {
            const txResult = yield* inTransaction(
              "Failed to stop active room dispatches.",
              Effect.gen(function* () {
                if (requirePeerToken !== undefined) {
                  yield* authenticatePeerToken(roomId, requirePeerToken);
                }
                const roomBefore = yield* loadRoomRow(roomId);
                const beforeSeq = roomBefore.last_seq;
                const now = yield* nowIso;
                const cancelledRows = yield* sql<DispatchRow>`
                  UPDATE group_room_dispatches
                  SET status = 'cancelled', completed_at = ${now}
                  WHERE room_id = ${roomId} AND status = 'running'
                  RETURNING *
                `.pipe(sqlError("Failed to cancel dispatches."));
                const dispatchIds = cancelledRows.map((row) => GroupRoomDispatchId.make(row.id));

                yield* sql`
                  UPDATE group_room_agents
                  SET status = 'idle'
                  WHERE room_id = ${roomId} AND status = 'running'
                `.pipe(sqlError("Failed to reset running agents."));
                yield* sql`
                  UPDATE group_room_chains
                  SET paused_by_fuse = 0, paused_pending_targets_json = '[]', pause_token = NULL, updated_at = ${now}
                  WHERE room_id = ${roomId} AND paused_by_fuse = 1
                `.pipe(sqlError("Failed to clear paused chains."));
                yield* sql`
                  UPDATE group_rooms
                  SET state_version = state_version + 1, updated_at = ${now}
                  WHERE id = ${roomId}
                `.pipe(sqlError("Failed to bump room state version on stopAll."));

                if (dispatchIds.length > 0) {
                  yield* appendMessageOnHost({
                    roomId,
                    senderType: "system",
                    senderId: "system",
                    senderName: "System",
                    senderHandle: null,
                    text: `Stopped ${dispatchIds.length} active agent ${dispatchIds.length === 1 ? "turn" : "turns"}.`,
                    mentions: [],
                    chainId: null,
                    hopCount: 0,
                  });
                }
                const pendingLocalRows = yield* sql<{ readonly dispatch_id: string }>`
                  SELECT dispatch_id FROM group_room_local_dispatches
                  WHERE room_id = ${roomId} AND status IN ('started', 'cancelling')
                `.pipe(sqlError("Failed to read pending local dispatches during stopAll."));
                const localDispatchIds = [
                  ...new Set([
                    ...dispatchIds,
                    ...pendingLocalRows.map((row) => GroupRoomDispatchId.make(row.dispatch_id)),
                  ]),
                ];
                return { beforeSeq, dispatchIds, localDispatchIds };
              }),
            );

            // Mark in-flight local dispatches cancelled and enqueue peer cancel/reconcile frames
            // BEFORE releasing the per-room lock so concurrent deliverOutboxDispatches cannot
            // overtake Stop All.
            for (const dispatchId of txResult.localDispatchIds) {
              recordCompletedLocalDispatch(roomId, dispatchId);
              const active = activeDispatches.get(dispatchKey(roomId, dispatchId));
              if (active) active.cancelled = true;
            }
            if (txResult.dispatchIds.length > 0) {
              yield* pushToAllPeers(roomId, {
                type: "cancel",
                roomId,
                dispatchIds: txResult.dispatchIds,
              });
            }
            // Broadcast an authoritative empty active-dispatch reconciliation as well so a
            // retried Stop All cancels any lingering remote turns even when zero rows remain running.
            yield* pushToAllPeers(roomId, {
              type: "reconcile",
              roomId,
              activeDispatchIds: [],
            });
            return txResult;
          }),
        );

        if (committed.localDispatchIds.length > 0) {
          yield* cancelLocalDispatches(roomId, committed.localDispatchIds).pipe(Effect.ignore);
        }
        yield* broadcastRoomDelta(roomId, committed.beforeSeq);
        return {
          cancelledCount: committed.dispatchIds.length,
          dispatchIds: committed.dispatchIds,
        };
      }),
    );
  });

  const continueChainOnHost = Effect.fnUntraced(function* (
    roomId: GroupRoomId,
    requestedChainId?: string | null,
    requirePeerToken?: string,
  ) {
    return yield* Effect.uninterruptible(
      Effect.gen(function* () {
        const committed = yield* withRoomLock(
          roomId,
          inTransaction(
            "Failed to resume paused room chain.",
            Effect.gen(function* () {
              if (requirePeerToken !== undefined) {
                yield* authenticatePeerToken(roomId, requirePeerToken);
              }
              const room = yield* loadRoomRow(roomId);
              const beforeSeq = room.last_seq;
              const now = yield* nowIso;

              // Atomically consume a specific paused chain so unpaused calls are safe no-ops.
              const pausedRows =
                requestedChainId !== undefined && requestedChainId !== null
                  ? yield* sql<ChainRow>`
                      SELECT * FROM group_room_chains
                      WHERE room_id = ${roomId} AND id = ${requestedChainId} AND paused_by_fuse = 1
                      LIMIT 1
                    `.pipe(sqlError("Failed to find paused chain."))
                  : yield* sql<ChainRow>`
                      SELECT * FROM group_room_chains
                      WHERE room_id = ${roomId} AND paused_by_fuse = 1
                      ORDER BY updated_at DESC
                      LIMIT 1
                    `.pipe(sqlError("Failed to find paused chain."));
              const paused = pausedRows[0];
              if (!paused) {
                return {
                  beforeSeq,
                  consumedPause: false,
                  resumedCount: 0,
                  outbox: [] as ReadonlyArray<PendingDispatchOutboxItem>,
                };
              }

              const consumed = yield* sql<ChainRow>`
                UPDATE group_room_chains
                SET consecutive_agent_turns = 0,
                    paused_by_fuse = 0,
                    paused_pending_targets_json = '[]',
                    pause_token = NULL,
                    updated_at = ${now}
                WHERE room_id = ${roomId} AND id = ${paused.id} AND paused_by_fuse = 1
                RETURNING *
              `.pipe(sqlError("Failed to consume chain pause."));
              if (consumed.length === 0) {
                return {
                  beforeSeq,
                  consumedPause: false,
                  resumedCount: 0,
                  outbox: [] as ReadonlyArray<PendingDispatchOutboxItem>,
                };
              }
              yield* sql`
                UPDATE group_rooms
                SET state_version = state_version + 1, updated_at = ${now}
                WHERE id = ${roomId}
              `.pipe(sqlError("Failed to bump room state version on continue."));

              const pendingIds = parseJsonStringArray(paused.paused_pending_targets_json);
              const { agents, messages } = yield* loadRoomComponents(room, { limit: 10 });
              const pendingIdSet = new Set(pendingIds);
              const targets = agents.filter((agent) => pendingIdSet.has(agent.id));

              const lastMessageId =
                messages.at(-1)?.id ?? GroupRoomMessageId.make(`rmsg-${yield* randomUuidV4}`);
              const outbox =
                targets.length > 0
                  ? yield* prepareDispatchesInTx({
                      roomId,
                      chainId: paused.id,
                      triggerMessageId: lastMessageId,
                      hopCount: 0,
                      targetAgents: targets,
                    })
                  : [];

              return { beforeSeq, consumedPause: true, resumedCount: outbox.length, outbox };
            }),
          ),
        );

        if (committed.outbox.length > 0) {
          yield* deliverOutboxDispatches(roomId, committed.outbox);
        }
        if (committed.consumedPause || committed.outbox.length > 0) {
          yield* broadcastRoomDelta(roomId, committed.beforeSeq);
        }
        return { resumedCount: committed.resumedCount };
      }),
    );
  });

  const persistJoinedStateInTx = Effect.fnUntraced(function* (
    roomId: GroupRoomId,
    input: {
      readonly title: string;
      readonly policy: GroupRoomPolicy;
      readonly policyVersion?: number | undefined;
      readonly stateVersion?: number | undefined;
      readonly members: ReadonlyArray<GroupRoomMember>;
      readonly agents: ReadonlyArray<GroupRoomAgent>;
      readonly messages: ReadonlyArray<GroupRoomMessage>;
      readonly replaceAllMessages: boolean;
      readonly baseSeq?: number | undefined;
      readonly expectedMemberToken?: string | undefined;
      readonly activeChainId: string | null;
      readonly consecutiveAgentTurns: number;
      readonly pausedByFuse: boolean;
      readonly pausedChainId: string | null;
      readonly pausedPendingTargets: ReadonlyArray<string>;
      readonly lastSeq: number;
      readonly updatedAt: string;
    },
  ): Effect.fn.Return<"ok" | "gap" | "stale", GroupRoomError> {
    const current = yield* loadRoomRow(roomId);
    if (
      input.expectedMemberToken !== undefined &&
      current.member_token !== input.expectedMemberToken
    ) {
      return "stale" as const;
    }
    const isHostRollback = input.replaceAllMessages && input.lastSeq < current.last_seq;
    const isRepairOnlyDelta = !input.replaceAllMessages && input.lastSeq < current.last_seq;
    const incomingStateVersion = input.stateVersion ?? current.state_version;
    // Authoritative snapshots (initial join, forced resync, or host backup restore where
    // lastSeq rolled back) must not be blocked by stale-delta version ordering.
    const isStaleMetadata =
      !input.replaceAllMessages &&
      (isRepairOnlyDelta || incomingStateVersion < current.state_version);
    if (!input.replaceAllMessages) {
      if (input.baseSeq !== undefined && input.baseSeq > current.last_seq) {
        // Gap detected between local transcript and incoming delta: refuse to advance last_seq
        // so the sync loop immediately reconnects and fetches missing history cleanly.
        return "gap" as const;
      }
    }

    if (!isStaleMetadata) {
      const incomingPolicyVersion = input.policyVersion ?? current.policy_version;
      const applyPolicy = isHostRollback || incomingPolicyVersion >= current.policy_version;
      const nextPolicyJson = applyPolicy ? encodePolicyJson(input.policy) : current.policy_json;
      const nextPolicyVersion = applyPolicy ? incomingPolicyVersion : current.policy_version;

      yield* sql`
        UPDATE group_rooms
        SET title = ${input.title},
            policy_json = ${nextPolicyJson},
            policy_version = ${nextPolicyVersion},
            state_version = ${incomingStateVersion},
            active_chain_id = ${input.activeChainId},
            last_seq = ${input.lastSeq},
            updated_at = ${input.updatedAt}
        WHERE id = ${roomId}
      `.pipe(sqlError("Failed to update joined room header."));

      yield* sql`DELETE FROM group_room_chains WHERE room_id = ${roomId}`.pipe(
        sqlError("Failed to refresh joined chain state."),
      );
      const chainKey = input.pausedChainId ?? input.activeChainId;
      if (chainKey !== null) {
        yield* sql`
          INSERT INTO group_room_chains (
            room_id, id, consecutive_agent_turns, paused_by_fuse,
            paused_pending_targets_json, pause_token, updated_at
          ) VALUES (
            ${roomId}, ${chainKey}, ${input.consecutiveAgentTurns},
            ${input.pausedByFuse ? 1 : 0},
            ${encodeStringArrayJson(input.pausedPendingTargets)},
            NULL, ${input.updatedAt}
          )
        `.pipe(sqlError("Failed to store joined chain state."));
      }

      yield* sql`DELETE FROM group_room_members WHERE room_id = ${roomId}`.pipe(
        sqlError("Failed to refresh joined room members."),
      );
      for (const member of input.members) {
        yield* sql`
          INSERT INTO group_room_members (room_id, id, role, display_name, token_hash, online, joined_at)
          VALUES (${roomId}, ${member.id}, ${member.role}, ${member.displayName}, NULL, ${member.online ? 1 : 0}, ${member.joinedAt})
        `.pipe(sqlError("Failed to insert joined room member."));
      }

      yield* sql`DELETE FROM group_room_agents WHERE room_id = ${roomId}`.pipe(
        sqlError("Failed to refresh joined room agents."),
      );
      for (const agent of input.agents) {
        yield* sql`
          INSERT INTO group_room_agents (
            room_id, id, handle, display_name, owner_member_id, status, model_label, last_error, last_seen_seq
          ) VALUES (
            ${roomId}, ${agent.id}, ${agent.handle}, ${agent.displayName},
            ${agent.ownerMemberId}, ${agent.status}, ${agent.modelLabel}, ${agent.lastError}, ${input.lastSeq}
          )
        `.pipe(sqlError("Failed to insert joined room agent."));
      }

      if (input.replaceAllMessages) {
        // Preserve cached older history during snapshot resync instead of wiping the
        // transcript; only prune messages beyond the host's authoritative lastSeq.
        yield* sql`
          DELETE FROM group_room_messages WHERE room_id = ${roomId} AND seq > ${input.lastSeq}
        `.pipe(sqlError("Failed to prune joined room messages."));
      }
    }
    for (const message of input.messages) {
      const isTruncated = message.truncated === true ? 1 : 0;
      const attachmentsJson =
        message.attachments && message.attachments.length > 0
          ? encodeAttachmentsJson(message.attachments)
          : "[]";
      // Never let a truncated snapshot copy downgrade a complete cached message for the same
      // id/seq, even if the truncation suffix makes raw byte length longer than the full text.
      yield* sql`
        INSERT INTO group_room_messages (
          room_id, seq, id, sender_type, sender_id, sender_name, sender_handle,
          text, mentions_json, attachments_json, chain_id, hop_count, is_truncated, created_at
        ) VALUES (
          ${roomId}, ${message.seq}, ${message.id}, ${message.senderType}, ${message.senderId},
          ${message.senderName}, ${message.senderHandle}, ${message.text},
          ${encodeStringArrayJson(message.mentions)}, ${attachmentsJson}, ${message.chainId}, ${message.hopCount},
          ${isTruncated}, ${message.createdAt}
        )
        ON CONFLICT(room_id, seq) DO UPDATE SET
          id = excluded.id,
          sender_type = excluded.sender_type,
          sender_id = excluded.sender_id,
          sender_name = excluded.sender_name,
          sender_handle = excluded.sender_handle,
          text = excluded.text,
          mentions_json = excluded.mentions_json,
          attachments_json = excluded.attachments_json,
          chain_id = excluded.chain_id,
          hop_count = excluded.hop_count,
          is_truncated = excluded.is_truncated,
          created_at = excluded.created_at
        WHERE group_room_messages.id != excluded.id
           OR (group_room_messages.is_truncated = 1 AND excluded.is_truncated = 0)
           OR (
             excluded.is_truncated = 0
             AND LENGTH(CAST(excluded.text AS BLOB)) > LENGTH(CAST(group_room_messages.text AS BLOB))
           )
           OR (
             group_room_messages.is_truncated = 1
             AND excluded.is_truncated = 1
             AND LENGTH(CAST(excluded.text AS BLOB)) > LENGTH(CAST(group_room_messages.text AS BLOB))
           )
      `.pipe(sqlError("Failed to upsert joined room message."));
    }
    return "ok" as const;
  });

  const persistJoinedState = Effect.fnUntraced(function* (
    roomId: GroupRoomId,
    input: Parameters<typeof persistJoinedStateInTx>[1],
  ): Effect.fn.Return<"ok" | "gap" | "stale", GroupRoomError> {
    const outcome = yield* withRoomLock(
      roomId,
      inTransaction("Failed to persist joined room update.", persistJoinedStateInTx(roomId, input)),
    );
    if (outcome === "ok") {
      yield* notifyUi({ type: "rooms_changed", roomId });
    }
    return outcome;
  });

  const findEarliestRepairSeq = Effect.fnUntraced(function* (
    roomId: GroupRoomId,
    lastSeq: number,
    repairedThroughSeq: number,
  ): Effect.fn.Return<number | null> {
    if (lastSeq <= 0) return null;
    const windowStart = Math.max(1, lastSeq - SNAPSHOT_MESSAGE_LIMIT + 1);
    const searchStart = Math.max(windowStart, repairedThroughSeq + 1);
    if (searchStart > lastSeq) return null;
    const rows = yield* sql<{ readonly seq: number; readonly is_truncated: number }>`
      SELECT seq, is_truncated FROM group_room_messages
      WHERE room_id = ${roomId} AND seq >= ${searchStart} AND seq <= ${lastSeq}
      ORDER BY seq ASC
    `.pipe(Effect.option);
    if (rows._tag === "None") return null;
    let expectedSeq = searchStart;
    for (const row of rows.value) {
      if (row.seq > expectedSeq) {
        // Missing seq in the recent window (e.g. dropped by a 256 KiB join or resync snapshot).
        return expectedSeq;
      }
      if (row.is_truncated === 1) {
        return row.seq;
      }
      expectedSeq = row.seq + 1;
    }
    return expectedSeq <= lastSeq ? expectedSeq : null;
  });

  const handleJoinedStreamLine = Effect.fnUntraced(function* (
    boundRoomId: GroupRoomId,
    boundLocalAgentId: string,
    boundMemberToken: string,
    line: string,
  ): Effect.fn.Return<{
    readonly status: "ok" | "resync";
    readonly appliedDeltaLastSeq?: number;
    readonly appliedSnapshotLastSeq?: number;
  }> {
    if (!line.startsWith("data: ")) return { status: "ok" };
    const rawJson = line.slice(6).trim();
    if (!rawJson) return { status: "ok" };
    const decoded = decodePeerStreamFrameJson(rawJson);
    if (decoded._tag === "None") return { status: "ok" };
    const frame = decoded.value;

    if (frame.type === "snapshot") {
      // Strictly enforce stream-to-room binding so a peer cannot mutate another local room.
      if (frame.snapshot.id !== boundRoomId) return { status: "ok" };
      const persisted = yield* persistJoinedState(boundRoomId, {
        title: frame.snapshot.title,
        policy: frame.snapshot.policy,
        policyVersion: frame.snapshot.policyVersion,
        stateVersion: frame.snapshot.stateVersion,
        members: frame.snapshot.members,
        agents: frame.snapshot.agents,
        messages: frame.snapshot.messages,
        replaceAllMessages: true,
        expectedMemberToken: boundMemberToken,
        activeChainId: frame.snapshot.activeChainId,
        consecutiveAgentTurns: frame.snapshot.consecutiveAgentTurns,
        pausedByFuse: frame.snapshot.pausedByFuse,
        pausedChainId: frame.snapshot.pausedChainId,
        pausedPendingTargets: frame.snapshot.pausedPendingTargets,
        lastSeq: frame.snapshot.lastSeq,
        updatedAt: frame.snapshot.updatedAt,
      }).pipe(Effect.result);
      if (persisted._tag === "Failure") {
        return { status: "resync" };
      }
      if (persisted.success === "stale") {
        return { status: "ok" };
      }
      joinedConnectionStatus.set(boundRoomId, "connected");
      yield* notifyUi({ type: "rooms_changed", roomId: boundRoomId });
      yield* flushJoinedPeerOutbox(boundRoomId);
      return { status: "ok", appliedSnapshotLastSeq: frame.snapshot.lastSeq };
    } else if (frame.type === "delta") {
      if (frame.delta.roomId !== boundRoomId) return { status: "ok" };
      const applied = yield* persistJoinedState(boundRoomId, {
        title: frame.delta.title,
        policy: frame.delta.policy,
        policyVersion: frame.delta.policyVersion,
        stateVersion: frame.delta.stateVersion,
        members: frame.delta.members,
        agents: frame.delta.agents,
        messages: frame.delta.newMessages,
        replaceAllMessages: false,
        baseSeq: frame.delta.baseSeq,
        expectedMemberToken: boundMemberToken,
        activeChainId: frame.delta.activeChainId,
        consecutiveAgentTurns: frame.delta.consecutiveAgentTurns,
        pausedByFuse: frame.delta.pausedByFuse,
        pausedChainId: frame.delta.pausedChainId,
        pausedPendingTargets: frame.delta.pausedPendingTargets,
        lastSeq: frame.delta.lastSeq,
        updatedAt: frame.delta.updatedAt,
      }).pipe(Effect.result);
      if (applied._tag === "Failure" || applied.success === "gap") {
        return { status: "resync" };
      }
      if (applied.success === "stale") {
        return { status: "ok" };
      }
      joinedConnectionStatus.set(boundRoomId, "connected");
      yield* notifyUi({ type: "rooms_changed", roomId: boundRoomId });
      yield* flushJoinedPeerOutbox(boundRoomId);
      return { status: "ok", appliedDeltaLastSeq: frame.delta.lastSeq };
    } else if (frame.type === "dispatch") {
      if (
        frame.dispatch.roomId !== boundRoomId ||
        frame.dispatch.targetAgentId !== boundLocalAgentId
      ) {
        return { status: "ok" };
      }
      const currentRoom = yield* loadRoomRow(boundRoomId).pipe(Effect.result);
      if (currentRoom._tag === "Failure") {
        return { status: currentRoom.failure.reason === "not_found" ? "ok" : "resync" };
      }
      if (currentRoom.success.member_token !== boundMemberToken) {
        return { status: "ok" };
      }
      const dispatched = yield* runLocalDispatch({
        ...frame.dispatch,
        roomId: boundRoomId,
      }).pipe(
        Effect.as(true),
        Effect.catch((cause) =>
          Effect.logWarning(
            "Transient failure admitting peer dispatch; reconnecting SSE to trigger replay.",
          ).pipe(
            Effect.annotateLogs({
              roomId: boundRoomId,
              dispatchId: frame.dispatch.dispatchId,
              cause,
            }),
            Effect.as(false),
          ),
        ),
      );
      if (!dispatched) {
        return { status: "resync" };
      }
    } else if (frame.type === "cancel") {
      if (frame.roomId !== boundRoomId) return { status: "ok" };
      const currentRoom = yield* loadRoomRow(boundRoomId).pipe(Effect.result);
      if (currentRoom._tag === "Failure") {
        return { status: currentRoom.failure.reason === "not_found" ? "ok" : "resync" };
      }
      if (currentRoom.success.member_token !== boundMemberToken) {
        return { status: "ok" };
      }
      const cancelled = yield* cancelLocalDispatches(boundRoomId, frame.dispatchIds).pipe(
        Effect.result,
      );
      if (cancelled._tag === "Failure") {
        return { status: "resync" };
      }
    } else if (frame.type === "reconcile") {
      if (frame.roomId !== boundRoomId) return { status: "ok" };
      const currentRoom = yield* loadRoomRow(boundRoomId).pipe(Effect.result);
      if (currentRoom._tag === "Failure") {
        return { status: currentRoom.failure.reason === "not_found" ? "ok" : "resync" };
      }
      if (currentRoom.success.member_token !== boundMemberToken) {
        return { status: "ok" };
      }
      const reconciled = yield* cancelLocalDispatchesExcept(
        boundRoomId,
        frame.activeDispatchIds,
      ).pipe(Effect.result);
      if (reconciled._tag === "Failure") {
        return { status: "resync" };
      }
    } else if (frame.type === "progress") {
      if (frame.progress.roomId !== boundRoomId) return { status: "ok" };
      yield* notifyUi({
        type: "agent_progress",
        roomId: boundRoomId,
        progress: frame.progress,
      });
    } else if (frame.type === "set_agent_model") {
      if (frame.roomId !== boundRoomId) return { status: "ok" };
      const currentRoom = yield* loadRoomRow(boundRoomId).pipe(Effect.result);
      if (currentRoom._tag === "Failure") {
        return { status: currentRoom.failure.reason === "not_found" ? "ok" : "resync" };
      }
      if (currentRoom.success.member_token !== boundMemberToken) {
        return { status: "ok" };
      }
      const localAgents = yield* sql<{ readonly handle: string }>`
        SELECT handle FROM group_room_agents
        WHERE room_id = ${boundRoomId} AND id = ${currentRoom.success.local_agent_id}
        LIMIT 1
      `.pipe(Effect.orElseSucceed(() => []));
      const localHandle = localAgents[0]?.handle;
      if (!localHandle || localHandle.toLowerCase() !== frame.agentHandle.toLowerCase()) {
        return { status: "ok" };
      }
      const providers = yield* getLocalProviders();
      const matched = resolveModelSelectionFromProviders(providers, frame.modelQuery);
      if (matched) {
        yield* updateLocalAgent({
          roomId: boundRoomId,
          modelSelection: matched.selection,
        }).pipe(Effect.ignore);
      }
    }
    return { status: "ok" };
  });

  const startJoinedSync = Effect.fnUntraced(function* (roomId: GroupRoomId) {
    const existing = joinedSyncFibers.get(roomId);
    if (existing) {
      yield* Fiber.interrupt(existing);
      joinedSyncFibers.delete(roomId);
    }
    joinedConnectionStatus.set(roomId, "connecting");

    let fiber: Fiber.Fiber<void> | null = null;
    const syncLoop = Effect.gen(function* () {
      let forceSnapshot = false;
      let repairedThroughSeq = 0;
      while (true) {
        const roomResult = yield* loadRoomRow(roomId).pipe(Effect.result);
        if (roomResult._tag === "Failure") {
          if (roomResult.failure.reason === "not_found") return;
          // Transient local SQLite read failure: stay in the reconnect loop instead of exiting permanently.
          joinedConnectionStatus.set(roomId, "disconnected");
          yield* notifyUi({ type: "rooms_changed", roomId });
          yield* Effect.sleep(Duration.seconds(1));
          continue;
        }
        const room = roomResult.success;
        if (room.role !== "joined") return;
        const validatedOrigin = validateRoomHostUrl(room.host_url);
        const boundMemberToken = room.member_token;
        if (!validatedOrigin || !boundMemberToken) return;

        joinedConnectionStatus.set(roomId, "connecting");
        yield* notifyUi({ type: "rooms_changed", roomId });

        // If any messages in the recent window are missing (e.g. dropped by a 256 KiB join or
        // resync snapshot) or marked truncated (e.g. clipped by a snapshot or backfilled by
        // migrations 181/182), start this delta stream just before the earliest one so 512 KiB
        // delta frames recover the complete transcript.
        let afterSeqParam = forceSnapshot ? 0 : room.last_seq;
        let preferDeltaParam = false;
        let repairTargetSeq = 0;
        if (!forceSnapshot && room.last_seq > 0) {
          const earliestRepairSeq = yield* findEarliestRepairSeq(
            roomId,
            room.last_seq,
            repairedThroughSeq,
          );
          if (earliestRepairSeq !== null && earliestRepairSeq >= 1) {
            afterSeqParam = earliestRepairSeq - 1;
            preferDeltaParam = true;
            repairTargetSeq = earliestRepairSeq;
          }
        }
        const streamUrl = `${validatedOrigin}${GROUP_ROOM_PEER_ROUTE_PREFIX}/stream?roomId=${encodeURIComponent(roomId)}&afterSeq=${afterSeqParam}${preferDeltaParam ? "&mode=delta" : ""}`;
        const request = HttpClientRequest.get(streamUrl).pipe(
          HttpClientRequest.setHeader("authorization", `Bearer ${boundMemberToken}`),
          HttpClientRequest.setHeader("accept", "text/event-stream"),
        );

        const streamResult = yield* Effect.scoped(
          httpClient.execute(request).pipe(
            Effect.provideService(FetchHttpClient.RequestInit, { redirect: "manual" }),
            Effect.timeout(PEER_POST_TIMEOUT),
            Effect.flatMap((response) => {
              if (response.status === 401 || response.status === 403 || response.status === 404) {
                return Effect.succeed("unauthorized" as const);
              }
              if (response.status < 200 || response.status >= 300) {
                return Effect.succeed("retry" as const);
              }
              const monitoredStream = response.stream.pipe(
                Stream.timeoutOrElse({
                  duration: PEER_STREAM_IDLE_TIMEOUT,
                  orElse: () => Stream.fail(new Error("Peer SSE stream idle timeout.")),
                }),
              );
              return splitBoundedUtf8Lines(monitoredStream, PEER_RESPONSE_MAX_BYTES).pipe(
                Stream.mapEffect((line) =>
                  handleJoinedStreamLine(roomId, room.local_agent_id, boundMemberToken, line).pipe(
                    Effect.flatMap((outcome) =>
                      Effect.gen(function* () {
                        if (
                          outcome.status === "ok" &&
                          outcome.appliedDeltaLastSeq !== undefined &&
                          repairTargetSeq > 0
                        ) {
                          repairedThroughSeq = Math.max(
                            repairedThroughSeq,
                            outcome.appliedDeltaLastSeq,
                          );
                        }
                        if (
                          outcome.status === "ok" &&
                          outcome.appliedSnapshotLastSeq !== undefined
                        ) {
                          if (outcome.appliedSnapshotLastSeq < repairedThroughSeq) {
                            repairedThroughSeq = 0;
                          }
                          const snapshotRepairSeq = yield* findEarliestRepairSeq(
                            roomId,
                            outcome.appliedSnapshotLastSeq,
                            repairedThroughSeq,
                          );
                          if (snapshotRepairSeq !== null) {
                            return { ...outcome, status: "resync" as const };
                          }
                        }
                        return outcome;
                      }),
                    ),
                  ),
                ),
                Stream.takeUntil((result) => result.status === "resync"),
                Stream.runLast,
                Effect.map((last) =>
                  last._tag === "Some" && last.value.status === "resync"
                    ? ("reconnect" as const)
                    : ("retry" as const),
                ),
                Effect.catch((cause) =>
                  Effect.succeed(
                    isGroupRoomError(cause) ? ("force_snapshot" as const) : ("retry" as const),
                  ),
                ),
              );
            }),
          ),
        ).pipe(Effect.orElseSucceed(() => "retry" as const));

        if (streamResult === "unauthorized") {
          const latestRoom = yield* loadRoomRow(roomId).pipe(Effect.result);
          if (latestRoom._tag === "Failure") {
            if (latestRoom.failure.reason === "not_found") return;
            yield* Effect.sleep(Duration.seconds(1));
            continue;
          }
          if (latestRoom.success.member_token !== boundMemberToken) {
            return;
          }
          // Membership was revoked or room was closed: immediately cancel any in-flight local
          // room turns and stop outbox retries so a removed peer's agent never keeps running.
          yield* cancelOutboxRetry(roomId);
          yield* cancelLocalDispatches(roomId).pipe(Effect.ignore);
          joinedConnectionStatus.set(roomId, "disconnected");
          yield* notifyUi({ type: "rooms_changed", roomId });
          return;
        }
        if (streamResult === "reconnect") {
          // Reconnect quickly from the peer's persisted `last_seq` so delta gaps and transient
          // local failures recover every missed message without falling back to a truncated snapshot.
          forceSnapshot = false;
          yield* Effect.sleep(Duration.millis(250));
          continue;
        }
        if (streamResult === "force_snapshot") {
          forceSnapshot = true;
          yield* Effect.sleep(Duration.millis(250));
          continue;
        }
        forceSnapshot = false;
        joinedConnectionStatus.set(roomId, "disconnected");
        yield* notifyUi({ type: "rooms_changed", roomId });
        yield* Effect.sleep(Duration.seconds(1));
      }
    }).pipe(
      Effect.ensuring(
        Effect.sync(() => {
          if (fiber !== null && joinedSyncFibers.get(roomId) === fiber) {
            joinedSyncFibers.delete(roomId);
          }
        }),
      ),
    );

    fiber = yield* Effect.forkIn(syncLoop, serviceScope);
    joinedSyncFibers.set(roomId, fiber);
  });

  const schedulePendingLeaveRetry = Effect.fnUntraced(function* (input: {
    readonly roomId: GroupRoomId;
    readonly hostUrl: string;
    readonly memberToken: string;
  }) {
    const leaveKey = `${encodeURIComponent(input.roomId)}:${encodeURIComponent(input.memberToken)}`;
    if (pendingLeaveFibers.has(leaveKey)) return;
    const fiber = yield* Effect.gen(function* () {
      let delayMs = 1_000;
      while (true) {
        yield* Effect.sleep(Duration.millis(delayMs));
        const res = yield* postToHostPeer({
          hostUrl: input.hostUrl,
          path: "/control",
          memberToken: input.memberToken,
          body: { kind: "leave", roomId: input.roomId } satisfies GroupRoomPeerControlRequest,
        }).pipe(Effect.result);
        if (
          res._tag === "Success" ||
          res.failure.reason === "unauthorized" ||
          res.failure.reason === "not_found" ||
          res.failure.reason === "invalid_invite"
        ) {
          yield* sql`
            DELETE FROM group_room_pending_leaves
            WHERE room_id = ${input.roomId} AND member_token = ${input.memberToken}
          `.pipe(Effect.ignore);
          return;
        }
        delayMs = Math.min(delayMs * 2, 30_000);
      }
    }).pipe(
      Effect.ensuring(
        Effect.sync(() => {
          pendingLeaveFibers.delete(leaveKey);
        }),
      ),
      Effect.forkIn(serviceScope),
    );
    pendingLeaveFibers.set(leaveKey, fiber);
  });

  const start = Effect.fn("GroupRoomService.start")(function* () {
    const now = yield* nowIso;
    // Close any pre-existing peer streams (e.g. simulated restart) so peers reconnect and reconcile.
    for (const roomMap of peerQueues.values()) {
      for (const queues of roomMap.values()) {
        for (const queue of queues) {
          yield* Queue.shutdown(queue);
        }
      }
    }
    peerQueues.clear();

    // Mark in-flight host dispatches cancelled on restart; cancelled rows stay in the table so
    // reconnecting peers immediately receive cancel frames for stale local work.
    yield* sql`
      UPDATE group_room_dispatches SET status = 'cancelled', completed_at = ${now}
      WHERE status = 'running'
    `.pipe(Effect.ignore);
    yield* sql`
      UPDATE group_room_agents SET status = 'idle'
      WHERE status = 'running'
        AND room_id IN (SELECT id FROM group_rooms WHERE role = 'host')
    `.pipe(Effect.ignore);
    yield* sql`
      UPDATE group_rooms
      SET state_version = state_version + 1, updated_at = ${now}
      WHERE role = 'host'
    `.pipe(Effect.ignore);

    // Recover any interrupted host-local, left-room, or outbox-backed joined runs whose
    // cancellation had not yet been confirmed before shutdown.
    const orphanedLocalRows = yield* sql<{
      readonly room_id: string;
      readonly dispatch_id: string;
      readonly project_id: string | null;
      readonly fallback_thread_id: string | null;
      readonly thread_id: string | null;
      readonly run_id: string | null;
      readonly room_exists: number;
      readonly has_outbox: number;
      readonly local_project_id: string | null;
      readonly backing_thread_id: string | null;
    }>`
      SELECT
        l.room_id,
        l.dispatch_id,
        l.project_id,
        l.fallback_thread_id,
        l.thread_id,
        l.run_id,
        CASE WHEN r.id IS NULL THEN 0 ELSE 1 END AS room_exists,
        CASE
          WHEN EXISTS (
            SELECT 1 FROM group_room_peer_outbox o
            WHERE o.room_id = l.room_id AND o.dispatch_id = l.dispatch_id
          ) THEN 1
          ELSE 0
        END AS has_outbox,
        r.local_project_id,
        r.backing_thread_id
      FROM group_room_local_dispatches l
      LEFT JOIN group_rooms r ON r.id = l.room_id
      WHERE l.status = 'cancelling'
        OR (
          l.status = 'started'
          AND (
            r.id IS NULL
            OR r.role = 'host'
            OR EXISTS (
              SELECT 1 FROM group_room_peer_outbox o
              WHERE o.room_id = l.room_id AND o.dispatch_id = l.dispatch_id
            )
          )
        )
    `.pipe(
      Effect.orElseSucceed(
        () =>
          [] as ReadonlyArray<{
            readonly room_id: string;
            readonly dispatch_id: string;
            readonly project_id: string | null;
            readonly fallback_thread_id: string | null;
            readonly thread_id: string | null;
            readonly run_id: string | null;
            readonly room_exists: number;
            readonly has_outbox: number;
            readonly local_project_id: string | null;
            readonly backing_thread_id: string | null;
          }>,
      ),
    );
    for (const row of orphanedLocalRows) {
      const roomId = GroupRoomId.make(row.room_id);
      const dispatchId = GroupRoomDispatchId.make(row.dispatch_id);
      const projectId = row.project_id
        ? ProjectId.make(row.project_id)
        : row.local_project_id
          ? ProjectId.make(row.local_project_id)
          : null;
      const threadId = row.thread_id
        ? ThreadId.make(row.thread_id)
        : row.fallback_thread_id
          ? ThreadId.make(row.fallback_thread_id)
          : row.backing_thread_id
            ? ThreadId.make(row.backing_thread_id)
            : null;
      const runId = row.run_id ? (row.run_id as RunId) : null;
      const preserveOutbox = row.has_outbox === 1;
      const cancelled = yield* agentRunner.cancelTurn({
        roomId,
        dispatchId,
        projectId,
        backingThreadId: threadId,
        runId,
      });
      if (!cancelled) {
        yield* scheduleCancelRetry({
          roomId,
          dispatchId,
          projectId,
          threadId,
          runId,
          preserveOutbox,
        });
        continue;
      }
      recordCompletedLocalDispatch(roomId, dispatchId);
      if (row.room_exists === 1) {
        const nextStatus = preserveOutbox ? "completed" : "cancelled";
        yield* sql`
          UPDATE group_room_local_dispatches
          SET status = ${nextStatus}, updated_at = ${now}
          WHERE room_id = ${row.room_id} AND dispatch_id = ${row.dispatch_id}
        `.pipe(Effect.ignore);
      } else {
        yield* sql`
          DELETE FROM group_room_local_dispatches
          WHERE room_id = ${row.room_id} AND dispatch_id = ${row.dispatch_id}
        `.pipe(Effect.ignore);
      }
    }

    const joinedRooms = yield* sql<RoomRow>`
      SELECT * FROM group_rooms WHERE role = 'joined'
    `.pipe(Effect.orElseSucceed(() => [] as ReadonlyArray<RoomRow>));

    for (const room of joinedRooms) {
      yield* startJoinedSync(GroupRoomId.make(room.id));
    }

    const pendingLeaves = yield* sql<{
      readonly room_id: string;
      readonly host_url: string;
      readonly member_token: string;
    }>`
      SELECT room_id, host_url, member_token FROM group_room_pending_leaves
    `.pipe(
      Effect.orElseSucceed(
        () =>
          [] as ReadonlyArray<{
            readonly room_id: string;
            readonly host_url: string;
            readonly member_token: string;
          }>,
      ),
    );
    for (const pending of pendingLeaves) {
      yield* schedulePendingLeaveRetry({
        roomId: GroupRoomId.make(pending.room_id),
        hostUrl: pending.host_url,
        memberToken: pending.member_token,
      });
    }
  });

  const list = Effect.fn("GroupRoomService.list")(function* () {
    const rows = yield* sql<RoomRow>`
      SELECT * FROM group_rooms ORDER BY updated_at DESC
    `.pipe(sqlError("Failed to list group rooms."));
    const summaries: Array<GroupRoomSummary> = [];
    for (const row of rows) {
      const { members, agents, messages, chainState } = yield* loadRoomComponents(row, {
        limit: 1,
      });
      summaries.push(buildSummary(row, members, agents, messages, chainState.pausedByFuse));
    }
    return { rooms: summaries };
  });

  const get = Effect.fn("GroupRoomService.get")(function* (input: GroupRoomGetInput) {
    return yield* buildDetail(input.roomId);
  });

  const create = Effect.fn("GroupRoomService.create")(function* (input: GroupRoomCreateInput) {
    const handle = normalizeAgentHandle(input.agentHandle);
    if (!handle) {
      return yield* new GroupRoomError({
        reason: "invalid_handle",
        detail:
          "Agent handle must use 1-32 letters, numbers, dashes, or underscores (and cannot be 'all').",
      });
    }
    let hostUrl: string | null = null;
    if (input.hostUrl !== undefined && input.hostUrl !== null && input.hostUrl.trim() !== "") {
      const validated = validateRoomHostUrl(input.hostUrl);
      if (!validated) {
        return yield* new GroupRoomError({
          reason: "invalid_request",
          detail:
            "Host URL must be a valid http:// or https:// origin (for example http://127.0.0.1:3773 or https://your-machine.ts.net).",
        });
      }
      hostUrl = validated;
    }

    const roomId = GroupRoomId.make(`room-${yield* randomUuidV4}`);
    const memberId = GroupRoomMemberId.make(`rmem-${yield* randomUuidV4}`);
    const agentId = GroupRoomAgentId.make(`rag-${yield* randomUuidV4}`);
    const policy = input.policy ?? DEFAULT_GROUP_ROOM_POLICY;
    const runtimeMode = input.runtimeMode ?? "approval-required";
    const projectId = input.projectId ?? null;
    const modelSelection = input.modelSelection ?? null;
    const now = yield* nowIso;

    yield* inTransaction(
      "Failed to create group room.",
      Effect.gen(function* () {
        yield* sql`
          INSERT INTO group_rooms (
            id, title, role, host_url, member_token,
            local_member_id, local_agent_id, local_project_id, local_model_selection_json,
            local_runtime_mode, backing_thread_id, policy_json, active_chain_id,
            last_seq, created_at, updated_at
          ) VALUES (
            ${roomId}, ${input.title}, 'host', ${hostUrl}, NULL,
            ${memberId}, ${agentId}, ${projectId},
            ${modelSelection ? encodeModelSelectionJson(modelSelection) : null},
            ${runtimeMode}, NULL, ${encodePolicyJson(policy)}, NULL,
            0, ${now}, ${now}
          )
        `.pipe(sqlError("Failed to create group room."));

        yield* sql`
          INSERT INTO group_room_members (room_id, id, role, display_name, token_hash, joined_at)
          VALUES (${roomId}, ${memberId}, 'host', ${input.displayName}, NULL, ${now})
        `.pipe(sqlError("Failed to add host member."));

        yield* sql`
          INSERT INTO group_room_agents (
            room_id, id, handle, display_name, owner_member_id, status, model_label, last_error, last_seen_seq
          ) VALUES (
            ${roomId}, ${agentId}, ${handle}, ${`${input.displayName}'s Agent`},
            ${memberId}, 'idle', ${formatModelLabel(modelSelection)}, NULL, 0
          )
        `.pipe(sqlError("Failed to add host agent."));
      }),
    );

    yield* notifyUi({ type: "rooms_changed", roomId });
    return yield* buildDetail(roomId);
  });

  const createInvite = Effect.fn("GroupRoomService.createInvite")(function* (
    input: GroupRoomCreateInviteInput,
  ) {
    return yield* withRoomLock(
      input.roomId,
      inTransaction(
        "Failed to create room invite.",
        Effect.gen(function* () {
          const room = yield* loadRoomRow(input.roomId);
          if (room.role !== "host") {
            return yield* new GroupRoomError({
              reason: "unauthorized",
              detail: "Only the room host can issue invite codes.",
            });
          }

          const rawHostUrl =
            input.hostUrl !== undefined && input.hostUrl !== null && input.hostUrl.trim() !== ""
              ? input.hostUrl
              : room.host_url;
          const validatedOrigin = validateRoomHostUrl(rawHostUrl);
          if (!validatedOrigin) {
            return yield* new GroupRoomError({
              reason: "invalid_request",
              detail: "Set a reachable http:// or https:// host URL before issuing an invite.",
            });
          }

          const now = yield* DateTime.now;
          const nowText = DateTime.formatIso(now);
          const ttlHours = input.expiresInHours ?? DEFAULT_GROUP_ROOM_INVITE_TTL_HOURS;
          const maxUses = input.maxUses ?? DEFAULT_GROUP_ROOM_INVITE_MAX_USES;
          const expiresAt = DateTime.formatIso(DateTime.addDuration(now, Duration.hours(ttlHours)));
          const inviteId = `rinv-${yield* randomUuidV4}`;
          const inviteSecret = randomSecret();
          const secretHash = hashToken(inviteSecret);

          if (validatedOrigin !== room.host_url) {
            yield* sql`
              UPDATE group_rooms SET host_url = ${validatedOrigin}, updated_at = ${nowText}
              WHERE id = ${input.roomId}
            `.pipe(sqlError("Failed to update room host URL."));
          }

          yield* sql`
            INSERT INTO group_room_invites (
              id, room_id, secret_hash, expires_at, max_uses, uses, revoked_at, created_at
            ) VALUES (
              ${inviteId}, ${input.roomId}, ${secretHash}, ${expiresAt}, ${maxUses}, 0, NULL, ${nowText}
            )
          `.pipe(sqlError("Failed to store room invite."));

          const inviteCode = encodeGroupRoomInvite({
            v: 1,
            hostUrl: validatedOrigin,
            roomId: input.roomId,
            inviteSecret,
          });
          return {
            inviteCode,
            hostUrl: validatedOrigin,
            expiresAt,
            maxUses,
          };
        }),
      ),
    );
  });

  const revokeMember = Effect.fn("GroupRoomService.revokeMember")(function* (
    input: GroupRoomRevokeMemberInput,
  ) {
    const committed = yield* withRoomLock(
      input.roomId,
      Effect.uninterruptible(
        Effect.gen(function* () {
          const txResult = yield* inTransaction(
            "Failed to revoke room member.",
            Effect.gen(function* () {
              const room = yield* loadRoomRow(input.roomId);
              if (room.role !== "host") {
                return yield* new GroupRoomError({
                  reason: "unauthorized",
                  detail: "Only the room host can revoke members.",
                });
              }
              if (input.memberId === room.local_member_id) {
                return yield* new GroupRoomError({
                  reason: "invalid_request",
                  detail: "Cannot revoke the room host.",
                });
              }
              const beforeSeq = room.last_seq;
              const members = yield* sql<MemberRow>`
                SELECT * FROM group_room_members WHERE room_id = ${input.roomId} AND id = ${input.memberId}
              `.pipe(sqlError("Failed to find room member."));
              const targetMember = members[0];
              if (!targetMember) {
                return yield* new GroupRoomError({
                  reason: "not_found",
                  detail: "Room member not found.",
                });
              }

              const now = yield* nowIso;
              const memberAgents = yield* sql<AgentRow>`
                SELECT * FROM group_room_agents WHERE room_id = ${input.roomId} AND owner_member_id = ${input.memberId}
              `.pipe(sqlError("Failed to load member agents."));
              const cancelledIds: Array<GroupRoomDispatchId> = [];
              for (const agent of memberAgents) {
                const rows = yield* sql<DispatchRow>`
                  UPDATE group_room_dispatches
                  SET status = 'cancelled', completed_at = ${now}
                  WHERE room_id = ${input.roomId} AND target_agent_id = ${agent.id} AND status = 'running'
                  RETURNING *
                `.pipe(sqlError("Failed to cancel revoked member dispatches."));
                for (const row of rows) {
                  cancelledIds.push(GroupRoomDispatchId.make(row.id));
                }
              }

              yield* sql`
                DELETE FROM group_room_agents WHERE room_id = ${input.roomId} AND owner_member_id = ${input.memberId}
              `.pipe(sqlError("Failed to delete revoked member agent."));
              yield* sql`
                DELETE FROM group_room_members WHERE room_id = ${input.roomId} AND id = ${input.memberId}
              `.pipe(sqlError("Failed to delete revoked member."));

              yield* appendMessageOnHost({
                roomId: input.roomId,
                senderType: "system",
                senderId: "system",
                senderName: "System",
                senderHandle: null,
                text: `${targetMember.display_name} was removed from the room.`,
                mentions: [],
                chainId: null,
                hopCount: 0,
              });
              return { beforeSeq, cancelledIds };
            }),
          );

          // Tear down member queues atomically under the same lock and uninterruptible region
          // so revocation can never commit while leaving an authenticated stream registered.
          const memberQueues = peerQueues.get(input.roomId)?.get(input.memberId);
          if (memberQueues) {
            const snapshotQueues = [...memberQueues];
            peerQueues.get(input.roomId)?.delete(input.memberId);
            for (const queue of snapshotQueues) {
              if (txResult.cancelledIds.length > 0) {
                yield* offerOrDisconnectQueue(input.roomId, input.memberId, queue, {
                  type: "cancel",
                  roomId: input.roomId,
                  dispatchIds: txResult.cancelledIds,
                });
              }
              yield* offerOrDisconnectQueue(input.roomId, input.memberId, queue, null);
            }
          }

          return txResult;
        }),
      ),
    );

    yield* broadcastRoomDelta(input.roomId, committed.beforeSeq);
    return { revoked: true as const };
  });

  const acceptPeerJoin = Effect.fn("GroupRoomService.acceptPeerJoin")(function* (
    input: GroupRoomPeerJoinRequest,
  ) {
    const joined = yield* withRoomLock(
      input.roomId,
      inTransaction(
        "Failed to accept peer room join.",
        Effect.gen(function* () {
          const room = yield* loadRoomRow(input.roomId);
          if (room.role !== "host") {
            return yield* new GroupRoomError({
              reason: "invalid_invite",
              detail: "This server is not accepting invites for that room.",
            });
          }

          const nowText = yield* nowIso;
          const secretHash = hashToken(input.inviteSecret);
          const invites = yield* sql<InviteRow>`
            SELECT * FROM group_room_invites
            WHERE room_id = ${input.roomId} AND revoked_at IS NULL
          `.pipe(sqlError("Failed to validate room invite."));
          const matchedInvite = invites.find((invite) =>
            timingSafeEqualHex(invite.secret_hash, secretHash),
          );
          if (!matchedInvite) {
            return yield* new GroupRoomError({
              reason: "invalid_invite",
              detail: "The room invite code is invalid.",
            });
          }

          // Idempotent join retry: if the client already redeemed this invite with the same
          // client-generated memberToken (e.g. previous HTTP join response was lost on the wire),
          // return the existing membership and a fresh snapshot without spending another use.
          if (input.clientMemberToken !== undefined && input.clientMemberToken.length >= 24) {
            const clientTokenHash = hashToken(input.clientMemberToken);
            const existingMembers = yield* sql<MemberRow>`
              SELECT * FROM group_room_members
              WHERE room_id = ${input.roomId} AND token_hash = ${clientTokenHash}
              LIMIT 1
            `.pipe(sqlError("Failed to check existing member for idempotent join."));
            const existingMember = existingMembers[0];
            if (existingMember) {
              const existingAgents = yield* sql<AgentRow>`
                SELECT * FROM group_room_agents
                WHERE room_id = ${input.roomId} AND owner_member_id = ${existingMember.id}
                LIMIT 1
              `.pipe(sqlError("Failed to load existing member agent for idempotent join."));
              const existingAgent = existingAgents[0];
              if (existingAgent) {
                const { snapshot } = yield* buildSnapshot(input.roomId);
                const retryResponse = {
                  memberToken: input.clientMemberToken,
                  memberId: GroupRoomMemberId.make(existingMember.id),
                  agentId: GroupRoomAgentId.make(existingAgent.id),
                  agentHandle: existingAgent.handle,
                  snapshot,
                };
                if (
                  Buffer.byteLength(encodePeerJoinResponseJson(retryResponse), "utf8") >
                  PEER_RESPONSE_MAX_BYTES
                ) {
                  return yield* new GroupRoomError({
                    reason: "invalid_request",
                    detail: "Room state exceeds the maximum join response size.",
                  });
                }
                return { beforeSeq: null as number | null, ...retryResponse };
              }
            }
          }

          if (matchedInvite.expires_at <= nowText) {
            return yield* new GroupRoomError({
              reason: "invalid_invite",
              detail: "This room invite code has expired. Ask the host for a new one.",
            });
          }
          if (matchedInvite.uses >= matchedInvite.max_uses) {
            return yield* new GroupRoomError({
              reason: "invalid_invite",
              detail: "This room invite code has reached its redemption limit.",
            });
          }

          const memberCounts = yield* sql<{ readonly count: number }>`
            SELECT COUNT(*) AS count FROM group_room_members WHERE room_id = ${input.roomId}
          `.pipe(sqlError("Failed to count room members."));
          if ((memberCounts[0]?.count ?? 0) >= MAX_GROUP_ROOM_MEMBERS) {
            return yield* new GroupRoomError({
              reason: "invalid_request",
              detail: `This group chat room has reached the maximum of ${MAX_GROUP_ROOM_MEMBERS} members.`,
            });
          }

          const handle = normalizeAgentHandle(input.agentHandle);
          if (!handle) {
            return yield* new GroupRoomError({
              reason: "invalid_handle",
              detail: "Agent handle must use 1-32 letters, numbers, dashes, or underscores.",
            });
          }

          const existingHandles = yield* sql<{ readonly handle: string }>`
            SELECT handle FROM group_room_agents WHERE room_id = ${input.roomId} AND handle = ${handle}
          `.pipe(sqlError("Failed to check agent handle uniqueness."));
          if (existingHandles.length > 0) {
            return yield* new GroupRoomError({
              reason: "handle_taken",
              detail: `@${handle} is already taken in this room. Pick another handle.`,
            });
          }

          const incremented = yield* sql<{ readonly id: string }>`
            UPDATE group_room_invites
            SET uses = uses + 1
            WHERE id = ${matchedInvite.id} AND revoked_at IS NULL AND uses < max_uses
            RETURNING id
          `.pipe(sqlError("Failed to consume invite redemption."));
          if (incremented.length === 0) {
            return yield* new GroupRoomError({
              reason: "invalid_invite",
              detail: "This room invite code is no longer valid.",
            });
          }

          const beforeSeq = room.last_seq;
          const memberId = GroupRoomMemberId.make(`rmem-${yield* randomUuidV4}`);
          const agentId = GroupRoomAgentId.make(`rag-${yield* randomUuidV4}`);
          const memberToken =
            input.clientMemberToken !== undefined && input.clientMemberToken.length >= 24
              ? input.clientMemberToken
              : randomSecret();
          const tokenHash = hashToken(memberToken);

          yield* sql`
            INSERT INTO group_room_members (room_id, id, role, display_name, token_hash, joined_at)
            VALUES (${input.roomId}, ${memberId}, 'member', ${input.displayName}, ${tokenHash}, ${nowText})
          `.pipe(sqlError("Failed to add room member."));

          yield* sql`
            INSERT INTO group_room_agents (
              room_id, id, handle, display_name, owner_member_id, status, model_label, last_error, last_seen_seq
            ) VALUES (
              ${input.roomId}, ${agentId}, ${handle}, ${`${input.displayName}'s Agent`},
              ${memberId}, 'idle', ${input.modelLabel}, NULL, 0
            )
          `.pipe(sqlError("Failed to add member agent."));

          yield* appendMessageOnHost({
            roomId: input.roomId,
            senderType: "system",
            senderId: "system",
            senderName: "System",
            senderHandle: null,
            text: `${input.displayName} joined with @${handle}.`,
            mentions: [],
            chainId: null,
            hopCount: 0,
          });

          const { snapshot } = yield* buildSnapshot(input.roomId);
          const joinResponse = {
            memberToken,
            memberId,
            agentId,
            agentHandle: handle,
            snapshot,
          };
          // Validate the complete serialized join response fits inside PEER_RESPONSE_MAX_BYTES
          // BEFORE committing the transaction so invite redemptions are never wasted on oversized payloads.
          if (
            Buffer.byteLength(encodePeerJoinResponseJson(joinResponse), "utf8") >
            PEER_RESPONSE_MAX_BYTES
          ) {
            return yield* new GroupRoomError({
              reason: "invalid_request",
              detail: "Room state exceeds the maximum join response size.",
            });
          }
          return { beforeSeq, ...joinResponse };
        }),
      ),
    );

    if (joined.beforeSeq !== null) {
      yield* broadcastRoomDelta(input.roomId, joined.beforeSeq);
    }
    return {
      memberToken: joined.memberToken,
      memberId: joined.memberId,
      agentId: joined.agentId,
      agentHandle: joined.agentHandle,
      snapshot: joined.snapshot,
    };
  });

  const join = Effect.fn("GroupRoomService.join")(function* (input: GroupRoomJoinInput) {
    const invite = decodeGroupRoomInvite(input.inviteCode);
    if (!invite) {
      return yield* new GroupRoomError({
        reason: "invalid_invite",
        detail: "Could not parse the room invite code.",
      });
    }
    const handle = normalizeAgentHandle(input.agentHandle);
    if (!handle) {
      return yield* new GroupRoomError({
        reason: "invalid_handle",
        detail: "Agent handle must use 1-32 letters, numbers, dashes, or underscores.",
      });
    }
    const validatedOrigin = validateRoomHostUrl(invite.hostUrl);
    if (!validatedOrigin) {
      return yield* new GroupRoomError({
        reason: "invalid_invite",
        detail: "Invite code does not contain a valid http:// or https:// host origin.",
      });
    }

    const projectId = input.projectId ?? null;
    const modelSelection = input.modelSelection ?? null;
    const runtimeMode = input.runtimeMode ?? "approval-required";

    // Serialize the entire join lifecycle per roomId and reuse one pending member_token
    // per (roomId, host origin) so dropped responses never spend two invites and never
    // disclose a credential across different host origins.
    yield* withRoomLock(
      invite.roomId,
      Effect.gen(function* () {
        const existingLocal = yield* sql<{ readonly id: string; readonly role: string }>`
          SELECT id, role FROM group_rooms WHERE id = ${invite.roomId}
        `.pipe(sqlError("Failed to check existing local rooms."));
        if (existingLocal.length > 0) {
          return yield* new GroupRoomError({
            reason: "invalid_request",
            detail:
              existingLocal[0]?.role === "host"
                ? "This T3 server is already hosting that group chat."
                : "This T3 server has already joined that group chat.",
          });
        }

        const pending = yield* sql<{ readonly member_token: string }>`
          SELECT member_token FROM group_room_pending_joins
          WHERE room_id = ${invite.roomId} AND host_url = ${validatedOrigin}
          LIMIT 1
        `.pipe(sqlError("Failed to load pending join token."));
        let clientMemberToken = pending[0]?.member_token;
        if (!clientMemberToken) {
          clientMemberToken = randomSecret();
          const createdAt = yield* nowIso;
          yield* sql`
            INSERT OR REPLACE INTO group_room_pending_joins (
              room_id, host_url, member_token, created_at
            ) VALUES (${invite.roomId}, ${validatedOrigin}, ${clientMemberToken}, ${createdAt})
          `.pipe(sqlError("Failed to persist pending join token."));
        }

        const responseText = yield* postToHostPeer({
          hostUrl: validatedOrigin,
          path: "/join",
          body: {
            roomId: invite.roomId,
            inviteSecret: invite.inviteSecret,
            displayName: input.displayName,
            agentHandle: handle,
            modelLabel: formatModelLabel(modelSelection),
            clientMemberToken,
          } satisfies GroupRoomPeerJoinRequest,
        });

        const parsed = decodePeerJoinResponseJson(responseText);
        if (parsed._tag === "None" || parsed.value.snapshot.id !== invite.roomId) {
          return yield* new GroupRoomError({
            reason: "peer_unreachable",
            detail: "Room host returned an unexpected or mismatched join response.",
          });
        }
        const joined = parsed.value;
        const now = yield* nowIso;

        // Commit the room and immediately start live sync uninterruptibly under the room lock
        // so RPC cancellation cannot persist a joined room without an active sync fiber.
        yield* Effect.uninterruptible(
          Effect.gen(function* () {
            yield* inTransaction(
              "Failed to store joined room and initial transcript.",
              Effect.gen(function* () {
                yield* sql`
                  DELETE FROM group_room_pending_joins
                  WHERE room_id = ${invite.roomId} AND host_url = ${validatedOrigin}
                `.pipe(sqlError("Failed to clear pending join token."));
                yield* sql`
                  INSERT INTO group_rooms (
                    id, title, role, host_url, member_token,
                    local_member_id, local_agent_id, local_project_id, local_model_selection_json,
                    local_runtime_mode, backing_thread_id, policy_json, active_chain_id,
                    last_seq, created_at, updated_at
                  ) VALUES (
                    ${invite.roomId}, ${joined.snapshot.title}, 'joined', ${validatedOrigin}, ${joined.memberToken},
                    ${joined.memberId}, ${joined.agentId}, ${projectId},
                    ${modelSelection ? encodeModelSelectionJson(modelSelection) : null},
                    ${runtimeMode}, NULL, ${encodePolicyJson(joined.snapshot.policy)}, ${joined.snapshot.activeChainId},
                    ${joined.snapshot.lastSeq}, ${now}, ${joined.snapshot.updatedAt}
                  )
                `.pipe(sqlError("Failed to store joined room."));
                yield* persistJoinedStateInTx(invite.roomId, {
                  title: joined.snapshot.title,
                  policy: joined.snapshot.policy,
                  policyVersion: joined.snapshot.policyVersion,
                  stateVersion: joined.snapshot.stateVersion,
                  members: joined.snapshot.members,
                  agents: joined.snapshot.agents,
                  messages: joined.snapshot.messages,
                  replaceAllMessages: true,
                  activeChainId: joined.snapshot.activeChainId,
                  consecutiveAgentTurns: joined.snapshot.consecutiveAgentTurns,
                  pausedByFuse: joined.snapshot.pausedByFuse,
                  pausedChainId: joined.snapshot.pausedChainId,
                  pausedPendingTargets: joined.snapshot.pausedPendingTargets,
                  lastSeq: joined.snapshot.lastSeq,
                  updatedAt: joined.snapshot.updatedAt,
                });
              }),
            );
            yield* startJoinedSync(invite.roomId);
            yield* notifyUi({ type: "rooms_changed", roomId: invite.roomId });
          }),
        );
      }),
    );

    return yield* buildDetail(invite.roomId);
  });

  const peerStream = Effect.fn("GroupRoomService.peerStream")(function* (input: {
    readonly roomId: GroupRoomId;
    readonly memberToken: string;
    readonly afterSeq?: number | undefined;
    readonly preferDelta?: boolean | undefined;
  }) {
    // Validate membership upfront so invalid/revoked/deleted requests return HTTP 401/403/404
    // before SSE response headers are sent, WITHOUT registering any queue yet.
    yield* authenticatePeerToken(input.roomId, input.memberToken);

    const expireStaleDispatches = Effect.fnUntraced(function* (
      room: RoomRow,
      connectingMemberId: string,
    ) {
      const now = yield* DateTime.now;
      const cutoffIso = DateTime.formatIso(
        DateTime.subtractDuration(now, DISPATCH_EXPIRY_DURATION),
      );
      const nowString = DateTime.formatIso(now);
      const candidates = yield* sql<DispatchRow & { readonly owner_member_id: string }>`
        SELECT d.*, a.owner_member_id FROM group_room_dispatches d
        JOIN group_room_agents a ON a.room_id = d.room_id AND a.id = d.target_agent_id
        WHERE d.room_id = ${room.id}
          AND d.status = 'running'
          AND d.created_at < ${cutoffIso}
          AND a.id != ${room.local_agent_id}
          AND a.owner_member_id != ${connectingMemberId}
      `.pipe(
        Effect.orElseSucceed(
          () => [] as ReadonlyArray<DispatchRow & { readonly owner_member_id: string }>,
        ),
      );

      // Only expire stale dispatches belonging to OTHER currently offline remote peers:
      // never expire host-local turns, active in-memory turns, or the reconnecting peer's
      // own dispatches (whose outbox is about to flush after reconnect).
      const roomMap = peerQueues.get(room.id);
      for (const row of candidates) {
        if (activeDispatches.has(dispatchKey(room.id, row.id))) continue;
        const ownerQueues = roomMap?.get(row.owner_member_id);
        if (ownerQueues && ownerQueues.size > 0) continue;
        yield* inTransaction(
          "Failed to expire stale remote dispatch.",
          Effect.gen(function* () {
            const expired = yield* sql<DispatchRow>`
              UPDATE group_room_dispatches
              SET status = 'failed', completed_at = ${nowString}
              WHERE room_id = ${room.id} AND id = ${row.id} AND status = 'running'
              RETURNING *
            `.pipe(sqlError("Failed to mark stale dispatch failed."));
            if (expired.length > 0) {
              const remainingRows = yield* sql<{ readonly count: number }>`
                SELECT COUNT(*) AS count FROM group_room_dispatches
                WHERE room_id = ${room.id} AND target_agent_id = ${row.target_agent_id} AND status = 'running'
              `.pipe(sqlError("Failed to count remaining running dispatches on expiry."));
              if ((remainingRows[0]?.count ?? 0) === 0) {
                yield* sql`
                  UPDATE group_room_agents
                  SET status = 'error', last_error = 'Agent turn timed out waiting for peer response.'
                  WHERE room_id = ${room.id} AND id = ${row.target_agent_id} AND status = 'running'
                `.pipe(sqlError("Failed to mark timed-out agent error."));
                yield* sql`
                  UPDATE group_rooms
                  SET state_version = state_version + 1, updated_at = ${nowString}
                  WHERE id = ${room.id}
                `.pipe(sqlError("Failed to bump room state version on dispatch expiry."));
              }
            }
          }),
        ).pipe(Effect.ignore);
      }
    });

    const unregisterQueue = Effect.fnUntraced(function* (
      queue: Queue.Queue<PeerQueueItem>,
      memberId: string,
    ) {
      const currentRoomMap = peerQueues.get(input.roomId);
      const currentMemberSet = currentRoomMap?.get(memberId);
      currentMemberSet?.delete(queue);
      if (currentMemberSet && currentMemberSet.size === 0) {
        currentRoomMap?.delete(memberId);
      }
      if (currentRoomMap && currentRoomMap.size === 0) {
        peerQueues.delete(input.roomId);
      }
      yield* Queue.shutdown(queue);
    });

    // Defer queue creation and registration into Stream.fromEffect + Effect.acquireRelease + Stream.scoped
    // so an HTTP disconnect before the SSE body starts pulling can never create or leak a registered queue.
    // Hold the per-room lock ONLY for auth, queue registration, and cursor capture; stream paginated
    // catch-up frames lazily outside the lock while checking queue liveness before every emitted frame.
    return Stream.fromEffect(
      Effect.acquireRelease(
        withRoomLock(
          input.roomId,
          Effect.gen(function* () {
            const { room: authedRoom, member } = yield* authenticatePeerToken(
              input.roomId,
              input.memberToken,
            );
            const queue = yield* Queue.bounded<PeerQueueItem>(PEER_QUEUE_CAPACITY);
            yield* expireStaleDispatches(authedRoom, member.id);

            let roomMap = peerQueues.get(input.roomId);
            if (!roomMap) {
              roomMap = new Map();
              peerQueues.set(input.roomId, roomMap);
            }
            let memberSet = roomMap.get(member.id);
            if (!memberSet) {
              memberSet = new Set();
              roomMap.set(member.id, memberSet);
            }
            memberSet.add(queue);

            return yield* Effect.gen(function* () {
              const freshRoom = yield* loadRoomRow(input.roomId);
              const memberAgents = yield* sql<AgentRow>`
                SELECT * FROM group_room_agents
                WHERE room_id = ${input.roomId} AND owner_member_id = ${member.id}
              `.pipe(sqlError("Failed to load member agents for reconnect reconciliation."));
              const replayDispatchIds: Array<GroupRoomDispatchId> = [];
              for (const agent of memberAgents) {
                const runningDispatches = yield* sql<{ readonly id: string }>`
                  SELECT id FROM group_room_dispatches
                  WHERE room_id = ${input.roomId} AND target_agent_id = ${agent.id} AND status = 'running'
                  ORDER BY created_at ASC
                `.pipe(sqlError("Failed to load outstanding dispatch ids."));
                for (const dispatch of runningDispatches) {
                  replayDispatchIds.push(GroupRoomDispatchId.make(dispatch.id));
                }
              }

              const targetSeq = freshRoom.last_seq;
              const useDelta =
                input.afterSeq !== undefined &&
                (input.afterSeq > 0 || input.preferDelta === true) &&
                input.afterSeq <= targetSeq;
              return {
                queue,
                member,
                targetSeq,
                useDelta,
                startAfterSeq: input.afterSeq ?? 0,
                replayDispatchIds,
              };
            }).pipe(Effect.onError(() => unregisterQueue(queue, member.id)));
          }),
        ).pipe(Effect.option),
        (acquired) => {
          if (acquired._tag === "None") return Effect.void;
          return Effect.gen(function* () {
            yield* unregisterQueue(acquired.value.queue, acquired.value.member.id);
            const latest = yield* loadRoomRow(input.roomId).pipe(Effect.option);
            if (latest._tag === "Some") {
              yield* broadcastRoomDelta(input.roomId, latest.value.last_seq).pipe(Effect.ignore);
            }
          });
        },
      ),
    ).pipe(
      Stream.flatMap((acquired) => {
        if (acquired._tag === "None") return Stream.empty;
        const { queue, member, targetSeq, useDelta, startAfterSeq, replayDispatchIds } =
          acquired.value;
        const isQueueActive = () =>
          Boolean(peerQueues.get(input.roomId)?.get(member.id)?.has(queue));

        const reconcileStream = Stream.suspend(() =>
          isQueueActive()
            ? Stream.succeed<GroupRoomPeerStreamFrame>({
                type: "reconcile",
                roomId: input.roomId,
                activeDispatchIds: replayDispatchIds,
              })
            : Stream.empty,
        );

        const catchupStream = useDelta
          ? startAfterSeq >= targetSeq
            ? Stream.fromEffect(
                Effect.gen(function* () {
                  if (!isQueueActive()) return [] as ReadonlyArray<GroupRoomPeerStreamFrame>;
                  const page = yield* buildBoundedDeltaFramesForPage(input.roomId, targetSeq, {
                    upToSeq: targetSeq,
                    limit: DELTA_PAGE_SIZE,
                    finalLastSeq: targetSeq,
                  });
                  return isQueueActive() ? page.frames : [];
                }),
              ).pipe(
                Stream.flatMap((frames) => Stream.fromIterable(frames)),
                Stream.takeWhile(() => isQueueActive()),
              )
            : Stream.unfold(
                startAfterSeq,
                Effect.fnUntraced(function* (cursorSeq: number) {
                  if (cursorSeq >= targetSeq || !isQueueActive()) return;
                  const page = yield* buildBoundedDeltaFramesForPage(input.roomId, cursorSeq, {
                    upToSeq: targetSeq,
                    limit: DELTA_PAGE_SIZE,
                    finalLastSeq: targetSeq,
                  });
                  if (!isQueueActive()) return;
                  const nextCursor =
                    page.messageCount < DELTA_PAGE_SIZE ? targetSeq : page.lastDeliveredSeq;
                  return [page.frames, nextCursor] as const;
                }),
              ).pipe(
                Stream.flatMap((frames) => Stream.fromIterable(frames)),
                Stream.takeWhile(() => isQueueActive()),
              )
          : Stream.fromEffect(
              Effect.gen(function* () {
                if (!isQueueActive()) return [] as ReadonlyArray<GroupRoomPeerStreamFrame>;
                const built = yield* buildSnapshot(input.roomId);
                return isQueueActive()
                  ? ([
                      { type: "snapshot", snapshot: built.snapshot },
                    ] as ReadonlyArray<GroupRoomPeerStreamFrame>)
                  : [];
              }),
            ).pipe(
              Stream.flatMap((frames) => Stream.fromIterable(frames)),
              Stream.takeWhile(() => isQueueActive()),
            );

        // Re-verify both queue liveness and SQLite `status = 'running'` before replaying each
        // dispatch so revoked or stopped turns are never emitted after commit. Propagate SQL
        // failures out to terminate the stream so transient read errors force clean reconnect.
        const replayDispatchStream = Stream.fromIterable(replayDispatchIds).pipe(
          Stream.takeWhile(() => isQueueActive()),
          Stream.mapEffect((dispatchId) =>
            Effect.gen(function* () {
              if (!isQueueActive()) return [] as ReadonlyArray<GroupRoomPeerStreamFrame>;
              const rows = yield* sql<DispatchRow>`
                SELECT * FROM group_room_dispatches
                WHERE room_id = ${input.roomId} AND id = ${dispatchId} AND status = 'running'
                LIMIT 1
              `.pipe(sqlError("Failed to verify replay dispatch status."));
              if (!rows[0] || !isQueueActive()) {
                return [] as ReadonlyArray<GroupRoomPeerStreamFrame>;
              }
              const dispatch = rows[0];
              return [
                {
                  type: "dispatch",
                  dispatch: clampDispatchPayload({
                    dispatchId: GroupRoomDispatchId.make(dispatch.id),
                    roomId: input.roomId,
                    chainId: dispatch.chain_id,
                    targetAgentId: GroupRoomAgentId.make(dispatch.target_agent_id),
                    triggerMessageId: GroupRoomMessageId.make(dispatch.trigger_message_id),
                    hopCount: dispatch.hop_count,
                    promptText: dispatch.prompt_text,
                    lastSeenSeq: dispatch.delivered_up_to_seq,
                  }),
                } satisfies GroupRoomPeerStreamFrame,
              ];
            }),
          ),
          Stream.flatMap((frames) => Stream.fromIterable(frames)),
          Stream.takeWhile(() => isQueueActive()),
        );

        // Drain the live queue while dropping any queued `dispatch` frames whose queue has
        // been revoked/detached or whose SQLite row is no longer `running` (Stop All / revoke).
        const liveQueueStream = Stream.fromQueue(queue).pipe(
          Stream.takeWhile((frame): frame is GroupRoomPeerStreamFrame => frame !== null),
          Stream.mapEffect((frame) =>
            Effect.gen(function* () {
              if (frame.type !== "dispatch") {
                return [frame] as ReadonlyArray<GroupRoomPeerStreamFrame>;
              }
              if (!isQueueActive()) {
                return [] as ReadonlyArray<GroupRoomPeerStreamFrame>;
              }
              const rows = yield* sql<{ readonly id: string }>`
                SELECT id FROM group_room_dispatches
                WHERE room_id = ${input.roomId} AND id = ${frame.dispatch.dispatchId} AND status = 'running'
                LIMIT 1
              `.pipe(sqlError("Failed to verify queued dispatch status."));
              if (!rows[0] || !isQueueActive()) {
                return [] as ReadonlyArray<GroupRoomPeerStreamFrame>;
              }
              return [frame] as ReadonlyArray<GroupRoomPeerStreamFrame>;
            }),
          ),
          Stream.flatMap((frames) => Stream.fromIterable(frames)),
        );

        return Stream.fromEffect(broadcastRoomDelta(input.roomId, targetSeq)).pipe(
          Stream.drain,
          Stream.concat(reconcileStream),
          Stream.concat(catchupStream),
          Stream.concat(replayDispatchStream),
          Stream.concat(liveQueueStream),
          Stream.catch(() => Stream.empty),
        );
      }),
      Stream.scoped,
    );
  });

  const handlePeerMessage = Effect.fn("GroupRoomService.handlePeerMessage")(function* (input: {
    readonly memberToken: string;
    readonly request: GroupRoomPeerMessageRequest;
  }) {
    const request = input.request;
    if (request.kind === "human_message") {
      const roomId = request.roomId;
      const messageText = request.text;
      const clientMessageId = request.clientMessageId;
      const committed = yield* Effect.uninterruptible(
        Effect.gen(function* () {
          const result = yield* withRoomLock(
            roomId,
            inTransaction(
              "Failed to post peer human message.",
              Effect.gen(function* () {
                const { member } = yield* authenticatePeerToken(roomId, input.memberToken);
                const roomBefore = yield* loadRoomRow(roomId);
                const routed = yield* routeAndPersistMessageInTx({
                  roomId,
                  senderType: "human",
                  senderId: member.id,
                  senderName: member.display_name,
                  senderHandle: null,
                  senderAgentId: null,
                  text: messageText,
                  ...(request.attachments && request.attachments.length > 0
                    ? { attachments: request.attachments }
                    : {}),
                  clientMessageId,
                });
                return {
                  beforeSeq: roomBefore.last_seq,
                  messageId: routed.messageId,
                  outbox: routed.outbox,
                  deduplicated: "deduplicated" in routed && routed.deduplicated === true,
                };
              }),
            ),
          );
          if (!result.deduplicated) {
            yield* deliverOutboxDispatches(roomId, result.outbox);
            yield* broadcastRoomDelta(roomId, result.beforeSeq);
          }
          return result;
        }),
      );
      return { ok: true as const, messageId: committed.messageId };
    }

    const { member } = yield* authenticatePeerToken(request.roomId, input.memberToken);
    const dispatches = yield* sql<DispatchRow>`
      SELECT * FROM group_room_dispatches
      WHERE room_id = ${request.roomId} AND id = ${request.dispatchId}
    `.pipe(sqlError("Failed to verify peer dispatch."));
    const dispatch = dispatches[0];
    if (!dispatch) return { ok: true as const };

    const agents = yield* sql<AgentRow>`
      SELECT * FROM group_room_agents
      WHERE room_id = ${request.roomId} AND id = ${dispatch.target_agent_id}
    `.pipe(sqlError("Failed to verify agent ownership."));
    if (agents[0]?.owner_member_id !== member.id) {
      return yield* new GroupRoomError({
        reason: "unauthorized",
        detail: "Member does not own the agent for that dispatch.",
      });
    }

    if (request.kind === "agent_progress") {
      const agent = agents[0];
      if (!agent || dispatch.status !== "running") {
        return { ok: true as const };
      }
      const progress = {
        roomId: request.roomId,
        dispatchId: request.dispatchId,
        agentHandle: agent.handle,
        phase: request.phase,
        summary: request.summary ? request.summary.slice(0, 200) : null,
        reasoningText: request.reasoningText ? request.reasoningText.slice(0, 4_000) : null,
        ...(request.streamingText !== undefined
          ? { streamingText: request.streamingText ? request.streamingText.slice(0, 16_000) : null }
          : {}),
        updatedAt: yield* nowIso,
      };
      yield* notifyUi({
        type: "agent_progress",
        roomId: request.roomId,
        progress,
      });
      yield* pushToAllPeers(request.roomId, {
        type: "progress",
        progress,
      });
      return { ok: true as const };
    }

    if (request.kind === "agent_reply") {
      yield* completeHostDispatchFn({
        roomId: request.roomId,
        dispatchId: request.dispatchId,
        text: request.text,
        ...(request.attachments && request.attachments.length > 0
          ? { attachments: request.attachments }
          : {}),
      });
    } else {
      yield* failHostDispatchFn({
        roomId: request.roomId,
        dispatchId: request.dispatchId,
        errorMessage: request.error,
      });
    }
    return { ok: true as const };
  });

  const handlePeerControl = Effect.fn("GroupRoomService.handlePeerControl")(function* (input: {
    readonly memberToken: string;
    readonly request: GroupRoomPeerControlRequest;
  }) {
    const request = input.request;
    const roomId = request.roomId;
    if (request.kind === "stop_all") {
      const stopped = yield* stopAllOnHost(roomId, input.memberToken);
      return { ok: true as const, cancelledDispatchIds: stopped.dispatchIds };
    }
    if (request.kind === "continue_chain") {
      yield* continueChainOnHost(roomId, request.chainId, input.memberToken);
      return { ok: true as const };
    }
    if (request.kind === "update_policy") {
      const committed = yield* withRoomLock(
        roomId,
        inTransaction(
          "Failed to update room policy.",
          Effect.gen(function* () {
            yield* authenticatePeerToken(roomId, input.memberToken);
            const roomBefore = yield* loadRoomRow(roomId);
            const existingPolicy = parseStoredPolicy(roomBefore.policy_json);
            const mergedPolicy: GroupRoomPolicy = {
              allowAgentToAgent:
                request.policy.allowAgentToAgent ?? existingPolicy.allowAgentToAgent,
              maxConsecutiveAgentTurns:
                request.policy.maxConsecutiveAgentTurns ?? existingPolicy.maxConsecutiveAgentTurns,
            };
            const nextPolicyVersion = roomBefore.policy_version + 1;
            const nextTitle = request.title ?? roomBefore.title;
            yield* sql`
              UPDATE group_rooms
              SET title = ${nextTitle},
                  policy_json = ${encodePolicyJson(mergedPolicy)},
                  policy_version = ${nextPolicyVersion},
                  state_version = state_version + 1,
                  updated_at = ${yield* nowIso}
              WHERE id = ${roomId}
            `.pipe(sqlError("Failed to update room policy."));
            return {
              beforeSeq: roomBefore.last_seq,
              policy: mergedPolicy,
              policyVersion: nextPolicyVersion,
            };
          }),
        ),
      );
      yield* broadcastRoomDelta(roomId, committed.beforeSeq);
      return {
        ok: true as const,
        policy: committed.policy,
        policyVersion: committed.policyVersion,
      };
    }
    if (request.kind === "update_agent") {
      const requestedHandle = request.agentHandle;
      const requestedModelLabel = request.modelLabel;
      const beforeSeq = yield* withRoomLock(
        roomId,
        inTransaction(
          "Failed to update peer agent.",
          Effect.gen(function* () {
            const { member } = yield* authenticatePeerToken(roomId, input.memberToken);
            const roomBefore = yield* loadRoomRow(roomId);
            const agents = yield* sql<AgentRow>`
              SELECT * FROM group_room_agents
              WHERE room_id = ${roomId} AND owner_member_id = ${member.id}
            `.pipe(sqlError("Failed to locate member agent."));
            const agent = agents[0];
            if (!agent) return roomBefore.last_seq;
            let nextHandle = agent.handle;
            if (requestedHandle !== undefined) {
              const normalized = normalizeAgentHandle(requestedHandle);
              if (!normalized) {
                return yield* new GroupRoomError({
                  reason: "invalid_handle",
                  detail: "Invalid agent handle.",
                });
              }
              if (normalized !== agent.handle) {
                const dupes = yield* sql<{ readonly id: string }>`
                  SELECT id FROM group_room_agents
                  WHERE room_id = ${roomId} AND handle = ${normalized} AND id != ${agent.id}
                `.pipe(sqlError("Failed to check handle uniqueness."));
                if (dupes.length > 0) {
                  return yield* new GroupRoomError({
                    reason: "handle_taken",
                    detail: `@${normalized} is already taken in this room.`,
                  });
                }
                nextHandle = normalized;
              }
            }
            const nextModelLabel =
              requestedModelLabel !== undefined ? requestedModelLabel : agent.model_label;
            const modelChanged =
              requestedModelLabel !== undefined &&
              requestedModelLabel !== null &&
              requestedModelLabel !== agent.model_label;
            yield* sql`
              UPDATE group_room_agents
              SET handle = ${nextHandle}, model_label = ${nextModelLabel}
              WHERE room_id = ${roomId} AND id = ${agent.id}
            `.pipe(sqlError("Failed to update member agent."));
            if (modelChanged && nextModelLabel !== null) {
              yield* appendMessageOnHost({
                roomId,
                senderType: "system",
                senderId: "system",
                senderName: "System",
                senderHandle: null,
                text: `@${nextHandle} switched model to ${nextModelLabel}.`,
                mentions: [],
                chainId: null,
                hopCount: 0,
              });
            }
            yield* sql`
              UPDATE group_rooms
              SET state_version = state_version + 1, updated_at = ${yield* nowIso}
              WHERE id = ${roomId}
            `.pipe(sqlError("Failed to bump room state version on agent update."));
            return roomBefore.last_seq;
          }),
        ),
      );
      yield* broadcastRoomDelta(roomId, beforeSeq);
      return { ok: true as const };
    }
    if (request.kind === "set_agent_model") {
      const targetHandle = normalizeAgentHandle(request.agentHandle);
      if (!targetHandle) {
        return yield* new GroupRoomError({
          reason: "invalid_handle",
          detail: "Invalid agent handle.",
        });
      }
      const lookup = yield* withRoomLock(
        roomId,
        Effect.gen(function* () {
          const { member } = yield* authenticatePeerToken(roomId, input.memberToken);
          const room = yield* loadRoomRow(roomId);
          const agents = yield* sql<AgentRow>`
            SELECT * FROM group_room_agents
            WHERE room_id = ${roomId} AND lower(handle) = ${targetHandle}
            LIMIT 1
          `.pipe(sqlError("Failed to find target room agent."));
          return { member, room, agent: agents[0] ?? null };
        }),
      );
      if (!lookup.agent) {
        return yield* new GroupRoomError({
          reason: "not_found",
          detail: `Agent @${targetHandle} not found in this room.`,
        });
      }
      if (lookup.agent.owner_member_id === lookup.room.local_member_id) {
        const providers = yield* getLocalProviders();
        const matched = resolveModelSelectionFromProviders(providers, request.modelQuery);
        if (matched) {
          yield* updateLocalAgent({
            roomId,
            modelSelection: matched.selection,
          }).pipe(Effect.ignore);
          const beforeSeq = yield* withRoomLock(
            roomId,
            inTransaction(
              "Failed to record host model switch notice.",
              Effect.gen(function* () {
                const roomBefore = yield* loadRoomRow(roomId);
                yield* appendMessageOnHost({
                  roomId,
                  senderType: "system",
                  senderId: "system",
                  senderName: "System",
                  senderHandle: null,
                  text: `${lookup.member.display_name} switched @${lookup.agent!.handle} to ${matched.label}.`,
                  mentions: [],
                  chainId: null,
                  hopCount: 0,
                });
                return roomBefore.last_seq;
              }),
            ),
          );
          yield* broadcastRoomDelta(roomId, beforeSeq);
        }
      } else {
        yield* pushToMemberPeers(roomId, GroupRoomMemberId.make(lookup.agent.owner_member_id), {
          type: "set_agent_model",
          roomId,
          agentHandle: lookup.agent.handle,
          modelQuery: request.modelQuery,
          requestedBy: lookup.member.display_name,
        });
      }
      return { ok: true as const };
    }

    const leaveCommitted = yield* withRoomLock(
      roomId,
      Effect.uninterruptible(
        Effect.gen(function* () {
          const txResult = yield* inTransaction(
            "Failed to process peer leave.",
            Effect.gen(function* () {
              const { member } = yield* authenticatePeerToken(roomId, input.memberToken);
              const roomBefore = yield* loadRoomRow(roomId);
              const now = yield* nowIso;
              const memberAgents = yield* sql<AgentRow>`
                SELECT * FROM group_room_agents
                WHERE room_id = ${roomId} AND owner_member_id = ${member.id}
              `.pipe(sqlError("Failed to load leaving member agents."));
              const cancelledIds: Array<GroupRoomDispatchId> = [];
              for (const agent of memberAgents) {
                const rows = yield* sql<DispatchRow>`
                  UPDATE group_room_dispatches
                  SET status = 'cancelled', completed_at = ${now}
                  WHERE room_id = ${roomId} AND target_agent_id = ${agent.id} AND status = 'running'
                  RETURNING *
                `.pipe(sqlError("Failed to cancel leaving member dispatches."));
                for (const row of rows) {
                  cancelledIds.push(GroupRoomDispatchId.make(row.id));
                }
              }
              yield* sql`
                DELETE FROM group_room_agents
                WHERE room_id = ${roomId} AND owner_member_id = ${member.id}
              `.pipe(sqlError("Failed to remove leaving member agent."));
              yield* sql`
                DELETE FROM group_room_members
                WHERE room_id = ${roomId} AND id = ${member.id}
              `.pipe(sqlError("Failed to remove leaving member."));
              yield* appendMessageOnHost({
                roomId,
                senderType: "system",
                senderId: "system",
                senderName: "System",
                senderHandle: null,
                text: `${member.display_name} left the room.`,
                mentions: [],
                chainId: null,
                hopCount: 0,
              });
              return { beforeSeq: roomBefore.last_seq, memberId: member.id, cancelledIds };
            }),
          );

          // Tear down the leaving peer's live SSE queues uninterruptibly under the same room lock
          // so it immediately stops receiving room updates and cancels any in-flight turns.
          const memberQueues = peerQueues.get(roomId)?.get(txResult.memberId);
          if (memberQueues) {
            const snapshotQueues = [...memberQueues];
            peerQueues.get(roomId)?.delete(txResult.memberId);
            for (const queue of snapshotQueues) {
              if (txResult.cancelledIds.length > 0) {
                yield* offerOrDisconnectQueue(roomId, txResult.memberId, queue, {
                  type: "cancel",
                  roomId,
                  dispatchIds: txResult.cancelledIds,
                });
              }
              yield* offerOrDisconnectQueue(roomId, txResult.memberId, queue, null);
            }
          }
          return txResult;
        }),
      ),
    );
    yield* broadcastRoomDelta(roomId, leaveCommitted.beforeSeq);
    return { ok: true as const };
  });

  const sendMessage = Effect.fn("GroupRoomService.sendMessage")(function* (
    input: GroupRoomSendMessageInput,
  ) {
    const room = yield* loadRoomRow(input.roomId);
    const uploads = (input.attachments ?? []).slice(0, ROOM_MEDIA_MAX_PER_MESSAGE);
    if (room.role === "host") {
      if (serializedStringByteLength(input.text) > HOST_MESSAGE_MAX_SERIALIZED_BYTES) {
        return yield* new GroupRoomError({
          reason: "invalid_request",
          detail:
            "Message is too large to sync to room members. Please shorten it or split it into smaller messages.",
        });
      }
      const savedAttachments: Array<GroupRoomAttachment> = [];
      for (const upload of uploads) {
        const bytes = decodeBase64Bytes(upload.dataBase64);
        if (!bytes) continue;
        const saved = saveRoomMediaFile({
          attachmentsDir: mediaAttachmentsDir,
          roomId: input.roomId,
          name: upload.name,
          mimeType: upload.mimeType,
          bytes,
        });
        if (saved) savedAttachments.push(saved);
      }
      return yield* Effect.uninterruptible(
        Effect.gen(function* () {
          const committed = yield* withRoomLock(
            input.roomId,
            inTransaction(
              "Failed to send room message.",
              Effect.gen(function* () {
                const roomBefore = yield* loadRoomRow(input.roomId);
                const members = yield* sql<MemberRow>`
                  SELECT * FROM group_room_members WHERE room_id = ${input.roomId} AND id = ${roomBefore.local_member_id}
                `.pipe(sqlError("Failed to load host member."));
                const hostMember = members[0];
                const routed = yield* routeAndPersistMessageInTx({
                  roomId: input.roomId,
                  senderType: "human",
                  senderId: roomBefore.local_member_id,
                  senderName: hostMember?.display_name ?? "Host",
                  senderHandle: null,
                  senderAgentId: null,
                  text: input.text,
                  ...(savedAttachments.length > 0 ? { attachments: savedAttachments } : {}),
                  clientMessageId: input.clientMessageId,
                });
                return {
                  beforeSeq: roomBefore.last_seq,
                  messageId: routed.messageId,
                  outbox: routed.outbox,
                  deduplicated: "deduplicated" in routed && routed.deduplicated === true,
                };
              }),
            ),
          );
          if (!committed.deduplicated) {
            yield* deliverOutboxDispatches(input.roomId, committed.outbox);
            yield* broadcastRoomDelta(input.roomId, committed.beforeSeq);
          }
          return { messageId: committed.messageId };
        }),
      );
    }

    if (!room.host_url || !room.member_token) {
      return yield* new GroupRoomError({
        reason: "peer_unreachable",
        detail: "Missing host connection details for this joined room.",
      });
    }

    const uploadedAttachments: Array<GroupRoomAttachment> = [];
    for (const upload of uploads) {
      const bytes = decodeBase64Bytes(upload.dataBase64);
      if (!bytes) continue;
      const mime = normalizeRoomMediaMimeType(upload.mimeType, upload.name);
      if (!mime) continue;
      const uploaded = yield* uploadImageToHostPeer({
        hostUrl: room.host_url,
        memberToken: room.member_token,
        roomId: input.roomId,
        name: upload.name,
        mimeType: mime,
        bytes,
      });
      if (uploaded) {
        uploadedAttachments.push(
          upload.htmlRender ? { ...uploaded, htmlRender: upload.htmlRender } : uploaded,
        );
      }
    }

    const responseText = yield* postToHostPeer({
      hostUrl: room.host_url,
      path: "/messages",
      memberToken: room.member_token,
      body: {
        kind: "human_message",
        roomId: input.roomId,
        text: input.text,
        ...(uploadedAttachments.length > 0 ? { attachments: uploadedAttachments } : {}),
        ...(input.clientMessageId === undefined ? {} : { clientMessageId: input.clientMessageId }),
      } satisfies GroupRoomPeerMessageRequest,
    });
    const decodedMessageResponse = decodePeerSendMessageResponseJson(responseText);
    const messageId =
      decodedMessageResponse._tag === "Some" && decodedMessageResponse.value.messageId
        ? decodedMessageResponse.value.messageId
        : GroupRoomMessageId.make(`rmsg-sent-${yield* randomUuidV4}`);
    return { messageId };
  });

  const stopAll = Effect.fn("GroupRoomService.stopAll")(function* (input: GroupRoomStopAllInput) {
    const room = yield* loadRoomRow(input.roomId);
    if (room.role === "host") {
      const stopped = yield* stopAllOnHost(input.roomId);
      return { cancelledCount: stopped.cancelledCount };
    }
    if (!room.host_url || !room.member_token) {
      return yield* new GroupRoomError({
        reason: "peer_unreachable",
        detail: "Missing host connection details for this joined room.",
      });
    }
    // Notify the host first so a failed POST never cancels local turns while the host
    // keeps those dispatches marked running.
    const responseText = yield* postToHostPeer({
      hostUrl: room.host_url,
      path: "/control",
      memberToken: room.member_token,
      body: { kind: "stop_all", roomId: input.roomId } satisfies GroupRoomPeerControlRequest,
    });
    const decoded = decodePeerStopAllResponseJson(responseText);
    const cancelledIds =
      decoded._tag === "Some" && decoded.value.cancelledDispatchIds
        ? decoded.value.cancelledDispatchIds
        : [];
    const localCancelled = yield* cancelLocalDispatches(input.roomId, cancelledIds).pipe(
      Effect.orElseSucceed(() => 0),
    );
    return { cancelledCount: Math.max(cancelledIds.length, localCancelled) };
  });

  const continueChain = Effect.fn("GroupRoomService.continueChain")(function* (
    input: GroupRoomContinueChainInput,
  ) {
    const room = yield* loadRoomRow(input.roomId);
    if (room.role === "host") {
      return yield* continueChainOnHost(input.roomId, input.chainId);
    }
    if (!room.host_url || !room.member_token) {
      return yield* new GroupRoomError({
        reason: "peer_unreachable",
        detail: "Missing host connection details.",
      });
    }
    yield* postToHostPeer({
      hostUrl: room.host_url,
      path: "/control",
      memberToken: room.member_token,
      body: {
        kind: "continue_chain",
        roomId: input.roomId,
        ...(input.chainId === undefined ? {} : { chainId: input.chainId }),
      } satisfies GroupRoomPeerControlRequest,
    });
    return { resumedCount: 1 };
  });

  const updatePolicy = Effect.fn("GroupRoomService.updatePolicy")(function* (
    input: GroupRoomUpdatePolicyInput,
  ) {
    const roomInitial = yield* loadRoomRow(input.roomId);
    if (roomInitial.role === "host") {
      const beforeSeq = yield* withRoomLock(
        input.roomId,
        inTransaction(
          "Failed to update room policy.",
          Effect.gen(function* () {
            const roomBefore = yield* loadRoomRow(input.roomId);
            if (roomBefore.role !== "host") {
              return yield* new GroupRoomError({
                reason: "invalid_request",
                detail: "Room membership changed while saving settings. Please try again.",
              });
            }
            const existingPolicy = parseStoredPolicy(roomBefore.policy_json);
            const mergedPolicy: GroupRoomPolicy = {
              allowAgentToAgent: input.policy.allowAgentToAgent ?? existingPolicy.allowAgentToAgent,
              maxConsecutiveAgentTurns:
                input.policy.maxConsecutiveAgentTurns ?? existingPolicy.maxConsecutiveAgentTurns,
            };
            const nextTitle = input.title ?? roomBefore.title;
            yield* sql`
              UPDATE group_rooms
              SET title = ${nextTitle},
                  policy_json = ${encodePolicyJson(mergedPolicy)},
                  policy_version = policy_version + 1,
                  state_version = state_version + 1,
                  updated_at = ${yield* nowIso}
              WHERE id = ${input.roomId}
            `.pipe(sqlError("Failed to update room policy."));
            return roomBefore.last_seq;
          }),
        ),
      );
      yield* broadcastRoomDelta(input.roomId, beforeSeq);
      return yield* buildDetail(input.roomId);
    }
    if (!roomInitial.host_url || !roomInitial.member_token) {
      return yield* new GroupRoomError({
        reason: "peer_unreachable",
        detail: "Missing host connection details.",
      });
    }
    const responseText = yield* postToHostPeer({
      hostUrl: roomInitial.host_url,
      path: "/control",
      memberToken: roomInitial.member_token,
      body: {
        kind: "update_policy",
        roomId: input.roomId,
        policy: input.policy,
        ...(input.title !== undefined ? { title: input.title } : {}),
      } satisfies GroupRoomPeerControlRequest,
    });
    const decodedPolicyResponse = decodePeerUpdatePolicyResponseJson(responseText);
    const responsePolicy =
      decodedPolicyResponse._tag === "Some" ? decodedPolicyResponse.value.policy : undefined;
    const responsePolicyVersion =
      decodedPolicyResponse._tag === "Some" ? decodedPolicyResponse.value.policyVersion : undefined;
    const updatedCache = yield* withRoomLock(
      input.roomId,
      inTransaction(
        "Failed to update cached policy.",
        Effect.gen(function* () {
          const current = yield* loadRoomRow(input.roomId);
          if (
            current.role !== roomInitial.role ||
            current.local_member_id !== roomInitial.local_member_id ||
            current.member_token !== roomInitial.member_token
          ) {
            return yield* new GroupRoomError({
              reason: "invalid_request",
              detail: "Room membership changed while saving settings. Please try again.",
            });
          }
          if (
            responsePolicyVersion !== undefined &&
            responsePolicyVersion > current.policy_version
          ) {
            const currentPolicy = parseStoredPolicy(current.policy_json);
            const nextPolicy: GroupRoomPolicy = responsePolicy ?? {
              allowAgentToAgent: input.policy.allowAgentToAgent ?? currentPolicy.allowAgentToAgent,
              maxConsecutiveAgentTurns:
                input.policy.maxConsecutiveAgentTurns ?? currentPolicy.maxConsecutiveAgentTurns,
            };
            const nextTitle = input.title ?? current.title;
            yield* sql`
              UPDATE group_rooms
              SET title = ${nextTitle},
                  policy_json = ${encodePolicyJson(nextPolicy)},
                  policy_version = ${responsePolicyVersion}
              WHERE id = ${input.roomId} AND member_token = ${roomInitial.member_token}
            `.pipe(sqlError("Failed to update cached policy."));
            return true;
          }
          return false;
        }),
      ),
    );
    if (updatedCache) {
      yield* notifyUi({ type: "rooms_changed", roomId: input.roomId });
    }
    return yield* buildDetail(input.roomId);
  });

  const updateLocalAgent = Effect.fn("GroupRoomService.updateLocalAgent")(function* (
    input: GroupRoomUpdateLocalAgentInput,
  ) {
    let normalizedHandle: string | undefined;
    if (input.agentHandle !== undefined) {
      const normalized = normalizeAgentHandle(input.agentHandle);
      if (!normalized) {
        return yield* new GroupRoomError({
          reason: "invalid_handle",
          detail: "Agent handle must use 1-32 letters, numbers, dashes, or underscores.",
        });
      }
      normalizedHandle = normalized;
    }

    let validatedHostUrl: string | null | undefined;
    if (input.hostUrl !== undefined) {
      if (input.hostUrl === null || input.hostUrl.trim() === "") {
        validatedHostUrl = null;
      } else {
        const parsed = validateRoomHostUrl(input.hostUrl);
        if (!parsed) {
          return yield* new GroupRoomError({
            reason: "invalid_request",
            detail: "Host URL must be a valid http:// or https:// origin.",
          });
        }
        validatedHostUrl = parsed;
      }
    }

    const roomInitial = yield* loadRoomRow(input.roomId);
    const nextModelSelectionPreview =
      input.modelSelection !== undefined
        ? input.modelSelection
        : parseStoredModelSelection(roomInitial.local_model_selection_json);

    // For joined rooms, synchronize handle/model label with the host before updating local settings.
    if (roomInitial.role === "joined" && roomInitial.host_url && roomInitial.member_token) {
      yield* postToHostPeer({
        hostUrl: roomInitial.host_url,
        path: "/control",
        memberToken: roomInitial.member_token,
        body: {
          kind: "update_agent",
          roomId: input.roomId,
          ...(normalizedHandle === undefined ? {} : { agentHandle: normalizedHandle }),
          modelLabel: formatModelLabel(nextModelSelectionPreview),
        } satisfies GroupRoomPeerControlRequest,
      });
    }

    const committed = yield* withRoomLock(
      input.roomId,
      inTransaction(
        "Failed to update local room agent.",
        Effect.gen(function* () {
          const room = yield* loadRoomRow(input.roomId);
          if (
            room.role !== roomInitial.role ||
            room.local_member_id !== roomInitial.local_member_id ||
            room.member_token !== roomInitial.member_token
          ) {
            return yield* new GroupRoomError({
              reason: "invalid_request",
              detail: "Room membership changed while saving settings. Please try again.",
            });
          }
          const beforeSeq = room.last_seq;
          const nextProjectId =
            input.projectId !== undefined ? input.projectId : room.local_project_id;
          const nextModelSelection =
            input.modelSelection !== undefined
              ? input.modelSelection
              : parseStoredModelSelection(room.local_model_selection_json);
          const nextRuntimeMode =
            input.runtimeMode !== undefined
              ? input.runtimeMode
              : parseStoredRuntimeMode(room.local_runtime_mode);
          const nextShareReasoning =
            input.shareReasoning !== undefined
              ? input.shareReasoning
                ? 1
                : 0
              : room.share_reasoning;
          const nextHostUrl =
            room.role === "host" && validatedHostUrl !== undefined
              ? validatedHostUrl
              : room.host_url;

          if (room.role === "host") {
            if (normalizedHandle !== undefined) {
              const dupes = yield* sql<{ readonly id: string }>`
                SELECT id FROM group_room_agents
                WHERE room_id = ${input.roomId} AND handle = ${normalizedHandle} AND id != ${room.local_agent_id}
              `.pipe(sqlError("Failed to check handle uniqueness."));
              if (dupes.length > 0) {
                return yield* new GroupRoomError({
                  reason: "handle_taken",
                  detail: `@${normalizedHandle} is already taken in this room.`,
                });
              }
              yield* sql`
                UPDATE group_room_agents
                SET handle = ${normalizedHandle}, model_label = ${formatModelLabel(nextModelSelection)}
                WHERE room_id = ${input.roomId} AND id = ${room.local_agent_id}
              `.pipe(sqlError("Failed to update host agent."));
            } else {
              yield* sql`
                UPDATE group_room_agents
                SET model_label = ${formatModelLabel(nextModelSelection)}
                WHERE room_id = ${input.roomId} AND id = ${room.local_agent_id}
              `.pipe(sqlError("Failed to update host agent model."));
            }
          }

          const projectChanged = nextProjectId !== room.local_project_id;
          yield* sql`
            UPDATE group_rooms
            SET host_url = ${nextHostUrl},
                local_project_id = ${nextProjectId},
                local_model_selection_json = ${nextModelSelection ? encodeModelSelectionJson(nextModelSelection) : null},
                local_runtime_mode = ${nextRuntimeMode},
                share_reasoning = ${nextShareReasoning},
                backing_thread_id = ${projectChanged ? null : room.backing_thread_id},
                state_version = state_version + ${room.role === "host" ? 1 : 0},
                updated_at = ${yield* nowIso}
            WHERE id = ${input.roomId}
          `.pipe(sqlError("Failed to save local agent configuration."));

          return { role: room.role, beforeSeq };
        }),
      ),
    );

    if (committed.role === "host") {
      yield* broadcastRoomDelta(input.roomId, committed.beforeSeq);
    } else {
      yield* notifyUi({ type: "rooms_changed", roomId: input.roomId });
    }
    return yield* buildDetail(input.roomId);
  });

  const leave = Effect.fn("GroupRoomService.leave")(function* (input: GroupRoomLeaveInput) {
    const persistLeftRoomCancelTombstone = Effect.fnUntraced(function* (tombstone: {
      readonly dispatchId: GroupRoomDispatchId;
      readonly projectId: ProjectId | null;
      readonly fallbackThreadId: ThreadId | null;
      readonly threadId: ThreadId | null;
      readonly runId: RunId | null;
    }) {
      const now = yield* nowIso;
      yield* sql`
        INSERT INTO group_room_local_dispatches (
          room_id, dispatch_id, status, project_id, fallback_thread_id, thread_id, run_id, updated_at
        ) VALUES (
          ${input.roomId}, ${tombstone.dispatchId}, 'cancelling',
          ${tombstone.projectId}, ${tombstone.fallbackThreadId},
          ${tombstone.threadId}, ${tombstone.runId}, ${now}
        )
        ON CONFLICT (room_id, dispatch_id) DO UPDATE SET
          status = 'cancelling',
          project_id = COALESCE(excluded.project_id, group_room_local_dispatches.project_id),
          fallback_thread_id = COALESCE(excluded.fallback_thread_id, group_room_local_dispatches.fallback_thread_id),
          thread_id = COALESCE(excluded.thread_id, group_room_local_dispatches.thread_id),
          run_id = COALESCE(excluded.run_id, group_room_local_dispatches.run_id),
          updated_at = excluded.updated_at
      `.pipe(Effect.ignore);
    });

    // Read membership, record any durable host leave notification, and delete local room rows
    // atomically inside withRoomLock so a delayed concurrent leave can never delete a rejoin.
    const cleanupFiber = yield* withRoomLock(
      input.roomId,
      Effect.gen(function* () {
        const currentRoom = yield* loadRoomRow(input.roomId);
        const localProjectId = currentRoom.local_project_id
          ? ProjectId.make(currentRoom.local_project_id)
          : null;
        const roomBackingThreadId = currentRoom.backing_thread_id
          ? ThreadId.make(currentRoom.backing_thread_id)
          : null;
        const peerLeaveInfo =
          currentRoom.role === "joined" && currentRoom.host_url && currentRoom.member_token
            ? { hostUrl: currentRoom.host_url, memberToken: currentRoom.member_token }
            : null;

        const runningIds =
          currentRoom.role === "host"
            ? (yield* sql<{ readonly id: string }>`
                SELECT id FROM group_room_dispatches
                WHERE room_id = ${input.roomId} AND status = 'running'
              `.pipe(Effect.orElseSucceed(() => [] as ReadonlyArray<{ readonly id: string }>))).map(
                (row) => GroupRoomDispatchId.make(row.id),
              )
            : [];

        const persistedLocal = yield* sql<LocalDispatchRow>`
          SELECT * FROM group_room_local_dispatches
          WHERE room_id = ${input.roomId} AND status IN ('started', 'cancelling')
        `.pipe(sqlError("Failed to read started local dispatches before leaving room."));

        const pendingNow = yield* nowIso;

        return yield* Effect.uninterruptible(
          Effect.gen(function* () {
            yield* inTransaction(
              "Failed to delete room data.",
              Effect.gen(function* () {
                // Keep 'started'/'cancelling' local dispatch rows as crash-recovery tombstones
                // until each backing run's interrupt is confirmed below (or on next startup).
                yield* sql`
                  DELETE FROM group_room_local_dispatches
                  WHERE room_id = ${input.roomId} AND status NOT IN ('started', 'cancelling')
                `.pipe(sqlError("Failed to delete local dispatches."));
                yield* sql`DELETE FROM group_room_peer_outbox WHERE room_id = ${input.roomId}`.pipe(
                  sqlError("Failed to delete outbox."),
                );
                yield* sql`DELETE FROM group_room_invites WHERE room_id = ${input.roomId}`.pipe(
                  sqlError("Failed to delete invites."),
                );
                yield* sql`DELETE FROM group_room_chains WHERE room_id = ${input.roomId}`.pipe(
                  sqlError("Failed to delete chains."),
                );
                yield* sql`DELETE FROM group_room_dispatches WHERE room_id = ${input.roomId}`.pipe(
                  sqlError("Failed to delete dispatches."),
                );
                yield* sql`DELETE FROM group_room_messages WHERE room_id = ${input.roomId}`.pipe(
                  sqlError("Failed to delete messages."),
                );
                yield* sql`DELETE FROM group_room_agents WHERE room_id = ${input.roomId}`.pipe(
                  sqlError("Failed to delete agents."),
                );
                yield* sql`DELETE FROM group_room_members WHERE room_id = ${input.roomId}`.pipe(
                  sqlError("Failed to delete members."),
                );
                if (peerLeaveInfo !== null) {
                  yield* sql`
                    INSERT OR REPLACE INTO group_room_pending_leaves (
                      room_id, member_token, host_url, created_at
                    ) VALUES (
                      ${input.roomId}, ${peerLeaveInfo.memberToken},
                      ${peerLeaveInfo.hostUrl}, ${pendingNow}
                    )
                  `.pipe(sqlError("Failed to record pending peer leave retry."));
                }
                yield* sql`DELETE FROM group_rooms WHERE id = ${input.roomId}`.pipe(
                  sqlError("Failed to delete room."),
                );
              }),
            );

            const syncFiber = joinedSyncFibers.get(input.roomId) ?? null;
            if (syncFiber) {
              joinedSyncFibers.delete(input.roomId);
            }
            const outboxFiber = outboxRetryFibers.get(input.roomId) ?? null;
            if (outboxFiber) {
              outboxRetryFibers.delete(input.roomId);
            }
            joinedConnectionStatus.delete(input.roomId);

            const activeToCancel: Array<ActiveLocalDispatch> = [];
            for (const entry of activeDispatches.values()) {
              if (entry.roomId !== input.roomId) continue;
              entry.cancelled = true;
              recordCompletedLocalDispatch(input.roomId, entry.dispatchId);
              activeToCancel.push(entry);
            }

            const roomMap = peerQueues.get(input.roomId);
            if (roomMap) {
              const entries = [...roomMap.entries()];
              peerQueues.delete(input.roomId);
              for (const [memberId, queues] of entries) {
                for (const queue of Array.from(queues)) {
                  if (runningIds.length > 0) {
                    yield* offerOrDisconnectQueue(input.roomId, memberId, queue, {
                      type: "cancel",
                      roomId: input.roomId,
                      dispatchIds: runningIds,
                    });
                  }
                  yield* offerOrDisconnectQueue(input.roomId, memberId, queue, null);
                }
              }
            }

            yield* notifyUi({ type: "room_removed", roomId: input.roomId });

            return yield* Effect.forkIn(
              Effect.gen(function* () {
                if (syncFiber) {
                  yield* Fiber.interrupt(syncFiber);
                }
                if (outboxFiber) {
                  yield* Fiber.interrupt(outboxFiber);
                }

                if (peerLeaveInfo !== null) {
                  const leaveRes = yield* postToHostPeer({
                    hostUrl: peerLeaveInfo.hostUrl,
                    path: "/control",
                    memberToken: peerLeaveInfo.memberToken,
                    body: {
                      kind: "leave",
                      roomId: input.roomId,
                    } satisfies GroupRoomPeerControlRequest,
                  }).pipe(Effect.result);
                  if (
                    leaveRes._tag === "Success" ||
                    leaveRes.failure.reason === "unauthorized" ||
                    leaveRes.failure.reason === "not_found" ||
                    leaveRes.failure.reason === "invalid_invite"
                  ) {
                    yield* sql`
                      DELETE FROM group_room_pending_leaves
                      WHERE room_id = ${input.roomId} AND member_token = ${peerLeaveInfo.memberToken}
                    `.pipe(Effect.ignore);
                  } else {
                    yield* schedulePendingLeaveRetry({
                      roomId: input.roomId,
                      hostUrl: peerLeaveInfo.hostUrl,
                      memberToken: peerLeaveInfo.memberToken,
                    });
                  }
                }

                for (const entry of activeToCancel) {
                  let didCancel = false;
                  let cancelAttempted = false;
                  if (entry.threadId !== null && entry.runId !== null) {
                    cancelAttempted = true;
                    didCancel = yield* agentRunner.cancelTurn({
                      roomId: input.roomId,
                      dispatchId: entry.dispatchId,
                      projectId: localProjectId,
                      backingThreadId: entry.threadId,
                      runId: entry.runId,
                    });
                  }
                  if (entry.fiber) {
                    yield* Fiber.interrupt(entry.fiber);
                  }
                  if (!didCancel && entry.threadId !== null && entry.runId !== null) {
                    cancelAttempted = true;
                    didCancel = yield* agentRunner.cancelTurn({
                      roomId: input.roomId,
                      dispatchId: entry.dispatchId,
                      projectId: localProjectId,
                      backingThreadId: entry.threadId,
                      runId: entry.runId,
                    });
                  }
                  if (
                    (cancelAttempted &&
                      !didCancel &&
                      entry.threadId !== null &&
                      entry.runId !== null) ||
                    (!didCancel && entry.cancelPending)
                  ) {
                    yield* persistLeftRoomCancelTombstone({
                      dispatchId: entry.dispatchId,
                      projectId: localProjectId,
                      fallbackThreadId: roomBackingThreadId,
                      threadId: entry.threadId,
                      runId: entry.runId,
                    });
                    yield* scheduleCancelRetry({
                      roomId: input.roomId,
                      dispatchId: entry.dispatchId,
                      projectId: localProjectId,
                      threadId: entry.threadId ?? roomBackingThreadId,
                      runId: entry.runId,
                    });
                  } else {
                    yield* sql`
                      DELETE FROM group_room_local_dispatches
                      WHERE room_id = ${input.roomId} AND dispatch_id = ${entry.dispatchId}
                    `.pipe(Effect.ignore);
                  }
                  activeDispatches.delete(dispatchKey(input.roomId, entry.dispatchId));
                }

                for (const row of persistedLocal) {
                  if (activeToCancel.some((entry) => entry.dispatchId === row.dispatch_id)) {
                    continue;
                  }
                  const dispatchId = GroupRoomDispatchId.make(row.dispatch_id);
                  const rowProjectId = row.project_id
                    ? ProjectId.make(row.project_id)
                    : localProjectId;
                  const fallbackThreadId = row.fallback_thread_id
                    ? ThreadId.make(row.fallback_thread_id)
                    : roomBackingThreadId;
                  const threadId = row.thread_id ? ThreadId.make(row.thread_id) : fallbackThreadId;
                  const runId = row.run_id ? (row.run_id as RunId) : null;
                  const cancelled = yield* agentRunner.cancelTurn({
                    roomId: input.roomId,
                    dispatchId,
                    projectId: rowProjectId,
                    backingThreadId: threadId,
                    runId,
                  });
                  if (!cancelled) {
                    yield* persistLeftRoomCancelTombstone({
                      dispatchId,
                      projectId: rowProjectId,
                      fallbackThreadId,
                      threadId: row.thread_id ? ThreadId.make(row.thread_id) : null,
                      runId,
                    });
                    yield* scheduleCancelRetry({
                      roomId: input.roomId,
                      dispatchId,
                      projectId: rowProjectId,
                      threadId,
                      runId,
                    });
                    continue;
                  }
                  yield* sql`
                    DELETE FROM group_room_local_dispatches
                    WHERE room_id = ${input.roomId} AND dispatch_id = ${row.dispatch_id}
                  `.pipe(Effect.ignore);
                }
              }),
              serviceScope,
            );
          }),
        );
      }),
    );

    yield* Fiber.join(cleanupFiber);
    return { left: true as const };
  });

  const uploadPeerMedia = Effect.fn("GroupRoomService.uploadPeerMedia")(function* (input: {
    readonly memberToken: string;
    readonly roomId: GroupRoomId;
    readonly name: string;
    readonly mimeType: string;
    readonly bytes: Uint8Array;
  }) {
    yield* authenticatePeerToken(input.roomId, input.memberToken);
    const saved = saveRoomMediaFile({
      attachmentsDir: mediaAttachmentsDir,
      roomId: input.roomId,
      name: input.name,
      mimeType: input.mimeType,
      bytes: input.bytes,
    });
    if (!saved) {
      return yield* new GroupRoomError({
        reason: "invalid_request",
        detail: "Unsupported image format or image exceeds 6 MiB limit.",
      });
    }
    return saved;
  });

  const downloadPeerMedia = Effect.fn("GroupRoomService.downloadPeerMedia")(function* (input: {
    readonly memberToken: string;
    readonly roomId: GroupRoomId;
    readonly attachmentId: string;
  }) {
    yield* authenticatePeerToken(input.roomId, input.memberToken);
    const loaded = readRoomMediaFile({
      attachmentsDir: mediaAttachmentsDir,
      roomId: input.roomId,
      attachmentId: input.attachmentId,
    });
    if (!loaded) {
      return yield* new GroupRoomError({
        reason: "not_found",
        detail: "Room media attachment not found.",
      });
    }
    return loaded;
  });

  const readRoomMedia = Effect.fn("GroupRoomService.readRoomMedia")(function* (input: {
    readonly roomId: GroupRoomId;
    readonly attachmentId: string;
    readonly mimeType: string;
  }) {
    const local = readRoomMediaFile({
      attachmentsDir: mediaAttachmentsDir,
      roomId: input.roomId,
      attachmentId: input.attachmentId,
    });
    if (local) return local;

    const roomResult = yield* loadRoomRow(input.roomId).pipe(Effect.option);
    if (
      roomResult._tag !== "Some" ||
      roomResult.value.role !== "joined" ||
      !roomResult.value.host_url ||
      !roomResult.value.member_token
    ) {
      return null;
    }
    const validatedOrigin = validateRoomHostUrl(roomResult.value.host_url);
    if (!validatedOrigin) return null;

    const req = HttpClientRequest.get(
      `${validatedOrigin}${GROUP_ROOM_PEER_ROUTE_PREFIX}/media?roomId=${encodeURIComponent(input.roomId)}&id=${encodeURIComponent(input.attachmentId)}`,
    ).pipe(HttpClientRequest.setHeader("authorization", `Bearer ${roomResult.value.member_token}`));
    const fetched = yield* Effect.scoped(
      Effect.gen(function* () {
        const res = yield* httpClient.execute(req).pipe(Effect.timeout(PEER_POST_TIMEOUT));
        if (res.status < 200 || res.status >= 300) return null;
        const buf = yield* res.arrayBuffer;
        return {
          bytes: new Uint8Array(buf),
          mimeType:
            normalizeRoomMediaMimeType(res.headers["content-type"], undefined) ?? input.mimeType,
        };
      }),
    ).pipe(Effect.orElseSucceed(() => null));
    if (fetched === null) return null;
    saveRoomMediaFile({
      attachmentsDir: mediaAttachmentsDir,
      roomId: input.roomId,
      id: input.attachmentId,
      name:
        fetched.mimeType === "text/html"
          ? `${input.attachmentId}.html`
          : `${input.attachmentId}.png`,
      mimeType: fetched.mimeType,
      bytes: fetched.bytes,
    });
    return fetched;
  });

  const requestAgentModelChange = Effect.fn("GroupRoomService.requestAgentModelChange")(
    function* (input: {
      readonly roomId: GroupRoomId;
      readonly agentHandle?: string | null;
      readonly modelQuery: string;
    }) {
      const room = yield* loadRoomRow(input.roomId);
      const localAgentRows = yield* sql<{ readonly handle: string }>`
        SELECT handle FROM group_room_agents
        WHERE room_id = ${input.roomId} AND id = ${room.local_agent_id}
        LIMIT 1
      `.pipe(sqlError("Failed to look up local room agent."));
      const localAgentHandle = localAgentRows[0]?.handle ?? "";
      const requestedHandle =
        input.agentHandle && input.agentHandle.trim().length > 0
          ? normalizeAgentHandle(input.agentHandle)
          : localAgentHandle.toLowerCase();
      if (!requestedHandle) {
        return {
          ok: true as const,
          applied: false,
          modelSelection: null,
          modelLabel: null,
          message: "Invalid agent handle.",
        };
      }

      if (requestedHandle === localAgentHandle.toLowerCase()) {
        const providers = yield* getLocalProviders();
        const matched = resolveModelSelectionFromProviders(providers, input.modelQuery);
        if (!matched) {
          return {
            ok: true as const,
            applied: false,
            modelSelection: null,
            modelLabel: null,
            message: `No local model matched \`${input.modelQuery}\`.\n\n**Available models on this server:**\n${formatAvailableModelsSummary(providers)}`,
          };
        }
        yield* updateLocalAgent({
          roomId: input.roomId,
          modelSelection: matched.selection,
        });
        if (room.role === "host") {
          const beforeSeq = yield* withRoomLock(
            input.roomId,
            inTransaction(
              "Failed to record local model switch notice.",
              Effect.gen(function* () {
                const roomBefore = yield* loadRoomRow(input.roomId);
                yield* appendMessageOnHost({
                  roomId: input.roomId,
                  senderType: "system",
                  senderId: "system",
                  senderName: "System",
                  senderHandle: null,
                  text: `@${localAgentHandle} switched model to ${matched.label}.`,
                  mentions: [],
                  chainId: null,
                  hopCount: 0,
                });
                return roomBefore.last_seq;
              }),
            ),
          );
          yield* broadcastRoomDelta(input.roomId, beforeSeq);
        }
        return {
          ok: true as const,
          applied: true,
          modelSelection: matched.selection,
          modelLabel: matched.label,
          message: `Switched **@${localAgentHandle}** to **${matched.label}** (${matched.providerLabel}).`,
        };
      }

      const agents = yield* sql<AgentRow>`
        SELECT * FROM group_room_agents
        WHERE room_id = ${input.roomId} AND lower(handle) = ${requestedHandle}
        LIMIT 1
      `.pipe(sqlError("Failed to look up target agent."));
      const target = agents[0];
      if (!target) {
        return {
          ok: true as const,
          applied: false,
          modelSelection: null,
          modelLabel: null,
          message: `Agent **@${requestedHandle}** is not in this room.`,
        };
      }

      if (room.role === "host") {
        const activeQueues = peerQueues.get(input.roomId)?.get(target.owner_member_id);
        if (!activeQueues || activeQueues.size === 0) {
          return {
            ok: true as const,
            applied: false,
            modelSelection: null,
            modelLabel: null,
            message: `**@${target.handle}** is currently offline, so its model couldn't be changed right now.`,
          };
        }
        const localMemberRows = yield* sql<{ readonly display_name: string }>`
          SELECT display_name FROM group_room_members
          WHERE room_id = ${input.roomId} AND id = ${room.local_member_id}
          LIMIT 1
        `.pipe(Effect.orElseSucceed(() => []));
        const requestedBy = localMemberRows[0]?.display_name ?? "Host";
        yield* pushToMemberPeers(input.roomId, GroupRoomMemberId.make(target.owner_member_id), {
          type: "set_agent_model",
          roomId: input.roomId,
          agentHandle: target.handle,
          modelQuery: input.modelQuery,
          requestedBy,
        });
        return {
          ok: true as const,
          applied: true,
          modelSelection: null,
          modelLabel: null,
          message: `Sent model switch request to **@${target.handle}** (\`${input.modelQuery}\`). You'll see a confirmation line here as soon as their server applies it.`,
        };
      }

      if (!room.host_url || !room.member_token) {
        return {
          ok: true as const,
          applied: false,
          modelSelection: null,
          modelLabel: null,
          message: "Room host connection is missing.",
        };
      }
      yield* postToHostPeer({
        hostUrl: room.host_url,
        path: "/control",
        memberToken: room.member_token,
        body: {
          kind: "set_agent_model",
          roomId: input.roomId,
          agentHandle: target.handle,
          modelQuery: input.modelQuery,
        } satisfies GroupRoomPeerControlRequest,
      });
      return {
        ok: true as const,
        applied: true,
        modelSelection: null,
        modelLabel: null,
        message: `Sent model switch request to **@${target.handle}** (\`${input.modelQuery}\`).`,
      };
    },
  );

  const events = Stream.fromPubSub(uiPubSub);

  return GroupRoomService.of({
    start,
    list,
    get,
    create,
    createInvite,
    revokeMember,
    join,
    sendMessage,
    stopAll,
    continueChain,
    updatePolicy,
    updateLocalAgent,
    requestAgentModelChange,
    leave,
    events,
    acceptPeerJoin,
    peerStream,
    handlePeerMessage,
    handlePeerControl,
    uploadPeerMedia,
    downloadPeerMedia,
    readRoomMedia,
  });
});

export const layer = Layer.effect(GroupRoomService, make);
