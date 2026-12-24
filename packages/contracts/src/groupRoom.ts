import * as Schema from "effect/Schema";
import {
  IsoDateTime,
  NonNegativeInt,
  PositiveInt,
  ProjectId,
  ThreadId,
  TrimmedNonEmptyString,
} from "./baseSchemas.ts";
import { ModelSelection } from "./modelSelection.ts";
import { RuntimeMode } from "./providerPolicy.ts";

export const GROUP_ROOM_PEER_ROUTE_PREFIX = "/api/rooms/peer";
export const GROUP_ROOM_INVITE_PREFIX = "t3room:";
export const DEFAULT_GROUP_ROOM_MAX_AGENT_TURNS = 10;
export const MAX_GROUP_ROOM_AGENT_TURNS = 100;
export const DEFAULT_GROUP_ROOM_INVITE_TTL_HOURS = 24;
export const DEFAULT_GROUP_ROOM_INVITE_MAX_USES = 5;

export const GroupRoomId = TrimmedNonEmptyString.pipe(Schema.brand("GroupRoomId"));
export type GroupRoomId = typeof GroupRoomId.Type;

export const GroupRoomMemberId = TrimmedNonEmptyString.pipe(Schema.brand("GroupRoomMemberId"));
export type GroupRoomMemberId = typeof GroupRoomMemberId.Type;

export const GroupRoomAgentId = TrimmedNonEmptyString.pipe(Schema.brand("GroupRoomAgentId"));
export type GroupRoomAgentId = typeof GroupRoomAgentId.Type;

export const GroupRoomMessageId = TrimmedNonEmptyString.pipe(Schema.brand("GroupRoomMessageId"));
export type GroupRoomMessageId = typeof GroupRoomMessageId.Type;

export const GroupRoomDispatchId = TrimmedNonEmptyString.pipe(Schema.brand("GroupRoomDispatchId"));
export type GroupRoomDispatchId = typeof GroupRoomDispatchId.Type;

export const GroupRoomRole = Schema.Literals(["host", "joined"]);
export type GroupRoomRole = typeof GroupRoomRole.Type;

export const GroupRoomMemberRole = Schema.Literals(["host", "member"]);
export type GroupRoomMemberRole = typeof GroupRoomMemberRole.Type;

export const GroupRoomAgentStatus = Schema.Literals(["idle", "running", "error"]);
export type GroupRoomAgentStatus = typeof GroupRoomAgentStatus.Type;

export const GroupRoomConnectionStatus = Schema.Literals([
  "connected",
  "connecting",
  "disconnected",
]);
export type GroupRoomConnectionStatus = typeof GroupRoomConnectionStatus.Type;

export const GroupRoomMessageSenderType = Schema.Literals(["human", "agent", "system"]);
export type GroupRoomMessageSenderType = typeof GroupRoomMessageSenderType.Type;

export const GroupRoomMaxAgentTurns = Schema.Int.check(
  Schema.isBetween({ minimum: 1, maximum: MAX_GROUP_ROOM_AGENT_TURNS }),
);

export const GroupRoomPolicy = Schema.Struct({
  allowAgentToAgent: Schema.Boolean,
  maxConsecutiveAgentTurns: GroupRoomMaxAgentTurns,
});
export type GroupRoomPolicy = typeof GroupRoomPolicy.Type;

export const GroupRoomPolicyPatch = Schema.Struct({
  allowAgentToAgent: Schema.optionalKey(Schema.Boolean),
  maxConsecutiveAgentTurns: Schema.optionalKey(GroupRoomMaxAgentTurns),
});
export type GroupRoomPolicyPatch = typeof GroupRoomPolicyPatch.Type;

export const DEFAULT_GROUP_ROOM_POLICY: GroupRoomPolicy = {
  allowAgentToAgent: true,
  maxConsecutiveAgentTurns: DEFAULT_GROUP_ROOM_MAX_AGENT_TURNS,
};

export const GroupRoomMember = Schema.Struct({
  id: GroupRoomMemberId,
  role: GroupRoomMemberRole,
  displayName: TrimmedNonEmptyString,
  joinedAt: IsoDateTime,
  online: Schema.Boolean,
});
export type GroupRoomMember = typeof GroupRoomMember.Type;

export const GroupRoomAgent = Schema.Struct({
  id: GroupRoomAgentId,
  handle: TrimmedNonEmptyString,
  displayName: TrimmedNonEmptyString,
  ownerMemberId: GroupRoomMemberId,
  ownerDisplayName: TrimmedNonEmptyString,
  status: GroupRoomAgentStatus,
  modelLabel: Schema.NullOr(Schema.String),
  lastError: Schema.NullOr(Schema.String),
  online: Schema.Boolean,
});
export type GroupRoomAgent = typeof GroupRoomAgent.Type;

export const GroupRoomHtmlRenderMeta = Schema.Struct({
  title: TrimmedNonEmptyString,
  height: Schema.Number,
  heights: Schema.optionalKey(Schema.Array(Schema.Tuple([Schema.Int, Schema.Int]))),
});
export type GroupRoomHtmlRenderMeta = typeof GroupRoomHtmlRenderMeta.Type;

export const GroupRoomAttachment = Schema.Struct({
  id: TrimmedNonEmptyString,
  name: TrimmedNonEmptyString,
  mimeType: TrimmedNonEmptyString,
  sizeBytes: NonNegativeInt,
  htmlRender: Schema.optionalKey(GroupRoomHtmlRenderMeta),
});
export type GroupRoomAttachment = typeof GroupRoomAttachment.Type;

export const GroupRoomAttachmentUpload = Schema.Struct({
  name: TrimmedNonEmptyString,
  mimeType: TrimmedNonEmptyString,
  dataBase64: TrimmedNonEmptyString,
  htmlRender: Schema.optionalKey(GroupRoomHtmlRenderMeta),
});
export type GroupRoomAttachmentUpload = typeof GroupRoomAttachmentUpload.Type;

export const GroupRoomMessage = Schema.Struct({
  id: GroupRoomMessageId,
  seq: NonNegativeInt,
  senderType: GroupRoomMessageSenderType,
  senderId: Schema.String,
  senderName: Schema.String,
  senderHandle: Schema.NullOr(Schema.String),
  text: Schema.String,
  mentions: Schema.Array(Schema.String),
  attachments: Schema.optionalKey(Schema.Array(GroupRoomAttachment)),
  chainId: Schema.NullOr(Schema.String),
  hopCount: NonNegativeInt,
  truncated: Schema.optionalKey(Schema.Boolean),
  createdAt: IsoDateTime,
});
export type GroupRoomMessage = typeof GroupRoomMessage.Type;

export const GroupRoomLocalAgentConfig = Schema.Struct({
  projectId: Schema.NullOr(ProjectId),
  modelSelection: Schema.NullOr(ModelSelection),
  runtimeMode: RuntimeMode,
  backingThreadId: Schema.NullOr(ThreadId),
});
export type GroupRoomLocalAgentConfig = typeof GroupRoomLocalAgentConfig.Type;

export const GroupRoomSummary = Schema.Struct({
  id: GroupRoomId,
  title: TrimmedNonEmptyString,
  role: GroupRoomRole,
  hostUrl: Schema.NullOr(Schema.String),
  localMemberId: GroupRoomMemberId,
  localAgentId: GroupRoomAgentId,
  localAgentHandle: TrimmedNonEmptyString,
  memberCount: NonNegativeInt,
  agentCount: NonNegativeInt,
  activeAgentCount: NonNegativeInt,
  pausedByFuse: Schema.Boolean,
  lastMessagePreview: Schema.NullOr(Schema.String),
  lastMessageSender: Schema.NullOr(Schema.String),
  updatedAt: IsoDateTime,
  connectionStatus: GroupRoomConnectionStatus,
});
export type GroupRoomSummary = typeof GroupRoomSummary.Type;

export const GroupRoomDetail = Schema.Struct({
  room: GroupRoomSummary,
  policy: GroupRoomPolicy,
  canIssueInvite: Schema.Boolean,
  members: Schema.Array(GroupRoomMember),
  agents: Schema.Array(GroupRoomAgent),
  messages: Schema.Array(GroupRoomMessage),
  activeChainId: Schema.NullOr(Schema.String),
  consecutiveAgentTurns: NonNegativeInt,
  pausedByFuse: Schema.Boolean,
  pausedChainId: Schema.NullOr(Schema.String),
  pausedPendingTargets: Schema.Array(Schema.String),
  localConfig: GroupRoomLocalAgentConfig,
});
export type GroupRoomDetail = typeof GroupRoomDetail.Type;

export const GroupRoomListResult = Schema.Struct({
  rooms: Schema.Array(GroupRoomSummary),
});
export type GroupRoomListResult = typeof GroupRoomListResult.Type;

export const GroupRoomGetInput = Schema.Struct({
  roomId: GroupRoomId,
});
export type GroupRoomGetInput = typeof GroupRoomGetInput.Type;

export const GroupRoomTitle = TrimmedNonEmptyString.check(Schema.isMaxLength(120));
export const GroupRoomDisplayName = TrimmedNonEmptyString.check(Schema.isMaxLength(80));
export const GroupRoomClientMessageId = TrimmedNonEmptyString.check(Schema.isMaxLength(128));

export const GroupRoomCreateInput = Schema.Struct({
  title: GroupRoomTitle,
  displayName: GroupRoomDisplayName,
  agentHandle: TrimmedNonEmptyString,
  projectId: Schema.optionalKey(Schema.NullOr(ProjectId)),
  modelSelection: Schema.optionalKey(Schema.NullOr(ModelSelection)),
  runtimeMode: Schema.optionalKey(RuntimeMode),
  hostUrl: Schema.optionalKey(Schema.NullOr(Schema.String)),
  policy: Schema.optionalKey(GroupRoomPolicy),
});
export type GroupRoomCreateInput = typeof GroupRoomCreateInput.Type;

export const GroupRoomCreateInviteInput = Schema.Struct({
  roomId: GroupRoomId,
  hostUrl: Schema.optionalKey(Schema.NullOr(Schema.String)),
  expiresInHours: Schema.optionalKey(PositiveInt),
  maxUses: Schema.optionalKey(PositiveInt),
});
export type GroupRoomCreateInviteInput = typeof GroupRoomCreateInviteInput.Type;

export const GroupRoomCreateInviteResult = Schema.Struct({
  inviteCode: TrimmedNonEmptyString,
  hostUrl: TrimmedNonEmptyString,
  expiresAt: IsoDateTime,
  maxUses: PositiveInt,
});
export type GroupRoomCreateInviteResult = typeof GroupRoomCreateInviteResult.Type;

export const GroupRoomRevokeMemberInput = Schema.Struct({
  roomId: GroupRoomId,
  memberId: GroupRoomMemberId,
});
export type GroupRoomRevokeMemberInput = typeof GroupRoomRevokeMemberInput.Type;

export const GroupRoomRevokeMemberResult = Schema.Struct({
  revoked: Schema.Literal(true),
});
export type GroupRoomRevokeMemberResult = typeof GroupRoomRevokeMemberResult.Type;

export const GroupRoomJoinInput = Schema.Struct({
  inviteCode: TrimmedNonEmptyString,
  displayName: GroupRoomDisplayName,
  agentHandle: TrimmedNonEmptyString,
  projectId: Schema.optionalKey(Schema.NullOr(ProjectId)),
  modelSelection: Schema.optionalKey(Schema.NullOr(ModelSelection)),
  runtimeMode: Schema.optionalKey(RuntimeMode),
});
export type GroupRoomJoinInput = typeof GroupRoomJoinInput.Type;

// Non-empty message text preserving leading whitespace so 4-space/tab indented Markdown code blocks survive decoding.
export const GroupRoomMessageText = Schema.String.check(Schema.isPattern(/\S/));

export const GroupRoomSendMessageInput = Schema.Struct({
  roomId: GroupRoomId,
  text: GroupRoomMessageText,
  clientMessageId: Schema.optionalKey(GroupRoomClientMessageId),
  attachments: Schema.optionalKey(Schema.Array(GroupRoomAttachmentUpload)),
});
export type GroupRoomSendMessageInput = typeof GroupRoomSendMessageInput.Type;

export const GroupRoomSendMessageResult = Schema.Struct({
  messageId: GroupRoomMessageId,
});
export type GroupRoomSendMessageResult = typeof GroupRoomSendMessageResult.Type;

export const GroupRoomStopAllInput = Schema.Struct({
  roomId: GroupRoomId,
});
export type GroupRoomStopAllInput = typeof GroupRoomStopAllInput.Type;

export const GroupRoomStopAllResult = Schema.Struct({
  cancelledCount: NonNegativeInt,
});
export type GroupRoomStopAllResult = typeof GroupRoomStopAllResult.Type;

export const GroupRoomContinueChainInput = Schema.Struct({
  roomId: GroupRoomId,
  chainId: Schema.optionalKey(Schema.NullOr(Schema.String)),
});
export type GroupRoomContinueChainInput = typeof GroupRoomContinueChainInput.Type;

export const GroupRoomContinueChainResult = Schema.Struct({
  resumedCount: NonNegativeInt,
});
export type GroupRoomContinueChainResult = typeof GroupRoomContinueChainResult.Type;

export const GroupRoomUpdatePolicyInput = Schema.Struct({
  roomId: GroupRoomId,
  policy: GroupRoomPolicyPatch,
  title: Schema.optionalKey(GroupRoomTitle),
});
export type GroupRoomUpdatePolicyInput = typeof GroupRoomUpdatePolicyInput.Type;

export const GroupRoomUpdateLocalAgentInput = Schema.Struct({
  roomId: GroupRoomId,
  agentHandle: Schema.optionalKey(TrimmedNonEmptyString),
  hostUrl: Schema.optionalKey(Schema.NullOr(Schema.String)),
  projectId: Schema.optionalKey(Schema.NullOr(ProjectId)),
  modelSelection: Schema.optionalKey(Schema.NullOr(ModelSelection)),
  runtimeMode: Schema.optionalKey(RuntimeMode),
  shareReasoning: Schema.optionalKey(Schema.Boolean),
});
export type GroupRoomUpdateLocalAgentInput = typeof GroupRoomUpdateLocalAgentInput.Type;

export const GroupRoomLeaveInput = Schema.Struct({
  roomId: GroupRoomId,
});
export type GroupRoomLeaveInput = typeof GroupRoomLeaveInput.Type;

export const GroupRoomLeaveResult = Schema.Struct({
  left: Schema.Literal(true),
});
export type GroupRoomLeaveResult = typeof GroupRoomLeaveResult.Type;

export const GroupRoomAgentProgressPhase = Schema.Literals([
  "thinking",
  "working",
  "streaming",
  "done",
]);
export type GroupRoomAgentProgressPhase = typeof GroupRoomAgentProgressPhase.Type;

export const GroupRoomAgentProgress = Schema.Struct({
  roomId: GroupRoomId,
  dispatchId: GroupRoomDispatchId,
  agentHandle: TrimmedNonEmptyString,
  phase: GroupRoomAgentProgressPhase,
  summary: Schema.NullOr(Schema.String),
  reasoningText: Schema.NullOr(Schema.String),
  streamingText: Schema.optionalKey(Schema.NullOr(Schema.String)),
  updatedAt: IsoDateTime,
});
export type GroupRoomAgentProgress = typeof GroupRoomAgentProgress.Type;

export const GroupRoomEvent = Schema.Struct({
  type: Schema.Literals(["rooms_changed", "room_removed", "agent_progress"]),
  roomId: Schema.NullOr(GroupRoomId),
  progress: Schema.optionalKey(GroupRoomAgentProgress),
});
export type GroupRoomEvent = typeof GroupRoomEvent.Type;

export const GroupRoomErrorReason = Schema.Literals([
  "not_found",
  "invalid_invite",
  "invalid_handle",
  "handle_taken",
  "unauthorized",
  "peer_unreachable",
  "agent_not_configured",
  "invalid_request",
  "internal_error",
]);
export type GroupRoomErrorReason = typeof GroupRoomErrorReason.Type;

export class GroupRoomError extends Schema.TaggedError<GroupRoomError>()("GroupRoomError", {
  reason: GroupRoomErrorReason,
  detail: Schema.String,
}) {
  override get message(): string {
    return this.detail;
  }
}

export const GroupRoomInvitePayload = Schema.Struct({
  v: Schema.Literal(1),
  hostUrl: TrimmedNonEmptyString,
  roomId: GroupRoomId,
  inviteSecret: TrimmedNonEmptyString,
});
export type GroupRoomInvitePayload = typeof GroupRoomInvitePayload.Type;

export const GroupRoomPeerSnapshot = Schema.Struct({
  id: GroupRoomId,
  title: TrimmedNonEmptyString,
  policy: GroupRoomPolicy,
  policyVersion: Schema.optionalKey(NonNegativeInt),
  stateVersion: Schema.optionalKey(NonNegativeInt),
  members: Schema.Array(GroupRoomMember),
  agents: Schema.Array(GroupRoomAgent),
  messages: Schema.Array(GroupRoomMessage),
  activeChainId: Schema.NullOr(Schema.String),
  consecutiveAgentTurns: NonNegativeInt,
  pausedByFuse: Schema.Boolean,
  pausedChainId: Schema.NullOr(Schema.String),
  pausedPendingTargets: Schema.Array(Schema.String),
  lastSeq: NonNegativeInt,
  updatedAt: IsoDateTime,
});
export type GroupRoomPeerSnapshot = typeof GroupRoomPeerSnapshot.Type;

export const GroupRoomPeerDelta = Schema.Struct({
  roomId: GroupRoomId,
  baseSeq: NonNegativeInt,
  title: TrimmedNonEmptyString,
  policy: GroupRoomPolicy,
  policyVersion: Schema.optionalKey(NonNegativeInt),
  stateVersion: Schema.optionalKey(NonNegativeInt),
  members: Schema.Array(GroupRoomMember),
  agents: Schema.Array(GroupRoomAgent),
  newMessages: Schema.Array(GroupRoomMessage),
  activeChainId: Schema.NullOr(Schema.String),
  consecutiveAgentTurns: NonNegativeInt,
  pausedByFuse: Schema.Boolean,
  pausedChainId: Schema.NullOr(Schema.String),
  pausedPendingTargets: Schema.Array(Schema.String),
  lastSeq: NonNegativeInt,
  updatedAt: IsoDateTime,
});
export type GroupRoomPeerDelta = typeof GroupRoomPeerDelta.Type;

export const GroupRoomPeerDispatchPayload = Schema.Struct({
  dispatchId: GroupRoomDispatchId,
  roomId: GroupRoomId,
  chainId: Schema.String,
  targetAgentId: GroupRoomAgentId,
  triggerMessageId: GroupRoomMessageId,
  hopCount: NonNegativeInt,
  promptText: Schema.String,
  lastSeenSeq: NonNegativeInt,
});
export type GroupRoomPeerDispatchPayload = typeof GroupRoomPeerDispatchPayload.Type;

export const GroupRoomPeerJoinRequest = Schema.Struct({
  roomId: GroupRoomId,
  inviteSecret: TrimmedNonEmptyString,
  displayName: GroupRoomDisplayName,
  agentHandle: TrimmedNonEmptyString,
  modelLabel: Schema.NullOr(Schema.String),
  clientMemberToken: Schema.optionalKey(TrimmedNonEmptyString),
});
export type GroupRoomPeerJoinRequest = typeof GroupRoomPeerJoinRequest.Type;

export const GroupRoomPeerJoinResponse = Schema.Struct({
  memberToken: TrimmedNonEmptyString,
  memberId: GroupRoomMemberId,
  agentId: GroupRoomAgentId,
  agentHandle: TrimmedNonEmptyString,
  snapshot: GroupRoomPeerSnapshot,
});
export type GroupRoomPeerJoinResponse = typeof GroupRoomPeerJoinResponse.Type;

export const GroupRoomPeerMessageRequest = Schema.Union([
  Schema.Struct({
    kind: Schema.Literal("human_message"),
    roomId: GroupRoomId,
    text: GroupRoomMessageText,
    clientMessageId: Schema.optionalKey(GroupRoomClientMessageId),
    attachments: Schema.optionalKey(Schema.Array(GroupRoomAttachment)),
  }),
  Schema.Struct({
    kind: Schema.Literal("agent_reply"),
    roomId: GroupRoomId,
    dispatchId: GroupRoomDispatchId,
    text: Schema.String,
    attachments: Schema.optionalKey(Schema.Array(GroupRoomAttachment)),
  }),
  Schema.Struct({
    kind: Schema.Literal("agent_error"),
    roomId: GroupRoomId,
    dispatchId: GroupRoomDispatchId,
    error: Schema.String,
  }),
  Schema.Struct({
    kind: Schema.Literal("agent_progress"),
    roomId: GroupRoomId,
    dispatchId: GroupRoomDispatchId,
    phase: GroupRoomAgentProgressPhase,
    summary: Schema.NullOr(Schema.String),
    reasoningText: Schema.NullOr(Schema.String),
    streamingText: Schema.optionalKey(Schema.NullOr(Schema.String)),
  }),
]);
export type GroupRoomPeerMessageRequest = typeof GroupRoomPeerMessageRequest.Type;

export const GroupRoomPeerControlRequest = Schema.Union([
  Schema.Struct({
    kind: Schema.Literal("stop_all"),
    roomId: GroupRoomId,
  }),
  Schema.Struct({
    kind: Schema.Literal("continue_chain"),
    roomId: GroupRoomId,
    chainId: Schema.optionalKey(Schema.NullOr(Schema.String)),
  }),
  Schema.Struct({
    kind: Schema.Literal("update_policy"),
    roomId: GroupRoomId,
    policy: GroupRoomPolicyPatch,
    title: Schema.optionalKey(GroupRoomTitle),
  }),
  Schema.Struct({
    kind: Schema.Literal("update_agent"),
    roomId: GroupRoomId,
    agentHandle: Schema.optionalKey(TrimmedNonEmptyString),
    modelLabel: Schema.optionalKey(Schema.NullOr(Schema.String)),
  }),
  Schema.Struct({
    kind: Schema.Literal("set_agent_model"),
    roomId: GroupRoomId,
    agentHandle: TrimmedNonEmptyString,
    modelQuery: TrimmedNonEmptyString,
  }),
  Schema.Struct({
    kind: Schema.Literal("leave"),
    roomId: GroupRoomId,
  }),
]);
export type GroupRoomPeerControlRequest = typeof GroupRoomPeerControlRequest.Type;

export const GroupRoomPeerStreamFrame = Schema.Union([
  Schema.Struct({
    type: Schema.Literal("snapshot"),
    snapshot: GroupRoomPeerSnapshot,
  }),
  Schema.Struct({
    type: Schema.Literal("delta"),
    delta: GroupRoomPeerDelta,
  }),
  Schema.Struct({
    type: Schema.Literal("dispatch"),
    dispatch: GroupRoomPeerDispatchPayload,
  }),
  Schema.Struct({
    type: Schema.Literal("cancel"),
    roomId: GroupRoomId,
    dispatchIds: Schema.Array(GroupRoomDispatchId),
  }),
  Schema.Struct({
    type: Schema.Literal("reconcile"),
    roomId: GroupRoomId,
    activeDispatchIds: Schema.Array(GroupRoomDispatchId),
  }),
  Schema.Struct({
    type: Schema.Literal("progress"),
    progress: GroupRoomAgentProgress,
  }),
  Schema.Struct({
    type: Schema.Literal("set_agent_model"),
    roomId: GroupRoomId,
    agentHandle: TrimmedNonEmptyString,
    modelQuery: TrimmedNonEmptyString,
    requestedBy: TrimmedNonEmptyString,
  }),
  Schema.Struct({
    type: Schema.Literal("heartbeat"),
    timestamp: IsoDateTime,
  }),
]);
export type GroupRoomPeerStreamFrame = typeof GroupRoomPeerStreamFrame.Type;

export type GroupRoomMarkdownSegment =
  | { readonly kind: "text"; readonly text: string }
  | { readonly kind: "code_span"; readonly text: string }
  | { readonly kind: "code_block"; readonly text: string }
  | { readonly kind: "blockquote"; readonly text: string };

const ROOM_MD_BACKTICK_FENCE_OPEN = /^[ \t]{0,3}(`{3,})[^`]*$/;
const ROOM_MD_TILDE_FENCE_OPEN = /^[ \t]{0,3}(~{3,}).*$/;
const ROOM_MD_BLOCKQUOTE_PREFIX = /^[ \t]{0,3}>[ \t]?(.*)$/;
const ROOM_MD_INDENTED_CODE = /^(?: {4}|\t)/;
const ROOM_MD_BLANK_LINE = /^[ \t]*$/;
const ROOM_MD_NON_PARAGRAPH_BLOCK =
  /^[ \t]*(?:$|```|~~~|#{1,6}(?:\s|$)|(?:[-*_][ \t]*){3,}$|(?:[-*+]|\d+[.)])\s)/;
const ROOM_MD_SINGLE_LINE_BLOCK = /^[ \t]{0,3}(?:#{1,6}(?:[ \t]|$)|(?:[-*_][ \t]*){3,}$)/;
const ROOM_MD_QUOTED_NON_PARAGRAPH = /^[ \t]*(?:$|```|~~~|#{1,6}(?:\s|$)|(?:[-*_][ \t]*){3,}$)/;

function tokenizeInlineCodeSpans(paragraph: string, out: Array<GroupRoomMarkdownSegment>): void {
  let cursor = 0;
  let plainStart = 0;

  while (cursor < paragraph.length) {
    if (paragraph[cursor] !== "`") {
      cursor += 1;
      continue;
    }
    let runEnd = cursor;
    while (runEnd < paragraph.length && paragraph[runEnd] === "`") {
      runEnd += 1;
    }
    const tickLen = runEnd - cursor;

    // CommonMark Section 6.1: scan forward for an exact-length closing backtick string.
    let search = runEnd;
    let closingStart = -1;
    while (search < paragraph.length) {
      if (paragraph[search] !== "`") {
        search += 1;
        continue;
      }
      let closeEnd = search;
      while (closeEnd < paragraph.length && paragraph[closeEnd] === "`") {
        closeEnd += 1;
      }
      if (closeEnd - search === tickLen) {
        closingStart = search;
        break;
      }
      search = closeEnd;
    }

    if (closingStart !== -1) {
      if (cursor > plainStart) {
        out.push({ kind: "text", text: paragraph.slice(plainStart, cursor) });
      }
      const spanEnd = closingStart + tickLen;
      out.push({ kind: "code_span", text: paragraph.slice(cursor, spanEnd) });
      cursor = spanEnd;
      plainStart = spanEnd;
    } else {
      cursor = runEnd;
    }
  }

  if (plainStart < paragraph.length) {
    out.push({ kind: "text", text: paragraph.slice(plainStart) });
  }
}

/**
 * Shared CommonMark block/inline tokenizer for Group Chat Rooms so server mention routing
 * and client message rendering always agree on fenced code blocks, indented code blocks,
 * blockquotes (including lazy continuations and quoted fences), and multi-backtick / multiline code spans.
 */
export function tokenizeGroupRoomMessage(rawText: string): ReadonlyArray<GroupRoomMarkdownSegment> {
  const lines = rawText.replace(/\r\n?/g, "\n").split("\n");
  const segments: Array<GroupRoomMarkdownSegment> = [];
  let activeFence: { readonly char: "`" | "~"; readonly len: number } | null = null;
  let quotedFence: { readonly char: "`" | "~"; readonly len: number } | null = null;
  let inBlockquoteParagraph = false;
  let inIndentedCode = false;
  let paragraphLines: Array<string> = [];

  const flushParagraph = () => {
    if (paragraphLines.length === 0) return;
    tokenizeInlineCodeSpans(paragraphLines.join("\n"), segments);
    paragraphLines = [];
  };

  const pushBlockLine = (kind: "code_block" | "blockquote", line: string) => {
    const prev = segments.at(-1);
    if (prev && prev.kind === kind) {
      segments[segments.length - 1] = { kind, text: `${prev.text}\n${line}` };
    } else {
      segments.push({ kind, text: line });
    }
  };

  for (let i = 0; i < lines.length; i += 1) {
    const line = lines[i]!;

    if (activeFence !== null) {
      flushParagraph();
      const closePattern = new RegExp(
        `^[ \\t]{0,3}${activeFence.char}{${activeFence.len},}[ \\t]*$`,
      );
      if (closePattern.test(line)) {
        activeFence = null;
      }
      quotedFence = null;
      inBlockquoteParagraph = false;
      inIndentedCode = false;
      pushBlockLine("code_block", line);
      continue;
    }

    if (inIndentedCode) {
      if (ROOM_MD_INDENTED_CODE.test(line)) {
        pushBlockLine("code_block", line);
        continue;
      }
      if (ROOM_MD_BLANK_LINE.test(line)) {
        // CommonMark: blank lines belong to the indented code block if another indented line follows.
        let nextNonBlank = i + 1;
        while (nextNonBlank < lines.length && ROOM_MD_BLANK_LINE.test(lines[nextNonBlank]!)) {
          nextNonBlank += 1;
        }
        if (nextNonBlank < lines.length && ROOM_MD_INDENTED_CODE.test(lines[nextNonBlank]!)) {
          pushBlockLine("code_block", line);
          continue;
        }
      }
      inIndentedCode = false;
    }

    const backtickOpen = ROOM_MD_BACKTICK_FENCE_OPEN.exec(line);
    if (backtickOpen?.[1]) {
      flushParagraph();
      activeFence = { char: "`", len: backtickOpen[1].length };
      quotedFence = null;
      inBlockquoteParagraph = false;
      pushBlockLine("code_block", line);
      continue;
    }
    const tildeOpen = ROOM_MD_TILDE_FENCE_OPEN.exec(line);
    if (tildeOpen?.[1]) {
      flushParagraph();
      activeFence = { char: "~", len: tildeOpen[1].length };
      quotedFence = null;
      inBlockquoteParagraph = false;
      pushBlockLine("code_block", line);
      continue;
    }

    const quoteMatch = ROOM_MD_BLOCKQUOTE_PREFIX.exec(line);
    if (quoteMatch) {
      flushParagraph();
      let inner = quoteMatch[1] ?? "";
      while (ROOM_MD_BLOCKQUOTE_PREFIX.test(inner)) {
        inner = ROOM_MD_BLOCKQUOTE_PREFIX.exec(inner)?.[1] ?? "";
      }
      if (quotedFence !== null) {
        const closeQuoted = new RegExp(
          `^[ \\t]{0,3}${quotedFence.char}{${quotedFence.len},}[ \\t]*$`,
        );
        if (closeQuoted.test(inner)) {
          quotedFence = null;
        }
        inBlockquoteParagraph = false;
      } else {
        const quotedBacktick = ROOM_MD_BACKTICK_FENCE_OPEN.exec(inner);
        const quotedTilde = ROOM_MD_TILDE_FENCE_OPEN.exec(inner);
        if (quotedBacktick?.[1]) {
          quotedFence = { char: "`", len: quotedBacktick[1].length };
          inBlockquoteParagraph = false;
        } else if (quotedTilde?.[1]) {
          quotedFence = { char: "~", len: quotedTilde[1].length };
          inBlockquoteParagraph = false;
        } else {
          inBlockquoteParagraph = !ROOM_MD_QUOTED_NON_PARAGRAPH.test(inner);
        }
      }
      pushBlockLine("blockquote", line);
      continue;
    }

    quotedFence = null;

    if (inBlockquoteParagraph) {
      if (ROOM_MD_NON_PARAGRAPH_BLOCK.test(line)) {
        inBlockquoteParagraph = false;
      } else {
        pushBlockLine("blockquote", line);
        continue;
      }
    }

    if (ROOM_MD_BLANK_LINE.test(line)) {
      flushParagraph();
      segments.push({ kind: "text", text: "\n" });
      continue;
    }

    // CommonMark: an indented code block cannot interrupt a paragraph.
    if (paragraphLines.length === 0 && ROOM_MD_INDENTED_CODE.test(line)) {
      inIndentedCode = true;
      pushBlockLine("code_block", line);
      continue;
    }

    // CommonMark: ATX headings and thematic breaks are leaf blocks, not paragraphs,
    // so an indented code block immediately following one starts a fresh code block.
    if (ROOM_MD_SINGLE_LINE_BLOCK.test(line)) {
      flushParagraph();
      tokenizeInlineCodeSpans(`${line}\n`, segments);
      continue;
    }

    paragraphLines.push(line);
  }

  flushParagraph();
  return segments;
}
