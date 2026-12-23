import {
  MAX_GROUP_ROOM_AGENT_TURNS,
  ProviderInstanceId,
  WS_METHODS,
  type EnvironmentId,
  type GroupRoomAgent,
  type GroupRoomSummary,
  type ModelSelection,
  type RuntimeMode,
  type ServerConfig,
  type ServerProvider,
} from "@t3tools/contracts";
import * as Stream from "effect/Stream";
import { Atom } from "effect/reactivity";

import type { EnvironmentRegistry } from "../connection/registry.ts";
import {
  createEnvironmentRpcCommand,
  createEnvironmentRpcQueryAtomFamily,
  createEnvironmentRpcSubscriptionAtomFamily,
} from "./runtime.ts";

export interface GroupRoomListEntry {
  readonly environmentId: EnvironmentId;
  readonly environmentLabel: string | null;
  readonly room: GroupRoomSummary;
}

export interface RoomModelOption {
  readonly value: string;
  readonly label: string;
  readonly selection: ModelSelection;
}

export interface RoomMentionCandidate {
  readonly handle: string;
  readonly label: string;
  readonly isAll?: boolean;
}

export interface ActiveRoomMention {
  readonly start: number;
  readonly query: string;
}

export interface LiveMentionSegment {
  readonly text: string;
  readonly isMention: boolean;
}

export const GROUP_ROOM_RUNTIME_MODES = [
  "approval-required",
  "auto-accept-edits",
  "auto",
  "full-access",
] as const satisfies ReadonlyArray<RuntimeMode>;

export function isLoopbackUrl(raw: string): boolean {
  try {
    const parsed = new URL(raw);
    return (
      parsed.hostname === "localhost" ||
      parsed.hostname === "127.0.0.1" ||
      parsed.hostname === "::1" ||
      parsed.hostname === "[::1]"
    );
  } catch {
    return false;
  }
}

export function resolveAdvertisedHostUrl(
  config: ServerConfig | null | undefined,
  fallback = "http://127.0.0.1:3773",
): string {
  const directEndpoints = config?.directEndpoints ?? [];
  const preferred =
    directEndpoints.find((endpoint) => !isLoopbackUrl(endpoint.httpBaseUrl)) ?? directEndpoints[0];
  return preferred ? preferred.httpBaseUrl : fallback;
}

export function modelSelectionKey(selection: ModelSelection | null | undefined): string {
  if (!selection) return "";
  return `${selection.instanceId}::${selection.model}`;
}

export function buildRoomModelOptions(
  providers: ReadonlyArray<ServerProvider>,
): ReadonlyArray<RoomModelOption> {
  const options: Array<RoomModelOption> = [];
  for (const provider of providers) {
    if (!provider.enabled) continue;
    const providerLabel = provider.displayName ?? provider.driver;
    for (const model of provider.models) {
      if (model.isLegacy) continue;
      const value = `${provider.instanceId}::${model.slug}`;
      options.push({
        value,
        label: `${providerLabel}: ${model.name}`,
        selection: {
          instanceId: ProviderInstanceId.make(provider.instanceId),
          model: model.slug,
        },
      });
    }
  }
  return options;
}

export function parseSafetyFuseInput(raw: string): number | null {
  const trimmed = raw.trim();
  if (!/^\d+$/.test(trimmed)) return null;
  const parsed = Number.parseInt(trimmed, 10);
  if (!Number.isInteger(parsed) || parsed < 1 || parsed > MAX_GROUP_ROOM_AGENT_TURNS) {
    return null;
  }
  return parsed;
}

export function sortGroupRooms<T extends { readonly room: GroupRoomSummary }>(
  entries: ReadonlyArray<T>,
): ReadonlyArray<T> {
  return [...entries].sort((left, right) => {
    const leftTime = Date.parse(left.room.updatedAt);
    const rightTime = Date.parse(right.room.updatedAt);
    if (Number.isFinite(leftTime) && Number.isFinite(rightTime) && leftTime !== rightTime) {
      return rightTime - leftTime;
    }
    return left.room.id.localeCompare(right.room.id);
  });
}

export function formatGroupRoomPreview(room: GroupRoomSummary): string {
  return room.lastMessagePreview
    ? `${room.lastMessageSender ?? ""}: ${room.lastMessagePreview}`
    : `@${room.localAgentHandle}`;
}

export function activeMentionQuery(text: string): ActiveRoomMention | null {
  const match = /(?:^|[\s([{"'])@([a-zA-Z0-9_-]*)$/.exec(text);
  if (!match) return null;
  const query = match[1] ?? "";
  const start = text.length - query.length - 1;
  return { start, query: query.toLowerCase() };
}

export function buildMentionCandidates(
  agents: ReadonlyArray<GroupRoomAgent>,
  allLabel: string,
): ReadonlyArray<RoomMentionCandidate> {
  const candidates: Array<RoomMentionCandidate> = agents.map((agent) => ({
    handle: agent.handle,
    label: agent.ownerDisplayName,
  }));
  if (agents.length > 1) {
    candidates.push({ handle: "all", label: allLabel, isAll: true });
  }
  return candidates;
}

export function filterMentionCandidates(
  candidates: ReadonlyArray<RoomMentionCandidate>,
  query: string,
): ReadonlyArray<RoomMentionCandidate> {
  const normalized = query.toLowerCase();
  return candidates.filter((candidate) => candidate.handle.toLowerCase().startsWith(normalized));
}

export function applyMentionSelection(
  draft: string,
  handle: string,
  activeMention: ActiveRoomMention | null,
): string {
  if (activeMention) {
    return `${draft.slice(0, activeMention.start)}@${handle} `;
  }
  const spacer = draft.length === 0 || /\s$/.test(draft) ? "" : " ";
  return `${draft}${spacer}@${handle} `;
}

export function normalizeGroupRoomDraftForSend(value: string): string {
  return value.replace(/\s+$/, "");
}

const LIVE_MENTION_SPLIT = /(@[a-zA-Z0-9][a-zA-Z0-9_-]{0,31})(?![a-zA-Z0-9_/@-])/g;

export function splitLiveMentions(text: string): ReadonlyArray<LiveMentionSegment> {
  const parts = text.split(LIVE_MENTION_SPLIT);
  let partOffset = 0;
  const result: Array<LiveMentionSegment> = [];
  for (const part of parts) {
    if (part.length === 0) continue;
    const prevChar = partOffset > 0 ? (text[partOffset - 1] ?? "") : "";
    partOffset += part.length;
    const isMention = part.startsWith("@") && (prevChar === "" || /[\s([{"':;,!?]/.test(prevChar));
    result.push({ text: part, isMention });
  }
  return result;
}

export function createGroupRoomsEnvironmentAtoms<R, E>(
  runtime: Atom.AtomRuntime<EnvironmentRegistry | R, E>,
) {
  const indexedEvents = createEnvironmentRpcSubscriptionAtomFamily(runtime, {
    label: "environment-data:group-rooms:events:indexed",
    tag: WS_METHODS.subscribeRoomEvents,
    transform: (stream) =>
      stream.pipe(
        Stream.mapAccum(
          () => 0,
          (seq, event) => {
            const nextSeq = seq + 1;
            return [nextSeq, [{ seq: nextSeq, event }]] as const;
          },
        ),
        Stream.rechunk(1),
      ),
  });

  const events = createEnvironmentRpcSubscriptionAtomFamily(runtime, {
    label: "environment-data:group-rooms:events",
    tag: WS_METHODS.subscribeRoomEvents,
    transform: (stream) => stream.pipe(Stream.rechunk(1)),
  });

  const list = createEnvironmentRpcQueryAtomFamily(runtime, {
    label: "environment-data:group-rooms:list",
    tag: WS_METHODS.roomsList,
    idleTtlMs: 0,
    staleTimeMs: 60_000,
    refreshTrigger: ({ environmentId }) => {
      const source = indexedEvents({ environmentId, input: {} });
      return Atom.make((get) => {
        const res = get(source);
        return res._tag === "Success" ? res.value.seq : 0;
      });
    },
  });

  const detail = createEnvironmentRpcQueryAtomFamily(runtime, {
    label: "environment-data:group-rooms:detail",
    tag: WS_METHODS.roomsGet,
    idleTtlMs: 0,
    staleTimeMs: 60_000,
    refreshTrigger: ({ environmentId, input }) => {
      const source = indexedEvents({ environmentId, input: {} });
      let lastMatchingSeq = 0;
      return Atom.make((get) => {
        const res = get(source);
        if (
          res._tag === "Success" &&
          (res.value.event.roomId === null || res.value.event.roomId === input.roomId)
        ) {
          lastMatchingSeq = res.value.seq;
        }
        return lastMatchingSeq;
      });
    },
  });

  const listAcross = Atom.family((environmentIdsKey: string) => {
    const sources = (JSON.parse(environmentIdsKey) as ReadonlyArray<EnvironmentId>).map(
      (environmentId) => ({
        environmentId,
        atom: list({ environmentId, input: {} }),
      }),
    );
    return Atom.make((get) =>
      sources.map(({ environmentId, atom }) => ({
        environmentId,
        result: get(atom),
      })),
    ).pipe(Atom.withLabel(`environment-data:group-rooms:list-across:${environmentIdsKey}`));
  });

  return {
    list,
    listAcross,
    detail,
    events,
    create: createEnvironmentRpcCommand(runtime, {
      label: "environment-data:group-rooms:create",
      tag: WS_METHODS.roomsCreate,
    }),
    createInvite: createEnvironmentRpcCommand(runtime, {
      label: "environment-data:group-rooms:create-invite",
      tag: WS_METHODS.roomsCreateInvite,
    }),
    revokeMember: createEnvironmentRpcCommand(runtime, {
      label: "environment-data:group-rooms:revoke-member",
      tag: WS_METHODS.roomsRevokeMember,
    }),
    join: createEnvironmentRpcCommand(runtime, {
      label: "environment-data:group-rooms:join",
      tag: WS_METHODS.roomsJoin,
    }),
    sendMessage: createEnvironmentRpcCommand(runtime, {
      label: "environment-data:group-rooms:send-message",
      tag: WS_METHODS.roomsSendMessage,
    }),
    stopAll: createEnvironmentRpcCommand(runtime, {
      label: "environment-data:group-rooms:stop-all",
      tag: WS_METHODS.roomsStopAll,
    }),
    continueChain: createEnvironmentRpcCommand(runtime, {
      label: "environment-data:group-rooms:continue-chain",
      tag: WS_METHODS.roomsContinueChain,
    }),
    updatePolicy: createEnvironmentRpcCommand(runtime, {
      label: "environment-data:group-rooms:update-policy",
      tag: WS_METHODS.roomsUpdatePolicy,
    }),
    updateLocalAgent: createEnvironmentRpcCommand(runtime, {
      label: "environment-data:group-rooms:update-local-agent",
      tag: WS_METHODS.roomsUpdateLocalAgent,
    }),
    leave: createEnvironmentRpcCommand(runtime, {
      label: "environment-data:group-rooms:leave",
      tag: WS_METHODS.roomsLeave,
    }),
  };
}
