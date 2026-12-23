import {
  tokenizeGroupRoomMessage,
  type GroupRoomAgent,
  type GroupRoomAgentId,
  type GroupRoomMember,
  type GroupRoomMessage,
  type GroupRoomPolicy,
} from "@t3tools/contracts";

const HANDLE_PATTERN = /^[a-z0-9][a-z0-9_-]{0,31}$/;
// Require whitespace or opening punctuation before `@`, and forbid `/` after so emails and
// scoped packages like `@t3tools/contracts` never wake an agent.
const MENTION_PATTERN = /(?:^|[\s([{"':;,!?])@([a-zA-Z0-9][a-zA-Z0-9_-]{0,31})(?![a-zA-Z0-9_/@-])/g;

export function normalizeAgentHandle(raw: string): string | null {
  const cleaned = raw.trim().replace(/^@+/, "").toLowerCase();
  return HANDLE_PATTERN.test(cleaned) && cleaned !== "all" ? cleaned : null;
}

export function extractMentionHandles(text: string): ReadonlyArray<string> {
  const liveText = tokenizeGroupRoomMessage(text)
    .filter((segment) => segment.kind === "text")
    .map((segment) => segment.text)
    .join(" ");
  const seen = new Set<string>();
  const handles: Array<string> = [];
  for (const match of liveText.matchAll(MENTION_PATTERN)) {
    const rawHandle = match[1]?.toLowerCase();
    if (!rawHandle || seen.has(rawHandle)) continue;
    seen.add(rawHandle);
    handles.push(rawHandle);
  }
  return handles;
}

export interface RoomRouteInput {
  readonly senderType: "human" | "agent";
  readonly senderAgentId?: GroupRoomAgentId | null;
  readonly text: string;
  readonly agents: ReadonlyArray<GroupRoomAgent>;
  readonly policy: GroupRoomPolicy;
  readonly chainId: string | null;
  readonly consecutiveAgentTurns: number;
  readonly runningAgentIdsInChain: ReadonlySet<GroupRoomAgentId>;
  readonly nextChainId: () => string;
}

export interface RoomRouteDecision {
  readonly mentions: ReadonlyArray<string>;
  readonly createsNewChain: boolean;
  readonly updatesChainState: boolean;
  readonly chainId: string | null;
  readonly consecutiveAgentTurns: number;
  readonly targetAgents: ReadonlyArray<GroupRoomAgent>;
  readonly hopCount: number;
  readonly pausedByFuse: boolean;
  readonly pausedPendingTargets: ReadonlyArray<string>;
  readonly pausedPendingTargetIds: ReadonlyArray<GroupRoomAgentId>;
  readonly systemNotice: string | null;
}

export function routeRoomMessage(input: RoomRouteInput): RoomRouteDecision {
  const mentions = extractMentionHandles(input.text);
  const byHandle = new Map<string, GroupRoomAgent>();
  for (const agent of input.agents) {
    byHandle.set(agent.handle.toLowerCase(), agent);
  }

  if (input.senderType === "human") {
    const targetAgents: Array<GroupRoomAgent> = [];
    const seenIds = new Set<GroupRoomAgentId>();
    const addAgent = (agent: GroupRoomAgent) => {
      if (seenIds.has(agent.id)) return;
      seenIds.add(agent.id);
      targetAgents.push(agent);
    };

    for (const handle of mentions) {
      if (handle === "all") {
        for (const agent of input.agents) addAgent(agent);
        continue;
      }
      const matched = byHandle.get(handle);
      if (matched) addAgent(matched);
    }

    // Ordinary human chat without agent mentions stays completely independent of any active chain/fuse.
    if (targetAgents.length === 0) {
      return {
        mentions,
        createsNewChain: false,
        updatesChainState: false,
        chainId: null,
        consecutiveAgentTurns: 0,
        targetAgents: [],
        hopCount: 0,
        pausedByFuse: false,
        pausedPendingTargets: [],
        pausedPendingTargetIds: [],
        systemNotice: null,
      };
    }

    return {
      mentions,
      createsNewChain: true,
      updatesChainState: true,
      chainId: input.nextChainId(),
      consecutiveAgentTurns: 0,
      targetAgents,
      hopCount: 0,
      pausedByFuse: false,
      pausedPendingTargets: [],
      pausedPendingTargetIds: [],
      systemNotice: null,
    };
  }

  // Agent-authored message: ignore self-mentions and `@all` so agents must address a peer explicitly.
  const candidateTargets: Array<GroupRoomAgent> = [];
  const seenIds = new Set<GroupRoomAgentId>();
  for (const handle of mentions) {
    if (handle === "all") continue;
    const matched = byHandle.get(handle);
    if (!matched) continue;
    if (input.senderAgentId && matched.id === input.senderAgentId) continue;
    if (seenIds.has(matched.id)) continue;
    seenIds.add(matched.id);
    candidateTargets.push(matched);
  }

  // Natural turn completion with no peer mentions leaves chain pause/budget state untouched.
  if (candidateTargets.length === 0 || !input.policy.allowAgentToAgent) {
    return {
      mentions,
      createsNewChain: false,
      updatesChainState: false,
      chainId: input.chainId,
      consecutiveAgentTurns: input.consecutiveAgentTurns,
      targetAgents: [],
      hopCount: input.consecutiveAgentTurns,
      pausedByFuse: false,
      pausedPendingTargets: [],
      pausedPendingTargetIds: [],
      systemNotice: null,
    };
  }

  const eligibleTargets = candidateTargets.filter(
    (agent) => !input.runningAgentIdsInChain.has(agent.id),
  );
  if (eligibleTargets.length === 0) {
    return {
      mentions,
      createsNewChain: false,
      updatesChainState: false,
      chainId: input.chainId,
      consecutiveAgentTurns: input.consecutiveAgentTurns,
      targetAgents: [],
      hopCount: input.consecutiveAgentTurns,
      pausedByFuse: false,
      pausedPendingTargets: [],
      pausedPendingTargetIds: [],
      systemNotice: null,
    };
  }

  const maxTurns = input.policy.maxConsecutiveAgentTurns;
  if (input.consecutiveAgentTurns >= maxTurns) {
    return {
      mentions,
      createsNewChain: false,
      updatesChainState: true,
      chainId: input.chainId,
      consecutiveAgentTurns: input.consecutiveAgentTurns,
      targetAgents: [],
      hopCount: input.consecutiveAgentTurns,
      pausedByFuse: true,
      pausedPendingTargets: eligibleTargets.map((agent) => agent.handle),
      pausedPendingTargetIds: eligibleTargets.map((agent) => agent.id),
      systemNotice: `Safety fuse paused after ${maxTurns} consecutive agent-to-agent turns (pending: ${eligibleTargets.map((agent) => `@${agent.handle}`).join(", ")}). Click Continue or @mention an agent to resume.`,
    };
  }

  const remainingBudget = Math.max(0, maxTurns - input.consecutiveAgentTurns);
  const allowedTargets = eligibleTargets.slice(0, remainingBudget);
  const deferredTargets = eligibleTargets.slice(remainingBudget);
  const nextConsecutiveTurns = input.consecutiveAgentTurns + allowedTargets.length;
  const pausedByFuse = deferredTargets.length > 0;

  return {
    mentions,
    createsNewChain: false,
    updatesChainState: true,
    chainId: input.chainId ?? input.nextChainId(),
    consecutiveAgentTurns: nextConsecutiveTurns,
    targetAgents: allowedTargets,
    hopCount: nextConsecutiveTurns,
    pausedByFuse,
    pausedPendingTargets: deferredTargets.map((agent) => agent.handle),
    pausedPendingTargetIds: deferredTargets.map((agent) => agent.id),
    systemNotice: pausedByFuse
      ? `Safety fuse reached (${maxTurns} consecutive agent-to-agent turns). Click Continue to also dispatch ${deferredTargets.map((agent) => `@${agent.handle}`).join(", ")}.`
      : null,
  };
}

export function buildRoomAgentPrompt(input: {
  readonly roomTitle: string;
  readonly selfAgent: GroupRoomAgent;
  readonly members: ReadonlyArray<GroupRoomMember>;
  readonly agents: ReadonlyArray<GroupRoomAgent>;
  readonly newMessages: ReadonlyArray<GroupRoomMessage>;
  readonly isFirstTurn: boolean;
  readonly omittedMessageCount?: number;
}): string {
  const humanRoster = input.members.map((member) => member.displayName).join(", ");
  const agentRoster = input.agents
    .map((agent) => {
      const marker =
        agent.id === input.selfAgent.id ? " (you)" : ` (${agent.ownerDisplayName}'s agent)`;
      return `@${agent.handle}${marker}`;
    })
    .join(", ");

  const transcriptBody = input.newMessages
    .filter((message) => message.senderType !== "system")
    .map((message) => {
      const tag =
        message.senderType === "agent" && message.senderHandle
          ? `${message.senderName} (@${message.senderHandle})`
          : message.senderName;
      return `[${tag}]: ${message.text}`;
    })
    .join("\n\n");
  const transcript =
    input.omittedMessageCount && input.omittedMessageCount > 0
      ? `[${input.omittedMessageCount} earlier ${input.omittedMessageCount === 1 ? "message" : "messages"} omitted to fit room prompt size limit]\n\n${transcriptBody}`
      : transcriptBody;

  const headerLines = input.isFirstTurn
    ? [
        `You are @${input.selfAgent.handle}, ${input.selfAgent.ownerDisplayName}'s T3 Code agent in the shared group chat "${input.roomTitle}".`,
        `Humans in this room: ${humanRoster || input.selfAgent.ownerDisplayName}.`,
        `Agents in this room: ${agentRoster}.`,
        "Group chat rules:",
        "- Reply concisely and naturally as a collaborator in this room.",
        "- To end your turn when you're done or waiting for a human, reply normally WITHOUT @mentioning any agent.",
        "- Only include another agent's @handle when you genuinely need them to act or respond to you. Never @mention another agent just to say thanks, acknowledge, or wrap up.",
        "- Never @mention yourself.",
      ]
    : [
        `[Group chat "${input.roomTitle}" update for @${input.selfAgent.handle} | Agents: ${agentRoster}]`,
        "(Reply normally without @mentioning any agent when done; only @mention a peer agent if you need them to act or answer.)",
      ];

  return `${headerLines.join("\n")}\n\nNew room messages:\n${transcript}`;
}
