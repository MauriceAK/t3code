import { describe, expect, it } from "@effect/vitest";
import {
  DEFAULT_GROUP_ROOM_POLICY,
  GroupRoomAgentId,
  GroupRoomMemberId,
  GroupRoomMessageId,
  type GroupRoomAgent,
  type GroupRoomMember,
  type GroupRoomMessage,
} from "@t3tools/contracts";

import {
  buildRoomAgentPrompt,
  extractMentionHandles,
  normalizeAgentHandle,
  routeRoomMessage,
} from "./roomRouter.ts";

const mauriceMemberId = GroupRoomMemberId.make("member-maurice");
const alexMemberId = GroupRoomMemberId.make("member-alex");

const mauriceAgent: GroupRoomAgent = {
  id: GroupRoomAgentId.make("agent-maurice"),
  handle: "maurice-agent",
  displayName: "Maurice's Agent",
  ownerMemberId: mauriceMemberId,
  ownerDisplayName: "Maurice",
  status: "idle",
  modelLabel: "claude-sonnet",
  lastError: null,
  online: true,
};

const alexAgent: GroupRoomAgent = {
  id: GroupRoomAgentId.make("agent-alex"),
  handle: "alex-agent",
  displayName: "Alex's Agent",
  ownerMemberId: alexMemberId,
  ownerDisplayName: "Alex",
  status: "idle",
  modelLabel: "codex",
  lastError: null,
  online: true,
};

const agents = [mauriceAgent, alexAgent] as const;

describe("roomRouter", () => {
  it("normalizes handles and rejects invalid or reserved ones", () => {
    expect(normalizeAgentHandle("  @Maurice-Agent ")).toBe("maurice-agent");
    expect(normalizeAgentHandle("alex_2")).toBe("alex_2");
    expect(normalizeAgentHandle("@all")).toBeNull();
    expect(normalizeAgentHandle("bad handle")).toBeNull();
    expect(normalizeAgentHandle("")).toBeNull();
  });

  it("ignores mentions in code blocks, inline code, blockquotes, emails, and scoped npm packages", () => {
    const text = [
      "Hey @maurice-agent check `@alex-agent` and test@alex-agent.dev and @alex-agent/pkg.",
      "> @alex-agent quoted line should not trigger",
      "```ts",
      "// @alex-agent inside fenced code",
      "```",
      "Real ping: (@alex-agent)!",
    ].join("\n");
    expect(extractMentionHandles(text)).toEqual(["maurice-agent", "alex-agent"]);

    expect(extractMentionHandles("> @alex-agent quoted only\nlooks good to me")).toEqual([]);
    // CommonMark lazy blockquote continuation lines must also be ignored until a blank line.
    expect(
      extractMentionHandles(
        "> quoted start\nlazy continuation @alex-agent\n\nlive mention @maurice-agent",
      ),
    ).toEqual(["maurice-agent"]);

    // CommonMark: a line immediately after a quoted heading is NOT inside the blockquote,
    // and tilde-fenced code blocks must suppress mentions just like backtick fences.
    expect(extractMentionHandles("> # Quoted Heading\n@alex-agent please review")).toEqual([
      "alex-agent",
    ]);
    expect(
      extractMentionHandles("~~~\n@alex-agent inside tilde fence\n~~~\n@maurice-agent"),
    ).toEqual(["maurice-agent"]);
    // CRLF tilde fence and unclosed fence inside a blockquote container.
    expect(
      extractMentionHandles("~~~\r\n@alex-agent inside crlf tilde fence\r\n~~~\r\n@maurice-agent"),
    ).toEqual(["maurice-agent"]);
    expect(
      extractMentionHandles("> ```\n> code inside quote @maurice-agent\n@alex-agent outside quote"),
    ).toEqual(["alex-agent"]);
    // Double-backtick code spans, multiline code spans, and 4-space-indented code blocks.
    expect(extractMentionHandles("Check `` @alex-agent `` in code")).toEqual([]);
    expect(extractMentionHandles("Check `line1\n@alex-agent\nline3` in multiline span")).toEqual(
      [],
    );
    expect(extractMentionHandles("Intro:\n\n    @alex-agent\n\nLive @maurice-agent")).toEqual([
      "maurice-agent",
    ]);
    // Leading 4-space indented code block at start of message or immediately after an ATX heading.
    expect(extractMentionHandles("    @alex-agent")).toEqual([]);
    expect(extractMentionHandles("# Example\n    @alex-agent\n\n@maurice-agent")).toEqual([
      "maurice-agent",
    ]);
  });

  it("does not trigger any agent or mutate chain state on human-to-human messages without mentions", () => {
    const decision = routeRoomMessage({
      senderType: "human",
      text: "hey alex wanna grab lunch after this PR?",
      agents,
      policy: DEFAULT_GROUP_ROOM_POLICY,
      chainId: "chain-old",
      consecutiveAgentTurns: 7,
      runningAgentIdsInChain: new Set(),
      nextChainId: () => "chain-new",
    });

    expect(decision.targetAgents).toEqual([]);
    expect(decision.createsNewChain).toBe(false);
    expect(decision.updatesChainState).toBe(false);
    expect(decision.pausedByFuse).toBe(false);
  });

  it("dispatches both agents in parallel on human multi-mention or @all", () => {
    let seq = 0;
    const multi = routeRoomMessage({
      senderType: "human",
      text: "@maurice-agent @alex-agent compare your branches",
      agents,
      policy: DEFAULT_GROUP_ROOM_POLICY,
      chainId: null,
      consecutiveAgentTurns: 0,
      runningAgentIdsInChain: new Set(),
      nextChainId: () => `chain-${++seq}`,
    });
    expect(multi.targetAgents.map((a) => a.handle)).toEqual(["maurice-agent", "alex-agent"]);
    expect(multi.createsNewChain).toBe(true);
    expect(multi.chainId).toBe("chain-1");
    expect(multi.hopCount).toBe(0);

    const all = routeRoomMessage({
      senderType: "human",
      text: "@all status check",
      agents,
      policy: DEFAULT_GROUP_ROOM_POLICY,
      chainId: null,
      consecutiveAgentTurns: 0,
      runningAgentIdsInChain: new Set(),
      nextChainId: () => `chain-${++seq}`,
    });
    expect(all.targetAgents.map((a) => a.handle)).toEqual(["maurice-agent", "alex-agent"]);
  });

  it("ends turns naturally without erasing chain pause state when an agent replies without mentioning another agent", () => {
    const decision = routeRoomMessage({
      senderType: "agent",
      senderAgentId: mauriceAgent.id,
      text: "Done! I fixed the middleware and all tests pass.",
      agents,
      policy: DEFAULT_GROUP_ROOM_POLICY,
      chainId: "chain-1",
      consecutiveAgentTurns: 1,
      runningAgentIdsInChain: new Set(),
      nextChainId: () => "chain-2",
    });

    expect(decision.targetAgents).toEqual([]);
    expect(decision.updatesChainState).toBe(false);
    expect(decision.pausedByFuse).toBe(false);
  });

  it("ignores agent self-mentions and @all from agents", () => {
    const decision = routeRoomMessage({
      senderType: "agent",
      senderAgentId: mauriceAgent.id,
      text: "@maurice-agent @all wrapping up my task.",
      agents,
      policy: DEFAULT_GROUP_ROOM_POLICY,
      chainId: "chain-1",
      consecutiveAgentTurns: 0,
      runningAgentIdsInChain: new Set(),
      nextChainId: () => "chain-2",
    });

    expect(decision.targetAgents).toEqual([]);
    expect(decision.updatesChainState).toBe(false);
  });

  it("allows natural @peer handoff and halts an adversarial infinite ping-pong at the safety fuse", () => {
    const policy = { allowAgentToAgent: true, maxConsecutiveAgentTurns: 3 };
    let chainId: string | null = "chain-loop";
    let consecutiveAgentTurns = 0;
    let speaker: GroupRoomAgent = mauriceAgent;
    const dispatched: Array<string> = [];
    let pausedNotice: string | null = null;

    for (let step = 0; step < 10; step++) {
      const peer = speaker.id === mauriceAgent.id ? alexAgent : mauriceAgent;
      const decision = routeRoomMessage({
        senderType: "agent",
        senderAgentId: speaker.id,
        text: `@${peer.handle} ping #${step + 1}`,
        agents,
        policy,
        chainId,
        consecutiveAgentTurns,
        runningAgentIdsInChain: new Set(),
        nextChainId: () => "chain-fallback",
      });
      chainId = decision.chainId;
      consecutiveAgentTurns = decision.consecutiveAgentTurns;
      if (decision.pausedByFuse) {
        pausedNotice = decision.systemNotice;
        expect(decision.pausedPendingTargets).toEqual([peer.handle]);
        break;
      }
      expect(decision.targetAgents).toHaveLength(1);
      dispatched.push(decision.targetAgents[0]!.handle);
      speaker = decision.targetAgents[0]!;
    }

    expect(dispatched).toEqual(["alex-agent", "maurice-agent", "alex-agent"]);
    expect(pausedNotice).toContain("Safety fuse paused after 3");
  });

  it("blocks agent-to-agent dispatch when allowAgentToAgent is false", () => {
    const decision = routeRoomMessage({
      senderType: "agent",
      senderAgentId: mauriceAgent.id,
      text: "@alex-agent please take a look",
      agents,
      policy: { allowAgentToAgent: false, maxConsecutiveAgentTurns: 10 },
      chainId: "chain-1",
      consecutiveAgentTurns: 0,
      runningAgentIdsInChain: new Set(),
      nextChainId: () => "chain-2",
    });

    expect(decision.targetAgents).toEqual([]);
    expect(decision.pausedByFuse).toBe(false);
  });

  it("skips dispatching an agent already running in the same chain", () => {
    const decision = routeRoomMessage({
      senderType: "agent",
      senderAgentId: mauriceAgent.id,
      text: "@alex-agent check this too",
      agents,
      policy: DEFAULT_GROUP_ROOM_POLICY,
      chainId: "chain-1",
      consecutiveAgentTurns: 0,
      runningAgentIdsInChain: new Set([alexAgent.id]),
      nextChainId: () => "chain-2",
    });

    expect(decision.targetAgents).toEqual([]);
  });

  it("builds a clear room prompt with turn-ending instructions", () => {
    const members: ReadonlyArray<GroupRoomMember> = [
      {
        id: mauriceMemberId,
        role: "host",
        displayName: "Maurice",
        joinedAt: "2026-12-22T00:00:00.000Z",
        online: true,
      },
      {
        id: alexMemberId,
        role: "member",
        displayName: "Alex",
        joinedAt: "2026-12-22T00:01:00.000Z",
        online: true,
      },
    ];
    const messages: ReadonlyArray<GroupRoomMessage> = [
      {
        id: GroupRoomMessageId.make("msg-1"),
        seq: 1,
        senderType: "human",
        senderId: mauriceMemberId,
        senderName: "Maurice",
        senderHandle: null,
        text: "@maurice-agent say hi",
        mentions: ["maurice-agent"],
        chainId: "chain-1",
        hopCount: 0,
        createdAt: "2026-12-22T00:02:00.000Z",
      },
    ];

    const prompt = buildRoomAgentPrompt({
      roomTitle: "Weekend Build",
      selfAgent: mauriceAgent,
      members,
      agents,
      newMessages: messages,
      isFirstTurn: true,
    });

    expect(prompt).toContain("@maurice-agent (you)");
    expect(prompt).toContain("@alex-agent (Alex's agent)");
    expect(prompt).toContain("WITHOUT @mentioning any agent");
    expect(prompt).toContain("[Maurice]: @maurice-agent say hi");
  });
});
