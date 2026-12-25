import { describe, expect, it } from "@effect/vitest";
import * as DateTime from "effect/DateTime";
import {
  GroupRoomId,
  GroupRoomMessageId,
  IsoDateTime,
  MessageId,
  ProviderInstanceId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts";

import {
  formatAgentHeaderPill,
  formatRoomMessageForThread,
  highlightRoomMentions,
  makeLiveProgressEvents,
  makeThreadMessageEvents,
  unwrapNativeRoomMentions,
} from "./GroupRoomThreadBridge.ts";
import { resolveModelSelectionFromProviders } from "./roomModelResolver.ts";

describe("GroupRoomThreadBridge helpers", () => {
  it("unwraps native iOS/web composer file-link chips back to @handles", () => {
    expect(
      unwrapNativeRoomMentions(
        "hey [@alex-agent](Alex%20%C2%B7%20online/@alex-agent) and [@all](All%20room%20agents/@all) check [docs](https://example.com)",
      ),
    ).toBe("hey @alex-agent and @all check [docs](https://example.com)");
  });

  it("formats local human, peer human, agent, and system messages for the mirrored thread", () => {
    const base = {
      id: GroupRoomMessageId.make("m1"),
      roomId: GroupRoomId.make("r1"),
      seq: 1,
      senderHandle: null,
      senderAgentId: null,
      mentions: [],
      chainId: null,
      hopCount: 0,
      createdAt: IsoDateTime.make("2026-12-23T10:00:00.000Z"),
    };

    expect(
      formatRoomMessageForThread(
        { ...base, senderType: "human", senderId: "me", senderName: "Maurice", text: "yo" },
        "me",
      ),
    ).toEqual({ role: "user", text: "yo" });

    expect(
      formatRoomMessageForThread(
        { ...base, senderType: "human", senderId: "friend", senderName: "Alex", text: "hey!" },
        "me",
      ),
    ).toEqual({
      role: "user",
      text: "hey!",
      guestContext: {
        version: 1,
        guest: {
          guestMessageId: "m1",
          name: "Alex",
          text: "hey!",
        },
        records: [],
      },
    });

    expect(
      formatRoomMessageForThread(
        {
          ...base,
          senderType: "agent",
          senderId: "agent-2",
          senderName: "alex-agent",
          senderHandle: "alex-agent",
          text: "On it.",
        },
        "me",
      ),
    ).toEqual({
      role: "assistant",
      text: `${formatAgentHeaderPill("@alex-agent")}\n\nOn it.`,
    });

    expect(
      formatRoomMessageForThread(
        {
          ...base,
          senderType: "system",
          senderId: "system",
          senderName: "System",
          text: "Alex joined.",
        },
        "me",
      ),
    ).toEqual({ role: "assistant", text: "*Alex joined.*" });
  });

  it("emits a completed run.updated event for incoming room messages so native unread indicators light up", () => {
    const modelSelection = {
      instanceId: ProviderInstanceId.make("codex"),
      model: "default",
    };
    const events = makeThreadMessageEvents({
      eventPrefix: "room-mirror",
      threadId: ThreadId.make("room-thread-1"),
      messageId: MessageId.make("room-mirror:r1:5"),
      ordinal: 5,
      role: "assistant",
      text: "**@daud-agent** *(agent)*:\n\nReady to roll.",
      createdAt: "2026-12-24T14:30:00.000Z",
      completedRun: {
        ordinal: 3,
        modelSelection,
        completedAt: "2026-12-24T14:30:05.000Z",
      },
    });

    expect(events.map((e) => e.type)).toEqual([
      "message.updated",
      "turn-item.updated",
      "run.updated",
    ]);
    const runEv = events[2];
    expect(runEv?.type).toBe("run.updated");
    if (runEv?.type === "run.updated") {
      expect(runEv.payload.status).toBe("completed");
      expect(runEv.payload.ordinal).toBe(3);
      expect(runEv.payload.completedAt).not.toBeNull();
      expect(DateTime.toEpochMillis(runEv.payload.completedAt!)).toBe(
        Date.parse("2026-12-24T14:30:05.000Z"),
      );
    }

    const userEvents = makeThreadMessageEvents({
      eventPrefix: "room-mirror",
      threadId: ThreadId.make("room-thread-1"),
      messageId: MessageId.make("room-mirror:r1:6"),
      ordinal: 6,
      role: "user",
      text: "nice!",
      createdAt: "2026-12-24T14:31:00.000Z",
      completedRun: {
        ordinal: 4,
        modelSelection,
        completedAt: null,
        occurredAt: "2026-12-24T14:31:00.000Z",
      },
    });
    expect(userEvents.map((e) => e.type)).toEqual([
      "message.updated",
      "turn-item.updated",
      "run.updated",
    ]);
    const userRunEv = userEvents[2];
    expect(userRunEv?.type).toBe("run.updated");
    if (userRunEv?.type === "run.updated") {
      expect(userRunEv.payload.status).toBe("completed");
      expect(userRunEv.payload.completedAt).toBeNull();
    }
  });

  it("emits paired running run.updated and streaming reasoning turn-item events for live agent progress", () => {
    const startedAt = DateTime.makeUnsafe("2026-12-24T15:00:00.000Z");
    const updatedAt = DateTime.makeUnsafe("2026-12-24T15:00:04.000Z");
    const modelSelection = {
      instanceId: ProviderInstanceId.make("codex"),
      model: "default",
    };

    const liveEvents = makeLiveProgressEvents({
      roomId: GroupRoomId.make("r1"),
      dispatchId: "rdisp-1",
      eventNonce: "abc12345",
      tick: 2,
      threadId: ThreadId.make("room-thread-1"),
      ordinal: 10,
      runOrdinal: 7,
      modelSelection,
      title: "@daud-agent: Running command...",
      text: "@daud-agent: Running command...",
      status: "running",
      startedAt,
      updatedAt,
    });

    expect(liveEvents.map((e) => e.type)).toEqual(["run.updated", "turn-item.updated"]);
    const runEv = liveEvents[0];
    const itemEv = liveEvents[1];
    expect(runEv?.type).toBe("run.updated");
    expect(itemEv?.type).toBe("turn-item.updated");
    if (runEv?.type === "run.updated" && itemEv?.type === "turn-item.updated") {
      expect(runEv.payload.status).toBe("running");
      expect(runEv.payload.completedAt).toBeNull();
      expect(itemEv.payload.runId).toBe(runEv.payload.id);
      expect(itemEv.payload.status).toBe("running");
      expect(itemEv.payload.type).toBe("reasoning");
      if (itemEv.payload.type === "reasoning") {
        expect(itemEv.payload.streaming).toBe(true);
        expect(itemEv.payload.text).toBe("@daud-agent: Running command...");
      }
    }

    const doneEvents = makeLiveProgressEvents({
      roomId: GroupRoomId.make("r1"),
      dispatchId: "rdisp-1",
      eventNonce: "abc12345",
      tick: 3,
      threadId: ThreadId.make("room-thread-1"),
      ordinal: 10,
      runOrdinal: 7,
      modelSelection,
      title: "@daud-agent: Thought",
      text: "@daud-agent: Running command...",
      status: "completed",
      startedAt,
      updatedAt,
    });
    const doneRun = doneEvents[0];
    expect(doneRun?.type).toBe("run.updated");
    if (doneRun?.type === "run.updated") {
      expect(doneRun.payload.status).toBe("completed");
      expect(doneRun.payload.completedAt).toBeNull();
    }
  });

  it("resolves fuzzy /model queries against ready providers", () => {
    const providers = [
      {
        instanceId: ProviderInstanceId.make("antigravity-local"),
        driver: "acpRegistry",
        displayName: "Antigravity",
        enabled: true,
        installed: true,
        version: null,
        status: "ready",
        auth: { status: "authenticated" },
        checkedAt: IsoDateTime.make("2026-12-24T00:00:00.000Z"),
        models: [
          {
            slug: "gemini-4-neon",
            name: "Gemini 4 Neon",
            shortName: "Neon",
            isCustom: false,
            isDefault: true,
            capabilities: null,
          },
          {
            slug: "gemini-4-helium",
            name: "Gemini 4 Helium",
            isCustom: false,
            capabilities: null,
          },
        ],
        slashCommands: [],
        skills: [],
      },
      {
        instanceId: ProviderInstanceId.make("claudeAgent"),
        driver: "claudeAgent",
        displayName: "Claude",
        enabled: true,
        installed: true,
        version: null,
        status: "ready",
        auth: { status: "authenticated" },
        checkedAt: IsoDateTime.make("2026-12-24T00:00:00.000Z"),
        models: [
          {
            slug: "claude-opus-4-6",
            name: "Claude Opus 4.6",
            isCustom: false,
            capabilities: null,
          },
          {
            slug: "claude-sonnet-4-6",
            name: "Claude Sonnet 4.6",
            isCustom: false,
            capabilities: null,
          },
        ],
        slashCommands: [],
        skills: [],
      },
    ] as const;

    expect(resolveModelSelectionFromProviders(providers as never, "neon")?.selection).toEqual({
      instanceId: "antigravity-local",
      model: "gemini-4-neon",
    });
    expect(resolveModelSelectionFromProviders(providers as never, "opus")?.selection).toEqual({
      instanceId: "claudeAgent",
      model: "claude-opus-4-6",
    });
    expect(
      resolveModelSelectionFromProviders(providers as never, "antigravity")?.selection,
    ).toEqual({
      instanceId: "antigravity-local",
      model: "gemini-4-neon",
    });
    expect(resolveModelSelectionFromProviders(providers as never, "nonexistent-xyz")).toBeNull();
  });

  it("emits native system_notice, html_render dynamic_tool, and live streaming reply events", () => {
    const modelSelection = {
      instanceId: ProviderInstanceId.make("codex"),
      model: "default",
    };

    const noticeEvents = makeThreadMessageEvents({
      eventPrefix: "room-mirror",
      threadId: ThreadId.make("room-thread-1"),
      messageId: MessageId.make("room-mirror:r1:9"),
      ordinal: 9,
      role: "assistant",
      isSystemNotice: true,
      text: "Daud joined with @daud-agent.",
      createdAt: "2026-12-24T15:00:00.000Z",
      completedRun: {
        ordinal: 9,
        modelSelection,
        completedAt: null,
      },
    });
    expect(noticeEvents.map((e) => e.type)).toEqual(["turn-item.updated", "run.updated"]);
    const noticeItem = noticeEvents[0];
    expect(noticeItem?.type).toBe("turn-item.updated");
    if (noticeItem?.type === "turn-item.updated") {
      expect(noticeItem.payload.type).toBe("system_notice");
    }

    const htmlEvents = makeThreadMessageEvents({
      eventPrefix: "room-mirror",
      threadId: ThreadId.make("room-thread-1"),
      messageId: MessageId.make("room-mirror:r1:10"),
      ordinal: 10,
      role: "assistant",
      text: `${formatAgentHeaderPill("@daud-agent")}\n\nHere is the chart.`,
      htmlRenders: [
        {
          attachmentId: "thread-1-abc-html",
          title: "RTP Chart",
          height: 360,
        },
      ],
      createdAt: "2026-12-24T15:01:00.000Z",
      completedRun: {
        ordinal: 10,
        modelSelection,
        completedAt: "2026-12-24T15:01:00.000Z",
      },
    });
    expect(htmlEvents.map((e) => e.type)).toEqual([
      "turn-item.updated",
      "message.updated",
      "turn-item.updated",
      "run.updated",
    ]);
    const toolEv = htmlEvents[0];
    if (toolEv?.type === "turn-item.updated" && toolEv.payload.type === "dynamic_tool") {
      expect(toolEv.payload.toolName).toBe("mcp__t3-code__html_render");
    }

    const streamEvents = makeLiveProgressEvents({
      roomId: GroupRoomId.make("r1"),
      dispatchId: "rdisp-2",
      eventNonce: "xyz",
      tick: 4,
      threadId: ThreadId.make("room-thread-1"),
      ordinal: 11,
      runOrdinal: 11,
      modelSelection,
      title: "@daud-agent: Writing reply...",
      text: "@daud-agent: Writing reply...",
      status: "running",
      startedAt: DateTime.makeUnsafe("2026-12-24T15:02:00.000Z"),
      updatedAt: DateTime.makeUnsafe("2026-12-24T15:02:02.000Z"),
      streamingReply: {
        messageId: MessageId.make("room-live-reply:r1:rdisp-2"),
        turnItemId: TurnItemId.make("room-live-reply-ti:r1:rdisp-2"),
        ordinal: 12,
        text: `${formatAgentHeaderPill("@daud-agent")}\n\nWorking on it...`,
      },
    });
    expect(streamEvents.map((e) => e.type)).toEqual([
      "run.updated",
      "turn-item.updated",
      "message.updated",
      "turn-item.updated",
    ]);
    expect(
      highlightRoomMentions(
        "check @daud-agent and @all please",
        new Set(["daud-agent"]),
        "context-link",
      ),
    ).toBe(
      "check [@daud-agent](t3-context://v1/mention/daud-agent) and [@all](t3-context://v1/mention/all) please",
    );
    expect(highlightRoomMentions("check @daud-agent", new Set(["daud-agent"]), "bold")).toBe(
      "check **@daud-agent**",
    );
  });
});
