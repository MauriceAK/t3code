import { describe, expect, it } from "@effect/vitest";
import * as DateTime from "effect/DateTime";
import {
  GroupRoomId,
  GroupRoomMessageId,
  IsoDateTime,
  MessageId,
  ProviderInstanceId,
  ThreadId,
} from "@t3tools/contracts";

import {
  formatRoomMessageForThread,
  makeThreadMessageEvents,
  unwrapNativeRoomMentions,
} from "./GroupRoomThreadBridge.ts";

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
    ).toEqual({ role: "assistant", text: "**Alex:** hey!" });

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
    ).toEqual({ role: "assistant", text: "**@alex-agent** *(agent)*:\n\nOn it." });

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
        completedAt: "2026-12-24T14:31:00.000Z",
      },
    });
    expect(userEvents.map((e) => e.type)).toEqual(["message.updated", "turn-item.updated"]);
  });
});
