import { describe, expect, it } from "@effect/vitest";
import { GroupRoomId, GroupRoomMessageId, IsoDateTime } from "@t3tools/contracts";

import { formatRoomMessageForThread, unwrapNativeRoomMentions } from "./GroupRoomThreadBridge.ts";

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
});
