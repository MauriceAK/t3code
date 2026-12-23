import { describe, expect, it } from "@effect/vitest";

import {
  activeMentionQuery,
  applyMentionSelection,
  isLoopbackUrl,
  normalizeGroupRoomDraftForSend,
  parseSafetyFuseInput,
  splitLiveMentions,
} from "./groupRooms.ts";

describe("groupRooms client-runtime helpers", () => {
  it("detects loopback URLs accurately", () => {
    expect(isLoopbackUrl("http://127.0.0.1:3773")).toBe(true);
    expect(isLoopbackUrl("http://localhost:3773")).toBe(true);
    expect(isLoopbackUrl("http://[::1]:3773")).toBe(true);
    expect(isLoopbackUrl("https://my-host.ts.net:3773")).toBe(false);
    expect(isLoopbackUrl("not-a-url")).toBe(false);
  });

  it("parses and bounds safety fuse values", () => {
    expect(parseSafetyFuseInput("4")).toBe(4);
    expect(parseSafetyFuseInput(" 1 ")).toBe(1);
    expect(parseSafetyFuseInput("0")).toBeNull();
    expect(parseSafetyFuseInput("-2")).toBeNull();
    expect(parseSafetyFuseInput("999")).toBeNull();
    expect(parseSafetyFuseInput("4abc")).toBeNull();
  });

  it("detects and applies @mention autocomplete queries", () => {
    const query = activeMentionQuery("hey @al");
    expect(query).toEqual({ start: 4, query: "al" });
    expect(applyMentionSelection("hey @al", "alex-agent", query)).toBe("hey @alex-agent ");
    expect(applyMentionSelection("hello", "alex-agent", null)).toBe("hello @alex-agent ");
    expect(activeMentionQuery("email@domain.com")).toBeNull();
  });

  it("preserves leading whitespace when normalizing drafts for send", () => {
    expect(normalizeGroupRoomDraftForSend("    const x = 1;   \n")).toBe("    const x = 1;");
  });

  it("splits live @mentions without false positives on email addresses", () => {
    expect(splitLiveMentions("hi @alex-agent email@foo.com (@maurice)")).toEqual([
      { text: "hi ", isMention: false },
      { text: "@alex-agent", isMention: true },
      { text: " email", isMention: false },
      { text: "@foo", isMention: false },
      { text: ".com (", isMention: false },
      { text: "@maurice", isMention: true },
      { text: ")", isMention: false },
    ]);
  });
});
