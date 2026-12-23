// oxlint-disable-next-line effecttsgo/node-builtin-import -- real TCP test server on port 0 for two-instance SSE integration tests.
import * as NodeHttp from "node:http";
import * as NodeHttpServer from "@effect/platform-node/NodeHttpServer";
import {
  GROUP_ROOM_INVITE_PREFIX,
  type GroupRoomDetail,
  type GroupRoomId,
  GroupRoomError,
  type GroupRoomPolicy,
  ProjectId,
  RunId,
  ThreadId,
} from "@t3tools/contracts";
import { describe, expect, it } from "@effect/vitest";
import * as Context from "effect/Context";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import * as SqlClient from "effect/sql/SqlClient";
import { HttpClient, HttpRouter, HttpServer } from "effect/http";

import { base64UrlDecodeUtf8 } from "../auth/utils.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as GroupRoomAgentRunner from "./GroupRoomAgentRunner.ts";
import * as GroupRoomService from "./GroupRoomService.ts";
import * as GroupRoomHttp from "./http.ts";

interface MockRunnerControls {
  readonly calls: Array<GroupRoomAgentRunner.GroupRoomAgentRunInput>;
  readonly cancelled: Array<GroupRoomAgentRunner.GroupRoomAgentCancelInput>;
}

const makeMockRunner = (
  handler: (
    input: GroupRoomAgentRunner.GroupRoomAgentRunInput,
  ) => Effect.Effect<string, GroupRoomError>,
  options?: { readonly threadPrefix?: string },
) => {
  const controls: MockRunnerControls = {
    calls: [],
    cancelled: [],
  };
  let turnSeq = 0;
  const layer = Layer.succeed(
    GroupRoomAgentRunner.GroupRoomAgentRunner,
    GroupRoomAgentRunner.GroupRoomAgentRunner.of({
      runTurn: (input) =>
        Effect.gen(function* () {
          controls.calls.push(input);
          const threadId =
            input.backingThreadId ??
            ThreadId.make(`${options?.threadPrefix ?? "thread"}-${input.roomId}`);
          const runId = RunId.make(`run-${++turnSeq}`);
          if (input.onTurnStarted) {
            yield* input.onTurnStarted({ threadId, runId });
          }
          const text = yield* handler(input);
          return { text, backingThreadId: threadId };
        }),
      cancelTurn: (input) =>
        Effect.sync(() => {
          controls.cancelled.push(input);
          return true;
        }),
    }),
  );
  return { controls, layer };
};

const waitUntilRoom = (
  service: GroupRoomService.GroupRoomService["Service"],
  roomId: GroupRoomId,
  predicate: (detail: GroupRoomDetail) => boolean,
) =>
  Effect.gen(function* () {
    const initial = yield* service.get({ roomId });
    if (predicate(initial)) return initial;
    const matched = yield* service.events.pipe(
      Stream.filter((event) => event.roomId === roomId || event.roomId === null),
      Stream.mapEffect(() => service.get({ roomId })),
      Stream.filter(predicate),
      Stream.runHead,
    );
    if (matched._tag === "None") {
      return yield* service.get({ roomId });
    }
    return matched.value;
  });

const buildTwoInstances = (options: {
  readonly hostHandler: (
    input: GroupRoomAgentRunner.GroupRoomAgentRunInput,
  ) => Effect.Effect<string, GroupRoomError>;
  readonly friendHandler: (
    input: GroupRoomAgentRunner.GroupRoomAgentRunInput,
  ) => Effect.Effect<string, GroupRoomError>;
  readonly policy?: GroupRoomPolicy;
}) =>
  Effect.gen(function* () {
    const hostRunner = makeMockRunner(options.hostHandler, { threadPrefix: "host-thread" });
    const friendRunner = makeMockRunner(options.friendHandler, { threadPrefix: "friend-thread" });

    const hostRoomLayer = GroupRoomService.layer.pipe(
      Layer.provide(
        Layer.mergeAll(SqlitePersistence.layerMemory, FetchHttpClient.layer, hostRunner.layer),
      ),
    );
    const hostHttpLayer = HttpRouter.serve(GroupRoomHttp.layer, {
      disableListenLog: true,
      disableLogger: true,
    }).pipe(
      Layer.provide(hostRoomLayer),
      Layer.provideMerge(
        NodeHttpServer.layer(NodeHttp.createServer, { host: "127.0.0.1", port: 0 }),
      ),
    );

    const hostServices = yield* Layer.build(Layer.merge(hostRoomLayer, hostHttpLayer));
    const hostService = Context.get(hostServices, GroupRoomService.GroupRoomService);
    const hostServer = Context.get(hostServices, HttpServer.HttpServer);
    const address = hostServer.address;
    if (typeof address === "string" || !("port" in address)) {
      return yield* Effect.die("Expected TCP address for test server");
    }
    const hostUrl = `http://127.0.0.1:${address.port}`;

    const friendRoomLayer = GroupRoomService.layer.pipe(
      Layer.provide(
        Layer.mergeAll(SqlitePersistence.layerMemory, FetchHttpClient.layer, friendRunner.layer),
      ),
    );
    const friendServices = yield* Layer.build(friendRoomLayer);
    const friendService = Context.get(friendServices, GroupRoomService.GroupRoomService);

    const created = yield* hostService.create({
      title: "Weekend Build",
      displayName: "Maurice",
      agentHandle: "maurice-agent",
      projectId: ProjectId.make("proj-host"),
      hostUrl,
      ...(options.policy ? { policy: options.policy } : {}),
    });
    expect(created.canIssueInvite).toBe(true);

    const invite = yield* hostService.createInvite({
      roomId: created.room.id,
      maxUses: 2,
    });

    const joined = yield* friendService.join({
      inviteCode: invite.inviteCode,
      displayName: "Alex",
      agentHandle: "alex-agent",
      projectId: ProjectId.make("proj-friend"),
    });

    yield* waitUntilRoom(
      hostService,
      created.room.id,
      (detail) => detail.agents.length === 2 && detail.agents.every((a) => a.online),
    );
    yield* waitUntilRoom(
      friendService,
      joined.room.id,
      (detail) => detail.room.connectionStatus === "connected",
    );

    return {
      roomId: created.room.id,
      hostUrl,
      inviteCode: invite.inviteCode,
      hostService,
      friendService,
      hostRunner: hostRunner.controls,
      friendRunner: friendRunner.controls,
    };
  });

describe("GroupRoomService two-instance integration", () => {
  it.live("validates hostUrl origins and rejects credentials, paths, or invalid schemes", () =>
    Effect.sync(() => {
      expect(GroupRoomService.validateRoomHostUrl("https://macbook.ts.net/")).toBe(
        "https://macbook.ts.net",
      );
      expect(GroupRoomService.validateRoomHostUrl("http://127.0.0.1:3773")).toBe(
        "http://127.0.0.1:3773",
      );
      expect(GroupRoomService.validateRoomHostUrl("http://user:pass@127.0.0.1:3773")).toBeNull();
      expect(GroupRoomService.validateRoomHostUrl("https://evil.test/foo")).toBeNull();
      expect(GroupRoomService.validateRoomHostUrl("file:///etc/passwd")).toBeNull();
    }),
  );

  it.live(
    "syncs human-to-human messages with zero agent turns and routes @mentions to each owner's T3 instance",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const ctx = yield* buildTwoInstances({
            hostHandler: () => Effect.succeed("Maurice's agent reporting from host machine."),
            friendHandler: () => Effect.succeed("Alex's agent reporting from friend machine."),
          });

          // 1. Plain human-to-human chat + concurrent sends: neither agent wakes up and no seq collision occurs.
          yield* Effect.all(
            [
              ctx.hostService.sendMessage({ roomId: ctx.roomId, text: "hey alex ready to hack?" }),
              ctx.hostService.sendMessage({ roomId: ctx.roomId, text: "concurrent msg 2" }),
              ctx.friendService.sendMessage({ roomId: ctx.roomId, text: "yep lets go" }),
            ],
            { concurrency: "unbounded" },
          );
          yield* waitUntilRoom(
            ctx.friendService,
            ctx.roomId,
            (detail) =>
              detail.messages.some((m) => m.text === "hey alex ready to hack?") &&
              detail.messages.some((m) => m.text === "concurrent msg 2") &&
              detail.messages.some((m) => m.text === "yep lets go"),
          );
          expect(ctx.hostRunner.calls).toHaveLength(0);
          expect(ctx.friendRunner.calls).toHaveLength(0);

          // 2. Friend @mentions Host's agent -> runs ONLY on Host's T3 server.
          yield* ctx.friendService.sendMessage({
            roomId: ctx.roomId,
            text: "@maurice-agent check the server logs",
          });
          yield* waitUntilRoom(ctx.friendService, ctx.roomId, (detail) =>
            detail.messages.some(
              (m) =>
                m.senderType === "agent" &&
                m.senderHandle === "maurice-agent" &&
                m.text.includes("host machine"),
            ),
          );
          expect(ctx.hostRunner.calls).toHaveLength(1);
          expect(ctx.friendRunner.calls).toHaveLength(0);

          // 3. Host @mentions Friend's agent -> runs ONLY on Friend's T3 server.
          yield* ctx.hostService.sendMessage({
            roomId: ctx.roomId,
            text: "@alex-agent check the UI bundle",
          });
          yield* waitUntilRoom(ctx.hostService, ctx.roomId, (detail) =>
            detail.messages.some(
              (m) =>
                m.senderType === "agent" &&
                m.senderHandle === "alex-agent" &&
                m.text.includes("friend machine"),
            ),
          );
          expect(ctx.hostRunner.calls).toHaveLength(1);
          expect(ctx.friendRunner.calls).toHaveLength(1);

          // 4. Host cannot overwrite its own hosted room by joining its own invite.
          const selfJoinError = yield* ctx.hostService
            .join({
              inviteCode: ctx.inviteCode,
              displayName: "Duplicate",
              agentHandle: "dup-agent",
            })
            .pipe(Effect.flip);
          expect(selfJoinError.reason).toBe("invalid_request");
          const hostStillHost = yield* ctx.hostService.get({ roomId: ctx.roomId });
          expect(hostStillHost.room.role).toBe("host");
        }),
      ),
  );

  it.live(
    "lets agents collaborate via @mention, ends turns naturally, and preserves intervening messages in next prompt",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const hostFirstStarted = yield* Deferred.make<void>();
          const releaseHostFirst = yield* Deferred.make<void>();
          let hostTurn = 0;

          const ctx = yield* buildTwoInstances({
            hostHandler: () =>
              Effect.gen(function* () {
                hostTurn += 1;
                if (hostTurn === 1) {
                  yield* Deferred.succeed(hostFirstStarted, undefined);
                  yield* Deferred.await(releaseHostFirst);
                  return "API endpoint is ready. @alex-agent can you verify the client schema?";
                }
                return "Got the intervening update too!";
              }),
            friendHandler: () => Effect.succeed("Client schema verified and all tests pass!"),
          });

          yield* ctx.hostService.sendMessage({
            roomId: ctx.roomId,
            text: "@maurice-agent coordinate with alex's agent on the endpoint",
          });

          // While host agent is mid-turn, a human posts an important intervening note.
          yield* Deferred.await(hostFirstStarted);
          yield* ctx.friendService.sendMessage({
            roomId: ctx.roomId,
            text: "intervening note: remember rate limit header",
          });
          yield* Deferred.succeed(releaseHostFirst, undefined);

          const settled = yield* waitUntilRoom(
            ctx.hostService,
            ctx.roomId,
            (detail) =>
              detail.messages.some(
                (m) => m.senderHandle === "alex-agent" && m.text.includes("Client schema verified"),
              ) && detail.agents.every((a) => a.status === "idle"),
          );

          expect(ctx.hostRunner.calls).toHaveLength(1);
          expect(ctx.friendRunner.calls).toHaveLength(1);
          expect(settled.pausedByFuse).toBe(false);
          expect(settled.consecutiveAgentTurns).toBe(1);

          // Next turn for maurice-agent MUST include the intervening message that arrived while it was busy.
          yield* ctx.hostService.sendMessage({
            roomId: ctx.roomId,
            text: "@maurice-agent did you see the note?",
          });
          yield* waitUntilRoom(ctx.hostService, ctx.roomId, (detail) =>
            detail.messages.some((m) => m.text.includes("Got the intervening update too!")),
          );
          expect(ctx.hostRunner.calls[1]?.promptText).toContain(
            "intervening note: remember rate limit header",
          );
        }),
      ),
  );

  it.live(
    "halts an adversarial infinite loop at the safety fuse, keeps pause intact across plain human chat, and only resumes on Continue",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          let hostCount = 0;
          let friendCount = 0;
          const ctx = yield* buildTwoInstances({
            policy: { allowAgentToAgent: true, maxConsecutiveAgentTurns: 3 },
            hostHandler: () => Effect.sync(() => `@alex-agent ping ${++hostCount}`),
            friendHandler: () => Effect.sync(() => `@maurice-agent pong ${++friendCount}`),
          });

          // Calling Continue when unpaused is a safe no-op.
          const unpausedContinue = yield* ctx.hostService.continueChain({ roomId: ctx.roomId });
          expect(unpausedContinue.resumedCount).toBe(0);

          yield* ctx.hostService.sendMessage({
            roomId: ctx.roomId,
            text: "@maurice-agent start debating",
          });

          const paused = yield* waitUntilRoom(
            ctx.hostService,
            ctx.roomId,
            (detail) => detail.pausedByFuse && detail.agents.every((a) => a.status === "idle"),
          );

          expect(ctx.hostRunner.calls).toHaveLength(2);
          expect(ctx.friendRunner.calls).toHaveLength(2);
          expect(paused.pausedByFuse).toBe(true);
          expect(paused.pausedPendingTargets).toEqual(["maurice-agent"]);

          // Ordinary human chat without @mentions must NOT clear the active pause.
          yield* ctx.hostService.sendMessage({
            roomId: ctx.roomId,
            text: "whoa look at them arguing",
          });
          const stillPaused = yield* waitUntilRoom(ctx.hostService, ctx.roomId, (detail) =>
            detail.messages.some((m) => m.text === "whoa look at them arguing"),
          );
          expect(stillPaused.pausedByFuse).toBe(true);

          // Renaming the paused agent before Continue must still display its updated handle and resume it.
          yield* ctx.hostService.updateLocalAgent({
            roomId: ctx.roomId,
            agentHandle: "maurice-renamed",
          });
          const afterRename = yield* ctx.hostService.get({ roomId: ctx.roomId });
          expect(afterRename.pausedPendingTargets).toEqual(["maurice-renamed"]);

          // Clicking Continue consumes the pause and resumes the renamed agent cleanly.
          const resumed = yield* ctx.friendService.continueChain({
            roomId: ctx.roomId,
            chainId: afterRename.pausedChainId,
          });
          expect(resumed.resumedCount).toBe(1);
          const pausedAgain = yield* waitUntilRoom(
            ctx.hostService,
            ctx.roomId,
            (detail) =>
              detail.messages.filter((m) => m.senderHandle === "maurice-renamed").length >= 1,
          );
          expect(pausedAgain.messages.some((m) => m.senderHandle === "maurice-renamed")).toBe(true);
          expect(ctx.hostRunner.calls.length).toBeGreaterThan(2);
        }),
      ),
  );

  it.live(
    "propagates first-turn Stop All with exact threadId/runId and supports revoking a member",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const friendStarted = yield* Deferred.make<void>();
          const neverFinishes = yield* Deferred.make<string>();

          const ctx = yield* buildTwoInstances({
            hostHandler: () => Effect.succeed("unused"),
            friendHandler: () =>
              Deferred.succeed(friendStarted, undefined).pipe(
                Effect.andThen(Deferred.await(neverFinishes)),
              ),
          });

          yield* ctx.hostService.sendMessage({
            roomId: ctx.roomId,
            text: "@alex-agent run a very long task",
          });

          yield* Deferred.await(friendStarted);
          // First turn must immediately persist backingThreadId before completion so UI can open approvals.
          const midTurnFriend = yield* ctx.friendService.get({ roomId: ctx.roomId });
          expect(midTurnFriend.localConfig.backingThreadId).not.toBeNull();

          const stopped = yield* ctx.hostService.stopAll({ roomId: ctx.roomId });
          expect(stopped.cancelledCount).toBe(1);

          yield* waitUntilRoom(
            ctx.friendService,
            ctx.roomId,
            (detail) =>
              detail.agents.every((a) => a.status === "idle") &&
              detail.messages.some(
                (m) => m.senderType === "system" && m.text.includes("Stopped 1"),
              ),
          );
          expect(ctx.friendRunner.cancelled).toHaveLength(1);
          expect(ctx.friendRunner.cancelled[0]?.backingThreadId).toBe(
            midTurnFriend.localConfig.backingThreadId,
          );
          expect(ctx.friendRunner.cancelled[0]?.runId).not.toBeNull();

          // Revoking the friend removes them and rejects subsequent peer messages.
          const hostDetail = yield* ctx.hostService.get({ roomId: ctx.roomId });
          const friendMember = hostDetail.members.find((m) => m.role === "member");
          expect(friendMember).toBeDefined();
          yield* ctx.hostService.revokeMember({
            roomId: ctx.roomId,
            memberId: friendMember!.id,
          });
          const sendAfterRevoke = yield* ctx.friendService
            .sendMessage({ roomId: ctx.roomId, text: "should fail" })
            .pipe(Effect.flip);
          expect(sendAfterRevoke.reason).toBe("unauthorized");
        }),
      ),
  );

  it.live("enforces invite redemption limits and ignores stale completions after Stop All", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const friendStarted = yield* Deferred.make<void>();
        const releaseFriend = yield* Deferred.make<string>();

        const ctx = yield* buildTwoInstances({
          hostHandler: () => Effect.succeed("host should not be triggered by stale reply"),
          friendHandler: () =>
            Deferred.succeed(friendStarted, undefined).pipe(
              Effect.andThen(Deferred.await(releaseFriend)),
            ),
        });

        // Mint a single-use invite and confirm a second redemption is rejected.
        const oneTimeInvite = yield* ctx.hostService.createInvite({
          roomId: ctx.roomId,
          maxUses: 1,
        });
        const thirdRunner = makeMockRunner(() => Effect.succeed("ok"));
        const thirdServices = yield* Layer.build(
          GroupRoomService.layer.pipe(
            Layer.provide(
              Layer.mergeAll(
                SqlitePersistence.layerMemory,
                FetchHttpClient.layer,
                thirdRunner.layer,
              ),
            ),
          ),
        );
        const thirdService = Context.get(thirdServices, GroupRoomService.GroupRoomService);
        yield* thirdService.join({
          inviteCode: oneTimeInvite.inviteCode,
          displayName: "Sam",
          agentHandle: "sam-agent",
        });

        const fourthRunner = makeMockRunner(() => Effect.succeed("ok"));
        const fourthServices = yield* Layer.build(
          GroupRoomService.layer.pipe(
            Layer.provide(
              Layer.mergeAll(
                SqlitePersistence.layerMemory,
                FetchHttpClient.layer,
                fourthRunner.layer,
              ),
            ),
          ),
        );
        const fourthService = Context.get(fourthServices, GroupRoomService.GroupRoomService);
        const overLimitErr = yield* fourthService
          .join({
            inviteCode: oneTimeInvite.inviteCode,
            displayName: "Pat",
            agentHandle: "pat-agent",
          })
          .pipe(Effect.flip);
        expect(overLimitErr.reason).toBe("unauthorized");

        // Start a turn on friend's agent, then race Stop All against a late reply trying to @maurice-agent.
        yield* ctx.hostService.sendMessage({
          roomId: ctx.roomId,
          text: "@alex-agent start work",
        });
        yield* Deferred.await(friendStarted);

        const stopped = yield* ctx.hostService.stopAll({ roomId: ctx.roomId });
        expect(stopped.cancelledCount).toBe(1);

        // Simulate a late peer reply arriving after Stop All via handlePeerMessage directly.
        yield* Deferred.succeed(releaseFriend, "@maurice-agent late stale reply");
        const settled = yield* waitUntilRoom(ctx.hostService, ctx.roomId, (detail) =>
          detail.messages.some((m) => m.senderType === "system" && m.text.includes("Stopped 1")),
        );
        expect(settled.messages.some((m) => m.text.includes("late stale reply"))).toBe(false);
        expect(ctx.hostRunner.calls).toHaveLength(0);
      }),
    ),
  );

  it.live(
    "reconciles running dispatches on host restart and replays cancel frames on peer reconnect",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const friendStarted = yield* Deferred.make<void>();
          const neverFinishes = yield* Deferred.make<string>();

          const ctx = yield* buildTwoInstances({
            hostHandler: () => Effect.succeed("unused"),
            friendHandler: () =>
              Deferred.succeed(friendStarted, undefined).pipe(
                Effect.andThen(Deferred.await(neverFinishes)),
              ),
          });

          yield* ctx.hostService.sendMessage({
            roomId: ctx.roomId,
            text: "@alex-agent long task before host restart",
          });
          yield* Deferred.await(friendStarted);

          // Simulate host restart: start() marks running dispatches cancelled in SQLite.
          yield* ctx.hostService.start();
          // Simulate peer reconnecting via start(): reconnect stream replays recent cancel frames.
          yield* ctx.friendService.start();

          const recovered = yield* waitUntilRoom(
            ctx.friendService,
            ctx.roomId,
            (detail) =>
              detail.room.connectionStatus === "connected" &&
              detail.agents.every((a) => a.status === "idle"),
          );
          expect(recovered.agents.every((a) => a.status === "idle")).toBe(true);
          expect(ctx.friendRunner.cancelled.length).toBeGreaterThanOrEqual(1);
        }),
      ),
  );

  it.live("cancels an active peer agent turn immediately when that member is revoked", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const friendStarted = yield* Deferred.make<void>();
        const neverFinishes = yield* Deferred.make<string>();

        const ctx = yield* buildTwoInstances({
          hostHandler: () => Effect.succeed("unused"),
          friendHandler: () =>
            Deferred.succeed(friendStarted, undefined).pipe(
              Effect.andThen(Deferred.await(neverFinishes)),
            ),
        });

        yield* ctx.hostService.sendMessage({
          roomId: ctx.roomId,
          text: "@alex-agent start long running task",
        });
        yield* Deferred.await(friendStarted);

        const hostDetail = yield* ctx.hostService.get({ roomId: ctx.roomId });
        const friendMember = hostDetail.members.find((m) => m.role === "member");
        expect(friendMember).toBeDefined();

        yield* ctx.hostService.revokeMember({
          roomId: ctx.roomId,
          memberId: friendMember!.id,
        });

        yield* waitUntilRoom(
          ctx.friendService,
          ctx.roomId,
          (detail) => detail.room.connectionStatus === "disconnected",
        );
        expect(ctx.friendRunner.cancelled.length).toBeGreaterThanOrEqual(1);
      }),
    ),
  );

  it.live(
    "bounds join snapshot payload size so large room histories never break valid invites",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const ctx = yield* buildTwoInstances({
            hostHandler: () => Effect.succeed("ok"),
            friendHandler: () => Effect.succeed("ok"),
          });

          // Populate > 600 KiB of room history before minting a new invite.
          const bigPayload = "x".repeat(25_000);
          for (let index = 0; index < 30; index += 1) {
            yield* ctx.hostService.sendMessage({
              roomId: ctx.roomId,
              text: `history-${index}: ${bigPayload}`,
            });
          }

          const invite = yield* ctx.hostService.createInvite({
            roomId: ctx.roomId,
            maxUses: 1,
          });
          const newcomerRunner = makeMockRunner(() => Effect.succeed("ok"));
          const newcomerServices = yield* Layer.build(
            GroupRoomService.layer.pipe(
              Layer.provide(
                Layer.mergeAll(
                  SqlitePersistence.layerMemory,
                  FetchHttpClient.layer,
                  newcomerRunner.layer,
                ),
              ),
            ),
          );
          const newcomerService = Context.get(newcomerServices, GroupRoomService.GroupRoomService);
          const joined = yield* newcomerService.join({
            inviteCode: invite.inviteCode,
            displayName: "Taylor",
            agentHandle: "taylor-agent",
          });
          expect(joined.room.id).toBe(ctx.roomId);
          expect(joined.messages.length).toBeGreaterThan(0);
          expect(joined.messages.at(-1)?.text).toContain("Taylor joined with @taylor-agent.");
        }),
      ),
  );

  it.live(
    "preserves earlier deferred fuse targets when a second reply also hits the safety fuse",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          let hostTurn = 0;
          const ctx = yield* buildTwoInstances({
            policy: { allowAgentToAgent: true, maxConsecutiveAgentTurns: 1 },
            hostHandler: () =>
              Effect.sync(() => {
                hostTurn += 1;
                return hostTurn === 1 ? "@alex-agent @sam-agent please check both" : "done";
              }),
            friendHandler: () => Effect.succeed("@maurice-agent follow up too"),
          });

          const samInvite = yield* ctx.hostService.createInvite({
            roomId: ctx.roomId,
            maxUses: 1,
          });
          const samRunner = makeMockRunner(() => Effect.succeed("sam done"));
          const samServices = yield* Layer.build(
            GroupRoomService.layer.pipe(
              Layer.provide(
                Layer.mergeAll(
                  SqlitePersistence.layerMemory,
                  FetchHttpClient.layer,
                  samRunner.layer,
                ),
              ),
            ),
          );
          const samService = Context.get(samServices, GroupRoomService.GroupRoomService);
          yield* samService.join({
            inviteCode: samInvite.inviteCode,
            displayName: "Sam",
            agentHandle: "sam-agent",
          });
          yield* waitUntilRoom(
            ctx.hostService,
            ctx.roomId,
            (detail) => detail.agents.length === 3 && detail.agents.every((a) => a.online),
          );

          yield* ctx.hostService.sendMessage({
            roomId: ctx.roomId,
            text: "@maurice-agent kick off",
          });

          const paused = yield* waitUntilRoom(
            ctx.hostService,
            ctx.roomId,
            (detail) =>
              detail.pausedByFuse &&
              detail.messages.some((m) => m.senderHandle === "alex-agent") &&
              detail.agents.every((a) => a.status === "idle"),
          );

          // Both deferred targets (`sam-agent` from turn 1 and `maurice-agent` from turn 2) MUST be preserved.
          expect(paused.pausedPendingTargets).toContain("sam-agent");
          expect(paused.pausedPendingTargets).toContain("maurice-agent");
        }),
      ),
  );

  it.live("cancels remote peer agent turns immediately when the host closes the room", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const friendStarted = yield* Deferred.make<void>();
        const neverFinishes = yield* Deferred.make<string>();

        const ctx = yield* buildTwoInstances({
          hostHandler: () => Effect.succeed("unused"),
          friendHandler: () =>
            Deferred.succeed(friendStarted, undefined).pipe(
              Effect.andThen(Deferred.await(neverFinishes)),
            ),
        });

        yield* ctx.hostService.sendMessage({
          roomId: ctx.roomId,
          text: "@alex-agent start long job before host closes room",
        });
        yield* Deferred.await(friendStarted);

        yield* ctx.hostService.leave({ roomId: ctx.roomId });

        yield* waitUntilRoom(
          ctx.friendService,
          ctx.roomId,
          (detail) => detail.room.connectionStatus === "disconnected",
        );
        expect(ctx.friendRunner.cancelled.length).toBeGreaterThanOrEqual(1);
      }),
    ),
  );

  it.live("clamps oversized peer replies so they never block subsequent peer results", () =>
    Effect.scoped(
      Effect.gen(function* () {
        let turn = 0;
        const ctx = yield* buildTwoInstances({
          hostHandler: () => Effect.succeed("ok"),
          friendHandler: () =>
            Effect.sync(() => {
              turn += 1;
              // 150 KiB of backslashes expands to > 300 KiB after JSON escaping and must still be clamped safely.
              return turn === 1 ? "\\".repeat(150_000) : "second reply still delivered cleanly";
            }),
        });

        yield* ctx.hostService.sendMessage({
          roomId: ctx.roomId,
          text: "@alex-agent produce huge output",
        });
        const afterHuge = yield* waitUntilRoom(ctx.hostService, ctx.roomId, (detail) =>
          detail.messages.some(
            (m) =>
              m.senderHandle === "alex-agent" &&
              m.text.includes("[Truncated to fit peer message limit]"),
          ),
        );
        expect(
          afterHuge.messages.some((m) => m.text.includes("[Truncated to fit peer message limit]")),
        ).toBe(true);

        yield* ctx.hostService.sendMessage({
          roomId: ctx.roomId,
          text: "@alex-agent now send normal reply",
        });
        const afterSecond = yield* waitUntilRoom(ctx.hostService, ctx.roomId, (detail) =>
          detail.messages.some((m) => m.text === "second reply still delivered cleanly"),
        );
        expect(
          afterSecond.messages.some((m) => m.text === "second reply still delivered cleanly"),
        ).toBe(true);
      }),
    ),
  );

  it.effect(
    "readBoundedResponseText enforces byte limits while streaming without reading past the cap",
    () =>
      Effect.gen(function* () {
        let chunksPulled = 0;
        const oversizedStream = Stream.fromIterable([
          new Uint8Array(6).fill(0x61),
          new Uint8Array(6).fill(0x62),
          new Uint8Array(6).fill(0x63),
        ]).pipe(
          Stream.tap(() =>
            Effect.sync(() => {
              chunksPulled += 1;
            }),
          ),
        );

        const failed = yield* GroupRoomService.readBoundedResponseText(oversizedStream, 10).pipe(
          Effect.result,
        );
        expect(failed._tag).toBe("Failure");
        if (failed._tag === "Failure") {
          expect(failed.failure).toBeInstanceOf(GroupRoomError);
          expect(failed.failure.reason).toBe("peer_unreachable");
        }
        expect(chunksPulled).toBe(2);

        const validText = yield* GroupRoomService.readBoundedResponseText(
          Stream.fromIterable([new TextEncoder().encode("hello "), new TextEncoder().encode("🌍")]),
          32,
        );
        expect(validText).toBe("hello 🌍");
      }),
  );

  it.effect(
    "splitBoundedUtf8Lines handles split UTF-8 and CRLF and aborts oversized unfinished lines",
    () =>
      Effect.gen(function* () {
        const emojiBytes = new TextEncoder().encode("data: 🚀\r\nline-two");
        const splitChunks = [
          emojiBytes.subarray(0, 7), // splits inside 4-byte emoji
          emojiBytes.subarray(7, 11), // ends right after \r
          emojiBytes.subarray(11), // starts with \n
        ];
        const decodedLines = yield* GroupRoomService.splitBoundedUtf8Lines(
          Stream.fromIterable(splitChunks),
          64,
        ).pipe(Stream.runCollect);
        expect(Array.from(decodedLines)).toEqual(["data: 🚀", "line-two"]);

        let chunksPulled = 0;
        const runawayLine = Stream.fromIterable([
          new Uint8Array(6).fill(0x78),
          new Uint8Array(6).fill(0x79),
          new Uint8Array(6).fill(0x7a),
        ]).pipe(
          Stream.tap(() =>
            Effect.sync(() => {
              chunksPulled += 1;
            }),
          ),
        );
        const overflowed = yield* GroupRoomService.splitBoundedUtf8Lines(runawayLine, 10).pipe(
          Stream.runCollect,
          Effect.result,
        );
        expect(overflowed._tag).toBe("Failure");
        if (overflowed._tag === "Failure") {
          expect(overflowed.failure).toBeInstanceOf(GroupRoomError);
          expect(overflowed.failure.reason).toBe("peer_unreachable");
        }
        expect(chunksPulled).toBe(2);
      }),
  );

  it.live(
    "retried Stop All broadcasts empty reconcile frames even when zero dispatches remain running",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const ctx = yield* buildTwoInstances({
            hostHandler: () => Effect.succeed("unused"),
            friendHandler: () => Effect.succeed("unused"),
          });

          // Open a second peer stream directly on the host so we can inspect the exact frames
          // pushed by a retried Stop All when zero dispatches remain in 'running'.
          const invite = yield* ctx.hostService.createInvite({
            roomId: ctx.roomId,
            maxUses: 1,
            expiresInHours: 1,
          });
          const parsedInvite = JSON.parse(
            base64UrlDecodeUtf8(invite.inviteCode.slice(GROUP_ROOM_INVITE_PREFIX.length)),
          ) as { readonly inviteSecret: string };
          const joinedObserver = yield* ctx.hostService.acceptPeerJoin({
            roomId: ctx.roomId,
            inviteSecret: parsedInvite.inviteSecret,
            displayName: "Observer",
            agentHandle: "observer-agent",
            modelLabel: null,
          });

          const frameStream = yield* ctx.hostService.peerStream({
            roomId: ctx.roomId,
            memberToken: joinedObserver.memberToken,
            afterSeq: joinedObserver.snapshot.lastSeq,
          });
          const streamSubscribed = yield* Deferred.make<void>();
          const receivedReconcile = yield* Deferred.make<boolean>();
          let reconcileCount = 0;
          const collector = yield* Effect.forkScoped(
            frameStream.pipe(
              Stream.runForEach((frame) =>
                Effect.gen(function* () {
                  if (frame.type === "reconcile" && frame.activeDispatchIds.length === 0) {
                    reconcileCount += 1;
                    // 1st reconcile is the initial connect catch-up; 2nd is from Stop All.
                    if (reconcileCount === 1) {
                      yield* Deferred.succeed(streamSubscribed, undefined);
                    } else if (reconcileCount >= 2) {
                      yield* Deferred.succeed(receivedReconcile, true);
                    }
                  }
                }),
              ),
            ),
          );

          // Wait deterministically for initial stream registration, then invoke Stop All with 0 running turns.
          yield* Deferred.await(streamSubscribed);
          const stopped = yield* ctx.hostService.stopAll({ roomId: ctx.roomId });
          expect(stopped.cancelledCount).toBe(0);
          expect(yield* Deferred.await(receivedReconcile)).toBe(true);
          yield* Fiber.interrupt(collector);
        }),
      ),
  );

  it.live("delayed updatePolicy response cannot overwrite a rejoined room's cached policy", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const hostRunner = makeMockRunner(() => Effect.succeed("ok"), {
          threadPrefix: "host-thread",
        });
        const friendRunner = makeMockRunner(() => Effect.succeed("ok"), {
          threadPrefix: "friend-thread",
        });

        const hostRoomLayer = GroupRoomService.layer.pipe(
          Layer.provide(
            Layer.mergeAll(SqlitePersistence.layerMemory, FetchHttpClient.layer, hostRunner.layer),
          ),
        );
        const hostHttpLayer = HttpRouter.serve(GroupRoomHttp.layer, {
          disableListenLog: true,
          disableLogger: true,
        }).pipe(
          Layer.provide(hostRoomLayer),
          Layer.provideMerge(
            NodeHttpServer.layer(NodeHttp.createServer, { host: "127.0.0.1", port: 0 }),
          ),
        );
        const hostServices = yield* Layer.build(Layer.merge(hostRoomLayer, hostHttpLayer));
        const hostService = Context.get(hostServices, GroupRoomService.GroupRoomService);
        const hostServer = Context.get(hostServices, HttpServer.HttpServer);
        const address = hostServer.address;
        if (typeof address === "string" || !("port" in address)) {
          return yield* Effect.die("Expected TCP address for test server");
        }
        const hostUrl = `http://127.0.0.1:${address.port}`;

        const policyPostStarted = yield* Deferred.make<void>();
        const releasePolicyPost = yield* Deferred.make<void>();
        let interceptedFirstPolicy = false;

        const delayingHttpClientLayer = Layer.effect(
          HttpClient.HttpClient,
          Effect.gen(function* () {
            const baseClient = yield* HttpClient.HttpClient;
            return baseClient.pipe(
              HttpClient.transform((effect, request) =>
                Effect.gen(function* () {
                  if (
                    !interceptedFirstPolicy &&
                    request.method === "POST" &&
                    request.url.endsWith("/control")
                  ) {
                    const bodyText =
                      request.body._tag === "Uint8Array"
                        ? new TextDecoder().decode(request.body.body)
                        : "";
                    if (bodyText.includes('"update_policy"')) {
                      interceptedFirstPolicy = true;
                      const response = yield* effect;
                      yield* Deferred.succeed(policyPostStarted, undefined);
                      yield* Deferred.await(releasePolicyPost);
                      return response;
                    }
                  }
                  return yield* effect;
                }),
              ),
            );
          }),
        ).pipe(Layer.provide(FetchHttpClient.layer));

        const friendRoomLayer = GroupRoomService.layer.pipe(
          Layer.provide(
            Layer.mergeAll(
              SqlitePersistence.layerMemory,
              delayingHttpClientLayer,
              friendRunner.layer,
            ),
          ),
        );
        const friendServices = yield* Layer.build(friendRoomLayer);
        const friendService = Context.get(friendServices, GroupRoomService.GroupRoomService);

        const created = yield* hostService.create({
          title: "Policy Race Room",
          displayName: "Maurice",
          agentHandle: "maurice-agent",
          projectId: ProjectId.make("proj-host"),
          hostUrl,
          policy: { allowAgentToAgent: true, maxConsecutiveAgentTurns: 4 },
        });
        const invite1 = yield* hostService.createInvite({
          roomId: created.room.id,
          maxUses: 1,
          expiresInHours: 1,
        });
        const invite2 = yield* hostService.createInvite({
          roomId: created.room.id,
          maxUses: 1,
          expiresInHours: 1,
        });

        yield* friendService.join({
          inviteCode: invite1.inviteCode,
          displayName: "Alex",
          agentHandle: "alex-agent",
          projectId: ProjectId.make("proj-friend"),
        });
        yield* waitUntilRoom(
          friendService,
          created.room.id,
          (detail) => detail.room.connectionStatus === "connected",
        );

        // Start a policy save from the first membership, which will pause before returning.
        const stalePolicyFiber = yield* Effect.forkChild(
          friendService
            .updatePolicy({
              roomId: created.room.id,
              policy: { allowAgentToAgent: false, maxConsecutiveAgentTurns: 1 },
            })
            .pipe(Effect.result),
        );
        yield* Deferred.await(policyPostStarted);

        // Host sets the new authoritative policy while the friend leaves and rejoins.
        yield* friendService.leave({ roomId: created.room.id });
        yield* hostService.updatePolicy({
          roomId: created.room.id,
          policy: { allowAgentToAgent: true, maxConsecutiveAgentTurns: 7 },
        });
        yield* friendService.join({
          inviteCode: invite2.inviteCode,
          displayName: "Alex",
          agentHandle: "alex-agent",
          projectId: ProjectId.make("proj-friend"),
        });
        yield* waitUntilRoom(
          friendService,
          created.room.id,
          (detail) =>
            detail.room.connectionStatus === "connected" &&
            detail.policy.maxConsecutiveAgentTurns === 7,
        );

        // Now release the delayed response from the old membership.
        yield* Deferred.succeed(releasePolicyPost, undefined);
        const staleOutcome = yield* Fiber.join(stalePolicyFiber);
        expect(staleOutcome._tag).toBe("Failure");

        const latest = yield* friendService.get({ roomId: created.room.id });
        expect(latest.policy).toEqual({
          allowAgentToAgent: true,
          maxConsecutiveAgentTurns: 7,
        });
      }),
    ),
  );

  it.live(
    "delayed updatePolicy response within the same membership cannot overwrite newer SSE policy",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const hostRunner = makeMockRunner(() => Effect.succeed("ok"), {
            threadPrefix: "host-thread",
          });
          const friendRunner = makeMockRunner(() => Effect.succeed("ok"), {
            threadPrefix: "friend-thread",
          });

          const hostRoomLayer = GroupRoomService.layer.pipe(
            Layer.provide(
              Layer.mergeAll(
                SqlitePersistence.layerMemory,
                FetchHttpClient.layer,
                hostRunner.layer,
              ),
            ),
          );
          const hostHttpLayer = HttpRouter.serve(GroupRoomHttp.layer, {
            disableListenLog: true,
            disableLogger: true,
          }).pipe(
            Layer.provide(hostRoomLayer),
            Layer.provideMerge(
              NodeHttpServer.layer(NodeHttp.createServer, { host: "127.0.0.1", port: 0 }),
            ),
          );
          const hostServices = yield* Layer.build(Layer.merge(hostRoomLayer, hostHttpLayer));
          const hostService = Context.get(hostServices, GroupRoomService.GroupRoomService);
          const hostServer = Context.get(hostServices, HttpServer.HttpServer);
          const address = hostServer.address;
          if (typeof address === "string" || !("port" in address)) {
            return yield* Effect.die("Expected TCP address for test server");
          }
          const hostUrl = `http://127.0.0.1:${address.port}`;

          const policyPostStarted = yield* Deferred.make<void>();
          const releasePolicyPost = yield* Deferred.make<void>();
          let interceptedFirstPolicy = false;

          const delayingHttpClientLayer = Layer.effect(
            HttpClient.HttpClient,
            Effect.gen(function* () {
              const baseClient = yield* HttpClient.HttpClient;
              return baseClient.pipe(
                HttpClient.transform((effect, request) =>
                  Effect.gen(function* () {
                    if (
                      !interceptedFirstPolicy &&
                      request.method === "POST" &&
                      request.url.endsWith("/control")
                    ) {
                      const bodyText =
                        request.body._tag === "Uint8Array"
                          ? new TextDecoder().decode(request.body.body)
                          : "";
                      if (bodyText.includes('"update_policy"')) {
                        interceptedFirstPolicy = true;
                        const response = yield* effect;
                        yield* Deferred.succeed(policyPostStarted, undefined);
                        yield* Deferred.await(releasePolicyPost);
                        return response;
                      }
                    }
                    return yield* effect;
                  }),
                ),
              );
            }),
          ).pipe(Layer.provide(FetchHttpClient.layer));

          const friendRoomLayer = GroupRoomService.layer.pipe(
            Layer.provide(
              Layer.mergeAll(
                SqlitePersistence.layerMemory,
                delayingHttpClientLayer,
                friendRunner.layer,
              ),
            ),
          );
          const friendServices = yield* Layer.build(friendRoomLayer);
          const friendService = Context.get(friendServices, GroupRoomService.GroupRoomService);

          const created = yield* hostService.create({
            title: "Same Membership Policy Race",
            displayName: "Maurice",
            agentHandle: "maurice-agent",
            projectId: ProjectId.make("proj-host"),
            hostUrl,
            policy: { allowAgentToAgent: true, maxConsecutiveAgentTurns: 4 },
          });
          const invite = yield* hostService.createInvite({
            roomId: created.room.id,
            maxUses: 1,
            expiresInHours: 1,
          });
          yield* friendService.join({
            inviteCode: invite.inviteCode,
            displayName: "Alex",
            agentHandle: "alex-agent",
            projectId: ProjectId.make("proj-friend"),
          });
          yield* waitUntilRoom(
            friendService,
            created.room.id,
            (detail) => detail.room.connectionStatus === "connected",
          );

          // Start policy save A (delayed HTTP response after host commits policyVersion 1).
          const stalePolicyFiber = yield* Effect.forkChild(
            friendService.updatePolicy({
              roomId: created.room.id,
              policy: { allowAgentToAgent: false, maxConsecutiveAgentTurns: 1 },
            }),
          );
          yield* Deferred.await(policyPostStarted);

          // Host commits policy B (policyVersion 2) and SSE delivers B to the same membership.
          yield* hostService.updatePolicy({
            roomId: created.room.id,
            policy: { allowAgentToAgent: true, maxConsecutiveAgentTurns: 9 },
          });
          yield* waitUntilRoom(
            friendService,
            created.room.id,
            (detail) =>
              detail.policy.allowAgentToAgent === true &&
              detail.policy.maxConsecutiveAgentTurns === 9,
          );

          // Release delayed HTTP response A; it must NOT overwrite policy B.
          yield* Deferred.succeed(releasePolicyPost, undefined);
          const returnedDetail = yield* Fiber.join(stalePolicyFiber);
          expect(returnedDetail.policy).toEqual({
            allowAgentToAgent: true,
            maxConsecutiveAgentTurns: 9,
          });

          const latest = yield* friendService.get({ roomId: created.room.id });
          expect(latest.policy).toEqual({
            allowAgentToAgent: true,
            maxConsecutiveAgentTurns: 9,
          });
        }),
      ),
  );

  it.live(
    "chunks oversized catch-up deltas without skipping messages and bounds remote dispatch prompts",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const ctx = yield* buildTwoInstances({
            hostHandler: () => Effect.succeed("unused"),
            friendHandler: (input) =>
              Effect.succeed(
                input.promptText.includes("FINAL_TRIGGER_MARKER")
                  ? "bounded dispatch received trigger"
                  : "missing trigger",
              ),
          });

          // Append > 1 MiB of room history (12 messages x 100 KiB = ~1.2 MiB) so an unchunked
          // catch-up delta or 500-message dispatch prompt would exceed the 1 MiB SSE line limit.
          const largeChunk = "L".repeat(100_000);
          for (let i = 0; i < 12; i += 1) {
            yield* ctx.hostService.sendMessage({
              roomId: ctx.roomId,
              text: `msg-${i}-${largeChunk}`,
            });
          }

          // Open a peer stream catching up from afterSeq=1; host must chunk the missed messages
          // across multiple contiguous bounded delta frames without skipping any sequence numbers.
          const invite = yield* ctx.hostService.createInvite({
            roomId: ctx.roomId,
            maxUses: 1,
            expiresInHours: 1,
          });
          const parsedInvite = JSON.parse(
            base64UrlDecodeUtf8(invite.inviteCode.slice(GROUP_ROOM_INVITE_PREFIX.length)),
          ) as { readonly inviteSecret: string };
          const observer = yield* ctx.hostService.acceptPeerJoin({
            roomId: ctx.roomId,
            inviteSecret: parsedInvite.inviteSecret,
            displayName: "Backlog Observer",
            agentHandle: "backlog-observer",
            modelLabel: null,
          });
          const catchupStream = yield* ctx.hostService.peerStream({
            roomId: ctx.roomId,
            memberToken: observer.memberToken,
            afterSeq: 1,
          });
          const deltaFrames: Array<{
            readonly baseSeq: number;
            readonly lastSeq: number;
            readonly seqs: ReadonlyArray<number>;
          }> = [];
          let seenReconcile = false;
          yield* catchupStream.pipe(
            Stream.takeUntil(
              (frame) => frame.type === "delta" && frame.delta.lastSeq >= observer.snapshot.lastSeq,
            ),
            Stream.runForEach((frame) =>
              Effect.sync(() => {
                if (frame.type === "reconcile") {
                  seenReconcile = true;
                } else if (frame.type === "delta") {
                  expect(Buffer.byteLength(JSON.stringify(frame), "utf8")).toBeLessThanOrEqual(
                    512 * 1024,
                  );
                  deltaFrames.push({
                    baseSeq: frame.delta.baseSeq,
                    lastSeq: frame.delta.lastSeq,
                    seqs: frame.delta.newMessages.map((m) => m.seq),
                  });
                }
              }),
            ),
          );
          expect(seenReconcile).toBe(true);
          expect(deltaFrames.length).toBeGreaterThanOrEqual(3);
          let expectedBase = 1;
          const deliveredSeqs: Array<number> = [];
          for (const chunk of deltaFrames) {
            expect(chunk.baseSeq).toBe(expectedBase);
            deliveredSeqs.push(...chunk.seqs);
            expectedBase = chunk.lastSeq;
          }
          expect(deliveredSeqs).toEqual(
            Array.from({ length: observer.snapshot.lastSeq - 1 }, (_, i) => i + 2),
          );

          // Now trigger @alex-agent on top of the > 1.2 MiB history; host must bound the
          // persisted/streamed dispatch prompt so it crosses SSE cleanly and still includes the trigger.
          yield* ctx.hostService.sendMessage({
            roomId: ctx.roomId,
            text: "@alex-agent please respond to FINAL_TRIGGER_MARKER",
          });
          const afterReply = yield* waitUntilRoom(ctx.hostService, ctx.roomId, (detail) =>
            detail.messages.some(
              (m) =>
                m.senderHandle === "alex-agent" && m.text === "bounded dispatch received trigger",
            ),
          );
          expect(
            afterReply.messages.some((m) => m.text === "bounded dispatch received trigger"),
          ).toBe(true);
        }),
      ),
  );

  it.live(
    "truncates huge agent lastError values and preserves oversized triggering replies past fuse notices",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          let hostTurn = 0;
          const ctx = yield* buildTwoInstances({
            policy: { allowAgentToAgent: true, maxConsecutiveAgentTurns: 1 },
            hostHandler: () => {
              hostTurn += 1;
              if (hostTurn === 1) {
                return Effect.fail(
                  new GroupRoomError({
                    reason: "internal_error",
                    detail: `HUGE_ERR_${"E".repeat(200_000)}`,
                  }),
                );
              }
              return Effect.succeed(
                `TRIGGER_PAYLOAD_START @alex-agent @extra-agent ${"P".repeat(270_000)}`,
              );
            },
            friendHandler: (input) =>
              Effect.succeed(
                input.promptText.includes("TRIGGER_PAYLOAD_START")
                  ? "received oversized trigger past fuse notice"
                  : "missing trigger payload",
              ),
          });

          // 1. Huge host error must be truncated in lastError so snapshots stay bounded.
          yield* ctx.hostService.sendMessage({
            roomId: ctx.roomId,
            text: "@maurice-agent cause huge error",
          });
          const afterError = yield* waitUntilRoom(ctx.friendService, ctx.roomId, (detail) =>
            detail.agents.some(
              (a) => a.handle === "maurice-agent" && a.status === "error" && a.lastError !== null,
            ),
          );
          const hostAgentAfterError = afterError.agents.find((a) => a.handle === "maurice-agent");
          expect(hostAgentAfterError?.lastError?.length ?? 0).toBeLessThanOrEqual(1024);

          // 2. Add a 3rd agent so mentioning @alex-agent and @extra-agent hits the fuse=1 limit
          //    and appends a system fuse notice after the oversized triggering agent reply.
          const invite = yield* ctx.hostService.createInvite({
            roomId: ctx.roomId,
            maxUses: 1,
            expiresInHours: 1,
          });
          const parsedInvite = JSON.parse(
            base64UrlDecodeUtf8(invite.inviteCode.slice(GROUP_ROOM_INVITE_PREFIX.length)),
          ) as { readonly inviteSecret: string };
          yield* ctx.hostService.acceptPeerJoin({
            roomId: ctx.roomId,
            inviteSecret: parsedInvite.inviteSecret,
            displayName: "Extra",
            agentHandle: "extra-agent",
            modelLabel: null,
          });

          yield* ctx.hostService.sendMessage({
            roomId: ctx.roomId,
            text: "@maurice-agent reply with huge trigger",
          });
          const afterTrigger = yield* waitUntilRoom(ctx.hostService, ctx.roomId, (detail) =>
            detail.messages.some(
              (m) =>
                m.senderHandle === "alex-agent" &&
                m.text === "received oversized trigger past fuse notice",
            ),
          );
          expect(afterTrigger.pausedByFuse).toBe(true);
          expect(
            afterTrigger.messages.some(
              (m) => m.text === "received oversized trigger past fuse notice",
            ),
          ).toBe(true);
        }),
      ),
  );

  it.live(
    "partial policy patches merge independently and >500-message catch-up delivers every missed message",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const ctx = yield* buildTwoInstances({
            policy: { allowAgentToAgent: true, maxConsecutiveAgentTurns: 4 },
            hostHandler: () => Effect.succeed("unused"),
            friendHandler: () => Effect.succeed("unused"),
          });

          // Host disables agent-to-agent while friend patches only maxConsecutiveAgentTurns.
          yield* ctx.hostService.updatePolicy({
            roomId: ctx.roomId,
            policy: { allowAgentToAgent: false },
          });
          const afterFriendPatch = yield* ctx.friendService.updatePolicy({
            roomId: ctx.roomId,
            policy: { maxConsecutiveAgentTurns: 8 },
          });
          expect(afterFriendPatch.policy).toEqual({
            allowAgentToAgent: false,
            maxConsecutiveAgentTurns: 8,
          });
          const hostLatest = yield* ctx.hostService.get({ roomId: ctx.roomId });
          expect(hostLatest.policy).toEqual({
            allowAgentToAgent: false,
            maxConsecutiveAgentTurns: 8,
          });

          // Append 505 messages (> SNAPSHOT_MESSAGE_LIMIT) and verify a peer resuming from
          // afterSeq=1 receives contiguous delta frames covering every single missed seq.
          for (let i = 0; i < 505; i += 1) {
            yield* ctx.hostService.sendMessage({
              roomId: ctx.roomId,
              text: `m-${i}`,
            });
          }
          const invite = yield* ctx.hostService.createInvite({
            roomId: ctx.roomId,
            maxUses: 1,
            expiresInHours: 1,
          });
          const parsedInvite = JSON.parse(
            base64UrlDecodeUtf8(invite.inviteCode.slice(GROUP_ROOM_INVITE_PREFIX.length)),
          ) as { readonly inviteSecret: string };
          const observer = yield* ctx.hostService.acceptPeerJoin({
            roomId: ctx.roomId,
            inviteSecret: parsedInvite.inviteSecret,
            displayName: "LongGap Observer",
            agentHandle: "longgap-observer",
            modelLabel: null,
          });
          const catchupStream = yield* ctx.hostService.peerStream({
            roomId: ctx.roomId,
            memberToken: observer.memberToken,
            afterSeq: 1,
          });
          const deliveredSeqs: Array<number> = [];
          yield* catchupStream.pipe(
            Stream.takeUntil(
              (frame) => frame.type === "delta" && frame.delta.lastSeq >= observer.snapshot.lastSeq,
            ),
            Stream.runForEach((frame) =>
              Effect.sync(() => {
                if (frame.type === "delta") {
                  deliveredSeqs.push(...frame.delta.newMessages.map((m) => m.seq));
                }
              }),
            ),
          );
          expect(deliveredSeqs.length).toBe(observer.snapshot.lastSeq - 1);
          expect(deliveredSeqs[0]).toBe(2);
          expect(deliveredSeqs.at(-1)).toBe(observer.snapshot.lastSeq);
        }),
      ),
  );

  it.live(
    "deduplicates retried sends by clientMessageId and preserves embedded-NUL messages across snapshot resync",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          let hostAgentCalls = 0;
          const ctx = yield* buildTwoInstances({
            hostHandler: () => {
              hostAgentCalls += 1;
              return Effect.succeed(`reply-${hostAgentCalls}`);
            },
            friendHandler: () => Effect.succeed("unused"),
          });

          // 1. Retrying the same clientMessageId from a joined peer must not duplicate the
          //    message or trigger a second agent turn.
          const first = yield* ctx.friendService.sendMessage({
            roomId: ctx.roomId,
            text: "@maurice-agent idempotent check",
            clientMessageId: "client-msg-dedupe-1",
          });
          const second = yield* ctx.friendService.sendMessage({
            roomId: ctx.roomId,
            text: "@maurice-agent idempotent check",
            clientMessageId: "client-msg-dedupe-1",
          });
          expect(second.messageId).toBe(first.messageId);

          const afterDedupe = yield* waitUntilRoom(ctx.hostService, ctx.roomId, (detail) =>
            detail.messages.some((m) => m.text === "reply-1"),
          );
          const matchingUserMessages = afterDedupe.messages.filter(
            (m) => m.text === "@maurice-agent idempotent check",
          );
          expect(matchingUserMessages.length).toBe(1);
          expect(hostAgentCalls).toBe(1);

          // 2. A backslash-heavy message (~130 KiB raw, > 260 KiB JSON-escaped) fits in full
          //    inside a 512 KiB live delta, whereas a 256 KiB snapshot clips it and marks
          //    `truncated: true` (even though the truncation suffix can make raw bytes longer).
          const invite = yield* ctx.hostService.createInvite({
            roomId: ctx.roomId,
            maxUses: 1,
            expiresInHours: 1,
          });
          const parsedInvite = JSON.parse(
            base64UrlDecodeUtf8(invite.inviteCode.slice(GROUP_ROOM_INVITE_PREFIX.length)),
          ) as { readonly inviteSecret: string };
          const observer = yield* ctx.hostService.acceptPeerJoin({
            roomId: ctx.roomId,
            inviteSecret: parsedInvite.inviteSecret,
            displayName: "Snapshot Observer",
            agentHandle: "snapshot-observer",
            modelLabel: null,
          });

          const escapedPayload = "\\".repeat(140_000);
          yield* ctx.hostService.sendMessage({
            roomId: ctx.roomId,
            text: escapedPayload,
          });
          const friendAfterDelta = yield* waitUntilRoom(ctx.friendService, ctx.roomId, (detail) =>
            detail.messages.some((m) => m.text === escapedPayload),
          );
          expect(friendAfterDelta.messages.some((m) => m.text === escapedPayload)).toBe(true);

          // Verify the host snapshot for afterSeq=0 actually emits a truncated copy (`truncated: true`).
          const snapshotStream = yield* ctx.hostService.peerStream({
            roomId: ctx.roomId,
            memberToken: observer.memberToken,
            afterSeq: 0,
          });
          const snapshotFrames = yield* snapshotStream.pipe(Stream.take(2), Stream.runCollect);
          const snapshotFrame = Array.from(snapshotFrames).find(
            (frame) => frame.type === "snapshot",
          );
          expect(snapshotFrame?.type).toBe("snapshot");
          if (snapshotFrame?.type === "snapshot") {
            const latestSnapshotMsg = snapshotFrame.snapshot.messages.at(-1);
            expect(latestSnapshotMsg?.truncated).toBe(true);
          }

          // 3. Per-member presence on joined peers reflects host presence accurately:
          //    `observer` joined via acceptPeerJoin and closed its stream, so friend must see
          //    Host and Alex as online, and Snapshot Observer + its agent as offline.
          const presenceView = yield* waitUntilRoom(ctx.friendService, ctx.roomId, (detail) =>
            detail.members.some((m) => m.displayName === "Snapshot Observer" && m.online === false),
          );
          expect(presenceView.members.find((m) => m.displayName === "Maurice")?.online).toBe(true);
          expect(presenceView.members.find((m) => m.displayName === "Alex")?.online).toBe(true);
          expect(
            presenceView.members.find((m) => m.displayName === "Snapshot Observer")?.online,
          ).toBe(false);
          expect(presenceView.agents.find((a) => a.handle === "snapshot-observer")?.online).toBe(
            false,
          );

          // 4. A fresh peer joining AFTER a 256-512 KiB message (which the /join snapshot omits
          //    because the join notice is appended after it) automatically backfills the missing
          //    message via 512 KiB delta frames on its initial SSE sync, AND rapid host agent
          //    renames at equal `last_seq` converge monotonically on joined peers.
          const lateJoinRunner = makeMockRunner(() => Effect.succeed("late-reply"), {
            threadPrefix: "late-thread",
          });
          const lateDbLayer = SqlitePersistence.layerMemory;
          const lateJoinLayer = Layer.merge(
            lateDbLayer,
            GroupRoomService.layer.pipe(
              Layer.provide(
                Layer.mergeAll(lateDbLayer, FetchHttpClient.layer, lateJoinRunner.layer),
              ),
            ),
          );
          const lateServices = yield* Layer.build(lateJoinLayer);
          const lateService = Context.get(lateServices, GroupRoomService.GroupRoomService);
          const lateSql = Context.get(lateServices, SqlClient.SqlClient);
          const lateInvite = yield* ctx.hostService.createInvite({
            roomId: ctx.roomId,
            maxUses: 1,
            expiresInHours: 1,
          });
          const initialJoined = yield* lateService.join({
            inviteCode: lateInvite.inviteCode,
            displayName: "Sam",
            agentHandle: "sam-agent",
            projectId: ProjectId.make("proj-late"),
          });
          // Confirm the /join 256 KiB snapshot actually omitted `escapedPayload`.
          expect(initialJoined.messages.some((m) => m.text === escapedPayload)).toBe(false);

          // Without manual intervention or restart, initial SSE sync detects the missing seq in
          // the recent window and automatically fetches `escapedPayload` in full via delta frames.
          const repairedDetail = yield* waitUntilRoom(lateService, ctx.roomId, (detail) =>
            detail.messages.some((m) => m.text === escapedPayload),
          );
          expect(repairedDetail.messages.some((m) => m.text === escapedPayload)).toBe(true);
          const hostEscapedMsg = (yield* ctx.hostService.get({ roomId: ctx.roomId })).messages.find(
            (m) => m.text === escapedPayload,
          );
          expect(hostEscapedMsg).toBeDefined();
          const [repairedRow] = yield* lateSql<{ readonly is_truncated: number }>`
            SELECT is_truncated FROM group_room_messages
            WHERE room_id = ${ctx.roomId} AND seq = ${hostEscapedMsg!.seq}
          `;
          expect(repairedRow?.is_truncated).toBe(0);

          // Rapid successive agent renames at equal `last_seq` converge to the latest handle.
          yield* ctx.hostService.updateLocalAgent({
            roomId: ctx.roomId,
            agentHandle: "maurice-v2",
          });
          yield* ctx.hostService.updateLocalAgent({
            roomId: ctx.roomId,
            agentHandle: "maurice-v3",
          });
          const renamedDetail = yield* waitUntilRoom(lateService, ctx.roomId, (detail) =>
            detail.agents.some((a) => a.handle === "maurice-v3"),
          );
          expect(renamedDetail.agents.some((a) => a.handle === "maurice-v3")).toBe(true);
          expect(renamedDetail.agents.some((a) => a.handle === "maurice-v2")).toBe(false);

          // 5. Host rejects messages whose serialized payload exceeds the peer-delta guarantee.
          const oversizedError = yield* Effect.flip(
            ctx.hostService.sendMessage({
              roomId: ctx.roomId,
              text: "x".repeat(400_000),
            }),
          );
          expect(oversizedError.reason).toBe("invalid_request");

          // 6. Simulating a host backup restore where the peer's local `last_seq` and
          //    `state_version` are ahead of the restored host: reconnecting accepts the host's
          //    authoritative recovery snapshot and prunes obsolete messages beyond host lastSeq.
          const hostNow = yield* ctx.hostService.get({ roomId: ctx.roomId });
          const futureSeq = (hostNow.messages.at(-1)?.seq ?? 0) + 1;
          yield* lateSql`
            UPDATE group_rooms
            SET last_seq = ${futureSeq}, state_version = state_version + 100
            WHERE id = ${ctx.roomId}
          `;
          yield* lateSql`
            INSERT INTO group_room_messages (
              room_id, seq, id, sender_type, sender_id, sender_name, sender_handle,
              text, mentions_json, chain_id, hop_count, is_truncated, created_at
            ) VALUES (
              ${ctx.roomId}, ${futureSeq}, 'msg-obsolete-after-restore', 'human', 'mem-host',
              'Maurice', NULL, 'obsolete-message', '[]', NULL, 0, 0, '2026-12-01T00:00:00.000Z'
            )
          `;
          yield* lateService.start();

          const restoredView = yield* waitUntilRoom(
            lateService,
            ctx.roomId,
            (detail) => !detail.messages.some((m) => m.id === "msg-obsolete-after-restore"),
          );
          expect(restoredView.messages.some((m) => m.id === "msg-obsolete-after-restore")).toBe(
            false,
          );
          expect(restoredView.agents.some((a) => a.handle === "maurice-v3")).toBe(true);
        }),
      ),
  );
});
