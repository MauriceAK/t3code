import {
  GroupRoomDispatchId,
  GroupRoomId,
  MessageId,
  ProjectId,
  ProviderInstanceId,
  RunId,
  ThreadId,
  type ModelSelection,
  type OrchestrationV2ServerCommand,
  type RuntimeMode,
} from "@t3tools/contracts";
import { describe, expect, it } from "@effect/vitest";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";

import * as ThreadLaunchService from "../orchestration-v2/ThreadLaunchService.ts";
import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as GroupRoomAgentRunner from "./GroupRoomAgentRunner.ts";

const projectA = ProjectId.make("proj-a");
const modelV1: ModelSelection = {
  instanceId: ProviderInstanceId.make("codex"),
  model: "gpt-6.2-sol",
};
const modelV2: ModelSelection = {
  instanceId: ProviderInstanceId.make("codex"),
  model: "gpt-6.1-sol",
};

describe("GroupRoomAgentRunner orchestration integration", () => {
  it.effect(
    "reconciles changed runtimeMode and modelSelection on existing backing thread before sending",
    () =>
      Effect.gen(function* () {
        const dispatchedCommands: Array<OrchestrationV2ServerCommand> = [];
        let sentModelSelection: ModelSelection | undefined;
        const existingThreadId = ThreadId.make("thread-existing");
        const currentRunId = RunId.make("run-2");

        const mockLaunch = Layer.succeed(ThreadLaunchService.ThreadLaunchService, {
          launch: () => Effect.die("should reuse live thread"),
        } as unknown as ThreadLaunchService.ThreadLaunchService["Service"]);

        const mockManagement = Layer.succeed(ThreadManagementService.ThreadManagementService, {
          getThreadRecords: (_threadId: ThreadId, fields: ReadonlyArray<string>) =>
            Effect.succeed({
              thread: {
                id: existingThreadId,
                projectId: projectA,
                deletedAt: null,
                archivedAt: null,
                runtimeMode: "full-access" as RuntimeMode,
                modelSelection: modelV1,
              },
              messages: fields.includes("messages")
                ? [
                    {
                      id: MessageId.make("m-old"),
                      role: "assistant",
                      runId: RunId.make("run-1"),
                      text: "stale old reply @peer-agent",
                    },
                    {
                      id: MessageId.make("m-new"),
                      role: "assistant",
                      runId: currentRunId,
                      text: "fresh reply under approval-required",
                    },
                  ]
                : [],
            }),
          dispatch: (command: OrchestrationV2ServerCommand) =>
            Effect.sync(() => {
              dispatchedCommands.push(command);
              return { sequence: 1, storedEvents: [] };
            }),
          sendToThread: (input: {
            readonly modelSelection?: ModelSelection;
            readonly messageId?: MessageId;
          }) =>
            Effect.sync(() => {
              sentModelSelection = input.modelSelection;
              return {
                run: {
                  id: currentRunId,
                  userMessageId: input.messageId ?? MessageId.make("room-msg:room-1:disp-1"),
                  status: "running",
                },
              };
            }),
          waitForThread: () =>
            Effect.succeed({
              threadId: existingThreadId,
              run: {
                id: currentRunId,
                userMessageId: MessageId.make("room-msg:room-1:disp-1"),
                status: "completed",
              },
              timedOut: false,
            }),
          interruptThread: () => Effect.succeed({ type: "idle" }),
        } as unknown as ThreadManagementService.ThreadManagementService["Service"]);

        const runnerLayer = GroupRoomAgentRunner.layerFromOrchestration.pipe(
          Layer.provide(Layer.merge(mockLaunch, mockManagement)),
        );

        const result = yield* GroupRoomAgentRunner.GroupRoomAgentRunner.pipe(
          Effect.flatMap((runner) =>
            runner.runTurn({
              roomId: GroupRoomId.make("room-1"),
              roomTitle: "Pair Room",
              dispatchId: GroupRoomDispatchId.make("disp-1"),
              agentHandle: "maurice-agent",
              promptText: "hello",
              projectId: projectA,
              modelSelection: modelV2,
              runtimeMode: "approval-required",
              backingThreadId: existingThreadId,
            }),
          ),
          Effect.provide(runnerLayer),
        );

        expect(dispatchedCommands.map((cmd) => cmd.type)).toEqual([
          "thread.runtime-mode.set",
          "thread.model-selection.set",
        ]);
        expect(sentModelSelection).toEqual(modelV2);
        expect(result.text).toBe("fresh reply under approval-required");
        expect(result.backingThreadId).toBe(existingThreadId);
      }),
  );

  it.effect(
    "replaces an archived backing thread automatically and never falls back to stale run output",
    () =>
      Effect.gen(function* () {
        const freshThreadId = ThreadId.make("thread-fresh");
        const freshRunId = RunId.make("run-fresh");
        let launchCalls = 0;

        const mockLaunch = Layer.succeed(ThreadLaunchService.ThreadLaunchService, {
          launch: (launchInput: { readonly initialMessage?: { readonly messageId: MessageId } }) =>
            Effect.sync(() => {
              launchCalls += 1;
              return {
                threadId: freshThreadId,
                projection: {
                  runs: [
                    {
                      id: freshRunId,
                      userMessageId: launchInput.initialMessage?.messageId,
                      status: "running",
                    },
                    {
                      id: RunId.make("run-concurrent-later"),
                      userMessageId: MessageId.make("m-concurrent"),
                      status: "running",
                    },
                  ],
                },
                resumed: false,
              };
            }),
        } as unknown as ThreadLaunchService.ThreadLaunchService["Service"]);

        const mockManagement = Layer.succeed(ThreadManagementService.ThreadManagementService, {
          getThreadRecords: (threadId: ThreadId, fields: ReadonlyArray<string>) =>
            Effect.succeed(
              threadId === freshThreadId
                ? {
                    thread: {
                      id: freshThreadId,
                      projectId: projectA,
                      deletedAt: null,
                      archivedAt: null,
                      runtimeMode: "approval-required" as RuntimeMode,
                      modelSelection: modelV1,
                    },
                    messages: fields.includes("messages")
                      ? [
                          {
                            id: MessageId.make("m-other"),
                            role: "assistant",
                            runId: RunId.make("run-unrelated"),
                            text: "must NOT be returned",
                          },
                        ]
                      : [],
                  }
                : {
                    thread: {
                      id: threadId,
                      projectId: projectA,
                      deletedAt: null,
                      archivedAt: "2026-12-22T00:00:00.000Z",
                      runtimeMode: "approval-required" as RuntimeMode,
                      modelSelection: modelV1,
                    },
                    messages: [],
                  },
            ),
          waitForThread: () =>
            Effect.succeed({
              threadId: freshThreadId,
              run: {
                id: freshRunId,
                userMessageId: MessageId.make("room-msg:room-1:disp-2"),
                status: "completed",
              },
              timedOut: false,
            }),
          interruptThread: () => Effect.succeed({ type: "idle" }),
        } as unknown as ThreadManagementService.ThreadManagementService["Service"]);

        const runnerLayer = GroupRoomAgentRunner.layerFromOrchestration.pipe(
          Layer.provide(Layer.merge(mockLaunch, mockManagement)),
        );

        const result = yield* GroupRoomAgentRunner.GroupRoomAgentRunner.pipe(
          Effect.flatMap((runner) =>
            runner.runTurn({
              roomId: GroupRoomId.make("room-1"),
              roomTitle: "Pair Room",
              dispatchId: GroupRoomDispatchId.make("disp-2"),
              agentHandle: "maurice-agent",
              promptText: "hello",
              projectId: projectA,
              modelSelection: modelV1,
              runtimeMode: "approval-required",
              backingThreadId: ThreadId.make("thread-archived"),
            }),
          ),
          Effect.provide(runnerLayer),
        );

        expect(launchCalls).toBe(1);
        expect(result.backingThreadId).toBe(freshThreadId);
        // Since freshRunId produced no assistant message, it must not leak `run-unrelated`.
        expect(result.text).toBe("(Completed with no text output.)");
      }),
  );

  it.effect("immediately interrupts a first-turn run if Stop All fires during launch", () =>
    Effect.gen(function* () {
      const launchedThreadId = ThreadId.make("thread-turn1");
      const launchedRunId = RunId.make("run-turn1");
      let cancelledFlag = false;
      const interrupted: Array<{ readonly threadId: ThreadId; readonly runId?: RunId }> = [];
      let startedNotified = false;

      const mockLaunch = Layer.succeed(ThreadLaunchService.ThreadLaunchService, {
        launch: (launchInput: { readonly initialMessage?: { readonly messageId: MessageId } }) =>
          Effect.sync(() => {
            // Simulate Stop All arriving while launch was in flight.
            cancelledFlag = true;
            return {
              threadId: launchedThreadId,
              projection: {
                runs: [
                  {
                    id: launchedRunId,
                    userMessageId: launchInput.initialMessage?.messageId,
                    status: "running",
                  },
                ],
              },
              resumed: false,
            };
          }),
      } as unknown as ThreadLaunchService.ThreadLaunchService["Service"]);

      const mockManagement = Layer.succeed(ThreadManagementService.ThreadManagementService, {
        interruptThread: (input: { readonly threadId: ThreadId; readonly runId?: RunId }) =>
          Effect.sync(() => {
            interrupted.push({
              threadId: input.threadId,
              ...(input.runId === undefined ? {} : { runId: input.runId }),
            });
            return { type: "interrupt_requested" };
          }),
        waitForThread: () => Effect.die("must not wait after mid-launch cancellation"),
      } as unknown as ThreadManagementService.ThreadManagementService["Service"]);

      const runnerLayer = GroupRoomAgentRunner.layerFromOrchestration.pipe(
        Layer.provide(Layer.merge(mockLaunch, mockManagement)),
      );

      const err = yield* GroupRoomAgentRunner.GroupRoomAgentRunner.pipe(
        Effect.flatMap((runner) =>
          runner.runTurn({
            roomId: GroupRoomId.make("room-1"),
            roomTitle: "Pair Room",
            dispatchId: GroupRoomDispatchId.make("disp-3"),
            agentHandle: "maurice-agent",
            promptText: "hello",
            projectId: projectA,
            modelSelection: modelV1,
            runtimeMode: "approval-required",
            backingThreadId: null,
            isCancelled: () => cancelledFlag,
            onTurnStarted: ({ threadId, runId }) =>
              Effect.sync(() => {
                startedNotified = threadId === launchedThreadId && runId === launchedRunId;
              }),
          }),
        ),
        Effect.flip,
        Effect.provide(runnerLayer),
      );

      expect(startedNotified).toBe(true);
      expect(interrupted).toEqual([{ threadId: launchedThreadId, runId: launchedRunId }]);
      expect(err.message).toContain("Turn cancelled");
    }),
  );

  it.effect(
    "still interrupts the launched provider run when the runner fiber is interrupted mid-launch or mid-wait",
    () =>
      Effect.gen(function* () {
        const launchedThreadId = ThreadId.make("thread-interrupt");
        const launchedRunId = RunId.make("run-interrupt");
        const waitEntered = yield* Deferred.make<void>();
        const neverFinishes = yield* Deferred.make<never>();
        const interrupted: Array<{ readonly threadId: ThreadId; readonly runId?: RunId }> = [];

        const mockLaunch = Layer.succeed(ThreadLaunchService.ThreadLaunchService, {
          launch: (launchInput: { readonly initialMessage?: { readonly messageId: MessageId } }) =>
            Effect.succeed({
              threadId: launchedThreadId,
              projection: {
                runs: [
                  {
                    id: launchedRunId,
                    userMessageId: launchInput.initialMessage?.messageId,
                    status: "running",
                  },
                  {
                    id: RunId.make("run-concurrent-other"),
                    userMessageId: MessageId.make("m-other-user"),
                    status: "running",
                  },
                ],
              },
              resumed: false,
            }),
        } as unknown as ThreadLaunchService.ThreadLaunchService["Service"]);

        const mockManagement = Layer.succeed(ThreadManagementService.ThreadManagementService, {
          waitForThread: () =>
            Deferred.succeed(waitEntered, undefined).pipe(
              Effect.andThen(Deferred.await(neverFinishes)),
            ),
          interruptThread: (input: { readonly threadId: ThreadId; readonly runId?: RunId }) =>
            Effect.sync(() => {
              interrupted.push({
                threadId: input.threadId,
                ...(input.runId === undefined ? {} : { runId: input.runId }),
              });
              return { type: "interrupt_requested" };
            }),
        } as unknown as ThreadManagementService.ThreadManagementService["Service"]);

        const runnerLayer = GroupRoomAgentRunner.layerFromOrchestration.pipe(
          Layer.provide(Layer.merge(mockLaunch, mockManagement)),
        );

        const fiber = yield* GroupRoomAgentRunner.GroupRoomAgentRunner.pipe(
          Effect.flatMap((runner) =>
            runner.runTurn({
              roomId: GroupRoomId.make("room-1"),
              roomTitle: "Pair Room",
              dispatchId: GroupRoomDispatchId.make("disp-4"),
              agentHandle: "maurice-agent",
              promptText: "hello",
              projectId: projectA,
              modelSelection: modelV1,
              runtimeMode: "approval-required",
              backingThreadId: null,
            }),
          ),
          Effect.provide(runnerLayer),
          Effect.forkChild,
        );

        yield* Deferred.await(waitEntered);
        yield* Fiber.interrupt(fiber);

        expect(interrupted).toEqual([{ threadId: launchedThreadId, runId: launchedRunId }]);
      }),
  );

  it.effect(
    "attaches to an existing run via resumeRun without submitting a duplicate turn on peer restart",
    () =>
      Effect.gen(function* () {
        const existingThreadId = ThreadId.make("thread-resumed");
        const existingRunId = RunId.make("run-resumed");

        const mockLaunch = Layer.succeed(ThreadLaunchService.ThreadLaunchService, {
          launch: () => Effect.die("must not launch a duplicate thread when resuming"),
        } as unknown as ThreadLaunchService.ThreadLaunchService["Service"]);

        const mockManagement = Layer.succeed(ThreadManagementService.ThreadManagementService, {
          sendToThread: () => Effect.die("must not submit a duplicate turn when resuming"),
          waitForThread: () =>
            Effect.succeed({
              threadId: existingThreadId,
              run: {
                id: existingRunId,
                userMessageId: MessageId.make("room-msg:room-1:disp-resume"),
                status: "completed",
              },
              timedOut: false,
            }),
          getThreadRecords: () =>
            Effect.succeed({
              thread: {
                id: existingThreadId,
                projectId: projectA,
                deletedAt: null,
                archivedAt: null,
                runtimeMode: "approval-required" as RuntimeMode,
                modelSelection: modelV1,
              },
              messages: [
                {
                  id: MessageId.make("m-resumed"),
                  role: "assistant",
                  runId: existingRunId,
                  text: "    @peer-agent indented code reply   \n",
                },
              ],
            }),
        } as unknown as ThreadManagementService.ThreadManagementService["Service"]);

        const runnerLayer = GroupRoomAgentRunner.layerFromOrchestration.pipe(
          Layer.provide(Layer.merge(mockLaunch, mockManagement)),
        );

        const result = yield* GroupRoomAgentRunner.GroupRoomAgentRunner.pipe(
          Effect.flatMap((runner) =>
            runner.runTurn({
              roomId: GroupRoomId.make("room-1"),
              roomTitle: "Pair Room",
              dispatchId: GroupRoomDispatchId.make("disp-resume"),
              agentHandle: "maurice-agent",
              promptText: "hello",
              projectId: projectA,
              modelSelection: modelV1,
              runtimeMode: "approval-required",
              backingThreadId: existingThreadId,
              resumeRun: { threadId: existingThreadId, runId: existingRunId },
            }),
          ),
          Effect.provide(runnerLayer),
        );

        expect(result.text).toBe("    @peer-agent indented code reply");
        expect(result.backingThreadId).toBe(existingThreadId);
      }),
  );
});
