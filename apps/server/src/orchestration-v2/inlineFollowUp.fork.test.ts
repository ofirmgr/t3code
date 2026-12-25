import { assert, describe, it } from "@effect/vitest";
import {
  CommandId,
  EnvironmentId,
  MessageId,
  NodeId,
  ProjectId,
  ProviderThreadId,
  ProviderTurnId,
  RunAttemptId,
  RunId,
  ScheduledTaskId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2ProviderThread } from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";

import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";
import { CodexProviderCapabilities } from "./Adapters/CodexAdapterSupport.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as ProviderSessionManager from "./ProviderSessionManager.ts";

describe("RunExecutionService inline follow-up suggestions", () => {
  const inlineDriver = ProviderDriverKind.make("antigravity");
  const inlineInstanceId = ProviderInstanceId.make("antigravity");
  const inlineModel = { instanceId: inlineInstanceId, model: "gemini" };
  const projectId = ProjectId.make("project:inline-followup");

  const makeInlineFollowUpHarness = (seenInlinePolicies: Array<boolean | undefined>) => {
    let turnCounter = 0;
    const adapter = {
      instanceId: inlineInstanceId,
      driver: inlineDriver,
      getCapabilities: () => Effect.succeed(CodexProviderCapabilities),
      planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" as const }),
      openSession: (sessionInput) =>
        Effect.gen(function* () {
          const eventQueue = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterEvent>();
          const emitReplyAndFinish = (input: {
            readonly threadId: ThreadId;
            readonly runId: RunId;
            readonly runOrdinal: number;
            readonly providerTurnOrdinal: number;
            readonly attemptId: RunAttemptId;
            readonly rootNodeId: NodeId;
            readonly providerThread: OrchestrationV2ProviderThread;
            readonly runtimePolicy: ProviderAdapter.ProviderAdapterRuntimePolicy;
            readonly interrupt?: boolean;
          }) =>
            Effect.gen(function* () {
              seenInlinePolicies.push(input.runtimePolicy.inlineFollowUpSuggestions);
              const providerTurnId = ProviderTurnId.make(`provider-turn:followup:${++turnCounter}`);
              const now = yield* DateTime.now;
              yield* Queue.offer(eventQueue, {
                type: "provider_turn.updated",
                driver: inlineDriver,
                threadId: input.threadId,
                providerTurn: {
                  id: providerTurnId,
                  providerThreadId: input.providerThread.id,
                  nodeId: input.rootNodeId,
                  runAttemptId: input.attemptId,
                  nativeTurnRef: null,
                  ordinal: input.providerTurnOrdinal,
                  status: "running",
                  startedAt: now,
                  completedAt: null,
                },
              });
              if (!input.interrupt) {
                yield* Queue.offer(eventQueue, {
                  type: "message.updated",
                  driver: inlineDriver,
                  message: {
                    id: MessageId.make(`assistant:followup:${turnCounter}`),
                    threadId: input.threadId,
                    runId: input.runId,
                    nodeId: input.rootNodeId,
                    role: "assistant",
                    text: "Here is the summary.\n:codex-followup[Run the full suite]",
                    attachments: [],
                    streaming: false,
                    createdBy: "agent",
                    creationSource: "provider",
                    createdAt: now,
                    updatedAt: now,
                  },
                });
              }
              yield* Queue.offer(eventQueue, {
                type: "turn.terminal",
                driver: inlineDriver,
                providerThreadId: input.providerThread.id,
                providerTurnId,
                runOrdinal: input.runOrdinal,
                status: input.interrupt ? "interrupted" : "completed",
                failure: null,
                threadDisposition: "reusable",
              });
              return {
                providerThreadId: input.providerThread.id,
                providerTurnId,
                nativeTurnRef: null,
              };
            });
          const now = yield* DateTime.now;
          const runtime: Partial<ProviderAdapter.ProviderAdapterSessionRuntime> = {
            instanceId: inlineInstanceId,
            driver: inlineDriver,
            providerSessionId: sessionInput.providerSessionId,
            providerSession: {
              id: sessionInput.providerSessionId,
              driver: inlineDriver,
              providerInstanceId: inlineInstanceId,
              status: "ready",
              cwd: sessionInput.runtimePolicy.cwd ?? process.cwd(),
              model: inlineModel.model,
              capabilities: CodexProviderCapabilities,
              createdAt: now,
              updatedAt: now,
              lastError: null,
            },
            events: Stream.fromQueue(eventQueue),
            ensureThread: (input) =>
              Effect.succeed({
                id:
                  input.existingProviderThread?.id ??
                  ProviderThreadId.make(`provider-thread:${input.threadId}`),
                driver: inlineDriver,
                providerInstanceId: inlineInstanceId,
                providerSessionId: sessionInput.providerSessionId,
                appThreadId: input.threadId,
                ownerNodeId: null,
                nativeThreadRef: {
                  driver: inlineDriver,
                  nativeId: `native:${input.threadId}`,
                  strength: "strong",
                },
                nativeConversationHeadRef: null,
                status: "active",
                firstRunOrdinal: null,
                lastRunOrdinal: null,
                handoffIds: [],
                forkedFrom: null,
                createdAt: now,
                updatedAt: now,
              } satisfies OrchestrationV2ProviderThread),
            resumeThread: (input) => Effect.succeed(input.providerThread),
            startTurn: (input) =>
              emitReplyAndFinish({ ...input, interrupt: input.message.text === "interrupt-me" }),
            resumeTurn: (input) => emitReplyAndFinish(input),
          };
          return runtime as ProviderAdapter.ProviderAdapterSessionRuntime;
        }),
    } as ProviderAdapter.ProviderAdapter["Service"];

    return ProviderReplayHarness.layerWithRegistry(
      { name: "inline-followup" },
      ProviderAdapterRegistry.layerFromAdapters([adapter]),
      {
        settings: {
          promptSuggestionsEnabled: true,
          inlinePromptSuggestionsEnabled: true,
          providerInstances: {
            [inlineInstanceId]: { driver: inlineDriver, enabled: true },
          },
        },
      },
    );
  };

  it.live(
    "strips and publishes inline follow-ups on resumed and background-continuation root runs",
    () => {
      const seenInlinePolicies: Array<boolean | undefined> = [];
      return Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const providerSessions = yield* ProviderSessionManager.ProviderSessionManagerV2;
        const threadId = ThreadId.make("thread:inline-followup:root");

        yield* orchestrator.dispatch({
          type: "thread.create",
          commandId: CommandId.make("cmd:inline-followup:create"),
          threadId,
          projectId,
          title: "Follow-up root",
          modelSelection: inlineModel,
          runtimeMode: "full-access",
          interactionMode: "default",
          branch: null,
          worktreePath: null,
          createdBy: "user",
          creationSource: "web",
        });

        const dispatchAndRun = (input: {
          readonly key: string;
          readonly createdBy: "user" | "agent";
          readonly creationSource: "web" | "provider" | "server";
          readonly manualContinuationOfRunId?: RunId;
          readonly expectedStatus?: "completed" | "interrupted";
        }) =>
          Effect.gen(function* () {
            const expectedStatus = input.expectedStatus ?? "completed";
            const messageId = MessageId.make(`msg:inline-followup:${input.key}`);
            yield* orchestrator.dispatch({
              type: "message.dispatch",
              commandId: CommandId.make(`cmd:inline-followup:${input.key}`),
              threadId,
              messageId,
              text: input.key,
              attachments: [],
              dispatchMode: { type: "start_immediately" },
              createdBy: input.createdBy,
              creationSource: input.creationSource,
              ...(input.manualContinuationOfRunId === undefined
                ? {}
                : { manualContinuationOfRunId: input.manualContinuationOfRunId }),
            });
            const projection = yield* orchestrator.getThreadProjection(threadId);
            const run = projection.runs.find((candidate) => candidate.userMessageId === messageId)!;
            const settled = orchestrator.streamDomainEventsFrom(0).pipe(
              Stream.filter(
                (event) =>
                  event.type === "run.updated" &&
                  event.runId === run.id &&
                  event.payload.status === expectedStatus,
              ),
              Stream.runHead,
            );
            yield* settled.pipe(Effect.timeoutOption("2 seconds"));
            const after = yield* orchestrator.getThreadProjection(threadId);
            const settledRun = after.runs.find((candidate) => candidate.id === run.id);
            assert.equal(settledRun?.status, expectedStatus, `${input.key}: ${settledRun?.status}`);
            const reply = after.messages.find(
              (message) => message.runId === run.id && message.role === "assistant",
            );
            const suggestion =
              expectedStatus === "completed"
                ? yield* providerSessions.subscribePromptSuggestion(threadId).pipe(
                    Stream.filter((entry) => entry?.runId === run.id),
                    Stream.runHead,
                    Effect.timeoutOption("2 seconds"),
                    Effect.map((entry) => Option.getOrUndefined(Option.flatten(entry))),
                  )
                : undefined;
            return { runId: run.id, replyText: reply?.text, suggestion };
          });

        const userTurn = yield* dispatchAndRun({
          key: "user-turn",
          createdBy: "user",
          creationSource: "web",
        });
        assert.equal(seenInlinePolicies.at(-1), true);
        assert.equal(userTurn.replyText, "Here is the summary.\n");
        assert.equal(userTurn.suggestion?.runId, userTurn.runId);
        assert.equal(userTurn.suggestion?.text, "Run the full suite");

        const backgroundContinuation = yield* dispatchAndRun({
          key: "background-continuation",
          createdBy: "agent",
          creationSource: "server",
        });
        assert.equal(seenInlinePolicies.at(-1), undefined);
        assert.equal(backgroundContinuation.replyText, "Here is the summary.\n");
        assert.equal(backgroundContinuation.suggestion?.runId, backgroundContinuation.runId);
        assert.equal(backgroundContinuation.suggestion?.text, "Run the full suite");

        const interruptedTurn = yield* dispatchAndRun({
          key: "interrupt-me",
          createdBy: "user",
          creationSource: "web",
          expectedStatus: "interrupted",
        });

        const resumedTurn = yield* dispatchAndRun({
          key: "manual-resume",
          createdBy: "user",
          creationSource: "web",
          manualContinuationOfRunId: interruptedTurn.runId,
        });
        assert.equal(seenInlinePolicies.at(-1), undefined);
        assert.equal(resumedTurn.replyText, "Here is the summary.\n");
        assert.equal(resumedTurn.suggestion?.runId, resumedTurn.runId);
        assert.equal(resumedTurn.suggestion?.text, "Run the full suite");
      }).pipe(Effect.provide(makeInlineFollowUpHarness(seenInlinePolicies)));
    },
  );

  it.live(
    "strips inline follow-ups without publishing on scheduled, delegated, and workflow runs",
    () => {
      const seenInlinePolicies: Array<boolean | undefined> = [];
      return Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const providerSessions = yield* ProviderSessionManager.ProviderSessionManagerV2;

        const runSuppressed = (input: {
          readonly key: string;
          readonly scheduledTaskId?: ScheduledTaskId;
          readonly delegated?: boolean;
          readonly workflow?: boolean;
        }) =>
          Effect.gen(function* () {
            const threadId = ThreadId.make(`thread:inline-followup:${input.key}`);
            yield* orchestrator.dispatch({
              type: "thread.create",
              commandId: CommandId.make(`cmd:inline-followup:create:${input.key}`),
              threadId,
              projectId,
              title: input.key,
              modelSelection: inlineModel,
              runtimeMode: "full-access",
              interactionMode: "default",
              branch: null,
              worktreePath: null,
              createdBy: "user",
              creationSource: "web",
              ...(input.delegated
                ? {
                    linkOrigin: {
                      sessionId: "link:1",
                      label: "Peer",
                    },
                    delegatedFrom: {
                      environmentId: EnvironmentId.make("env:parent"),
                      threadId: ThreadId.make("thread:parent"),
                      title: "Parent",
                    },
                  }
                : {}),
              ...(input.workflow
                ? {
                    workflowRun: {
                      environmentId: EnvironmentId.make("env:workflow"),
                      runId: "wf-run:1",
                      workflow: "ci",
                      step: "review",
                    },
                  }
                : {}),
            });
            const messageId = MessageId.make(`msg:inline-followup:${input.key}`);
            yield* orchestrator.dispatch({
              type: "message.dispatch",
              commandId: CommandId.make(`cmd:inline-followup:send:${input.key}`),
              threadId,
              messageId,
              text: input.key,
              attachments: [],
              dispatchMode: { type: "start_immediately" },
              createdBy: "user",
              creationSource: "web",
              ...(input.scheduledTaskId === undefined
                ? {}
                : { scheduledTaskId: input.scheduledTaskId }),
            });
            const projection = yield* orchestrator.getThreadProjection(threadId);
            const run = projection.runs.find((candidate) => candidate.userMessageId === messageId)!;
            const completed = orchestrator.streamDomainEventsFrom(0).pipe(
              Stream.filter(
                (event) =>
                  event.type === "run.updated" &&
                  event.runId === run.id &&
                  event.payload.status === "completed",
              ),
              Stream.runHead,
            );
            yield* completed.pipe(Effect.timeoutOption("2 seconds"));
            yield* Effect.yieldNow;
            const after = yield* orchestrator.getThreadProjection(threadId);
            const settledRun = after.runs.find((candidate) => candidate.id === run.id);
            assert.equal(settledRun?.status, "completed");
            const reply = after.messages.find(
              (message) => message.runId === run.id && message.role === "assistant",
            );
            const suggestion = yield* Stream.runHead(
              providerSessions.subscribePromptSuggestion(threadId),
            ).pipe(Effect.map(Option.getOrUndefined));
            return { replyText: reply?.text, suggestion };
          });

        const scheduled = yield* runSuppressed({
          key: "scheduled",
          scheduledTaskId: ScheduledTaskId.make("sched:1"),
        });
        assert.equal(seenInlinePolicies.at(-1), undefined);
        assert.equal(scheduled.replyText, "Here is the summary.\n");
        assert.isNull(scheduled.suggestion);

        const delegated = yield* runSuppressed({ key: "delegated", delegated: true });
        assert.equal(seenInlinePolicies.at(-1), undefined);
        assert.equal(delegated.replyText, "Here is the summary.\n");
        assert.isNull(delegated.suggestion);

        const workflow = yield* runSuppressed({ key: "workflow", workflow: true });
        assert.equal(seenInlinePolicies.at(-1), undefined);
        assert.equal(workflow.replyText, "Here is the summary.\n");
        assert.isNull(workflow.suggestion);
      }).pipe(Effect.provide(makeInlineFollowUpHarness(seenInlinePolicies)));
    },
  );
});
