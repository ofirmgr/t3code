import { assert, describe, it } from "@effect/vitest";
import {
  CommandId,
  EnvironmentId,
  MessageId,
  NodeId,
  type OrchestrationV2ProviderThread,
  type OrchestrationV2Run,
  type OrchestrationV2Subagent,
  type OrchestrationV2TurnItem,
  PlanId,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ProviderThreadId,
  ProviderTurnId,
  RunAttemptId,
  RunId,
  ScheduledTaskId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts";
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
import { makeTurnUsageCheckpoints } from "./turnUsageCheckpoints.ts";

import {
  makeProviderEventRoutingState,
  makeProviderSnapshotFilter,
  type ProviderEventRouteIdentity,
  type ProviderEventRoutingState,
  routeProviderEvent,
  selectInheritedBackgroundTurnItems,
} from "./RunExecutionService.ts";

type Event = ProviderAdapter.ProviderAdapterEvent;
type WorkflowAgent = NonNullable<OrchestrationV2Subagent["workflow"]>["agents"][number];

const driver = ProviderDriverKind.make("codex");
const providerInstanceId = ProviderInstanceId.make("codex");
const at = DateTime.makeUnsafe(0);

const identityFor = (key: string, attempt = "1"): ProviderEventRouteIdentity => ({
  threadId: ThreadId.make(`thread:${key}`),
  runId: RunId.make(`run:${key}`),
  attemptId: RunAttemptId.make(`attempt:${key}:${attempt}`),
  providerThreadId: ProviderThreadId.make(`provider-thread:${key}`),
});

/** Whether `identity`'s run accepts `event`, and the routing state after it. */
const route = (
  event: Event,
  identity: ProviderEventRouteIdentity,
  state: ProviderEventRoutingState,
) => routeProviderEvent(event, identity, state);
const accepts = (
  event: Event,
  identity: ProviderEventRouteIdentity,
  state: ProviderEventRoutingState,
) => route(event, identity, state)[0];

const rootTerminal = (
  identity: ProviderEventRouteIdentity,
  providerTurnId: ProviderTurnId,
): Event => ({
  type: "turn.terminal",
  driver,
  providerThreadId: identity.providerThreadId,
  providerTurnId,
  runOrdinal: 1,
  status: "completed",
  failure: null,
  threadDisposition: "reusable",
});

const providerTurn = (input: {
  readonly id: ProviderTurnId;
  readonly providerThreadId: ProviderThreadId;
  readonly runAttemptId: RunAttemptId | null;
  readonly status: "running" | "interrupted";
  readonly threadId?: ThreadId;
}): Event => ({
  type: "provider_turn.updated",
  driver,
  ...(input.threadId === undefined ? {} : { threadId: input.threadId }),
  providerTurn: {
    id: input.id,
    providerThreadId: input.providerThreadId,
    nodeId: NodeId.make(`node:${input.id}`),
    runAttemptId: input.runAttemptId,
    nativeTurnRef: null,
    ordinal: 1,
    status: input.status,
    startedAt: at,
    completedAt: null,
  },
});

it("checkpoints only counters of an unviewed running turn and flushes the latest before settlement", () => {
  const usage = makeTurnUsageCheckpoints();
  const root = identityFor("usage");
  const first = providerTurn({
    id: ProviderTurnId.make("turn"),
    providerThreadId: root.providerThreadId,
    runAttemptId: root.attemptId,
    status: "running",
  });
  assert(first.type === "provider_turn.updated");
  const update = (usedTokens: number, model = "original") => ({
    ...first,
    providerTurn: {
      ...first.providerTurn,
      model,
      tokenUsage: { usedTokens, updatedAt: DateTime.formatIso(at) },
    },
  });
  assert.isFalse(usage.offer(update(1), 0, false).hold);
  assert.isTrue(usage.offer(update(2), 1, false).hold);
  const deadline = usage.dueAt();
  assert.isTrue(usage.offer(update(3), 2, false).hold);
  assert.isUndefined(usage.takeDue(deadline - 1));
  assert.deepEqual(usage.takeDue(deadline), update(3));
  assert.isFalse(usage.offer(update(4), deadline + 1, true).hold);
  assert.isFalse(usage.offer(update(5, "changed"), deadline + 2, false).hold);
  assert.isTrue(usage.offer(update(6, "changed"), deadline + 3, false).hold);
  assert.deepEqual(
    usage.offer(
      { ...first, providerTurn: { ...first.providerTurn, status: "interrupted" } },
      deadline + 4,
      false,
    ).flush,
    update(6, "changed"),
  );
  assert.isUndefined(usage.finish());
});

const assistantMessage = (threadId: ThreadId, runId: RunId | null): Event => ({
  type: "message.updated",
  driver,
  message: {
    id: MessageId.make(`message:${threadId}`),
    threadId,
    runId,
    nodeId: null,
    role: "assistant",
    text: "hello",
    attachments: [],
    streaming: false,
    createdBy: "agent",
    creationSource: "provider",
    createdAt: at,
    updatedAt: at,
  },
});

const childCreated = (child: ThreadId, parent: ThreadId, root: ThreadId): Event => ({
  type: "app_thread.created",
  driver,
  appThread: {
    createdBy: "agent",
    creationSource: "provider",
    id: child,
    projectId: ProjectId.make("project:routing"),
    title: child,
    providerInstanceId,
    modelSelection: { instanceId: providerInstanceId, model: "gpt-5" },
    runtimeMode: "full-access",
    interactionMode: "default",
    branch: null,
    worktreePath: null,
    activeProviderThreadId: null,
    lineage: { parentThreadId: parent, relationshipToParent: "subagent", rootThreadId: root },
    forkedFrom: null,
    createdAt: at,
    updatedAt: at,
    archivedAt: null,
    settledOverride: null,
    settledAt: null,
    lastVisitedAt: null,
    deletedAt: null,
  },
});

const subagent = (input: {
  readonly threadId: ThreadId;
  readonly runId: RunId;
  readonly childThreadId: ThreadId;
  readonly providerThreadId?: ProviderThreadId;
  readonly members?: ReadonlyArray<ThreadId>;
}): OrchestrationV2Subagent => ({
  id: NodeId.make(`node:subagent:${input.childThreadId}`),
  threadId: input.threadId,
  runId: input.runId,
  parentNodeId: NodeId.make(`node:${input.threadId}`),
  origin: "provider_native",
  createdBy: "agent",
  driver,
  providerInstanceId,
  providerThreadId: input.providerThreadId ?? null,
  childThreadId: input.childThreadId,
  nativeTaskRef: null,
  prompt: "Work",
  title: "Work",
  model: null,
  status: "running",
  result: null,
  startedAt: null,
  completedAt: null,
  updatedAt: at,
  ...(input.members === undefined
    ? {}
    : {
        workflow: {
          phases: [],
          agents: input.members.map((childThreadId, index): WorkflowAgent => ({
            index,
            label: "Reviewer",
            state: "running",
            childThreadId,
          })),
        },
      }),
});
const subagentUpdated = (row: OrchestrationV2Subagent): Event => ({
  type: "subagent.updated",
  driver,
  subagent: row,
});

const itemBase = (input: {
  readonly id: TurnItemId;
  readonly threadId: ThreadId;
  readonly runId: RunId;
  readonly status: OrchestrationV2TurnItem["status"];
  readonly providerThreadId?: ProviderThreadId | null;
}) => ({
  id: input.id,
  threadId: input.threadId,
  runId: input.runId,
  nodeId: null,
  providerThreadId: input.providerThreadId ?? null,
  providerTurnId: null,
  nativeItemRef: null,
  parentItemId: null,
  ordinal: 1,
  status: input.status,
  title: null,
  startedAt: at,
  completedAt: null,
  updatedAt: at,
});
const subagentItem = (
  input: Parameters<typeof itemBase>[0] & { readonly childThreadId?: ThreadId },
): OrchestrationV2TurnItem => ({
  ...itemBase(input),
  type: "subagent",
  subagentId: NodeId.make(`node:${input.id}`),
  origin: "provider_native",
  driver,
  providerInstanceId,
  childThreadId: input.childThreadId ?? null,
  prompt: "Work",
  result: null,
});
const reasoningItem = (input: Parameters<typeof itemBase>[0]): OrchestrationV2TurnItem => ({
  ...itemBase(input),
  type: "reasoning",
  text: "thinking",
  streaming: false,
});
const todoItem = (input: Parameters<typeof itemBase>[0]): OrchestrationV2TurnItem => ({
  ...itemBase(input),
  type: "todo_list",
  planId: PlanId.make(`plan:${input.id}`),
  steps: [],
});
const itemUpdated = (turnItem: OrchestrationV2TurnItem): Event => ({
  type: "turn_item.updated",
  driver,
  turnItem,
});

describe("RunExecutionService provider event routing", () => {
  it("routes shared-runtime events only to their owning root run", () => {
    const first = identityFor("shared:first");
    const second = identityFor("shared:second");
    const firstTurnId = ProviderTurnId.make("provider-turn:shared:first");
    const turn = providerTurn({
      id: firstTurnId,
      providerThreadId: first.providerThreadId,
      runAttemptId: first.attemptId,
      status: "running",
      threadId: first.threadId,
    });
    const [firstAccepted, firstAfterTurn] = route(
      turn,
      first,
      makeProviderEventRoutingState({ identity: first, providerTurnId: null }),
    );
    const [secondAccepted, secondAfterTurn] = route(
      turn,
      second,
      makeProviderEventRoutingState({ identity: second, providerTurnId: null }),
    );
    assert.isTrue(firstAccepted);
    assert.isFalse(secondAccepted);
    const message = assistantMessage(first.threadId, first.runId);
    assert.isTrue(accepts(message, first, firstAfterTurn));
    assert.isFalse(accepts(message, second, secondAfterTurn));
    const forward = makeProviderSnapshotFilter(second);
    assert.isTrue(forward(turn));
    assert.isFalse(forward(message));
    assert.isTrue(forward(assistantMessage(second.threadId, second.runId)));
    const terminal = rootTerminal(first, firstTurnId);
    assert.isTrue(accepts(terminal, first, firstAfterTurn));
    assert.isFalse(accepts(terminal, second, secondAfterTurn));
    assert.isTrue(forward(terminal));
    assert.isFalse(forward(message));
  });

  it("routes only enrolled workflow members after the root turn ends", () => {
    const identity = identityFor("late-child");
    const root = identity.threadId;
    const rootTurnId = ProviderTurnId.make("provider-turn:late-child");
    const early = ThreadId.make("thread:late-child:early");
    const late = ThreadId.make("thread:late-child:late");
    const descendant = ThreadId.make("thread:late-child:descendant");
    const member = ThreadId.make("thread:late-child:member");
    const initial = makeProviderEventRoutingState({ identity, providerTurnId: rootTurnId });

    const [earlyAccepted, live] = route(childCreated(early, root, root), identity, initial);
    assert.isTrue(earlyAccepted);
    const [descendantAccepted, withDescendant] = route(
      childCreated(descendant, early, root),
      identity,
      live,
    );
    assert.isTrue(descendantAccepted);
    const [terminalAccepted, ended] = route(
      rootTerminal(identity, rootTurnId),
      identity,
      withDescendant,
    );
    assert.isTrue(terminalAccepted);
    assert.isTrue(ended.ownedThreadIds.has(early));

    // After the root ended, a new direct child is not adopted.
    const [lateAccepted, afterLate] = route(childCreated(late, root, root), identity, ended);
    assert.isFalse(lateAccepted);
    assert.isFalse(afterLate.ownedThreadIds.has(late));
    // Nor is a member nobody enrolled.
    assert.isFalse(accepts(childCreated(member, early, root), identity, ended));

    // A coordinator row from another run does not enroll members for this one.
    const [foreignAccepted, afterForeign] = route(
      subagentUpdated(
        subagent({
          threadId: early,
          runId: RunId.make("run:late-child:other"),
          childThreadId: descendant,
          members: [member],
        }),
      ),
      identity,
      ended,
    );
    assert.isTrue(foreignAccepted);
    assert.isFalse(accepts(childCreated(member, descendant, root), identity, afterForeign));

    // This run's coordinator enrolls the member under exactly that coordinator.
    const [workflowAccepted, afterWorkflow] = route(
      subagentUpdated(
        subagent({
          threadId: root,
          runId: identity.runId,
          childThreadId: early,
          members: [member],
        }),
      ),
      identity,
      ended,
    );
    assert.isTrue(workflowAccepted);
    assert.isFalse(accepts(childCreated(member, root, root), identity, afterWorkflow));
    const [memberAccepted, afterMember] = route(
      childCreated(member, early, root),
      identity,
      afterWorkflow,
    );
    assert.isTrue(memberAccepted);
    assert.isTrue(afterMember.ownedThreadIds.has(member));

    // Other late threads under the coordinator or an unowned parent stay out.
    assert.isFalse(
      accepts(childCreated(ThreadId.make("thread:late-child:stray"), late, root), identity, ended),
    );
    const strayDescendant = ThreadId.make("thread:late-child:stray-descendant");
    const [strayAccepted, afterStray] = route(
      childCreated(strayDescendant, early, root),
      identity,
      afterWorkflow,
    );
    assert.isFalse(strayAccepted);
    assert.isFalse(afterStray.ownedThreadIds.has(strayDescendant));
  });

  it("moves a child thread to the run that shows its subagent now", () => {
    const identity = identityFor("handoff");
    const root = identity.threadId;
    const rootTurnId = ProviderTurnId.make("provider-turn:handoff");
    const resumed = ThreadId.make("thread:handoff:resumed");
    const sibling = ThreadId.make("thread:handoff:sibling");
    const providerThreadOf = (child: ThreadId) => ProviderThreadId.make(`provider-thread:${child}`);
    const childTurn = (child: ThreadId, ordinal: number) =>
      providerTurn({
        id: ProviderTurnId.make(`provider-turn:${child}:${ordinal}`),
        providerThreadId: providerThreadOf(child),
        runAttemptId: null,
        status: "running",
      });
    const nextRun = RunId.make("run:handoff:2");
    const shownBy = (child: ThreadId, runId: RunId) =>
      subagentUpdated(
        subagent({
          threadId: root,
          runId,
          childThreadId: child,
          providerThreadId: providerThreadOf(child),
        }),
      );
    const ended = route(
      rootTerminal(identity, rootTurnId),
      identity,
      makeProviderEventRoutingState({
        identity,
        providerTurnId: rootTurnId,
        relatedThreadIds: [resumed, sibling],
        relatedProviderThreadIds: [providerThreadOf(resumed), providerThreadOf(sibling)],
      }),
    )[1];

    const [childTurnAccepted, withChildTurn] = route(childTurn(resumed, 1), identity, ended);
    assert.isTrue(childTurnAccepted);
    // A newer run now shows the resumed child, so its events leave this run.
    const [movedAccepted, afterMove] = route(shownBy(resumed, nextRun), identity, withChildTurn);
    assert.isFalse(movedAccepted);
    assert.isFalse(accepts(assistantMessage(resumed, null), identity, afterMove));
    assert.isFalse(accepts(childTurn(resumed, 1), identity, afterMove));
    assert.isFalse(accepts(childTurn(resumed, 2), identity, afterMove));
    assert.isTrue(accepts(assistantMessage(sibling, null), identity, afterMove));
    assert.isTrue(accepts(childTurn(sibling, 1), identity, afterMove));
    assert.isTrue(accepts(shownBy(sibling, identity.runId), identity, afterMove));

    // The run that took the child over adopts it once its subagent row arrives.
    const resuming: ProviderEventRouteIdentity = {
      ...identity,
      runId: nextRun,
      attemptId: RunAttemptId.make("attempt:handoff:2"),
    };
    const resumedTurn = ProviderTurnId.make("provider-turn:handoff:2");
    const resumingState = makeProviderEventRoutingState({
      identity: resuming,
      providerTurnId: resumedTurn,
    });
    assert.isFalse(accepts(assistantMessage(resumed, null), resuming, resumingState));
    const take = shownBy(resumed, nextRun);
    const [takeAccepted, afterTake] = route(take, resuming, resumingState);
    assert.isTrue(takeAccepted);
    assert.isTrue(accepts(assistantMessage(resumed, null), resuming, afterTake));

    // The pump sees the whole burst before the run processes the handoff.
    const forward = makeProviderSnapshotFilter(resuming, [sibling], resumedTurn);
    const descendant = ThreadId.make("thread:handoff:descendant");
    assert.isTrue(forward(assistantMessage(sibling, null)));
    assert.isFalse(forward(assistantMessage(resumed, null)));
    assert.isTrue(forward(take));
    assert.isTrue(forward(assistantMessage(resumed, null)));
    assert.isTrue(forward(childCreated(descendant, resumed, root)));
    assert.isTrue(forward(assistantMessage(descendant, null)));
    assert.isTrue(forward(rootTerminal(resuming, resumedTurn)));
    assert.isTrue(forward(assistantMessage(ThreadId.make("thread:other"), null)));
  });

  it("does not route a superseded attempt through a reused provider thread", () => {
    const oldAttempt = identityFor("restart", "old");
    const newAttempt = identityFor("restart", "new");
    const oldTurn = providerTurn({
      id: ProviderTurnId.make("provider-turn:restart:old"),
      providerThreadId: oldAttempt.providerThreadId,
      runAttemptId: oldAttempt.attemptId,
      status: "interrupted",
      threadId: oldAttempt.threadId,
    });
    assert.isFalse(
      accepts(
        oldTurn,
        newAttempt,
        makeProviderEventRoutingState({ identity: newAttempt, providerTurnId: null }),
      ),
    );
  });

  it("routes only exact same-thread background items inherited from settled runs", () => {
    const identity = identityFor("inherited");
    const prior = RunId.make("run:inherited:prior");
    const itemId = TurnItemId.make("turn-item:inherited");
    const initial = makeProviderEventRoutingState({
      identity,
      inheritedBackgroundTurnItems: [{ id: itemId, runId: prior }],
      providerTurnId: null,
    });
    const inherited = { id: itemId, threadId: identity.threadId, runId: prior };
    const running = itemUpdated(subagentItem({ ...inherited, status: "running" }));

    const [runningAccepted, afterRunning] = route(running, identity, initial);
    assert.isTrue(runningAccepted);
    assert.isFalse(
      accepts(
        itemUpdated(
          subagentItem({
            ...inherited,
            runId: RunId.make("run:inherited:other"),
            status: "running",
          }),
        ),
        identity,
        afterRunning,
      ),
    );
    assert.isFalse(
      accepts(
        itemUpdated(
          subagentItem({
            ...inherited,
            id: TurnItemId.make("turn-item:unlisted"),
            status: "running",
          }),
        ),
        identity,
        afterRunning,
      ),
    );
    assert.isFalse(
      accepts(
        itemUpdated(
          subagentItem({
            ...inherited,
            threadId: ThreadId.make("thread:other"),
            status: "running",
          }),
        ),
        identity,
        afterRunning,
      ),
    );
    assert.isFalse(
      accepts(
        itemUpdated(reasoningItem({ ...inherited, status: "running" })),
        identity,
        afterRunning,
      ),
    );

    const [terminalAccepted, afterTerminal] = route(
      itemUpdated(subagentItem({ ...inherited, status: "completed" })),
      identity,
      afterRunning,
    );
    assert.isTrue(terminalAccepted);
    assert.isFalse(
      accepts(running, identity, afterTerminal),
      "a nonterminal replay must not resurrect an inherited terminal",
    );
  });

  it("routes an earlier run's plan rows to this thread's active root turn only", () => {
    const identity = identityFor("earlier-plan");
    const prior = RunId.make("run:earlier-plan:prior");
    const rootTurnId = ProviderTurnId.make("provider-turn:earlier-plan");
    const active = makeProviderEventRoutingState({ identity, providerTurnId: rootTurnId });
    const ended = route(rootTerminal(identity, rootTurnId), identity, active)[1];
    const row: Pick<OrchestrationV2TurnItem, "threadId" | "status"> & { readonly runId: RunId } = {
      threadId: identity.threadId,
      runId: prior,
      status: "running",
    };
    const planRow = itemUpdated(todoItem({ ...row, id: TurnItemId.make("turn-item:plan") }));
    const ordinaryRow = itemUpdated(
      reasoningItem({ ...row, id: TurnItemId.make("turn-item:tool") }),
    );
    const plan = (threadId: ThreadId): Event => ({
      type: "plan.updated",
      driver,
      plan: {
        id: PlanId.make("plan:earlier"),
        threadId,
        runId: prior,
        nodeId: NodeId.make("node:earlier-plan"),
        status: "active",
        kind: "todo_list",
        steps: [],
      },
    });

    assert.isTrue(accepts(planRow, identity, active));
    assert.isTrue(accepts(plan(identity.threadId), identity, active));
    assert.isFalse(accepts(plan(ThreadId.make("thread:earlier-plan:other")), identity, active));
    assert.isFalse(accepts(ordinaryRow, identity, active));
    assert.isFalse(accepts(planRow, identity, ended));
    assert.isFalse(accepts(plan(identity.threadId), identity, ended));
  });

  it("selects only live background items from non-completed settled prior runs", () => {
    const threadId = ThreadId.make("thread:selection");
    const otherThreadId = ThreadId.make("thread:selection:other");
    const providerThreadId = ProviderThreadId.make("provider-thread:selection");
    const run = (
      key: string,
      ordinal: number,
      status: OrchestrationV2Run["status"],
      runThreadId = threadId,
    ): OrchestrationV2Run => ({
      id: RunId.make(`run:selection:${key}`),
      threadId: runThreadId,
      ordinal,
      providerInstanceId,
      modelSelection: { instanceId: providerInstanceId, model: "gpt-5" },
      providerThreadId,
      userMessageId: MessageId.make(`message:selection:${key}`),
      rootNodeId: null,
      activeAttemptId: null,
      status,
      requestedAt: at,
      startedAt: at,
      completedAt: null,
      checkpointId: null,
      contextHandoffId: null,
    });
    const interrupted = run("interrupted", 1, "interrupted");
    const failed = run("failed", 2, "failed");
    const cancelled = run("cancelled", 3, "cancelled");
    const completed = run("completed", 4, "completed");
    const rolledBack = run("rolled-back", 5, "rolled_back");
    const item = (
      key: string,
      runId: RunId,
      status: OrchestrationV2TurnItem["status"] = "running",
      overrides: {
        readonly threadId?: ThreadId;
        readonly providerThreadId?: ProviderThreadId;
      } = {},
    ) =>
      subagentItem({
        id: TurnItemId.make(`turn-item:selection:${key}`),
        threadId: overrides.threadId ?? threadId,
        runId,
        status,
        providerThreadId: overrides.providerThreadId ?? providerThreadId,
      });

    const selected = selectInheritedBackgroundTurnItems({
      threadId,
      currentProviderThreadId: providerThreadId,
      currentRunOrdinal: 6,
      runs: [
        interrupted,
        failed,
        cancelled,
        completed,
        rolledBack,
        run("current", 6, "running"),
        run("other", 1, "interrupted", otherThreadId),
      ],
      turnItems: [
        item("live", interrupted.id),
        item("failed", failed.id),
        item("cancelled", cancelled.id),
        item("completed-run", completed.id),
        item("terminal", interrupted.id, "completed"),
        reasoningItem({
          id: TurnItemId.make("turn-item:selection:ordinary"),
          threadId,
          runId: interrupted.id,
          status: "running",
          providerThreadId,
        }),
        item("rolled-back", rolledBack.id),
        item("other-thread", interrupted.id, "running", { threadId: otherThreadId }),
        item("foreign-provider", interrupted.id, "running", {
          providerThreadId: ProviderThreadId.make("provider-thread:selection:foreign"),
        }),
      ],
    });

    assert.deepEqual(selected, [
      { id: TurnItemId.make("turn-item:selection:live"), runId: interrupted.id },
      { id: TurnItemId.make("turn-item:selection:failed"), runId: failed.id },
      { id: TurnItemId.make("turn-item:selection:cancelled"), runId: cancelled.id },
    ]);
  });
});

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
