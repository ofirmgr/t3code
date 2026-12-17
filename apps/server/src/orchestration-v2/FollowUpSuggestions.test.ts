import { it } from "@effect/vitest";
import {
  DEFAULT_SERVER_SETTINGS,
  IsoDateTime,
  MessageId,
  MilestoneId,
  type MilestoneEvent,
  type OrchestrationV2ConversationMessage,
  type OrchestrationV2PromptSuggestion,
  type OrchestrationV2ThreadShell,
  ProjectId,
  ProviderInstanceId,
  RunId,
  ThreadId,
} from "@t3tools/contracts";
import type { ProviderInstance } from "@t3tools/provider-core/server/driver";
import * as Effect from "effect/Effect";
import * as SubscriptionRef from "effect/SubscriptionRef";
import { expect } from "vite-plus/test";

import { CLAUDE_PROVIDER } from "./Adapters/ClaudeAdapterSupport.ts";
import { FollowUpSuggestionPublisher } from "./FollowUpSuggestionPublisher.ts";
import * as FollowUpSuggestions from "./FollowUpSuggestions.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import type { VertexFollowUpSuggestions } from "./VertexFollowUpSuggestions.ts";

const threadId = ThreadId.make("thread:follow-up");
const projectId = ProjectId.make("project:follow-up");
const runId = RunId.make("run:follow-up");
const event: MilestoneEvent = {
  id: MilestoneId.make("thread.run_settled:follow-up"),
  type: "thread.run_settled",
  occurredAt: IsoDateTime.make("2026-01-01T00:00:00.000Z"),
  projectId,
  threadId,
  parentThreadId: null,
  actor: { type: "agent" },
  isSubagentChild: false,
  runId,
  outcome: "completed",
};

it.effect.each([
  {
    sourceDriver: "kiro",
    result: "Python בלי תלויות.",
    nextRun: false,
    expected: "Python בלי תלויות.",
  },
  { sourceDriver: "kiro", result: "Python בלי תלויות.", nextRun: true, expected: null },
  { sourceDriver: "kiro", result: "NO_SUGGESTION", nextRun: false, expected: null },
  { sourceDriver: CLAUDE_PROVIDER, result: "Use Python.", nextRun: false, expected: null },
  { sourceDriver: "codex", result: "Use Python.", nextRun: false, expected: null },
  { sourceDriver: "pi", result: "Use Python.", nextRun: false, expected: null },
  { sourceDriver: "kiro", result: "Use Python.", nextRun: false, native: true, expected: "Native" },
  {
    sourceDriver: "kiro",
    result: "Use Python.",
    nextRun: false,
    unconfigured: true,
    expected: null,
  },
  { sourceDriver: "kiro", result: "Use Python.", nextRun: false, disabled: true, expected: null },
])(
  "$sourceDriver follow-up: $result (newer run: $nextRun, disabled: $disabled)",
  ({ sourceDriver, result, nextRun, disabled, unconfigured, native, expected }) =>
    Effect.gen(function* () {
      const sourceInstanceId = ProviderInstanceId.make(`configured-${sourceDriver}`);
      let latestRunId = runId;
      const requests: Array<Parameters<VertexFollowUpSuggestions["Service"]["generate"]>[0]> = [];
      const store = yield* SubscriptionRef.make<
        ReadonlyMap<ThreadId, NonNullable<OrchestrationV2PromptSuggestion>>
      >(new Map());
      const messageId = MessageId.make("message:follow-up");
      const olderRunId = RunId.make("run:earlier");
      const olderMessages = Array.from({ length: 12 }, (_, index) => `הודעה מוקדמת ${index}`);
      const assistantText = `${"פרטים מהתשובה. ".repeat(500)}באיזו אפשרות לבחור, Python או Node.js?`;
      const timeline = {
        items: [
          ...olderMessages.map((text) => ({
            sourceThreadId: threadId,
            item: { type: "user_message", runId: olderRunId, status: "completed", text },
          })),
          {
            sourceThreadId: threadId,
            item: {
              type: "user_message",
              runId,
              status: "completed",
              text: "אני מעדיף Python בלי תלויות.",
            },
          },
          {
            sourceThreadId: threadId,
            item: {
              type: "assistant_message",
              runId,
              status: "completed",
              messageId,
              textOmitted: true,
            },
          },
        ],
      } as unknown as ProjectionStore.ProjectionTimelinePage;
      if (native)
        yield* SubscriptionRef.set(store, new Map([[threadId, { runId, text: "Native" }]]));
      const generate = FollowUpSuggestions.make({
        projections: {
          getThreadShell: () =>
            Effect.sync(
              () =>
                ({
                  latestRunId,
                  projectId,
                  providerInstanceId: ProviderInstanceId.make("switched-provider"),
                  activeRunId: null,
                  archivedAt: null,
                  pendingRuntimeRequest: null,
                  worktreePath: null,
                }) as OrchestrationV2ThreadShell,
            ),
          getTimelinePage: (_threadId, { beforePosition, limit }) =>
            Effect.succeed({
              ...timeline,
              items:
                beforePosition === undefined
                  ? timeline.items.slice(0, limit)
                  : timeline.items.slice(-limit),
            }),
          getMessagesById: () =>
            Effect.succeed(
              new Map([
                [
                  messageId,
                  {
                    text: assistantText,
                  } as OrchestrationV2ConversationMessage,
                ],
              ]),
            ),
        },
        settings: {
          getSettings: Effect.succeed({
            ...DEFAULT_SERVER_SETTINGS,
            promptSuggestionsEnabled: !disabled,
          }),
        },
        providers: {
          getInstance: (id) =>
            Effect.succeed(
              id === sourceInstanceId
                ? ({ driverKind: sourceDriver } as ProviderInstance)
                : undefined,
            ),
        },
        vertex: {
          configured: !unconfigured,
          generate: (messages) =>
            Effect.sync(() => {
              requests.push(messages);
              if (nextRun) latestRunId = RunId.make("run:newer");
              return result;
            }),
        },
        publisher: FollowUpSuggestionPublisher.fromStore(store, 256),
      });
      yield* generate({ ...event, actor: { type: "agent", id: sourceInstanceId } });

      expect(requests).toEqual(
        sourceDriver === "kiro" && !disabled && !unconfigured && !native
          ? [
              [
                ...olderMessages.map((text) => ({ role: "user", text })),
                { role: "user", text: "אני מעדיף Python בלי תלויות." },
                { role: "assistant", text: assistantText },
              ],
            ]
          : [],
      );
      expect((yield* SubscriptionRef.get(store)).get(threadId)).toEqual(
        expected === null ? undefined : { runId, text: expected },
      );
    }),
);
