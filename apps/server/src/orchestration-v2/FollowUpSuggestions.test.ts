import { it } from "@effect/vitest";
import {
  DEFAULT_SERVER_SETTINGS,
  IsoDateTime,
  MessageId,
  MilestoneId,
  type MilestoneEvent,
  type OrchestrationV2ConversationMessage,
  type OrchestrationV2ThreadShell,
  ProjectId,
  ProviderInstanceId,
  RunId,
  ThreadId,
} from "@t3tools/contracts";
import type { ProviderInstance } from "@t3tools/provider-core/server/driver";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import { expect } from "vite-plus/test";

import * as ProviderInstallationGate from "../provider/ProviderInstallationGate.ts";
import * as ProviderInstanceRegistry from "../provider/ProviderInstanceRegistry.ts";
import * as ServerSettings from "../serverSettings.ts";
import type { CodexPromptSuggestionInput } from "../textGeneration/CodexTextGeneration.ts";
import { CLAUDE_PROVIDER } from "./Adapters/ClaudeAdapterV2.ts";
import { FollowUpSuggestionPublisher } from "./FollowUpSuggestionPublisher.ts";
import * as FollowUpSuggestions from "./FollowUpSuggestions.ts";
import * as ProjectStore from "./ProjectStore.ts";
import * as ProjectionStore from "./ProjectionStore.ts";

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
])(
  "$sourceDriver generates a suggestion when eligible: $result (newer run: $nextRun)",
  ({ sourceDriver, result, nextRun, expected }) =>
    Effect.gen(function* () {
      const sourceInstanceId = ProviderInstanceId.make(`configured-${sourceDriver}`);
      let latestRunId = runId;
      const requests: CodexPromptSuggestionInput[] = [];
      const published: Array<{ runId: RunId; text: string }> = [];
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
      const layer = Layer.mergeAll(
        Layer.mock(ProjectionStore.ProjectionStoreV2)({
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
        }),
        Layer.mock(ProjectStore.ProjectStoreV2)({
          get: () => Effect.succeedSome({ workspaceRoot: "/repo" } as ProjectStore.ProjectRow),
        }),
        Layer.mock(ServerSettings.ServerSettingsService)({
          getSettings: Effect.succeed({
            ...DEFAULT_SERVER_SETTINGS,
            promptSuggestionsEnabled: true,
          }),
        }),
        Layer.mock(ProviderInstanceRegistry.ProviderInstanceRegistry)({
          getInstance: (id) =>
            Effect.succeed(
              id === "codex"
                ? ({
                    textGeneration: {
                      generatePromptSuggestion: (input: CodexPromptSuggestionInput) =>
                        Effect.sync(() => {
                          requests.push(input);
                          if (nextRun) latestRunId = RunId.make("run:newer");
                          return { text: result };
                        }),
                    },
                  } as unknown as ProviderInstance)
                : id === sourceInstanceId
                  ? ({ driverKind: sourceDriver } as ProviderInstance)
                  : undefined,
            ),
        }),
        ProviderInstallationGate.layer,
        Layer.succeed(FollowUpSuggestionPublisher, {
          publish: (_threadId, suggestion) =>
            Effect.sync(() => {
              published.push(suggestion);
            }),
        }),
      );

      yield* FollowUpSuggestions.make.pipe(
        Effect.flatMap((generate) =>
          generate({ ...event, actor: { type: "agent", id: sourceInstanceId } }),
        ),
        Effect.provide(layer),
      );

      expect(requests).toHaveLength(sourceDriver === "kiro" ? 1 : 0);
      if (sourceDriver === "kiro") {
        expect(requests[0]?.modelSelection).toEqual({
          instanceId: "codex",
          model: "gpt-6-luna",
          options: [{ id: "reasoningEffort", value: "low" }],
        });
        const expectedTranscript = JSON.stringify([
          ...olderMessages.map((text) => ({ role: "user", text })),
          { role: "user", text: "אני מעדיף Python בלי תלויות." },
          { role: "assistant", text: assistantText },
        ]);
        expect(requests[0]?.prompt.includes(expectedTranscript)).toBe(true);
      }
      expect(published).toEqual(expected === null ? [] : [{ runId, text: expected }]);
    }),
);
