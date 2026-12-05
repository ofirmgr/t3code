import {
  type MilestoneEvent,
  type OrchestrationV2ThreadShell,
  ProviderInstanceId,
  type RunId,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Stream from "effect/Stream";

import * as MilestoneHub from "../milestones/MilestoneHub.ts";
import * as ProviderInstanceRegistry from "../provider/ProviderInstanceRegistry.ts";
import { forkParked } from "../serverActivation.ts";
import * as ServerSettings from "../serverSettings.ts";
import { FollowUpSuggestionPublisher } from "./FollowUpSuggestionPublisher.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as VertexFollowUpSuggestions from "./VertexFollowUpSuggestions.ts";

const cleanFollowUpSuggestion = (raw: string) => {
  const text = raw
    .trim()
    .replace(/^["'\u201c\u201d]+|["'\u201c\u201d]+$/g, "")
    .trim();
  if (text.length === 0 || text === "NO_SUGGESTION") return null;
  return text
    .replace(/\s*\n\s*/g, " ")
    .slice(0, VertexFollowUpSuggestions.MAX_SUGGESTION_CHARS)
    .trimEnd();
};

const isCurrent = (
  thread: OrchestrationV2ThreadShell | null,
  runId: RunId,
): thread is OrchestrationV2ThreadShell =>
  thread !== null &&
  thread.latestRunId === runId &&
  thread.activeRunId === null &&
  thread.archivedAt === null &&
  thread.pendingRuntimeRequest === null &&
  thread.latestRunBackgroundWake !== true;

export const make = Effect.gen(function* () {
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const settings = yield* ServerSettings.ServerSettingsService;
  const providers = yield* ProviderInstanceRegistry.ProviderInstanceRegistry;
  const publisher = yield* FollowUpSuggestionPublisher;
  const vertex = yield* VertexFollowUpSuggestions.VertexFollowUpSuggestions;

  const generate = Effect.fn("FollowUpSuggestions.generate")(function* (event: MilestoneEvent) {
    if (
      event.type !== "thread.run_settled" ||
      event.threadId === null ||
      event.outcome !== "completed" ||
      event.workflowRunId ||
      event.actor.id === undefined
    ) {
      return;
    }
    const { threadId, runId } = event;
    const config = yield* settings.getSettings;
    if (!config.promptSuggestionsEnabled) return;

    // The milestone identifies the provider that ran the turn, even if the composer has switched.
    const source = yield* providers.getInstance(ProviderInstanceId.make(event.actor.id));
    if (
      source === undefined ||
      source.driverKind === "codex" ||
      source.driverKind === "claudeAgent"
    ) {
      return;
    }

    if (!isCurrent(yield* projections.getThreadShell(threadId), runId)) return;

    const timeline = yield* projections.getTimelinePage(threadId, {
      limit: Number.MAX_SAFE_INTEGER,
      view: "messages",
    });
    const messages = timeline.items.flatMap(({ item, sourceThreadId }) =>
      (item.type === "user_message" || item.type === "assistant_message") &&
      item.status === "completed"
        ? [{ item, sourceThreadId }]
        : [],
    );
    const omittedByThread = Map.groupBy(
      messages.filter(({ item }) => item.textOmitted),
      ({ sourceThreadId }) => sourceThreadId,
    );
    const fullMessages = new Map(
      yield* Effect.forEach(omittedByThread, ([sourceThreadId, omitted]) =>
        projections
          .getMessagesById(
            sourceThreadId,
            omitted.map(({ item }) => item.messageId),
          )
          .pipe(Effect.map((bodies) => [sourceThreadId, bodies] as const)),
      ),
    );
    const conversation = messages.flatMap(({ item, sourceThreadId }) => {
      const text = item.textOmitted
        ? fullMessages.get(sourceThreadId)?.get(item.messageId)?.text
        : item.text;
      return text?.trim()
        ? [
            {
              runId: item.runId,
              role: item.type === "user_message" ? "user" : "assistant",
              text,
            } as const,
          ]
        : [];
    });
    const latest = conversation.at(-1);
    if (latest?.role !== "assistant" || latest.runId !== runId) return;

    if (!isCurrent(yield* projections.getThreadShell(threadId), runId)) return;
    const result = yield* vertex.generate(conversation.map(({ role, text }) => ({ role, text })));
    const text = cleanFollowUpSuggestion(result);
    if (text === null || !isCurrent(yield* projections.getThreadShell(threadId), runId)) return;
    yield* publisher.publish(threadId, { runId, text });
  });

  return (event: MilestoneEvent) =>
    generate(event).pipe(
      Effect.catchTags({
        VertexFollowUpError: (error) =>
          Effect.logWarning("Follow-up suggestion generation failed", {
            threadId: event.threadId,
            reason: error.message,
          }),
      }),
      Effect.catchCause(() =>
        Effect.logWarning("Follow-up suggestion generation failed", { threadId: event.threadId }),
      ),
    );
});

export const start = Effect.gen(function* () {
  const hub = yield* MilestoneHub.MilestoneHub;
  const generate = yield* make;
  const events = yield* hub.subscribe({ types: ["thread.run_settled"] });
  yield* forkParked(Stream.runForEach(events, generate));
});
