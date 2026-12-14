import type { OrchestrationV2PromptSuggestion, ThreadId } from "@t3tools/contracts";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as SubscriptionRef from "effect/SubscriptionRef";

type Suggestion = NonNullable<OrchestrationV2PromptSuggestion>;

export class FollowUpSuggestionPublisher extends Context.Service<
  FollowUpSuggestionPublisher,
  {
    readonly hasSuggestion: (
      threadId: ThreadId,
      runId: Suggestion["runId"],
    ) => Effect.Effect<boolean>;
    readonly publish: (threadId: ThreadId, suggestion: Suggestion) => Effect.Effect<void>;
  }
>()("t3/orchestration-v2/FollowUpSuggestionPublisher") {
  static fromStore(
    store: SubscriptionRef.SubscriptionRef<ReadonlyMap<ThreadId, Suggestion>>,
    limit: number,
  ) {
    return FollowUpSuggestionPublisher.of({
      hasSuggestion: Effect.fn("FollowUpSuggestionPublisher.hasSuggestion")(
        (threadId: ThreadId, runId: Suggestion["runId"]) =>
          Effect.map(
            SubscriptionRef.get(store),
            (current) => current.get(threadId)?.runId === runId,
          ),
      ),
      publish: Effect.fn("FollowUpSuggestionPublisher.publish")(
        (threadId: ThreadId, suggestion: Suggestion) =>
          SubscriptionRef.update(store, (current) => {
            if (current.get(threadId)?.runId === suggestion.runId) return current;
            const next = new Map(current);
            next.delete(threadId);
            next.set(threadId, suggestion);
            for (const id of next.keys()) {
              if (next.size <= limit) break;
              next.delete(id);
            }
            return next;
          }),
      ),
    });
  }
}
