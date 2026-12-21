import type { OrchestrationV2PromptSuggestion, ThreadId } from "@t3tools/contracts";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as SubscriptionRef from "effect/SubscriptionRef";

type Suggestion = NonNullable<OrchestrationV2PromptSuggestion>;

export class FollowUpSuggestionPublisher extends Context.Service<
  FollowUpSuggestionPublisher,
  {
    readonly publish: (threadId: ThreadId, suggestion: Suggestion) => Effect.Effect<boolean>;
  }
>()("t3/orchestration-v2/FollowUpSuggestionPublisher") {
  static fromStore(
    store: SubscriptionRef.SubscriptionRef<ReadonlyMap<ThreadId, Suggestion>>,
    limit: number,
  ) {
    return FollowUpSuggestionPublisher.of({
      publish: Effect.fn("FollowUpSuggestionPublisher.publish")(
        (threadId: ThreadId, suggestion: Suggestion) =>
          SubscriptionRef.modify(store, (current) => {
            if (current.get(threadId)?.runId === suggestion.runId) return [false, current];
            const next = new Map(current);
            next.delete(threadId);
            next.set(threadId, suggestion);
            for (const id of next.keys()) {
              if (next.size <= limit) break;
              next.delete(id);
            }
            return [true, next];
          }),
      ),
    });
  }
}
