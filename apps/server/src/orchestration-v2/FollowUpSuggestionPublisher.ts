import type { OrchestrationV2PromptSuggestion, ThreadId } from "@t3tools/contracts";
import * as Context from "effect/Context";
import type * as Effect from "effect/Effect";

export class FollowUpSuggestionPublisher extends Context.Service<
  FollowUpSuggestionPublisher,
  {
    readonly publish: (
      threadId: ThreadId,
      suggestion: NonNullable<OrchestrationV2PromptSuggestion>,
    ) => Effect.Effect<void>;
  }
>()("t3/orchestration-v2/FollowUpSuggestionPublisher") {}
