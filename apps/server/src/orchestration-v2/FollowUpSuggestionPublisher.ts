import type { RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
import {
  isDelegatedAppThread,
  type OrchestrationV2AppThread,
  type OrchestrationV2PromptSuggestion,
} from "@t3tools/contracts/orchestrationV2";
import type { ServerSettings } from "@t3tools/contracts/settings";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import { offerablePromptSuggestion } from "@t3tools/provider-core/server/promptSuggestion";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as SubscriptionRef from "effect/SubscriptionRef";

import { supportsInlineFollowUp, type InlineFollowUpHandler } from "./inlineFollowUpFilter.ts";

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

export interface InlineFollowUpRunTracker {
  readonly onFollowUp: InlineFollowUpHandler | undefined;
  readonly applyRuntimePolicy: (
    runtimePolicy: ProviderAdapter.ProviderAdapterRuntimePolicy,
  ) => ProviderAdapter.ProviderAdapterRuntimePolicy;
  readonly publishOnTerminal: (status: string) => Effect.Effect<void>;
}

const NOOP_INLINE_FOLLOW_UP_TRACKER: InlineFollowUpRunTracker = {
  onFollowUp: undefined,
  applyRuntimePolicy: (runtimePolicy) => runtimePolicy,
  publishOnTerminal: () => Effect.void,
};

export const makeInlineFollowUpRunTracker = Effect.fn(
  "FollowUpSuggestionPublisher.makeInlineFollowUpRunTracker",
)(function* <E>(input: {
  readonly getSettings: Effect.Effect<ServerSettings, E>;
  readonly publisher: Context.Service.Shape<typeof FollowUpSuggestionPublisher>;
  readonly run: { readonly id: RunId; readonly threadId: ThreadId };
  readonly appThread: OrchestrationV2AppThread;
  readonly driver: string;
  readonly message: ProviderAdapter.ProviderAdapterTurnMessage;
  readonly resume?: boolean | undefined;
  readonly rootTurnOrigin: {
    readonly scheduled: boolean;
    readonly createdBy: string;
  };
}): Effect.fn.Return<InlineFollowUpRunTracker> {
  const settings = yield* input.getSettings.pipe(Effect.orElseSucceed(() => null));
  if (settings === null) return NOOP_INLINE_FOLLOW_UP_TRACKER;

  const publishInlineFollowUp =
    settings.promptSuggestionsEnabled &&
    settings.inlinePromptSuggestionsEnabled &&
    supportsInlineFollowUp(input.driver) &&
    !input.rootTurnOrigin.scheduled &&
    !isDelegatedAppThread(input.appThread) &&
    input.appThread.workflowRun === undefined &&
    !input.message.text.trimStart().startsWith("/");

  if (!publishInlineFollowUp) return NOOP_INLINE_FOLLOW_UP_TRACKER;

  const injectInlineFollowUp =
    (input.rootTurnOrigin.createdBy === "user" ||
      input.message.delegatedCompletion !== undefined) &&
    input.resume !== true;

  let followUp: string | null = null;
  let followUpOutcome = "no_assistant_reply";

  return {
    onFollowUp: (message, prompt, hadDirective) => {
      if (message.threadId === input.run.threadId && message.runId === input.run.id) {
        followUp = prompt === null ? null : offerablePromptSuggestion(input, prompt);
        followUpOutcome =
          prompt === null
            ? hadDirective
              ? "unusable_directive"
              : "missing_directive"
            : "filtered_suggestion";
      }
    },
    applyRuntimePolicy: (runtimePolicy) =>
      injectInlineFollowUp ? { ...runtimePolicy, inlineFollowUpSuggestions: true } : runtimePolicy,
    publishOnTerminal: (status) =>
      status !== "completed"
        ? Effect.void
        : Effect.gen(function* () {
            if (followUp !== null) {
              const published = yield* input.publisher.publish(input.run.threadId, {
                runId: input.run.id,
                text: followUp,
              });
              followUpOutcome = published ? "published" : "existing_suggestion_kept";
            }
            if (injectInlineFollowUp || followUp !== null) {
              yield* Effect.logInfo("Inline prompt suggestion processed", {
                driver: input.driver,
                runId: input.run.id,
                outcome: followUpOutcome,
              });
            }
          }),
  };
});
