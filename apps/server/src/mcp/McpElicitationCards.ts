// Shows a form an upstream MCP server asks for as a card on the thread that called it, for a
// provider whose own client can't. The answer comes back through McpGateway, not the provider.
import type { ThreadId } from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2ExecutionNode,
  OrchestrationV2RuntimeRequest,
  OrchestrationV2TurnItem,
} from "@t3tools/contracts/orchestrationV2";
import { parseElicitationForm } from "@t3tools/provider-acp/server/elicitationForm";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Predicate from "effect/Predicate";
import * as Schema from "effect/Schema";

import * as EventSink from "../orchestration-v2/EventSink.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import {
  describeMcpElicitation,
  toMcpElicitationResponse,
  withoutSchemaDefaults,
} from "../provider/CodexMcpElicitation.ts";
import * as McpGateway from "./McpGateway.ts";

/** An `elicitation/create` T3 Code can show. A link to open is left to the agent's client. */
export const ElicitationForm = Schema.Struct({
  mode: Schema.optionalKey(Schema.Literal("form")),
  message: Schema.String,
  requestedSchema: Schema.Record(Schema.String, Schema.Unknown),
});
export type ElicitationForm = typeof ElicitationForm.Type;

export interface ElicitationAnswer {
  readonly action: "accept" | "decline" | "cancel";
  readonly content?: unknown;
}

const NOT_ASKED: ElicitationAnswer = { action: "cancel" };

export class McpElicitationCards extends Context.Service<
  McpElicitationCards,
  {
    /**
     * Asks the person behind the thread and waits. Interrupting it withdraws the card. "cancel"
     * without a card means nobody could be asked, which is never an approval.
     */
    readonly ask: (
      threadId: ThreadId,
      server: string,
      form: ElicitationForm,
    ) => Effect.Effect<ElicitationAnswer>;
  }
>()("t3/mcp/McpElicitationCards") {}

/** The card for a form: buttons when they answer every field, otherwise its questions. */
function cardFor(server: string, form: ElicitationForm) {
  const payload = {
    mode: "form" as const,
    message: form.message,
    // The card doesn't show defaults, so they must never grant anything unseen.
    requestedSchema: withoutSchemaDefaults(form.requestedSchema),
    serverName: server,
  };
  const accepted = toMcpElicitationResponse(payload, "accept");
  const fields = Object.keys(
    Predicate.isReadonlyObject(form.requestedSchema.properties)
      ? form.requestedSchema.properties
      : {},
  );
  const filled = Predicate.isReadonlyObject(accepted.content) ? accepted.content : {};
  if (accepted.action === "accept" && fields.every((field) => Object.hasOwn(filled, field))) {
    return {
      kind: "mcp-elicitation" as const,
      item: {
        type: "approval_request" as const,
        requestKind: "mcp-elicitation" as const,
        prompt: form.message,
        appName: server,
        options: [...describeMcpElicitation(payload).options],
      },
      answer: ({ decision }: McpGateway.McpGatewayAnswer): ElicitationAnswer => {
        if (decision === undefined) return NOT_ASKED;
        const { action, content } = toMcpElicitationResponse(payload, decision);
        return action === "accept" ? { action, content: content ?? {} } : { action };
      },
    };
  }
  const parsed = parseElicitationForm(form.requestedSchema, form.message);
  if (parsed === undefined || parsed.questions.length === 0) return undefined;
  return {
    kind: "user_input" as const,
    item: { type: "user_input_request" as const, questions: [...parsed.questions] },
    answer: ({ answers, decision }: McpGateway.McpGatewayAnswer): ElicitationAnswer => {
      if (decision === "decline" || decision === "cancel") return { action: decision };
      const content = answers === undefined ? undefined : parsed.content(answers);
      return content === undefined ? { action: "decline" } : { action: "accept", content };
    },
  };
}

const make = Effect.gen(function* () {
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const eventSink = yield* EventSink.EventSinkV2;
  const ids = yield* IdAllocator.IdAllocatorV2;
  const gateway = yield* McpGateway.McpGateway;

  const ask = Effect.fn("McpElicitationCards.ask")(
    function* (threadId: ThreadId, server: string, form: ElicitationForm) {
      const { run, providerThread, providerTurn } =
        yield* projections.getRunningTurnContext(threadId);
      const providerSessionId = providerThread?.providerSessionId ?? null;
      const card = cardFor(server, form);
      if (run === undefined || !providerThread || providerSessionId === null || !card) {
        yield* Effect.logWarning("mcp-gateway.elicitation-not-shown", {
          threadId,
          server,
          reason: card === undefined ? "unsupported_form" : "no_running_turn",
        });
        return NOT_ASKED;
      }
      const { driver } = providerThread;
      const requestId = yield* ids.allocate.runtimeRequest({ driver });
      const createdAt = yield* DateTime.now;
      const providerTurnId = providerTurn?.id ?? null;
      const node: OrchestrationV2ExecutionNode = {
        id: ids.derive.approvalNode({ requestId }),
        threadId,
        runId: run.id,
        parentNodeId: run.rootNodeId,
        rootNodeId: run.rootNodeId ?? ids.derive.approvalNode({ requestId }),
        kind: card.item.type,
        status: "waiting",
        countsForRun: false,
        providerThreadId: providerThread.id,
        providerTurnId,
        nativeItemRef: null,
        runtimeRequestId: requestId,
        checkpointScopeId: null,
        startedAt: createdAt,
        completedAt: null,
      };
      const request: OrchestrationV2RuntimeRequest = {
        id: requestId,
        nodeId: node.id,
        providerTurnId,
        nativeRequestRef: null,
        kind: card.kind,
        status: "pending",
        responseCapability: { type: "live", providerSessionId },
        createdAt,
        resolvedAt: null,
      };
      const turnItem: OrchestrationV2TurnItem = {
        id: ids.derive.approvalTurnItem({ requestId }),
        threadId,
        runId: run.id,
        nodeId: node.id,
        providerThreadId: providerThread.id,
        providerTurnId,
        nativeItemRef: null,
        parentItemId: null,
        // EventSink allocates the real position.
        ordinal: 0,
        status: "waiting",
        title: null,
        startedAt: createdAt,
        completedAt: null,
        updatedAt: createdAt,
        requestId,
        ...card.item,
      };
      const write = Effect.fnUntraced(function* (withdrawn: boolean) {
        const now = yield* DateTime.now;
        const ended = withdrawn ? { status: "cancelled" as const, completedAt: now } : {};
        const base = {
          threadId,
          runId: run.id,
          nodeId: node.id,
          driver,
          providerInstanceId: run.providerInstanceId,
          occurredAt: now,
        };
        yield* eventSink.write({
          // An answer given meanwhile stands.
          guardPendingRequestCancellations: withdrawn,
          events: [
            {
              ...base,
              id: yield* ids.allocate.event({ threadId }),
              type: "node.updated",
              payload: { ...node, ...ended },
            },
            {
              ...base,
              id: yield* ids.allocate.event({ threadId }),
              type: "runtime-request.updated",
              payload: withdrawn ? { ...request, status: "cancelled", resolvedAt: now } : request,
            },
            {
              ...base,
              id: yield* ids.allocate.event({ threadId }),
              type: "turn-item.updated",
              payload: { ...turnItem, ...ended, updatedAt: now },
            },
          ],
        });
      });
      return yield* Effect.scoped(
        Effect.gen(function* () {
          const answer = yield* gateway.expectAnswer(requestId);
          return yield* write(false).pipe(
            Effect.andThen(Deferred.await(answer)),
            Effect.map(card.answer),
            Effect.onError(() =>
              write(true).pipe(
                Effect.catch(() =>
                  Effect.logWarning("mcp-gateway.elicitation-withdraw-failed", {
                    threadId,
                    server,
                  }),
                ),
              ),
            ),
          );
        }),
      );
    },
    (effect, threadId, server) =>
      effect.pipe(
        Effect.catch((cause) =>
          Effect.logWarning("mcp-gateway.elicitation-failed", {
            threadId,
            server,
            cause: Predicate.hasProperty(cause, "_tag") ? cause._tag : "unknown",
          }).pipe(Effect.as(NOT_ASKED)),
        ),
      ),
  );
  return McpElicitationCards.of({ ask });
});

export const layer = Layer.effect(McpElicitationCards, make);
