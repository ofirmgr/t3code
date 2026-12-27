import { assert, it } from "@effect/vitest";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Stream from "effect/Stream";

import type { ElicitationAnswer, ElicitationForm } from "./McpElicitationCards.ts";
import {
  type AskingRelay,
  eventMessages,
  type McpMessage,
  relayEvents,
  relayJson,
} from "./mcpGatewayElicitation.ts";

const call: McpMessage = {
  jsonrpc: "2.0",
  id: 7,
  method: "tools/call",
  params: { name: "create_event", arguments: { summary: "Lunch" }, _meta: { progressToken: 1 } },
};
const form = { mode: "form" as const, message: "Create Lunch?", requestedSchema: {} };
const asks: McpMessage = {
  jsonrpc: "2.0",
  id: 7,
  result: {
    resultType: "input_required",
    inputRequests: { ok: { method: "elicitation/create", params: form } },
    requestState: "state",
  },
};
const refused: McpMessage = {
  jsonrpc: "2.0",
  id: 7,
  error: {
    code: -32021,
    message: "Needs forms",
    data: { requiredCapabilities: { elicitation: { form: {} } } },
  },
};
const done: McpMessage = { jsonrpc: "2.0", id: 7, result: { resultType: "complete", content: [] } };

const relayWith = (
  replies: Array<McpMessage | undefined>,
  answer: Effect.Effect<ElicitationAnswer> = Effect.succeed({ action: "accept", content: {} }),
  clientAsks = false,
) => {
  const sent: Array<{
    message: McpMessage;
    headers: Readonly<Record<string, string>> | undefined;
  }> = [];
  const asked: Array<ElicitationForm> = [];
  const relay: AskingRelay<never> = {
    call,
    clientAsks,
    ask: (request) => Effect.sync(() => asked.push(request)).pipe(Effect.andThen(answer)),
    send: (message, headers) =>
      Effect.sync(() => {
        sent.push({ message, headers });
        return replies.shift();
      }),
  };
  return { relay, sent, asked };
};

const messagesOf = <E>(stream: Stream.Stream<Uint8Array, E>) =>
  eventMessages(stream).pipe(
    Stream.runCollect,
    Effect.map((messages) => messages.flatMap(Option.toArray)),
  );

it.effect("calls again with the person's answer when a result asks for one", () =>
  Effect.gen(function* () {
    const { relay, sent, asked } = relayWith([done], Effect.succeed({ action: "decline" }));
    assert.deepStrictEqual(yield* messagesOf(relayJson(relay, JSON.stringify(asks))!), [done]);
    assert.deepStrictEqual(asked, [form]);
    assert.deepStrictEqual(sent[0]?.message.params, {
      ...call.params,
      inputResponses: { ok: { action: "decline" } },
      requestState: "state",
    });
  }),
);

it.effect("asks for a client the server refused because it can't show forms", () =>
  Effect.gen(function* () {
    // Also for an agent that shows forms itself: the server never asked it.
    const { relay, sent, asked } = relayWith([asks, done], undefined, true);
    assert.deepStrictEqual(yield* messagesOf(relayJson(relay, JSON.stringify(refused))!), [
      { jsonrpc: "2.0", id: 7, result: { content: [] } },
    ]);
    assert.strictEqual(asked.length, 1);
    for (const { message, headers } of sent) {
      assert.deepInclude(message.params?._meta, {
        progressToken: 1,
        "io.modelcontextprotocol/clientCapabilities": { elicitation: { form: {} } },
      });
      assert.strictEqual(headers?.["mcp-protocol-version"], "2026-07-28");
      assert.strictEqual(headers?.["mcp-name"], "create_event");
    }
    // A server without the newer protocol keeps its own refusal.
    const old = relayWith([undefined]);
    assert.deepStrictEqual(yield* messagesOf(relayJson(old.relay, JSON.stringify(refused))!), [
      refused,
    ]);
    assert.strictEqual(old.asked.length, 0);
  }),
);

it.effect("leaves the rest to the agent", () =>
  Effect.sync(() => {
    const native = relayWith([], undefined, true);
    assert.isUndefined(relayJson(native.relay, JSON.stringify(asks)));
    const { relay } = relayWith([]);
    assert.isUndefined(relayJson(relay, JSON.stringify(done)));
    const link = { method: "elicitation/create", params: { mode: "url", message: "", url: "x" } };
    const opensLink = { ...asks, result: { ...asks.result, inputRequests: { link } } };
    assert.isUndefined(relayJson(relay, JSON.stringify(opensLink)));
  }),
);

it.effect("answers a request on an event stream and relays everything else as it came", () =>
  Effect.gen(function* () {
    const replied = yield* Deferred.make<void>();
    const { relay, sent, asked } = relayWith([]);
    const request = { jsonrpc: "2.0", id: "ask", method: "elicitation/create", params: form };
    const before =
      'event: message\r\ndata: {"jsonrpc":"2.0","method":"notifications/progress"}\r\n\r\n';
    const after = `id: 4\ndata: ${JSON.stringify(done)}\n\n`;
    const encode = (text: string) => new TextEncoder().encode(text);
    const [head, tail] = [`data: ${JSON.stringify(request)}\n`, "\n"];
    const upstream = Stream.make(encode(before + head), encode(tail)).pipe(
      // The server finishes the call only once it has its answer.
      Stream.concat(Stream.fromEffectDrain(Deferred.await(replied))),
      Stream.concat(Stream.make(encode(after))),
    );
    const text = yield* relayEvents(
      {
        ...relay,
        send: (message) =>
          relay.send(message).pipe(Effect.tap(Deferred.succeed(replied, undefined))),
      },
      upstream,
    ).pipe(Stream.decodeText, Stream.mkString);
    assert.strictEqual(text, before + after);
    assert.strictEqual(asked.length, 1);
    assert.deepStrictEqual(sent[0]?.message, {
      jsonrpc: "2.0",
      id: "ask",
      result: { action: "accept", content: {} },
    });
  }),
);
