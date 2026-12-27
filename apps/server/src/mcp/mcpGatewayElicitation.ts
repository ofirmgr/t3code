// Answers what an upstream asks the person during a call, for an agent whose client can't show it.
// Newer servers ask in the call's result and are called again with the answers; older ones send
// their own request over the event stream.
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as FiberMap from "effect/FiberMap";
import * as Option from "effect/Option";
import * as Predicate from "effect/Predicate";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";

import packageJson from "../../package.json" with { type: "json" };
import { routingHeadersOf } from "./AcpMcpStdioBridge.ts";
import { ElicitationForm, type ElicitationAnswer } from "./McpElicitationCards.ts";

const fields = Schema.Record(Schema.String, Schema.Unknown);
const McpMessage = Schema.StructWithRest(
  Schema.Struct({
    jsonrpc: Schema.Literal("2.0"),
    id: Schema.optionalKey(Schema.Union([Schema.String, Schema.Number])),
    method: Schema.optionalKey(Schema.String),
    params: Schema.optionalKey(fields),
    result: Schema.optionalKey(fields),
    error: Schema.optionalKey(fields),
  }),
  [fields],
);
export type McpMessage = typeof McpMessage.Type;
export const encodeMcpMessage = Schema.encodeSync(Schema.fromJsonString(McpMessage));
export const parseMcpMessage = Schema.decodeUnknownOption(Schema.fromJsonString(McpMessage));
const decodeForm = Schema.decodeUnknownOption(ElicitationForm);

const CALLS = new Set(["tools/call", "prompts/get", "resources/read"]);
export const canAsk = (message: McpMessage) =>
  message.id !== undefined && message.method !== undefined && CALLS.has(message.method);

// https://modelcontextprotocol.io/specification/2026-07-28/basic
const PROTOCOL = "2026-07-28";
const META = "io.modelcontextprotocol/";
const MISSING_CLIENT_CAPABILITY = -32021;
const MAX_ROUNDS = 8;
/** Clients and proxies drop a response that stays silent for minutes. */
const KEEP_ALIVE = Duration.seconds(15);

const recordOf = (value: unknown) => (Predicate.isReadonlyObject(value) ? value : undefined);

/** The upstream did nothing: it needs a client that can ask the person, and this one can't. */
const needsForms = ({ error }: McpMessage) =>
  error?.code === MISSING_CLIENT_CAPABILITY &&
  recordOf(recordOf(error.data)?.requiredCapabilities)?.elicitation !== undefined;

/** The forms a result asks for; undefined when it asks nothing or something no card can show. */
const requestedForms = ({ result }: McpMessage) => {
  if (result?.resultType !== "input_required") return undefined;
  const forms: Array<readonly [string, ElicitationForm]> = [];
  for (const [key, value] of Object.entries(recordOf(result.inputRequests) ?? {})) {
    const request = recordOf(value);
    const form = decodeForm(request?.params);
    if (request?.method !== "elicitation/create" || Option.isNone(form)) return undefined;
    forms.push([key, form.value]);
  }
  return forms.length === 0 ? undefined : forms;
};

/** The same call from a client that can show forms, which takes the protocol that asks in results. */
function withForms(call: McpMessage) {
  const meta = recordOf(call.params?._meta);
  const version = meta?.[`${META}protocolVersion`] ?? PROTOCOL;
  const message: McpMessage = {
    ...call,
    params: {
      ...call.params,
      _meta: {
        ...meta,
        [`${META}protocolVersion`]: version,
        [`${META}clientInfo`]: meta?.[`${META}clientInfo`] ?? {
          name: "T3 Code",
          version: packageJson.version,
        },
        [`${META}clientCapabilities`]: {
          ...recordOf(meta?.[`${META}clientCapabilities`]),
          elicitation: { form: {} },
        },
      },
    },
  };
  return {
    message,
    headers: { "mcp-protocol-version": String(version), ...routingHeadersOf(message) },
  };
}

export interface AskingRelay<E> {
  /** The call the response answers; absent for the client's listening stream. */
  readonly call: McpMessage | undefined;
  /** The agent's own client shows forms, so only calls it was refused for are asked here. */
  readonly clientAsks: boolean;
  readonly ask: (form: ElicitationForm) => Effect.Effect<ElicitationAnswer>;
  /** Sends another message upstream as this session. `headers` replace the client's MCP ones. */
  readonly send: (
    message: McpMessage,
    headers?: Readonly<Record<string, string>>,
  ) => Effect.Effect<McpMessage | undefined, E>;
}

const settles = <E>(relay: AskingRelay<E>, reply: McpMessage) =>
  relay.call !== undefined &&
  reply.id === relay.call.id &&
  (needsForms(reply) || (!relay.clientAsks && requestedForms(reply) !== undefined));

/** Asks until the upstream has what it needs, and returns its last word on the call. */
const settle = Effect.fn("McpGateway.settleElicitation")(function* <E>(
  relay: AskingRelay<E>,
  call: McpMessage,
  first: McpMessage,
) {
  const unanswered: McpMessage = {
    jsonrpc: "2.0",
    id: call.id!,
    error: { code: -32000, message: "The MCP server did not finish this call after asking." },
  };
  const upgraded = needsForms(first) ? withForms(call) : undefined;
  const sent = upgraded?.message ?? call;
  let reply = first;
  if (upgraded !== undefined) {
    const retried = yield* relay.send(sent, upgraded.headers);
    // A server that doesn't take the newer protocol still refused the call.
    if (retried?.result === undefined) return first;
    reply = retried;
  }
  for (let round = 0; round < MAX_ROUNDS; round++) {
    if (reply.result?.resultType !== "input_required") {
      if (upgraded === undefined || reply.result === undefined) return reply;
      const { resultType: _newer, ...result } = reply.result;
      return { ...reply, result };
    }
    const forms = requestedForms(reply);
    if (forms === undefined) return round === 0 ? first : unanswered;
    const inputResponses: Record<string, ElicitationAnswer> = {};
    for (const [key, form] of forms) inputResponses[key] = yield* relay.ask(form);
    const { requestState } = reply.result;
    const next = yield* relay.send(
      {
        ...sent,
        params: {
          ...sent.params,
          inputResponses,
          ...(requestState === undefined ? {} : { requestState }),
        },
      },
      upgraded?.headers,
    );
    if (next === undefined) return unanswered;
    reply = next;
  }
  return unanswered;
});

const encoder = new TextEncoder();
const event = (message: McpMessage) =>
  encoder.encode(`event: message\ndata: ${encodeMcpMessage(message)}\n\n`);

/** The call's answer as an event stream that stays open while the person decides. */
const settled = <E>(relay: AskingRelay<E>, call: McpMessage, first: McpMessage) =>
  Stream.fromEffect(settle(relay, call, first).pipe(Effect.map(event))).pipe(
    Stream.merge(Stream.tick(KEEP_ALIVE).pipe(Stream.map(() => encoder.encode(": waiting\n\n"))), {
      haltStrategy: "left",
    }),
  );

/** A JSON answer that asks something, as the stream to send instead of it. */
export const relayJson = <E>(relay: AskingRelay<E>, text: string) => {
  const reply = Option.getOrUndefined(parseMcpMessage(text));
  return reply !== undefined && relay.call !== undefined && settles(relay, reply)
    ? settled(relay, relay.call, reply)
    : undefined;
};

const eventData = (frame: string) =>
  frame
    .split(/\r?\n/)
    .filter((line) => line.startsWith("data:"))
    .map((line) => line.slice(line.startsWith("data: ") ? 6 : 5))
    .join("\n");

/** Splits an event stream after each blank line, keeping its text as it came. */
const frames = <E>(bytes: Stream.Stream<Uint8Array, E>) =>
  bytes.pipe(
    Stream.decodeText,
    Stream.mapAccum(
      () => "",
      (partial: string, chunk) => {
        const parts = (partial + chunk).split(/(?<=\r?\n\r?\n)/);
        const rest = parts.pop() ?? "";
        return /\r?\n\r?\n$/.test(rest)
          ? (["", [...parts, rest]] as const)
          : ([rest, parts] as const);
      },
      { onHalt: (partial) => (partial === "" ? [] : [partial]) },
    ),
  );

/** The messages of an event stream, for reading an answer rather than relaying it. */
export const eventMessages = <E>(bytes: Stream.Stream<Uint8Array, E>) =>
  frames(bytes).pipe(Stream.map((frame) => parseMcpMessage(eventData(frame))));

const MAY_ASK = /elicitation|input_required|notifications\/cancelled/;

/** An event stream with every form this gateway answers taken out of it. */
export const relayEvents = <E, E2>(relay: AskingRelay<E>, bytes: Stream.Stream<Uint8Array, E2>) =>
  Stream.unwrap(
    Effect.gen(function* () {
      const asking = yield* FiberMap.make<string | number>();
      return frames(bytes).pipe(
        Stream.flatMap((frame): Stream.Stream<Uint8Array, E> => {
          const pass = Stream.succeed(encoder.encode(frame));
          if (!MAY_ASK.test(frame)) return pass;
          const message = Option.getOrUndefined(parseMcpMessage(eventData(frame)));
          if (message === undefined) return pass;
          if (relay.call !== undefined && settles(relay, message)) {
            return settled(relay, relay.call, message);
          }
          if (relay.clientAsks) return pass;
          if (message.method === "notifications/cancelled") {
            const id = message.params?.requestId;
            return typeof id === "string" || typeof id === "number"
              ? Stream.fromEffect(FiberMap.remove(asking, id)).pipe(Stream.flatMap(() => pass))
              : pass;
          }
          const { id } = message;
          const form = decodeForm(message.params);
          if (message.method !== "elicitation/create" || id === undefined || Option.isNone(form)) {
            return pass;
          }
          return Stream.fromEffectDrain(
            FiberMap.run(
              asking,
              id,
              relay.ask(form.value).pipe(
                Effect.flatMap((answer) =>
                  relay.send({ jsonrpc: "2.0", id, result: { ...answer } }),
                ),
                Effect.catch(() => Effect.logWarning("mcp-gateway.elicitation-reply-failed")),
              ),
            ),
          );
        }),
      );
    }),
  );
