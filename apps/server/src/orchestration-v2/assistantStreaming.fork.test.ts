import { MessageId, ThreadId, TurnItemId } from "@t3tools/contracts/baseSchemas";
import { ProviderDriverKind } from "@t3tools/contracts/providerInstance";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as DateTime from "effect/DateTime";
import { assert, it } from "vite-plus/test";
import { makeAssistantStreamingFilter } from "./assistantStreaming.ts";

const createdAt = DateTime.makeUnsafe(0);
const snapshot = (id: string, text: string, streaming: boolean) =>
  ({
    type: "message.updated",
    driver: ProviderDriverKind.make("codex"),
    message: {
      createdBy: "agent",
      creationSource: "provider",
      id: MessageId.make(id),
      threadId: ThreadId.make("thread"),
      runId: null,
      nodeId: null,
      role: "assistant",
      text,
      attachments: [],
      streaming,
      createdAt,
      updatedAt: createdAt,
    },
  }) satisfies ProviderAdapter.ProviderAdapterEvent;
const reasoning = (id: string, text: string, streaming: boolean) =>
  ({
    type: "turn_item.updated",
    driver: ProviderDriverKind.make("codex"),
    turnItem: {
      id: TurnItemId.make(id),
      threadId: ThreadId.make("thread"),
      runId: null,
      nodeId: null,
      providerThreadId: null,
      providerTurnId: null,
      nativeItemRef: null,
      parentItemId: null,
      ordinal: 1,
      status: streaming ? "running" : "completed",
      title: null,
      startedAt: createdAt,
      completedAt: null,
      updatedAt: createdAt,
      type: "reasoning",
      text,
      streaming,
    },
  }) satisfies ProviderAdapter.ProviderAdapterEvent;
const shown = (event: ProviderAdapter.ProviderAdapterEvent | null) =>
  event?.type === "message.updated"
    ? event.message.text
    : event?.type === "turn_item.updated" && event.turnItem.type === "reasoning"
      ? event.turnItem.text
      : null;

it("keeps a streamed follow-up out of idle flushes and delivers it only after the message ends", () => {
  const suggestions: Array<string | null> = [];
  const filter = makeAssistantStreamingFilter("paragraph", 800, (_, prompt) => {
    suggestions.push(prompt);
  });
  const update = (text: string, streaming: boolean) => ({
    ...snapshot("m", text, streaming),
    driver: ProviderDriverKind.make("antigravity"),
  });
  const reply = "The parser is ready.\n";

  filter.filter(update(`${reply}:codex-foll`, true), 0);
  assert.deepEqual(filter.takeIdleFlushes(800).map(shown), [reply]);
  const directive = ":codex-followup[Add a unit test for the sample parser]";
  filter.filter(update(reply + directive, true), 900);
  assert.deepEqual(filter.takeIdleFlushes(1_700), []);
  assert.deepEqual(suggestions, []);

  assert.equal(shown(filter.filter(update(reply + directive, false), 1_800)), reply);
  assert.deepEqual(suggestions, ["Add a unit test for the sample parser"]);

  const thought = "The user wants the next step.\n";
  const reasoningUpdate = (text: string, streaming: boolean) => ({
    ...reasoning("r", text, streaming),
    driver: ProviderDriverKind.make("opencode"),
  });
  filter.filter(reasoningUpdate(`${thought}Include this: \`:codex-foll`, true), 1_900);
  assert.deepEqual(filter.takeIdleFlushes(2_700).map(shown), [thought]);
  const completeThought = reasoningUpdate(`${thought}Include this: \`${directive}\``, false);
  assert.equal(shown(filter.filter(completeThought, 2_800)), thought);
  assert.deepEqual(suggestions, ["Add a unit test for the sample parser"]);
});

it("accepts old follow-ups still emitted in a resumed session", () => {
  const directive = ':codex-followup[Add a test]{prompt="Add a test for \\"quotes\\""}';
  const suggestions: Array<string | null> = [];
  const filter = makeAssistantStreamingFilter("turn", undefined, (_, prompt) => {
    suggestions.push(prompt);
  });
  const reply = {
    ...snapshot("m", `The parser is ready.\n${directive}`, false),
    driver: ProviderDriverKind.make("opencode"),
  };
  assert.equal(shown(filter.filter(reply, 0)), "The parser is ready.\n");
  assert.deepEqual(suggestions, ['Add a test for "quotes"']);
});

it("distinguishes a missing follow-up from an unusable directive", () => {
  const results: Array<{ prompt: string | null; hadDirective: boolean }> = [];
  const filter = makeAssistantStreamingFilter("turn", undefined, (_, prompt, hadDirective) => {
    results.push({ prompt, hadDirective });
  });
  const driver = ProviderDriverKind.make("opencode");
  filter.filter({ ...snapshot("m", "The parser is ready.", false), driver }, 0);
  filter.filter(
    { ...snapshot("n", "The parser is ready.\n:codex-followup[Add a test", false), driver },
    1,
  );
  assert.deepEqual(results, [
    { prompt: null, hadDirective: false },
    { prompt: null, hadDirective: true },
  ]);
});

it("preserves code examples and native follow-ups while stripping directives without a callback", () => {
  const directive = ':codex-followup[Next prompt]{prompt="Add tests"}';
  const filter = makeAssistantStreamingFilter("turn", undefined, (_, prompt) => {
    assert.isNull(prompt);
  });
  const example = `Example:\n\n\`\`\`markdown\n${directive}\n\`\`\``;
  assert.equal(
    shown(
      filter.filter(
        { ...snapshot("m", example, false), driver: ProviderDriverKind.make("opencode") },
        0,
      ),
    ),
    example,
  );
  assert.equal(shown(filter.filter(snapshot("m", directive, false), 1)), directive);

  const withoutCallback = makeAssistantStreamingFilter("paragraph", 800);
  const antigravity = ProviderDriverKind.make("antigravity");
  const partial = {
    ...snapshot("m", "Done.\n:codex-foll", true),
    driver: antigravity,
  };
  assert.isTrue(withoutCallback.holds(partial, 0));
  assert.equal(shown(withoutCallback.filter(partial, 0)), null);
  assert.deepEqual(withoutCallback.takeIdleFlushes(800).map(shown), ["Done.\n"]);
  const finalReply = {
    ...snapshot("m", `Done.\n${directive}`, false),
    driver: antigravity,
  };
  assert.equal(shown(withoutCallback.filter(finalReply, 900)), "Done.\n");
});
