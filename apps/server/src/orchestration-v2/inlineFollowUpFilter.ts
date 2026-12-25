import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import { INLINE_FOLLOW_UP_START } from "@t3tools/provider-core/server/runtimeInstructions";

export type InlineFollowUpHandler = (
  message: Extract<ProviderAdapter.ProviderAdapterEvent, { type: "message.updated" }>["message"],
  prompt: string | null,
  hadDirective: boolean,
) => void;

type StreamedMessage = { readonly text: string; readonly streaming?: boolean };

function streamedMessage(event: ProviderAdapter.ProviderAdapterEvent): StreamedMessage | null {
  if (event.type === "message.updated" && event.message.role === "assistant") return event.message;
  if (
    event.type === "turn_item.updated" &&
    (event.turnItem.type === "assistant_message" || event.turnItem.type === "reasoning")
  )
    return event.turnItem;
  return null;
}

function withText(
  event: ProviderAdapter.ProviderAdapterEvent,
  text: string,
): ProviderAdapter.ProviderAdapterEvent {
  if (event.type === "message.updated") return { ...event, message: { ...event.message, text } };
  if (
    event.type === "turn_item.updated" &&
    (event.turnItem.type === "assistant_message" || event.turnItem.type === "reasoning")
  )
    return { ...event, turnItem: { ...event.turnItem, text } };
  return event;
}

export function supportsInlineFollowUp(driver: string): boolean {
  return driver !== "codex" && driver !== "claudeAgent" && driver !== "pi";
}

function directivePrompt(line: string): string | null {
  if (line.length > 1_024) return null;
  const start = line.indexOf(INLINE_FOLLOW_UP_START) + INLINE_FOLLOW_UP_START.length;
  const payload = line.slice(start).trimEnd();
  let prompt: unknown;
  if (payload.endsWith("]")) {
    prompt = payload.slice(0, -1);
  } else {
    // A resumed native session can still follow the previous instructions in its history.
    const legacy = /\]\{prompt=(".*")\}$/.exec(payload);
    if (legacy === null) return null;
    try {
      prompt = JSON.parse(legacy[1]!);
    } catch {
      return null;
    }
  }
  return typeof prompt === "string" && prompt.length <= 240 && !/[\r\n]/.test(prompt)
    ? prompt.trim() || null
    : null;
}

function extractInlineFollowUp(
  text: string,
  streaming: boolean,
  reasoning: boolean,
  hasOpenFence: (prefix: string) => boolean,
) {
  let visible = "";
  let cursor = 0;
  let prompt: string | null = null;
  if (text.includes(INLINE_FOLLOW_UP_START)) {
    const lineEnding = /\r\n?|\n/g;
    const directive = reasoning
      ? /^[^\r\n]*:codex-followup\[/gm
      : /^ {0,3}(?:[-*+] )?:codex-followup\[/gm;
    for (const { index: start } of text.matchAll(directive)) {
      if (!reasoning && hasOpenFence(text.slice(0, start))) continue;
      lineEnding.lastIndex = start;
      const newline = lineEnding.exec(text);
      const end = newline?.index ?? text.length;
      visible += text.slice(cursor, start);
      cursor = newline === null ? end : lineEnding.lastIndex;
      if (!reasoning && !streaming && text.slice(cursor).trim() === "") {
        prompt = directivePrompt(text.slice(start, end));
      }
    }
  }
  const lastLineStart = Math.max(text.lastIndexOf("\n"), text.lastIndexOf("\r")) + 1;
  const lastLine = text.slice(lastLineStart);
  const partialMarker = reasoning
    ? lastLine.slice(Math.max(0, lastLine.lastIndexOf(":")))
    : lastLine.replace(/^ {0,3}(?:[-*+] )?/, "");
  const partial =
    (streaming || partialMarker.startsWith(":codex-followup")) &&
    lastLineStart >= cursor &&
    partialMarker !== "" &&
    INLINE_FOLLOW_UP_START.startsWith(partialMarker) &&
    (reasoning || !hasOpenFence(text.slice(0, lastLineStart)));
  return {
    text: visible + text.slice(cursor, partial ? lastLineStart : undefined),
    prompt,
    hadDirective: cursor > 0 || partial,
  };
}

export function filterFollowUp(
  event: ProviderAdapter.ProviderAdapterEvent,
  hasOpenFence: (prefix: string) => boolean,
) {
  if (!supportsInlineFollowUp(event.driver)) return { event, prompt: null, hadDirective: false };
  const reasoning = event.type === "turn_item.updated" && event.turnItem.type === "reasoning";
  const assistant = streamedMessage(event);
  if (assistant === null) return { event, prompt: null, hadDirective: false };
  const { text, prompt, hadDirective } = extractInlineFollowUp(
    assistant.text,
    assistant.streaming === true,
    reasoning,
    hasOpenFence,
  );
  return { event: text === assistant.text ? event : withText(event, text), prompt, hadDirective };
}
