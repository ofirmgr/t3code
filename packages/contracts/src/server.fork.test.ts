import * as Schema from "effect/Schema";
import { describe, expect, it } from "vite-plus/test";

import {
  DEFAULT_SERVER_SETTINGS,
  ServerSettings,
  ServerSettingsUpdateResult,
  decodeSparseServerSettings,
} from "./settings.ts";

const serverSettingsJson = Schema.toCodecJson(ServerSettings);
const encodeServerSettingsJson = Schema.encodeSync(serverSettingsJson);
const serverSettingsUpdateResultJson = Schema.toCodecJson(ServerSettingsUpdateResult);
const encodeServerSettingsUpdateResult = Schema.encodeSync(serverSettingsUpdateResultJson);
const decodeServerSettingsUpdateResult = Schema.decodeUnknownSync(serverSettingsUpdateResultJson);

describe("fork ServerSettings wire encoding", () => {
  it("round-trips an explicit opt-in for prompt suggestions from agent replies", () => {
    const previous = encodeServerSettingsJson(DEFAULT_SERVER_SETTINGS) as Record<string, unknown>;
    delete previous.inlinePromptSuggestionsEnabled;
    expect(decodeServerSettingsUpdateResult(previous).inlinePromptSuggestionsEnabled).toBe(false);
    expect(decodeSparseServerSettings({}).inlinePromptSuggestionsEnabled).toBe(false);
    expect(
      decodeServerSettingsUpdateResult(
        encodeServerSettingsUpdateResult({
          ...DEFAULT_SERVER_SETTINGS,
          inlinePromptSuggestionsEnabled: true,
          sparseWire: true as const,
        }),
      ).inlinePromptSuggestionsEnabled,
    ).toBe(true);
  });
});
