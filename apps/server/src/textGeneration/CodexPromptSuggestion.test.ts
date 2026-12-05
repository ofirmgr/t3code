import * as NodeServices from "@effect/platform-node/NodeServices";
import { it } from "@effect/vitest";
import { CodexSettings, ProviderInstanceId } from "@t3tools/contracts";
import { writeFakeCli } from "@t3tools/provider-testing/fakeCli";
import { createModelSelection } from "@t3tools/shared/model";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import { expect } from "vite-plus/test";

import * as ServerConfig from "../config.ts";
import { makeCodexTextGeneration } from "./CodexTextGeneration.ts";

const decodeCodexSettings = Schema.decodeSync(CodexSettings);
const layerCodexPromptSuggestionTest = ServerConfig.ServerConfig.layerTest(process.cwd(), {
  prefix: "t3code-codex-prompt-suggestion-test-",
}).pipe(Layer.provideMerge(NodeServices.layer));

const prompt = "Predict the user's next reply.";
const modelSelection = createModelSelection(ProviderInstanceId.make("codex"), "gpt-6-luna", [
  { id: "reasoningEffort", value: "low" },
]);

const generateSuggestion = (models: ReadonlyArray<string>, source: string) =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const directory = yield* fs.makeTempDirectoryScoped({ prefix: "t3code-codex-suggestion-" });
    const binaryPath = writeFakeCli({ directory, name: "codex", source });
    const textGeneration = yield* makeCodexTextGeneration(
      decodeCodexSettings({ binaryPath }),
      undefined,
      Effect.succeed({
        version: null,
        models: models.map((slug) => ({ slug, name: slug, isCustom: false, capabilities: null })),
      }),
    );
    return yield* textGeneration.generatePromptSuggestion({
      cwd: directory,
      prompt,
      modelSelection,
    });
  }).pipe(Effect.scoped);

it.layer(layerCodexPromptSuggestionTest)("Codex prompt suggestions", (it) => {
  it.effect("generates a follow-up with exactly Luna at low effort", () =>
    Effect.gen(function* () {
      const result = yield* generateSuggestion(
        ["gpt-6-luna", "gpt-6-astra"],
        `
          import { strict as assert } from "node:assert";
          import { writeFileSync } from "node:fs";

          const args = process.argv.slice(2);
          if (args.at(-3) === "mcp") {
            assert.deepEqual(args.slice(-2), ["list", "--json"]);
            process.stdout.write("[]");
          } else {
            assert.equal(args[0], "exec");
            assert.ok(args.includes("--ephemeral"));
            assert.equal(args[args.indexOf("--model") + 1], "gpt-6-luna");
            assert.ok(args.includes('model_reasoning_effort="low"'));
            const chunks = [];
            for await (const chunk of process.stdin) chunks.push(chunk);
            assert.ok(Buffer.concat(chunks).toString("utf8").includes(${JSON.stringify(prompt)}));
            const outputPath = args[args.indexOf("--output-last-message") + 1];
            writeFileSync(outputPath, JSON.stringify({ text: "Use Python." }));
          }
        `,
      );
      expect(result.text).toBe("Use Python.");
    }),
  );

  it.effect("does not use a fallback model for follow-ups", () =>
    Effect.gen(function* () {
      const error = yield* generateSuggestion(
        ["gpt-6-astra"],
        'throw new Error("The CLI should not run when Luna is unavailable.");',
      ).pipe(Effect.flip);
      expect(error).toMatchObject({
        _tag: "TextGenerationError",
        detail: "The Codex account cannot use gpt-6-luna for prompt suggestions.",
      });
    }),
  );
});
