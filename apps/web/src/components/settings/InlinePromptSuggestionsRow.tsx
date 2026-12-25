import { useGT } from "gt-react";

import { ScopedSwitch } from "./ScopedSwitch";
import { SettingsRow } from "./settingsLayout";
import { useSearchableSetting } from "./settingsSearch";
import { useScopedSettings, useUpdateScopedSettings } from "./useScopedSettings";

export function InlinePromptSuggestionsRow() {
  const searchableSetting = useSearchableSetting();
  const settings = useScopedSettings();
  const updateSettings = useUpdateScopedSettings();
  const gt = useGT();
  return (
    <SettingsRow
      serverScoped
      {...searchableSetting("inline-prompt-suggestions")}
      settingKeys={["inlinePromptSuggestionsEnabled"]}
      description={gt`Ask agents to include a suggestion in their reply. Codex, Claude, and Pi keep their own suggestions. Requires Suggest next prompt in Threads settings.`}
      control={
        <ScopedSwitch
          settingKeys={["inlinePromptSuggestionsEnabled"]}
          checked={settings.inlinePromptSuggestionsEnabled}
          onCheckedChange={(checked) =>
            updateSettings({ inlinePromptSuggestionsEnabled: Boolean(checked) })
          }
          aria-label={gt`Prompt suggestions from agent replies`}
        />
      }
    />
  );
}
