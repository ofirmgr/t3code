import { assert, describe, it } from "@effect/vitest";
import {
  MessageId,
  NodeId,
  ProjectId,
  RunId,
  ThreadId,
  type OrchestrationV2AppThread,
} from "@t3tools/contracts";
import { ATTACHMENT_ONLY_BOOTSTRAP_PROMPT } from "@t3tools/shared/composerContextReferences";

import { canSuggestPrompt, repeatsAttachmentPrompt } from "./promptSuggestion.ts";

function makeAppThread(
  overrides: Partial<OrchestrationV2AppThread> = {},
): OrchestrationV2AppThread {
  return {
    id: ThreadId.make("thread:test"),
    projectId: ProjectId.make("project:test"),
    title: "Test thread",
    createdAt: "2026-01-01T00:00:00.000Z",
    updatedAt: "2026-01-01T00:00:00.000Z",
    archivedAt: null,
    deletedAt: null,
    createdBy: "agent",
    creationSource: "mcp",
    lineage: {
      parentThreadId: null,
      rootThreadId: ThreadId.make("thread:test"),
      relationshipToParent: null,
    },
    delegatedFrom: null,
    ...overrides,
  } as OrchestrationV2AppThread;
}

describe("canSuggestPrompt", () => {
  const delegatedCompletion = {
    parentRunId: RunId.make("run:parent"),
    generation: 1,
    taskIds: [NodeId.make("task:1")],
  };

  it("allows delegated-completion wakeups in non-delegated threads", () => {
    assert.isTrue(
      canSuggestPrompt({
        appThread: makeAppThread(),
        message: {
          text: 'Delegated task finished. Read the result with task_status {"taskId":"task:1"}',
          attachments: [],
          createdBy: "agent",
          creationSource: "server",
          delegatedCompletion,
        },
      }),
    );
  });

  it("rejects delegated-completion wakeups in delegated or workflow threads and plain agent messages", () => {
    assert.isFalse(
      canSuggestPrompt({
        appThread: makeAppThread({
          lineage: {
            parentThreadId: ThreadId.make("thread:parent"),
            rootThreadId: ThreadId.make("thread:parent"),
            relationshipToParent: "subagent",
          },
        }),
        message: {
          text: "Delegated task finished.",
          attachments: [],
          createdBy: "agent",
          creationSource: "server",
          delegatedCompletion,
        },
      }),
    );
    assert.isFalse(
      canSuggestPrompt({
        appThread: makeAppThread({
          workflowRun: { workflowRunId: "wf:1", stepId: "step:1" } as never,
        }),
        message: {
          text: "Delegated task finished.",
          attachments: [],
          createdBy: "agent",
          creationSource: "server",
          delegatedCompletion,
        },
      }),
    );
    assert.isFalse(
      canSuggestPrompt({
        appThread: makeAppThread(),
        message: {
          text: "Automated agent message",
          attachments: [],
          createdBy: "agent",
          creationSource: "server",
        },
      }),
    );
  });
});

describe("repeatsAttachmentPrompt", () => {
  it("rejects the attachment-only placeholder after a text-only turn", () => {
    const turn = {
      message: {
        messageId: MessageId.make("message:follow-up"),
        text: "Thanks, now fix the bug.",
        attachments: [],
        createdBy: "user",
        creationSource: "server",
      },
    } as const;
    assert.isTrue(repeatsAttachmentPrompt(turn, ATTACHMENT_ONLY_BOOTSTRAP_PROMPT));
    assert.isTrue(
      repeatsAttachmentPrompt(turn, `Ultrathink:\n${ATTACHMENT_ONLY_BOOTSTRAP_PROMPT}`),
    );
    assert.isTrue(
      repeatsAttachmentPrompt(turn, "[User attached one or more files without additional text.]"),
    );
    assert.isFalse(repeatsAttachmentPrompt(turn, "Run the tests."));
  });
});
