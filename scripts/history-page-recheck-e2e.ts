import assert from "node:assert/strict";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { CONTEXT_RESET_ITEM_TYPE, type ConversationMessage } from "@openbot/contracts/ipc";
import { sourceText } from "@openbot/i18n/source";
import { Effect } from "effect";
import { z } from "zod";
import { HistoryTools } from "../src/backend/agent/history-tools";
import { AgentStore } from "../src/backend/agent-store";
import { OpenBotDatabase } from "../src/backend/openbot-database";

// Run a competing write after the initial history page is read and before its final verification.
class HistoryTestDatabase extends OpenBotDatabase {
  reads = 0;
  beforeVerification?: () => void;

  override readAgentHistory(...args: Parameters<OpenBotDatabase["readAgentHistory"]>) {
    this.reads += 1;
    if (this.reads === 2) this.beforeVerification?.();
    return super.readAgentHistory(...args);
  }
}

const root = await mkdtemp(join(tmpdir(), "openbot-history-page-"));
const database = new HistoryTestDatabase(join(root, "state"));
try {
  const store = new AgentStore(join(root, "state"), join(root, "home"), database);
  await Effect.runPromise(store.initialize());
  const agent = await Effect.runPromise(
    store.createAgent({ name: "History", description: "History test", avatarSeed: "history-page", avatarHue: null }),
  );
  const threadId = store.ensureThreadIdNow(agent.id);
  const messages: ConversationMessage[] = Array.from({ length: 20 }, (_, i) => ({
    id: `message-${i}`,
    author: "assistant",
    text: `Message ${i}`,
    createdAt: new Date(Date.UTC(2026, 1, 1, 0, 0, i)).toISOString(),
    status: "completed",
  }));
  const write = (changedMessages: ConversationMessage[], removedMessageIds: string[] = []) =>
    database.persistConversationChanges({
      agentId: agent.id,
      threadId,
      activeTurnId: null,
      eventType: "history-test",
      changedMessages,
      removedMessageIds,
    });
  write(messages);
  const service = new HistoryTools({
    store,
    redact: (text) => text,
    capturedSteps: () => Effect.succeed(null),
    recentThreads: () => [],
  });
  const read = () => Effect.runPromise(service.call(agent.id, threadId, "history_read", { limit: 20 }));
  const response = await read();
  assert.ok(response.success && response.contentItems[0]);
  const page = z
    .object({ messages: z.array(z.object({ messageId: z.string() })) })
    .parse(JSON.parse(response.contentItems[0].text));
  assert.deepEqual(
    page.messages.map((entry) => entry.messageId),
    messages.map((message) => message.id).reverse(),
  );
  assert.equal(database.reads, 2);

  const target = messages[8];
  assert.ok(target);
  const mutations = {
    edit: () => write([{ ...target, text: "Changed while reading" }]),
    remove: () => write([], [target.id]),
    hide: () => write([{ ...target, itemType: "commentary" }]),
    reset: () =>
      write([
        {
          id: "reset",
          createdAt: "2026-02-02T00:00:00.000Z",
          author: "system",
          source: "system",
          status: "completed",
          text: "",
          itemType: CONTEXT_RESET_ITEM_TYPE,
        },
      ]),
  };
  for (const mutate of Object.values(mutations)) {
    write([target]);
    database.reads = 0;
    database.beforeVerification = mutate;
    await assert.rejects(read, { message: sourceText("error.agent.historyUnavailable") });
    assert.equal(database.reads, 2);
  }

  const out = resolve(import.meta.dirname, "../.openbot-build/history-page-recheck-e2e");
  await mkdir(out, { recursive: true });
  await writeFile(
    join(out, "report.json"),
    JSON.stringify({ returned: page.messages.length, reads: 2, rejected: Object.keys(mutations) }),
  );
} finally {
  database.close();
  await rm(root, { recursive: true, force: true });
}
