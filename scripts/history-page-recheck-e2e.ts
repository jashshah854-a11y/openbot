import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import {
  AGENT_WELCOME_ITEM_TYPE,
  type AgentExchangeSummary,
  CONTEXT_RESET_ITEM_TYPE,
  type ConversationMessage,
} from "@openbot/contracts/ipc";
import { Effect } from "effect";
import { HistoryTools } from "../src/backend/agent/history-tools";
import { AgentStore } from "../src/backend/agent-store";
import { OpenBotDatabase } from "../src/backend/openbot-database";

interface HistoryCall {
  tool: string;
  args: { limit?: number; query?: string; includeWorkSteps?: boolean };
}
type Selection = Parameters<OpenBotDatabase["readAgentHistory"]>[2];

class RecheckDatabase extends OpenBotDatabase {
  reads = 0;
  pageRecheck = true;
  failPageRecheck = false;
  beforeRecheck: (() => void) | null = null;

  override readAgentHistory(agentId: string, threadId: string, selection: Selection) {
    this.reads += 1;
    if (this.reads === 2) this.beforeRecheck?.();
    if (selection.messageIds && this.failPageRecheck) throw new Error("page recheck failed");
    const page = super.readAgentHistory(agentId, threadId, selection);
    return selection.messageIds && !this.pageRecheck ? { ...page, messages: [] } : page;
  }
}

let seed = Number(process.env.HISTORY_RECHECK_SEED ?? 20261225);
function random(limit: number): number {
  seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
  return Math.floor((seed / 2 ** 32) * limit);
}
function pick<Item>(items: readonly Item[]): Item {
  const item = items[random(items.length)];
  assert.ok(item !== undefined);
  return item;
}

const exchange = (
  id: string,
  direction: "incoming" | "outgoing",
  status: "queued" | "completed",
): AgentExchangeSummary => ({
  direction,
  messageId: id,
  senderAgentId: "sender",
  recipientAgentIds: ["recipient"],
  replyToMessageId: null,
  deliveries: [{ id: `${id}-delivery`, recipientAgentId: "recipient", status, position: 1, error: null }],
});

const DELIVERIES = [null, "completed", "failed", "interrupted", "queued", "starting", "running", "cancelled"] as const;
const ITEMS = [null, null, null, "commentary", AGENT_WELCOME_ITEM_TYPE, "plan"] as const;

function message(index: number, id = `message-${index}`): ConversationMessage {
  const author = pick(["user", "user", "assistant", "assistant", "agent", "system"] as const);
  const itemType = pick(ITEMS);
  const delivery = pick(DELIVERIES);
  return {
    id,
    author,
    source: author === "user" ? pick(["user", "routine"] as const) : author,
    text: `Message ${index} ${"text ".repeat(random(40))}`,
    createdAt: new Date(Date.UTC(2026, 1, 1, 0, 0, index)).toISOString(),
    status: pick(["completed", "completed", "failed", "interrupted"] as const),
    ...(itemType ? { itemType } : {}),
    ...(delivery ? { delivery: { id: `${id}-queue`, status: delivery, position: 1 } } : {}),
    ...(author === "agent"
      ? { exchange: exchange(`exchange-${id}`, pick(["incoming", "outgoing"] as const), "queued") }
      : {}),
  };
}

function reset(index: number, id = `reset-${index}`): ConversationMessage {
  return {
    id,
    author: "system",
    source: "system",
    status: "completed",
    text: "",
    createdAt: new Date(Date.UTC(2026, 1, 1, 0, 0, index)).toISOString(),
    itemType: CONTEXT_RESET_ITEM_TYPE,
  };
}

type Change = { changed: ConversationMessage[]; removed: string[] };
const changes: Record<string, (target: ConversationMessage, all: ConversationMessage[]) => Change> = {
  none: () => ({ changed: [], removed: [] }),
  edit: (target) => ({ changed: [{ ...target, text: `${target.text} changed` }], removed: [] }),
  remove: (target) => ({ changed: [], removed: [target.id] }),
  commentary: (target) => ({ changed: [{ ...target, itemType: "commentary" }], removed: [] }),
  welcome: (target) => ({ changed: [{ ...target, itemType: AGENT_WELCOME_ITEM_TYPE }], removed: [] }),
  plainItem: (target) => ({ changed: [{ ...target, itemType: undefined }], removed: [] }),
  otherAuthor: (target) => ({ changed: [{ ...target, author: "system" }], removed: [] }),
  otherSource: (target) => ({ changed: [{ ...target, source: "routine" }], removed: [] }),
  ...Object.fromEntries(
    DELIVERIES.map((status) => [
      `delivery ${status ?? "none"}`,
      (target: ConversationMessage) => ({
        changed: [{ ...target, delivery: status ? { id: "changed", status, position: 3 } : undefined }],
        removed: [],
      }),
    ]),
  ),
  exchangeDelivery: (target) => ({
    changed: [
      target.exchange ? { ...target, exchange: { ...target.exchange, deliveries: [] } } : { ...target, steered: true },
    ],
    removed: [],
  }),
  exchangeDirection: (target) => ({
    changed: [
      {
        ...target,
        exchange: exchange(target.id, target.exchange?.direction === "outgoing" ? "incoming" : "outgoing", "completed"),
      },
    ],
    removed: [],
  }),
  sameReference: (target) => ({
    changed: [{ ...target, id: `alias-${target.id}`, exchange: exchange(target.id, "outgoing", "completed") }],
    removed: [],
  }),
  replacedByExchange: (target) => ({
    changed: [{ ...target, id: `alias-${target.id}`, exchange: exchange(target.id, "outgoing", "completed") }],
    removed: [target.id],
  }),
  otherMessage: (target) => ({ changed: [message(50_000, `late-${target.id}`)], removed: [] }),
  resetAfter: () => ({ changed: [reset(90_000, "reset-late")], removed: [] }),
  resetBefore: () => ({ changed: [reset(-10, "reset-early")], removed: [] }),
  resetRemoved: (_target, all) => ({
    changed: [],
    removed: all.filter((item) => item.itemType === CONTEXT_RESET_ITEM_TYPE).map((item) => item.id),
  }),
  resetEdited: (_target, all) => ({
    changed: all
      .filter((item) => item.itemType === CONTEXT_RESET_ITEM_TYPE)
      .slice(-1)
      .map((item) => ({ ...item, status: "interrupted" as const })),
    removed: [],
  }),
};

const root = await mkdtemp(join(tmpdir(), "openbot-history-page-"));
const database = new RecheckDatabase(join(root, "state"));
try {
  const store = new AgentStore(join(root, "state"), join(root, "home"), database);
  await Effect.runPromise(store.initialize());
  const agent = await Effect.runPromise(
    store.createAgent({ name: "History", description: "History test", avatarSeed: "history-page", avatarHue: null }),
  );
  const threadId = store.ensureThreadIdNow(agent.id);
  const write = (changedMessages: ConversationMessage[], removedMessageIds: string[]) =>
    database.persistConversationChanges({
      agentId: agent.id,
      threadId,
      activeTurnId: null,
      eventType: "history-test",
      changedMessages,
      removedMessageIds,
    });
  let current = new Map<string, ConversationMessage>();
  const replaceThread = (next: ConversationMessage[]) => {
    write([], [...current.keys()]);
    write(next, []);
    current = new Map(next.map((item) => [item.id, item]));
  };
  const apply = ({ changed, removed }: Change) => {
    write(changed, removed);
    for (const id of removed) current.delete(id);
    for (const item of changed) current.set(item.id, item);
  };
  const thread = (size: number, resets: readonly number[]) => [
    ...Array.from({ length: size }, (_, index) => message(index * 2)),
    ...resets.map((index) => reset(index)),
  ];

  const visible = (selection: Selection) => {
    const page = database.readAgentHistory(agent.id, threadId, selection);
    return { reset: page.resetMessageId, rows: page.messages };
  };
  const oneByOne = (ids: readonly string[], options: Omit<Selection, "limit">) =>
    ids.flatMap((messageId) => {
      try {
        return visible({ ...options, messageId, limit: 1 }).rows.filter((row) => row.message.id === messageId);
      } catch {
        return [];
      }
    });
  const byId = (rows: ReturnType<typeof visible>["rows"]) =>
    [...rows].sort((left, right) => (left.message.id < right.message.id ? -1 : 1));
  let selections = 0;
  let selectedRows = 0;
  for (const resets of [[], [25], [11, 41], [200]]) {
    replaceThread(thread(40, resets));
    const ids = ["missing", ...current.keys()];
    for (const author of [undefined, "user", "assistant", "agent", "system"]) {
      const options = author ? { author } : {};
      const page = visible({ ...options, messageIds: ids, limit: ids.length }).rows;
      assert.deepEqual(byId(page), byId(oneByOne(ids, options)));
      assert.deepEqual(visible({ ...options, messageIds: [], limit: 20 }).rows, []);
      selections += 1;
      selectedRows += page.length;
    }
  }
  assert.ok(selectedRows > 0);

  const tools = new HistoryTools({
    store,
    redact: (text) => text,
    capturedSteps: () => Effect.succeed(null),
    recentThreads: () => [],
  });
  const answer = async (tool: string, args: HistoryCall["args"]) => {
    try {
      const result = await Effect.runPromise(tools.call(agent.id, threadId, tool, args));
      return { accepted: true, value: JSON.stringify(result) };
    } catch (error) {
      return { accepted: false, value: error instanceof Error ? error.message : String(error) };
    }
  };
  const calls: HistoryCall[] = [
    { tool: "history_read", args: { limit: 20 } },
    { tool: "history_read", args: {} },
    { tool: "history_read", args: { limit: 1 } },
    { tool: "history_read", args: { limit: 12, includeWorkSteps: true } },
    { tool: "history_search", args: { query: "message", limit: 10 } },
    { tool: "history_search", args: { query: "no such text" } },
  ];
  const decisions: Record<string, { accepted: number; refused: number }> = {};
  let savedReads = 0;
  const digest = createHash("sha256");
  for (let round = 0; round < 2; round += 1) {
    for (const [name, change] of Object.entries(changes)) {
      for (const call of calls) {
        const start = thread(30, pick([[], [21], [5, 33]]));
        replaceThread(start);
        const shown = new Set(visible({ limit: 20 }).rows.map((row) => row.message.id));
        const candidates = start.filter((item) => shown.has(item.id) || random(8) === 0);
        const target = pick(candidates.length ? candidates : start);
        const mutation = change(target, start);
        const attempt = async (pageRecheck: boolean, failPageRecheck = false) => {
          replaceThread(start);
          database.pageRecheck = pageRecheck;
          database.failPageRecheck = failPageRecheck;
          database.reads = 0;
          database.beforeRecheck = () => apply(mutation);
          const result = await answer(call.tool, call.args);
          database.beforeRecheck = null;
          return { result, reads: database.reads };
        };
        const single = await attempt(false);
        const paged = await attempt(true);
        assert.deepEqual(paged.result, single.result, `${name} ${JSON.stringify(call)}`);
        if (round === 0) assert.deepEqual((await attempt(true, true)).result, single.result);
        savedReads += single.reads - paged.reads;
        digest.update(paged.result.value.replaceAll(/\\*"nextCursor\\*":\\*"[^"]*"/g, ""));
        const count = decisions[name] ?? { accepted: 0, refused: 0 };
        decisions[name] = count;
        count[paged.result.accepted ? "accepted" : "refused"] += 1;
      }
    }
  }
  assert.equal(decisions.none?.refused, 0);
  for (const name of ["edit", "remove", "commentary", "delivery queued", "resetAfter", "replacedByExchange"])
    assert.ok((decisions[name]?.refused ?? 0) > 0, name);
  for (const name of ["otherMessage", "sameReference"]) assert.ok((decisions[name]?.accepted ?? 0) > 0, name);
  assert.ok(savedReads > 0);

  replaceThread(
    Array.from({ length: 40 }, (_, index) => ({
      id: `plain-${index}`,
      author: "assistant" as const,
      text: `Plain ${index}`,
      createdAt: new Date(Date.UTC(2026, 1, 1, 0, 0, index)).toISOString(),
      status: "completed" as const,
    })),
  );
  database.pageRecheck = true;
  database.failPageRecheck = false;
  database.reads = 0;
  assert.equal((await answer("history_read", { limit: 20 })).accepted, true);
  assert.equal(database.reads, 2);

  const out = resolve(".openbot-build/history-page-recheck-e2e");
  await mkdir(out, { recursive: true });
  const report = {
    status: "pass",
    selections,
    selectedRows,
    pageReads: database.reads,
    savedReads,
    digest: digest.digest("hex"),
    decisions,
  };
  await writeFile(join(out, "report.json"), `${JSON.stringify(report, null, 2)}\n`);
  process.stdout.write(`${JSON.stringify(report)}\n`);
} finally {
  database.close();
  await rm(root, { recursive: true, force: true });
}
