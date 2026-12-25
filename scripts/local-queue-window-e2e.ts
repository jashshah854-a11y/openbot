import assert from "node:assert/strict";
import { mkdirSync, writeFileSync } from "node:fs";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import type { QueueDelivery, QueueSnapshot } from "@openbot/contracts/ipc";
import { runCauseEffect } from "../src/backend/effect-boundary";
import { MailboxStore } from "../src/backend/mailbox-store";
import { OpenBotDatabase } from "../src/backend/openbot-database";
import { localQueueWindow, withLocalQueueWindow } from "../src/main/local-queue-window";
import { activeQueueDeliveries, queuedDeliveriesInOrder } from "../src/renderer/src/queue-reconciliation";

const OUT = resolve(import.meta.dirname, "../.openbot-build/local-queue-window-e2e");
const AGENT = "agent-a";
const SENDER = "agent-b";
const COMPLETED_LIMIT = 100;
const STEPS = 900;
const SHUFFLES = 300;
const FINAL_STATUSES = ["completed", "completed", "completed", "completed", "failed", "interrupted"] as const;

let seed = 20_261_225;
const checks: string[] = [];

function random(limit: number): number {
  seed = (Math.imul(seed, 1_664_525) + 1_013_904_223) >>> 0;
  return Math.floor((seed / 2 ** 32) * limit);
}

function expectedWindow(full: QueueSnapshot): QueueDelivery[] {
  const completed = full.deliveries
    .map((delivery, index) => ({ delivery, index }))
    .filter(({ delivery }) => delivery.status === "completed")
    .sort((a, b) => b.delivery.createdAt.localeCompare(a.delivery.createdAt) || b.index - a.index)
    .slice(0, COMPLETED_LIMIT)
    .map(({ delivery }) => delivery.id);
  const kept = new Set(completed);
  return full.deliveries.filter((delivery) => delivery.status !== "completed" || kept.has(delivery.id));
}

function checkWindow(full: QueueSnapshot): void {
  const untouched = structuredClone(full);
  const shown = localQueueWindow(full);
  assert.deepEqual(full, untouched, "The full queue does not change.");
  assert.deepEqual(shown, { ...full, deliveries: expectedWindow(full) });
  assert.deepEqual(queuedDeliveriesInOrder(shown), queuedDeliveriesInOrder(full));
  assert.deepEqual(activeQueueDeliveries(shown, null), activeQueueDeliveries(full, null));
}

function pick(deliveries: QueueDelivery[]): QueueDelivery | undefined {
  return deliveries[random(deliveries.length)];
}

async function changeQueue(mailbox: MailboxStore, step: number): Promise<void> {
  const deliveries = mailbox.listQueue(AGENT).deliveries;
  const queued = deliveries.filter((delivery) => delivery.status === "queued");
  const running = deliveries.filter((delivery) => delivery.status === "running");
  const action = random(12);
  const next = pick(queued);
  if (action < 4 || !next) {
    await runCauseEffect(
      mailbox.enqueue({
        sender: step % 3 === 0 ? { kind: "user" } : { kind: "agent", agentId: SENDER },
        recipientAgentIds: [AGENT],
        text: `message ${step}`,
      }),
    );
  } else if (action < 8) {
    await runCauseEffect(mailbox.markStarting(next.id));
    await runCauseEffect(mailbox.markRunning(next.id, `turn-${step}`));
  } else if (action === 8) {
    await runCauseEffect(mailbox.cancel(AGENT, next.id));
  } else if (action === 9) {
    const ids = queued.map((delivery) => delivery.id);
    await runCauseEffect(mailbox.reorderQueue(AGENT, ids.reverse()));
  } else if (action === 10) {
    await runCauseEffect(mailbox.updateQueuedMessage(AGENT, next.id, `edited ${step}`, [], []));
  } else {
    const finished = pick(deliveries.filter((delivery) => delivery.status === "completed"));
    if (finished) await runCauseEffect(mailbox.deleteShownMessage(AGENT, finished.id));
  }
  for (const delivery of running.slice(1))
    await runCauseEffect(
      mailbox.markTerminal(delivery.id, FINAL_STATUSES[random(FINAL_STATUSES.length)] ?? "completed"),
    );
}

async function checkMailbox(mailbox: MailboxStore): Promise<void> {
  checkWindow(mailbox.listQueue(AGENT));
  checks.push("empty queue");
  for (let step = 0; step < STEPS; step += 1) {
    await changeQueue(mailbox, step);
    checkWindow(mailbox.listQueue(AGENT));
  }
  const full = mailbox.listQueue(AGENT);
  const statuses = new Set(full.deliveries.map(({ status }) => status));
  for (const status of ["queued", "running", "completed", "failed", "interrupted", "cancelled"] as const)
    assert.ok(statuses.has(status), `The history has a ${status} message.`);
  assert.ok(full.deliveries.filter(({ status }) => status === "completed").length > COMPLETED_LIMIT);
  checks.push(`${STEPS} random sends, edits, moves, starts, ends, cancels and deletes`);

  const held: QueueSnapshot = { ...full, welcome: true, hold: null };
  const event = withLocalQueueWindow({ type: "queue-changed", snapshot: held });
  assert.deepEqual(event, { type: "queue-changed", snapshot: { ...held, deliveries: expectedWindow(full) } });
  const other = { type: "routines-changed", agentId: AGENT } as const;
  assert.equal(withLocalQueueWindow(other), other);
  checks.push("queue events keep the other fields, and other events pass unchanged");

  const changed = full.deliveries.find((delivery) => delivery.sender.kind === "agent");
  assert.ok(changed);
  Object.assign(changed.sender, { agentId: "changed" });
  const reread = mailbox.listQueue(AGENT).deliveries.find((delivery) => delivery.id === changed.id);
  assert.deepEqual(reread?.sender, { kind: "agent", agentId: SENDER });
  checks.push("a change to a listed sender does not change the mailbox");

  for (let round = 0; round < SHUFFLES; round += 1) {
    const deliveries = full.deliveries
      .slice(0, random(full.deliveries.length + 1))
      .map((delivery) => ({ ...delivery, createdAt: new Date(random(200) * 1_000).toISOString() }));
    for (let index = deliveries.length - 1; index > 0; index -= 1) {
      const target = random(index + 1);
      const moved = deliveries[index];
      const swapped = deliveries[target];
      if (!moved || !swapped) continue;
      deliveries[index] = swapped;
      deliveries[target] = moved;
    }
    checkWindow({ agentId: AGENT, deliveries });
  }
  checks.push(`${SHUFFLES} shuffled histories with equal and out-of-order times`);
}

async function main(): Promise<void> {
  const root = await mkdtemp(join(tmpdir(), "openbot-local-queue-window-"));
  const database = new OpenBotDatabase(join(root, "state"));
  try {
    const mailbox = new MailboxStore(join(root, "state"), join(root, "shared"), database);
    await runCauseEffect(mailbox.initialize());
    await checkMailbox(mailbox);
  } finally {
    database.close();
    await rm(root, { recursive: true, force: true });
  }
  mkdirSync(OUT, { recursive: true });
  writeFileSync(join(OUT, "report.json"), `${JSON.stringify({ passed: true, checks }, null, 2)}\n`);
  process.stdout.write(`${checks.join("\n")}\npassed: true, report: ${join(OUT, "report.json")}\n`);
}

await main();
