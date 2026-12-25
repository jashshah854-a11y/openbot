import assert from "node:assert/strict";
import { existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { chmod, mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { Effect } from "effect";
import { completeLines } from "./complete-lines";

const OUT = resolve(import.meta.dirname, "../.openbot-build/usage-idle-pacing-e2e");
const MODEL = "gpt-5.5";
const MINUTE = 60_000;
const IDLE_HOURS = 6;
const root = await mkdtemp(join(tmpdir(), "openbot-usage-idle-pacing-"));
const home = join(root, "home");
const startLog = join(root, "starts.jsonl");
const stateFile = join(root, "state.json");

process.env.HOME = home;
process.env.CODEX_HOME = join(home, ".codex");
delete process.env.OPENBOT_CODEX_PATH;
mkdirSync(home, { recursive: true });

const realNow = Date.now.bind(Date);
let skewMs = 0;
Date.now = () => realNow() + skewMs;

const { ConversationRuntime } = await import("../src/backend/agent/conversation-runtime");
const { ProviderRuntime } = await import("../src/backend/agent/provider-runtime");
const { AgentStore } = await import("../src/backend/agent-store");
const { runCauseEffect } = await import("../src/backend/effect-boundary");
const { OpenBotDatabase } = await import("../src/backend/openbot-database");
const { createUsageViewRefresh } = await import("../src/renderer/src/features/usage/usage-view-refresh");
const { BUILT_IN_PROVIDER_DRIVERS, NO_PROVIDER_CREDENTIALS } = await import("../src/backend/provider-drivers");

const FAKE_CODEX = `#!/usr/bin/env node
const fs = require("node:fs");
if (process.argv.includes("--version")) {
  process.stdout.write("codex-cli 99.0.0\\n");
  process.exit(0);
}
fs.appendFileSync(${JSON.stringify(startLog)}, JSON.stringify({ pid: process.pid }) + "\\n");
const state = () => JSON.parse(fs.readFileSync(${JSON.stringify(stateFile)}, "utf8"));
if (state().mode === "disconnected") process.exit(1);
process.stdout.on("error", (error) => {
  if (error.code === "EPIPE") process.exit(0);
  throw error;
});
const write = (message) => process.stdout.write(JSON.stringify(message) + "\\n");
const answer = (message) => {
  switch (message.method) {
    case "initialize": return write({ id: message.id, result: {} });
    case "account/read": return write({ id: message.id, result: { account: { type: "chatgpt", email: "codex@example.com" } } });
    case "account/rateLimits/read": {
      const { mode, usedPercent, resetsAt } = state();
      if (mode === "failing") return write({ id: message.id, error: { code: -32000, message: "HTTP 429 Too Many Requests" } });
      const result = { rateLimits: { limitId: "codex", primary: { usedPercent, windowDurationMins: 300, resetsAt }, secondary: null }, rateLimitsByLimitId: null };
      return setTimeout(() => write({ id: message.id, result }), mode === "slow" ? 2000 : 0);
    }
    case "model/list": return write({ id: message.id, result: { data: [{ model: "${MODEL}", displayName: "GPT-5.5" }] } });
    case "plugin/list": return write({ id: message.id, result: { marketplaces: [] } });
    case "config/read": return write({ id: message.id, result: { config: { mcp_servers: {} }, layers: [] } });
    case "config/batchWrite": return write({ id: message.id, result: {} });
    default: return write({ id: message.id, error: { code: -32601, message: "Method not found: " + message.method } });
  }
};
let buffer = "";
process.stdin.setEncoding("utf8");
process.stdin.on("data", (chunk) => {
  buffer += chunk;
  let newline = buffer.indexOf("\\n");
  while (newline >= 0) {
    const line = buffer.slice(0, newline);
    buffer = buffer.slice(newline + 1);
    if (line) {
      const message = JSON.parse(line);
      if (message.method && message.id !== undefined) answer(message);
    }
    newline = buffer.indexOf("\\n");
  }
});
process.stdin.on("end", () => process.exit(0));
setInterval(() => {}, 1000);
`;

interface CaseReport {
  name: string;
  details: unknown;
  passed: boolean;
}

interface UsageState {
  mode: "ok" | "slow" | "failing" | "disconnected";
  usedPercent: number;
  resetsAt: number;
}

const report: { cases: CaseReport[]; passed: boolean; error?: string } = { cases: [], passed: false };
const farReset = Math.floor(realNow() / 1000) + 30 * 86_400;
let state: UsageState = { mode: "ok", usedPercent: 3, resetsAt: farReset };

function setState(next: Partial<UsageState>): void {
  state = { ...state, ...next };
  writeFileSync(stateFile, JSON.stringify(state));
}

function starts(): number {
  if (!existsSync(startLog)) return 0;
  return completeLines(readFileSync(startLog, "utf8")).filter(Boolean).length;
}

async function installFakeCodex(directory: string): Promise<string> {
  await mkdir(directory, { recursive: true });
  if (process.platform !== "win32") {
    const path = join(directory, "codex");
    await writeFile(path, FAKE_CODEX);
    await chmod(path, 0o755);
    return path;
  }
  await writeFile(join(directory, "codex.cjs"), FAKE_CODEX);
  const path = join(directory, "codex.cmd");
  await writeFile(path, '@echo off\r\nnode "%~dp0codex.cjs" %*\r\n');
  return path;
}

setState({});
const executable = await installFakeCodex(join(root, "codex"));
const database = new OpenBotDatabase(join(root, "profile"));
const store = new AgentStore(join(root, "profile"), home, database);
const providers = new ProviderRuntime({
  offProviders: BUILT_IN_PROVIDER_DRIVERS.map((driver) => driver.id).filter((id) => id !== "codex"),
  conversation: new ConversationRuntime(
    store,
    () => undefined,
    () => store.list(),
  ),
  hooks: {
    bindClient: () => undefined,
    onProvidersReady: () => Effect.void,
    onProviderLost: () => undefined,
    onClientStopped: () => Effect.void,
    isStopping: () => false,
    isProviderBusy: () => false,
    isAgentBusy: () => false,
    isProviderAssigned: () => true,
    onAgentClientLost: () => Effect.void,
    sharedRoot: () => join(root, "shared"),
    onProviderResumed: () => undefined,
    onProviderActivated: () => Effect.void,
    captureConfigRevision: () => 0,
  },
  emit: () => undefined,
  emitError: () => undefined,
  requestTimeoutMs: 10_000,
  longStartTimeoutMs: 15_000,
  preferredProvider: "codex",
  clientFactory: null,
  bundledExecutables: { codex: executable },
  credentials: NO_PROVIDER_CREDENTIALS,
  redactMcp: (text) => text,
  idleRelease: { afterMs: 365 * 86_400_000, checkMs: 86_400_000, unassignedAfterMs: 365 * 86_400_000 },
});

async function percent(): Promise<number | null> {
  const usage = await runCauseEffect(providers.usage());
  return usage.limits.find((limit) => limit.id === "codex")?.primary?.usedPercent ?? null;
}

async function pollAfter(minutes: number): Promise<{ started: number; percent: number | null }> {
  skewMs += minutes * MINUTE;
  const before = starts();
  const shown = await percent();
  return { started: starts() - before, percent: shown };
}

async function pollUntilRead(limit: number): Promise<{ polls: number; percent: number | null }> {
  for (let polls = 1; polls <= limit; polls += 1) {
    const poll = await pollAfter(5);
    if (poll.started > 0) return { polls, percent: poll.percent };
  }
  throw new Error(`No usage read in ${limit} polls.`);
}

async function stayQuiet(minutes: number): Promise<void> {
  for (let polls = 0; polls < 48; polls += 1) await pollAfter(5);
  await pollUntilRead(12);
  for (let waited = 5; waited <= minutes; waited += 5) assert.equal((await pollAfter(5)).started, 0);
}

function pass(name: string, details: unknown): void {
  report.cases.push({ name, details, passed: true });
}

try {
  await runCauseEffect(providers.start());
  assert.equal(await percent(), 3);
  assert.equal(await runCauseEffect(providers.releaseSharedProcess("codex")), false);

  const readAt: number[] = [];
  let unknownReserve = 0;
  for (let minutes = 5; minutes <= IDLE_HOURS * 60; minutes += 5) {
    const poll = await pollAfter(5);
    assert.equal(poll.percent, 3);
    if (poll.started > 0) readAt.push(minutes);
    if (providers.remainingForBackground("codex", undefined, MODEL) === null) unknownReserve += 1;
  }
  const idle = { polls: (IDLE_HOURS * 60) / 5, processes: readAt.length, readAt, unknownReserve };
  process.stdout.write(`${JSON.stringify(idle)}\n`);
  assert.equal(unknownReserve, 0, "Background work still knows the remaining usage.");
  assert.ok(readAt.length <= 10, `Few reads start while the usage does not change: ${readAt.length}`);
  assert.ok(
    readAt.every((minutes, index) => minutes - (readAt[index - 1] ?? 0) <= 60),
    "No wait is longer than an hour.",
  );
  pass("reads of an idle provider wait longer while the usage does not change", idle);

  setState({ usedPercent: 9 });
  assert.equal((await pollAfter(5)).started, 0);
  const beforeAsked = starts();
  await runCauseEffect(providers.readUsageNow("codex"));
  const asked = { started: starts() - beforeAsked, percent: await percent() };
  assert.deepEqual(asked, { started: 1, percent: 9 });
  pass("a refresh by the user reads during the longer wait", asked);

  await pollAfter(5);
  await pollAfter(10);
  setState({ usedPercent: 10 });
  const found = await pollUntilRead(12);
  assert.equal(found.percent, 10);
  const moving: number[] = [];
  for (let usedPercent = 11; usedPercent <= 14; usedPercent += 1) {
    setState({ usedPercent });
    const poll = await pollAfter(5);
    assert.deepEqual(poll, { started: 1, percent: usedPercent });
    moving.push(usedPercent);
  }
  pass("a change made outside the app returns the reads to each poll", { found, moving });

  await pollAfter(5);
  await pollAfter(10);
  assert.equal((await pollAfter(5)).started, 0);
  setState({ usedPercent: 20 });
  await runCauseEffect(providers.ensureProvider("codex"));
  assert.equal(await runCauseEffect(providers.releaseSharedProcess("codex")), false);
  const afterUse = await pollAfter(5);
  assert.deepEqual(afterUse, { started: 1, percent: 20 });
  pass("the first poll after the provider ran reads", afterUse);

  setState({ usedPercent: 21, resetsAt: Math.floor(Date.now() / 1000) + 22 * 60 });
  assert.equal((await pollAfter(5)).percent, 21);
  await pollAfter(5);
  await pollAfter(10);
  setState({ usedPercent: 0, resetsAt: farReset });
  const reset = await pollAfter(5);
  assert.deepEqual(reset, { started: 1, percent: 0 });
  pass("the first poll after a window resets reads", reset);

  const view = createUsageViewRefresh({
    target: () => "local",
    refresh: async (provider) => {
      assert.equal(provider, "codex");
      await runCauseEffect(providers.readUsageNow("codex"));
    },
  });
  const openView = async (minutes: number) => {
    skewMs += minutes * MINUTE;
    const before = starts();
    await view.view("codex");
    return { started: starts() - before, percent: await percent() };
  };
  await stayQuiet(40);
  setState({ usedPercent: 30 });
  assert.equal(await percent(), 0, "A poll during the longer wait keeps the last reading.");
  const opened = await openView(0);
  assert.deepEqual(opened, { started: 1, percent: 30 });
  setState({ usedPercent: 31 });
  const again = await openView(3);
  assert.deepEqual(again, { started: 0, percent: 30 });
  const later = await openView(3);
  assert.deepEqual(later, { started: 1, percent: 31 });
  pass("a view opened after 40 quiet minutes reads once", { opened, again, later });

  await stayQuiet(40);
  setState({ usedPercent: 85 });
  assert.equal(providers.remainingForBackground("codex", undefined, MODEL), 69);
  const beforeDecision = starts();
  await runCauseEffect(providers.readPoolUsage("codex"));
  const decision = {
    started: starts() - beforeDecision,
    remaining: providers.remainingForBackground("codex", undefined, MODEL),
  };
  assert.deepEqual(decision, { started: 1, remaining: 15 });
  await runCauseEffect(providers.readPoolUsage("codex"));
  assert.equal(starts() - beforeDecision, 1, "A second decision at once keeps the new reading.");
  pass("a decision after 40 quiet minutes reads first", decision);

  setState({ mode: "slow", usedPercent: 5 });
  skewMs += 5 * MINUTE;
  const beforeSlow = starts();
  const slow = await Promise.all(Array.from({ length: 5 }, () => percent()));
  assert.deepEqual(slow, [5, 5, 5, 5, 5]);
  assert.equal(starts() - beforeSlow, 1);
  pass("polls at once share one slow read", { slow });

  const failures: { mode: string; percent: number | null; next: { polls: number; percent: number | null } }[] = [];
  for (const mode of ["failing", "disconnected"] as const) {
    setState({ mode: "ok", usedPercent: state.usedPercent + 1 });
    const good = await pollUntilRead(13);
    assert.equal(good.percent, state.usedPercent);
    setState({ mode });
    const failed = await pollAfter(5);
    assert.ok(failed.started > 0);
    assert.equal(failed.percent, good.percent, "A failed read keeps the last reading.");
    setState({ mode: "ok", usedPercent: state.usedPercent + 1 });
    const next = await pollUntilRead(2);
    assert.equal(next.percent, state.usedPercent, "The read after the failure wait shows the new usage.");
    failures.push({ mode, percent: failed.percent, next });
  }
  pass("a failed read keeps the reading and the usual retry", failures);
  report.passed = true;
} catch (error) {
  report.error = error instanceof Error ? (error.stack ?? error.message) : String(error);
  process.exitCode = 1;
} finally {
  for (const client of await runCauseEffect(providers.dispose())) await runCauseEffect(client.stop());
  database.close();
  Date.now = realNow;
  mkdirSync(OUT, { recursive: true });
  writeFileSync(join(OUT, "report.json"), `${JSON.stringify(report, null, 2)}\n`);
  await rm(root, { recursive: true, force: true });
  process.stdout.write(`${report.passed ? "PASS" : "FAIL"} ${join(OUT, "report.json")}\n`);
  if (report.error) process.stdout.write(`${report.error}\n`);
}
