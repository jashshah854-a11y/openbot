import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import type { McpServerConfig } from "@openbot/contracts/ipc";
import { ClaudeAgentClient } from "../src/backend/claude-client";
import { runCauseEffect } from "../src/backend/effect-boundary";
import { getRecord, getString } from "../src/backend/protocol";

const OUT = resolve(import.meta.dirname, "../.openbot-build/claude-routine-mcp-wait-e2e");
const FULL_WAIT_MS = 30_000;
const SHORT_WAIT_MS = 2_000;
const TOLERANCE_MS = 1_500;
const NEVER = Number.POSITIVE_INFINITY;

interface ServerRow {
  status: "connected" | "pending" | "failed" | "needs-auth" | "disabled";
  error?: string;
}

interface Behavior {
  at: (elapsedMs: number, reconnected: boolean) => ServerRow;
  reconnectMs?: number;
}

const connected: ServerRow = { status: "connected" };
const forbidden: ServerRow = { status: "failed", error: "Error POSTing to endpoint (HTTP 403)" };
const always = (row: ServerRow): Behavior => ({ at: () => row });
const slow = (readyMs: number): Behavior => ({
  at: (elapsedMs) => (elapsedMs >= readyMs ? connected : { status: "pending" }),
});
const failsUntil = (readyMs: number): Behavior => ({
  at: (elapsedMs, reconnected) => (elapsedMs >= readyMs && reconnected ? connected : forbidden),
});

interface Run {
  servers: Record<string, Behavior>;
  header?: string;
  waitMs: number;
  connectedAtStart: string[];
  connectedLater?: string[];
  workMs?: number;
  stopAfterMs?: number;
  copies?: number;
}

const run = (
  servers: Record<string, Behavior>,
  waitMs: number,
  connectedAtStart: string[] = [],
  extra: Omit<Run, "servers" | "waitMs" | "connectedAtStart"> = {},
): Run => ({ servers, waitMs, connectedAtStart, ...extra });

const hanging: Behavior = { ...always(forbidden), reconnectMs: NEVER };
const readyAfterTenSeconds = run({ a: slow(10_000) }, 10_000, ["a"]);
const failedTwice = (behavior: Behavior, next: Run[]): Run[] => [
  run({ a: behavior }, FULL_WAIT_MS),
  run({ a: behavior }, FULL_WAIT_MS),
  ...next,
];

const CASES: Record<string, Run[]> = {
  ready: [run({ a: always(connected) }, 0, ["a"]), run({ a: always(connected) }, 0, ["a"])],
  "slow 2 s": [run({ a: slow(2_000) }, 2_000, ["a"]), run({ a: slow(2_000) }, 2_000, ["a"])],
  "slow 10 s": [run({ a: slow(10_000) }, 10_000, ["a"]), run({ a: slow(10_000) }, 10_000, ["a"])],
  "slow 25 s": [run({ a: slow(25_000) }, 25_000, ["a"]), run({ a: slow(25_000) }, 25_000, ["a"])],
  "needs sign-in": [run({ a: always({ status: "needs-auth" }) }, 0), run({ a: always({ status: "needs-auth" }) }, 0)],
  disabled: [run({ a: always({ status: "disabled" }) }, 0)],
  "failed with 401": [run({ a: always({ status: "failed", error: "HTTP 401 Unauthorized" }) }, 0)],
  "failed with 403": failedTwice(always(forbidden), [run({ a: always(forbidden) }, SHORT_WAIT_MS)]),
  "failed, connecting again hangs": failedTwice(hanging, [run({ a: hanging }, SHORT_WAIT_MS)]),
  "never answers": failedTwice(slow(NEVER), [run({ a: slow(NEVER) }, SHORT_WAIT_MS)]),
  "fails, then can connect after 8 s of a first run": [run({ a: failsUntil(8_000) }, 12_000, ["a"])],
  "failed once, then ready after 10 s": [run({ a: always(forbidden) }, FULL_WAIT_MS), readyAfterTenSeconds],
  "never answered once, then ready after 10 s": [run({ a: slow(NEVER) }, FULL_WAIT_MS), readyAfterTenSeconds],
  "failed once in two runs at the same time, then ready after 10 s": [
    run({ a: always(forbidden) }, FULL_WAIT_MS, [], { copies: 2 }),
    readyAfterTenSeconds,
  ],
  "failed, connected, failed, then ready after 10 s": [
    run({ a: always(forbidden) }, FULL_WAIT_MS),
    run({ a: always(connected) }, 0, ["a"]),
    run({ a: always(forbidden) }, FULL_WAIT_MS),
    readyAfterTenSeconds,
  ],
  "failed, ended early, failed, then ready after 10 s": [
    run({ a: always(forbidden) }, FULL_WAIT_MS),
    run({ a: always(forbidden) }, 1_000, [], { stopAfterMs: 1_000 }),
    run({ a: always(forbidden) }, FULL_WAIT_MS),
    readyAfterTenSeconds,
  ],
  "failed, settings change, failed, then ready after 10 s": [
    run({ a: always(forbidden) }, FULL_WAIT_MS),
    run({ a: always(forbidden) }, FULL_WAIT_MS, [], { header: "new" }),
    run({ a: slow(10_000) }, 10_000, ["a"], { header: "new" }),
  ],
  "failed twice, then works": failedTwice(always(forbidden), [run({ a: always(connected) }, 0, ["a"])]),
  "failed twice, then settings change": failedTwice(always(forbidden), [
    run({ a: slow(10_000) }, 10_000, ["a"], { header: "new" }),
  ]),
  "failed twice, then recovers in a long run": failedTwice(always(forbidden), [
    run({ a: slow(5_000) }, SHORT_WAIT_MS, [], { connectedLater: ["a"], workMs: 5_000 }),
    readyAfterTenSeconds,
  ]),
  "failed twice, then a run ends early": failedTwice(always(forbidden), [
    run({ a: slow(10_000) }, SHORT_WAIT_MS),
    readyAfterTenSeconds,
  ]),
  "failed for four runs, the third is long": failedTwice(always(forbidden), [
    run({ a: always(forbidden) }, SHORT_WAIT_MS, [], { workMs: 29_000 }),
    run({ a: always(forbidden) }, SHORT_WAIT_MS),
  ]),
  "one failed and one ready after 10 s": [
    run({ a: always(forbidden), b: slow(10_000) }, FULL_WAIT_MS, ["b"]),
    run({ a: always(forbidden), b: slow(10_000) }, FULL_WAIT_MS, ["b"]),
    run({ a: always(forbidden), b: slow(10_000) }, 10_000, ["b"]),
  ],
};

const httpServer = (name: string, header: string): McpServerConfig => ({
  id: name,
  name,
  transport: "http",
  enabled: true,
  command: "",
  args: [],
  env: [],
  envPassthrough: [],
  workingDirectory: "",
  url: "http://127.0.0.1:9/mcp",
  headers: [{ key: "X-Case", value: header }],
});

function fakeQuery(servers: Record<string, Behavior>) {
  const startedAt = Date.now();
  const closed = Promise.withResolvers<void>();
  const reconnected = new Set<string>();
  const rows = () =>
    Object.entries(servers).map(([name, server]) => ({
      name,
      ...server.at(Date.now() - startedAt, reconnected.has(name)),
    }));
  const query = {
    [Symbol.asyncIterator]: () => ({
      next: async () => {
        await closed.promise;
        return { done: true as const, value: undefined };
      },
    }),
    interrupt: async () => undefined,
    supportedModels: async () => [],
    initializationResult: async () => ({}),
    setModel: async () => undefined,
    setPermissionMode: async () => undefined,
    applyFlagSettings: async () => undefined,
    close: () => closed.resolve(),
    mcpServerStatus: async () => rows(),
    reconnectMcpServer: async (name: string) => {
      const server = servers[name];
      if (server?.reconnectMs === NEVER) return closed.promise;
      if (server?.at(Date.now() - startedAt, true).status !== "connected") throw new Error("HTTP 403");
      reconnected.add(name);
    },
  };
  const connectedNames = () =>
    rows()
      .filter((row) => row.status === "connected")
      .map((row) => row.name.split("-")[0] ?? "");
  return { query, connectedNames };
}

async function measure(cwd: string, prefix: string, planned: Run) {
  const servers = Object.fromEntries(
    Object.entries(planned.servers).map(([name, server]) => [`${name}-${prefix}`, server]),
  );
  const fake = fakeQuery(servers);
  const client = new ClaudeAgentClient(
    { executable: process.execPath, version: "2.1.300" },
    () => fake.query,
    undefined,
    60_000,
    () => Object.keys(servers).map((name) => httpServer(name, planned.header ?? "same")),
  );
  client.start();
  const startedAt = performance.now();
  const started = runCauseEffect(
    client.request(
      "thread/start",
      { cwd, model: "claude-haiku-5-5", developerInstructions: "", persistSession: false },
      (value) => getString(getRecord(value, "thread"), "id"),
    ),
  );
  if (planned.stopAfterMs) {
    const ended = started.catch(() => null);
    const startedEarly = await Promise.race([ended.then(() => true), sleep(planned.stopAfterMs, false)]);
    await runCauseEffect(client.stop());
    return { waitedMs: planned.stopAfterMs, connectedAtStart: [], connectedLater: [], ok: !startedEarly };
  }
  const threadId = await started;
  const waitedMs = Math.round(performance.now() - startedAt);
  const connectedAtStart = fake.connectedNames();
  if (planned.workMs) await sleep(planned.workMs);
  const connectedLater = fake.connectedNames();
  await runCauseEffect(client.stop());
  const ok =
    threadId !== null &&
    Math.abs(waitedMs - planned.waitMs) <= TOLERANCE_MS &&
    connectedAtStart.join() === planned.connectedAtStart.join() &&
    connectedLater.join() === (planned.connectedLater ?? planned.connectedAtStart).join();
  return { waitedMs, connectedAtStart, connectedLater, ok };
}

const cwd = await mkdtemp(join(tmpdir(), "openbot-routine-mcp-"));
const results = await Promise.all(
  Object.entries(CASES).map(async ([name, runs], index) => {
    const measured = [];
    for (const planned of runs) {
      const copies = Array.from({ length: planned.copies ?? 1 }, () => measure(cwd, `case${index}`, planned));
      measured.push(...(await Promise.all(copies)));
    }
    return { name, runs: measured };
  }),
);
await rm(cwd, { recursive: true, force: true });
await mkdir(OUT, { recursive: true });
await writeFile(join(OUT, "report.json"), `${JSON.stringify(results, null, 2)}\n`);
for (const { name, runs } of results)
  process.stdout.write(
    `${runs.every(({ ok }) => ok) ? "ok  " : "FAIL"} ${name}: ${runs.map(({ waitedMs, connectedAtStart }) => `${waitedMs} ms [${connectedAtStart.join()}]`).join(", ")}\n`,
  );
process.exit(results.every(({ runs }) => runs.every(({ ok }) => ok)) ? 0 : 1);
