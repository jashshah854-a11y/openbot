import assert from "node:assert/strict";
import { createHash, randomBytes } from "node:crypto";
import { type FileHandle, mkdir, mkdtemp, open, readdir, readFile, rm, truncate, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { Effect, Exit, Fiber } from "effect";
import { AttachmentFiles } from "../src/backend/attachment-files";

const BLOCK = 64 * 1024;
const LIMIT = 100 * 1024 * 1024;
const root = await mkdtemp(join(tmpdir(), "openbot-generated-copy-"));
const generatedRoot = join(root, "shared", "Transfers", "generated");
const digest = (bytes: Uint8Array) => createHash("sha256").update(bytes).digest("hex");
const files = new AttachmentFiles({ sharedRoot: join(root, "shared"), userDataPath: join(root, "user-data") });
const stored = async () => (await readdir(generatedRoot).catch(() => [])).length;

const opened: FileHandle[] = [];
async function onRead(path: string, read: (count: number) => Promise<void> | void): Promise<FileHandle> {
  const handle = await open(path, "r");
  const inner = await open(path, "r");
  opened.push(handle, inner);
  let count = 0;
  Object.defineProperty(handle, "read", {
    value: async (buffer: Buffer, offset: number, length: number, position: number) => {
      count += 1;
      await read(count);
      return inner.read(buffer, offset, length, position);
    },
  });
  return handle;
}

async function source(name: string, bytes: Uint8Array) {
  const path = join(root, name);
  await writeFile(path, bytes);
  return { path, handle: await open(path, "r") };
}

async function verify(sources: { path: string; handle: FileHandle }[]) {
  const copies = await Effect.runPromise(files.stageGenerated({ sources, ownerAgentId: "agent" }));
  const result: { size: number; sha256: string }[] = [];
  for (const copy of copies) {
    const saved = await readFile(copy.path);
    const manifest = await readFile(join(copy.path, "..", ".openbot-transfer.json"), "utf8");
    assert.equal(copy.size, saved.byteLength);
    assert.equal(copy.sha256, digest(saved));
    assert.ok(manifest.includes(copy.sha256));
    result.push({ size: copy.size, sha256: copy.sha256 });
  }
  return result;
}

const reason = (error: Error) => (error.cause instanceof Error ? error.cause.message : error.message);

async function refused(sources: { path: string; handle: FileHandle }[]) {
  const before = await stored();
  const exit = await Effect.runPromiseExit(files.stageGenerated({ sources }));
  assert.ok(Exit.isFailure(exit));
  assert.equal(await stored(), before);
  const error = await Effect.runPromise(files.stageGenerated({ sources }).pipe(Effect.flip));
  assert.equal(await stored(), before);
  return reason(error);
}

type Write = (
  buffer: Uint8Array,
  offset: number,
  length: number,
  position: number,
) => Promise<{ bytesWritten: number }>;

async function withWrite<A>(
  replace: (count: number, write: Write, args: Parameters<Write>) => ReturnType<Write>,
  run: () => Promise<A>,
) {
  const probe = await open(join(root, "probe"), "w");
  const prototype = Object.getPrototypeOf(probe);
  await probe.close();
  const original = Object.getOwnPropertyDescriptor(prototype, "write");
  assert.ok(original);
  let count = 0;
  Object.defineProperty(prototype, "write", {
    ...original,
    value(this: FileHandle, ...args: Parameters<Write>) {
      count += 1;
      return replace(count, (...next) => original.value.call(this, ...next), args);
    },
  });
  try {
    return await run();
  } finally {
    Object.defineProperty(prototype, "write", original);
  }
}

try {
  await Effect.runPromise(files.initialize());
  const data = randomBytes(20 * BLOCK);
  for (const size of [0, 1, BLOCK - 1, BLOCK, BLOCK + 1, 2 * BLOCK, 5 * BLOCK - 1, 4 * 1024 * 1024 + 1]) {
    const bytes = size <= data.length ? data.subarray(0, size) : randomBytes(size);
    const item = await source(`size-${size}.bin`, bytes);
    const [copy] = await verify([item]);
    await item.handle.close();
    assert.deepEqual(copy, { size, sha256: digest(bytes) });
  }

  const grown = await source("grown.bin", data);
  const [grownCopy] = await verify([
    {
      ...grown,
      handle: await onRead(grown.path, (count) =>
        count === 3 ? writeFile(grown.path, data.subarray(0, 7), { flag: "a" }) : undefined,
      ),
    },
  ]);
  assert.equal(grownCopy?.size, data.length + 7);
  const shrunk = await source("shrunk.bin", data);
  const [shrunkCopy] = await verify([
    {
      ...shrunk,
      handle: await onRead(shrunk.path, (count) => (count === 3 ? truncate(shrunk.path, 3 * BLOCK + 11) : undefined)),
    },
  ]);
  assert.deepEqual(shrunkCopy, { size: 3 * BLOCK + 11, sha256: digest(data.subarray(0, 3 * BLOCK + 11)) });
  const changed = await source("changed.bin", data);
  const writer = await open(changed.path, "r+");
  const [changedCopy] = await verify([
    {
      ...changed,
      handle: await onRead(changed.path, async (count) => {
        await writer.write(Buffer.alloc(BLOCK, count), 0, BLOCK, count % 2 ? 0 : 10 * BLOCK);
      }),
    },
  ]);
  assert.equal(changedCopy?.size, data.length);
  assert.notEqual(changedCopy?.sha256, digest(data));
  await writer.close();
  for (const item of [grown, shrunk, changed]) await item.handle.close();

  const plain = await source("plain.bin", data);
  const partial = await withWrite(
    (count, write, [buffer, offset, length, position]) =>
      write(buffer, offset, count % 3 ? Math.ceil(length / 2) : length, position),
    () => verify([plain]),
  );
  assert.deepEqual(partial, [{ size: data.length, sha256: digest(data) }]);
  const full = await withWrite(
    (count, write, args) =>
      count % 5 === 0
        ? Promise.reject(Object.assign(new Error("ENOSPC: no space left on device, write"), { code: "ENOSPC" }))
        : write(...args),
    () => refused([plain]),
  );
  const nothingWritten = await withWrite(
    (count, write, args) => (count % 5 === 0 ? Promise.resolve({ bytesWritten: 0 }) : write(...args)),
    () => refused([plain]),
  );

  const readError = await refused([
    {
      ...plain,
      handle: await onRead(plain.path, (count) => {
        if (count % 4 === 0) throw Object.assign(new Error("EIO: i/o error, read"), { code: "EIO" });
      }),
    },
  ]);

  const before = await stored();
  const reached = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  const cancelled = Effect.runFork(
    files.stageGenerated({
      sources: [
        plain,
        {
          ...plain,
          handle: await onRead(plain.path, async (count) => {
            if (count !== 4) return;
            reached.resolve();
            await release.promise;
          }),
        },
      ],
    }),
  );
  await reached.promise;
  const interrupted = Effect.runPromise(Fiber.interrupt(cancelled));
  release.resolve();
  await interrupted;
  assert.equal(await stored(), before);

  const atLimit = await source("limit.bin", new Uint8Array());
  await truncate(atLimit.path, LIMIT);
  const [largest] = await verify([atLimit]);
  assert.equal(largest?.size, LIMIT);
  await truncate(atLimit.path, LIMIT + 1);
  const over = await refused([atLimit]);
  const growsOver = async () => {
    await truncate(atLimit.path, LIMIT);
    return {
      ...atLimit,
      handle: await onRead(atLimit.path, (count) => (count === 2 ? truncate(atLimit.path, LIMIT + 1) : undefined)),
    };
  };
  const overBefore = await stored();
  const grownOver = await Effect.runPromise(files.stageGenerated({ sources: [await growsOver()] }).pipe(Effect.flip));
  assert.equal(await stored(), overBefore);

  const together = await Promise.all(
    [3, 5, 7, 9].map(async (blocks) => {
      const bytes = randomBytes(blocks * BLOCK + blocks);
      const item = await source(`together-${blocks}.bin`, bytes);
      const [copy] = await verify([item]);
      await item.handle.close();
      return copy?.sha256 === digest(bytes);
    }),
  );
  assert.deepEqual(together, [true, true, true, true]);
  await plain.handle.close();
  await atLimit.handle.close();
  const report = {
    status: "pass",
    changedWhileCopied: { grown: grownCopy?.size, shrunk: shrunkCopy?.size, changed: changedCopy?.size },
    refused: { full, nothingWritten, readError, over, grownOver: reason(grownOver) },
  };

  const out = resolve(".openbot-build/generated-attachment-copy-e2e");
  await mkdir(out, { recursive: true });
  await writeFile(join(out, "report.json"), `${JSON.stringify(report, null, 2)}\n`);
  process.stdout.write(`${JSON.stringify(report)}\n`);
} finally {
  for (const handle of opened) await handle.close();
  await rm(root, { recursive: true, force: true });
}
