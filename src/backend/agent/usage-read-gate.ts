import { Effect, Semaphore } from "effect";
import type { ModelAccountUsage } from "./account-usage";

const USAGE_READ_INTERVAL_MS = 4 * 60_000;
const USAGE_ASKED_READ_INTERVAL_MS = 60_000;
const USAGE_POLL_MS = 5 * 60_000;
const USAGE_UNCHANGED_READ_MARGIN_MS = 60_000;
const USAGE_UNCHANGED_READ_MAX_MS = 60 * 60_000;
const USAGE_RETRY_MS = 5 * 60_000;
const USAGE_RETRY_MAX_MS = 60 * 60_000;
const USAGE_SOON_RETRY_MS = 60_000;
const USAGE_SOON_RETRY_MAX_MS = USAGE_READ_INTERVAL_MS;

export class UsageReadGate {
  #nextReadAt = 0;
  #readAt = 0;
  #observedAt = 0;
  #confirmedAt = 0;
  #unchangedReads = 0;
  #expectedChanges = 0;
  #askedAt = 0;
  #failures = 0;
  #generation = 0;
  #failureGeneration = 0;
  readonly #lock = Semaphore.makeUnsafe(1);

  get readAt(): number {
    return this.#readAt;
  }

  get waitsAfterFailure(): boolean {
    return this.#failures > 0 && Date.now() < this.#nextReadAt;
  }

  expectChange(): void {
    this.#unchangedReads = 0;
    this.#expectedChanges += 1;
  }

  recordReading(): void {
    this.#observedAt = Date.now();
  }

  hasRecentReading(): boolean {
    const seenAt = Math.max(this.#observedAt, this.#confirmedAt);
    const age = Date.now() - seenAt;
    return this.#observedAt > 0 && age >= 0 && age <= 10 * 60_000;
  }

  run<A, E, R>(options: {
    read: Effect.Effect<A, E, R>;
    kept: () => A;
    stale?: (readAt: number) => boolean;
    idleReading?: () => string | undefined;
    retriesSoon?: (error: E) => boolean;
    asked?: boolean;
  }): Effect.Effect<A, E, R> {
    return this.#lock.withPermit(
      Effect.suspend(() => {
        const idleReading = options.idleReading?.();
        if (idleReading === undefined) this.#unchangedReads = 0;
        const requested =
          this.#failures === 0 &&
          (options.stale?.(this.#readAt) === true || (options.asked === true && this.#askedReadIsDue()));
        const paced = Date.now() >= this.#nextReadAt;
        if (!requested && paced && this.#unchangedReadWaits()) {
          this.#confirmedAt = Date.now();
          return Effect.succeed(options.kept());
        }
        if (!requested && !paced) return Effect.succeed(options.kept());
        if (options.asked) this.#askedAt = Date.now();
        const generation = this.#generation;
        const failureGeneration = this.#failureGeneration;
        const startedAt = Date.now();
        const unchangedReads = this.#unchangedReads;
        const expectedChanges = this.#expectedChanges;
        return options.read.pipe(
          Effect.tap(() =>
            Effect.sync(() => {
              if (generation !== this.#generation) return;
              this.succeeded(startedAt);
              if (expectedChanges !== this.#expectedChanges || idleReading === undefined) return;
              if (options.idleReading?.() === idleReading) this.#unchangedReads = unchangedReads + 1;
            }),
          ),
          Effect.tapError((error) =>
            Effect.sync(() => this.#failed(generation, failureGeneration, options.retriesSoon?.(error) === true)),
          ),
        );
      }),
    );
  }

  unlessWaiting<A, E, R>(options: {
    read: Effect.Effect<A, E, R>;
    waiting: () => A;
    retriesSoon?: (error: E) => boolean;
  }): Effect.Effect<A, E, R> {
    return Effect.suspend(() => {
      if (this.#failures > 0 && Date.now() < this.#nextReadAt) return Effect.succeed(options.waiting());
      const generation = this.#generation;
      const failureGeneration = this.#failureGeneration;
      return options.read.pipe(
        Effect.tap(() =>
          Effect.sync(() => {
            if (generation === this.#generation) this.#failures = 0;
          }),
        ),
        Effect.tapError((error) =>
          Effect.sync(() => this.#failed(generation, failureGeneration, options.retriesSoon?.(error) === true)),
        ),
      );
    });
  }

  endFailureWait(): void {
    this.#failureGeneration += 1;
    if (this.#failures === 0) return;
    this.#failures = 0;
    this.#nextReadAt = 0;
  }

  #askedReadIsDue(): boolean {
    return Date.now() - Math.max(this.#observedAt, this.#askedAt) >= USAGE_ASKED_READ_INTERVAL_MS;
  }

  #unchangedReadWaits(): boolean {
    if (this.#unchangedReads === 0 || this.#failures > 0) return false;
    const interval = Math.min(USAGE_POLL_MS * 2 ** this.#unchangedReads, USAGE_UNCHANGED_READ_MAX_MS);
    const age = Date.now() - this.#readAt;
    return age >= 0 && age < interval - USAGE_UNCHANGED_READ_MARGIN_MS;
  }

  #failed(generation: number, failureGeneration: number, soon: boolean): void {
    if (generation !== this.#generation || failureGeneration !== this.#failureGeneration) return;
    this.#failures += 1;
    const [first, max] = soon ? [USAGE_SOON_RETRY_MS, USAGE_SOON_RETRY_MAX_MS] : [USAGE_RETRY_MS, USAGE_RETRY_MAX_MS];
    this.#nextReadAt = Date.now() + Math.min(first * 2 ** (this.#failures - 1), max);
  }

  succeeded(startedAt = Date.now()): void {
    this.#failures = 0;
    this.#unchangedReads = 0;
    this.#readAt = startedAt;
    this.#nextReadAt = Date.now() + USAGE_READ_INTERVAL_MS;
  }

  reset(): void {
    this.#generation += 1;
    this.#failures = 0;
    this.#readAt = 0;
    this.#observedAt = 0;
    this.#confirmedAt = 0;
    this.#unchangedReads = 0;
    this.#askedAt = 0;
    this.#nextReadAt = 0;
  }
}

export class PacedUsageReads {
  readonly #reads = new Map<string, { gate: UsageReadGate; usage: ModelAccountUsage }>();

  run<E, R>(key: string, read: Effect.Effect<ModelAccountUsage, E, R>): Effect.Effect<ModelAccountUsage, E, R> {
    return Effect.suspend(() => {
      const paced = this.#reads.get(key) ?? { gate: new UsageReadGate(), usage: { limits: [] } };
      this.#reads.set(key, paced);
      return paced.gate.run({
        read: read.pipe(
          Effect.tap((usage) =>
            Effect.sync(() => {
              paced.usage = usage;
            }),
          ),
          Effect.tapError(() =>
            Effect.sync(() => {
              paced.usage = { limits: [] };
            }),
          ),
        ),
        kept: () => structuredClone(paced.usage),
      });
    });
  }

  forget(prefix: string): void {
    for (const key of [...this.#reads.keys()]) if (key.startsWith(prefix)) this.#reads.delete(key);
  }
}
