/**
 * Serverless drain for the DM queue.
 *
 * The normal setup runs `npm run worker` as an always-on process. Where no
 * always-on machine is available, set SERVERLESS_WORKER=true and the web app
 * runs the same BullMQ worker for a short while instead:
 *
 * - right after each webhook is answered, so a comment's reply and first DM,
 *   a button tap's reveal and a DM keyword reply go out at once;
 * - from /api/cron/drain, which also runs the missed-comment sweep.
 *
 * Jobs that BullMQ holds for later (the 5-minute read fallback, delayed
 * follow-ups, rate-limit requeues, retries) go out the next time a drain runs,
 * not at their exact time.
 */

import os from "node:os";

export const DEFAULT_DRAIN_MAX_MS = 20_000;
export const DEFAULT_DRAIN_IDLE_MS = 2_000;
const TICK_MS = 250;

type Listener = (...args: unknown[]) => void;

/** The part of a BullMQ Worker the drain uses. */
export interface DrainableWorker {
  run(): Promise<unknown>;
  close(): Promise<void>;
  on(event: "active" | "completed" | "failed", listener: Listener): unknown;
}

export interface DrainOptions {
  /** Stop taking new jobs after this long. Jobs already running finish. */
  maxMs?: number;
  /** Stop once nothing has run for this long. */
  idleMs?: number;
  worker?: DrainableWorker;
  heartbeat?: () => Promise<void>;
  now?: () => number;
}

export interface DrainResult {
  processed: number;
  failed: number;
  stoppedBecause: "idle" | "time";
  durationMs: number;
}

export function serverlessWorkerEnabled(
  env: Record<string, string | undefined> = process.env
): boolean {
  return env.SERVERLESS_WORKER === "true";
}

async function defaultWorker(): Promise<DrainableWorker> {
  const { createDMWorker } = await import("@/lib/queue/dm-worker");
  return createDMWorker({ autorun: false }) as unknown as DrainableWorker;
}

async function defaultHeartbeat(): Promise<void> {
  const { recordWorkerHeartbeat } = await import("@/lib/ops/worker-health");
  await recordWorkerHeartbeat({
    pid: process.pid,
    hostname: `serverless:${os.hostname()}`,
    startedAt: new Date().toISOString(),
  });
}

export async function drainDmQueue(
  options: DrainOptions = {}
): Promise<DrainResult> {
  const maxMs = options.maxMs ?? DEFAULT_DRAIN_MAX_MS;
  const idleMs = options.idleMs ?? DEFAULT_DRAIN_IDLE_MS;
  const now = options.now ?? Date.now;
  const worker = options.worker ?? (await defaultWorker());
  const heartbeat = options.heartbeat ?? defaultHeartbeat;

  const startedAt = now();
  let lastActivity = startedAt;
  let running = 0;
  let processed = 0;
  let failed = 0;

  try {
    await heartbeat();
  } catch (error) {
    const message = error instanceof Error ? error.message : "Unknown error";
    console.error("[DM Drain] Heartbeat failed:", message);
  }

  worker.on("active", () => {
    running += 1;
    lastActivity = now();
  });
  worker.on("completed", () => {
    running = Math.max(0, running - 1);
    processed += 1;
    lastActivity = now();
  });
  worker.on("failed", () => {
    running = Math.max(0, running - 1);
    failed += 1;
    lastActivity = now();
  });

  const run = worker.run().catch((error: unknown) => {
    const message = error instanceof Error ? error.message : "Unknown error";
    console.error("[DM Drain] Worker stopped with an error:", message);
  });

  const stoppedBecause = await new Promise<"idle" | "time">((resolve) => {
    const timer = setInterval(() => {
      const current = now();
      if (current - startedAt >= maxMs) {
        clearInterval(timer);
        resolve("time");
      } else if (running === 0 && current - lastActivity >= idleMs) {
        clearInterval(timer);
        resolve("idle");
      }
    }, TICK_MS);
  });

  // close() lets jobs that already started finish before it resolves.
  await worker.close();
  await run;

  return {
    processed,
    failed,
    stoppedBecause,
    durationMs: now() - startedAt,
  };
}
