/**
 * Serverless drain: runs the DM worker for a short while, then stops.
 */

import { EventEmitter } from "node:events";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import {
  drainDmQueue,
  serverlessWorkerEnabled,
  type DrainableWorker,
} from "../lib/queue/drain";
import { workerHeartbeatTtlSeconds } from "../lib/ops/worker-health";

class FakeWorker extends EventEmitter implements DrainableWorker {
  ran = false;
  closed = false;
  private stop: (() => void) | null = null;

  run(): Promise<unknown> {
    this.ran = true;
    return new Promise<void>((resolve) => {
      this.stop = resolve;
    });
  }

  async close(): Promise<void> {
    this.closed = true;
    this.stop?.();
  }

  job(outcome: "completed" | "failed") {
    this.emit("active");
    this.emit(outcome);
  }
}

describe("drainDmQueue", () => {
  beforeEach(() => {
    vi.useFakeTimers();
  });

  afterEach(() => {
    vi.useRealTimers();
  });

  it("stops once nothing has run for the idle window", async () => {
    const worker = new FakeWorker();
    const heartbeat = vi.fn().mockResolvedValue(undefined);
    const result = drainDmQueue({
      worker,
      heartbeat,
      maxMs: 20_000,
      idleMs: 2_000,
      now: () => Date.now(),
    });

    await vi.advanceTimersByTimeAsync(500);
    worker.job("completed");
    worker.job("failed");
    await vi.advanceTimersByTimeAsync(2_500);

    const done = await result;
    expect(worker.ran).toBe(true);
    expect(worker.closed).toBe(true);
    expect(heartbeat).toHaveBeenCalledTimes(1);
    expect(done).toMatchObject({
      processed: 1,
      failed: 1,
      stoppedBecause: "idle",
    });
    expect(done.durationMs).toBeLessThan(20_000);
  });

  it("keeps running while a job is active", async () => {
    const worker = new FakeWorker();
    const result = drainDmQueue({
      worker,
      heartbeat: async () => {},
      maxMs: 20_000,
      idleMs: 2_000,
    });

    await vi.advanceTimersByTimeAsync(100);
    worker.emit("active");
    await vi.advanceTimersByTimeAsync(5_000);
    expect(worker.closed).toBe(false);

    worker.emit("completed");
    await vi.advanceTimersByTimeAsync(2_500);
    expect((await result).stoppedBecause).toBe("idle");
  });

  it("stops at the time limit while work keeps coming", async () => {
    const worker = new FakeWorker();
    const result = drainDmQueue({
      worker,
      heartbeat: async () => {},
      maxMs: 5_000,
      idleMs: 2_000,
    });

    for (let i = 0; i < 6; i += 1) {
      await vi.advanceTimersByTimeAsync(1_000);
      worker.job("completed");
    }

    const done = await result;
    expect(done.stoppedBecause).toBe("time");
    expect(worker.closed).toBe(true);
    expect(done.processed).toBeGreaterThanOrEqual(4);
  });

  it("still drains when the heartbeat cannot be written", async () => {
    const worker = new FakeWorker();
    const errorLog = vi.spyOn(console, "error").mockImplementation(() => {});
    const result = drainDmQueue({
      worker,
      heartbeat: async () => {
        throw new Error("redis down");
      },
      idleMs: 1_000,
    });

    await vi.advanceTimersByTimeAsync(1_500);
    expect((await result).stoppedBecause).toBe("idle");
    expect(worker.closed).toBe(true);
    errorLog.mockRestore();
  });
});

describe("serverlessWorkerEnabled", () => {
  it("is on only for SERVERLESS_WORKER=true", () => {
    expect(serverlessWorkerEnabled({ SERVERLESS_WORKER: "true" } as NodeJS.ProcessEnv)).toBe(true);
    expect(serverlessWorkerEnabled({ SERVERLESS_WORKER: "1" } as NodeJS.ProcessEnv)).toBe(false);
    expect(serverlessWorkerEnabled({} as NodeJS.ProcessEnv)).toBe(false);
  });
});

describe("workerHeartbeatTtlSeconds", () => {
  it("defaults to two minutes", () => {
    expect(workerHeartbeatTtlSeconds({} as NodeJS.ProcessEnv)).toBe(120);
  });

  it("takes a longer window for the serverless drain", () => {
    expect(
      workerHeartbeatTtlSeconds({ WORKER_HEARTBEAT_TTL_SECONDS: "90000" } as NodeJS.ProcessEnv)
    ).toBe(90_000);
  });

  it("ignores values that are not positive numbers", () => {
    expect(
      workerHeartbeatTtlSeconds({ WORKER_HEARTBEAT_TTL_SECONDS: "abc" } as NodeJS.ProcessEnv)
    ).toBe(120);
    expect(
      workerHeartbeatTtlSeconds({ WORKER_HEARTBEAT_TTL_SECONDS: "0" } as NodeJS.ProcessEnv)
    ).toBe(120);
  });
});
