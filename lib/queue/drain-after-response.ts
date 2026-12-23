import { after } from "next/server";
import { drainDmQueue, serverlessWorkerEnabled } from "@/lib/queue/drain";

/**
 * With SERVERLESS_WORKER=true, run the DM queue for a short while after the
 * response is sent, so the jobs a webhook just queued go out without an
 * always-on worker. Does nothing otherwise.
 */
export function drainAfterResponse(): void {
  if (!serverlessWorkerEnabled()) return;
  after(async () => {
    try {
      const result = await drainDmQueue();
      console.log("[DM Drain] After webhook:", result);
    } catch (error) {
      const message = error instanceof Error ? error.message : "Unknown error";
      console.error("[DM Drain] After webhook failed:", message);
    }
  });
}
