import { NextRequest, NextResponse } from "next/server";
import { reconcileComments } from "@/lib/polling/comment-reconciler";
import { drainDmQueue, serverlessWorkerEnabled } from "@/lib/queue/drain";

/**
 * Serverless stand-in for the always-on worker's timers (SERVERLESS_WORKER).
 *
 * Runs the missed-comment sweep, then works through the DM queue, including
 * jobs BullMQ held for later that are now due. Vercel's Hobby cron calls it
 * once a day (see vercel.json). Any scheduler that sends
 * "Authorization: Bearer <CRON_SECRET>" can call it more often.
 *
 * With an always-on worker running, the worker does this itself, so the route
 * does nothing unless SERVERLESS_WORKER=true.
 */

export const maxDuration = 60;

export async function GET(request: NextRequest) {
  const authHeader = request.headers.get("authorization");
  const cronSecret = process.env.CRON_SECRET || process.env.NEXTAUTH_SECRET;

  if (authHeader !== `Bearer ${cronSecret}`) {
    return NextResponse.json(
      { success: false, error: "Unauthorized" },
      { status: 401 }
    );
  }

  if (!serverlessWorkerEnabled()) {
    return NextResponse.json({ success: true, skipped: true });
  }

  let reconcileError: string | null = null;
  try {
    await reconcileComments();
  } catch (error) {
    reconcileError = error instanceof Error ? error.message : "Unknown error";
    console.error("[DM Drain] Comment reconciliation failed:", reconcileError);
  }

  const result = await drainDmQueue({ maxMs: 40_000 });

  return NextResponse.json({
    success: true,
    data: { ...result, reconcileError },
  });
}
