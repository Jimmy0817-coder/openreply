/**
 * Serverless drain end to end, against a real Postgres and a real Redis, with
 * Meta's API stubbed so nothing is sent:
 *
 *   comment webhook -> BullMQ job in Redis -> drainDmQueue -> private reply
 *
 * Skipped unless both are given. Use throwaway local servers, never the live
 * ones: the suite empties the Redis database it is pointed at.
 *
 *   TEST_DATABASE_URL=postgresql://postgres@127.0.0.1:55432/postgres \
 *   TEST_REDIS_URL=redis://127.0.0.1:56379/0 \
 *     npx vitest run __tests__/serverless-drain.db.test.ts
 *
 * The schema is built from prisma/migrations inside its own Postgres schema
 * and dropped at the end.
 */
import { readdirSync, readFileSync } from "node:fs";
import path from "node:path";
import { randomBytes } from "node:crypto";
import { Client } from "pg";
import { PrismaPg } from "@prisma/adapter-pg";
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { PrismaClient } from "../app/generated/prisma/client";

const DATABASE_URL = process.env.TEST_DATABASE_URL;
const REDIS_URL = process.env.TEST_REDIS_URL;
const MIGRATIONS_DIR = path.join(__dirname, "..", "prisma", "migrations");

const state = vi.hoisted(() => ({
  db: undefined as unknown as import("../app/generated/prisma/client").PrismaClient,
}));

vi.mock("@/lib/db/client", () => ({
  get prisma() {
    return state.db;
  },
}));

const IG_ACCOUNT = "17841400000000001";
const MEDIA = "18000000000000001";
const OTHER_MEDIA = "18000000000000002";
const COMMENTER = "17841400000000999";

type SentRequest = { url: string; body: unknown };
const sent: SentRequest[] = [];
let failNextSends = 0;

function graphResponse(url: string, init?: RequestInit): Response {
  const body = init?.body ? JSON.parse(String(init.body)) : null;
  sent.push({ url, body });
  if (url.endsWith("/messages") && failNextSends > 0) {
    failNextSends -= 1;
    return new Response(
      // Meta's "rate limit exceeded" for /messages: a confirmed rejection, so
      // the worker retries it later instead of treating it as maybe delivered.
      JSON.stringify({
        error: { message: "The rate limit has exceeded.", type: "OAuthException", code: 613, error_subcode: 2534040 },
      }),
      { status: 400, headers: { "Content-Type": "application/json" } }
    );
  }
  return new Response(
    JSON.stringify({ recipient_id: COMMENTER, message_id: `mid.${sent.length}`, id: `id.${sent.length}` }),
    { status: 200, headers: { "Content-Type": "application/json" } }
  );
}

function commentPayload(commentId: string, text: string, mediaId = MEDIA) {
  return {
    object: "instagram",
    entry: [
      {
        id: IG_ACCOUNT,
        time: Date.now(),
        changes: [
          {
            field: "comments",
            value: {
              id: commentId,
              text,
              from: { id: COMMENTER, username: "tester" },
              media: { id: mediaId, media_product_type: "REELS" },
            },
          },
        ],
      },
    ],
  };
}

function messageSends() {
  return sent.filter((r) => r.url.endsWith("/messages"));
}

const schema = `serverless_drain_${randomBytes(4).toString("hex")}`;
let sql: Client;

describe.skipIf(!DATABASE_URL || !REDIS_URL)("serverless drain end to end", () => {
  let processInstagramWebhook: typeof import("../lib/queue/process-webhook").processInstagramWebhook;
  let drainDmQueue: typeof import("../lib/queue/drain").drainDmQueue;
  let getDMQueue: typeof import("../lib/queue/client").getDMQueue;
  let getRedisConnection: typeof import("../lib/queue/client").getRedisConnection;

  beforeAll(async () => {
    process.env.REDIS_URL = REDIS_URL;
    process.env.ENCRYPTION_KEY = "a".repeat(64);
    delete process.env.COMMENT_DM_MAX_PER_HOUR;

    sql = new Client({ connectionString: DATABASE_URL });
    await sql.connect();
    await sql.query(`CREATE SCHEMA "${schema}"`);
    await sql.query(`SET search_path TO "${schema}"`);
    const dirs = readdirSync(MIGRATIONS_DIR, { withFileTypes: true })
      .filter((entry) => entry.isDirectory())
      .map((entry) => entry.name)
      .sort();
    for (const dir of dirs) {
      await sql.query(readFileSync(path.join(MIGRATIONS_DIR, dir, "migration.sql"), "utf8"));
    }

    state.db = new PrismaClient({
      adapter: new PrismaPg({ connectionString: DATABASE_URL }, { schema }),
    });

    const { encryptToken } = await import("../lib/meta/oauth");
    await sql.query(
      `INSERT INTO "User" ("id", "email", "updatedAt") VALUES ('user_drain', 'drain@test.dev', now());
       INSERT INTO "Workspace" ("id", "name", "ownerId", "updatedAt")
         VALUES ('workspace_drain', 'Drain', 'user_drain', now());
       INSERT INTO "InstagramAccount" ("id", "workspaceId", "instagramId", "username", "accessToken", "metaLogin", "updatedAt")
         VALUES ('account_drain', 'workspace_drain', '${IG_ACCOUNT}', 'drain_ig', '${encryptToken("test-token")}', 'UNIFIED', now());
       INSERT INTO "Automation" ("id", "workspaceId", "instagramAccountId", "name", "postId", "keywords", "dmMessage", "updatedAt")
         VALUES ('automation_drain', 'workspace_drain', 'account_drain', 'Drain test', '${MEDIA}', '{LINK}', 'Here is the link', now());`
    );

    ({ processInstagramWebhook } = await import("../lib/queue/process-webhook"));
    ({ drainDmQueue } = await import("../lib/queue/drain"));
    ({ getDMQueue, getRedisConnection } = await import("../lib/queue/client"));
    await getRedisConnection().flushdb();

    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: string | URL | Request, init?: RequestInit) => {
        const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
        if (!/^https:\/\/graph\.(facebook|instagram)\.com\//.test(url)) {
          throw new Error(`Unexpected network call in test: ${url}`);
        }
        return graphResponse(url, init);
      })
    );
  }, 120_000);

  afterAll(async () => {
    vi.unstubAllGlobals();
    if (getDMQueue) await getDMQueue().close();
    if (getRedisConnection) {
      await getRedisConnection().flushdb();
      await getRedisConnection().quit();
    }
    await state.db?.$disconnect();
    if (sql) {
      await sql.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
      await sql.end();
    }
  });

  beforeEach(() => {
    sent.length = 0;
    failNextSends = 0;
  });

  const drain = () => drainDmQueue({ heartbeat: async () => {}, idleMs: 1_500, maxMs: 15_000 });

  it("sends the private reply for a matching comment", async () => {
    await processInstagramWebhook({ payload: commentPayload("c_match", "LINK please"), provider: "META" });
    const result = await drain();

    expect(result.processed).toBe(1);
    expect(result.failed).toBe(0);
    const sends = messageSends();
    expect(sends).toHaveLength(1);
    expect(sends[0].url).toBe(`https://graph.facebook.com/v25.0/${IG_ACCOUNT}/messages`);
    expect(sends[0].body).toMatchObject({ recipient: { comment_id: "c_match" } });

    const log = await state.db.dmLog.findUnique({
      where: { automationId_commentId: { automationId: "automation_drain", commentId: "c_match" } },
    });
    expect(log?.status).toBe("SENT");
  }, 60_000);

  it("ignores a comment without the keyword and one on another post", async () => {
    await processInstagramWebhook({ payload: commentPayload("c_nokey", "nice video"), provider: "META" });
    await processInstagramWebhook({ payload: commentPayload("c_other", "LINK", OTHER_MEDIA), provider: "META" });
    await drain();
    expect(messageSends()).toHaveLength(0);
  }, 60_000);

  it("sends once when Meta delivers the same webhook twice", async () => {
    const payload = commentPayload("c_dup", "LINK");
    await processInstagramWebhook({ payload, provider: "META" });
    await processInstagramWebhook({ payload, provider: "META" });
    await drain();
    // A late redelivery after the first DM went out.
    await processInstagramWebhook({ payload, provider: "META" });
    await drain();

    expect(messageSends().filter((r) => JSON.stringify(r.body).includes("c_dup"))).toHaveLength(1);
  }, 60_000);

  it("retries a failed send at a later drain and then sends once", async () => {
    failNextSends = 1;
    await processInstagramWebhook({ payload: commentPayload("c_retry", "LINK"), provider: "META" });
    const first = await drain();
    expect(first.failed).toBe(1);
    expect(messageSends()).toHaveLength(1);

    const queue = getDMQueue();
    const delayed = await queue.getDelayed();
    const job = delayed.find((j) => j.data && "commentId" in j.data && j.data.commentId === "c_retry");
    expect(job).toBeDefined();
    // Held for the 5-minute backoff, so a drain right now does not resend it.
    await drain();
    expect(messageSends()).toHaveLength(1);

    // The next drain after the backoff and the 15-minute rate-limit pause:
    // end the pause and make the job due now instead of waiting.
    await getRedisConnection().del(`rate:dm:pause:${IG_ACCOUNT}`);
    await job!.promote();
    const second = await drain();
    expect(second.processed).toBe(1);
    expect(messageSends()).toHaveLength(2);

    const log = await state.db.dmLog.findUnique({
      where: { automationId_commentId: { automationId: "automation_drain", commentId: "c_retry" } },
    });
    expect(log?.status).toBe("SENT");
  }, 90_000);
});
