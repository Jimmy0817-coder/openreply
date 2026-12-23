# Running without an always-on worker

The normal setup runs `npm run worker` on a machine that stays on. When no such
machine is available, `SERVERLESS_WORKER=true` lets the web app run the same
BullMQ worker for short stretches instead. Redis and the queue stay the same.

## When the queue runs

- **After each webhook.** Once the webhook is answered, the app works through
  the queue for up to about 20 seconds, so the jobs that webhook queued go out
  at once.
- **From `/api/cron/drain`.** It runs the missed-comment sweep, then works
  through the queue for up to about 40 seconds. `vercel.json` calls it once a
  day, which is as often as Vercel's Hobby cron runs. Any scheduler that sends
  `Authorization: Bearer <CRON_SECRET>` can call it more often.

## What changes

Go out at once, as with the worker:

- the public reply and first DM for a keyword comment that arrives by webhook
- the reveal DM after a button tap
- keyword replies to incoming DMs

Go out at the next drain instead of on time, which can be the next webhook or
the next scheduled call:

- the 5-minute fallback when someone reads the opening DM and doesn't tap
- delayed follow-up messages and follow-gate re-checks
- comment DMs held back by `COMMENT_DM_MAX_PER_HOUR`, and the 30-minute pause
  after Instagram blocks the account
- retries after a failed send
- comments that webhooks missed, which only the sweep finds

## Settings

```
SERVERLESS_WORKER=true
# Longer than the gap between drains, so /api/health doesn't report the
# worker as down between them. 90000 seconds fits a daily cron.
WORKER_HEARTBEAT_TTL_SECONDS=90000
```

Don't also run `npm run worker` with `SERVERLESS_WORKER=true`, or the
missed-comment sweep runs twice. To go back to an always-on worker, remove
`SERVERLESS_WORKER` and start the worker.

The webhook and drain routes set `maxDuration = 60`.
