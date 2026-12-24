# Lionstat Collector

This add-on runs the Lionstat local Home Assistant collector on Home Assistant OS.
It polls Home Assistant every **10 seconds** through the Supervisor Core API proxy
(`http://supervisor/core`), buffers filtered `sensor.*` and `switch.*` states in a
bounded SQLite queue stored in the add-on's `/data` folder, and batch-ships them to
Lionstat every **2 minutes** with `POST /lionstat/api/lionstat/ingest`.

If the internet connection drops, samples keep queuing locally (up to
`max_rows` rows or `max_age_hours`) and replay in order once the connection
returns, so charts have no gaps.

## Before you start

- The Lionstat droplet must already accept collector batches, and you need the
  shared `LIONSTAT_INGEST_SECRET` (at least 16 characters, the same value that is
  set on `pumpkinharbor-lionstat-app-1`).
- The public ingest route must let `POST` requests through without a browser
  login. A working route answers an unauthenticated `POST` with `401` JSON,
  not a `307` redirect to the login page.

## Configuration

| Option | Default | What it does |
| --- | --- | --- |
| `ingest_url` | `https://pumpkinharbor.com/lionstat/api/lionstat/ingest` | Lionstat batch ingest endpoint. |
| `ingest_secret` | *(required)* | Shared ingest secret, sent as a Bearer token. |
| `ha_url` | `http://supervisor/core` | Home Assistant API base. Leave the default on HA OS. |
| `ha_token` | *(empty)* | Optional Long-Lived Access Token. Leave empty to use the Supervisor token. |
| `sample_interval_sec` | `10` | Seconds between local HA polls (5–60). |
| `push_interval_sec` | `120` | Seconds between batch pushes (30–600). |
| `max_batch_samples` | `120` | Maximum samples per push (1–500). |
| `entity_allowlist` | *(empty)* | Optional comma-separated entity ids or prefixes (trailing `*` allowed). Empty keeps all `sensor.*` and `switch.*`. |
| `max_rows` | `100000` | Queue row cap (1,000–1,000,000). |
| `max_age_hours` | `72` | Drop queued samples older than this (1–720). |
| `http_timeout_sec` | `15` | HTTP timeout for HA reads and pushes (3–60). |
| `log_level` | `info` | `debug`, `info`, `warning`, or `error`. |

After changing options, restart the add-on.

## Checking it works

Open the **Log** tab. You should see:

```text
[lionstat-collector] Starting (ha_url=http://supervisor/core, ...)
... Starting Lionstat local HA collector (sample=10s, push=120s, db=/data/queue.db)
... Pushed N samples (remaining queue rows=0)
```

The first `Pushed` line appears about 2 minutes after start. Secrets and tokens
are never written to the log.

## Troubleshooting

- `ingest_secret is not set` — enter the secret on the **Configuration** tab and start again.
- `Local HA sample failed: HTTPError` — if you set a custom `ha_token`, check it; otherwise restart the add-on so Supervisor issues a fresh token.
- Repeated push failures with samples staying queued — check internet access and that the ingest route returns `401` (not `307`) without a token. Queued samples replay automatically once pushes succeed.
