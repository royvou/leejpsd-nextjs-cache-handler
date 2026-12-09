---
"@leejpsd/nextjs-cache-handler": minor
---

`'use cache'` entries are now stored in Redis as bytes instead of base64 inside JSON: a 14-byte prefix and a small JSON header (tags, stale, timestamp, expire, revalidate), then the payload bytes. With `compression` the payload is compressed as in 1.2.0, but no longer base64-encoded. Entries are about 25% smaller than in 1.2.0, compressed or not. Without compression the payload is no longer encoded or decoded at all: against 1.2.0 on a local Redis, writes take 20–53% and reads 23–64% less time for 200 KiB–5 MiB payloads; with compression, writes take 3–13% and reads 2–11% less time, and more when the payload compresses very well (5 MiB brotli writes: 46%) (`scripts/bench-entry-format.mjs`, `scripts/bench-compression-format.mjs`).

Entries written by earlier versions stay readable. Older versions read a new entry as a cache miss (never as content) and rewrite it in their own format, so a rolling deploy that shares a `DEPLOYMENT_VERSION` namespace only costs the old instances some hits, and a downgrade starts with misses. ISR (`cacheHandler`) entries are unchanged.

`RedisClientLike` gains an optional `getBuffer(key)`, a GET that returns the raw bytes. ioredis has it natively and the redis@5 adapter adds it. `set` and `eval`/`evalSha` arguments may now receive a Buffer, but only on clients that implement `getBuffer`; custom clients without it keep the 1.2.0 text format.
