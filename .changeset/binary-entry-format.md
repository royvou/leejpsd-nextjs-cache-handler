---
"@leejpsd/nextjs-cache-handler": minor
---

`'use cache'` entries are now stored in Redis as bytes instead of base64 inside JSON: a 14-byte prefix and a small JSON header (tags, stale, timestamp, expire, revalidate), then the payload bytes. With `compression` only the payload is compressed, so it is no longer base64-encoded twice. Uncompressed entries are 25% smaller; gzip-compressed RSC payloads 45–55% smaller. Encoding and decoding cost less as well: through a local Redis, a 1 MiB entry writes and reads 1.5–2x faster uncompressed and about 1.4x faster with gzip, with a fraction of the heap churn (`scripts/bench-entry-format.mjs`).

Entries written by earlier versions stay readable. Older versions read a new entry as a cache miss (never as content) and rewrite it in the old format, so a rolling deploy that shares a `DEPLOYMENT_VERSION` namespace only costs the old instances some hits, and a downgrade starts with misses. ISR (`cacheHandler`) entries are unchanged.

`RedisClientLike` gains an optional `getBuffer(key)`, a GET that returns the raw bytes. ioredis has it natively and the redis@5 adapter adds it. `set` and `eval`/`evalSha` arguments may now receive a Buffer, but only on clients that implement `getBuffer`; custom clients without it keep the text format.
