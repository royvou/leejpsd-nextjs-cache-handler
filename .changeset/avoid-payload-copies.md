---
"@leejpsd/nextjs-cache-handler": patch
---

Fewer full-payload copies on the cache hot paths; the stored format is unchanged, so entries written by earlier versions stay readable and vice versa. `'use cache'` set copies stream chunks once instead of twice, and get hands the decoded Buffer to the stream without another copy (small pooled Buffers are still copied). ISR set encodes Buffers to base64 directly instead of expanding them through `Buffer.toJSON` into one JS number per byte first: on `APP_PAGE` records captured from a real Next 16 build (50 KB to 4 MB stored), about 1.5–2.5x faster with 2–2.5x less heap. ISR get revives Buffers and Maps in one walk after `JSON.parse` instead of a reviver callback per node: about 4x faster on Pages Router records with large `pageData`. `scripts/bench-serialize.mjs` compares old and new.
