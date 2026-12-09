/**
 * Binary `'use cache'` entries against a real Redis 7: the adapters must
 * write and read raw bytes without UTF-8 mangling, through plain SET and the
 * set-with-tags Lua script, under RESP2 and RESP3, and across client
 * libraries. Legacy text entries must stay readable, and a plain GET (what
 * releases up to 1.2.x do) must see a binary entry as undecodable.
 */

import { createRequire } from "node:module";
import { randomBytes } from "node:crypto";

import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";

import { createCacheComponentsHandler } from "../../src/cache-components/index.js";
import {
  decodeEnvelope,
  decodeStoredEntry,
  encodeEnvelope,
  isBinaryEntry,
} from "../../src/cache-components/serialize.js";
import { adaptIoredis, createIoredisClient } from "../../src/shared/client/adapter-ioredis.js";
import { adaptRedisV5 } from "../../src/shared/client/adapter-redis.js";
import { compressValue, decompressValue } from "../../src/shared/compress.js";
import type { CacheComponentsEntry, RedisClientLike } from "../../src/types.js";
import { rscPayload } from "../unit/_rsc-payload.js";

import {
  bufferToStream,
  flushAll,
  getRedisUrl,
  isRedisReachable,
  readStreamFully,
  stringOnly,
} from "./_redis-helpers.js";

const require = createRequire(import.meta.url);
const NS = "it-binfmt";

let reachable = true;
beforeAll(async () => {
  reachable = await isRedisReachable();
});

function nodeRedis(RESP: 2 | 3): RedisClientLike {
  const { createClient } = require("redis") as typeof import("redis");
  return adaptRedisV5(
    createClient({ url: getRedisUrl(), RESP, socket: { reconnectStrategy: false } }) as never
  );
}

const adapters = [
  { name: "redis@5 RESP2", build: () => nodeRedis(2) },
  { name: "redis@5 RESP3", build: () => nodeRedis(3) },
  {
    name: "ioredis",
    build: () => adaptIoredis(createIoredisClient({ type: "ioredis", url: getRedisUrl() })),
  },
];

function entry(value: Buffer, tags: string[]): CacheComponentsEntry {
  return {
    value: bufferToStream(value),
    tags,
    stale: 60,
    timestamp: Date.now(),
    expire: 3600,
    revalidate: 60,
  };
}

function handlerOn(client: RedisClientLike, compression?: "gzip") {
  return createCacheComponentsHandler({
    client: () => client,
    buildNamespace: NS,
    abortTimeoutMs: 5000,
    ...(compression ? { compression } : {}),
  });
}

const entryKey = (k: string) => `next-cache:entry:${NS}:${k}`;

async function readBack(h: ReturnType<typeof handlerOn>, key: string): Promise<Buffer | undefined> {
  const got = await h.get(key, []);
  return got ? readStreamFully(got.value) : undefined;
}

const SIZES = [
  ["4 KiB", 4 * 1024],
  ["100 KiB", 100 * 1024],
  ["1 MiB", 1024 * 1024],
  ["5 MiB", 5 * 1024 * 1024],
] as const;

for (const adapter of adapters) {
  describe(`integration: binary entry format over ${adapter.name}`, () => {
    let client: RedisClientLike;
    // A few handlers per client: each one adds an error listener to it.
    let h: Record<"plain" | "gzip" | "textPlain" | "textGzip", ReturnType<typeof handlerOn>>;

    beforeAll(async () => {
      if (!reachable) return;
      client = adapter.build();
      if (!client.isOpen) await client.connect();
      h = {
        plain: handlerOn(client),
        gzip: handlerOn(client, "gzip"),
        textPlain: handlerOn(stringOnly(client)),
        textGzip: handlerOn(stringOnly(client), "gzip"),
      };
    });
    beforeEach(async () => {
      if (reachable) await flushAll(client);
    });
    afterAll(async () => {
      if (!reachable || !client) return;
      await flushAll(client);
      client.dispose?.();
    });

    for (const compression of [undefined, "gzip"] as const) {
      for (const [label, size] of SIZES) {
        for (const tags of [[], ["posts", "feed"]]) {
          it.skipIf(!reachable)(
            `${label} random bytes, ${compression ?? "uncompressed"}, ${tags.length ? "Lua set-with-tags" : "plain SET"}`,
            async () => {
              const handler = compression ? h.gzip : h.plain;
              const payload = randomBytes(size);
              await handler.set("k", Promise.resolve(entry(payload, tags)));

              const stored = (await client.getBuffer!(entryKey("k")))!;
              expect(isBinaryEntry(stored)).toBe(true);
              // No base64: at most header + gzip framing over the raw size.
              expect(stored.length).toBeLessThan(size * 1.01 + 200);
              expect((await readBack(handler, "k"))!.equals(payload)).toBe(true);
              if (tags.length) {
                expect(await client.sMembers(`next-cache:tag:${NS}:posts`)).toEqual([
                  entryKey("k"),
                ]);
              }
            }
          );
        }
      }
    }

    it.skipIf(!reachable)(
      "gzip: binary entries drop the base64 the 1.2.0 text format still pays",
      async () => {
        const payload = rscPayload(100 * 1024);
        await h.gzip.set("new", Promise.resolve(entry(payload, ["t"])));
        await h.textGzip.set("old", Promise.resolve(entry(payload, ["t"])));
        const binary = (await client.getBuffer!(entryKey("new")))!.length;
        const text = (await client.getBuffer!(entryKey("old")))!.length;
        // base64 is 4/3 of the compressed bytes; the binary header is smaller than the JSON.
        expect(binary).toBeLessThan(text * 0.8);
      }
    );

    it.skipIf(!reachable)(
      "reads text entries (1.2.0 and up to 1.1.2; plain, gzip, brotli)",
      async () => {
        const payload = rscPayload(16 * 1024);
        await h.textGzip.set("gz2", Promise.resolve(entry(payload, ["t"])));
        expect(((await client.get(entryKey("gz2"))) ?? "").startsWith("__ncgz2__:")).toBe(true);

        const text = encodeEnvelope(payload, {
          tags: [],
          stale: 60,
          timestamp: Date.now(),
          expire: 3600,
          revalidate: 60,
        });
        await client.set(entryKey("plain"), text);
        await client.set(entryKey("gz"), await compressValue(text, "gzip"));
        await client.set(entryKey("br"), await compressValue(text, "brotli"));

        for (const k of ["gz2", "plain", "gz", "br"]) {
          expect((await readBack(h.plain, k))!.equals(payload)).toBe(true);
        }
      }
    );

    it.skipIf(!reachable)(
      "a plain GET (releases ≤ 1.2.x) sees a binary entry as undecodable",
      async () => {
        for (const compression of [undefined, "gzip"] as const) {
          await (compression ? h.gzip : h.plain).set(
            "k",
            Promise.resolve(entry(randomBytes(8192), []))
          );
          const asText = (await client.get(entryKey("k")))!;
          let old: ReturnType<typeof decodeEnvelope> = null;
          try {
            old = decodeEnvelope((await decompressValue(asText)) as string);
          } catch {
            old = null;
          }
          expect(old).toBeNull();
          expect(await decodeStoredEntry(asText)).toBeNull();
          // This handler's string-only mode treats it as a miss as well.
          expect(await h.textPlain.get("k", [])).toBeUndefined();
        }
      }
    );
  });
}

describe("integration: binary entries across client libraries", () => {
  it.skipIf(!reachable)("written by ioredis, read by redis@5 (RESP2/3), and back", async () => {
    const io = adaptIoredis(createIoredisClient({ type: "ioredis", url: getRedisUrl() }));
    const r2 = nodeRedis(2);
    const r3 = nodeRedis(3);
    try {
      for (const c of [io, r2, r3]) if (!c.isOpen) await c.connect();
      await flushAll(io);
      const payload = randomBytes(256 * 1024);
      await handlerOn(io, "gzip").set("x", Promise.resolve(entry(payload, ["t"])));
      expect((await readBack(handlerOn(r2), "x"))!.equals(payload)).toBe(true);
      expect((await readBack(handlerOn(r3), "x"))!.equals(payload)).toBe(true);
      await handlerOn(r3).set("y", Promise.resolve(entry(payload, [])));
      expect((await readBack(handlerOn(io), "y"))!.equals(payload)).toBe(true);
    } finally {
      await flushAll(io);
      for (const c of [io, r2, r3]) c.dispose?.();
    }
  });
});
