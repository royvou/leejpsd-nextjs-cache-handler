import { randomBytes } from "node:crypto";

import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { createCacheComponentsHandler } from "../../src/cache-components/index.js";
import {
  bufferToStream,
  decodeBinaryEntry,
  decodeEnvelope,
  decodeStoredEntry,
  encodeBinaryEntry,
  encodeBinaryEntrySync,
  encodeEnvelope,
  isBinaryEntry,
  readStreamFully,
  type EnvelopeMeta,
} from "../../src/cache-components/serialize.js";
import { buildClient } from "../../src/shared/client/index.js";
import { compressValue, decompressValue } from "../../src/shared/compress.js";
import type { CacheComponentsEntry, MetricEvent, RedisClientConfig } from "../../src/types.js";

import { MockRedisClient } from "./_mock-client.js";
import { rscPayload } from "./_rsc-payload.js";

const T0 = 1_700_000_000_000;

const META: EnvelopeMeta = {
  tags: ["posts", "_N_T_/layout", "café ✓"],
  stale: 30,
  timestamp: T0,
  expire: 3600,
  revalidate: 120,
};

const SIZES = [0, 1, 1023, 1024, 4 * 1024, 100 * 1024, 1024 * 1024];
const CODECS = [undefined, "gzip", "brotli"] as const;
const CODEC_BYTE = { gzip: 1, brotli: 2 } as const;

/**
 * What releases up to 1.2.x do with a value from a plain GET: 1.2.0 first
 * checks its payload markers (`__ncgz2__:` / `__ncbr2__:`) and parses the
 * envelope after them; otherwise, like every release before it,
 * decompressValue then JSON.parse. Any throw is a miss in all of them.
 */
async function oldReleaseDecode(raw: string): Promise<ReturnType<typeof decodeEnvelope>> {
  try {
    for (const marker of ["__ncgz2__:", "__ncbr2__:"]) {
      if (raw.startsWith(marker)) return decodeEnvelope(raw.slice(marker.length));
    }
    return decodeEnvelope((await decompressValue(raw)) as string);
  } catch {
    return null;
  }
}

describe("cache-components/serialize — binary entry format", () => {
  for (const compression of CODECS) {
    for (const size of SIZES) {
      for (const [kind, make] of [
        ["rsc", rscPayload],
        ["random", (n: number) => randomBytes(n)],
      ] as const) {
        it(`round-trips ${size} B of ${kind} bytes (compression: ${compression ?? "off"})`, async () => {
          const payload = make(size);
          const raw = await encodeBinaryEntry(payload, META, compression);
          expect(isBinaryEntry(raw)).toBe(true);
          // Payloads under 1 KiB stay raw even with compression on.
          const codec = compression && size >= 1024 ? CODEC_BYTE[compression] : 0;
          expect(raw[5]).toBe(codec);

          const decoded = await decodeStoredEntry(raw);
          expect(decoded).not.toBeNull();
          expect(decoded!.body.equals(payload)).toBe(true);
          expect(decoded!.meta).toEqual(META);
        });
      }
    }
  }

  it("round-trips an empty payload with and without compression", async () => {
    for (const compression of CODECS) {
      const raw = await encodeBinaryEntry(Buffer.alloc(0), META, compression);
      const decoded = await decodeStoredEntry(raw);
      expect(decoded?.body.length).toBe(0);
      expect(decoded?.meta.tags).toEqual(META.tags);
    }
  });

  it("preserves every header field, including revalidate: -1 and empty tags", async () => {
    const meta: EnvelopeMeta = {
      tags: [],
      stale: 0,
      timestamp: 1,
      expire: 31_536_000,
      revalidate: -1,
    };
    const decoded = await decodeStoredEntry(encodeBinaryEntrySync(Buffer.from("x"), meta));
    expect(decoded?.meta).toEqual(meta);
  });

  it("uncompressed: stores payload + small header, no base64 inflation", async () => {
    const payload = rscPayload(100 * 1024);
    const binary = await encodeBinaryEntry(payload, META);
    const legacy = Buffer.byteLength(encodeEnvelope(payload, META));
    expect(binary.length - payload.length).toBeLessThan(200);
    expect(legacy / payload.length).toBeGreaterThan(1.33);
  });

  it("gzip: smaller than the legacy gzip-of-base64 format", async () => {
    const payload = rscPayload(100 * 1024);
    const binary = await encodeBinaryEntry(payload, META, "gzip");
    const legacy = await compressValue(encodeEnvelope(payload, META), "gzip");
    expect(binary.length).toBeLessThan(Buffer.byteLength(legacy) * 0.75);
  });

  it("starts with 0x00, which no legacy entry can start with", async () => {
    const raw = await encodeBinaryEntry(Buffer.from("x"), META);
    expect([...raw.subarray(0, 5)]).toEqual([0x00, 0x6e, 0x63, 0x65, 1]);
    expect(isBinaryEntry(encodeEnvelope(Buffer.from("x"), META))).toBe(false);
    expect(isBinaryEntry("__ncgz__:abc")).toBe(false);
    expect(isBinaryEntry("")).toBe(false);
    expect(isBinaryEntry(Buffer.alloc(0))).toBe(false);
  });

  it("uncompressed payload is a view of the stored value, with it as backing", async () => {
    const raw = encodeBinaryEntrySync(randomBytes(64 * 1024), META);
    const decoded = await decodeBinaryEntry(raw);
    expect(decoded!.backing).toBe(raw);
    expect(decoded!.body.buffer).toBe(raw.buffer);
  });

  it("compressed payload is a fresh Buffer with no backing", async () => {
    const raw = await encodeBinaryEntry(randomBytes(64 * 1024), META, "gzip");
    const decoded = await decodeBinaryEntry(raw);
    expect(decoded!.backing).toBeUndefined();
    expect(decoded!.body.buffer).not.toBe(raw.buffer);
  });
});

describe("cache-components/serialize — bufferToStream with a backing Buffer", () => {
  const first = async (s: ReadableStream<Uint8Array>) => (await s.getReader().read()).value!;

  it("enqueues a view when the backing Buffer owns its whole allocation", async () => {
    const raw = encodeBinaryEntrySync(randomBytes(64 * 1024), META);
    const { body: payload, backing } = (await decodeBinaryEntry(raw))!;
    const chunk = await first(bufferToStream(payload, backing));
    expect(chunk.buffer).toBe(raw.buffer);
    expect(Buffer.from(chunk).equals(payload)).toBe(true);
  });

  it("copies when the backing Buffer is itself a slice (pool, socket buffer)", async () => {
    const own = encodeBinaryEntrySync(randomBytes(64 * 1024), META);
    const shared = Buffer.concat([Buffer.from("other reply"), own]);
    const raw = shared.subarray(11);
    const { body: payload, backing } = (await decodeBinaryEntry(raw))!;
    const chunk = await first(bufferToStream(payload, backing));
    expect(chunk.buffer).not.toBe(shared.buffer);
    expect(Buffer.from(chunk).equals(payload)).toBe(true);
  });

  it("copies a slice when no backing is given", async () => {
    const raw = encodeBinaryEntrySync(randomBytes(64 * 1024), META);
    const { body } = (await decodeBinaryEntry(raw))!;
    const chunk = await first(bufferToStream(body));
    expect(chunk.buffer).not.toBe(raw.buffer);
  });

  it("ignores a backing Buffer that does not hold the slice", async () => {
    const payload = randomBytes(64 * 1024).subarray(10);
    const chunk = await first(bufferToStream(payload, randomBytes(64 * 1024)));
    expect(chunk.buffer).not.toBe(payload.buffer);
  });
});

describe("cache-components/serialize — legacy entries still decode", () => {
  const payload = rscPayload(16 * 1024);
  const text = encodeEnvelope(payload, META);

  it("plain JSON envelope, as a string and as the Buffer getBuffer returns", async () => {
    for (const raw of [text, Buffer.from(text)]) {
      const decoded = await decodeStoredEntry(raw);
      expect(decoded!.body.equals(payload)).toBe(true);
      expect(decoded!.meta).toEqual(META);
    }
  });

  for (const algo of ["gzip", "brotli"] as const) {
    it(`${algo} marker format, as a string and as a Buffer`, async () => {
      const stored = await compressValue(text, algo);
      expect(stored.startsWith(algo === "gzip" ? "__ncgz__:" : "__ncbr__:")).toBe(true);
      for (const raw of [stored, Buffer.from(stored)]) {
        const decoded = await decodeStoredEntry(raw);
        expect(decoded!.body.equals(payload)).toBe(true);
        expect(decoded!.meta).toEqual(META);
      }
    });
  }
});

describe("cache-components/serialize — garbage and truncated values are a miss", () => {
  it("returns null for non-entries", async () => {
    for (const raw of [
      "",
      "not json",
      "{}",
      '{"value":1}',
      "null",
      Buffer.alloc(0),
      Buffer.from([0]),
      randomBytes(512),
    ]) {
      expect(await decodeStoredEntry(raw)).toBeNull();
    }
  });

  // As in 1.2.0: corrupt compressed text entries reject, and the handler
  // counts the rejection as a decode-error miss.
  it("rejects corrupt compressed text entries, as a Buffer too", async () => {
    for (const raw of ["__ncgz__:not-gzip", "__ncbr__:", '__ncgz2__:{"value":"eA=="}']) {
      await expect(decodeStoredEntry(raw)).rejects.toThrow();
      await expect(decodeStoredEntry(Buffer.from(raw))).rejects.toThrow();
    }
  });

  it("returns null for every truncation of a binary entry, and for trailing bytes", async () => {
    for (const compression of CODECS) {
      const raw = await encodeBinaryEntry(rscPayload(2048), META, compression);
      for (let len = 0; len < raw.length; len++) {
        expect(await decodeStoredEntry(raw.subarray(0, len))).toBeNull();
      }
      expect(await decodeStoredEntry(Buffer.concat([raw, Buffer.from([0])]))).toBeNull();
    }
  });

  it("returns null for an unknown version or codec, a bad header or a corrupt body", async () => {
    const raw = await encodeBinaryEntry(rscPayload(4096), META, "gzip");
    const patch = (offset: number, byte: number) => {
      const copy = Buffer.from(raw);
      copy[offset] = byte;
      return copy;
    };
    expect(await decodeStoredEntry(patch(4, 2))).toBeNull(); // version 2
    expect(await decodeStoredEntry(patch(5, 3))).toBeNull(); // codec 3
    expect(await decodeStoredEntry(patch(14, 0x20))).toBeNull(); // header JSON "{" → " "
    expect(
      await decodeStoredEntry(patch(raw.length - 30, raw[raw.length - 30]! ^ 0xff))
    ).toBeNull();
    const noTags = encodeBinaryEntrySync(Buffer.from("x"), META);
    const header = Buffer.from('{"tags":null}      ');
    const bad = Buffer.concat([noTags.subarray(0, 14), header, Buffer.from("x")]);
    bad.writeUInt32BE(header.length, 6);
    expect(await decodeStoredEntry(bad)).toBeNull();
  });

  it("returns null for a binary entry read through a plain (UTF-8) GET", async () => {
    const raw = await encodeBinaryEntry(randomBytes(4096), META);
    expect(await decodeStoredEntry(raw.toString("utf8"))).toBeNull();
  });

  it("older releases (≤ 1.2.x) see a binary entry as undecodable, never as content", async () => {
    for (const compression of CODECS) {
      for (const payload of [Buffer.from("hi"), rscPayload(8192), randomBytes(8192)]) {
        const raw = await encodeBinaryEntry(payload, META, compression);
        expect(await oldReleaseDecode(raw.toString("utf8"))).toBeNull();
      }
    }
  });
});

// ─── Handler + clients ───────────────────────────────────────────────────────

function makeEntry(
  value: Buffer,
  overrides: Partial<CacheComponentsEntry> = {}
): CacheComponentsEntry {
  return {
    value: bufferToStream(Buffer.from(value)),
    tags: ["posts"],
    stale: 60,
    timestamp: T0,
    expire: 3600,
    revalidate: 60,
    ...overrides,
  };
}

function handlerOn(
  client: MockRedisClient,
  opts: { compression?: "gzip" | "brotli"; events?: MetricEvent[] } = {}
) {
  client.isOpen = true;
  return createCacheComponentsHandler({
    client: () => client,
    abortTimeoutMs: 1000,
    ...(opts.compression ? { compression: opts.compression } : {}),
    ...(opts.events ? { onMetric: (e: MetricEvent) => opts.events!.push(e) } : {}),
  });
}

const entryValue = (client: MockRedisClient) =>
  [...client.kv.entries()].find(([k]) => k.includes(":entry:"))![1];

async function readBack(h: ReturnType<typeof handlerOn>, key: string): Promise<Buffer | undefined> {
  const got = await h.get(key, []);
  return got ? readStreamFully(got.value) : undefined;
}

describe("cacheHandlers — binary entry format", () => {
  let originalPhase: string | undefined;
  beforeEach(() => {
    vi.useFakeTimers({ now: T0, toFake: ["Date"] });
    originalPhase = process.env.NEXT_PHASE;
    delete process.env.NEXT_PHASE;
  });
  afterEach(() => {
    vi.useRealTimers();
    if (originalPhase === undefined) delete process.env.NEXT_PHASE;
    else process.env.NEXT_PHASE = originalPhase;
  });

  for (const compression of CODECS) {
    for (const tags of [[], ["posts", "feed"]]) {
      it(`writes a Buffer and reads it back (compression: ${compression ?? "off"}, ${tags.length ? "Lua setWithTags" : "plain SET"})`, async () => {
        const client = new MockRedisClient();
        const h = handlerOn(client, compression ? { compression } : {});
        const payload = rscPayload(50 * 1024);
        await h.set("k", Promise.resolve(makeEntry(payload, { tags })));

        const stored = entryValue(client);
        expect(Buffer.isBuffer(stored)).toBe(true);
        expect(isBinaryEntry(stored)).toBe(true);
        expect((stored as Buffer)[5]).toBe(compression ? CODEC_BYTE[compression] : 0);
        expect((await readBack(h, "k"))!.equals(payload)).toBe(true);
        const got = await h.get("k", []);
        expect(got).toMatchObject({ tags, stale: 60, timestamp: T0, expire: 3600, revalidate: 60 });
      });
    }
  }

  it("round-trips an empty payload", async () => {
    const client = new MockRedisClient();
    const h = handlerOn(client);
    await h.set("empty", Promise.resolve(makeEntry(Buffer.alloc(0))));
    expect((await readBack(h, "empty"))!.length).toBe(0);
  });

  it("a string-only client writes and reads the legacy text format", async () => {
    const client = new MockRedisClient({ stringOnly: true });
    const h = handlerOn(client);
    const payload = randomBytes(4096);
    await h.set("k", Promise.resolve(makeEntry(payload)));
    const stored = entryValue(client);
    expect(typeof stored).toBe("string");
    expect(decodeEnvelope(stored as string)).not.toBeNull();
    expect((await readBack(h, "k"))!.equals(payload)).toBe(true);
  });

  it("reads legacy entries already in Redis (plain and compressed)", async () => {
    const client = new MockRedisClient();
    const h = handlerOn(client);
    const payload = rscPayload(8192);
    const text = encodeEnvelope(payload, { ...META, timestamp: T0 });
    for (const [key, raw] of [
      ["plain", text],
      ["gz", await compressValue(text, "gzip")],
      ["br", await compressValue(text, "brotli")],
    ] as const) {
      client.kv.set(`next-cache:entry:unversioned:${key}`, raw);
      expect((await readBack(h, key))!.equals(payload)).toBe(true);
    }
  });

  it("mixed fleet sharing keys: the string-only side misses on binary entries and its rewrite is readable by both", async () => {
    const client = new MockRedisClient();
    const binaryEvents: MetricEvent[] = [];
    const textEvents: MetricEvent[] = [];
    const binarySide = handlerOn(client, { events: binaryEvents, compression: "gzip" });
    // Same keyspace, but this instance only has string GET (like an older release).
    const textClient = new MockRedisClient({ stringOnly: true });
    Object.defineProperty(textClient, "kv", { value: client.kv });
    const textSide = handlerOn(textClient, { events: textEvents });

    const payload = rscPayload(8192);
    await binarySide.set("k", Promise.resolve(makeEntry(payload)));
    expect(await textSide.get("k", [])).toBeUndefined();
    expect(
      textEvents.some((e) => e.type === "cache.miss" && e.meta?.reason === "decode-error")
    ).toBe(true);

    await textSide.set("k", Promise.resolve(makeEntry(payload)));
    expect(typeof entryValue(client)).toBe("string");
    expect((await readBack(binarySide, "k"))!.equals(payload)).toBe(true);
    expect((await readBack(textSide, "k"))!.equals(payload)).toBe(true);
  });

  it("garbage in Redis is a decode-error miss", async () => {
    const client = new MockRedisClient();
    const events: MetricEvent[] = [];
    const h = handlerOn(client, { events });
    client.kv.set("next-cache:entry:unversioned:bad", Buffer.from([0, 0x6e, 0x63, 0x65, 1, 0, 0]));
    expect(await h.get("bad", [])).toBeUndefined();
    expect(events.some((e) => e.meta?.reason === "decode-error")).toBe(true);
  });

  it("memory fallback stores the binary form and hands each read its own copy", async () => {
    const h = createCacheComponentsHandler({
      client: () => new MockRedisClient(),
      fallback: "always",
    });
    const payload = rscPayload(64 * 1024);
    await h.set("m", Promise.resolve(makeEntry(payload)));

    const a = await h.get("m", []);
    const chunk = (await a!.value.getReader().read()).value!;
    chunk.fill(0); // a consumer scribbling on its chunk must not reach the cache
    expect((await readBack(h, "m"))!.equals(payload)).toBe(true);
  });
});

describe("client adapters — binary-safe getBuffer", () => {
  const configs: RedisClientConfig[] = [
    { type: "redis", url: "redis://127.0.0.1:6390" },
    { type: "ioredis", url: "redis://127.0.0.1:6390" },
    { type: "cluster", nodes: [{ host: "127.0.0.1", port: 7000 }] },
    { type: "sentinel", sentinels: [{ host: "127.0.0.1", port: 26379 }], name: "mymaster" },
  ];
  for (const config of configs) {
    it(`${config.type} adapter exposes getBuffer (no connection made)`, async () => {
      const client = await buildClient(config);
      try {
        expect(client.isOpen).toBe(false);
        expect(typeof client.getBuffer).toBe("function");
      } finally {
        client.dispose?.();
      }
    });
  }

  it("mock client: getBuffer returns exact bytes, get decodes them as UTF-8", async () => {
    const client = new MockRedisClient();
    const bin = Buffer.from([0x00, 0xff, 0xfe, 0x41]);
    await client.set("b", bin);
    expect((await client.getBuffer!("b"))!.equals(bin)).toBe(true);
    expect(await client.get("b")).toBe(bin.toString("utf8"));
    expect(Buffer.from((await client.get("b"))!).equals(bin)).toBe(false);
    expect(await client.getBuffer!("missing")).toBeNull();
    expect(new MockRedisClient({ stringOnly: true }).getBuffer).toBeUndefined();
  });
});
