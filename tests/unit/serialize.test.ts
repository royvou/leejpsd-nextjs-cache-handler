import { describe, expect, it } from "vitest";

import {
  bufferToStream,
  decodeEnvelope,
  encodeEnvelope,
  readStreamFully,
} from "../../src/cache-components/serialize.js";
import { deserializeCacheRecord, serializeCacheRecord } from "../../src/incremental/serialize.js";

import { legacyDeserializeCacheRecord, legacySerializeCacheRecord } from "./_legacy-serialize.js";

describe("cache-components/serialize", () => {
  it("encodes and decodes a stream round-trip", async () => {
    const original = Buffer.from("hello world");
    const stream = bufferToStream(original);
    const buf = await readStreamFully(stream);
    expect(buf.equals(original)).toBe(true);
  });

  it("envelope round-trip preserves all metadata", async () => {
    const buf = Buffer.from("payload");
    const envelope = encodeEnvelope(buf, {
      tags: ["a", "b"],
      stale: 60,
      timestamp: 1_700_000_000_000,
      expire: 3600,
      revalidate: 120,
    });
    const decoded = decodeEnvelope(envelope);
    expect(decoded).not.toBeNull();
    expect(decoded?.tags).toEqual(["a", "b"]);
    expect(decoded?.stale).toBe(60);
    expect(decoded?.timestamp).toBe(1_700_000_000_000);
    expect(Buffer.from(decoded!.value, "base64").toString("utf8")).toBe("payload");
  });

  it("decodeEnvelope returns null on malformed JSON", () => {
    expect(decodeEnvelope("not json")).toBeNull();
  });

  it("decodeEnvelope returns null on missing fields", () => {
    expect(decodeEnvelope(JSON.stringify({ tags: [] }))).toBeNull();
  });
});

describe("incremental/serialize — Buffer + Map preservation", () => {
  it("Buffer round-trip", () => {
    const record = {
      lastModified: 1,
      value: { kind: "APP_PAGE", body: Buffer.from("html body") },
    };
    const wire = serializeCacheRecord(record);
    const back = deserializeCacheRecord<typeof record>(wire);
    expect(back).not.toBeNull();
    const body = (back as typeof record).value.body;
    expect(Buffer.isBuffer(body)).toBe(true);
    expect((body as Buffer).toString("utf8")).toBe("html body");
  });

  it("Map round-trip", () => {
    const m = new Map<string, number>([
      ["a", 1],
      ["b", 2],
    ]);
    const record = { lastModified: 1, value: { kind: "APP_PAGE", meta: m } };
    const wire = serializeCacheRecord(record);
    const back = deserializeCacheRecord<typeof record>(wire);
    const meta = (back as typeof record).value.meta;
    expect(meta).toBeInstanceOf(Map);
    expect((meta as Map<string, number>).get("a")).toBe(1);
    expect((meta as Map<string, number>).get("b")).toBe(2);
  });

  it("legacy Buffer shape (Node default toJSON) is also revived", () => {
    // Node Buffer.toJSON() => { type: 'Buffer', data: number[] }
    const wire = JSON.stringify({
      lastModified: 1,
      value: { type: "Buffer", data: [104, 105] }, // "hi"
    });
    const back = deserializeCacheRecord<{ value: Buffer }>(wire);
    expect(back).not.toBeNull();
    expect(Buffer.isBuffer(back?.value)).toBe(true);
    expect((back?.value as Buffer).toString("utf8")).toBe("hi");
  });

  it("returns null on parse failure", () => {
    expect(deserializeCacheRecord("not json")).toBeNull();
  });
});

describe("Buffer encoding regression (0.4.1)", () => {
  it("encodes Buffers as base64 envelopes, never as toJSON byte arrays", () => {
    const html = Buffer.from("x".repeat(1000));
    const s = serializeCacheRecord({ value: { html } });
    expect(s).toContain('"__type":"Buffer"');
    // toJSON leak would look like {"type":"Buffer","data":[120,120,...]}
    expect(s).not.toMatch(/"type":"Buffer","data":\[/);
  });

  it("base64 encoding keeps payload near 4/3 of raw size (not ~3.7x byte arrays)", () => {
    const buf = Buffer.alloc(30_000, 7);
    const s = serializeCacheRecord({ buf });
    expect(s.length).toBeLessThan(buf.length * 1.5);
  });

  it("still deserializes 0.4.0-era records written in toJSON shape", () => {
    const legacy = '{"value":{"html":{"type":"Buffer","data":[104,105]}}}';
    const rec = deserializeCacheRecord<{ value: { html: Buffer } }>(legacy)!;
    expect(Buffer.isBuffer(rec.value.html)).toBe(true);
    expect(rec.value.html.toString()).toBe("hi");
  });

  it("also decodes empty toJSON-shape Buffers and ones inside Maps and arrays", () => {
    const wire =
      '{"a":{"type":"Buffer","data":[]},' +
      '"m":{"__type":"Map","entries":[["k",{"type":"Buffer","data":[104,105]}]]},' +
      '"arr":[{"type":"Buffer","data":[1,2]}]}';
    const rec = deserializeCacheRecord<{ a: Buffer; m: Map<string, Buffer>; arr: Buffer[] }>(wire)!;
    expect(Buffer.isBuffer(rec.a)).toBe(true);
    expect(rec.a.length).toBe(0);
    expect(rec.m.get("k")?.toString()).toBe("hi");
    expect([...rec.arr[0]!]).toEqual([1, 2]);
    expect(rec).toEqual(legacyDeserializeCacheRecord(wire));
  });

  it("encodes Buffers nested inside Maps (PPR segmentData) as base64 too", () => {
    const seg = new Map([["/x", Buffer.from("seg")]]);
    const s = serializeCacheRecord({ value: { segmentData: seg } });
    expect(s).not.toMatch(/"type":"Buffer","data":\[/);
    const rec = deserializeCacheRecord<{ value: { segmentData: Map<string, Buffer> } }>(s)!;
    expect(rec.value.segmentData.get("/x")?.toString()).toBe("seg");
  });
});

function streamOf(chunks: Uint8Array[]): ReadableStream<Uint8Array> {
  return new ReadableStream<Uint8Array>({
    start(controller) {
      for (const c of chunks) controller.enqueue(c);
      controller.close();
    },
  });
}

async function collect(stream: ReadableStream<Uint8Array>): Promise<Uint8Array[]> {
  const out: Uint8Array[] = [];
  const reader = stream.getReader();
  for (;;) {
    const { done, value } = await reader.read();
    if (done) return out;
    out.push(value);
  }
}

describe("cache-components/serialize — readStreamFully", () => {
  it("concatenates multiple chunks in order, including views into larger buffers", async () => {
    const backing = new Uint8Array([0, 1, 2, 3, 4, 5, 6, 7, 8, 9]);
    const chunks = [
      new Uint8Array([97, 98]),
      backing.subarray(3, 6), // a view with a non-zero byteOffset
      Buffer.from("cd"),
      new Uint8Array(0),
      new Uint8Array([101]),
    ];
    const buf = await readStreamFully(streamOf(chunks));
    expect(Buffer.isBuffer(buf)).toBe(true);
    expect([...buf]).toEqual([97, 98, 3, 4, 5, 99, 100, 101]);
  });

  it("returns an empty Buffer for an empty stream", async () => {
    const buf = await readStreamFully(streamOf([]));
    expect(Buffer.isBuffer(buf)).toBe(true);
    expect(buf.length).toBe(0);
  });

  it("result does not alias the input chunks", async () => {
    const chunk = new Uint8Array([1, 2, 3]);
    const buf = await readStreamFully(streamOf([chunk]));
    chunk[0] = 99;
    expect([...buf]).toEqual([1, 2, 3]);
  });

  it("rejects when the stream errors mid-read", async () => {
    const stream = new ReadableStream<Uint8Array>({
      start(controller) {
        controller.enqueue(new Uint8Array([1]));
        controller.error(new Error("boom"));
      },
    });
    await expect(readStreamFully(stream)).rejects.toThrow("boom");
  });
});

describe("cache-components/serialize — bufferToStream", () => {
  it("emits one chunk that views a non-pooled Buffer without copying", async () => {
    const big = Buffer.from(Buffer.alloc(256 * 1024, 7).toString("base64"), "base64");
    expect(big.byteOffset).toBe(0);
    expect(big.byteLength).toBe(big.buffer.byteLength);
    const chunks = await collect(bufferToStream(big));
    expect(chunks).toHaveLength(1);
    expect(chunks[0]!.buffer).toBe(big.buffer);
    expect(chunks[0]!.byteLength).toBe(big.byteLength);
  });

  it("copies a pooled (sliced) Buffer so the chunk never exposes the shared slab", async () => {
    const small = Buffer.from(Buffer.from("tiny payload").toString("base64"), "base64");
    // Node serves small Buffer.from() results from its shared pool.
    expect(small.byteLength).toBeLessThan(small.buffer.byteLength);
    const chunks = await collect(bufferToStream(small));
    expect(chunks).toHaveLength(1);
    const chunk = chunks[0]!;
    expect(chunk.buffer).not.toBe(small.buffer);
    expect(chunk.byteOffset).toBe(0);
    expect(chunk.buffer.byteLength).toBe(small.byteLength);
    expect(Buffer.from(chunk).toString()).toBe("tiny payload");
  });

  it("copies a Buffer that is a subarray of a larger allocation", async () => {
    const parent = Buffer.alloc(128 * 1024, 1);
    const slice = parent.subarray(10, 20);
    const chunks = await collect(bufferToStream(slice));
    expect(chunks[0]!.buffer).not.toBe(parent.buffer);
    expect(chunks[0]!.byteLength).toBe(10);
  });

  it("handles an empty Buffer", async () => {
    const chunks = await collect(bufferToStream(Buffer.alloc(0)));
    const total = chunks.reduce((n, c) => n + c.byteLength, 0);
    expect(total).toBe(0);
  });

  it("round-trips binary payloads of several sizes through the stored envelope", async () => {
    for (const size of [0, 1, 100, 4096, 64 * 1024, 1024 * 1024 + 3]) {
      const original = Buffer.alloc(size);
      for (let i = 0; i < size; i++) original[i] = (i * 31 + 7) & 0xff;
      const stored = encodeEnvelope(await readStreamFully(streamOf([original])), {
        tags: [],
        stale: 0,
        timestamp: 0,
        expire: 0,
        revalidate: 0,
      });
      const env = decodeEnvelope(stored)!;
      const back = await readStreamFully(bufferToStream(Buffer.from(env.value, "base64")));
      expect(back.equals(original)).toBe(true);
    }
  });
});

function bytes(size: number, seed = 1): Buffer {
  const b = Buffer.alloc(size);
  for (let i = 0; i < size; i++) b[i] = (i * seed + 13) & 0xff;
  return b;
}

// Small hand-written values in the shape Next 16 passes to set() for an App
// Router page (checked against a real `next build` + `next start` capture):
// RSC flight rows in rscData, the flight data again as inline scripts in html,
// and segmentData["/_full"] being the rscData Buffer itself.
const rsc = Buffer.from(
  [
    '1:"$Sreact.fragment"',
    '2:I[6867,[],""]',
    '3:I[4794,[],"OutletBoundary"]',
    '4:"$Sreact.suspense"',
    '0:{"P":null,"b":"build-1","c":["","products"],"q":"","i":false,"f":[[["",{"children":["products",{"children":["__PAGE__",{}]}]},"$undefined","$undefined",true],["$","$1","c",{"children":[["$","h1",null,{"children":"Catalog — 3 items ✓"}],["$","ul",null,{"children":[["$","li","0",{"children":"Desk lamp: €19.99"}],["$","li","1",{"children":"Chair \\"Ergo\\": €249.00"}]]}]]}]]],"m":"$undefined","G":["$5",[]],"s":false,"S":true}',
    "",
  ].join("\n")
);
const html =
  '<!DOCTYPE html><html lang="en"><head><meta charSet="utf-8"/></head><body>' +
  "<h1>Catalog — 3 items ✓</h1><ul><li>Desk lamp: €19.99</li><li>Chair &quot;Ergo&quot;: €249.00</li></ul>" +
  `<script>(self.__next_f=self.__next_f||[]).push([0])</script><script>self.__next_f.push([1,${JSON.stringify(rsc.toString())}])</script>` +
  "</body></html>";
const appPageHeaders = {
  "x-nextjs-stale-time": "300",
  "x-next-cache-tags":
    "_N_T_/layout,_N_T_/products/layout,_N_T_/products/page,_N_T_/products,products",
};
const appPageSegments = (): Map<string, Buffer> =>
  new Map([
    ["/_tree", Buffer.from('{"segment":"","slots":{"children":{"segment":"products"}}}')],
    ["/_full", rsc],
    ["/products/__PAGE__", rsc.subarray(0, 400)],
    ["/products", Buffer.from('1:"$Sreact.fragment"\n0:{"rsc":["$","$1","c",{}]}\n')],
    ["/_index", Buffer.from('0:{"buildId":"build-1","rsc":null}\n')],
    ["/_head", Buffer.from('0:{"rsc":[["$","meta","0",{"charSet":"utf-8"}]]}\n')],
  ]);

const appPageRecord = {
  lastModified: 1_700_000_000_000,
  revalidateSec: 60,
  value: {
    kind: "APP_PAGE",
    html,
    postponed: undefined,
    rscData: rsc,
    headers: appPageHeaders,
    status: undefined,
    segmentData: appPageSegments(),
  },
};

const representativeRecords: Array<[string, unknown]> = [
  ["APP_PAGE (ISR): html string, rscData, segmentData with /_full sharing rscData", appPageRecord],
  [
    "APP_PAGE (PPR): postponed resume state",
    {
      lastModified: 1_700_000_000_000,
      revalidateSec: 3600,
      value: {
        kind: "APP_PAGE",
        html,
        postponed:
          '2091:[1,{"nextSegmentId":1,"rootFormatContext":{"insertionMode":0,"selectedValue":null},"progressiveChunkSize":12800,"resumableState":{"idPrefix":"","nextFormID":0}},[["Suspense",null,0,null,["$","p",null,{"children":"Loading…"}]]]]',
        rscData: rsc,
        headers: appPageHeaders,
        status: undefined,
        segmentData: appPageSegments(),
      },
    },
  ],
  [
    "APP_ROUTE: route handler body Buffer",
    {
      lastModified: 1_700_000_000_000,
      value: {
        kind: "APP_ROUTE",
        status: 200,
        body: Buffer.from('{"items":[{"id":0,"label":"Item 0"},{"id":1,"label":"Item 1"}]}'),
        headers: {
          "content-type": "application/json",
          "x-next-cache-tags": "_N_T_/layout,_N_T_/api/layout,_N_T_/api/data/route,_N_T_/api/data",
        },
      },
      revalidateSec: 60,
    },
  ],
  [
    "FETCH: fetch() response",
    {
      lastModified: 1_700_000_000_000,
      value: {
        kind: "FETCH",
        data: {
          headers: { "content-type": "application/json", etag: '"abc123"' },
          body: JSON.stringify({ items: [{ id: 1, name: "Desk lamp" }] }),
          status: 200,
          url: "https://api.example.com/products",
        },
        tags: ["products"],
        revalidate: 60,
      },
      revalidateSec: 60,
    },
  ],
  [
    "FETCH: unstable_cache result",
    {
      lastModified: 1_700_000_000_000,
      value: {
        kind: "FETCH",
        data: {
          headers: {},
          body: JSON.stringify([{ id: 0, name: "Product 0", price: 9.99, tags: ["new"] }]),
          status: 200,
          url: "",
        },
        revalidate: 60,
      },
      revalidateSec: 60,
    },
  ],
  [
    "PAGES: getStaticProps page",
    {
      lastModified: 1_700_000_000_000,
      value: {
        kind: "PAGES",
        html: '<!DOCTYPE html><html><head><meta charSet="utf-8" data-next-head=""/></head><body><div id="__next"><article><h2>Post 0</h2></article></div><script id="__NEXT_DATA__" type="application/json">{"props":{"pageProps":{"posts":[{"id":0,"title":"Post 0"}]},"__N_SSG":true},"page":"/blog"}</script></body></html>',
        pageData: {
          pageProps: {
            posts: [{ id: 0, title: "Post 0", author: { name: "Ann", id: 7 }, tags: ["a", "b"] }],
          },
          __N_SSG: true,
        },
        headers: undefined,
        status: undefined,
      },
      revalidateSec: 60,
    },
  ],
  [
    "REDIRECT: getStaticProps redirect",
    {
      lastModified: 1_700_000_000_000,
      value: {
        kind: "REDIRECT",
        props: { pageProps: { __N_REDIRECT: "/blog", __N_REDIRECT_STATUS: 307 }, __N_SSG: true },
      },
      revalidateSec: 60,
    },
  ],
  [
    "IMAGE: optimized image Buffer",
    {
      lastModified: 1_700_000_000_000,
      value: {
        kind: "IMAGE",
        etag: 'W/"a1b2c3"',
        upstreamEtag: 'W/"d4e5f6"',
        buffer: bytes(2048),
        extension: "webp",
        revalidate: 60,
      },
      revalidateSec: 60,
    },
  ],
  [
    "arrays, Map keys, empty values, undefined, null, and an own __proto__ key",
    {
      root: Buffer.alloc(0),
      arr: [Buffer.from("a"), 1, null, undefined, "s", [Buffer.from("deep")]],
      mapKeys: new Map<unknown, unknown>([
        [Buffer.from("k"), "v"],
        ["n", new Map([["inner", Buffer.from("in")]])],
        ["u", undefined],
      ]),
      emptyMap: new Map(),
      u: undefined,
      fn: () => 1,
      nil: null,
      ["__proto__"]: Buffer.from("own"),
    },
  ],
];

describe("incremental/serialize — output identical to 1.1.2", () => {
  it.each(representativeRecords)(
    "matches 1.1.2 wire output and decoding for %s",
    (_name, record) => {
      const oldWire = legacySerializeCacheRecord(record);
      expect(serializeCacheRecord(record)).toBe(oldWire);
      expect(deserializeCacheRecord(oldWire)).toEqual(legacyDeserializeCacheRecord(oldWire));
    }
  );

  it("preserves key-aware toJSON hooks that return Maps or nested Buffers", () => {
    const record = {
      sibling: Buffer.from("x"),
      date: new Date(0),
      map: { toJSON: (key: string) => new Map([[key, Buffer.from("y")]]) },
      object: { toJSON: (key: string) => ({ [key]: Buffer.from("z") }) },
      u8: new Uint8Array([1, 2]),
    };
    expect(serializeCacheRecord(record)).toBe(legacySerializeCacheRecord(record));
  });

  it("walks class instances and toJSON hooks that return `this` like JSON.stringify", () => {
    class Holder {
      body = Buffer.from("in class");
      n = 1;
    }
    const self = {
      b: Buffer.from("self"),
      toJSON() {
        return this;
      },
    };
    const record = { holder: new Holder(), self, when: new Date(0) };
    expect(serializeCacheRecord(record)).toBe(legacySerializeCacheRecord(record));
  });

  it("calls each toJSON hook once and never the hook of what it returned", () => {
    const make = () => {
      const calls = { self: 0, outer: 0, inner: 0 };
      const record = {
        self: {
          b: Buffer.from("x"),
          toJSON() {
            calls.self++;
            return this;
          },
        },
        chain: {
          toJSON() {
            calls.outer++;
            return {
              v: 1,
              toJSON() {
                calls.inner++;
                return "inner";
              },
            };
          },
        },
      };
      return { calls, record };
    };
    const legacy = make();
    const current = make();
    expect(serializeCacheRecord(current.record)).toBe(legacySerializeCacheRecord(legacy.record));
    expect(current.calls).toEqual(legacy.calls);
    expect(current.calls).toEqual({ self: 1, outer: 1, inner: 0 });
  });

  it("encodes a Buffer returned by toJSON as an envelope (the old replacer wrote its indices)", () => {
    const record = { x: { toJSON: () => Buffer.from("hi") } };
    const wire = serializeCacheRecord(record);
    expect(wire).toBe('{"x":{"__type":"Buffer","data":"aGk="}}');
    expect(deserializeCacheRecord<{ x: Buffer }>(wire)!.x.toString()).toBe("hi");
  });

  it("uses Map entries even if the Map overrides its default iterator", () => {
    const map = new Map([["original", Buffer.from("x")]]);
    const other = new Map([["iterator", Buffer.from("y")]]);
    map[Symbol.iterator] = () => other.entries();
    expect(serializeCacheRecord(map)).toBe(legacySerializeCacheRecord(map));
  });

  it("encodes a Buffer passed as the whole record", () => {
    const b = bytes(300);
    expect(serializeCacheRecord(b)).toBe(legacySerializeCacheRecord(b));
  });

  it("does not mutate the input record", () => {
    const seg = new Map([["/x", Buffer.from("seg")]]);
    const body = Buffer.from("b");
    const value = { kind: "APP_PAGE", html: body, segmentData: seg, headers: { a: "1" } };
    const record = { lastModified: 1, value };
    serializeCacheRecord(record);
    expect(record.value).toBe(value);
    expect(value.html).toBe(body);
    expect(value.segmentData).toBe(seg);
    expect(seg.get("/x")?.toString()).toBe("seg");
  });

  it("throws on a circular record", () => {
    const rec: Record<string, unknown> = { b: Buffer.from("x") };
    rec["self"] = rec;
    expect(() => serializeCacheRecord(rec)).toThrow();
  });

  it("ignores inherited enumerable properties, like JSON.stringify", () => {
    const proto = { inherited: Buffer.from("no") };
    const rec = Object.assign(Object.create(proto) as Record<string, unknown>, {
      own: Buffer.from("yes"),
    });
    const wire = serializeCacheRecord({ rec });
    expect(wire).toBe(legacySerializeCacheRecord({ rec }));
  });
});

describe("incremental/serialize — reads the same as 1.1.2", () => {
  it("revives Buffers and Maps nested in APP_PAGE shapes", () => {
    const rec = deserializeCacheRecord<{
      value: { html: string; rscData: Buffer; segmentData: Map<string, Buffer> };
    }>(serializeCacheRecord(appPageRecord))!;
    expect(rec.value.html).toBe(html);
    expect(Buffer.isBuffer(rec.value.rscData)).toBe(true);
    expect(rec.value.rscData.equals(rsc)).toBe(true);
    expect(rec.value.segmentData).toBeInstanceOf(Map);
    expect([...rec.value.segmentData.keys()]).toEqual([...appPageSegments().keys()]);
    // "/_full" and rscData were one Buffer when written; both read back with the same bytes.
    expect(rec.value.segmentData.get("/_full")?.equals(rsc)).toBe(true);
    expect(rec.value.segmentData.get("/products/__PAGE__")?.equals(rsc.subarray(0, 400))).toBe(
      true
    );
  });

  it("leaves unknown __type objects alone", () => {
    const wire = '{"x":{"__type":"Other","v":1}}';
    expect(deserializeCacheRecord(wire)).toEqual({ x: { __type: "Other", v: 1 } });
  });

  it("keeps a __proto__ key as an own property and does not change the prototype", () => {
    const wire = '{"__proto__":{"__type":"Buffer","data":"aGk="},"n":{"__proto__":{"x":1}}}';
    const rec = deserializeCacheRecord<Record<string, unknown>>(wire)!;
    expect(Object.getPrototypeOf(rec)).toBe(Object.prototype);
    const own = Object.getOwnPropertyDescriptor(rec, "__proto__")?.value as Buffer;
    expect(Buffer.isBuffer(own)).toBe(true);
    expect(own.toString()).toBe("hi");
    expect(rec).toEqual(legacyDeserializeCacheRecord(wire));
  });

  it("returns null when a Map envelope is malformed, as before", () => {
    const wire = '{"m":{"__type":"Map","entries":5}}';
    expect(deserializeCacheRecord(wire)).toBeNull();
    expect(legacyDeserializeCacheRecord(wire)).toBeNull();
  });
});
