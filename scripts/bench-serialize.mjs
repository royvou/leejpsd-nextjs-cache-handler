#!/usr/bin/env node
// Old (1.1.2) vs new cost of the 'use cache' stream helpers and the ISR
// serializer, by payload size. No Redis needed.
//
//   node --expose-gc scripts/bench-serialize.mjs [sizes...]   # default: 4k 100k 1m 5m
//
// Imports the TypeScript sources directly (the serializers are not exported
// from dist), so it needs Node >= 22.18. Time is the median of 15 batch means.
// heap/op averages V8's allocated heap bytes over timed ops (n/a when
// unavailable). ab/op is the median change in live ArrayBuffer bytes across
// one operation after forced GC. Pooled Buffers can report zero.

import { performance } from "node:perf_hooks";
import { randomBytes } from "node:crypto";
import v8 from "node:v8";

if (!process.features.typescript) {
  console.error(
    "bench-serialize.mjs imports the TypeScript sources directly and needs Node >= 22.18 " +
      "(or 22.6+ with --experimental-strip-types)."
  );
  process.exit(1);
}

const { bufferToStream, readStreamFully } = await import("../src/cache-components/serialize.ts");
const { deserializeCacheRecord, serializeCacheRecord } =
  await import("../src/incremental/serialize.ts");
const { legacyDeserializeCacheRecord: oldDeserialize, legacySerializeCacheRecord: oldSerialize } =
  await import("../tests/unit/_legacy-serialize.ts");

// ---- 1.1.2 stream helpers ------------------------------------------------
async function oldReadStreamFully(stream) {
  const reader = stream.getReader();
  const chunks = [];
  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) break;
      if (value) chunks.push(value);
    }
  } finally {
    reader.releaseLock();
  }
  return Buffer.concat(chunks.map((c) => Buffer.from(c)));
}
function oldBufferToStream(buf) {
  return new ReadableStream({
    start(controller) {
      controller.enqueue(new Uint8Array(buf));
      controller.close();
    },
  });
}
// ---- payloads -------------------------------------------------------------
const UNITS = { k: 1024, m: 1024 * 1024 };
function parseSize(s) {
  const m = /^(\d+(?:\.\d+)?)([km]?)$/i.exec(s);
  if (!m) throw new Error(`bad size ${s}`);
  return Math.round(Number(m[1]) * (UNITS[m[2].toLowerCase()] ?? 1));
}
const args = process.argv.slice(2);
const sizes = (args.length ? args : ["4k", "100k", "1m", "5m"]).map(parseSize);
const label = (n) => (n >= 1 << 20 ? `${n / (1 << 20)} MiB` : `${n / 1024} KiB`);

// RSC/HTML-like text: flight rows + markup, repeated with varying ids.
function textPayload(n) {
  let s = "";
  for (let i = 0; s.length < n; i++) {
    s += `${i.toString(16)}:["$","div",null,{"className":"card card-${i % 7}","children":[["$","h2",null,{"children":"Item ${i}"}],["$","p",null,{"children":"Lorem ipsum dolor sit amet, consectetur — ✓ ${i}"}]]}]\n`;
    s += `<div class="card"><h2>Item ${i}</h2><p>Lorem ipsum dolor sit amet &amp; more</p></div>`;
  }
  return Buffer.from(s).subarray(0, n);
}
const PAYLOADS = { text: textPayload, random: (n) => randomBytes(n) };

function chunked(buf, size = 16 * 1024) {
  const out = [];
  for (let i = 0; i < buf.length; i += size) out.push(new Uint8Array(buf.subarray(i, i + size)));
  return out;
}
const streamOf = (chunks) =>
  new ReadableStream({
    start(c) {
      for (const x of chunks) c.enqueue(x);
      c.close();
    },
  });
async function drain(stream) {
  const r = stream.getReader();
  let n = 0;
  for (;;) {
    const { done, value } = await r.read();
    if (done) return n;
    n += value.byteLength;
  }
}
// Same shape Next 16 passes to set() (captured from a real build): html is a
// string, rscData a Buffer, and segmentData["/_full"] is the rscData Buffer
// itself. Real records measured 1.5–2.5x faster to serialize, because
// escaping the html string costs the same before and after.
function appPageRecord(size, buf) {
  const rscData = buf.subarray(0, Math.max(1, size >> 1));
  return {
    lastModified: 1_700_000_000_000,
    revalidateSec: 60,
    value: {
      kind: "APP_PAGE",
      html: textPayload(size).toString(),
      rscData,
      headers: { "x-nextjs-stale-time": "300", "x-next-cache-tags": "_N_T_/layout,_N_T_/page" },
      status: 200,
      segmentData: new Map([
        ["/_tree", buf.subarray(0, 256)],
        ["/_full", rscData],
        ["/page/__PAGE__", buf.subarray(0, Math.max(1, size >> 2))],
      ]),
    },
  };
}
// Pages Router: pageData is a JSON object tree (many nodes, no Buffers).
function pagesRecord(n) {
  const items = [];
  let approx = 0;
  for (let i = 0; approx < n; i++) {
    items.push({ id: i, title: `Item ${i}`, tags: ["a", "b"], meta: { score: i * 1.5, ok: true } });
    approx += 75;
  }
  return {
    lastModified: 1,
    value: { kind: "PAGES", html: "<div></div>", pageData: { pageProps: { items } }, status: 200 },
  };
}

// ---- measurement ----------------------------------------------------------
const gc = globalThis.gc;
const hasAlloc = "total_allocated_bytes" in v8.getHeapStatistics();
const allocated = () => v8.getHeapStatistics().total_allocated_bytes;

async function timeOne(fn) {
  const t0 = performance.now();
  await fn();
  return Math.max(performance.now() - t0, 0.0005);
}

// Old and new run in alternating batches so GC pressure and JIT/CPU drift
// hit both equally; each side reports the median of its 15 batch means.
async function measurePair(oldFn, newFn, size) {
  const warm = performance.now();
  while (performance.now() - warm < 150) {
    await oldFn();
    await newFn();
  }
  const perBatch = Math.max(
    1,
    Math.round(25 / Math.max(await timeOne(oldFn), await timeOne(newFn)))
  );
  const batches = 15;
  const sides = [oldFn, newFn].map((fn) => ({ fn, means: [], alloc: 0 }));
  for (let b = 0; b < batches; b++) {
    for (const side of sides) {
      const h0 = hasAlloc ? allocated() : 0;
      const s = performance.now();
      for (let i = 0; i < perBatch; i++) await side.fn();
      side.means.push((performance.now() - s) / perBatch);
      if (hasAlloc) side.alloc += allocated() - h0;
    }
  }
  const out = [];
  for (const side of sides) {
    side.means.sort((a, b) => a - b);
    let ab = NaN;
    if (gc) {
      const reps = size >= 1 << 20 ? 3 : 20;
      const abs = [];
      for (let i = 0; i < reps; i++) {
        gc();
        const a0 = process.memoryUsage().arrayBuffers;
        const keep = await side.fn();
        abs.push(process.memoryUsage().arrayBuffers - a0);
        void keep;
      }
      abs.sort((a, b) => a - b);
      ab = abs[abs.length >> 1];
    }
    out.push({
      ms: side.means[batches >> 1],
      heap: hasAlloc ? side.alloc / (batches * perBatch) : NaN,
      ab,
    });
  }
  return out;
}

const fmtMs = (ms) => (ms < 0.1 ? `${(ms * 1000).toFixed(1)} µs` : `${ms.toFixed(2)} ms`);
const fmtB = (b) =>
  Number.isNaN(b)
    ? "n/a"
    : b >= 1 << 20
      ? `${(b / (1 << 20)).toFixed(1)} MiB`
      : `${(b / 1024).toFixed(0)} KiB`;

const rows = [];
async function cmp(name, payload, size, oldFn, newFn) {
  const [o, n] = await measurePair(oldFn, newFn, size);
  rows.push({ name, payload, size: label(size), o, n });
  console.error(`  ${name} ${payload} ${label(size)}: ${fmtMs(o.ms)} → ${fmtMs(n.ms)}`);
}

console.error(
  `node ${process.version}, gc ${gc ? "on" : "off (run with --expose-gc for ab/op)"}, heap/op ${hasAlloc ? "on" : "n/a on this Node"}`
);
for (const size of sizes) {
  for (const [kind, make] of Object.entries(PAYLOADS)) {
    const buf = make(size);
    const chunks = chunked(buf);
    await cmp(
      "readStreamFully (16 KiB chunks)",
      kind,
      size,
      () => oldReadStreamFully(streamOf(chunks)),
      () => readStreamFully(streamOf(chunks))
    );

    const b64 = buf.toString("base64");
    await cmp(
      "get: base64 → bufferToStream → read",
      kind,
      size,
      () => drain(oldBufferToStream(Buffer.from(b64, "base64"))),
      () => drain(bufferToStream(Buffer.from(b64, "base64")))
    );

    const rec = appPageRecord(size, buf);
    const wire = serializeCacheRecord(rec);
    if (oldSerialize(rec) !== wire) throw new Error("serialize output differs");
    await cmp(
      "ISR serialize (APP_PAGE)",
      kind,
      size,
      () => oldSerialize(rec),
      () => serializeCacheRecord(rec)
    );
    await cmp(
      "ISR deserialize (APP_PAGE)",
      kind,
      size,
      () => oldDeserialize(wire),
      () => deserializeCacheRecord(wire)
    );
  }
  const pages = pagesRecord(size);
  const pw = serializeCacheRecord(pages);
  if (oldSerialize(pages) !== pw) throw new Error("serialize output differs");
  await cmp(
    "ISR serialize (PAGES, object tree)",
    "json",
    size,
    () => oldSerialize(pages),
    () => serializeCacheRecord(pages)
  );
  await cmp(
    "ISR deserialize (PAGES, object tree)",
    "json",
    size,
    () => oldDeserialize(pw),
    () => deserializeCacheRecord(pw)
  );
}

console.log(
  "| path | payload | size | old | new | speedup | old heap/op | new heap/op | old ab/op | new ab/op |"
);
console.log("|---|---|---|---:|---:|---:|---:|---:|---:|---:|");
for (const r of rows) {
  console.log(
    `| ${r.name} | ${r.payload} | ${r.size} | ${fmtMs(r.o.ms)} | ${fmtMs(r.n.ms)} | ${(r.o.ms / r.n.ms).toFixed(2)}x | ${fmtB(r.o.heap)} | ${fmtB(r.n.heap)} | ${fmtB(r.o.ab)} | ${fmtB(r.n.ab)} |`
  );
}
