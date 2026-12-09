#!/usr/bin/env node
// Text (base64-in-JSON as written by 1.2.0: payload compressed first, then
// base64) vs binary 'use cache' entry format, by payload size and codec:
// bytes stored, write and read cost.
//
//   node scripts/bench-entry-format.mjs [sizes...] [--redis <url>] [--client redis|ioredis]
//     [--codecs off,gzip,brotli] [--json <file>]
//   # default sizes: 4k 100k 1m 5m; default codecs: off,gzip
//
// Without --redis it times the encode/decode work only. With --redis it also
// times the whole trip through a real Redis (it writes two
// bench:entry-format:* keys and deletes them at the end):
//   write = encode + SET;  read = GET (string / Buffer) + decode + drain stream.
// Imports the TypeScript sources directly (Node >= 22.18). Time is the median
// of 15 batch means, text and binary run in alternating batches. heap/op
// averages V8's allocated heap bytes over the timed ops (n/a when
// unavailable); payload bytes outside the V8 heap (Buffers) are not counted.

import { performance } from "node:perf_hooks";
import { randomBytes } from "node:crypto";
import os from "node:os";
import v8 from "node:v8";

import "./_ts-sources.mjs";

const {
  bufferToStream,
  decodeStoredEntry,
  encodeBinaryEntry,
  encodeEnvelope,
  encodeWireEnvelope,
} = await import("../src/cache-components/serialize.ts");
const { rscPayload } = await import("../tests/unit/_rsc-payload.ts");

// ---- args -----------------------------------------------------------------
const argv = process.argv.slice(2);
const flag = (name) => {
  const i = argv.indexOf(name);
  if (i < 0) return undefined;
  const v = argv[i + 1];
  argv.splice(i, 2);
  return v;
};
const redisUrl = flag("--redis");
const clientKind = flag("--client") ?? "redis";
const codecs = (flag("--codecs") ?? "off,gzip").split(",").map((c) => (c === "off" ? undefined : c));
const jsonOut = flag("--json");
const UNITS = { k: 1024, m: 1024 * 1024 };
function parseSize(s) {
  const m = /^(\d+(?:\.\d+)?)([km]?)$/i.exec(s);
  if (!m) throw new Error(`bad size ${s}`);
  return Math.round(Number(m[1]) * (UNITS[m[2].toLowerCase()] ?? 1));
}
const sizes = (argv.length ? argv : ["4k", "100k", "1m", "5m"]).map(parseSize);
const label = (n) => (n >= 1 << 20 ? `${n / (1 << 20)} MiB` : `${n / 1024} KiB`);

const META = {
  tags: ["_N_T_/layout", "_N_T_/products/layout", "_N_T_/products/page", "products"],
  stale: 300,
  timestamp: 1_700_000_000_000,
  expire: 31_536_000,
  revalidate: 900,
};
const PAYLOADS = { rsc: (n) => Buffer.from(rscPayload(n)), random: (n) => randomBytes(n) };

// ---- the two formats (what the handler does on each side) -----------------
const text = {
  encode: (buf, c) => encodeWireEnvelope(buf, META, encodeEnvelope(buf, META), c),
  async decode(raw) {
    const e = await decodeStoredEntry(raw);
    return bufferToStream(e.body);
  },
};
const binary = {
  encode: (buf, c) => encodeBinaryEntry(buf, META, c),
  async decode(raw) {
    const e = await decodeStoredEntry(raw);
    return bufferToStream(e.body, e.backing);
  },
};
async function drain(stream) {
  const r = stream.getReader();
  let n = 0;
  for (;;) {
    const { done, value } = await r.read();
    if (done) return n;
    n += value.byteLength;
  }
}

// ---- optional Redis --------------------------------------------------------
let client = null;
if (redisUrl) {
  if (clientKind === "ioredis") {
    const { adaptIoredis, createIoredisClient } = await import("../src/shared/client/adapter-ioredis.ts");
    client = adaptIoredis(createIoredisClient({ type: "ioredis", url: redisUrl }));
  } else {
    const { adaptRedisV5, createRedisV5Client } = await import("../src/shared/client/adapter-redis.ts");
    client = adaptRedisV5(createRedisV5Client({ type: "redis", url: redisUrl }));
  }
  await client.connect();
}

// ---- measurement -----------------------------------------------------------
const hasAlloc = "total_allocated_bytes" in v8.getHeapStatistics();
const allocated = () => v8.getHeapStatistics().total_allocated_bytes;
async function timeOne(fn) {
  const t0 = performance.now();
  await fn();
  return Math.max(performance.now() - t0, 0.0005);
}
async function measurePair(aFn, bFn) {
  const warm = performance.now();
  while (performance.now() - warm < 150) {
    await aFn();
    await bFn();
  }
  const perBatch = Math.max(1, Math.round(25 / Math.max(await timeOne(aFn), await timeOne(bFn))));
  const batches = 15;
  const sides = [aFn, bFn].map((fn) => ({ fn, means: [], alloc: 0 }));
  for (let b = 0; b < batches; b++) {
    for (const side of sides) {
      const h0 = hasAlloc ? allocated() : 0;
      const s = performance.now();
      for (let i = 0; i < perBatch; i++) await side.fn();
      side.means.push((performance.now() - s) / perBatch);
      if (hasAlloc) side.alloc += allocated() - h0;
    }
  }
  return sides.map((side) => {
    side.means.sort((x, y) => x - y);
    return {
      ms: side.means[batches >> 1],
      heap: hasAlloc ? side.alloc / (batches * perBatch) : NaN,
    };
  });
}
const fmtMs = (ms) => (ms < 0.1 ? `${(ms * 1000).toFixed(1)} µs` : `${ms.toFixed(2)} ms`);
const fmtB = (b) =>
  Number.isNaN(b)
    ? "n/a"
    : b >= 1 << 20
      ? `${(b / (1 << 20)).toFixed(2)} MiB`
      : b >= 1024
        ? `${(b / 1024).toFixed(1)} KiB`
        : `${Math.round(b)} B`;

// ---- run -------------------------------------------------------------------
console.error(
  `node ${process.version}, ${os.cpus()[0]?.model ?? "unknown CPU"}, heap/op ${hasAlloc ? "on" : "n/a"}` +
    (client ? `, redis ${clientKind} at ${redisUrl}` : ", no Redis (encode/decode only)")
);
const rows = [];
for (const size of sizes) {
  for (const [kind, make] of Object.entries(PAYLOADS)) {
    const buf = make(size);
    for (const c of codecs) {
      const tRaw = await text.encode(buf, c);
      const bRaw = await binary.encode(buf, c);
      // Sanity: both decode back to the payload.
      for (const [fmt, raw] of [[text, tRaw], [binary, bRaw]]) {
        if ((await drain(await fmt.decode(raw))) !== size) throw new Error("round trip failed");
      }
      const row = {
        payload: kind,
        size: label(size),
        comp: c ?? "off",
        tBytes: Buffer.byteLength(tRaw),
        bBytes: bRaw.length,
      };
      [row.tw, row.bw] = await measurePair(() => text.encode(buf, c), () => binary.encode(buf, c));
      [row.tr, row.br] = await measurePair(
        async () => drain(await text.decode(tRaw)),
        async () => drain(await binary.decode(bRaw))
      );
      if (client) {
        const tk = "bench:entry-format:text";
        const bk = "bench:entry-format:binary";
        [row.rtw, row.rbw] = await measurePair(
          async () => client.set(tk, await text.encode(buf, c), { EX: 60 }),
          async () => client.set(bk, await binary.encode(buf, c), { EX: 60 })
        );
        [row.rtr, row.rbr] = await measurePair(
          async () => drain(await text.decode(await client.get(tk))),
          async () => drain(await binary.decode(await client.getBuffer(bk)))
        );
      }
      rows.push(row);
      console.error(
        `  ${kind} ${label(size)} ${row.comp}: ${fmtB(row.tBytes)} → ${fmtB(row.bBytes)}, ` +
          `write ${fmtMs(row.tw.ms)} → ${fmtMs(row.bw.ms)}, read ${fmtMs(row.tr.ms)} → ${fmtMs(row.br.ms)}`
      );
    }
  }
}
if (client) {
  await client.del(["bench:entry-format:text", "bench:entry-format:binary"]);
  client.dispose?.();
}

if (jsonOut) (await import("node:fs")).writeFileSync(jsonOut, JSON.stringify(rows));
const pct = (a, b) => `${(((b - a) / a) * 100).toFixed(0)}%`;
const x = (a, b) => `${(a / b).toFixed(2)}x`;
console.log("Encode/decode only (no Redis). text = base64 in JSON (1.2.0), binary = header + raw bytes.\n");
console.log(
  "| payload | size | gzip | stored text | stored binary | Δ size | write text | write binary | write speedup | read text | read binary | read speedup | write heap/op text → binary | read heap/op text → binary |"
);
console.log("|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|");
for (const r of rows) {
  console.log(
    `| ${r.payload} | ${r.size} | ${r.comp} | ${fmtB(r.tBytes)} | ${fmtB(r.bBytes)} | ${pct(r.tBytes, r.bBytes)} | ${fmtMs(r.tw.ms)} | ${fmtMs(r.bw.ms)} | ${x(r.tw.ms, r.bw.ms)} | ${fmtMs(r.tr.ms)} | ${fmtMs(r.br.ms)} | ${x(r.tr.ms, r.br.ms)} | ${fmtB(r.tw.heap)} → ${fmtB(r.bw.heap)} | ${fmtB(r.tr.heap)} → ${fmtB(r.br.heap)} |`
  );
}
if (client) {
  console.log(`\nThrough Redis (${clientKind}): write = encode + SET, read = GET + decode + drain.\n`);
  console.log(
    "| payload | size | gzip | write text | write binary | speedup | read text | read binary | speedup | read heap/op text → binary |"
  );
  console.log("|---|---|---|---:|---:|---:|---:|---:|---:|---:|");
  for (const r of rows) {
    console.log(
      `| ${r.payload} | ${r.size} | ${r.comp} | ${fmtMs(r.rtw.ms)} | ${fmtMs(r.rbw.ms)} | ${x(r.rtw.ms, r.rbw.ms)} | ${fmtMs(r.rtr.ms)} | ${fmtMs(r.rbr.ms)} | ${x(r.rtr.ms, r.rbr.ms)} | ${fmtB(r.rtr.heap)} → ${fmtB(r.rbr.heap)} |`
    );
  }
}
