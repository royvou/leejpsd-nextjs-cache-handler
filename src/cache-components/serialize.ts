/**
 * Storage format for cacheHandlers (`'use cache'`) entries.
 *
 * Per the Next 16 spec (docs/next16-spec.md §2.2):
 *   value: ReadableStream<Uint8Array>
 *
 * We materialize the stream into a Buffer and store it in one of two formats:
 *
 *  - Binary (written since 1.2.0 when the client can GET raw bytes): a fixed
 *    14-byte prefix, a small JSON header with the entry metadata, then the
 *    payload bytes as-is, or gzip/brotli-compressed. See `encodeBinaryEntry`.
 *  - Legacy text: a JSON envelope with the payload in base64, optionally
 *    wrapped by shared/compress.ts as `__ncgz__:<base64>` / `__ncbr__:<base64>`.
 *    Still written when the client has no `getBuffer`, and always readable.
 *
 * `decodeStoredEntry` tells them apart by the first byte: binary entries start
 * with 0x00, which can begin neither JSON nor a compression marker. The read
 * path reconstructs a single-chunk ReadableStream.
 *
 * Spec-mandated behavior on partial writes:
 *   "the stream may error partway through rendering. Your handler should
 *    decide whether to keep partial entries or discard them. Discarding is
 *    safer."
 * → readStreamFully throws on stream errors. The caller must catch and skip
 *   the SET operation when this throws.
 */

import {
  MIN_COMPRESS_BYTES,
  compressBuffer,
  decompressBuffer,
  decompressValue,
} from "../shared/compress.js";

export async function readStreamFully(stream: ReadableStream<Uint8Array>): Promise<Buffer> {
  const reader = stream.getReader();
  const chunks: Uint8Array[] = [];
  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) break;
      if (value) chunks.push(value);
    }
  } finally {
    reader.releaseLock();
  }
  // Buffer.concat accepts Uint8Array[] directly: one copy into the result.
  return Buffer.concat(chunks);
}

/**
 * Wraps a Buffer in one chunk. The caller gives up the Buffer and all aliases.
 *
 * `backing`, when given, is a Buffer that `buf` is a slice of and that the
 * caller also gives up. If `backing` spans its whole ArrayBuffer, `buf` is
 * enqueued as a view even though it is a slice (a payload behind a header
 * in a Buffer the Redis client allocated for this one reply).
 */
export function bufferToStream(
  buf: Buffer,
  backing?: Buffer
): ReadableStream<Uint8Array> {
  const owner = backing ?? buf;
  // Copy slices to avoid exposing bytes elsewhere in the allocation, including
  // Node's pool or a socket read buffer shared with other replies.
  const chunk =
    owner.buffer === buf.buffer &&
    owner.byteOffset === 0 &&
    owner.byteLength === owner.buffer.byteLength
      ? new Uint8Array(buf.buffer, buf.byteOffset, buf.byteLength)
      : new Uint8Array(buf);
  return new ReadableStream<Uint8Array>({
    start(controller) {
      controller.enqueue(chunk);
      controller.close();
    },
  });
}

export interface StoredEntryEnvelope {
  /** base64-encoded stream contents */
  value: string;
  tags: string[];
  stale: number;
  timestamp: number;
  expire: number;
  revalidate: number;
}

export function encodeEnvelope(
  buf: Buffer,
  meta: Omit<StoredEntryEnvelope, "value">
): string {
  const envelope: StoredEntryEnvelope = {
    value: buf.toString("base64"),
    ...meta,
  };
  return JSON.stringify(envelope);
}

export function decodeEnvelope(raw: string): StoredEntryEnvelope | null {
  try {
    const parsed = JSON.parse(raw) as unknown;
    if (
      !parsed ||
      typeof parsed !== "object" ||
      typeof (parsed as StoredEntryEnvelope).value !== "string"
    ) {
      return null;
    }
    return parsed as StoredEntryEnvelope;
  } catch {
    return null;
  }
}

// ─── Binary format ───────────────────────────────────────────────────────────
//
//   offset  size  field
//   0       4     magic 00 6E 63 65 ("\0nce")
//   4       1     format version (1)
//   5       1     payload codec: 0 = raw, 1 = gzip, 2 = brotli
//   6       4     header length H (uint32 BE)
//   10      4     stored payload length P (uint32 BE)
//   14      H     header: UTF-8 JSON {tags, stale, timestamp, expire, revalidate}
//   14+H    P     payload (the stream bytes, compressed per the codec)
//
// The value is exactly 14 + H + P bytes; anything else is treated as corrupt.
// Only the payload is compressed, so the header stays readable without zlib.

export type EntryMeta = Omit<StoredEntryEnvelope, "value">;

/** A decoded entry: metadata plus the payload bytes. */
export interface DecodedEntry extends EntryMeta {
  payload: Buffer;
  /**
   * Set when `payload` is a slice of the raw stored value (uncompressed
   * binary entries). Pass it to `bufferToStream` when the raw value came
   * straight from the Redis client and nothing else holds it.
   */
  backing?: Buffer;
}

export type PayloadCodec = "gzip" | "brotli";

const MAGIC = 0x00_6e_63_65;
const FORMAT_VERSION = 1;
const PREFIX_BYTES = 14;
const CODECS: readonly (PayloadCodec | null)[] = [null, "gzip", "brotli"];

/** True when `raw` starts with the binary entry magic (any version). */
export function isBinaryEntry(raw: Buffer | string): boolean {
  if (typeof raw === "string") return raw.charCodeAt(0) === 0;
  return raw.length >= 4 && raw.readUInt32BE(0) === MAGIC;
}

/**
 * Binary entry from payload bytes. With `compression`, payloads of at least
 * MIN_COMPRESS_BYTES are compressed; smaller ones are stored raw.
 */
export async function encodeBinaryEntry(
  payload: Buffer,
  meta: EntryMeta,
  compression?: PayloadCodec
): Promise<Buffer> {
  let codec: PayloadCodec | null = null;
  let body = payload;
  if (compression && payload.length >= MIN_COMPRESS_BYTES) {
    codec = compression;
    body = await compressBuffer(payload, compression);
  }
  return frameBinaryEntry(body, meta, codec);
}

/** Synchronous, uncompressed variant (memory fallback). */
export function encodeBinaryEntrySync(payload: Buffer, meta: EntryMeta): Buffer {
  return frameBinaryEntry(payload, meta, null);
}

function frameBinaryEntry(
  body: Buffer,
  meta: EntryMeta,
  codec: PayloadCodec | null
): Buffer {
  const header = Buffer.from(
    JSON.stringify({
      tags: meta.tags,
      stale: meta.stale,
      timestamp: meta.timestamp,
      expire: meta.expire,
      revalidate: meta.revalidate,
    })
  );
  const out = Buffer.allocUnsafe(PREFIX_BYTES + header.length + body.length);
  out.writeUInt32BE(MAGIC, 0);
  out.writeUInt8(FORMAT_VERSION, 4);
  out.writeUInt8(CODECS.indexOf(codec), 5);
  out.writeUInt32BE(header.length, 6);
  out.writeUInt32BE(body.length, 10);
  header.copy(out, PREFIX_BYTES);
  body.copy(out, PREFIX_BYTES + header.length);
  return out;
}

/**
 * Decode a binary entry. Returns null for anything that is not a complete,
 * well-formed version-1 entry (wrong magic, unknown version or codec, length
 * mismatch, bad header JSON, corrupt compressed payload).
 */
export async function decodeBinaryEntry(raw: Buffer): Promise<DecodedEntry | null> {
  if (raw.length < PREFIX_BYTES || !isBinaryEntry(raw)) return null;
  if (raw.readUInt8(4) !== FORMAT_VERSION) return null;
  const codecByte = raw.readUInt8(5);
  if (codecByte >= CODECS.length) return null;
  const codec = CODECS[codecByte] ?? null;
  const headerLen = raw.readUInt32BE(6);
  const bodyLen = raw.readUInt32BE(10);
  if (PREFIX_BYTES + headerLen + bodyLen !== raw.length) return null;

  const meta = parseMeta(
    raw.toString("utf8", PREFIX_BYTES, PREFIX_BYTES + headerLen)
  );
  if (!meta) return null;

  const body = raw.subarray(PREFIX_BYTES + headerLen);
  if (codec === null) return { ...meta, payload: body, backing: raw };
  try {
    return { ...meta, payload: await decompressBuffer(body, codec) };
  } catch {
    return null;
  }
}

function parseMeta(json: string): EntryMeta | null {
  try {
    const m = JSON.parse(json) as unknown;
    if (!m || typeof m !== "object" || !Array.isArray((m as EntryMeta).tags)) {
      return null;
    }
    const { tags, stale, timestamp, expire, revalidate } = m as EntryMeta;
    return { tags, stale, timestamp, expire, revalidate };
  } catch {
    return null;
  }
}

/**
 * Decode a stored value in either format. `raw` is a Buffer from a
 * binary-safe GET or a string from a plain GET. Returns null (cache miss)
 * for anything undecodable, including a binary entry read through a plain
 * GET: the client has already replaced its invalid UTF-8 bytes.
 */
export async function decodeStoredEntry(
  raw: Buffer | string
): Promise<DecodedEntry | null> {
  if (isBinaryEntry(raw)) {
    return typeof raw === "string" ? null : decodeBinaryEntry(raw);
  }
  let text: string | null;
  try {
    text = await decompressValue(
      typeof raw === "string" ? raw : raw.toString("utf8")
    );
  } catch {
    return null;
  }
  const env = text === null ? null : decodeEnvelope(text);
  if (!env) return null;
  const { value, ...meta } = env;
  return { ...meta, payload: Buffer.from(value, "base64") };
}
