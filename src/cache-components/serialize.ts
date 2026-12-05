/**
 * ReadableStream <-> base64 conversion for the cacheHandlers value field.
 *
 * Per the Next 16 spec (docs/next16-spec.md §2.2):
 *   value: ReadableStream<Uint8Array>
 *
 * Redis stores strings, so we materialize the stream into a Buffer, encode as
 * base64, persist as part of a JSON envelope, then reconstruct a single-chunk
 * ReadableStream on read.
 *
 * Spec-mandated behavior on partial writes:
 *   "the stream may error partway through rendering. Your handler should
 *    decide whether to keep partial entries or discard them. Discarding is
 *    safer."
 * → readStreamFully throws on stream errors. The caller must catch and skip
 *   the SET operation when this throws.
 */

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

/** Wraps a Buffer in one chunk. The caller gives up the Buffer and all aliases. */
export function bufferToStream(buf: Buffer): ReadableStream<Uint8Array> {
  // Copy slices to avoid exposing bytes elsewhere in the allocation, including Node's pool.
  const chunk =
    buf.byteOffset === 0 && buf.byteLength === buf.buffer.byteLength
      ? new Uint8Array(buf.buffer, 0, buf.byteLength)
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
