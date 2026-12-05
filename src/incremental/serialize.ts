/**
 * JSON serialization with Buffer / Map support for ISR cache records.
 *
 * Next.js's IncrementalCacheValue can contain Buffer (rendered HTML body) and
 * Map instances (RSC payload metadata). Plain JSON.stringify destroys both.
 *
 * The `__type` discriminator approach is borrowed from the reference handler
 * in next-redis-cache-demo. The decoder also accepts the legacy
 * `{ type: "Buffer", data: number[] }` shape that Node.js's default
 * Buffer.toJSON produces.
 *
 * Wire format (unchanged since 0.4.1):
 *   Buffer → {"__type":"Buffer","data":"<base64>"}
 *   Map    → {"__type":"Map","entries":[[key, value], ...]}
 */

interface BufferEnvelope {
  __type: "Buffer";
  data: string;
}
interface MapEnvelope {
  __type: "Map";
  entries: Array<[unknown, unknown]>;
}
type Envelope = BufferEnvelope | MapEnvelope;

const hasOwn = Object.prototype.hasOwnProperty;

function isEnvelope(value: unknown): value is Envelope {
  return (
    typeof value === "object" &&
    value !== null &&
    "__type" in value &&
    typeof (value as { __type: unknown }).__type === "string"
  );
}

interface LegacyBufferShape {
  type: "Buffer";
  data: number[];
}

function isLegacyBufferShape(value: unknown): value is LegacyBufferShape {
  return (
    typeof value === "object" &&
    value !== null &&
    (value as { type?: unknown }).type === "Buffer" &&
    Array.isArray((value as { data?: unknown }).data)
  );
}

// Encode Buffers and Maps before JSON.stringify runs, so Buffer.toJSON never
// expands a Buffer into one number per byte. This walk replaces the traversal
// JSON.stringify used to do for the replacer, in the same order.
// Never mutate the input: Next keeps using the cached value after set(). A
// container is shallow-copied only when one of its children changed.
// Cycles fail with a RangeError, which both callers handle as a failed write.
// Tracking ancestors cost ~25% time and ~2x heap on object-heavy records.
function encodeValue(value: unknown, key: string, hooked = false): unknown {
  if (typeof value !== "object" || value === null) return value;
  if (Buffer.isBuffer(value)) {
    const env: BufferEnvelope = { __type: "Buffer", data: value.toString("base64") };
    return env;
  }
  const toJSON = (value as { toJSON?: unknown }).toJSON;
  if (!hooked && typeof toJSON === "function") {
    // JSON.stringify calls toJSON once, with the property key, and encodes the
    // result without calling the result's own toJSON.
    return withoutToJSON(encodeValue(toJSON.call(value, key), key, true));
  }
  if (value instanceof Map) {
    const entries: Array<[unknown, unknown]> = [];
    for (const [k, v] of value.entries()) {
      entries.push([encodeValue(k, "0"), encodeValue(v, "1")]);
    }
    const env: MapEnvelope = { __type: "Map", entries };
    return env;
  }
  if (Array.isArray(value)) {
    let out: unknown[] | undefined;
    for (let i = 0; i < value.length; i++) {
      const item: unknown = value[i];
      const enc = encodeValue(item, String(i));
      if (!Object.is(enc, item)) {
        out ??= value.slice();
        out[i] = enc;
      }
    }
    return out ?? value;
  }
  const obj = value as Record<string, unknown>;
  let out: Record<string, unknown> | undefined;
  for (const k in obj) {
    if (!hasOwn.call(obj, k)) continue;
    const item = obj[k];
    const enc = encodeValue(item, k);
    if (!Object.is(enc, item)) {
      // Spread keeps key order and copies "__proto__" as an own property,
      // so the assignment below can't hit the prototype setter. The copy
      // is a plain object, which keeps JSON.stringify on V8's fast path.
      out ??= { ...obj };
      out[k] = enc;
    }
  }
  return out ?? value;
}

// The final JSON.stringify must not call a hook again on what a hook returned
// (e.g. `toJSON() { return this; }`). Functions are never written, so dropping
// toJSON leaves the output unchanged. Arrays only write their indices.
function withoutToJSON(value: unknown): unknown {
  if (typeof (value as { toJSON?: unknown } | null)?.toJSON !== "function") return value;
  if (Array.isArray(value)) return value.slice();
  const { toJSON: _hook, ...rest } = value as Record<string, unknown>;
  return rest;
}

function reviveNode(value: object): unknown {
  if (isLegacyBufferShape(value)) {
    return Buffer.from(value.data);
  }
  if (!isEnvelope(value)) return value;
  if (value.__type === "Buffer") {
    return Buffer.from((value as BufferEnvelope).data, "base64");
  }
  if (value.__type === "Map") {
    return new Map((value as MapEnvelope).entries);
  }
  return value;
}

// Revive children before their parent, in place, to avoid JSON.parse's
// per-key reviver callbacks.
function reviveTree(value: unknown): unknown {
  if (typeof value !== "object" || value === null) return value;
  if (Array.isArray(value)) {
    for (let i = 0; i < value.length; i++) {
      const item: unknown = value[i];
      if (typeof item === "object" && item !== null) {
        const revived = reviveTree(item);
        if (revived !== item) value[i] = revived;
      }
    }
    return value;
  }
  const obj = value as Record<string, unknown>;
  for (const key in obj) {
    if (!hasOwn.call(obj, key)) continue;
    const item = obj[key];
    if (typeof item === "object" && item !== null) {
      const revived = reviveTree(item);
      // JSON.parse created an own data property, including for "__proto__".
      if (revived !== item) obj[key] = revived;
    }
  }
  return reviveNode(obj);
}

// Most of the gain is V8's fast JSON.stringify path, which needs every object
// to be ordinary (no null prototype); otherwise output is the same, speed ~old.
export function serializeCacheRecord(record: unknown): string {
  return JSON.stringify(encodeValue(record, ""));
}

export function deserializeCacheRecord<T = unknown>(serialized: string): T | null {
  try {
    return reviveTree(JSON.parse(serialized)) as T;
  } catch {
    return null;
  }
}
