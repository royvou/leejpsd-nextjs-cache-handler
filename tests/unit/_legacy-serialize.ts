/**
 * The ISR serializer and reader as released in 1.1.2 (JSON.stringify replacer,
 * JSON.parse reviver). Oracle for the wire-format tests in serialize.test.ts
 * and the "old" side of scripts/bench-serialize.mjs. Not shipped.
 */

function legacyReplacer(this: Record<string, unknown>, key: string, value: unknown): unknown {
  const raw = this[key];
  if (Buffer.isBuffer(raw)) {
    return { __type: "Buffer", data: raw.toString("base64") };
  }
  if (value instanceof Map) {
    return { __type: "Map", entries: Array.from(value.entries()) as Array<[unknown, unknown]> };
  }
  return value;
}

function legacyReviver(_key: string, value: unknown): unknown {
  if (
    typeof value === "object" &&
    value !== null &&
    (value as { type?: unknown }).type === "Buffer" &&
    Array.isArray((value as { data?: unknown }).data)
  ) {
    return Buffer.from((value as { data: number[] }).data);
  }
  if (
    !(
      typeof value === "object" &&
      value !== null &&
      "__type" in value &&
      typeof (value as { __type: unknown }).__type === "string"
    )
  ) {
    return value;
  }
  const env = value as { __type: string; data?: string; entries?: Array<[unknown, unknown]> };
  if (env.__type === "Buffer") return Buffer.from(env.data as string, "base64");
  if (env.__type === "Map") return new Map(env.entries);
  return value;
}

export function legacySerializeCacheRecord(record: unknown): string {
  return JSON.stringify(record, legacyReplacer);
}

export function legacyDeserializeCacheRecord<T = unknown>(serialized: string): T | null {
  try {
    return JSON.parse(serialized, legacyReviver) as T;
  } catch {
    return null;
  }
}
