/** Storage-owned R2 subset over the raw ObjectBucket/1.0.0 Binding.
 * Mount only on a new empty bucket: body and metadata share one CAS revision.
 * Logical deletion retains a CAS-fenced finalized placeholder until reuse.
 */
import {
  MAX_STORED_OBJECT_BYTES,
  RequestBodyTooLargeError,
  streamLengths,
} from "./http-body.ts";
import type { R2Bucket, R2Object, R2PutOptions } from "./types.ts";

export interface ObjectBucketBinding {
  get(
    key: string,
    options?: { ifMatch?: string; range?: { offset: number; length: number } },
  ): Promise<{
    body: ReadableStream<Uint8Array>;
    etag: string;
    size: number;
  } | null>;
  put(
    key: string,
    body: ReadableStream<Uint8Array>,
    options: {
      contentLength: number;
      ifMatch?: string;
      ifNoneMatch?: "*";
    },
  ): Promise<{ etag: string; size: number }>;
  list(options?: {
    prefix?: string;
    cursor?: string;
    limit?: number;
  }): Promise<{
    objects: {
      key: string;
      etag: string;
      size: number;
      uploadedAtMillis?: number;
    }[];
    truncated: boolean;
    cursor?: string;
  }>;
}

const MAGIC = new TextEncoder().encode("takos-storage.object-envelope.v2\n");
const MAX_HEADER = 16 * 1024;
const PREFIX = MAGIC.length + 4;
// Bound physical work even if each page consists entirely of retired keys.
const MAX_SCANNED_PER_PAGE = 128;
type LiveMetadata = {
  v: 2;
  kind: "live";
  nonce: string;
  uploadedAtMillis: number;
  contentType?: string;
  customMetadata?: Record<string, string>;
};
type FinalizedMetadata = { v: 2; kind: "finalized"; nonce: string };
type Metadata = LiveMetadata | FinalizedMetadata;

export class ObjectBucketFormatError extends Error {
  constructor() {
    super("object is not a Storage ObjectBucket envelope");
    this.name = "ObjectBucketFormatError";
  }
}

async function httpEtag(etag: string): Promise<string> {
  if (!etag) throw new ObjectBucketFormatError();
  const digest = new Uint8Array(
    await crypto.subtle.digest("SHA-256", new TextEncoder().encode(etag)),
  );
  return `"ob1-${Array.from(digest, (byte) => byte.toString(16).padStart(2, "0")).join("")}"`;
}

function validateMetadata(value: unknown): Metadata {
  if (!value || typeof value !== "object" || Array.isArray(value))
    throw new ObjectBucketFormatError();
  const input = value as Record<string, unknown>;
  if (
    input.v !== 2 ||
    typeof input.nonce !== "string" ||
    !/^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/iu.test(
      input.nonce,
    ) ||
    (input.kind !== "live" && input.kind !== "finalized")
  ) {
    throw new ObjectBucketFormatError();
  }
  if (input.kind === "finalized") {
    if (Object.keys(input).some((key) => !["v", "kind", "nonce"].includes(key)))
      throw new ObjectBucketFormatError();
    return { v: 2, kind: "finalized", nonce: input.nonce };
  }
  if (
    typeof input.uploadedAtMillis !== "number" ||
    !Number.isSafeInteger(input.uploadedAtMillis) ||
    input.uploadedAtMillis < 0 ||
    Object.keys(input).some(
      (key) =>
        ![
          "v",
          "kind",
          "nonce",
          "uploadedAtMillis",
          "contentType",
          "customMetadata",
        ].includes(key),
    )
  )
    throw new ObjectBucketFormatError();
  const contentType = input.contentType;
  const custom = input.customMetadata;
  if (
    (contentType !== undefined &&
      (typeof contentType !== "string" ||
        !contentType.length ||
        contentType.length > 256)) ||
    (custom !== undefined &&
      (!custom ||
        typeof custom !== "object" ||
        Array.isArray(custom) ||
        Object.entries(custom).some(
          ([key, item]) =>
            !key.length ||
            key.length > 256 ||
            typeof item !== "string" ||
            item.length > 4096,
        )))
  )
    throw new ObjectBucketFormatError();
  return {
    v: 2,
    kind: "live",
    nonce: input.nonce,
    uploadedAtMillis: input.uploadedAtMillis,
    ...(contentType === undefined
      ? {}
      : { contentType: contentType as string }),
    ...(custom === undefined
      ? {}
      : { customMetadata: custom as Record<string, string> }),
  };
}

function envelope(metadata: Metadata): Uint8Array {
  const json = new TextEncoder().encode(JSON.stringify(metadata));
  if (json.length > MAX_HEADER)
    throw new TypeError("Storage metadata exceeds envelope limit");
  const result = new Uint8Array(PREFIX + json.length);
  result.set(MAGIC);
  new DataView(result.buffer).setUint32(MAGIC.length, json.length, false);
  result.set(json, PREFIX);
  return result;
}

function encodeMetadata(options?: R2PutOptions): Uint8Array {
  let metadata: LiveMetadata;
  try {
    metadata = validateMetadata({
      v: 2,
      kind: "live",
      nonce: crypto.randomUUID(),
      uploadedAtMillis: Date.now(),
      ...(options?.httpMetadata?.contentType === undefined
        ? {}
        : { contentType: options.httpMetadata.contentType }),
      ...(options?.customMetadata === undefined
        ? {}
        : { customMetadata: options.customMetadata }),
    }) as LiveMetadata;
  } catch {
    throw new TypeError("invalid Storage object metadata");
  }
  return envelope(metadata);
}

function finalizedEnvelope(): Uint8Array {
  return envelope({ v: 2, kind: "finalized", nonce: crypto.randomUUID() });
}

function byteStream(bytes: Uint8Array): ReadableStream<Uint8Array> {
  return new ReadableStream<Uint8Array>({
    start(controller) {
      if (bytes.length) controller.enqueue(bytes);
      controller.close();
    },
  });
}

async function sizedInput(
  input: ArrayBuffer | ReadableStream<unknown> | string,
): Promise<{ stream: ReadableStream<Uint8Array>; size: number }> {
  if (!(input instanceof ReadableStream)) {
    const bytes =
      typeof input === "string"
        ? new TextEncoder().encode(input)
        : new Uint8Array(input);
    return { stream: byteStream(bytes), size: bytes.byteLength };
  }
  const known = streamLengths.get(input);
  if (known !== undefined)
    return { stream: input as ReadableStream<Uint8Array>, size: known };

  // A chunked request must reach EOF before the Host can accept it. Repack
  // tiny chunks into pages and replay them without a second full-size copy.
  const pages: Uint8Array[] = [];
  const pageSize = 64 * 1024;
  let size = 0;
  const reader = input.getReader();
  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) break;
      if (!(value instanceof Uint8Array)) throw new TypeError("invalid chunk");
      if (size + value.length > MAX_STORED_OBJECT_BYTES)
        throw new RequestBodyTooLargeError();
      for (let start = 0; start < value.length;) {
        const offset = size % pageSize;
        if (!offset) pages.push(new Uint8Array(pageSize));
        const count = Math.min(pageSize - offset, value.length - start);
        pages[pages.length - 1].set(
          value.subarray(start, start + count),
          offset,
        );
        start += count;
        size += count;
      }
    }
  } catch (error) {
    await reader.cancel().catch(() => undefined);
    throw error;
  } finally {
    reader.releaseLock();
  }
  let index = 0;
  return {
    size,
    stream: new ReadableStream<Uint8Array>({
      pull(controller) {
        if (index >= pages.length) return controller.close();
        const remaining = size - index * pageSize;
        controller.enqueue(pages[index++].subarray(0, remaining));
      },
    }),
  };
}

function prepend(
  header: Uint8Array,
  input: ReadableStream<Uint8Array>,
  remaining: number,
): ReadableStream<Uint8Array> {
  const reader = input.getReader();
  let first = true;
  return new ReadableStream<Uint8Array>(
    {
      async pull(controller) {
        if (first) {
          first = false;
          controller.enqueue(header);
          return;
        }
        const { done, value } = await reader.read();
        if (done) {
          if (remaining !== 0) throw new ObjectBucketFormatError();
          controller.close();
          return;
        }
        remaining -= value.byteLength;
        if (remaining < 0) {
          await reader.cancel().catch(() => undefined);
          throw new ObjectBucketFormatError();
        }
        controller.enqueue(value);
      },
      cancel(reason) {
        return reader.cancel(reason);
      },
    },
    { highWaterMark: 0 },
  );
}

async function decode(
  input: ReadableStream<Uint8Array>,
  physicalSize: number,
): Promise<{
  metadata: Metadata;
  size: number;
  body: ReadableStream<Uint8Array>;
}> {
  const reader = input.getReader();
  let buffered = new Uint8Array(PREFIX);
  let received = 0;
  let carry: Uint8Array = new Uint8Array(0);
  try {
    if (!Number.isSafeInteger(physicalSize) || physicalSize < PREFIX)
      throw new ObjectBucketFormatError();
    // Allocate the header once its checked length is known. A stream that
    // splits every byte into a separate chunk must still take linear work.
    while (received < buffered.length) {
      if (!carry.length) {
        const { done, value } = await reader.read();
        if (done || !(value instanceof Uint8Array))
          throw new ObjectBucketFormatError();
        carry = value;
      }
      const take = Math.min(buffered.length - received, carry.length);
      buffered.set(carry.subarray(0, take), received);
      received += take;
      carry = carry.subarray(take);
      if (received === PREFIX && buffered.length === PREFIX) {
        if (MAGIC.some((byte, index) => buffered[index] !== byte))
          throw new ObjectBucketFormatError();
        const length = new DataView(buffered.buffer).getUint32(
          MAGIC.length,
          false,
        );
        if (!length || length > MAX_HEADER || PREFIX + length > physicalSize)
          throw new ObjectBucketFormatError();
        buffered = new Uint8Array(PREFIX + length);
      }
    }
    const needed = buffered.length;
    let metadata: Metadata;
    try {
      metadata = validateMetadata(
        JSON.parse(
          new TextDecoder("utf-8", { fatal: true }).decode(
            buffered.subarray(PREFIX),
          ),
        ),
      );
    } catch {
      throw new ObjectBucketFormatError();
    }
    if (metadata.kind === "finalized" && physicalSize !== needed)
      throw new ObjectBucketFormatError();
    const first = carry;
    let pending = first.length > 0;
    return {
      metadata,
      size: physicalSize - needed,
      body: new ReadableStream<Uint8Array>(
        {
          async pull(controller) {
            if (pending) {
              pending = false;
              controller.enqueue(first);
              return;
            }
            const { done, value } = await reader.read();
            if (done) controller.close();
            else controller.enqueue(value);
          },
          cancel(reason) {
            return reader.cancel(reason);
          },
        },
        { highWaterMark: 0 },
      ),
    };
  } catch (error) {
    await reader.cancel().catch(() => undefined);
    throw error;
  }
}

async function r2Object(
  key: string,
  etag: string,
  metadata: LiveMetadata,
  size: number,
): Promise<R2Object> {
  return {
    key,
    size,
    uploaded: new Date(metadata.uploadedAtMillis),
    httpEtag: await httpEtag(etag),
    httpMetadata: {
      contentType: metadata.contentType ?? "application/octet-stream",
    },
    customMetadata: metadata.customMetadata ?? {},
  };
}

function condition(options?: R2PutOptions): {
  ifMatch?: string;
  ifNoneMatch?: "*";
} {
  const onlyIf = options?.onlyIf;
  if (!onlyIf)
    throw new TypeError("Storage ObjectBucket writes require a condition");
  const match =
    onlyIf instanceof Headers
      ? (onlyIf.get("if-match") ?? undefined)
      : onlyIf.etagMatches;
  const none =
    onlyIf instanceof Headers
      ? (onlyIf.get("if-none-match") ?? undefined)
      : onlyIf.etagDoesNotMatch;
  if (match && none) throw new TypeError("conflicting object conditions");
  if (match) {
    return { ifMatch: match };
  }
  if (none === "*") return { ifNoneMatch: "*" };
  if (none) throw new TypeError("unsupported object condition");
  throw new TypeError("Storage ObjectBucket writes require a condition");
}

function isPrecondition(error: unknown): boolean {
  return error instanceof Error && error.name === "precondition_failed";
}

export function createObjectBucketAdapter(
  binding: ObjectBucketBinding,
): R2Bucket {
  // The adapter lives for one request. Only the exact receipt returned by
  // that request's marker write can authorize its subsequent finalization.
  const markers = new Map<string, string>();
  async function read(
    key: string,
    options: { body?: boolean; ifMatch?: string } = {},
  ) {
    const raw = options.body
      ? await binding.get(key)
      : await binding.get(key, {
          range: { offset: 0, length: PREFIX + MAX_HEADER },
          ...(options.ifMatch === undefined
            ? {}
            : { ifMatch: options.ifMatch }),
        });
    if (!raw) return null;
    return { raw, decoded: await decode(raw.body, raw.size) };
  }
  return {
    acceptsUnknownLength: true,
    async head(key) {
      const item = await read(key);
      if (!item) return null;
      await item.decoded.body.cancel();
      if (item.decoded.metadata.kind === "finalized") return null;
      return r2Object(
        key,
        item.raw.etag,
        item.decoded.metadata,
        item.decoded.size,
      );
    },
    async get(key) {
      const item = await read(key, { body: true });
      if (!item) return null;
      const { body, metadata, size } = item.decoded;
      if (metadata.kind === "finalized") {
        await body.cancel();
        return null;
      }
      streamLengths.set(body, size);
      return {
        ...(await r2Object(key, item.raw.etag, metadata, size)),
        body,
        arrayBuffer: () => new Response(body).arrayBuffer(),
      };
    },
    async put(key, value, options) {
      const header = encodeMetadata(options);
      const requested = condition(options);
      let onlyIf: { ifMatch?: string; ifNoneMatch?: "*" } = requested;
      if (requested.ifMatch) {
        // Resolve the public validator against this exact Storage envelope,
        // then let the Host enforce the raw validator atomically at commit.
        const current = await read(key);
        if (!current) return null;
        await current.decoded.body.cancel();
        if (current.decoded.metadata.kind === "finalized") return null;
        if ((await httpEtag(current.raw.etag)) !== requested.ifMatch)
          return null;
        onlyIf = { ifMatch: current.raw.etag };
      } else if (requested.ifNoneMatch) {
        const current = await read(key);
        if (current) {
          await current.decoded.body.cancel();
          if (current.decoded.metadata.kind !== "finalized") return null;
          // The placeholder is logically absent, but its physical key must
          // be replaced under CAS rather than bypassed with an overwrite.
          onlyIf = { ifMatch: current.raw.etag };
        }
      }
      try {
        // A Worker RPC may transfer and detach every enqueued buffer.
        // Complete all header reads before passing the stream to the Host.
        const metadata = validateMetadata(
          JSON.parse(new TextDecoder().decode(header.slice(PREFIX))),
        );
        if (metadata.kind !== "live") throw new ObjectBucketFormatError();
        const { stream, size } = await sizedInput(value);
        const contentLength = header.byteLength + size;
        const payload = prepend(header, stream, size);
        const result = await binding
          .put(key, payload, { ...onlyIf, contentLength })
          .finally(async () => {
            if (!payload.locked) await payload.cancel().catch(() => undefined);
          });
        if (result.size !== contentLength) throw new ObjectBucketFormatError();
        if (metadata.customMetadata?.["takos-storage-deleting"] === "1") {
          markers.set(key, result.etag);
        } else {
          markers.delete(key);
        }
        return r2Object(key, result.etag, metadata, size);
      } catch (error) {
        if (isPrecondition(error)) return null;
        throw error;
      }
    },
    async delete(keys) {
      const selected = typeof keys === "string" ? [keys] : keys;
      for (const key of selected) {
        const marker = markers.get(key);
        if (!marker) throw new ObjectBucketFormatError();
        markers.delete(key);
        // Never rediscover the current marker by key. A delayed request
        // must also leave a newer pending deletion for its own caller.
        try {
          const finalized = finalizedEnvelope();
          const contentLength = finalized.byteLength;
          const receipt = await binding.put(key, byteStream(finalized), {
            contentLength,
            ifMatch: marker,
          });
          if (receipt.size !== contentLength)
            throw new ObjectBucketFormatError();
        } catch (error) {
          if (isPrecondition(error))
            throw new Error("Storage deletion finalization conflict", {
              cause: error,
            });
          throw error;
        }
      }
    },
    async list(options = {}) {
      const limit = options.limit ?? 1000;
      const objects: R2Object[] = [];
      let budget = MAX_SCANNED_PER_PAGE;
      let cursor = options.cursor;
      const cursors = new Set<string>();
      while (true) {
        const page = await binding.list({
          ...(options.prefix === undefined ? {} : { prefix: options.prefix }),
          ...(cursor === undefined ? {} : { cursor }),
          limit: Math.min(limit - objects.length, budget),
        });
        budget -= Math.max(1, page.objects.length);
        for (const listed of page.objects) {
          let item;
          try {
            item = await read(listed.key, { ifMatch: listed.etag });
          } catch (error) {
            if (isPrecondition(error))
              throw new Error("object changed during Storage listing", {
                cause: error,
              });
            throw error;
          }
          if (!item || item.raw.etag !== listed.etag) {
            if (item) await item.decoded.body.cancel();
            throw new Error("object changed during Storage listing");
          }
          await item.decoded.body.cancel();
          if (item.decoded.metadata.kind === "finalized") continue;
          objects.push(
            await r2Object(
              listed.key,
              listed.etag,
              item.decoded.metadata,
              item.decoded.size,
            ),
          );
        }
        if (!page.truncated) return { objects, truncated: false };
        if (
          !page.cursor ||
          page.cursor === cursor ||
          cursors.has(page.cursor)
        ) {
          throw new Error("invalid Storage listing cursor");
        }
        if (objects.length >= limit || budget <= 0)
          return { objects, truncated: true, cursor: page.cursor };
        cursors.add(page.cursor);
        cursor = page.cursor;
      }
    },
  };
}
