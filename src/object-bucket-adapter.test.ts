import { describe, expect, test } from "bun:test";
import { createHash } from "node:crypto";
import worker, { createObjectBucketWorker } from "./worker-object-bucket.ts";
import {
  createObjectBucketAdapter,
  ObjectBucketFormatError,
  type ObjectBucketBinding,
} from "./object-bucket-adapter.ts";

function failure(name: string): Error {
  const error = new Error(name);
  error.name = name;
  return error;
}

class StrictBucket implements ObjectBucketBinding {
  data = new Map<
    string,
    { bytes: Uint8Array; etag: string; uploaded: number }
  >();
  writes = 0;
  rawDeletes = 0;
  pageSize = 1000;
  failFinalize = false;
  beforePut?: (
    key: string,
    bytes: Uint8Array,
    options?: { ifMatch?: string; ifNoneMatch?: "*" },
  ) => Promise<void>;
  beforeGet?: (key: string, expected?: string) => Promise<void>;

  readBytes = 0;
  async get(
    key: string,
    options?: { ifMatch?: string; range?: { offset: number; length: number } },
  ) {
    expect(
      Object.keys(options ?? {}).every(
        (key) => key === "range" || key === "ifMatch",
      ),
    ).toBe(true);
    if (options?.range) expect(options.range.offset).toBe(0);
    await this.beforeGet?.(key, options?.ifMatch);
    const object = this.data.get(key);
    if (!object) {
      if (options?.ifMatch) throw failure("precondition_failed");
      return null;
    }
    if (options?.ifMatch && options.ifMatch !== object.etag)
      throw failure("precondition_failed");
    const bytes = object.bytes.slice(0, options?.range?.length);
    this.readBytes += bytes.length;
    return {
      etag: object.etag,
      size: object.bytes.length,
      body: new ReadableStream<Uint8Array>({
        start(controller) {
          // Small pieces force the adapter to parse a split header.
          for (let offset = 0; offset < bytes.length; offset += 7)
            controller.enqueue(bytes.slice(offset, offset + 7));
          controller.close();
        },
      }),
    };
  }

  async put(
    key: string,
    body: ReadableStream<Uint8Array>,
    options: { contentLength: number; ifMatch?: string; ifNoneMatch?: "*" },
  ) {
    expect(Object.keys(options ?? {}).sort()).toEqual(
      options?.ifMatch
        ? ["contentLength", "ifMatch"]
        : ["contentLength", "ifNoneMatch"],
    );
    // Reproduce workerd RPC ownership transfer, including the envelope
    // header and the deletion marker, before the receipt reaches Storage.
    const transferred = body.pipeThrough(
      new TransformStream<Uint8Array, Uint8Array>({
        transform(chunk, controller) {
          controller.enqueue(
            structuredClone(chunk, { transfer: [chunk.buffer] }),
          );
        },
      }),
    );
    const bytes = new Uint8Array(await new Response(transferred).arrayBuffer());
    expect(options.contentLength).toBe(bytes.byteLength);
    await this.beforePut?.(key, bytes, options);
    if (this.failFinalize && isFinalized(bytes))
      throw failure("backend_unavailable");
    const prior = this.data.get(key);
    if (
      (options?.ifMatch && options.ifMatch !== prior?.etag) ||
      (options?.ifNoneMatch === "*" && prior)
    )
      throw failure("precondition_failed");
    const etag = createHash("sha256").update(bytes).digest("hex");
    this.data.set(key, { bytes, etag, uploaded: Date.now() });
    this.writes++;
    return { etag, size: bytes.length };
  }

  async delete(key: string) {
    this.rawDeletes++;
    throw new Error(`raw delete is forbidden: ${key}`);
  }

  async list(options?: { prefix?: string; cursor?: string; limit?: number }) {
    expect(
      Object.keys(options ?? {}).every((key) =>
        ["prefix", "cursor", "limit"].includes(key),
      ),
    ).toBe(true);
    const keys = [...this.data.keys()]
      .sort()
      .filter(
        (key) =>
          key.startsWith(options?.prefix ?? "") &&
          (!options?.cursor || key > options.cursor),
      );
    const page = keys.slice(0, Math.min(options?.limit ?? 100, this.pageSize));
    return {
      objects: page.map((key) => {
        const item = this.data.get(key)!;
        return {
          key,
          etag: item.etag,
          size: item.bytes.length,
          uploadedAtMillis: item.uploaded,
        };
      }),
      truncated: keys.length > page.length,
      ...(keys.length > page.length ? { cursor: page.at(-1) } : {}),
    };
  }
}

function isFinalized(bytes: Uint8Array): boolean {
  return new TextDecoder()
    .decode(bytes.subarray(0, 256))
    .includes('"kind":"finalized"');
}

function call(
  bucket: StrictBucket,
  method: string,
  path: string,
  body?: string,
  headers: Record<string, string> = {},
) {
  return worker.fetch(
    new Request("https://storage.fixture" + path, {
      method,
      ...(body === undefined ? {} : { body }),
      headers,
    }),
    { BUCKET: bucket, ALLOW_UNAUTHENTICATED_DRIVE: "1" },
  );
}

async function list(bucket: StrictBucket, suffix = "") {
  const response = await call(bucket, "GET", "/api/drive/list" + suffix);
  expect(response.status).toBe(200);
  return response.json() as Promise<{
    files: { path: string; size: number; etag: string; uploaded: string }[];
    pending_deletions?: { path: string; cleanup_revision: string }[];
    truncated: boolean;
    cursor?: string;
  }>;
}

describe("fresh ObjectBucket Storage Worker", () => {
  test("Drive sends physical lengths for empty folders and UTF-8 uploads", async () => {
    const bucket = new StrictBucket();
    const headers = { "if-none-match": "*" };
    const root = "/api/drive/file/";
    const folder = await call(bucket, "PUT", root + "docs%2F", "", headers);
    expect(folder.status).toBe(201);
    const file = await call(bucket, "PUT", root + "docs%2Fa", "猫", {
      ...headers,
      "content-length": "3",
    });
    expect(file.status).toBe(201);
    expect((await list(bucket)).files).toMatchObject([
      { path: "docs/", size: 0 },
      { path: "docs/a", size: 3 },
    ]);
  });

  test("unknown-length input spans pages and stops on overflow", async () => {
    const bucket = new StrictBucket();
    const adapter = createObjectBucketAdapter(bucket);
    const options = { onlyIf: { etagDoesNotMatch: "*" } };
    const bytes = new Uint8Array(65537).fill(42);
    const stream = new ReadableStream({
      start(controller) {
        controller.enqueue(bytes.subarray(0, 1));
        controller.enqueue(bytes.subarray(1));
        controller.close();
      },
    });
    await adapter.put("drive/pages", stream, options);
    const read = await adapter.get("drive/pages");
    expect(new Uint8Array(await read!.arrayBuffer())).toEqual(bytes);
    let cancelled = false;
    const oversized = new ReadableStream({
      pull(controller) {
        controller.enqueue(bytes);
      },
      cancel() {
        cancelled = true;
      },
    });
    await expect(
      adapter.put("drive/overflow", oversized, options),
    ).rejects.toThrow("request body exceeds");
    expect(cancelled).toBe(true);
    expect(bucket.writes).toBe(1);
  });

  test("real Drive create, read, list, opaque CAS update and delete", async () => {
    const bucket = new StrictBucket();
    const path = "/api/drive/file/hello.txt";
    const created = await call(bucket, "PUT", path, "first", {
      "content-type": "text/plain",
      "if-none-match": "*",
    });
    expect(created.status).toBe(201);
    expect(bucket.writes).toBe(1);
    expect(bucket.data.get("drive/hello.txt")!.bytes.length).toBeGreaterThan(5);
    const current = (await list(bucket)).files[0]!;
    expect(current).toMatchObject({ path: "hello.txt", size: 5 });
    expect(current.etag).toMatch(/^"ob1-[0-9a-f]{64}"$/u);
    expect(await (await call(bucket, "GET", path)).text()).toBe("first");
    const head = await call(bucket, "HEAD", path);
    expect(head.status).toBe(200);
    expect(head.headers.get("etag")).toBe(current.etag);
    expect(
      (
        await call(bucket, "PUT", path, "stale", {
          "if-match": '"ob1-' + "0".repeat(64) + '"',
          "content-type": "text/plain",
        })
      ).status,
    ).toBe(412);
    const updated = await call(bucket, "PUT", path, "second", {
      "if-match": current.etag,
      "content-type": "text/plain",
    });
    expect(updated.status).toBe(201);
    const next = (await list(bucket)).files[0]!;
    expect(next.size).toBe(6);
    expect(next.etag).not.toBe(current.etag);
    expect(
      (
        await call(bucket, "DELETE", path, undefined, {
          "if-match": current.etag,
        })
      ).status,
    ).toBe(412);
    expect(
      (
        await call(bucket, "DELETE", path, undefined, {
          "if-match": next.etag,
        })
      ).status,
    ).toBe(200);
    expect(bucket.writes).toBe(4); // create, update, CAS tombstone, finalized placeholder
    expect(bucket.rawDeletes).toBe(0);
    expect(bucket.data.has("drive/hello.txt")).toBe(true);
    expect((await list(bucket)).files).toEqual([]);
  });

  test("failed finalization exposes pending recovery without envelope bytes", async () => {
    const bucket = new StrictBucket();
    const path = "/api/drive/file/pending";
    expect(
      (await call(bucket, "PUT", path, "data", { "if-none-match": "*" }))
        .status,
    ).toBe(201);
    const original = (await list(bucket)).files[0]!;
    bucket.failFinalize = true;
    await expect(
      call(bucket, "DELETE", path, undefined, {
        "if-match": original.etag,
      }),
    ).rejects.toThrow();
    const listing = await list(bucket);
    expect(listing.files).toEqual([]);
    const pending = listing.pending_deletions![0]!;
    expect(pending.path).toBe("pending");
    expect(pending.cleanup_revision).toMatch(/^[0-9a-f]{64}$/u);
    expect(JSON.stringify(listing)).not.toContain("object-envelope");
    expect((await call(bucket, "GET", path)).status).toBe(404);
    bucket.failFinalize = false;
    const cleaned = await call(
      bucket,
      "POST",
      "/api/drive/cleanup",
      JSON.stringify(pending),
    );
    expect(cleaned.status).toBe(200);
    expect(bucket.data.has("drive/pending")).toBe(true);
    expect(isFinalized(bucket.data.get("drive/pending")!.bytes)).toBe(true);
    expect((await list(bucket)).files).toEqual([]);
  });

  test("folder move retains Content-Type and an incomplete copy for recovery", async () => {
    const bucket = new StrictBucket();
    const path = "/api/drive/file/source%2Fone.txt";
    expect(
      (
        await call(bucket, "PUT", path, "content", {
          "if-none-match": "*",
          "content-type": "text/plain",
        })
      ).status,
    ).toBe(201);
    const entries = (await list(bucket)).files.map((item) => ({
      path: item.path,
      etag: item.etag,
    }));
    bucket.failFinalize = true;
    const result = await call(
      bucket,
      "POST",
      "/api/drive/folder",
      JSON.stringify({
        operation: "rename",
        source_path: "source/",
        destination_path: "target/",
        entries,
      }),
    );
    expect(result.status).toBe(409);
    expect(await result.json()).toMatchObject({
      error: "folder_operation_incomplete",
    });
    bucket.failFinalize = false;
    const copied = await call(
      bucket,
      "GET",
      "/api/drive/file/target%2Fone.txt",
    );
    expect(copied.status).toBe(200);
    expect(await copied.text()).toBe("content");
    expect(copied.headers.get("x-takos-storage-content-type")).toBe(
      "text/plain",
    );
    expect((await list(bucket)).pending_deletions?.[0]?.path).toBe(
      "source/one.txt",
    );
  });

  test("cursor pages retain tombstones and skip finalized placeholders", async () => {
    const bucket = new StrictBucket();
    bucket.pageSize = 1;
    for (const name of ["a", "b"]) {
      expect(
        (
          await call(bucket, "PUT", "/api/drive/file/" + name, name, {
            "if-none-match": "*",
          })
        ).status,
      ).toBe(201);
    }
    const adapter = createObjectBucketAdapter(bucket);
    const first = await adapter.list({ prefix: "drive/", limit: 1 });
    expect(first.objects).toHaveLength(1);
    expect(first.objects[0]!.size).toBe(1);
    expect(first.truncated).toBe(true);
    const second = await adapter.list({
      prefix: "drive/",
      limit: 1,
      cursor: first.cursor,
    });
    expect(second.objects).toHaveLength(1);
    bucket.failFinalize = true;
    await expect(
      call(bucket, "DELETE", "/api/drive/file/a", undefined, {
        "if-match": first.objects[0]!.httpEtag!,
      }),
    ).rejects.toThrow();
    const marked = await list(bucket);
    expect(marked.files).toHaveLength(1);
    expect(marked.pending_deletions).toHaveLength(1);
    bucket.failFinalize = false;
    const cleaned = await call(
      bucket,
      "POST",
      "/api/drive/cleanup",
      JSON.stringify(marked.pending_deletions![0]),
    );
    expect(cleaned.status).toBe(200);
    const after = await adapter.list({ prefix: "drive/", limit: 1 });
    expect(after.objects.map((item) => item.key)).toEqual(["drive/b"]);
    expect(after.truncated).toBe(false);
    expect((await list(bucket)).files.map((item) => item.path)).toEqual(["b"]);
  });

  test("foreign and malformed objects fail closed on read, list, update and delete", async () => {
    const bucket = new StrictBucket();
    bucket.data.set("drive/foreign", {
      bytes: new TextEncoder().encode("legacy"),
      etag: "legacy-etag",
      uploaded: 0,
    });
    await expect(
      call(bucket, "GET", "/api/drive/file/foreign"),
    ).rejects.toBeInstanceOf(ObjectBucketFormatError);
    await expect(list(bucket)).rejects.toBeInstanceOf(ObjectBucketFormatError);
    await expect(
      call(bucket, "PUT", "/api/drive/file/foreign", "new", {
        "if-none-match": "*",
      }),
    ).rejects.toBeInstanceOf(ObjectBucketFormatError);
    const adapter = createObjectBucketAdapter(bucket);
    await expect(adapter.delete("drive/foreign")).rejects.toBeInstanceOf(
      ObjectBucketFormatError,
    );
    await expect(adapter.put("drive/foreign", "new")).rejects.toThrow(
      TypeError,
    );
    expect(
      new TextDecoder().decode(bucket.data.get("drive/foreign")!.bytes),
    ).toBe("legacy");
  });

  test("racing create and update return a precondition failure without extra writes", async () => {
    const bucket = new StrictBucket();
    const path = "/api/drive/file/race";
    const first = await Promise.all([
      call(bucket, "PUT", path, "one", { "if-none-match": "*" }),
      call(bucket, "PUT", path, "two", { "if-none-match": "*" }),
    ]);
    expect(first.map((response) => response.status).sort()).toEqual([201, 412]);
    const etag = (await list(bucket)).files[0]!.etag;
    const next = await Promise.all([
      call(bucket, "PUT", path, "three", { "if-match": etag }),
      call(bucket, "PUT", path, "four", { "if-match": etag }),
    ]);
    expect(next.map((response) => response.status).sort()).toEqual([201, 412]);
    expect(bucket.writes).toBe(2);
  });

  test("a late finalizer cannot erase a file reused after another cleanup", async () => {
    const bucket = new StrictBucket();
    const path = "/api/drive/file/reused";
    expect(
      (
        await call(bucket, "PUT", path, "old", {
          "if-none-match": "*",
        })
      ).status,
    ).toBe(201);
    const oldEtag = (await list(bucket)).files[0]!.etag;
    let enter!: () => void;
    let release!: () => void;
    const entered = new Promise<void>((resolve) => {
      enter = resolve;
    });
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    let holdFirst = true;
    bucket.beforePut = async (_key, bytes, options) => {
      if (isFinalized(bytes) && holdFirst) {
        expect(options?.ifMatch).toBeTruthy();
        holdFirst = false;
        enter();
        await gate;
      }
    };
    const firstOutcome = call(bucket, "DELETE", path, undefined, {
      "if-match": oldEtag,
    }).then(
      () => null,
      (error: unknown) => error,
    );
    await entered;
    const pending = (await list(bucket)).pending_deletions![0]!;
    const otherCleanup = await call(
      bucket,
      "POST",
      "/api/drive/cleanup",
      JSON.stringify(pending),
    );
    expect(otherCleanup.status).toBe(200);
    expect(isFinalized(bucket.data.get("drive/reused")!.bytes)).toBe(true);
    expect(
      (
        await call(bucket, "PUT", path, "new", {
          "if-none-match": "*",
        })
      ).status,
    ).toBe(201);
    release();
    const firstError = await firstOutcome;
    expect(firstError).toBeInstanceOf(Error);
    expect((firstError as Error).message).toContain("finalization conflict");
    expect(await (await call(bucket, "GET", path)).text()).toBe("new");
    expect(bucket.rawDeletes).toBe(0);
  });

  test("interrupted cleanup POST can resume after a fresh Worker instance", async () => {
    const bucket = new StrictBucket();
    const path = "/api/drive/file/restart";
    expect(
      (
        await call(bucket, "PUT", path, "old", {
          "if-none-match": "*",
        })
      ).status,
    ).toBe(201);
    const etag = (await list(bucket)).files[0]!.etag;
    bucket.failFinalize = true;
    await expect(
      call(bucket, "DELETE", path, undefined, {
        "if-match": etag,
      }),
    ).rejects.toThrow();
    const first = (await list(bucket)).pending_deletions![0]!;
    const interrupted = await call(
      bucket,
      "POST",
      "/api/drive/cleanup",
      JSON.stringify(first),
    );
    expect(interrupted.status).toBe(503);
    const restarted = createObjectBucketWorker();
    const restartedCall = (method: string, route: string, body?: string) =>
      restarted.fetch(
        new Request("https://storage.fixture" + route, {
          method,
          ...(body === undefined ? {} : { body }),
        }),
        { BUCKET: bucket, ALLOW_UNAUTHENTICATED_DRIVE: "1" },
      );
    const inventory = await restartedCall("GET", "/api/drive/list");
    expect(inventory.status).toBe(200);
    const inventoryBody = (await inventory.json()) as {
      pending_deletions: { path: string; cleanup_revision: string }[];
    };
    const second = inventoryBody.pending_deletions[0]!;
    expect(second.cleanup_revision).not.toBe(first.cleanup_revision);
    bucket.failFinalize = false;
    expect(
      (await restartedCall("POST", "/api/drive/cleanup", JSON.stringify(first)))
        .status,
    ).toBe(412);
    expect(
      (
        await restartedCall(
          "POST",
          "/api/drive/cleanup",
          JSON.stringify(second),
        )
      ).status,
    ).toBe(200);
    expect((await restartedCall("GET", path)).status).toBe(404);
    expect(
      (
        await call(bucket, "PUT", path, "reused", {
          "if-none-match": "*",
        })
      ).status,
    ).toBe(201);
    expect(await (await restartedCall("GET", path)).text()).toBe("reused");
  });

  test("listing refuses a changed revision between page and envelope read", async () => {
    const bucket = new StrictBucket();
    const adapter = createObjectBucketAdapter(bucket);
    await adapter.put("drive/one", "one", {
      onlyIf: { etagDoesNotMatch: "*" },
    });
    let changed = false;
    bucket.beforeGet = async (key, expected) => {
      if (key === "drive/one" && expected && !changed) {
        changed = true;
        bucket.data.get(key)!.etag = "replacement-validator";
      }
    };
    await expect(adapter.list({ prefix: "drive/" })).rejects.toThrow(
      "object changed during Storage listing",
    );
  });

  test("head and list read bounded headers while preserving full logical size", async () => {
    const bucket = new StrictBucket();
    const adapter = createObjectBucketAdapter(bucket);
    const size = 128 * 1024;
    await adapter.put("drive/large", "x".repeat(size), {
      onlyIf: { etagDoesNotMatch: "*" },
    });
    expect((await adapter.head("drive/large"))?.size).toBe(size);
    expect((await adapter.list()).objects[0]?.size).toBe(size);
    expect(bucket.readBytes).toBeLessThan(34 * 1024);
  });

  test("a page of finalized keys yields a continuation within the read budget", async () => {
    const bucket = new StrictBucket();
    const adapter = createObjectBucketAdapter(bucket);
    const key = "drive/000";
    const item = await adapter.put(key, "gone", {
      onlyIf: { etagDoesNotMatch: "*" },
    });
    await adapter.put(key, "marker", {
      onlyIf: { etagMatches: item!.httpEtag! },
      customMetadata: { "takos-storage-deleting": "1" },
    });
    await adapter.delete(key);
    const finalized = bucket.data.get(key)!;
    for (let i = 1; i < 160; i++)
      bucket.data.set("drive/" + String(i).padStart(3, "0"), finalized);
    await adapter.put("drive/z", "last", { onlyIf: { etagDoesNotMatch: "*" } });
    const first = await adapter.list();
    expect(first.objects).toEqual([]);
    expect(first.truncated).toBe(true);
    expect(first.cursor).toBe("drive/127");
    const last = await adapter.list({ cursor: first.cursor });
    expect(last.objects.map((obj) => obj.key)).toEqual(["drive/z"]);
    expect(last.truncated).toBe(false);
  });

  test("a delayed delete cannot adopt a newer pending marker", async () => {
    const bucket = new StrictBucket();
    const key = "drive/another";
    const first = createObjectBucketAdapter(bucket);
    const other = createObjectBucketAdapter(bucket);
    const item = await first.put(key, "a", {
      onlyIf: { etagDoesNotMatch: "*" },
    });
    const mark = (etag: string) => ({
      onlyIf: { etagMatches: etag },
      customMetadata: { "takos-storage-deleting": "1" },
    });
    const old = await first.put(key, "marker", mark(item!.httpEtag!));
    const fresh = await other.put(key, "new marker", mark(old!.httpEtag!));
    await expect(first.delete(key)).rejects.toThrow("finalization conflict");
    expect((await other.head(key))?.httpEtag).toBe(fresh?.httpEtag);
    await other.delete(key);
    expect(await first.head(key)).toBeNull();
  });

  test("binary streams are preserved and the write waits for EOF", async () => {
    const bucket = new StrictBucket();
    const adapter = createObjectBucketAdapter(bucket);
    const chunks = [new Uint8Array([0, 255, 13]), new Uint8Array([128, 0, 42])];
    let pulls = 0;
    let finish!: () => void;
    const gate = new Promise<void>((resolve) => {
      finish = resolve;
    });
    const body = new ReadableStream<Uint8Array>(
      {
        async pull(controller) {
          if (pulls < chunks.length) {
            controller.enqueue(chunks[pulls++]!);
            return;
          }
          await gate;
          controller.close();
        },
      },
      { highWaterMark: 0 },
    );
    let resolved = false;
    const writing = adapter
      .put("drive/binary", body, {
        onlyIf: { etagDoesNotMatch: "*" },
        httpMetadata: { contentType: "application/x-binary" },
        customMetadata: { copied: "yes" },
      })
      .then((result) => {
        resolved = true;
        return result;
      });
    await new Promise((resolve) => setTimeout(resolve, 0));
    expect(resolved).toBe(false);
    finish();
    const result = await writing;
    expect(result?.size).toBe(6);
    expect(result?.customMetadata).toEqual({ copied: "yes" });
    const read = await adapter.get("drive/binary");
    expect(read?.size).toBe(6);
    expect(read?.httpMetadata?.contentType).toBe("application/x-binary");
    expect(new Uint8Array(await read!.arrayBuffer())).toEqual(
      new Uint8Array([0, 255, 13, 128, 0, 42]),
    );
  });

  test("opaque full-length Unicode Binding ETags retain conditional updates", async () => {
    const bucket = new StrictBucket();
    const adapter = createObjectBucketAdapter(bucket);
    await adapter.put("drive/unicode", "one", {
      onlyIf: { etagDoesNotMatch: "*" },
    });
    bucket.data.get("drive/unicode")!.etag = "😀".repeat(256);
    const current = await adapter.head("drive/unicode");
    expect(current?.httpEtag).toMatch(/^"ob1-[0-9a-f]{64}"$/u);
    const updated = await adapter.put("drive/unicode", "two", {
      onlyIf: { etagMatches: current!.httpEtag! },
    });
    expect(updated?.size).toBe(3);
    expect(await (await adapter.get("drive/unicode"))!.arrayBuffer()).toEqual(
      new TextEncoder().encode("two").buffer,
    );
  });

  test("empty and same-byte replacements still advance the public revision", async () => {
    const bucket = new StrictBucket();
    const adapter = createObjectBucketAdapter(bucket);
    const first = await adapter.put("drive/empty", "", {
      onlyIf: { etagDoesNotMatch: "*" },
    });
    expect(first?.size).toBe(0);
    const second = await adapter.put("drive/empty", "", {
      onlyIf: { etagMatches: first!.httpEtag! },
    });
    expect(second?.size).toBe(0);
    expect(second?.httpEtag).not.toBe(first?.httpEtag);
    expect((await adapter.get("drive/empty"))?.size).toBe(0);
    expect(bucket.writes).toBe(2);
  });

  test("oversized or malformed envelope metadata rejects without exposing bytes", async () => {
    const bucket = new StrictBucket();
    const adapter = createObjectBucketAdapter(bucket);
    await expect(
      adapter.put("drive/large", "x", {
        onlyIf: { etagDoesNotMatch: "*" },
        customMetadata: { large: "x".repeat(17 * 1024) },
      }),
    ).rejects.toThrow(TypeError);
    expect(bucket.writes).toBe(0);
    const prefix = new TextEncoder().encode(
      "takos-storage.object-envelope.v2\n",
    );
    const malformed = new Uint8Array(prefix.length + 4);
    malformed.set(prefix);
    new DataView(malformed.buffer).setUint32(prefix.length, 17 * 1024);
    bucket.data.set("drive/malformed", {
      bytes: malformed,
      etag: "malformed",
      uploaded: 0,
    });
    await expect(adapter.head("drive/malformed")).rejects.toBeInstanceOf(
      ObjectBucketFormatError,
    );
    const json = new TextEncoder().encode(
      JSON.stringify({
        v: 2,
        kind: "finalized",
        nonce: crypto.randomUUID(),
      }),
    );
    const badFinal = new Uint8Array(prefix.length + 4 + json.length + 1);
    badFinal.set(prefix);
    new DataView(badFinal.buffer).setUint32(prefix.length, json.length);
    badFinal.set(json, prefix.length + 4);
    badFinal[badFinal.length - 1] = 1;
    bucket.data.set("drive/bad-final", {
      bytes: badFinal,
      etag: "bad-final",
      uploaded: 0,
    });
    await expect(adapter.head("drive/bad-final")).rejects.toBeInstanceOf(
      ObjectBucketFormatError,
    );
    await expect(
      adapter.put("drive/bad-final", "new", {
        onlyIf: { etagDoesNotMatch: "*" },
      }),
    ).rejects.toBeInstanceOf(ObjectBucketFormatError);
    expect(bucket.writes).toBe(0);
  });
});

test("only an opted-in endpoint installation derives the public PKCE callback", async () => {
  const env = {
    BUCKET: new StrictBucket(),
    APP_CAPSULE_ID: "cap_fixture",
    OIDC_OWNER_SUB: "test-owner",
    OIDC_ISSUER_URL: "https://accounts.example",
    OIDC_CLIENT_ID: "public-client",
    APP_SESSION_SECRET: "s".repeat(40),
    APP_ORIGIN_SOURCE: "worker_endpoint" as const,
  };
  const request = new Request("https://assigned.example/api/auth/login", {
    headers: {
      "X-Forwarded-Host": "ignored.example",
      Forwarded: "host=ignored.example",
    },
  });
  const login = await worker.fetch(request, env);
  expect(login.status).toBe(302);
  const auth = new URL(login.headers.get("location")!);
  expect(auth.origin).toBe(env.OIDC_ISSUER_URL);
  expect(auth.searchParams.get("redirect_uri")).toBe(
    "https://assigned.example/api/auth/callback/takos",
  );
  expect(auth.searchParams.get("code_challenge_method")).toBe("S256");
  expect(
    (
      await worker.fetch(
        new Request("https://assigned.example/api/auth/me"),
        env,
      )
    ).status,
  ).toBe(401);
  for (const patch of [
    { APP_ORIGIN_SOURCE: undefined },
    { OIDC_OWNER_SUB: "" },
    { APP_CAPSULE_ID: "" },
    { OIDC_CLIENT_SECRET: "test-only" },
    { APP_URL: "" },
    { OIDC_REDIRECT_URI: "" },
    { APP_SESSION_SECRET: undefined },
  ]) {
    expect((await worker.fetch(request, { ...env, ...patch })).status).toBe(
      503,
    );
  }
  expect(
    (
      await worker.fetch(
        new Request("http://assigned.example/api/auth/me"),
        env,
      )
    ).status,
  ).toBe(503);
  const pinned = await worker.fetch(request, {
    ...env,
    APP_URL: "https://configured.example",
  });
  expect(
    new URL(pinned.headers.get("location")!).searchParams.get("redirect_uri"),
  ).toBe("https://configured.example/api/auth/callback/takos");
  expect(env.BUCKET.writes).toBe(0);
});
