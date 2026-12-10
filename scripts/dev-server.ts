/**
 * Local development and Docker self-host server for takos-storage.
 *
 * Implements the minimal R2Bucket surface over a local directory using
 * content-addressed SHA-256 ETags and sidecar metadata files so the exact
 * Worker code runs under Bun without Cloudflare credentials.
 */

import { createHash } from "node:crypto";
import { mkdir, readdir, readFile, rm, writeFile } from "node:fs/promises";
import { join, resolve } from "node:path";
import worker from "../src/worker.ts";
import type {
  Env,
  R2Bucket,
  R2HttpMetadata,
  R2ListOptions,
  R2Object,
  R2ObjectBody,
  R2Objects,
  R2PutOptions,
} from "../src/types.ts";

interface StoredMetadata {
  key: string;
  size: number;
  uploaded: string;
  httpEtag: string;
  httpMetadata?: R2HttpMetadata;
  customMetadata?: Record<string, string>;
}

function keyHash(key: string): string {
  return createHash("sha256").update(key, "utf8").digest("hex");
}

function contentEtag(bytes: Uint8Array): string {
  return `"${createHash("sha256").update(bytes).digest("hex")}"`;
}

async function toBytes(
  value: ArrayBuffer | ReadableStream | string,
): Promise<Uint8Array> {
  if (typeof value === "string") {
    return new TextEncoder().encode(value);
  }
  if (value instanceof ArrayBuffer) {
    return new Uint8Array(value);
  }
  const reader = (value as ReadableStream<Uint8Array>).getReader();
  const chunks: Uint8Array[] = [];
  let total = 0;
  try {
    for (;;) {
      const { done, value: chunk } = await reader.read();
      if (done) break;
      if (!chunk) continue;
      chunks.push(chunk);
      total += chunk.byteLength;
    }
  } finally {
    reader.releaseLock();
  }
  const combined = new Uint8Array(total);
  let offset = 0;
  for (const chunk of chunks) {
    combined.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return combined;
}

function preconditionMatches(
  existing: StoredMetadata | null,
  onlyIf: R2PutOptions["onlyIf"],
): boolean {
  if (!onlyIf) return true;
  let etagMatches: string | undefined;
  let etagDoesNotMatch: string | undefined;
  if (onlyIf instanceof Headers) {
    etagMatches = onlyIf.get("if-match") ?? undefined;
    etagDoesNotMatch = onlyIf.get("if-none-match") ?? undefined;
  } else {
    etagMatches = onlyIf.etagMatches;
    etagDoesNotMatch = onlyIf.etagDoesNotMatch;
  }
  if (etagMatches !== undefined) {
    if (!existing) return false;
    if (etagMatches !== "*" && existing.httpEtag !== etagMatches) return false;
  }
  if (etagDoesNotMatch !== undefined) {
    if (etagDoesNotMatch === "*" && existing !== null) return false;
    if (existing && existing.httpEtag === etagDoesNotMatch) return false;
  }
  return true;
}

export class FileSystemR2Bucket implements R2Bucket {
  private readonly objectsDir: string;
  private readonly metaDir: string;
  private writeQueue: Promise<void> = Promise.resolve();

  constructor(rootDir: string) {
    const base = resolve(rootDir);
    this.objectsDir = join(base, "objects");
    this.metaDir = join(base, "meta");
  }

  private async ensureDirs(): Promise<void> {
    await mkdir(this.objectsDir, { recursive: true });
    await mkdir(this.metaDir, { recursive: true });
  }

  private async readMeta(key: string): Promise<StoredMetadata | null> {
    try {
      const raw = await readFile(
        join(this.metaDir, `${keyHash(key)}.json`),
        "utf8",
      );
      return JSON.parse(raw) as StoredMetadata;
    } catch {
      return null;
    }
  }

  private toR2Object(meta: StoredMetadata): R2Object {
    return {
      key: meta.key,
      size: meta.size,
      uploaded: new Date(meta.uploaded),
      httpEtag: meta.httpEtag,
      httpMetadata: meta.httpMetadata ? { ...meta.httpMetadata } : undefined,
      customMetadata: meta.customMetadata
        ? { ...meta.customMetadata }
        : undefined,
    };
  }

  private serialize<T>(fn: () => Promise<T>): Promise<T> {
    const next = this.writeQueue.then(fn, fn);
    this.writeQueue = next.then(
      () => undefined,
      () => undefined,
    );
    return next;
  }

  async head(key: string): Promise<R2Object | null> {
    const meta = await this.readMeta(key);
    return meta ? this.toR2Object(meta) : null;
  }

  async get(key: string): Promise<R2ObjectBody | null> {
    const meta = await this.readMeta(key);
    if (!meta) return null;
    let bytes: Uint8Array;
    try {
      const raw = await readFile(join(this.objectsDir, keyHash(key)));
      bytes = new Uint8Array(raw.buffer, raw.byteOffset, raw.byteLength);
    } catch {
      return null;
    }
    const copy = new Uint8Array(bytes);
    return {
      ...this.toR2Object(meta),
      body: new ReadableStream<Uint8Array>({
        start(controller) {
          controller.enqueue(copy);
          controller.close();
        },
      }),
      async arrayBuffer() {
        return copy.buffer.slice(
          copy.byteOffset,
          copy.byteOffset + copy.byteLength,
        );
      },
    };
  }

  async put(
    key: string,
    value: ArrayBuffer | ReadableStream | string,
    options?: R2PutOptions,
  ): Promise<R2Object | null> {
    const bytes = await toBytes(value);
    return this.serialize(async () => {
      await this.ensureDirs();
      const existing = await this.readMeta(key);
      if (!preconditionMatches(existing, options?.onlyIf)) {
        return null;
      }
      const hash = keyHash(key);
      const meta: StoredMetadata = {
        key,
        size: bytes.byteLength,
        uploaded: new Date().toISOString(),
        httpEtag: contentEtag(bytes),
        ...(options?.httpMetadata
          ? { httpMetadata: { ...options.httpMetadata } }
          : {}),
        ...(options?.customMetadata
          ? { customMetadata: { ...options.customMetadata } }
          : {}),
      };
      await writeFile(join(this.objectsDir, hash), bytes);
      await writeFile(
        join(this.metaDir, `${hash}.json`),
        JSON.stringify(meta),
        "utf8",
      );
      return this.toR2Object(meta);
    });
  }

  async delete(keys: string | string[]): Promise<void> {
    const list = Array.isArray(keys) ? keys : [keys];
    return this.serialize(async () => {
      for (const key of list) {
        const hash = keyHash(key);
        await rm(join(this.objectsDir, hash), { force: true });
        await rm(join(this.metaDir, `${hash}.json`), { force: true });
      }
    });
  }

  async list(options?: R2ListOptions): Promise<R2Objects> {
    let entries: string[];
    try {
      entries = await readdir(this.metaDir);
    } catch {
      return { objects: [], truncated: false };
    }
    const prefix = options?.prefix ?? "";
    const limit = Math.max(1, Math.min(options?.limit ?? 1000, 1000));
    const cursor = options?.cursor;
    const all: StoredMetadata[] = [];
    for (const file of entries) {
      if (!file.endsWith(".json")) continue;
      try {
        const raw = await readFile(join(this.metaDir, file), "utf8");
        const meta = JSON.parse(raw) as StoredMetadata;
        if (meta.key.startsWith(prefix)) {
          all.push(meta);
        }
      } catch {
        continue;
      }
    }
    all.sort((a, b) => (a.key < b.key ? -1 : a.key > b.key ? 1 : 0));
    const startIndex = cursor ? all.findIndex((item) => item.key > cursor) : 0;
    if (startIndex < 0) {
      return { objects: [], truncated: false };
    }
    const slice = all.slice(startIndex, startIndex + limit);
    const truncated = startIndex + limit < all.length;
    return {
      objects: slice.map((meta) => this.toR2Object(meta)),
      truncated,
      ...(truncated && slice.length > 0
        ? { cursor: slice[slice.length - 1].key }
        : {}),
    };
  }
}

export function buildEnvFromProcess(
  bucket: R2Bucket,
  source: Record<string, string | undefined> = process.env,
): Env {
  return {
    BUCKET: bucket,
    PUBLISHED_MCP_AUTH_TOKEN: source.PUBLISHED_MCP_AUTH_TOKEN,
    APP_URL: source.APP_URL,
    ALLOW_UNAUTHENTICATED_DRIVE: source.ALLOW_UNAUTHENTICATED_DRIVE,
    OIDC_ISSUER_URL: source.OIDC_ISSUER_URL,
    OIDC_CLIENT_ID: source.OIDC_CLIENT_ID,
    OIDC_REDIRECT_URI: source.OIDC_REDIRECT_URI,
    OIDC_OWNER_SUB: source.OIDC_OWNER_SUB,
    OIDC_CLIENT_SECRET: source.OIDC_CLIENT_SECRET,
    APP_SESSION_SECRET: source.APP_SESSION_SECRET,
    APP_WORKSPACE_ID: source.APP_WORKSPACE_ID,
    APP_CAPSULE_ID: source.APP_CAPSULE_ID,
  };
}

export interface StorageDevServerOptions {
  port?: number;
  hostname?: string;
  dataDir?: string;
  env?: Record<string, string | undefined>;
}

export function startStorageDevServer(options: StorageDevServerOptions = {}) {
  const sourceEnv = options.env ?? process.env;
  const port = options.port ?? Number(sourceEnv.PORT ?? "8787");
  const hostname = options.hostname ?? sourceEnv.HOST ?? "127.0.0.1";
  const dataDir =
    options.dataDir ??
    sourceEnv.TAKOS_STORAGE_DATA_DIR ??
    ".data/takos-storage";
  const bucket = new FileSystemR2Bucket(dataDir);
  const env = buildEnvFromProcess(bucket, sourceEnv);

  const server = Bun.serve({
    port,
    hostname,
    fetch(request) {
      return worker.fetch(request, env);
    },
  });

  return { server, bucket, env };
}

if (import.meta.main) {
  const { server } = startStorageDevServer();
  console.log(
    JSON.stringify({
      event: "takos-storage.listening",
      url: server.url.href,
    }),
  );
  const shutdown = (signal: string) => {
    void server.stop(true);
    console.log(JSON.stringify({ event: "takos-storage.shutdown", signal }));
    process.exit(0);
  };
  process.on("SIGTERM", () => shutdown("SIGTERM"));
  process.on("SIGINT", () => shutdown("SIGINT"));
}
