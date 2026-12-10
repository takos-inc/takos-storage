import { afterEach, describe, expect, test } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { FileSystemR2Bucket, startStorageDevServer } from "./dev-server.ts";

const tempDirs: string[] = [];

async function makeTempDir(): Promise<string> {
  const dir = await mkdtemp(join(tmpdir(), "takos-storage-dev-"));
  tempDirs.push(dir);
  return dir;
}

afterEach(async () => {
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop()!;
    await rm(dir, { recursive: true, force: true });
  }
});

describe("FileSystemR2Bucket and local dev server", () => {
  test("supports put/head/get/list/delete and conditional ETags", async () => {
    const bucket = new FileSystemR2Bucket(await makeTempDir());

    const created = await bucket.put("drive/hello.txt", "hello world", {
      httpMetadata: { contentType: "text/plain; charset=utf-8" },
      onlyIf: { etagDoesNotMatch: "*" },
    });
    expect(created).not.toBeNull();
    expect(created!.httpEtag).toMatch(/^"[a-f0-9]{64}"$/);

    const duplicate = await bucket.put("drive/hello.txt", "overwrite", {
      onlyIf: { etagDoesNotMatch: "*" },
    });
    expect(duplicate).toBeNull();

    const updated = await bucket.put("drive/hello.txt", "hello v2", {
      onlyIf: new Headers({ "if-match": created!.httpEtag! }),
    });
    expect(updated).not.toBeNull();
    expect(updated!.httpEtag).not.toBe(created!.httpEtag);

    const got = await bucket.get("drive/hello.txt");
    expect(got).not.toBeNull();
    expect(new TextDecoder().decode(await got!.arrayBuffer())).toBe("hello v2");

    const listed = await bucket.list({ prefix: "drive/" });
    expect(listed.objects.map((entry) => entry.key)).toEqual([
      "drive/hello.txt",
    ]);

    await bucket.delete("drive/hello.txt");
    expect(await bucket.head("drive/hello.txt")).toBeNull();
  });

  test("serves /healthz and Drive CRUD over HTTP", async () => {
    const dir = await makeTempDir();
    const { server } = startStorageDevServer({
      port: 0,
      hostname: "127.0.0.1",
      dataDir: dir,
      env: { ALLOW_UNAUTHENTICATED_DRIVE: "1" },
    });
    try {
      const health = await fetch(new URL("/healthz", server.url));
      expect(health.status).toBe(200);
      expect(await health.json()).toEqual({
        status: "ok",
        service: "takos-storage",
      });

      const put = await fetch(
        new URL("/api/drive/file/notes.txt", server.url),
        {
          method: "PUT",
          headers: {
            "content-type": "text/plain",
            "if-none-match": "*",
            origin: server.url.origin,
          },
          body: "local self-host test",
        },
      );
      expect(put.status).toBe(201);

      const get = await fetch(new URL("/api/drive/file/notes.txt", server.url));
      expect(get.status).toBe(200);
      expect(await get.text()).toBe("local self-host test");
    } finally {
      await server.stop(true);
    }
  });
});
