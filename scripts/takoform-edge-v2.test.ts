import { describe, expect, test } from "bun:test";
import { createHash } from "node:crypto";
import { execFileSync } from "node:child_process";
import { existsSync } from "node:fs";
import { readFile } from "node:fs/promises";
import { fileURLToPath } from "node:url";

const root = new URL("../", import.meta.url);
const moduleDir = new URL("deploy/takoform-edge-v2/", root);

const [mainTf, variablesTf, outputsTf, manifestBytes, workerBytes, tcsJson] =
  await Promise.all([
    readFile(new URL("main.tf", moduleDir), "utf8"),
    readFile(new URL("variables.tf", moduleDir), "utf8"),
    readFile(new URL("outputs.tf", moduleDir), "utf8"),
    readFile(new URL("artifacts/worker-manifest.json", moduleDir)),
    readFile(new URL("artifacts/worker.js", moduleDir)),
    readFile(new URL(".well-known/tcs.json", root), "utf8"),
  ]);

function sha256(bytes: Uint8Array): string {
  return createHash("sha256").update(bytes).digest("hex");
}

function readPinnedRawBlob(url: string): Buffer {
  const parsed = new URL(url);
  const [, owner, repo, commit, ...path] = parsed.pathname.split("/");
  expect(parsed.origin).toBe("https://raw.githubusercontent.com");
  expect(owner).toBe("takos-inc");
  expect(repo).toBe("takos-storage");
  expect(commit).toMatch(/^[0-9a-f]{40}$/u);
  return execFileSync("git", ["show", `${commit}:${path.join("/")}`], {
    cwd: fileURLToPath(root),
    maxBuffer: 64 * 1024 * 1024,
  });
}

describe("Takos Storage Takoform Edge v2 module", () => {
  test("targets takos-inc/edge ~> 2.0 with only edge_object_bucket and edge_worker", () => {
    expect(mainTf).toContain(
      'source  = "registry.opentofu.org/takos-inc/edge"',
    );
    expect(mainTf).toContain('version = "~> 2.0"');
    expect(mainTf).toContain('resource "edge_object_bucket" "objects"');
    expect(mainTf).toContain('resource "edge_worker" "worker"');
    expect(mainTf).toContain(
      "BUCKET = { resource_uid = edge_object_bucket.objects.id }",
    );
    expect(mainTf).toContain('compatibility_date  = "2026-04-01"');
    expect(mainTf).toContain(
      'compatibility_flags = ["global_fetch_strictly_public"]',
    );
    expect(mainTf).toContain("vars             = local.worker_vars");
    expect(mainTf).toContain("required_secrets = local.worker_private_names");
    for (const v1Resource of [
      "edge_module_worker",
      "edge_worker_bundle",
      "edge_worker_version",
      "edge_worker_deployment",
      "edge_worker_endpoint",
      "vars_json",
      "required_sensitive_vars",
      "bucket_bindings",
      "create_before_destroy",
    ]) {
      expect(mainTf).not.toContain(v1Resource);
    }
    expect(outputsTf).toContain("value       = edge_worker.worker.url");
    expect(outputsTf).toContain("worker  = edge_worker.worker.id");
    expect(outputsTf).toContain("objects = edge_object_bucket.objects.id");
  });

  test("removes legacy Edge v1 module and ObjectBucket/1.0.0 shim files", () => {
    for (const removed of [
      "src/object-bucket-adapter.ts",
      "src/object-bucket-adapter.test.ts",
      "src/worker-object-bucket.ts",
      "scripts/build-object-bucket-worker.ts",
      "deploy/takoform-edge-v1",
    ]) {
      expect(existsSync(fileURLToPath(new URL(removed, root)))).toBe(false);
    }
  });

  test("pins matching Worker/2.0.0 artifact and manifest SHA-256 digests", () => {
    const manifest = JSON.parse(manifestBytes.toString("utf8")) as {
      entrypoint: string;
      files: Array<{
        path: string;
        url: string;
        sha256: string;
        moduleType?: string;
      }>;
    };
    expect(manifest.entrypoint).toBe("worker.js");
    expect(manifest.files).toHaveLength(1);
    expect(manifest.files[0]?.path).toBe("worker.js");
    expect(manifest.files[0]?.moduleType).toBe("esm");
    expect(manifest.files[0]?.sha256).toBe(sha256(workerBytes));
    expect(manifest.files[0]?.url).toMatch(
      /^https:\/\/raw\.githubusercontent\.com\/takos-inc\/takos-storage\/[0-9a-f]{40}\/deploy\/takoform-edge-v2\/artifacts\/worker\.js$/u,
    );
    expect(sha256(readPinnedRawBlob(manifest.files[0]!.url))).toBe(
      manifest.files[0]?.sha256,
    );

    const manifestSha = sha256(manifestBytes);
    expect(variablesTf).toContain(`default     = "${manifestSha}"`);
    expect(variablesTf).toMatch(
      /default\s+=\s+"https:\/\/raw\.githubusercontent\.com\/takos-inc\/takos-storage\/[0-9a-f]{40}\/deploy\/takoform-edge-v2\/artifacts\/worker-manifest\.json"/u,
    );
    const manifestUrl = variablesTf.match(
      /variable "worker_manifest_url" \{[\s\S]*?default\s+=\s+"([^"]+)"/u,
    )?.[1];
    expect(manifestUrl).toBeDefined();
    expect(sha256(readPinnedRawBlob(manifestUrl!))).toBe(manifestSha);

    const tcs = JSON.parse(tcsJson) as { modulePath: string };
    expect(tcs.modulePath).toBe("deploy/takoform-edge-v2");
  });
});
