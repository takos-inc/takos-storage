import { describe, expect, test } from "bun:test";
import { createHash } from "node:crypto";
import { existsSync } from "node:fs";
import {
  chmod,
  mkdir,
  mkdtemp,
  readFile,
  rm,
  writeFile,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";

import type { Env } from "../src/types.ts";
import { buildWorker } from "./build-worker.ts";

function extractStepRunScript(workflow: string, stepName: string): string {
  const lines = workflow.split("\n");
  const namePattern = new RegExp(`^(\\s*)-\\s+name:\\s+${stepName}\\s*$`);
  let stepIndex = -1;
  let stepIndent = 0;
  for (let i = 0; i < lines.length; i++) {
    const match = namePattern.exec(lines[i] ?? "");
    if (match) {
      stepIndex = i;
      stepIndent = match[1]!.length;
      break;
    }
  }
  if (stepIndex < 0) {
    throw new Error(`step not found: ${stepName}`);
  }
  let runIndex = -1;
  let runKeyIndent = 0;
  for (let i = stepIndex + 1; i < lines.length; i++) {
    const line = lines[i] ?? "";
    if (
      line.trim() !== "" &&
      line.search(/\S/u) <= stepIndent &&
      line.trimStart().startsWith("-")
    ) {
      break;
    }
    const runMatch = /^(\s*)run:\s*\|\s*$/.exec(line);
    if (runMatch) {
      runIndex = i;
      runKeyIndent = runMatch[1]!.length;
      break;
    }
  }
  if (runIndex < 0) {
    throw new Error(`run block not found for step: ${stepName}`);
  }
  const scriptLines: string[] = [];
  let blockIndent: number | null = null;
  for (let i = runIndex + 1; i < lines.length; i++) {
    const line = lines[i] ?? "";
    if (line.trim() === "") {
      scriptLines.push("");
      continue;
    }
    const indent = line.search(/\S/u);
    if (indent <= runKeyIndent) break;
    if (blockIndent === null) blockIndent = indent;
    scriptLines.push(line.slice(blockIndent));
  }
  return scriptLines.join("\n").trimEnd() + "\n";
}

function sha256Hex(value: string): string {
  return createHash("sha256").update(value).digest("hex");
}

test("the built Worker artifact keeps the drive fail-closed", async () => {
  const outdir = await mkdtemp(`${tmpdir()}/takos-storage-artifact-`);
  try {
    await buildWorker(outdir);
    const built = (await import(
      `${pathToFileURL(`${outdir}/worker.js`).href}?test=${crypto.randomUUID()}`
    )) as {
      default: {
        fetch(request: Request, env: Env): Promise<Response>;
      };
    };
    const response = await built.default.fetch(
      new Request("https://storage.example/api/drive/list"),
      {
        // Authentication fails before the bucket is touched.
        BUCKET: {} as Env["BUCKET"],
      },
    );
    expect(response.status).toBe(503);
    expect(await response.json()).toEqual({
      error: "app_auth_not_configured",
      missing: [
        "APP_URL",
        "OIDC_ISSUER_URL",
        "OIDC_CLIENT_ID",
        "APP_SESSION_SECRET",
        "APP_CAPSULE_ID",
      ],
    });

    const missingIdentityResponse = await built.default.fetch(
      new Request("https://storage.example/api/drive/list"),
      {
        BUCKET: {} as Env["BUCKET"],
        APP_URL: "https://storage.example",
        OIDC_ISSUER_URL: "https://accounts.example",
        OIDC_CLIENT_ID: "fixture-client",
        APP_SESSION_SECRET: "synthetic-worker-artifact-secret",
      },
    );
    expect(missingIdentityResponse.status).toBe(503);
    expect(await missingIdentityResponse.json()).toEqual({
      error: "app_auth_not_configured",
      missing: ["APP_CAPSULE_ID"],
    });
  } finally {
    await rm(outdir, { recursive: true, force: true });
  }
});

describe("Worker Release Artifact workflow security", () => {
  test("isolates release publishing with least privilege and avoids expression injection in shell scripts", async () => {
    const workflow = await readFile(
      new URL(
        "../.github/workflows/worker-release-artifact.yml",
        import.meta.url,
      ),
      "utf8",
    );

    const topLevelBeforeJobs = workflow.slice(0, workflow.indexOf("\njobs:"));
    expect(topLevelBeforeJobs).toContain("permissions:\n  contents: read");
    expect(topLevelBeforeJobs).not.toContain("contents: write");

    expect(workflow).toContain(
      "publish:\n    name: Publish release assets\n    needs: [build]",
    );
    expect(workflow).toContain("actions/download-artifact@");
    expect(workflow).not.toMatch(/actions\/download-artifact@v\d/u);

    const manifestScript = extractStepRunScript(
      workflow,
      "Write Takosumi artifact manifest",
    );
    const publishScript = extractStepRunScript(
      workflow,
      "Publish release assets",
    );
    for (const script of [manifestScript, publishScript]) {
      expect(script).not.toContain("${{");
      expect(script).toContain('release_tag="${INPUT_RELEASE_TAG}"');
    }
    expect(workflow).toContain("INPUT_RELEASE_TAG: ${{ inputs.release_tag }}");
    expect(publishScript).toContain("sha256sum -c worker.js.sha256");
    expect(publishScript).toContain("EXPECTED_WORKER_SHA256");
    expect(publishScript).toContain("EXPECTED_MANIFEST_SHA256");
  });

  test("manifest and publish bash steps reject shell-injection payloads and validate digests", async () => {
    const workflow = await readFile(
      new URL(
        "../.github/workflows/worker-release-artifact.yml",
        import.meta.url,
      ),
      "utf8",
    );
    const manifestScript = extractStepRunScript(
      workflow,
      "Write Takosumi artifact manifest",
    );
    const publishScript = extractStepRunScript(
      workflow,
      "Publish release assets",
    );

    const workdir = await mkdtemp(`${tmpdir()}/takos-storage-workflow-`);
    try {
      await mkdir(join(workdir, "dist"), { recursive: true });
      const workerSource =
        "export default { fetch() { return new Response('ok'); } };\n";
      await writeFile(join(workdir, "dist", "worker.js"), workerSource, "utf8");
      const githubOutput = join(workdir, "github-output.txt");
      const markerFile = join(workdir, "pwned");
      const commitSha = "0123456789abcdef0123456789abcdef01234567";

      const runBash = (script: string, env: Record<string, string>) =>
        Bun.spawnSync(["bash", "-c", script], {
          cwd: workdir,
          env: {
            PATH: process.env.PATH ?? "/usr/bin:/bin",
            HOME: workdir,
            TMPDIR: workdir,
            ...env,
          },
          stdout: "pipe",
          stderr: "pipe",
        });

      // Negative control: shell-injection payloads must fail validation without executing.
      for (const payload of [
        `v1.0.0"; touch "${markerFile}"; #`,
        `$(touch "${markerFile}")`,
        `v1.0.0\`touch "${markerFile}"\``,
      ]) {
        await writeFile(githubOutput, "", "utf8");
        const failed = runBash(manifestScript, {
          GITHUB_REF: "refs/heads/main",
          GITHUB_REF_NAME: "main",
          GITHUB_REPOSITORY: "takos-inc/takos-storage",
          GITHUB_SHA: commitSha,
          GITHUB_OUTPUT: githubOutput,
          INPUT_RELEASE_TAG: payload,
        });
        expect(failed.exitCode).not.toBe(0);
        expect(existsSync(markerFile)).toBe(false);
        expect(
          existsSync(
            join(workdir, "dist/takosumi-artifact/takosumi-artifact.json"),
          ),
        ).toBe(false);
      }

      // Malicious workflow_dispatch input on a tag ref must never execute either.
      await writeFile(githubOutput, "", "utf8");
      const tagRun = runBash(manifestScript, {
        GITHUB_REF: "refs/tags/v0.3.4",
        GITHUB_REF_NAME: "v0.3.4",
        GITHUB_REPOSITORY: "takos-inc/takos-storage",
        GITHUB_SHA: commitSha,
        GITHUB_OUTPUT: githubOutput,
        INPUT_RELEASE_TAG: `$(touch "${markerFile}")`,
      });
      expect(tagRun.exitCode).toBe(0);
      expect(existsSync(markerFile)).toBe(false);

      // Positive control: valid SemVer workflow_dispatch release_tag succeeds and emits digests.
      await writeFile(githubOutput, "", "utf8");
      const validRun = runBash(manifestScript, {
        GITHUB_REF: "refs/heads/main",
        GITHUB_REF_NAME: "main",
        GITHUB_REPOSITORY: "takos-inc/takos-storage",
        GITHUB_SHA: commitSha,
        GITHUB_OUTPUT: githubOutput,
        INPUT_RELEASE_TAG: "v0.3.5-rc.1",
      });
      expect(validRun.exitCode).toBe(0);

      const manifestRaw = await readFile(
        join(workdir, "dist/takosumi-artifact/takosumi-artifact.json"),
        "utf8",
      );
      const manifest = JSON.parse(manifestRaw) as {
        releaseTag: string;
        commit: string;
        artifact: { sha256: string; url: string };
      };
      const expectedWorkerSha = sha256Hex(workerSource);
      const expectedManifestSha = sha256Hex(manifestRaw);
      expect(manifest.releaseTag).toBe("v0.3.5-rc.1");
      expect(manifest.commit).toBe(commitSha);
      expect(manifest.artifact.sha256).toBe(expectedWorkerSha);
      expect(manifest.artifact.url).toBe(
        "https://github.com/takos-inc/takos-storage/releases/download/v0.3.5-rc.1/worker.js",
      );

      const outputs = await readFile(githubOutput, "utf8");
      expect(outputs).toContain("release_tag=v0.3.5-rc.1\n");
      expect(outputs).toContain(`worker_sha256=${expectedWorkerSha}\n`);
      expect(outputs).toContain(`manifest_sha256=${expectedManifestSha}\n`);

      // Prepare stub `gh` CLI to test publish script guards without network access.
      const binDir = join(workdir, "bin");
      const ghLog = join(workdir, "gh.log");
      await mkdir(binDir, { recursive: true });
      const ghStub = join(binDir, "gh");
      await writeFile(
        ghStub,
        `#!/usr/bin/env bash
set -euo pipefail
printf '%s\\n' "$*" >> "${ghLog}"
if [[ "$1" == "release" && "$2" == "view" ]]; then
  exit 1
fi
if [[ "$1" == "api" ]]; then
  printf '%s\\n' "${commitSha}"
  exit 0
fi
if [[ "$1" == "release" && "$2" == "download" ]]; then
  exit 1
fi
exit 0
`,
        "utf8",
      );
      await chmod(ghStub, 0o755);

      const publishEnv = {
        PATH: `${binDir}:${process.env.PATH ?? "/usr/bin:/bin"}`,
        GITHUB_REF: "refs/heads/main",
        GITHUB_REF_NAME: "main",
        GITHUB_REPOSITORY: "takos-inc/takos-storage",
        GITHUB_SHA: commitSha,
        GH_TOKEN: "synthetic-token",
        GH_REPO: "takos-inc/takos-storage",
        INPUT_RELEASE_TAG: "v0.3.5-rc.1",
        EXPECTED_RELEASE_TAG: "v0.3.5-rc.1",
        EXPECTED_WORKER_SHA256: expectedWorkerSha,
        EXPECTED_MANIFEST_SHA256: expectedManifestSha,
      };

      // Negative control in publish step: command injection in INPUT_RELEASE_TAG fails before `gh`.
      const injectedPublish = runBash(publishScript, {
        ...publishEnv,
        INPUT_RELEASE_TAG: `v0.3.5-rc.1$(touch "${markerFile}")`,
      });
      expect(injectedPublish.exitCode).not.toBe(0);
      expect(existsSync(markerFile)).toBe(false);
      expect(existsSync(ghLog)).toBe(false);

      // Positive control in publish step: valid tag + matching digests proceed to `gh release upload`.
      const validPublish = runBash(publishScript, publishEnv);
      expect(validPublish.exitCode).toBe(0);
      const ghCalls = await readFile(ghLog, "utf8");
      expect(ghCalls).toContain("release create v0.3.5-rc.1");
      expect(ghCalls).toContain("release upload v0.3.5-rc.1");

      // Tampered artifact must fail digest verification before calling `gh`.
      await rm(ghLog, { force: true });
      await writeFile(
        join(workdir, "dist/takosumi-artifact/worker.js"),
        "// tampered\n",
        "utf8",
      );
      const tamperedPublish = runBash(publishScript, publishEnv);
      expect(tamperedPublish.exitCode).not.toBe(0);
      expect(existsSync(ghLog)).toBe(false);
    } finally {
      await rm(workdir, { recursive: true, force: true });
    }
  });
});
