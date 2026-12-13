/** Explicit local candidate build; never writes the published dist/worker.js. */
import { realpath, writeFile } from "node:fs/promises";
import { basename, dirname, join, resolve } from "node:path";

const args = Bun.argv.slice(2);
const check = args.length === 1 && args[0] === "--check";
const build = args.length === 2 && args[0] === "--out" && !!args[1];
if (!check && !build) {
  throw new Error(
    "usage: bun run scripts/build-object-bucket-worker.ts --check | --out <new-file.mjs>",
  );
}
const result = await Bun.build({
  entrypoints: ["src/worker-object-bucket.ts"],
  target: "browser",
  format: "esm",
  naming: "object-bucket-worker.mjs",
  minify: false,
});
if (
  !result.success ||
  result.outputs.length !== 1 ||
  result.outputs[0]!.size === 0
) {
  for (const log of result.logs) console.error(log);
  throw new Error("ObjectBucket candidate build failed");
}
if (check) {
  console.log("ObjectBucket Worker builds as one nonempty ESM module");
  process.exit(0);
}
const outputPath = resolve(args[1]!);
if (outputPath === resolve("dist/worker.js")) {
  throw new Error("refusing to write the published dist/worker.js");
}
const realParent = await realpath(dirname(outputPath));
if (join(realParent, basename(outputPath)) === resolve("dist/worker.js")) {
  throw new Error("refusing to write the published dist/worker.js");
}
await writeFile(
  outputPath,
  new Uint8Array(await result.outputs[0]!.arrayBuffer()),
  {
    flag: "wx",
  },
);
console.log(outputPath);
