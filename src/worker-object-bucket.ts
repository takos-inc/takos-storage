/** Opt-in Storage Worker for a fresh ObjectBucket/1.0.0 BUCKET Binding. */
import worker from "./worker.ts";
import type { Env } from "./types.ts";
import {
  createObjectBucketAdapter,
  type ObjectBucketBinding,
} from "./object-bucket-adapter.ts";

export type ObjectBucketEnv = Omit<Env, "BUCKET"> & {
  BUCKET: ObjectBucketBinding;
};

export function createObjectBucketWorker() {
  return {
    fetch(request: Request, env: ObjectBucketEnv): Promise<Response> {
      return worker.fetch(request, {
        ...env,
        BUCKET: createObjectBucketAdapter(env.BUCKET),
      });
    },
  };
}

export default createObjectBucketWorker();
