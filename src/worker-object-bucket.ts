/** Opt-in Storage Worker for a fresh ObjectBucket/1.0.0 BUCKET Binding. */
import worker from "./worker.ts";
import type { Env } from "./types.ts";
import {
  createObjectBucketAdapter,
  type ObjectBucketBinding,
} from "./object-bucket-adapter.ts";

export type ObjectBucketEnv = Omit<Env, "BUCKET"> & {
  BUCKET: ObjectBucketBinding;
  /** Set only on the public PKCE WorkerEndpoint installation. */
  APP_ORIGIN_SOURCE?: "worker_endpoint";
};

// The Edge Host routes the assigned HTTPS endpoint to this Worker. Accounts
// registers that same endpoint after Apply and accepts only its exact callback.
// Never infer an issuer, a client, or a public origin from forwarding headers.
function endpointOrigin(request: Request, env: ObjectBucketEnv) {
  if (
    env.APP_ORIGIN_SOURCE !== "worker_endpoint" ||
    env.APP_URL !== undefined ||
    env.OIDC_REDIRECT_URI !== undefined ||
    env.OIDC_CLIENT_SECRET !== undefined ||
    !env.APP_CAPSULE_ID?.trim() ||
    !env.OIDC_OWNER_SUB?.trim()
  )
    return undefined;
  const url = new URL(request.url);
  if (url.protocol !== "https:" || url.username || url.password || url.port)
    return undefined;
  return url.origin;
}

export function createObjectBucketWorker() {
  return {
    fetch(request: Request, env: ObjectBucketEnv): Promise<Response> {
      const origin = endpointOrigin(request, env);
      return worker.fetch(request, {
        ...env,
        ...(origin ? { APP_URL: origin } : {}),
        BUCKET: createObjectBucketAdapter(env.BUCKET),
      });
    },
  };
}

export default createObjectBucketWorker();
