const USERINFO_TIMEOUT_MS = 10_000;
const MAX_USERINFO_BYTES = 64 * 1024;

export type UserInfoFetch = (
  input: RequestInfo | URL,
  init?: RequestInit,
) => Promise<Response>;

/**
 * What the sign-in service said about one access token. Only its own 401 or 403
 * is a refusal. Anything else that is not an answer is "unavailable", which a
 * caller must never report as a missing permission or an ended session.
 */
export type UserInfoReply =
  | { readonly kind: "claims"; readonly claims: unknown }
  | { readonly kind: "refused"; readonly status: 401 | 403 }
  | { readonly kind: "unavailable" };

async function readBoundedJson(response: Response): Promise<unknown> {
  const contentLength = response.headers.get("content-length");
  if (contentLength && Number(contentLength) > MAX_USERINFO_BYTES) return null;

  const reader = response.body?.getReader();
  if (!reader) return null;
  const chunks: Uint8Array[] = [];
  let total = 0;
  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    if (!value) continue;
    total += value.byteLength;
    if (total > MAX_USERINFO_BYTES) {
      await reader.cancel();
      return null;
    }
    chunks.push(value);
  }

  const body = new Uint8Array(total);
  let offset = 0;
  for (const chunk of chunks) {
    body.set(chunk, offset);
    offset += chunk.byteLength;
  }
  try {
    return JSON.parse(new TextDecoder().decode(body));
  } catch {
    return null;
  }
}

/**
 * GET /oauth/userinfo. A momentary failure is tried once more, which is safe
 * because this is a read. Both attempts share one deadline, so a service that
 * hangs is not asked twice and the caller never waits longer than before.
 */
export async function readUserInfo(
  endpoint: string | URL,
  accessToken: string,
  fetchImpl: UserInfoFetch = fetch,
): Promise<UserInfoReply> {
  const signal = AbortSignal.timeout(USERINFO_TIMEOUT_MS);
  // Null means "no answer"; only that is worth a second attempt.
  const attempt = async (): Promise<UserInfoReply | null> => {
    try {
      const response = await fetchImpl(endpoint, {
        method: "GET",
        headers: {
          accept: "application/json",
          authorization: `Bearer ${accessToken}`,
        },
        redirect: "manual",
        signal,
      });
      if (response.status === 200) {
        const claims = await readBoundedJson(response);
        return claims === null ? null : { kind: "claims", claims };
      }
      void response.body?.cancel().catch(() => {});
      if (response.status === 401 || response.status === 403) {
        return { kind: "refused", status: response.status };
      }
      return response.status >= 500 ? null : { kind: "unavailable" };
    } catch {
      return null;
    }
  };
  return (
    (await attempt()) ??
    (signal.aborted ? null : await attempt()) ?? { kind: "unavailable" }
  );
}

/** The sign-in service gave no answer, so this request is neither allowed nor denied. */
export function identityUnavailable(): Response {
  return Response.json(
    { error: "identity_provider_unavailable" },
    { status: 503, headers: { "Retry-After": "5" } },
  );
}
