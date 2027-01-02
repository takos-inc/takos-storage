// takos-secret-scan: synthetic — local issuer responses, session material and bucket only.
import { afterEach, describe, expect, spyOn, test } from "bun:test";
import { createStorageWorker } from "./worker.ts";
import type { Env } from "./types.ts";

const origin = "https://storage.example";
const issuer = "https://accounts.example";
const callbackPath = "/api/auth/callback/takos";
const browser = { accept: "text/html,application/xhtml+xml,*/*;q=0.8" };
const member = {
  sub: "same-user",
  takosumi: { capsule_id: "app-storage", app_role: "member" },
};

type Reply = () => Response | Promise<Response>;
const answer =
  (body: unknown, status = 200): Reply =>
  () =>
    Response.json(body, { status });
const outages: Array<[string, Reply]> = [
  ["500", () => new Response("error", { status: 500 })],
  ["503", () => new Response("unavailable", { status: 503 })],
  ["429", () => new Response("slow down", { status: 429 })],
  ["a redirect", () => new Response(null, { status: 302 })],
  ["a 200 that is not JSON", () => new Response("<html>gateway</html>")],
  ["a 200 without a person", answer({})],
  [
    "a dropped connection",
    () => Promise.reject(new TypeError("connection reset")),
  ],
  [
    "a body that breaks off",
    () =>
      new Response(
        new ReadableStream({
          start(controller) {
            controller.enqueue(new TextEncoder().encode('{"sub":'));
            controller.error(new TypeError("connection reset"));
          },
        }),
      ),
  ],
];

const cleanups: Array<() => void> = [];
afterEach(() => {
  for (const cleanup of cleanups.splice(0)) cleanup();
});

/** The sign-in service. Queued replies go first, then the standing reply. */
function service() {
  const state = {
    userinfo: answer(member),
    token: answer({ access_token: "synthetic-access" }),
    queue: [] as Reply[],
    userinfoCalls: 0,
    tokenCalls: 0,
  };
  const mock = spyOn(globalThis, "fetch").mockImplementation(
    Object.assign(
      async (input: RequestInfo | URL) => {
        if (String(input) === `${issuer}/oauth/token`) {
          state.tokenCalls++;
          return state.token();
        }
        expect(String(input)).toBe(`${issuer}/oauth/userinfo`);
        state.userinfoCalls++;
        return (state.queue.shift() ?? state.userinfo)();
      },
      { preconnect: globalThis.fetch.preconnect },
    ),
  );
  cleanups.push(() => mock.mockRestore());
  return state;
}

function setup() {
  const effects: string[] = [];
  const stored = { size: 3, uploaded: new Date(0), httpEtag: '"revision"' };
  const env: Env = {
    APP_URL: origin,
    OIDC_ISSUER_URL: issuer,
    OIDC_CLIENT_ID: "fixture-client",
    APP_SESSION_SECRET: "synthetic-outage-session-secret",
    APP_CAPSULE_ID: "app-storage",
    BUCKET: {
      async head(key) {
        effects.push("head");
        return { key, ...stored };
      },
      async get() {
        effects.push("get");
        return null;
      },
      async list() {
        effects.push("list");
        return { objects: [], truncated: false };
      },
      async put(key) {
        effects.push("put");
        return { key, ...stored };
      },
      async delete() {
        effects.push("delete");
      },
    },
  };
  const worker = createStorageWorker();
  const send = (path: string, init?: RequestInit, config = env) =>
    worker.fetch(new Request(`${origin}${path}`, init), config);
  const begin = async () => {
    const login = await send("/api/auth/login");
    const state = new URL(login.headers.get("location")!).searchParams.get(
      "state",
    )!;
    return {
      path: `${callbackPath}?code=fixture-code&state=${encodeURIComponent(state)}`,
      cookie: login.headers.getSetCookie()[0]!.split(";", 1)[0]!,
    };
  };
  const finish = async (headers: Record<string, string> = {}, config = env) => {
    const { path, cookie } = await begin();
    return send(path, { headers: { ...headers, cookie } }, config);
  };
  const signIn = async () => {
    const response = await finish();
    expect(response.status).toBe(302);
    return response.headers
      .getSetCookie()
      .find((line) => line.startsWith("takos_app_session="))!
      .split(";", 1)[0]!;
  };
  return { env, effects, send, begin, finish, signIn };
}

const upload = (cookie: string): RequestInit => ({
  method: "PUT",
  headers: { cookie, origin, "if-none-match": "*" },
  body: "new",
});

async function expectUnavailable(response: Response) {
  expect(response.status).toBe(503);
  expect(await response.json()).toEqual({
    error: "identity_provider_unavailable",
  });
  expect(Number(response.headers.get("retry-after"))).toBeGreaterThan(0);
  expect(response.headers.get("set-cookie")).toBeNull();
}

describe("private Drive while the sign-in service fails", () => {
  test("one momentary failure is hidden: the upload is stored once", async () => {
    const accounts = service();
    const f = setup();
    const cookie = await f.signIn();
    const momentary = [
      "500",
      "503",
      "a 200 that is not JSON",
      "a dropped connection",
      "a body that breaks off",
    ];
    for (const [name, failure] of outages) {
      if (!momentary.includes(name)) continue;
      f.effects.length = 0;
      accounts.queue = [failure];
      accounts.userinfoCalls = 0;
      const response = await f.send("/api/drive/file/new.txt", upload(cookie));
      expect(response.status).toBe(201);
      expect(f.effects).toEqual(["put"]);
      expect(accounts.userinfoCalls).toBe(2);
    }
  });

  test.each(outages)(
    "%s is a retryable 503, never a denial, and the same session works again",
    async (_name, failure) => {
      const accounts = service();
      const f = setup();
      const cookie = await f.signIn();
      accounts.userinfo = failure;
      for (const [path, init] of [
        ["/api/drive/list", { headers: { cookie } }],
        ["/api/drive/file/new.txt", upload(cookie)],
      ] as const) {
        accounts.userinfoCalls = 0;
        await expectUnavailable(await f.send(path, init));
        expect(accounts.userinfoCalls).toBeLessThanOrEqual(2);
      }
      expect(f.effects).toEqual([]);
      accounts.userinfo = answer(member);
      expect(
        (await f.send("/api/drive/list", { headers: { cookie } })).status,
      ).toBe(200);
    },
  );

  test("a service that hangs is asked once and costs one deadline", async () => {
    const accounts = service();
    const f = setup();
    const cookie = await f.signIn();
    const deadline = new AbortController();
    const timeout = spyOn(AbortSignal, "timeout").mockReturnValue(
      deadline.signal,
    );
    cleanups.push(() => timeout.mockRestore());
    accounts.userinfoCalls = 0;
    accounts.userinfo = () =>
      new Promise((_, reject) => {
        deadline.signal.addEventListener("abort", () =>
          reject(deadline.signal.reason as Error),
        );
        queueMicrotask(() => deadline.abort());
      });
    await expectUnavailable(
      await f.send("/api/drive/list", { headers: { cookie } }),
    );
    expect(accounts.userinfoCalls).toBe(1);
    expect(timeout.mock.calls).toEqual([[10_000]]);
  });

  test("the second attempt shares the first one's deadline", async () => {
    const accounts = service();
    const f = setup();
    const cookie = await f.signIn();
    const timeout = spyOn(AbortSignal, "timeout");
    cleanups.push(() => timeout.mockRestore());
    accounts.userinfo = outages[1]![1];
    await expectUnavailable(
      await f.send("/api/drive/list", { headers: { cookie } }),
    );
    expect(timeout).toHaveBeenCalledTimes(1);
  });

  test.each([
    [401, 401, "reauthentication_required", true],
    [403, 403, "app_membership_required", false],
  ] as const)(
    "a real %i refusal takes effect at once, without a second attempt",
    async (upstream, status, error, clears) => {
      const accounts = service();
      const f = setup();
      const cookie = await f.signIn();
      accounts.userinfo = answer({}, upstream);
      accounts.userinfoCalls = 0;
      const response = await f.send("/api/drive/list", { headers: { cookie } });
      expect(response.status).toBe(status);
      expect(await response.json()).toEqual({ error });
      expect(response.headers.has("set-cookie")).toBe(clears);
      expect(accounts.userinfoCalls).toBe(1);
      expect(f.effects).toEqual([]);
    },
  );
});

describe("the sign-in callback", () => {
  test("a momentary UserInfo failure still signs the person in, with one code exchange", async () => {
    const accounts = service();
    const f = setup();
    accounts.queue = [outages[1]![1]];
    expect((await f.finish(browser)).status).toBe(302);
    expect(accounts.userinfoCalls).toBe(2);
    expect(accounts.tokenCalls).toBe(1);
  });

  test("a failed code exchange is never repeated, and a hang is bounded", async () => {
    const accounts = service();
    const f = setup();
    const timeout = spyOn(AbortSignal, "timeout");
    cleanups.push(() => timeout.mockRestore());
    accounts.token = outages[1]![1];
    const response = await f.finish();
    expect(response.status).toBe(502);
    expect(await response.json()).toEqual({ error: "oauth_exchange_failed" });
    expect(accounts.tokenCalls).toBe(1);
    expect(accounts.userinfoCalls).toBe(0);
    expect(timeout.mock.calls).toEqual([[10_000]]);
  });

  const failures: Array<{
    name: string;
    status: number;
    error: string;
    en: string;
    ja: string;
    arrange: (accounts: ReturnType<typeof service>) => void;
    expired?: boolean;
  }> = [
    {
      name: "an expired state",
      status: 400,
      error: "invalid_oauth_state",
      en: "Sign-in didn't finish",
      ja: "サインインが完了しませんでした",
      arrange: () => {},
      expired: true,
    },
    {
      name: "a failed exchange",
      status: 502,
      error: "oauth_exchange_failed",
      en: "Couldn't confirm your sign-in",
      ja: "サインインを確認できませんでした",
      arrange: (accounts) => {
        accounts.token = outages[1]![1];
      },
    },
    {
      name: "a UserInfo outage",
      status: 502,
      error: "oauth_userinfo_failed",
      en: "Couldn't confirm your sign-in",
      ja: "サインインを確認できませんでした",
      arrange: (accounts) => {
        accounts.userinfo = outages[1]![1];
      },
    },
    {
      name: "a malformed app claim",
      status: 403,
      error: "invalid_app_claim",
      en: "You don't have access to this drive.",
      ja: "このドライブへのアクセス権がありません。",
      arrange: (accounts) => {
        accounts.userinfo = answer({ sub: "u", takosumi: "malformed" });
      },
    },
    {
      name: "an account of another app",
      status: 403,
      error: "app_access_denied",
      en: "You don't have access to this drive.",
      ja: "このドライブへのアクセス権がありません。",
      arrange: (accounts) => {
        accounts.userinfo = answer({
          sub: "u",
          takosumi: { capsule_id: "another-app" },
        });
      },
    },
  ];

  test.each(failures)(
    "$name: a page with a way forward for browsers, the same JSON for programs",
    async (failure) => {
      const accounts = service();
      const f = setup();
      failure.arrange(accounts);
      const attempt = async (headers: Record<string, string>) => {
        const { path, cookie } = await f.begin();
        const now = Date.now();
        const clock = spyOn(Date, "now").mockReturnValue(
          now + (failure.expired ? 601_000 : 0),
        );
        try {
          return await f.send(path, { headers: { ...headers, cookie } });
        } finally {
          clock.mockRestore();
        }
      };

      const programs: Array<Record<string, string>> = [
        {},
        { accept: "*/*" },
        { accept: "application/json" },
      ];
      let cleared: string | null = null;
      for (const headers of programs) {
        const response = await attempt(headers);
        expect(response.status).toBe(failure.status);
        expect(await response.json()).toEqual({ error: failure.error });
        cleared = response.headers.get("set-cookie");
      }

      for (const [language, lang, title, again] of [
        ["ja,en-US;q=0.9", "ja", failure.ja, "もう一度サインイン"],
        ["ja-JP", "ja", failure.ja, "もう一度サインイン"],
        ["en-US,ja;q=0.5", "en", failure.en, "Sign in again"],
        ["", "en", failure.en, "Sign in again"],
      ] as const) {
        const response = await attempt({
          ...browser,
          "accept-language": language,
        });
        expect(response.status).toBe(failure.status);
        expect(response.headers.get("content-type")).toContain("text/html");
        expect(response.headers.get("cache-control")).toBe("no-store");
        expect(response.headers.get("referrer-policy")).toBe("no-referrer");
        expect(response.headers.get("content-security-policy")).toContain(
          "default-src 'none'",
        );
        expect(response.headers.get("set-cookie")).toBe(cleared);
        const page = await response.text();
        expect(page).toContain(`<html lang="${lang}">`);
        expect(page).toContain(`<h1>${title}</h1>`);
        expect(page).toContain(`<a href="/api/auth/login">${again}</a>`);
        expect(page).not.toContain(failure.error);
      }
    },
  );

  test("nothing from the address reaches the page", async () => {
    service();
    const f = setup();
    const hostile = encodeURIComponent('"><script>alert(1)</script>');
    const response = await f.send(
      `${callbackPath}?error=${hostile}&error_description=${hostile}&state=${hostile}&code=${hostile}`,
      { headers: { ...browser, "accept-language": 'ja"><script>' } },
    );
    expect(response.status).toBe(400);
    const page = await response.text();
    expect(page).not.toContain("<script");
    expect(page).not.toContain("alert(1)");
  });
});

describe("Interface credentials while the sign-in service fails", () => {
  const surfaces = [
    {
      path: "/o?prefix=",
      scope: "storage.object.list",
      audience: `${origin}/o`,
      init: {},
    },
    {
      path: "/mcp",
      scope: "mcp.invoke",
      audience: `${origin}/mcp`,
      init: {
        method: "POST",
        body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "ping" }),
      },
    },
  ];

  test.each(surfaces)("$path", async ({ path, scope, audience, init }) => {
    const accounts = service();
    const f = setup();
    const valid = answer({
      token_use: "interface_oauth",
      sub: "principal",
      aud: audience,
      scope,
      takosumi: {
        capsule_id: "app-storage",
        interface_id: "interface",
        interface_binding_id: "binding",
        interface_resolved_revision: 1,
      },
    });
    const call = () =>
      f.send(path, {
        ...init,
        headers: {
          authorization: "Bearer taksrv_synthetic",
          "content-type": "application/json",
        },
      });

    accounts.userinfo = valid;
    accounts.queue = [outages[1]![1]];
    expect((await call()).status).toBe(200);
    for (const [, failure] of outages.filter(
      ([name]) => name !== "a 200 without a person",
    )) {
      accounts.userinfo = failure;
      await expectUnavailable(await call());
    }
    for (const status of [401, 403]) {
      accounts.userinfo = answer({}, status);
      accounts.userinfoCalls = 0;
      expect((await call()).status).toBe(401);
      expect(accounts.userinfoCalls).toBe(1);
    }
  });
});
