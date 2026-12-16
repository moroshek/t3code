// @effect-diagnostics nodeBuiltinImport:off globalDate:off globalDateInEffect:off -- The offline fixture uses Node resources and real transport time.
import * as NodeAssert from "node:assert/strict";
import * as NodeChildProcess from "node:child_process";
import * as NodeFSP from "node:fs/promises";
import * as NodeNet from "node:net";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import * as NodeSqlite from "node:sqlite";
import { it } from "@effect/vitest";
import { beforeEach, onTestFinished, test, vi } from "vite-plus/test";
import {
  CaptainOwnerIntentHeader,
  CaptainOwnerPath,
  CaptainOwnerReadback,
  EnvironmentId,
  ProviderDriverKind,
  ProviderInstanceId,
  ThreadId,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Redacted from "effect/Redacted";
import * as Schema from "effect/Schema";
import { createCaptainOwnerPickerController } from "../../../web/src/components/chat/CaptainOwnerPickerController.ts";
import { createCaptainPickerSession } from "../../../web/src/components/chat/CaptainPickerSession.ts";
import {
  type CaptainOwnerAttempt,
  type CaptainOwnerJournal,
  type CaptainOwnerSession,
  makeCaptainOwnerBridge,
} from "./CaptainOwnerBridge.ts";
import { makeCaptainStage1 } from "./CaptainPrivateTransport.ts";
import { type CaptainGeneration, makeCaptainProviderSwitch } from "./CaptainProviderSwitch.ts";

const browserOrigin = "https://owner.fixture.invalid";
const origin = {
  seat: "fixture-seat",
  enrollment: "fixture-enrollment",
  environment: EnvironmentId.make("fixture-environment"),
  thread: ThreadId.make("fixture-root"),
  parent: null,
} as const;
const scope = { environmentId: origin.environment, threadId: origin.thread };
const claude = ProviderInstanceId.make("claude-approved");
const codex = ProviderInstanceId.make("codex-approved");
const initial = { provider: "claude", instance: claude, generation: 4 } as const;
const fixtureNow = Date.parse("2026-01-01T00:00:00.000Z");
beforeEach(() => {
  vi.setSystemTime(fixtureNow);
  return () => vi.useRealTimers();
});

const owner = {
  ownerId: "fixture-owner",
  grantId: "fixture-grant",
  sessionId: "fixture-session",
  expiresAt: fixtureNow + 60_000,
  origin,
};

function sqliteJournal(path: string) {
  const db = new NodeSqlite.DatabaseSync(path);
  db.exec(`CREATE TABLE IF NOT EXISTS intent (
    slot INTEGER PRIMARY KEY CHECK (slot = 1),
    id TEXT NOT NULL, generation INTEGER NOT NULL, targetInstanceId TEXT NOT NULL, protocol INTEGER
  )`);
  const journal: CaptainOwnerJournal = {
    read: () =>
      (db.prepare("SELECT id, generation, targetInstanceId, protocol FROM intent").get() as
        | CaptainOwnerAttempt
        | undefined) ?? null,
    reserve: ({ id, generation, targetInstanceId, protocol }) =>
      db
        .prepare("INSERT OR IGNORE INTO intent VALUES (1, ?, ?, ?, ?)")
        .run(id, generation, targetInstanceId, protocol ?? null).changes === 1,
    clear: (id) => {
      db.prepare("DELETE FROM intent WHERE id = ?").run(id);
    },
  };
  return { journal, close: () => db.close() };
}

const decodeReadback = Schema.decodeUnknownSync(CaptainOwnerReadback);

async function fixture() {
  const dir = await NodeFSP.mkdtemp(NodePath.join(NodeOS.tmpdir(), "captain-owner-fixture-"));
  const socketPath = NodePath.join(dir, "cp.sock");
  const dbPath = NodePath.join(dir, "intent.sqlite");
  let store = sqliteJournal(dbPath);
  let binding: CaptainGeneration & { pending: boolean } = { ...initial, pending: false };
  let actual: CaptainGeneration & { model: string } = { ...initial, model: "actual-claude-model" };
  let receipt = 0;
  const receipts = new Set<number>();
  let session: CaptainOwnerSession | null = owner;
  let begin: "normal" | "timeout-before" | "timeout-after" = "normal";
  let quota: "fresh" | "stale" | "wrong-instance" = "fresh";
  let onQuota: (() => Promise<void>) | undefined;
  let dispatched = 0;
  const outcomes = new Map<string, number | "no-reservation">();
  let delayedBegin: ReadonlyArray<unknown> | undefined;
  let began = 0;
  let finished = 0;
  const scanned = Promise.withResolvers<void>();
  const published = Promise.withResolvers<void>();
  let reads = 0;
  let holdReceipt = false;

  const sockets = new Set<NodeNet.Socket>();
  const server = NodeNet.createServer({ allowHalfOpen: true }, (socket) => {
    sockets.add(socket);
    socket.on("close", () => sockets.delete(socket));
    socket.setEncoding("utf8");
    let wire = "";
    socket.on("data", (chunk: string) => {
      wire += chunk;
    });
    socket.on("end", () => {
      const [op, args] = JSON.parse(wire);
      NodeAssert.deepEqual(args.slice(0, 5), Object.values(origin));
      let value: unknown;
      if (op === "binding") {
        value = binding;
        if (++reads === 2) scanned.resolve();
      } else if (op === "owner_outcome") value = outcomes.get(args[10]) ?? "unknown";
      else if (op === "owner_seal") {
        value = outcomes.get(args[10]) ?? "no-reservation";
        outcomes.set(args[10], value as "no-reservation" | number);
      } else if (op === "begin" || op === "owner_begin") {
        began += 1;
        NodeAssert.equal(args[5], binding.generation);
        NodeAssert.equal(binding.pending, false);
        NodeAssert.equal(args[9], "AVAILABLE");
        if (begin === "timeout-before") {
          delayedBegin = args;
          return;
        }
        binding = {
          provider: args[6],
          instance: args[7],
          generation: binding.generation + 1,
          pending: true,
        };
        value = binding.generation;
        if (op === "owner_begin") outcomes.set(args[10], binding.generation);
        if (begin === "timeout-after") return;
      } else {
        NodeAssert.equal(op, "finish");
        NodeAssert.equal(args[7], receipt);
        NodeAssert.equal(binding.pending, true);
        binding = { ...binding, pending: false };
        finished += 1;
        published.resolve();
        value = binding.generation;
      }
      socket.end(JSON.stringify({ value }) + "\n");
    });
  });
  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(socketPath, resolve);
  });
  onTestFinished(async () => {
    store.close();
    for (const socket of sockets) socket.destroy();
    await new Promise<void>((resolve) => server.close(() => resolve()));
    await NodeFSP.rm(dir, { recursive: true, force: true });
  });
  const stage1 = makeCaptainStage1({
    socketPath,
    config: {
      origin,
      initial,
      controllerCredential: Redacted.make("synthetic-private-controller"),
      receiptKey: Redacted.make("synthetic-private-receipt"),
    },
    selections: {
      claude: { instanceId: claude, model: "configured-claude-model" },
      codex: { instanceId: codex, model: "configured-codex-model" },
    },
    readQuota: (route) =>
      Effect.promise(async () => {
        await onQuota?.();
        return {
          ...route,
          instance: quota === "wrong-instance" ? claude : route.instance,
          observedAt: new Date(fixtureNow - (quota === "stale" ? 60_000 : 0)).toISOString(),
          state: "AVAILABLE" as const,
        };
      }),
  });
  const captain = makeCaptainProviderSwitch(stage1.config, {
    withLock: (effect) => effect,
    readEffective: Effect.sync(() => ({
      instance: actual.instance,
      driver: ProviderDriverKind.make(actual.provider === "claude" ? "claudeAgent" : "codex"),
      model: actual.model,
      busy: false,
      hasLiveSession: false,
    })),
    isCurrentCredential: () => Effect.succeed(false),
    commandState: ({ generation }) =>
      Effect.sync(() => (receipt === generation ? ("recorded" as const) : ("absent" as const))),
    hasSwitchReceipt: ({ generation }) =>
      Effect.sync(() => !holdReceipt && receipts.has(generation)),
    apply: (target, selection) =>
      Effect.sync(() => {
        dispatched += 1;
        actual = { ...target, model: selection.model };
        receipt = target.generation;
        receipts.add(receipt);
      }),
  });
  const stage = stage1.bind(captain);
  function bridge() {
    return makeCaptainOwnerBridge(stage.ownerController, {
      ownerId: owner.ownerId,
      browserOrigin,
      journal: store.journal,
      authenticate: async (request) =>
        request.headers.get("authorization") === "Bearer synthetic-owner" ? session : null,
    })!;
  }
  let handle = bridge();
  return {
    stage,
    captain,
    listener: stage1.bind(captain),
    scanned: scanned.promise,
    published: published.promise,
    holdReceipt(value: boolean) {
      holdReceipt = value;
    },
    request: (path = CaptainOwnerPath, init: RequestInit = {}, identity = "synthetic-owner") => {
      const headers = new Headers(init.headers);
      headers.set("authorization", `Bearer ${identity}`);
      if (init.method === "POST" && !headers.has("origin")) headers.set("origin", browserOrigin);
      return handle(new Request(browserOrigin + path, { ...init, headers }));
    },
    restartBridge() {
      const attempt = store.journal.read();
      store.close();
      const readByFreshProcess = NodeChildProcess.execFileSync(
        process.execPath,
        [
          "-e",
          `
        const { DatabaseSync } = require("node:sqlite")
        const db = new DatabaseSync(process.argv[1], { readOnly: true })
        console.log(JSON.stringify(db.prepare(
          "SELECT id, generation, targetInstanceId, protocol FROM intent"
        ).get() ?? null))
      `,
          dbPath,
        ],
        { encoding: "utf8" },
      );
      NodeAssert.deepEqual(
        JSON.parse(readByFreshProcess),
        attempt === null ? null : { ...attempt },
      );
      store = sqliteJournal(dbPath);
      handle = bridge();
    },
    attempt: () => store.journal.read(),
    reserveLegacyAttempt: () =>
      store.journal.reserve({ id: "old-unkeyed-attempt", generation: 4, targetInstanceId: codex }),
    delayedBegin: () => delayedBegin,
    setSession(value: CaptainOwnerSession | null) {
      session = value;
    },
    setBegin(value: typeof begin) {
      begin = value;
    },
    setQuota(value: typeof quota) {
      quota = value;
    },
    setQuotaGate(value: typeof onQuota) {
      onQuota = value;
    },
    setActual(value: typeof actual) {
      actual = value;
    },
    counts: () => ({ began, dispatched, finished }),
  };
}

type Fixture = Awaited<ReturnType<typeof fixture>>;
function submit(
  f: Fixture,
  intent: string | null,
  body: unknown = { targetInstanceId: codex },
  headers?: RequestInit["headers"],
) {
  const values = new Headers(headers);
  if (!values.has("content-type")) values.set("content-type", "application/json");
  if (intent !== null) values.set(CaptainOwnerIntentHeader, intent);
  return f.request(CaptainOwnerPath, {
    method: "POST",
    headers: values,
    body: JSON.stringify(body),
  });
}

it.live(
  "dormant without owner channel and validates the exact owner, request, target and offer",
  () =>
    Effect.gen(function* () {
      const f = yield* Effect.promise(async () => fixture());
      NodeAssert.equal(makeCaptainOwnerBridge(f.stage.ownerController), undefined);
      for (const identity of ["provider", "peer", "full-access-mcp", "app-thread-id", "model"]) {
        NodeAssert.equal(
          (yield* Effect.promise(async () => f.request(CaptainOwnerPath, {}, identity))).status,
          403,
        );
      }
      yield* Effect.flip(f.captain.readThread(Redacted.make("synthetic-owner")));
      for (const changed of [
        { ownerId: "other-owner" },
        { expiresAt: fixtureNow - 1 },
        { origin: { ...origin, enrollment: "wrong-enrollment" } },
        { origin: { ...origin, seat: "wrong-seat" } },
        { origin: { ...origin, environment: EnvironmentId.make("wrong-environment") } },
        { origin: { ...origin, thread: ThreadId.make("wrong-thread") } },
        {
          origin: { ...origin, parent: "fixture-root" },
        } as unknown as Partial<CaptainOwnerSession>,
      ]) {
        f.setSession({ ...owner, ...changed });
        NodeAssert.equal((yield* Effect.promise(async () => f.request())).status, 403);
      }
      f.setSession(owner);
      NodeAssert.equal(
        (yield* Effect.promise(async () => f.request(CaptainOwnerPath + "?thread=other"))).status,
        404,
      );
      NodeAssert.equal(
        (yield* Effect.promise(async () => f.request(CaptainOwnerPath + "/resume"))).status,
        404,
      );
      NodeAssert.equal(
        (yield* Effect.promise(async () => f.request(CaptainOwnerPath, { method: "PUT" }))).status,
        405,
      );
      const first = yield* Effect.promise(async () => f.request());
      NodeAssert.equal(first.headers.get("cache-control"), "no-store");
      NodeAssert.deepEqual(yield* Effect.promise(async () => first.json()), {
        scope,
        status: "active",
        route: { instanceId: claude, generation: 4, model: "actual-claude-model" },
        eligibleInstances: [{ instanceId: codex, label: "Codex" }],
        priorIntentSettled: true,
      });
      const latest = (yield* Effect.promise(async () => f.request())).headers.get(
        CaptainOwnerIntentHeader,
      );
      NodeAssert.ok(latest);
      NodeAssert.equal(
        (yield* Effect.promise(async () => submit(f, first.headers.get(CaptainOwnerIntentHeader))))
          .status,
        409,
      );
      NodeAssert.equal((yield* Effect.promise(async () => submit(f, null))).status, 409);
      NodeAssert.equal(
        (yield* Effect.promise(async () => submit(f, latest, { targetInstanceId: "elsewhere" })))
          .status,
        409,
      );
      NodeAssert.equal(
        (yield* Effect.promise(async () => submit(f, latest, { targetInstanceId: claude }))).status,
        409,
      );
      NodeAssert.equal(
        (yield* Effect.promise(async () =>
          submit(f, latest, { targetInstanceId: codex, generation: 4 }),
        )).status,
        400,
      );
      NodeAssert.equal(
        (yield* Effect.promise(async () =>
          submit(f, latest, { targetInstanceId: "x".repeat(1024) }),
        )).status,
        400,
      );
      NodeAssert.equal(
        (yield* Effect.promise(async () =>
          submit(f, latest, undefined, { "content-type": "text/plain" }),
        )).status,
        415,
      );
      NodeAssert.equal(
        (yield* Effect.promise(async () =>
          submit(f, latest, undefined, { origin: "https://elsewhere.invalid" }),
        )).status,
        403,
      );
      f.setSession({ ...owner, sessionId: "different-session" });
      NodeAssert.equal((yield* Effect.promise(async () => submit(f, latest))).status, 409);
      f.setSession({ ...owner, grantId: "replacement-grant" });
      NodeAssert.equal((yield* Effect.promise(async () => submit(f, latest))).status, 409);
      f.setSession(null);
      NodeAssert.equal((yield* Effect.promise(async () => submit(f, latest))).status, 403);
      f.setSession(owner);
      NodeAssert.deepEqual(f.counts(), { began: 0, dispatched: 0, finished: 0 });

      const result = yield* Effect.promise(async () => submit(f, latest));
      NodeAssert.deepEqual(yield* Effect.promise(async () => result.json()), {
        scope,
        status: "reserved",
        reservation: { instanceId: codex, generation: 5 },
      });
      NodeAssert.equal((yield* Effect.promise(async () => submit(f, latest))).status, 409);
      NodeAssert.equal(
        (yield* Effect.promise(async () => f.request())).headers.has(CaptainOwnerIntentHeader),
        true,
      );
      NodeAssert.deepEqual(f.counts(), { began: 1, dispatched: 1, finished: 1 });
    }),
);

it.live.each(["dispatch", "restart"] as const)(
  "private reconciliation publishes a settled receipt after %s without a second begin",
  (when) =>
    Effect.gen(function* () {
      const f = yield* Effect.promise(async () => fixture());
      if (when === "dispatch") {
        yield* f.listener.reconcilePending.pipe(Effect.forkScoped);
        yield* Effect.promise(() => f.scanned);
      }
      f.holdReceipt(true);
      NodeAssert.equal((yield* f.stage.adapter.switchTo("codex")).status, "pending");
      NodeAssert.deepEqual(f.counts(), { began: 1, dispatched: 1, finished: 0 });
      f.holdReceipt(false);
      if (when === "restart") yield* f.listener.reconcilePending.pipe(Effect.forkScoped);
      yield* Effect.promise(() => f.published).pipe(Effect.timeout("5 seconds"));
      NodeAssert.equal((yield* f.stage.adapter.ownerRead()).status, "active");
      NodeAssert.deepEqual(f.counts(), { began: 1, dispatched: 1, finished: 1 });
    }).pipe(Effect.scoped),
);

it.live(
  "post-reservation timeout survives bridge restart and only private reconciliation advances it",
  () =>
    Effect.gen(function* () {
      const f = yield* Effect.promise(async () => fixture());
      const offer = (yield* Effect.promise(async () => f.request())).headers.get(
        CaptainOwnerIntentHeader,
      );
      f.setBegin("timeout-after");
      const timedOut = yield* Effect.promise(async () => submit(f, offer));
      NodeAssert.equal(timedOut.status, 503);
      NodeAssert.deepEqual(yield* Effect.promise(async () => timedOut.json()), {});
      f.restartBridge();
      const attempt = f.attempt();
      NodeAssert.ok(attempt);
      NodeAssert.equal(yield* f.stage.adapter.ownerAttemptOutcome(attempt), 5);
      NodeAssert.equal(yield* f.stage.adapter.sealOwnerAttempt(attempt), 5);
      NodeAssert.equal((yield* Effect.promise(async () => submit(f, offer))).status, 409);
      const pending = yield* Effect.promise(async () => f.request());
      NodeAssert.equal(pending.headers.has(CaptainOwnerIntentHeader), false);
      NodeAssert.deepEqual(yield* Effect.promise(async () => pending.json()), {
        scope,
        status: "pending",
        reservation: { instanceId: codex, generation: 5 },
      });
      NodeAssert.deepEqual(f.counts(), { began: 1, dispatched: 0, finished: 0 });
      yield* f.stage.adapter.resumePending;
      const committed = yield* Effect.promise(async () => f.request());
      NodeAssert.ok(committed.headers.get(CaptainOwnerIntentHeader));
      const snapshot = decodeReadback(yield* Effect.promise(async () => committed.json()));
      NodeAssert.equal(snapshot.status, "active");
      NodeAssert.deepEqual(snapshot.route, {
        instanceId: codex,
        generation: 5,
        model: "configured-codex-model",
      });
      NodeAssert.deepEqual(f.counts(), { began: 1, dispatched: 1, finished: 1 });
    }),
);

it.live("same-generation recovery requires an explicit CP no-reservation seal after restart", () =>
  Effect.gen(function* () {
    const f = yield* Effect.promise(async () => fixture());
    const offer = (yield* Effect.promise(async () => f.request())).headers.get(
      CaptainOwnerIntentHeader,
    );
    f.setBegin("timeout-before");
    NodeAssert.equal((yield* Effect.promise(async () => submit(f, offer))).status, 503);
    const attempt = f.attempt();
    NodeAssert.ok(attempt);
    NodeAssert.notEqual(attempt.id, offer);
    NodeAssert.deepEqual(
      f
        .delayedBegin()
        ?.slice(5)
        .filter((_, i) => i !== 3),
      [4, "codex", codex, "AVAILABLE", attempt.id],
    );
    f.restartBridge();
    const withheld = yield* Effect.promise(async () => f.request());
    NodeAssert.equal(withheld.headers.has(CaptainOwnerIntentHeader), false);
    NodeAssert.deepEqual(yield* Effect.promise(async () => withheld.json()), {
      scope,
      status: "unavailable",
    });
    NodeAssert.equal((yield* Effect.promise(async () => submit(f, offer))).status, 409);
    NodeAssert.deepEqual(f.attempt(), attempt);
    NodeAssert.equal(yield* f.stage.adapter.sealOwnerAttempt(attempt), "no-reservation");
    const recovered = yield* Effect.promise(async () => f.request());
    NodeAssert.ok(recovered.headers.get(CaptainOwnerIntentHeader));
    const active = decodeReadback(yield* Effect.promise(async () => recovered.json()));
    NodeAssert.equal(active.status, "active");
    NodeAssert.equal(active.route.generation, 4);
    NodeAssert.equal(f.attempt(), null);
    NodeAssert.deepEqual(f.counts(), { began: 1, dispatched: 0, finished: 0 });
  }),
);

it.live("a legacy journal entry remains fenced at the same generation", () =>
  Effect.gen(function* () {
    const f = yield* Effect.promise(async () => fixture());
    NodeAssert.equal(f.reserveLegacyAttempt(), true);
    f.restartBridge();
    const attempt = f.attempt();
    NodeAssert.ok(attempt);
    yield* Effect.flip(f.stage.adapter.sealOwnerAttempt(attempt));
    const withheld = yield* Effect.promise(async () => f.request());
    NodeAssert.equal(withheld.headers.get(CaptainOwnerIntentHeader), null);
    NodeAssert.deepEqual(yield* Effect.promise(async () => withheld.json()), {
      scope,
      status: "unavailable",
    });
    NodeAssert.deepEqual(f.attempt(), attempt);
    NodeAssert.deepEqual(f.counts(), { began: 0, dispatched: 0, finished: 0 });
  }),
);

test("revocation during preflight and concurrent replay cannot enter private begin", async () => {
  const f = await fixture();
  const offer = (await f.request()).headers.get(CaptainOwnerIntentHeader);
  let entered!: () => void;
  let release!: () => void;
  const atQuota = new Promise<void>((resolve) => {
    entered = resolve;
  });
  const gate = new Promise<void>((resolve) => {
    release = resolve;
  });
  f.setQuotaGate(() => {
    entered();
    return gate;
  });
  const first = submit(f, offer);
  await atQuota;
  NodeAssert.equal((await submit(f, offer)).status, 409);
  NodeAssert.deepEqual(await (await f.request()).json(), { scope, status: "unavailable" });
  f.setSession(null);
  release();
  NodeAssert.equal((await first).status, 403);
  f.setSession(owner);
  f.setQuotaGate(undefined);
  NodeAssert.ok((await f.request()).headers.get(CaptainOwnerIntentHeader));
  NodeAssert.deepEqual(f.counts(), { began: 0, dispatched: 0, finished: 0 });
});

test("picker readback distinguishes lost refusal and lost success and never resubmits", async () => {
  const f = await fixture();
  const controller = createCaptainOwnerPickerController(scope, async (path, init) => {
    const reply = await f.request(path, init);
    if (init.method === "POST") throw new Error("fixture dropped browser reply");
    return reply;
  });
  const picker = createCaptainPickerSession(controller);
  await picker.refresh();
  NodeAssert.equal(picker.getSnapshot().status, "ready");
  f.setQuota("stale");
  await picker.select(codex);
  NodeAssert.equal(picker.getSnapshot().status, "refused");
  NodeAssert.equal(picker.getSnapshot().committed?.instanceId, claude);
  NodeAssert.equal(picker.getSnapshot().choices.length, 0);
  NodeAssert.equal(f.counts().began, 0);
  f.setQuota("fresh");
  await picker.refresh();
  await picker.select(codex);
  NodeAssert.equal(picker.getSnapshot().status, "ready");
  NodeAssert.equal(picker.getSnapshot().committed?.instanceId, codex);
  NodeAssert.equal(f.counts().began, 1);
});

test("disagreeing canonical route or invalid quota yields no offer", async () => {
  const f = await fixture();
  f.setQuota("wrong-instance");
  NodeAssert.equal((await f.request()).headers.has(CaptainOwnerIntentHeader), false);
  f.setActual({ provider: "codex", instance: codex, generation: 4, model: "other" });
  NodeAssert.deepEqual(await (await f.request()).json(), { scope, status: "unavailable" });
});

it.live("a current offer cannot move a root that has since changed generation", () =>
  Effect.gen(function* () {
    const f = yield* Effect.promise(async () => fixture());
    const offer = (yield* Effect.promise(async () => f.request())).headers.get(
      CaptainOwnerIntentHeader,
    );
    yield* f.stage.adapter.switchTo("codex");
    yield* f.stage.adapter.switchTo("claude");
    const stale = yield* Effect.promise(async () => submit(f, offer));
    NodeAssert.deepEqual(yield* Effect.promise(async () => stale.json()), {
      scope,
      status: "refused",
    });
    NodeAssert.deepEqual(f.counts(), { began: 2, dispatched: 2, finished: 2 });
    const snapshot = decodeReadback(yield* Effect.promise(async () => (await f.request()).json()));
    NodeAssert.equal(snapshot.status, "active");
    NodeAssert.equal(snapshot.route.generation, 6);
  }),
);
