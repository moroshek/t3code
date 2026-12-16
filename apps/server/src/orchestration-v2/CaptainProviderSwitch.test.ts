import * as NodeAssert from "node:assert/strict";
import { expect, it } from "@effect/vitest";
import {
  EnvironmentId,
  ProviderDriverKind,
  ProviderInstanceId,
  ThreadId,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Semaphore from "effect/Semaphore";
import * as Redacted from "effect/Redacted";

import { dispatchCaptainClaim } from "../mcp/CaptainClaimDispatch.ts";
import { McpInvocationContext } from "../mcp/McpInvocationContext.ts";
import { makeCaptainCpAdapter, type CaptainCpCalls } from "./CaptainCpAdapter.ts";
import { makeCaptainStage1 } from "./CaptainPrivateTransport.ts";
import { CaptainSwitchError, makeCaptainProviderSwitch } from "./CaptainProviderSwitch.ts";

const origin = {
  seat: "synthetic-seat",
  enrollment: "synthetic-enrollment",
  environment: EnvironmentId.make("synthetic-environment"),
  thread: ThreadId.make("synthetic-thread"),
  parent: null,
} as const;
const initial = {
  generation: 1,
  provider: "claude",
  instance: ProviderInstanceId.make("one"),
} as const;
const target = {
  generation: 2,
  provider: "codex",
  instance: ProviderInstanceId.make("two"),
} as const;
const selection = { instanceId: target.instance, model: "fake" };
const credential = Redacted.make("synthetic-stage1-credential");

it("rejects invalid deployment input before constructing a captain transport", () => {
  const input = {
    socketPath: "/run/fixture/captain.sock",
    config: {
      origin,
      initial,
      receiptKey: Redacted.make("synthetic-receipt-key"),
      controllerCredential: credential,
    },
    selections: { claude: { instanceId: initial.instance, model: "fake" }, codex: selection },
    readQuota: () => Effect.succeed(null),
  };
  expect(makeCaptainStage1(input).config.routes).toEqual({
    claude: initial.instance,
    codex: target.instance,
  });
  expect(() => makeCaptainStage1({ ...input, socketPath: "relative/bridge.sock" })).toThrow(
    "fixed absolute Unix socket path",
  );
  expect(() =>
    makeCaptainStage1({
      ...input,
      selections: { ...input.selections, codex: input.selections.claude },
    }),
  ).toThrow("two distinct approved routes");
  expect(() =>
    makeCaptainStage1({
      ...input,
      config: { ...input.config, initial: { ...initial, instance: target.instance } },
    }),
  ).toThrow("matching initial generation");
  expect(() =>
    makeCaptainStage1({
      ...input,
      config: { ...input.config, receiptKey: credential },
    }),
  ).toThrow("separate receipt and controller credentials");
});

function fixture(outcome: "failed" | "ambiguous" | "accepted", hasReceipt = false) {
  let binding: typeof origin & typeof target & { phase: "pending" | "active" } = {
    ...origin,
    ...target,
    phase: "pending",
  };
  let actual = {
    instance: initial.instance,
    driver: ProviderDriverKind.make("claudeAgent"),
    busy: false,
    hasLiveSession: true,
  };
  let settled = false;
  let dispatches = 0;
  const captain = makeCaptainProviderSwitch(
    {
      origin,
      initial,
      routes: { claude: initial.instance, codex: target.instance },
      receiptKey: Redacted.make("synthetic-fixture-receipt-key"),
      controllerCredential: credential,
      readReservation: () => Effect.sync(() => binding),
    },
    {
      withLock: (effect) => effect,
      readEffective: Effect.sync(() => actual),
      isCurrentCredential: (id) => Effect.succeed(id === "current-mcp-credential"),
      commandState: () => Effect.succeed(hasReceipt ? ("recorded" as const) : ("absent" as const)),
      hasSwitchReceipt: () =>
        Effect.sync(() => outcome === "accepted" && dispatches === 1 && settled),
      apply: () =>
        Effect.gen(function* () {
          dispatches++;
          if (outcome === "failed") {
            return yield* new CaptainSwitchError({ reason: "Synthetic dispatch failure." });
          }
          actual = {
            ...actual,
            instance: target.instance,
            driver: ProviderDriverKind.make("codex"),
          };
          if (outcome === "ambiguous") {
            return yield* new CaptainSwitchError({ reason: "Synthetic ambiguous receipt." });
          }
        }),
    },
  );
  return {
    captain,
    attempts: () => dispatches,
    reserveIn: (environment: EnvironmentId) => {
      binding = { ...binding, environment };
    },
    settle: () => {
      settled = true;
    },
    publish: () => {
      binding = { ...binding, phase: "active" };
    },
    reportDriver: (driver: ProviderDriverKind) => {
      actual = { ...actual, driver };
    },
  };
}

it.effect.each(["failed", "ambiguous"] as const)("keeps a %s transition pending", (outcome) =>
  Effect.gen(function* () {
    const { captain, attempts, settle } = fixture(outcome);
    const run = captain.switchRoute(credential, initial, target, selection);
    yield* Effect.flip(run);
    settle();
    NodeAssert.equal(yield* captain.readThread(credential), null);
    yield* Effect.flip(run);
    NodeAssert.equal(attempts(), 1);
  }),
);

it.effect("keeps a reserved command with a recorded receipt from dispatching again", () =>
  Effect.gen(function* () {
    const { captain, attempts } = fixture("failed", true);
    yield* Effect.flip(captain.switchRoute(credential, initial, target, selection));
    NodeAssert.equal(attempts(), 0);
  }),
);

it.effect(
  "checks controller authentication, reservation identity, generation and settled route",
  () =>
    Effect.gen(function* () {
      const { captain, attempts, settle, reserveIn, reportDriver } = fixture("accepted");
      const run = captain.switchRoute(credential, initial, target, selection);
      yield* Effect.flip(captain.switchRoute(Redacted.make("wrong"), initial, target, selection));
      reserveIn(EnvironmentId.make("other-env"));
      yield* Effect.flip(run);
      reserveIn(origin.environment);
      yield* Effect.flip(
        captain.switchRoute(credential, initial, { ...target, generation: 3 }, selection),
      );
      NodeAssert.equal(attempts(), 0);
      yield* run;
      NodeAssert.equal(yield* captain.readThread(credential), null);
      settle();
      reportDriver(ProviderDriverKind.make("claudeAgent"));
      NodeAssert.equal(yield* captain.readThread(credential), null);
      reportDriver(ProviderDriverKind.make("codex"));
      const observation = yield* captain.readThread(credential);
      NodeAssert.deepEqual(observation?.origin, origin);
      NodeAssert.equal(observation?.generation, target.generation);
      NodeAssert.equal(observation?.instance, target.instance);
      NodeAssert.equal(observation?.provider, target.provider);
      NodeAssert.ok(Number.isFinite(Date.parse(observation.observed_at)));
      yield* Effect.flip(run);
    }),
);

it.effect(
  "passes a claim with its authenticated caller generation and refuses other MCP scopes",
  () =>
    Effect.gen(function* () {
      const { captain, settle, publish } = fixture("accepted");
      yield* captain.switchRoute(credential, initial, target, selection);
      const caller = {
        providerSessionId: "current-mcp-credential",
        providerInstanceId: target.instance,
        threadId: origin.thread,
      };
      const invoke = (
        thread: typeof caller & { subagent?: boolean },
        environment = origin.environment,
      ) =>
        dispatchCaptainClaim(
          captain,
          (context, taskId) => Effect.succeed({ context, taskId }),
          "fixture-task",
        ).pipe(
          Effect.provideService(McpInvocationContext, {
            capabilities: new Set(["orchestration"] as const),
            environmentId: environment,
            requestNamespace: "fixture",
            issuedAt: 0,
            thread,
            client: undefined,
          }),
        );
      NodeAssert.equal((yield* invoke(caller)).context.callerObservation, null);
      settle();
      NodeAssert.equal((yield* invoke(caller)).context.callerObservation, null);
      publish();
      yield* Effect.flip(invoke({ ...caller, providerSessionId: "old-credential" }));
      yield* Effect.flip(invoke({ ...caller, providerInstanceId: initial.instance }));
      yield* Effect.flip(invoke({ ...caller, threadId: ThreadId.make("child") }));
      yield* Effect.flip(invoke({ ...caller, subagent: true }));
      yield* Effect.flip(invoke(caller, EnvironmentId.make("other-env")));
      const result = yield* invoke(caller);
      NodeAssert.equal(result.taskId, "fixture-task");
      NodeAssert.deepEqual(result.context.origin, origin);
      NodeAssert.equal(result.context.callerObservation?.generation, target.generation);
    }),
);

it.effect(
  "recovers a committed pull after lost replies and restart without consuming a second task",
  () =>
    Effect.gen(function* () {
      const inbox = new Map<string, string>();
      const tasks = ["first", "second"];
      const cp: CaptainCpCalls = {
        bindingState: () => Effect.succeed({ ...initial, pending: false }),
        begin: () => Effect.die("unexpected switch"),
        finish: () => Effect.die("unexpected finish"),
        submit: (_snapshot, key) =>
          Effect.sync(() => {
            // A committed CP submission retains its inbox UUID and the resulting claim.
            const existing = inbox.get(key);
            if (existing !== undefined) return existing;
            const id = "inbox-" + tasks.shift();
            inbox.set(key, id);
            return id;
          }),
      };
      const recover = (clientRequestId: string, enrollment: string = origin.enrollment) => {
        const root = { ...origin, enrollment };
        const observation = { ...initial, origin: root, observed_at: "1970-01-01T00:00:00.000Z" };
        const adapter = makeCaptainCpAdapter({
          origin: root,
          credential,
          receiptKey: Redacted.make("synthetic-stable-receipt"),
          switches: Semaphore.makeUnsafe(1),
          controller: {
            readThread: () => Effect.succeed(observation),
            switchRoute: () => Effect.die("unexpected switch"),
          },
          cp,
          selections: { claude: { instanceId: initial.instance, model: "fake" }, codex: selection },
          readQuota: (route) =>
            Effect.succeed({ ...route, observedAt: observation.observed_at, state: "AVAILABLE" }),
        });
        return adapter
          .prepareAcquisition(
            { origin: root, callerObservation: observation },
            { verb: "pull", clientRequestId },
          )
          .pipe(Effect.flatten);
      };
      yield* recover("pull-one").pipe(Effect.asVoid);
      NodeAssert.equal(yield* recover("pull-one"), "inbox-first");
      NodeAssert.equal(inbox.size, 1);
      NodeAssert.deepEqual(tasks, ["second"]);
      NodeAssert.equal(yield* recover("pull-two"), "inbox-second");
      NodeAssert.equal(inbox.size, 2);
      tasks.push("different-enrollment");
      NodeAssert.equal(yield* recover("pull-one", "replacement"), "inbox-different-enrollment");
    }),
);
