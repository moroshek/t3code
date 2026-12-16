// @effect-diagnostics nodeBuiltinImport:off -- Request IDs are allocated by the server.
import * as NodeCrypto from "node:crypto";
import type { ModelSelection } from "@t3tools/contracts";
import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";
import * as Redacted from "effect/Redacted";
import type * as Semaphore from "effect/Semaphore";

import type { CaptainOwnerAttempt } from "./CaptainOwnerBridge.ts";
import {
  type CaptainClaimContext,
  type CaptainGeneration,
  type CaptainObservation,
  type CaptainOrigin,
  type CaptainProviderSwitch,
  type CaptainRoute,
  CaptainSwitchError,
} from "./CaptainProviderSwitch.ts";

export type CaptainAcquisition =
  | { readonly verb: "claim"; readonly taskId: string; readonly expectedRevision?: number }
  | { readonly verb: "pull"; readonly clientRequestId: string };

export interface CaptainBinding extends CaptainGeneration {
  readonly pending: boolean;
}

export interface CaptainQuota extends CaptainRoute {
  readonly observedAt: string;
  readonly state: "AVAILABLE" | "EXHAUSTED";
}

export interface CaptainSnapshot extends CaptainGeneration {
  readonly origin: CaptainOrigin;
  readonly routeObservedAt: string | null;
  readonly quota: CaptainQuota | null;
}

export type CaptainAttemptOutcome = number | "unknown" | "no-reservation";

// These operations run under the private adapter login, in READ COMMITTED.
// begin must return only after committing. Result reads use the separate enrolled seat login.
export interface CaptainCpCalls {
  readonly bindingState: (
    origin: CaptainOrigin,
  ) => Effect.Effect<CaptainBinding | null, CaptainSwitchError>;
  readonly begin: (
    origin: CaptainOrigin,
    expected: number,
    target: CaptainRoute,
    quota: CaptainQuota,
  ) => Effect.Effect<number, CaptainSwitchError>;
  readonly ownerAttempt?: (
    operation: "owner_begin" | "owner_outcome" | "owner_seal",
    origin: CaptainOrigin,
    attempt: CaptainOwnerAttempt,
    target: CaptainRoute,
    quota?: CaptainQuota,
  ) => Effect.Effect<CaptainAttemptOutcome, CaptainSwitchError>;
  readonly finish: (snapshot: CaptainSnapshot) => Effect.Effect<number, CaptainSwitchError>;
  readonly submit: (
    snapshot: CaptainSnapshot,
    key: string,
    request: CaptainAcquisition,
  ) => Effect.Effect<string, CaptainSwitchError>;
}

const sameOrigin = (a: CaptainOrigin, b: CaptainOrigin) =>
  a.seat === b.seat &&
  a.enrollment === b.enrollment &&
  a.environment === b.environment &&
  a.thread === b.thread &&
  a.parent === b.parent;
const sameRoute = (a: CaptainRoute, b: CaptainRoute) =>
  a.provider === b.provider && a.instance === b.instance;
const sameGeneration = (a: CaptainGeneration, b: CaptainGeneration) =>
  a.generation === b.generation && sameRoute(a, b);
const isFresh = (observedAt: string, now: number) => {
  const time = Date.parse(observedAt);
  return time <= now && time > now - 30_000;
};

export const captainReservationReader =
  (origin: CaptainOrigin, cp: CaptainCpCalls) => (seat: string) =>
    seat !== origin.seat
      ? Effect.succeed(null)
      : cp.bindingState(origin).pipe(
          Effect.map((binding) =>
            binding === null
              ? null
              : {
                  ...origin,
                  generation: binding.generation,
                  provider: binding.provider,
                  instance: binding.instance,
                  phase: binding.pending ? ("pending" as const) : ("active" as const),
                },
          ),
        );

// CP retains the inbox ID, first snapshot and result under this UUID. Scope it to
// the enrollment so a retry survives both credential rotation and a provider switch.
function pullRequestKey(origin: CaptainOrigin, receiptKey: Redacted.Redacted<string>, id: string) {
  const bytes = NodeCrypto.createHmac("sha256", Redacted.value(receiptKey))
    .update(
      JSON.stringify([
        "t3-captain-pull-v1",
        origin.seat,
        origin.enrollment,
        origin.environment,
        origin.thread,
        origin.parent,
        id,
      ]),
    )
    .digest();
  // UUIDv8 with the RFC variant. PostgreSQL accepts the compact hex form.
  bytes[6] = (bytes[6]! & 0x0f) | 0x80;
  bytes[8] = (bytes[8]! & 0x3f) | 0x80;
  return bytes.toString("hex", 0, 16);
}

export function makeCaptainCpAdapter(input: {
  readonly receiptKey: Redacted.Redacted<string>;
  readonly origin: CaptainOrigin;
  readonly credential: Redacted.Redacted<string>;
  readonly controller: Pick<CaptainProviderSwitch, "readThread" | "switchRoute">;
  readonly switches: Semaphore.Semaphore;
  readonly cp: CaptainCpCalls;
  // These selections and the instance-specific quota source are provisioned on the server.
  readonly selections: Readonly<Record<CaptainRoute["provider"], ModelSelection>>;
  readonly readQuota: (
    route: CaptainRoute,
  ) => Effect.Effect<CaptainQuota | null, CaptainSwitchError>;
}) {
  const { origin, credential, controller, cp, switches } = input;
  const readRoute = () => controller.readThread(credential);
  const quotaFor = Effect.fn("CaptainCpAdapter.quotaFor")(function* (route: CaptainRoute) {
    const quota = yield* input
      .readQuota({
        provider: route.provider,
        instance: route.instance,
      })
      .pipe(Effect.orElseSucceed(() => null));
    const now = yield* Clock.currentTimeMillis;
    return quota !== null && sameRoute(quota, route) && isFresh(quota.observedAt, now)
      ? quota
      : null;
  });

  const bindingState = Effect.fn("CaptainCpAdapter.bindingState")(function* () {
    // The controller authenticates before its independent CP read and T3 readback.
    const route = yield* readRoute();
    const binding = yield* cp.bindingState(origin);
    return { binding, route };
  });

  const finish = Effect.fn("CaptainCpAdapter.finish")(function* (
    binding: CaptainBinding,
    route: CaptainObservation | null,
  ) {
    if (route === null || !sameOrigin(origin, route.origin) || !sameGeneration(binding, route)) {
      return { status: "pending", binding } as const;
    }
    const quota = yield* quotaFor(route);
    if (quota?.state !== "AVAILABLE") return { status: "pending", binding } as const;
    const generation = yield* cp.finish({
      origin,
      provider: route.provider,
      instance: route.instance,
      generation: route.generation,
      routeObservedAt: route.observed_at,
      quota,
    });
    if (generation !== binding.generation) {
      return yield* new CaptainSwitchError({ reason: "Unexpected finished captain generation." });
    }
    return { status: "active", binding: { ...binding, pending: false } } as const;
  });

  const reconcile = switches.withPermit(
    Effect.gen(function* () {
      const { binding, route } = yield* bindingState();
      if (binding === null) return null;
      if (binding.pending) return yield* finish(binding, route);
      if (route === null || !sameOrigin(origin, route.origin) || !sameGeneration(binding, route)) {
        return { status: "unverified", binding } as const;
      }
      return { status: "active", binding } as const;
    }),
  );

  // An operator of the private assembly may resume a reserved switch after restart.
  // CP permits exactly two routes and begin requires a change to the other one.
  const resumePending = switches.withPermit(
    Effect.gen(function* () {
      const { binding, route } = yield* bindingState();
      if (binding === null || !binding.pending) return null;
      if (route !== null) return yield* finish(binding, route);
      const quota = yield* quotaFor(binding);
      if (quota?.state !== "AVAILABLE") return { status: "pending", binding } as const;
      const previous = binding.provider === "claude" ? "codex" : "claude";
      yield* controller.switchRoute(
        credential,
        {
          provider: previous,
          instance: input.selections[previous].instanceId,
          generation: binding.generation - 1,
        },
        binding,
        input.selections[binding.provider],
        { resume: true },
      );
      return yield* finish(binding, yield* readRoute());
    }),
  );

  const ownerRead = Effect.fn("CaptainCpAdapter.ownerRead")(function* () {
    const { binding, route } = yield* bindingState();
    if (binding === null || input.selections[binding.provider].instanceId !== binding.instance) {
      return { status: "unavailable" } as const;
    }
    const reservation = { instanceId: binding.instance, generation: binding.generation };
    if (binding.pending) return { status: "pending", reservation } as const;
    if (
      route === null ||
      !sameOrigin(origin, route.origin) ||
      !sameGeneration(binding, route) ||
      route.model === undefined
    ) {
      return { status: "unavailable" } as const;
    }
    const provider = binding.provider === "claude" ? "codex" : "claude";
    const instanceId = input.selections[provider].instanceId;
    const quota = yield* quotaFor({ provider, instance: instanceId });
    return {
      status: "active",
      route: { ...reservation, model: route.model },
      eligibleInstances:
        quota?.state === "AVAILABLE" && binding.generation < Number.MAX_SAFE_INTEGER
          ? [{ instanceId, label: provider === "claude" ? "Claude" : "Codex" }]
          : [],
    } as const;
  });

  const switchTo = (
    provider: CaptainRoute["provider"],
    reserve: (
      binding: CaptainBinding,
      target: CaptainRoute,
      quota: CaptainQuota,
    ) => Effect.Effect<number, CaptainSwitchError> = (binding, target, quota) =>
      cp.begin(origin, binding.generation, target, quota),
  ) =>
    switches.withPermit(
      Effect.gen(function* () {
        const { binding, route } = yield* bindingState();
        if (binding?.pending) return { status: "pending", binding } as const;
        const selection = input.selections[provider];
        const target = { provider, instance: selection.instanceId };
        if (
          binding === null ||
          route === null ||
          !sameOrigin(origin, route.origin) ||
          !sameGeneration(binding, route) ||
          target.provider === route.provider
        )
          return yield* new CaptainSwitchError({
            reason: "Current captain route or target mismatch.",
          });
        const quota = yield* quotaFor(target);
        if (quota?.state !== "AVAILABLE") {
          return yield* new CaptainSwitchError({ reason: "Target captain quota is unavailable." });
        }
        const generation = binding.generation + 1;
        yield* controller.switchRoute(credential, binding, { ...target, generation }, selection, {
          reserve: reserve(binding, target, quota),
        });
        return yield* finish({ ...target, generation, pending: true }, yield* readRoute());
      }),
    );

  // Call only from authenticated dispatch. The returned effect is a server-held retry:
  // reuse its UUID and original observations after an ambiguous submit, even across a switch.
  const prepareAcquisition = Effect.fn("CaptainCpAdapter.prepareAcquisition")(function* (
    context: CaptainClaimContext,
    request: CaptainAcquisition,
  ) {
    if (!sameOrigin(context.origin, origin)) {
      return yield* new CaptainSwitchError({ reason: "Canonical captain origin required." });
    }
    const { binding, route } = yield* bindingState();
    if (binding === null) return yield* new CaptainSwitchError({ reason: "No captain binding." });
    const caller = context.callerObservation;
    const now = yield* Clock.currentTimeMillis;
    const valid =
      !binding.pending &&
      caller !== null &&
      route !== null &&
      sameOrigin(origin, caller.origin) &&
      sameOrigin(origin, route.origin) &&
      sameGeneration(caller, route) &&
      sameGeneration(binding, route) &&
      isFresh(caller.observed_at, now) &&
      isFresh(route.observed_at, now);
    const routeObservedAt = valid
      ? Date.parse(caller.observed_at) <= Date.parse(route.observed_at)
        ? caller.observed_at
        : route.observed_at
      : null;
    const snapshot: CaptainSnapshot = {
      origin,
      provider: binding.provider,
      instance: binding.instance,
      generation: binding.generation,
      routeObservedAt,
      quota: valid ? yield* quotaFor(route) : null,
    };
    const parameters: CaptainAcquisition =
      request.verb === "claim"
        ? {
            verb: "claim",
            taskId: request.taskId,
            ...(request.expectedRevision === undefined
              ? {}
              : { expectedRevision: request.expectedRevision }),
          }
        : { verb: "pull", clientRequestId: request.clientRequestId };
    const key =
      request.verb === "claim"
        ? NodeCrypto.randomUUID()
        : pullRequestKey(origin, input.receiptKey, request.clientRequestId);
    return cp.submit(snapshot, key, parameters);
  });

  const callOwnerAttempt = (
    operation: "owner_begin" | "owner_outcome" | "owner_seal",
    attempt: CaptainOwnerAttempt,
    target: CaptainRoute,
    quota?: CaptainQuota,
  ) =>
    attempt.protocol === 1 && cp.ownerAttempt !== undefined
      ? cp.ownerAttempt(operation, origin, attempt, target, quota)
      : Effect.fail(new CaptainSwitchError({ reason: "Keyed captain attempt unavailable." }));

  const approvedProvider = (instanceId: CaptainRoute["instance"]) =>
    (["claude", "codex"] as const).find(
      (candidate) => input.selections[candidate].instanceId === instanceId,
    );

  const inspectOwnerAttempt = Effect.fn("CaptainCpAdapter.inspectOwnerAttempt")(function* (
    operation: "owner_outcome" | "owner_seal",
    attempt: CaptainOwnerAttempt,
  ) {
    yield* readRoute();
    const provider = approvedProvider(attempt.targetInstanceId);
    if (provider === undefined) {
      return yield* new CaptainSwitchError({ reason: "Captain attempt target mismatch." });
    }
    return yield* callOwnerAttempt(operation, attempt, {
      provider,
      instance: attempt.targetInstanceId,
    });
  });

  const ownerSwitch = Effect.fn("CaptainCpAdapter.ownerSwitch")(function* (
    attempt: CaptainOwnerAttempt,
    expected: { readonly instanceId: CaptainRoute["instance"]; readonly generation: number },
    authorize: () => Promise<boolean>,
  ) {
    const provider = approvedProvider(attempt.targetInstanceId);
    if (
      provider === undefined ||
      attempt.generation !== expected.generation ||
      expected.generation >= Number.MAX_SAFE_INTEGER ||
      attempt.protocol !== 1
    ) {
      return { status: "refused" } as const;
    }

    let mayHaveReserved = false;
    const result = yield* switchTo(provider, (binding, target, quota) =>
      Effect.gen(function* () {
        if (
          binding.instance !== expected.instanceId ||
          binding.generation !== expected.generation ||
          !(yield* Effect.promise(authorize))
        ) {
          return yield* new CaptainSwitchError({ reason: "Stale owner switch intent." });
        }
        mayHaveReserved = true;
        const outcome = yield* callOwnerAttempt("owner_begin", attempt, target, quota);
        if (outcome === "no-reservation") mayHaveReserved = false;
        if (typeof outcome !== "number") {
          return yield* new CaptainSwitchError({ reason: "Owner switch reservation unavailable." });
        }
        return outcome;
      }),
    ).pipe(Effect.option);

    if (!mayHaveReserved) return { status: "refused" } as const;
    if (result._tag === "None") return { status: "uncertain" } as const;
    return {
      status: "reserved",
      reservation: {
        instanceId: result.value.binding.instance,
        generation: result.value.binding.generation,
      },
    } as const;
  });

  return {
    bindingState,
    switchTo: (provider: CaptainRoute["provider"]) => switchTo(provider),
    reconcile,
    resumePending,
    prepareAcquisition,
    ownerRead,
    ownerSwitch,
    ownerAttemptOutcome: (attempt: CaptainOwnerAttempt) =>
      inspectOwnerAttempt("owner_outcome", attempt),
    sealOwnerAttempt: (attempt: CaptainOwnerAttempt) => inspectOwnerAttempt("owner_seal", attempt),
  };
}
