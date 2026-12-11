// @effect-diagnostics nodeBuiltinImport:off -- Node supplies the constant-time comparison.
import * as NodeCrypto from "node:crypto";
import {
  CommandId,
  type EnvironmentId,
  type ModelSelection,
  type ProviderDriverKind,
  type ProviderInstanceId,
  type ThreadId,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Redacted from "effect/Redacted";
import * as Schema from "effect/Schema";

export interface CaptainOrigin {
  readonly seat: string;
  readonly enrollment: string;
  readonly environment: EnvironmentId;
  readonly thread: ThreadId;
  readonly parent: null;
}

export interface CaptainRoute {
  readonly provider: "claude" | "codex";
  readonly instance: ProviderInstanceId;
}

export interface CaptainGeneration extends CaptainRoute {
  readonly generation: number;
}

export interface CaptainObservation extends CaptainGeneration {
  readonly origin: CaptainOrigin;
  readonly observed_at: string;
  readonly model?: string;
}

interface Reservation extends CaptainGeneration, CaptainOrigin {
  readonly phase: "pending" | "active";
}

export interface CaptainSwitchConfig {
  readonly origin: CaptainOrigin;
  readonly routes: Readonly<Record<CaptainRoute["provider"], ProviderInstanceId>>;
  // Provisioned once with the initial CP enrollment. Never bootstrap from a pending CP row.
  readonly initial: CaptainGeneration;
  // Stable for the lifetime of the enrollment and separate from the rotating RPC credential.
  readonly receiptKey: Redacted.Redacted<string>;
  readonly controllerCredential: Redacted.Redacted<string>;
  readonly readReservation: (seat: string) => Effect.Effect<Reservation | null, CaptainSwitchError>;
}

export interface CaptainClaimContext {
  readonly origin: CaptainOrigin;
  readonly callerObservation: CaptainObservation | null;
}

interface EffectiveRoute {
  readonly instance: ProviderInstanceId;
  readonly driver: ProviderDriverKind;
  readonly busy: boolean;
  readonly hasLiveSession: boolean;
  readonly model?: string;
}

interface Dependencies {
  readonly withLock: <A, E>(effect: Effect.Effect<A, E>) => Effect.Effect<A, E>;
  readonly readEffective: Effect.Effect<EffectiveRoute | null, CaptainSwitchError>;
  readonly isCurrentCredential: (
    id: string,
    instance: ProviderInstanceId,
  ) => Effect.Effect<boolean>;
  readonly hasCommandReceipt: (
    route: CaptainGeneration,
  ) => Effect.Effect<boolean, CaptainSwitchError>;
  readonly hasSwitchReceipt: (
    route: CaptainGeneration,
  ) => Effect.Effect<boolean, CaptainSwitchError>;
  readonly apply: (
    route: CaptainGeneration,
    selection: ModelSelection,
  ) => Effect.Effect<void, CaptainSwitchError>;
}

export class CaptainSwitchError extends Schema.TaggedError<CaptainSwitchError>()(
  "CaptainSwitchError",
  { reason: Schema.String },
) {}

const sameRoute = (a: CaptainRoute, b: CaptainRoute) =>
  a.instance === b.instance && a.provider === b.provider;
const providerFor = (driver: ProviderDriverKind) =>
  driver === "claudeAgent" ? "claude" : driver === "codex" ? "codex" : null;
const matches = (route: CaptainGeneration, actual: EffectiveRoute) =>
  actual.instance === route.instance && providerFor(actual.driver) === route.provider;
const digest = (value: Redacted.Redacted<string>) =>
  NodeCrypto.createHash("sha256").update(Redacted.value(value)).digest();

export const CAPTAIN_SWITCH_COMMAND_PREFIX = "command:captain-provider-switch:";

export const captainSwitchCommandId = (
  { origin, receiptKey }: Pick<CaptainSwitchConfig, "origin" | "receiptKey">,
  route: CaptainGeneration,
) =>
  CommandId.make(
    CAPTAIN_SWITCH_COMMAND_PREFIX +
      NodeCrypto.createHmac("sha256", Redacted.value(receiptKey))
        .update(
          JSON.stringify([
            origin.seat,
            origin.enrollment,
            origin.environment,
            origin.thread,
            route.generation,
            route.provider,
            route.instance,
          ]),
        )
        .digest("hex"),
  );

export function makeCaptainProviderSwitch(config: CaptainSwitchConfig, deps: Dependencies) {
  const { origin } = config;
  const credentialDigest = digest(config.controllerCredential);
  const authenticated = (credential: Redacted.Redacted<string>) =>
    NodeCrypto.timingSafeEqual(credentialDigest, digest(credential));
  const approved = (route: CaptainRoute) => config.routes[route.provider] === route.instance;
  const bound = (reservation: Reservation | null): reservation is Reservation =>
    reservation !== null &&
    reservation.seat === origin.seat &&
    reservation.enrollment === origin.enrollment &&
    reservation.environment === origin.environment &&
    reservation.thread === origin.thread &&
    reservation.parent === origin.parent &&
    Number.isSafeInteger(reservation.generation) &&
    approved(reservation);

  const prove = (route: CaptainGeneration) =>
    route.generation === config.initial.generation
      ? Effect.succeed(sameRoute(route, config.initial))
      : route.generation > config.initial.generation
        ? deps.hasSwitchReceipt(route)
        : Effect.succeed(false);

  // Reconcile only persisted evidence. Within this process a failed dispatch is never reissued.
  let attemptedGeneration: number | undefined;
  const observe = Effect.fn("CaptainProviderSwitch.observe")(
    function* (requireActive: boolean) {
      const reservation = yield* config.readReservation(origin.seat);
      if (
        !bound(reservation) ||
        (reservation.phase !== "active" &&
          (requireActive || reservation.generation === config.initial.generation)) ||
        !(yield* prove(reservation))
      )
        return null;
      const actual = yield* deps.readEffective;
      if (actual === null || !matches(reservation, actual)) return null;
      const { provider, instance, generation } = reservation;
      const observed_at = DateTime.formatIso(yield* DateTime.now);
      return {
        origin,
        provider,
        instance,
        generation,
        observed_at,
        ...(actual.model === undefined ? {} : { model: actual.model }),
      } satisfies CaptainObservation;
    },
    Effect.orElseSucceed(() => null),
  );

  return {
    switchRoute: (
      credential: Redacted.Redacted<string>,
      expected: CaptainGeneration,
      target: CaptainGeneration,
      selection: ModelSelection,
    ): Effect.Effect<void, CaptainSwitchError> =>
      Effect.suspend(() =>
        authenticated(credential)
          ? deps.withLock(
              Effect.gen(function* () {
                const reservation = yield* config.readReservation(origin.seat);
                if (
                  attemptedGeneration === target.generation ||
                  !Number.isSafeInteger(target.generation) ||
                  target.generation !== expected.generation + 1 ||
                  !approved(expected) ||
                  !approved(target) ||
                  target.instance === expected.instance ||
                  selection.instanceId !== target.instance ||
                  reservation?.phase !== "pending" ||
                  !bound(reservation) ||
                  reservation.generation !== target.generation ||
                  !sameRoute(reservation, target) ||
                  (yield* deps.hasCommandReceipt(target)) ||
                  !(yield* prove(expected))
                ) {
                  return yield* new CaptainSwitchError({ reason: "Switch reservation mismatch." });
                }
                const actual = yield* deps.readEffective;
                if (actual === null || !matches(expected, actual) || actual.busy) {
                  return yield* new CaptainSwitchError({
                    reason: "Captain thread is stale or busy.",
                  });
                }
                attemptedGeneration = target.generation;
                yield* deps.apply(target, selection);
              }),
            )
          : Effect.fail(new CaptainSwitchError({ reason: "Controller authentication required." })),
      ),
    readThread: (credential: Redacted.Redacted<string>) =>
      Effect.suspend(() =>
        authenticated(credential)
          ? deps.withLock(observe(false))
          : Effect.fail(new CaptainSwitchError({ reason: "Controller authentication required." })),
      ),
    // A verified T3 provider-session caller supplies these values through MCP context.
    claimContext: (caller: {
      readonly environment: EnvironmentId;
      readonly thread: ThreadId;
      readonly session: string;
      readonly instance: ProviderInstanceId;
      readonly subagent?: boolean | undefined;
    }) =>
      deps.withLock(
        Effect.gen(function* () {
          if (
            caller.environment !== origin.environment ||
            caller.thread !== origin.thread ||
            caller.subagent === true
          ) {
            return null;
          }
          const actual = yield* deps.readEffective;
          if (
            actual?.instance !== caller.instance ||
            !actual.hasLiveSession ||
            !(yield* deps.isCurrentCredential(caller.session, caller.instance))
          ) {
            return null;
          }
          return {
            origin,
            callerObservation: yield* observe(true).pipe(
              Effect.map((observation) =>
                observation?.instance === caller.instance ? observation : null,
              ),
            ),
          } satisfies CaptainClaimContext;
        }).pipe(Effect.orElseSucceed(() => null)),
      ),
  };
}

export type CaptainProviderSwitch = ReturnType<typeof makeCaptainProviderSwitch>;
