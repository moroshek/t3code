// @effect-diagnostics nodeBuiltinImport:off -- This server-only transport uses a Unix socket.
import * as NodeNet from "node:net";
import * as NodePath from "node:path";
import { ProviderInstanceId } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Latch from "effect/Latch";
import * as Semaphore from "effect/Semaphore";
import * as Redacted from "effect/Redacted";
import * as Schema from "effect/Schema";
import {
  captainReservationReader,
  type CaptainAcquisition,
  type CaptainCpCalls,
  type CaptainSnapshot,
  makeCaptainCpAdapter,
} from "./CaptainCpAdapter.ts";
import {
  type CaptainClaimContext,
  type CaptainOrigin,
  type CaptainProviderSwitch,
  type CaptainSwitchConfig,
  CaptainSwitchError,
} from "./CaptainProviderSwitch.ts";

const Generation = Schema.Int.check(Schema.isGreaterThanOrEqualTo(1));
const Binding = Schema.NullOr(
  Schema.Struct({
    provider: Schema.Literals(["claude", "codex"]),
    instance: Schema.String,
    generation: Generation,
    pending: Schema.Boolean,
  }),
);
export const CaptainResult = Schema.Struct({
  outcome: Schema.String,
  reason: Schema.optionalKey(Schema.String),
  task_id: Schema.optionalKey(Schema.String),
  claim_id: Schema.optionalKey(Schema.NullOr(Schema.String)),
  claim_term: Schema.optionalKey(Schema.NullOr(Schema.Int)),
  brief_mail_id: Schema.optionalKey(Schema.String),
  continued: Schema.optionalKey(Schema.Boolean),
});

const Reply = Schema.Union([
  Schema.Struct({ value: Schema.Unknown }),
  Schema.Struct({ refused: Schema.Literal(true) }),
]);
const decodeReply = Schema.decodeUnknownOption(Reply);
const wireLimit = 16 * 1024;

const originArgs = (origin: CaptainOrigin) => [
  origin.seat,
  origin.enrollment,
  origin.environment,
  origin.thread,
  origin.parent,
];

const snapshotArgs = (snapshot: CaptainSnapshot) => [
  ...originArgs(snapshot.origin),
  snapshot.provider,
  snapshot.instance,
  snapshot.generation,
  snapshot.routeObservedAt,
  snapshot.quota?.observedAt ?? null,
  snapshot.quota?.state ?? null,
];

function makePrivateCpClient(path: string) {
  const exchange = (op: string, args: ReadonlyArray<unknown>) =>
    Effect.tryPromise({
      try: (signal) =>
        new Promise<unknown>((resolve, reject) => {
          const request = JSON.stringify([op, args]) + "\n";
          if (Buffer.byteLength(request) > wireLimit) {
            reject(new Error("Request too large"));
            return;
          }
          const socket = NodeNet.connect({ path });
          const abort = () => socket.destroy();
          signal.addEventListener("abort", abort, { once: true });
          socket.once("close", () => {
            signal.removeEventListener("abort", abort);
            reject(new Error("Incomplete reply"));
          });
          socket.setTimeout(2_000, abort);
          let size = 0;
          const chunks: Buffer[] = [];
          socket.once("connect", () => socket.end(request));
          socket.on("data", (chunk: Buffer) => {
            size += chunk.length;
            if (size > wireLimit) socket.destroy();
            else chunks.push(chunk);
          });
          socket.once("error", reject);
          socket.once("end", () => {
            try {
              const reply = Buffer.concat(chunks).toString("utf8");
              if (!reply.endsWith("\n")) throw new Error("Incomplete reply");
              resolve(JSON.parse(reply));
            } catch (error) {
              reject(error);
            }
          });
        }),
      catch: () => new CaptainSwitchError({ reason: "Private CP transport unavailable." }),
    });

  const rpc = <A>(
    op: string,
    args: ReadonlyArray<unknown>,
    schema: Schema.Decoder<A>,
    retryTransport = false,
  ) => {
    // Retries keep the original serialized arguments. An explicit refusal is outside the retry.
    const wire = exchange(op, args);
    return (retryTransport ? wire.pipe(Effect.retry({ times: 2 })) : wire).pipe(
      Effect.flatMap((raw) => {
        const reply = decodeReply(raw);
        if (reply._tag === "None" || !("value" in reply.value)) {
          return Effect.fail(new CaptainSwitchError({ reason: "Private CP request refused." }));
        }
        return Schema.decodeUnknownEffect(schema)(reply.value.value).pipe(
          Effect.mapError(() => new CaptainSwitchError({ reason: "Invalid private CP reply." })),
        );
      }),
    );
  };

  const cp: CaptainCpCalls = {
    bindingState: (origin) =>
      rpc("binding", originArgs(origin), Binding).pipe(
        Effect.map((binding) =>
          binding === null
            ? null
            : {
                ...binding,
                instance: ProviderInstanceId.make(binding.instance),
              },
        ),
      ),
    begin: (origin, generation, route, quota) =>
      rpc(
        "begin",
        [
          ...originArgs(origin),
          generation,
          route.provider,
          route.instance,
          quota.observedAt,
          quota.state,
        ],
        Generation,
      ),
    ownerAttempt: (operation, origin, attempt, target, quota) =>
      rpc(
        operation,
        [
          ...originArgs(origin),
          attempt.generation,
          target.provider,
          target.instance,
          quota?.observedAt ?? null,
          quota?.state ?? null,
          attempt.id,
        ],
        Schema.Union([Generation, Schema.Literal("unknown"), Schema.Literal("no-reservation")]),
      ),
    finish: (snapshot) => rpc("finish", snapshotArgs(snapshot), Generation),
    submit: (snapshot, key, request) =>
      rpc(
        "submit",
        [
          ...snapshotArgs(snapshot),
          key,
          request.verb,
          request.verb === "claim" ? request.taskId : null,
          request.verb === "claim" ? (request.expectedRevision ?? null) : null,
        ],
        Schema.String,
        true,
      ),
  };
  const result = Effect.fn("CaptainPrivateTransport.result")(
    function* (id: string) {
      // Each poll is a fresh committed seat read. Retrying a read never resubmits a claim.
      for (;;) {
        const value = yield* rpc("result", [id], Schema.NullOr(CaptainResult), true);
        if (value !== null) return value;
        yield* Effect.sleep("100 millis");
      }
    },
    Effect.timeoutOrElse({
      duration: "12 seconds",
      orElse: () =>
        Effect.fail(new CaptainSwitchError({ reason: "CP acquisition result is still pending." })),
    }),
  );
  return { cp, result };
}

/** Explicit server composition. The normal server installs no captain transport or tools. */
export function makeCaptainStage1(input: {
  readonly socketPath: string;
  readonly config: Omit<CaptainSwitchConfig, "readReservation" | "routes">;
  readonly selections: Parameters<typeof makeCaptainCpAdapter>[0]["selections"];
  readonly readQuota: Parameters<typeof makeCaptainCpAdapter>[0]["readQuota"];
}) {
  const { origin, initial, receiptKey, controllerCredential } = input.config;
  const { claude, codex } = input.selections;
  if (
    origin.parent !== null ||
    [origin.seat, origin.enrollment, origin.environment, origin.thread].some(
      (value) => !value.trim(),
    )
  ) {
    throw new Error("Captain transport requires one identified ordinary root.");
  }
  if (
    !NodePath.isAbsolute(input.socketPath) ||
    NodePath.normalize(input.socketPath) !== input.socketPath ||
    input.socketPath.includes("\0")
  ) {
    throw new Error("Captain transport requires a fixed absolute Unix socket path.");
  }
  if (
    !claude.instanceId.trim() ||
    !codex.instanceId.trim() ||
    claude.instanceId === codex.instanceId ||
    !claude.model.trim() ||
    !codex.model.trim() ||
    !Number.isSafeInteger(initial.generation) ||
    initial.generation < 1 ||
    initial.instance !== input.selections[initial.provider]?.instanceId
  ) {
    throw new Error(
      "Captain transport requires two distinct approved routes and a matching initial generation.",
    );
  }
  if (
    !Redacted.value(receiptKey).trim() ||
    !Redacted.value(controllerCredential).trim() ||
    Redacted.value(receiptKey) === Redacted.value(controllerCredential)
  ) {
    throw new Error("Captain transport requires separate receipt and controller credentials.");
  }
  const { cp, result } = makePrivateCpClient(input.socketPath);
  // The owner ingress and the private listener can bind separately to the same seat.
  const switches = Semaphore.makeUnsafe(1);
  const changed = Latch.makeUnsafe();
  return {
    config: {
      ...input.config,
      routes: {
        claude: claude.instanceId,
        codex: codex.instanceId,
      },
      readReservation: captainReservationReader(origin, cp),
    } satisfies CaptainSwitchConfig,
    bind: (
      captain: CaptainProviderSwitch,
      controller: Parameters<typeof makeCaptainCpAdapter>[0]["controller"] = captain,
    ) => {
      const adapter = makeCaptainCpAdapter({
        origin,
        cp,
        credential: controllerCredential,
        receiptKey,
        switches,
        controller: {
          readThread: controller.readThread,
          switchRoute: (...args) =>
            controller.switchRoute(...args).pipe(Effect.ensuring(changed.open)),
        },
        selections: input.selections,
        readQuota: input.readQuota,
      });
      return {
        captain,
        adapter,
        result,
        // Check once on restart, then only while pending or after a dispatch.
        // Reconcile reads durable evidence. It never calls begin or reissues a switch.
        reconcilePending: Effect.gen(function* () {
          while (true) {
            yield* changed.close;
            const state = yield* adapter.reconcile.pipe(Effect.orElseSucceed(() => undefined));
            if (state === undefined || state?.status === "pending") {
              yield* Effect.sleep("2 seconds");
            } else {
              yield* changed.await;
            }
          }
        }),
        ownerController: {
          origin,
          read: () => Effect.runPromise(adapter.ownerRead()),
          attemptOutcome: (...args: Parameters<typeof adapter.ownerAttemptOutcome>) =>
            Effect.runPromise(adapter.ownerAttemptOutcome(...args)),
          switchTo: (...args: Parameters<typeof adapter.ownerSwitch>) =>
            Effect.runPromise(adapter.ownerSwitch(...args)),
        },
        mcp: {
          origin,
          captain,
          acquire: (context: CaptainClaimContext, request: CaptainAcquisition) =>
            adapter
              .prepareAcquisition(context, request)
              .pipe(Effect.flatten, Effect.flatMap(result)),
        },
      };
    },
  };
}

export type CaptainStage1 = ReturnType<ReturnType<typeof makeCaptainStage1>["bind"]>;
