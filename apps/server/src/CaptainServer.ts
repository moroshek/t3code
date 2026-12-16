// @effect-diagnostics nodeBuiltinImport:off -- Node is the serving transport for this assembly.
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import * as RuntimeLayer from "./orchestration-v2/runtimeLayer.ts";
import * as CaptainNativeAdapters from "./provider/CaptainNativeAdapters.ts";
import type { CaptainFixtureLaunch } from "./provider/CaptainFixtureLaunch.ts";
import * as NodeHttp from "node:http";
import * as NodeChildProcess from "node:child_process";
import * as NodeHttpServer from "@effect/platform-node/NodeHttpServer";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import * as Layer from "effect/Layer";
import { HttpRouter } from "effect/http";
import * as McpHttpServer from "./mcp/McpHttpServer.ts";
import * as McpSessionRegistry from "./mcp/McpSessionRegistry.ts";
import { type makeCaptainStage1 } from "./orchestration-v2/CaptainPrivateTransport.ts";
import * as EffectWorker from "./orchestration-v2/EffectWorker.ts";
import * as Orchestrator from "./orchestration-v2/Orchestrator.ts";
import * as ProviderRuntimeRecoveryService from "./orchestration-v2/ProviderRuntimeRecoveryService.ts";
import * as CaptainProcessPolicy from "./provider/CaptainProcessPolicy.ts";

/** Private canary or future service-manager entry point. No CLI or stock-server activation. */
export function layerCaptainListener<A, E, R, CE, CR>(input: {
  /** Acquire the external writer lease and verify the identity handoff and ingress policy. */
  readonly acquireCustody: Effect.Effect<void, CE, CR>;
  readonly routes: Layer.Layer<A, E, R>;
  readonly port?: number;
}) {
  return Layer.unwrap(
    input.acquireCustody.pipe(
      Effect.as(
        HttpRouter.serve(input.routes, { disableLogger: true }).pipe(
          Layer.provideMerge(
            NodeHttpServer.layer(NodeHttp.createServer, {
              host: "127.0.0.1",
              port: input.port ?? 0,
            }),
          ),
        ),
      ),
    ),
  );
}

const layerCaptainRoutes = (stage1: ReturnType<typeof makeCaptainStage1>) =>
  Layer.unwrap(
    Effect.gen(function* () {
      const { captainProviderSwitch } = yield* Orchestrator.OrchestratorV2;
      if (captainProviderSwitch === undefined) {
        return yield* Effect.die("Captain routes require the canonical captain runtime.");
      }
      const stage = stage1.bind(captainProviderSwitch);
      return Layer.merge(
        McpHttpServer.layerCaptainOnly(stage),
        Layer.effectDiscard(stage.reconcilePending.pipe(Effect.forkScoped)),
      );
    }),
  );

const layerCaptainWorker = Layer.effectDiscard(
  Effect.gen(function* () {
    const recovery = yield* ProviderRuntimeRecoveryService.ProviderRuntimeRecoveryService;
    yield* recovery.recover;
    yield* EffectWorker.runDaemon.pipe(Effect.forkScoped);
  }),
);

/** The stock UI and RPC server do not call this entry point. */
export function layerCaptainServer<A, E, R>(input: {
  readonly stage1: ReturnType<typeof makeCaptainStage1>;
  readonly launch: CaptainFixtureLaunch;
  readonly dependencies: Layer.Layer<A, E, R>;
  readonly port: number;
}) {
  const { stage1, port } = input;
  const origin = stage1.config.origin;
  if (
    origin.parent !== null ||
    input.launch.threadId !== origin.thread ||
    !Number.isInteger(port) ||
    port < 1 ||
    port > 65_535 ||
    input.launch.mcpEndpoint !== `http://127.0.0.1:${port}/mcp`
  ) {
    throw new Error("Captain server requires one ordinary root and the matching launch endpoint.");
  }
  const runtime = RuntimeLayer.layerForCaptain(
    stage1.config,
    CaptainNativeAdapters.layer(input.launch, stage1.config.routes),
    input.launch.workspace,
  );
  return layerCaptainListener({
    acquireCustody: probeCaptainFixture(input.launch.client).pipe(
      Effect.andThen(
        Effect.gen(function* () {
          const binding = yield* stage1.config.readReservation(origin.seat);
          if (
            binding === null ||
            binding.instance !== stage1.config.routes[binding.provider] ||
            binding.generation < stage1.config.initial.generation ||
            (binding.generation === stage1.config.initial.generation &&
              (binding.phase !== "active" || binding.provider !== stage1.config.initial.provider))
          ) {
            return yield* new CaptainCustodyUnavailable({ cause: "Unverified captain binding" });
          }
        }),
      ),
    ),
    port,
    routes: Layer.merge(layerCaptainRoutes(stage1), layerCaptainWorker).pipe(
      Layer.provideMerge(runtime),
      Layer.provide(CaptainProcessPolicy.layer),
      Layer.provideMerge(Layer.merge(McpSessionRegistry.layer, McpProviderSessions.layer)),
      Layer.provideMerge(input.dependencies),
    ),
  });
}

class CaptainCustodyUnavailable extends Schema.TaggedError<CaptainCustodyUnavailable>()(
  "CaptainCustodyUnavailable",
  { cause: Schema.Defect() },
) {
  override get message() {
    return "Captain identity supervisor or writer lease unavailable.";
  }
}

// The root-owned fixture client speaks a fixed supervisor operation. It receives no
// environment, provider argv or working directory from settings or an MCP request.
function probeCaptainFixture(client: string) {
  return Effect.tryPromise({
    try: (signal) =>
      new Promise<void>((resolve, reject) => {
        const probe = NodeChildProcess.spawn(client, ["probe"], { env: {}, signal, stdio: "pipe" });
        probe.stdin.end();
        probe.stdout.resume();
        probe.stderr.resume();
        probe.once("error", reject);
        probe.once("exit", (code) => (code === 0 ? resolve() : reject(code)));
      }),
    catch: (cause) => new CaptainCustodyUnavailable({ cause }),
  }).pipe(Effect.timeout("3 seconds"));
}
