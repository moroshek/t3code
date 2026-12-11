import * as NodeServices from "@effect/platform-node/NodeServices";
import { ClaudeSettings, CodexSettings, type ProviderInstanceId } from "@t3tools/contracts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as ProviderContinuationRequests from "@t3tools/provider-core/server/ProviderContinuationRequests";
import * as Digest from "effect/crypto/Digest";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import { ServerConfig } from "../config.ts";
import * as Claude from "../orchestration-v2/Adapters/ClaudeAdapterV2.ts";
import * as Codex from "../orchestration-v2/Adapters/CodexAdapterV2.ts";
import * as Registry from "../orchestration-v2/ProviderAdapterRegistry.ts";
import { type CaptainFixtureLaunch } from "./CaptainFixtureLaunch.ts";
import { layerCaptainFixture } from "./ProviderOrchestrationAdapterInfrastructure.ts";

const decodeClaudeSettings = Schema.decodeSync(ClaudeSettings);
const codexSettings = Schema.decodeSync(CodexSettings)({});

/** Build only the two approved adapters, without installation, sign-in, discovery or version probes. */
export const layer = (
  launch: CaptainFixtureLaunch,
  routes: {
    readonly claude: ProviderInstanceId;
    readonly codex: ProviderInstanceId;
  },
) => {
  if (routes.codex !== launch.codexInstanceId || routes.codex === routes.claude) {
    throw new Error("Captain launch profiles do not match the approved selections.");
  }

  const claudeSettings = decodeClaudeSettings({ binaryPath: launch.claudeExecutable });
  return Registry.layerFromAdaptersEffect(
    Effect.gen(function* () {
      const serverConfig = yield* ServerConfig;
      const idAllocator = yield* IdAllocator.IdAllocatorV2;
      const fileSystem = yield* FileSystem.FileSystem;
      const queue = yield* ProviderContinuationRequests.ProviderContinuationRequests;
      const continuationRequests = {
        offer: Effect.fn("CaptainContinuations.offer")(
          (request: ProviderContinuationRequests.ProviderContinuationRequest) =>
            request.threadId === launch.threadId && request.delegatedCompletion === undefined
              ? queue.offer(request)
              : Effect.void,
        ),
      };
      return [
        yield* Claude.makeClaudeAdapterV2({
          instanceId: routes.claude,
          settings: claudeSettings,
          environment: {},
          attachmentsDir: launch.workspace,
          fileSystem,
          path: yield* Path.Path,
          idAllocator,
          random: yield* SecureRandom.SecureRandom,
          queryRunner: yield* Claude.ClaudeAgentSdkQueryRunner,
          continuationRequests,
        }),
        yield* Codex.makeCodexAdapterV2({
          instanceId: routes.codex,
          settings: codexSettings,
          environment: {},
          fileSystem,
          digest: yield* Digest.Digest,
          idAllocator,
          clientFactory: yield* Codex.CodexAppServerClientFactory,
          serverConfig,
          continuationRequests,
        }),
      ];
    }),
  ).pipe(
    Layer.provide(layerCaptainFixture(launch).pipe(Layer.provide(NodeServices.layer))),
    Layer.provide(IdAllocator.layer),
  );
};
