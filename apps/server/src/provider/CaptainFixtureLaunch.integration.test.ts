// @effect-diagnostics nodeBuiltinImport:off -- Read fixture-only file and process markers.
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { CodexSettings, ProviderSessionId, ThreadId } from "@t3tools/contracts";
import * as ProviderEventLoggers from "@t3tools/provider-core/server/ProviderEventLoggers";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import { expect, it } from "@effect/vitest";
import * as Claude from "../orchestration-v2/Adapters/ClaudeAdapterV2.ts";
import * as Codex from "../orchestration-v2/Adapters/CodexAdapterV2.ts";
import * as PortScanner from "../preview/PortScanner.ts";
import { layerCaptainFixture } from "./ProviderOrchestrationAdapterInfrastructure.ts";

const root = process.env.CAPTAIN_LAUNCH_FIXTURE;
const workspace = NodePath.join(root ?? "/missing-fixture", "workspace");
const fixture = {
  client: NodePath.join(root ?? "/missing-fixture", "src/fixture/client"),
  claudeExecutable: NodePath.join(root ?? "/missing-fixture", "src/fixture/fake-claude"),
  workspace,
  threadId: ThreadId.make("fixture-captain"),
  codexInstanceId: Codex.CODEX_DEFAULT_INSTANCE_ID,
};

function verifyTree(kind: string) {
  for (const marker of [kind, kind + ".tool"]) {
    const path = NodePath.join(workspace, marker);
    expect(NodeFS.statSync(path).uid).toBe(65022);
    expect(NodeFS.readFileSync(path, "utf8")).toContain("private-resource denials passed");
  }
}

const verifyStopped = Effect.fn("verifyStopped")(function* (kind: string) {
  const markers = [kind, kind + ".tool"];
  const procPaths = markers.map((marker) => {
    const [pid] = NodeFS.readFileSync(NodePath.join(workspace, marker), "utf8").split("\n");
    expect(pid).toMatch(/^\d+$/);
    return "/proc/" + pid;
  });
  yield* Effect.promise(() =>
    expect
      .poll(() => procPaths.filter(NodeFS.existsSync), { interval: 50, timeout: 2_000 })
      .toEqual([]),
  );
});

const codexSettings = Schema.decodeSync(CodexSettings)({});
const options = Claude.makeClaudeQueryOptions({
  modelSelection: {
    instanceId: Claude.CLAUDE_DEFAULT_INSTANCE_ID,
    model: "claude-sonnet-4-6",
  },
  nativeThreadId: "d40356d0-9d55-44be-8be0-a070543757a1",
  resume: false,
  cwd: workspace,
  environment: { CONTROLLER_TEST_MARKER: "synthetic-only" },
});

const makeLayer = () => {
  return layerCaptainFixture(fixture).pipe(
    Layer.provide(PortScanner.layerTest),
    Layer.provide(
      Layer.succeed(
        ProviderEventLoggers.ProviderEventLoggers,
        ProviderEventLoggers.NoOpProviderEventLoggers,
      ),
    ),
    Layer.provide(Layer.merge(NodeServices.layer, NodeCrypto.layer)),
  );
};

it.live.skipIf(root === undefined)(
  "uses the Claude SDK and Codex app-server with separate custody",
  () =>
    Effect.gen(function* () {
      expect(process.getuid?.()).toBe(65020);
      const claude = yield* Claude.ClaudeAgentSdkQueryRunner;
      const claudeInput = {
        threadId: fixture.threadId,
        providerSessionId: ProviderSessionId.make("fixture-claude"),
        options,
      };
      const { sessionId: _sessionId, ...historyOptions } = options;
      for (const input of [
        { ...claudeInput, threadId: ThreadId.make("alternate-thread") },
        { ...claudeInput, options: { ...options, cwd: "/tmp" } },
        { ...claudeInput, options: { ...options, mcpServers: {} } },
        { ...claudeInput, options: { ...historyOptions, resume: "synthetic-history" } },
        {
          ...claudeInput,
          options: {
            ...options,
            spawnClaudeCodeProcess: () => {
              throw new Error("Unexpected override");
            },
          },
        },
      ]) {
        const refused = yield* claude.open(input).pipe(Effect.flip);
        expect(String(refused.cause)).toContain("unavailable in the captain launch fixture");
      }
      const historyRefused = yield* claude
        .forkSession({
          ...claudeInput,
          sessionId: "synthetic-history",
          environment: {},
          options: {},
        })
        .pipe(Effect.flip);
      expect(String(historyRefused.cause)).toContain("History unavailable");
      const subagent = {
        ...claudeInput,
        dir: workspace,
        agentId: "synthetic-agent",
        sessionId: "synthetic-history",
      };
      expect(
        String((yield* claude.subagentLaunchToolUseId(subagent).pipe(Effect.flip)).cause),
      ).toContain("History unavailable");
      expect(String((yield* claude.subagentModel(subagent).pipe(Effect.flip)).cause)).toContain(
        "History unavailable",
      );

      const session = yield* claude.open(claudeInput);
      yield* Effect.gen(function* () {
        yield* session.offer({
          type: "user",
          parent_tool_use_id: null,
          session_id: "fixture-native",
          message: { role: "user", content: "synthetic stdin" },
        });
        const reply = yield* Stream.runHead(session.messages);
        expect(Option.getOrUndefined(reply)).toMatchObject({
          type: "system",
          subtype: "init",
          session_id: "fixture-native",
        });
        verifyTree("claude");
      }).pipe(Effect.ensuring(session.close.pipe(Effect.orDie)));
      yield* verifyStopped("claude");

      const codex = yield* Codex.CodexAppServerClientFactory;
      const codexInput = {
        instanceId: fixture.codexInstanceId,
        threadId: fixture.threadId,
        providerSessionId: ProviderSessionId.make("fixture-codex"),
        runtimePolicy: {
          runtimeMode: "full-access",
          interactionMode: "default",
          cwd: workspace,
        } as const,
        settings: {
          ...codexSettings,
          binaryPath: "/invalid-probe-path",
          launchArgs: "--strict-config",
        },
        environment: { CONTROLLER_TEST_MARKER: "synthetic-only" },
      };
      const refused = yield* Effect.scoped(
        codex
          .open({
            ...codexInput,
            threadId: ThreadId.make("alternate-thread"),
          })
          .pipe(Effect.flip),
      );
      expect(String(refused.cause)).toContain("outside the captain launch fixture");
      for (const name of ["fixture-term", "fixture-exit", "fixture-ignore-term"]) {
        yield* Effect.gen(function* () {
          const client = yield* codex.open(codexInput);
          const response = yield* client.request("initialize", {
            clientInfo: { name, version: "0" },
          });
          expect(response.userAgent).toBe("fixture/0");
          verifyTree("codex");
          if (name === "fixture-exit") {
            const termination = yield* client.awaitTermination.pipe(Effect.flip);
            expect(termination).toMatchObject({
              code: 37,
              stderr: expect.stringContaining("synthetic launch verified"),
            });
          }
        }).pipe(Effect.scoped);
        yield* verifyStopped("codex");
        if (name !== "fixture-exit") {
          expect(NodeFS.existsSync(NodePath.join(workspace, "codex.term"))).toBe(true);
        }
      }
    }).pipe(Effect.provide(makeLayer())),
);

it.live.skipIf(root === undefined)("refuses launch without the supervisor", () =>
  Effect.gen(function* () {
    const codex = yield* Codex.CodexAppServerClientFactory;
    const client = yield* codex.open({
      instanceId: fixture.codexInstanceId,
      threadId: fixture.threadId,
      providerSessionId: ProviderSessionId.make("fixture-unavailable"),
      runtimePolicy: { runtimeMode: "full-access", interactionMode: "default", cwd: workspace },
      settings: codexSettings,
      environment: {},
    });
    const termination = yield* client.awaitTermination.pipe(Effect.flip);
    expect(termination).toMatchObject({
      code: 125,
      stderr: expect.stringContaining("identity handoff unavailable"),
    });
  }).pipe(Effect.scoped, Effect.provide(makeLayer())),
);
