// @effect-diagnostics nodeBuiltinImport:off -- Disposable test state and custody probes.
// @effect-diagnostics globalFetch:off -- Exercise actual TCP fetch and connection refusal.
// @effect-diagnostics globalFetchInEffect:off -- Exercise the authenticated TCP listener.
import * as NodeFS from "node:fs";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import {
  CommandId,
  EnvironmentId,
  EventId,
  IsoDateTime,
  MessageId,
  ProjectId,
  ProviderInstanceId,
  ScheduledTaskId,
  ThreadId,
} from "@t3tools/contracts";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import * as ProviderEventLoggers from "@t3tools/provider-core/server/ProviderEventLoggers";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Ref from "effect/Ref";
import * as Redacted from "effect/Redacted";
import * as Stream from "effect/Stream";
import { ChildProcess, ChildProcessSpawner } from "effect/process";
import { expect, it } from "@effect/vitest";
import { layerCaptainServer } from "./CaptainServer.ts";
import { ServerConfig } from "./config.ts";
import { CheckpointStore } from "./checkpointing/CheckpointStore.ts";
import { ServerEnvironment, ServerEnvironmentIdentity } from "./environment/ServerEnvironment.ts";
import { GitWorkflowService } from "./git/GitWorkflowService.ts";
import * as McpSessionRegistry from "./mcp/McpSessionRegistry.ts";
import { makeCaptainStage1 } from "./orchestration-v2/CaptainPrivateTransport.ts";
import * as EventSink from "./orchestration-v2/EventSink.ts";
import * as EffectOutbox from "./orchestration-v2/EffectOutbox.ts";
import { captainSwitchCommandId } from "./orchestration-v2/CaptainProviderSwitch.ts";
import * as Orchestrator from "./orchestration-v2/Orchestrator.ts";
import * as RuntimeLayer from "./orchestration-v2/runtimeLayer.ts";
import * as Sqlite from "./persistence/Sqlite.ts";
import * as PortScanner from "./preview/PortScanner.ts";
import { ProjectService } from "./project/ProjectService.ts";
import { ProjectSetupScriptRunner } from "./project/ProjectSetupScriptRunner.ts";
import * as CaptainProcessPolicy from "./provider/CaptainProcessPolicy.ts";
import { ProviderInstanceRegistry } from "./provider/ProviderInstanceRegistry.ts";
import * as ServerSettings from "./serverSettings.ts";
import { TaskFolders } from "./workspace/TaskFolders.ts";

it.effect("refuses controller shell, Git and chained subprocesses", () =>
  Effect.gen(function* () {
    const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
    const shell = ChildProcess.make("/bin/sh", ["-c", "exit 0"]);
    const git = ChildProcess.make("/usr/bin/git", ["--version"]);
    for (const command of [shell, git, ChildProcess.pipeTo(shell, git)]) {
      const error = yield* spawner.exitCode(command).pipe(Effect.flip);
      expect(error.message).toContain("Controller-side process execution is unavailable.");
    }
  }).pipe(Effect.provide(CaptainProcessPolicy.layer)),
);

const root = process.env.CAPTAIN_SERVING_FIXTURE;
const supervisorUnavailable = process.env.CAPTAIN_SUPERVISOR_UNAVAILABLE === "1";
const restart = process.env.CAPTAIN_RESTART === "1";
const port = 43123;
const thread = ThreadId.make("captain-canary");
const claude = ProviderInstanceId.make("claudeAgent");
const codex = ProviderInstanceId.make("codex");
const environment = EnvironmentId.make("captain-canary-env");
const origin = { seat: "canary", enrollment: "initial", environment, thread, parent: null };

it.live.skipIf(root === undefined)(
  "starts the restricted runtime with a real MCP listener and native endpoints",
  () =>
    Effect.gen(function* () {
      const base = root!;
      const workspace = base + "/workspace";
      const endpoint = `http://127.0.0.1:${port}/mcp`;
      const launch = {
        client: base + "/src/fixture/client",
        workspace,
        claudeExecutable: base + "/src/fixture/fake-claude",
        threadId: thread,
        codexInstanceId: codex,
        mcpEndpoint: endpoint,
      };
      const codexQuota = Ref.makeUnsafe<"mismatched" | "exhausted" | "stale" | "available">(
        "mismatched",
      );
      const stage1 = makeCaptainStage1({
        socketPath: base + "/wire/bridge.sock",
        config: {
          origin,
          initial: { provider: "claude", instance: claude, generation: 1 },
          receiptKey: Redacted.make("disposable-receipt"),
          controllerCredential: Redacted.make("disposable-controller"),
        },
        selections: {
          claude: { instanceId: claude, model: "claude-sonnet-4-6" },
          codex: { instanceId: codex, model: "gpt-6-luna" },
        },
        readQuota: Effect.fn("Canary.quota")(function* (route) {
          const value = route.provider === "codex" ? yield* Ref.get(codexQuota) : "available";
          const now = yield* DateTime.now;
          return {
            ...route,
            instance: value === "mismatched" ? claude : route.instance,
            state: value === "exhausted" ? ("EXHAUSTED" as const) : ("AVAILABLE" as const),
            observedAt: DateTime.formatIso(
              value === "stale" ? DateTime.subtract(now, { seconds: 31 }) : now,
            ),
          };
        }),
      });
      const platform = Layer.merge(NodeServices.layer, NodeCrypto.layer);
      const database = Sqlite.layerFromPath(base + "/controller/serving.sqlite").pipe(
        Layer.provide(platform),
      );
      const dependencies = Layer.mergeAll(
        Layer.mock(CheckpointStore)({
          isGitRepository: () => Effect.succeed(false),
          resolveCleanHead: () => Effect.succeed(null),
        }),
        Layer.mock(ProviderInstanceRegistry)({
          getInstance: () => Effect.undefined,
          listInstances: Effect.succeed([]),
        }),
        Layer.mock(GitWorkflowService)({}),
        Layer.mock(TaskFolders)({}),
        Layer.mock(ProjectService)({ getById: () => Effect.succeedNone }),
        Layer.succeed(ProjectSetupScriptRunner, {
          runForThread: Effect.fn("Canary.blockSetup")(() => Effect.die("Project code denied")),
        }),
        Layer.succeed(
          ProviderEventLoggers.ProviderEventLoggers,
          ProviderEventLoggers.NoOpProviderEventLoggers,
        ),
        Layer.succeed(ServerEnvironment, {
          getEnvironmentId: Effect.succeed(environment),
          getDescriptor: Effect.die("Environment descriptor is unavailable."),
        }),
        Layer.succeed(ServerEnvironmentIdentity, { getEnvironmentId: Effect.succeed(environment) }),
        ServerSettings.layerTest({}),
        ServerConfig.layerTest(workspace, base + "/controller"),
        PortScanner.layerTest,
        RuntimeLayer.layerEventSink.pipe(Layer.provideMerge(database)),
      ).pipe(Layer.provideMerge(platform));
      const runtime = layerCaptainServer({ stage1, port, launch, dependencies });
      if (supervisorUnavailable) {
        const error = yield* Effect.scoped(Layer.build(runtime)).pipe(Effect.flip);
        expect(String(error)).toContain("Captain identity supervisor or writer lease unavailable.");
        expect(NodeFS.existsSync(base + "/controller/serving.sqlite")).toBe(false);
        yield* Effect.promise(() => expect(fetch(endpoint)).rejects.toThrow());
        return;
      }
      const tokenPath = base + "/controller/native-session-fixture";
      const postWithToken = (authorization: string) =>
        Effect.promise(() =>
          fetch(endpoint, {
            method: "POST",
            headers: { authorization, "content-type": "application/json" },
            body: "{}",
          }),
        );
      if (restart) {
        const previous = NodeFS.readFileSync(tokenPath, "utf8");
        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const captain = orchestrator.captainProviderSwitch!;
          const route = yield* captain.readThread(stage1.config.controllerCredential);
          expect(route).toMatchObject({ instance: codex, provider: "codex", generation: 2 });
          const projection = yield* orchestrator.getThreadProjection(thread);
          expect(projection.runs.map(({ status }) => status)).toEqual([
            "completed",
            "completed",
            "completed",
          ]);
          expect((yield* postWithToken(previous)).status).toBe(401);
          yield* Effect.logInfo(
            "Fresh controller reopened the canonical writer; previous token rejected",
          );
        }).pipe(Effect.provide(runtime));
        return;
      }
      NodeFS.writeFileSync(base + "/controller-pid", String(process.pid), { mode: 0o644 });
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const sink = yield* EventSink.EventSinkV2;
        const seed = ThreadId.make("seed");
        const projectId = ProjectId.make("staging-project");
        const now = yield* DateTime.now;
        const isoNow = IsoDateTime.make(DateTime.formatIso(now));
        yield* sink.commitProjectCommand({
          commandId: CommandId.make("seed-project"),
          projectId,
          commandType: "project.create",
          acceptedAt: now,
          event: {
            eventId: EventId.make("seed-project"),
            aggregateKind: "project",
            aggregateId: projectId,
            commandId: CommandId.make("seed-project"),
            causationEventId: null,
            correlationId: null,
            metadata: {},
            type: "project.created",
            occurredAt: isoNow,
            payload: {
              projectId,
              title: "Canary",
              workspaceRoot: workspace,
              defaultModelSelection: null,
              scripts: [],
              createdAt: isoNow,
              updatedAt: isoNow,
            },
          },
        });
        yield* orchestrator.dispatch({
          type: "thread.create",
          commandId: CommandId.make("seed"),
          threadId: seed,
          projectId,
          createdBy: "user",
          creationSource: "web",
          title: "Canary",
          modelSelection:
            stage1.config.initial.provider === "claude"
              ? { instanceId: claude, model: "claude-sonnet-4-6" }
              : { instanceId: codex, model: "gpt-6-luna" },
          runtimeMode: "full-access",
          interactionMode: "default",
          branch: null,
          worktreePath: workspace,
        });
        const projection = yield* orchestrator.getThreadProjection(seed);
        yield* sink.write({
          events: [
            {
              id: EventId.make("captain-setup"),
              type: "thread.created",
              threadId: thread,
              providerInstanceId: claude,
              occurredAt: yield* DateTime.now,
              payload: {
                ...projection.thread,
                id: thread,
                lineage: { ...projection.thread.lineage, rootThreadId: thread },
              },
            },
          ],
        });
        const wake = (name: string, scheduled = false) =>
          orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("canary:" + name),
            threadId: thread,
            messageId: MessageId.make("canary:" + name),
            createdBy: "user",
            creationSource: "web",
            text: "synthetic native canary " + name,
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            ...(scheduled ? { scheduledTaskId: ScheduledTaskId.make("canary:schedule") } : {}),
          });
        const projectionWait = (count: number) =>
          Effect.gen(function* () {
            const afterSequence = yield* sink.latestSequence({ threadId: thread });
            const projection = orchestrator.getThreadProjection(thread);
            const matches = (value: Effect.Success<typeof projection>) =>
              value.runs.length === count &&
              ["completed", "failed"].includes(value.runs.at(-1)?.status ?? "");
            const current = yield* projection;
            if (matches(current)) return current;
            const [settled] = yield* sink.stream({ threadId: thread, afterSequence }).pipe(
              Stream.mapEffect(() => projection),
              Stream.filter(matches),
              Stream.take(1),
              Stream.runCollect,
              Effect.timeout("12 seconds"),
            );
            if (settled === undefined) return yield* Effect.die("Captain run did not settle");
            return settled;
          });
        const checkNative = Effect.fn("Canary.checkNative")(function* (
          provider: "claude" | "codex",
          count: number,
        ) {
          const projection = yield* projectionWait(count);
          expect(projection.runs.at(-1)?.status).toBe("completed");
          expect(NodeFS.existsSync(workspace + "/" + provider + ".mcp")).toBe(true);
          expect(NodeFS.readFileSync(workspace + "/" + provider + ".mcp", "utf8")).toBe(
            "captain acquisition only\n",
          );
          expect(projection.thread.id).toBe(thread);
        });
        yield* wake("initial");
        yield* checkNative("claude", 1);
        yield* wake("same-route", true);
        yield* checkNative("claude", 2);
        const sessions = yield* McpProviderSessions.McpProviderSessions;
        const registry = yield* McpSessionRegistry.McpSessionRegistry;
        const old = yield* sessions.read(thread);
        expect(old?.providerInstanceId).toBe(claude);
        const controller = stage1.bind(orchestrator.captainProviderSwitch!);
        for (const value of ["mismatched", "stale", "exhausted"] as const) {
          yield* Ref.set(codexQuota, value);
          const refused = yield* controller.adapter.switchTo("codex").pipe(Effect.flip);
          expect(refused.reason).toBe("Target captain quota is unavailable.");
          expect((yield* controller.adapter.bindingState()).binding?.generation).toBe(1);
        }
        yield* Ref.set(codexQuota, "available");
        yield* controller.adapter.switchTo("codex");
        const commandId = captainSwitchCommandId(stage1.config, {
          provider: "codex",
          instance: codex,
          generation: 2,
        });
        const outbox = yield* EffectOutbox.EffectOutboxV2;
        const switchEffects = yield* outbox.listByCommandId(commandId);
        yield* Effect.forEach(switchEffects, (effect) => outbox.awaitSettled(effect.id), {
          discard: true,
        }).pipe(Effect.timeout("8 seconds"));
        expect((yield* controller.adapter.reconcile)?.status).toBe("active");
        expect(
          yield* registry.resolve(old!.authorizationHeader.slice("Bearer ".length)),
        ).toBeUndefined();
        const oldResponse = yield* postWithToken(old!.authorizationHeader);
        expect(oldResponse.status).toBe(401);
        yield* wake("fallback", true);
        yield* checkNative("codex", 3);
        const current = yield* sessions.read(thread);
        expect(current?.providerInstanceId).toBe(codex);
        yield* Effect.sync(() =>
          NodeFS.writeFileSync(tokenPath, current!.authorizationHeader, { mode: 0o600 }),
        );
        yield* Effect.logInfo(
          "Claude ordinary wake and Codex fallback completed with native MCP acquisition",
        );
      }).pipe(Effect.provide(runtime));
    }),
);
