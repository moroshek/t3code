import { assert, it } from "@effect/vitest";
import {
  CheckpointScopeId,
  CommandId,
  MessageId,
  NodeId,
  type OrchestrationV2AppThread,
  type OrchestrationV2CheckpointScope,
  type OrchestrationV2ExecutionNode,
  type OrchestrationV2ProviderThread,
  type OrchestrationV2Run,
  type OrchestrationV2RunAttempt,
  ProviderDriverKind,
  ProviderInstanceId,
  ProviderSessionId,
  ProviderThreadId,
  RunAttemptId,
  RunId,
  ThreadId,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Ref from "effect/Ref";
import * as Stream from "effect/Stream";

import * as ServerSettings from "../serverSettings.ts";
import * as CheckpointService from "./CheckpointService.ts";
import * as EventSink from "./EventSink.ts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as ProviderEventIngestor from "./ProviderEventIngestor.ts";
import * as McpAppModelContext from "../mcpApps/McpAppModelContext.ts";
import * as PreviewAgentActivity from "../preview/PreviewAgentActivity.ts";
import * as RunExecutionService from "./RunExecutionService.ts";
import * as ThreadCommandExecutor from "./ThreadCommandExecutor.ts";
import * as TurnItemPositionStore from "./TurnItemPositionStore.ts";

const mockEventSink = (implementation: Partial<EventSink.EventSinkV2["Service"]>) =>
  Layer.mock(EventSink.EventSinkV2)({
    consumeProviderEvents: (source, process, after) =>
      source.pipe(
        Stream.mapEffect((event) => process(event).pipe(Effect.andThen(after))),
        Stream.takeUntil(Boolean),
        Stream.runDrain,
      ),
    ...implementation,
  });

const driver = ProviderDriverKind.make("codex");
const rootAppThread = (id: ThreadId) =>
  ({
    id,
    lineage: { parentThreadId: null, relationshipToParent: null, rootThreadId: id },
  }) as OrchestrationV2AppThread;

const layerTurnItemPositionsTest = Layer.mock(TurnItemPositionStore.TurnItemPositionStoreV2)({
  allocate: () => Effect.succeed(1),
});

const layerRunExecutionTest = RunExecutionService.layer.pipe(
  Layer.provide(
    Layer.mergeAll(
      McpAppModelContext.layerEmpty,
      PreviewAgentActivity.layer,
      Layer.mock(CheckpointService.CheckpointServiceV2)({ captureBaseline: () => Effect.void }),
      layerTurnItemPositionsTest,
      mockEventSink({}),
      IdAllocator.layer,
      ThreadCommandExecutor.layer,
      Layer.mock(ProviderEventIngestor.ProviderEventIngestorV2)({
        ingestNormalized: () => Effect.succeed([]),
      }),
      ServerSettings.layerTest(),
    ),
  ),
);

it.effect("recovers a warm resumeTurn when the native conversation requires replacement", () =>
  Effect.gen(function* () {
    const recoveryCalls = yield* Ref.make<
      ReadonlyArray<ProviderAdapter.ProviderAdapterV2TurnInput>
    >([]);
    const threadId = ThreadId.make("thread:run-execution-resume-recover");
    const runId = RunId.make("run:run-execution-resume-recover");
    const attemptId = RunAttemptId.make("attempt:run-execution-resume-recover");
    const providerThreadId = ProviderThreadId.make("provider-thread:run-execution-resume-recover");
    const providerInstanceId = ProviderInstanceId.make("codex");
    const providerSessionId = ProviderSessionId.make("session:run-execution-resume-recover");
    const rootNodeId = NodeId.make("node:run-execution-resume-recover");
    const run = {
      id: runId,
      threadId,
      ordinal: 2,
      providerInstanceId,
    } as OrchestrationV2Run;
    const rootNode = { id: rootNodeId } as OrchestrationV2ExecutionNode;
    const providerThread = {
      id: providerThreadId,
      driver,
      nativeThreadRef: { driver, nativeId: "native-stale", strength: "strong" },
    } as OrchestrationV2ProviderThread;
    const recoveredThread = {
      ...providerThread,
      nativeThreadRef: { driver, nativeId: "native-fresh", strength: "strong" },
    } as OrchestrationV2ProviderThread;
    const attempt = {
      id: attemptId,
      providerTurnId: null,
    } as OrchestrationV2RunAttempt;
    const session = {
      driver,
      events: Stream.empty,
      resumeTurn: () =>
        Effect.fail(
          new ProviderAdapter.ProviderAdapterTurnStartError({
            driver,
            threadId,
            providerThreadId,
            runId,
            cause: new ProviderAdapter.ProviderAdapterProtocolError({
              driver,
              reason: "native_thread_refresh_required",
              detail: "the Codex thread role changed and needs a fresh native conversation",
            }),
          }),
        ),
    } as unknown as ProviderAdapter.ProviderAdapterV2SessionRuntime;

    const runExecution = yield* RunExecutionService.RunExecutionServiceV2;
    yield* runExecution.startRootRun({
      commandId: CommandId.make("command:run-execution-resume-recover"),
      appThread: rootAppThread(threadId),
      providerSessionId,
      session,
      run,
      rootNode,
      checkpointScope: {
        id: CheckpointScopeId.make("checkpoint-scope:run-execution-resume-recover"),
      } as OrchestrationV2CheckpointScope,
      providerThread,
      attempt,
      attemptId,
      providerTurnOrdinal: 2,
      resume: true,
      recoverLostNativeSession: (turnInput) =>
        Ref.update(recoveryCalls, (calls) => [...calls, turnInput]).pipe(
          Effect.as(recoveredThread),
        ),
      message: {
        messageId: MessageId.make("message:run-execution-resume-recover"),
        text: "",
        attachments: [],
        createdBy: "user",
        creationSource: "web",
      },
      modelSelection: { instanceId: providerInstanceId, model: "gpt-5.4" },
      runtimePolicy: {
        runtimeMode: "full-access",
        interactionMode: "default",
        cwd: process.cwd(),
        approvalPolicy: "never",
        sandboxPolicy: {
          type: "readOnly",
          access: { type: "fullAccess" },
          networkAccess: false,
        },
      },
    });

    const calls = yield* Ref.get(recoveryCalls);
    assert.equal(calls.length, 1);
    assert.equal(calls[0]?.resume, true);
  }).pipe(Effect.provide(layerRunExecutionTest)),
);
