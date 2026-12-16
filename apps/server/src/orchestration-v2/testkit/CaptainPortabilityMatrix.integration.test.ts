import { assert, describe, it } from "@effect/vitest";
import {
  CommandId,
  EnvironmentId,
  EventId,
  MessageId,
  type ModelSelection,
  type OrchestrationV2ProviderCapabilities,
  type OrchestrationV2ProviderSession,
  type OrchestrationV2ProviderThread,
  type OrchestrationV2ThreadProjection,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ProviderSessionId,
  ProviderThreadId,
  ProviderTurnId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts";
import { AcpProviderCapabilitiesV2 } from "@t3tools/provider-acp/server/adapter";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import { checkpointWorkspace } from "@t3tools/provider-testing/replayWorkspace";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as PubSub from "effect/PubSub";
import * as Redacted from "effect/Redacted";
import * as Ref from "effect/Ref";
import * as Stream from "effect/Stream";

import { ClaudeProviderCapabilitiesV2 } from "../Adapters/ClaudeAdapterV2.ts";
import { CodexProviderCapabilitiesV2 } from "../Adapters/CodexAdapterV2.ts";
import {
  type CaptainGeneration,
  captainSwitchCommandId,
  makeCaptainProviderSwitch,
} from "../CaptainProviderSwitch.ts";
import * as EffectOutbox from "../EffectOutbox.ts";
import * as EffectWorker from "../EffectWorker.ts";
import * as EventSink from "../EventSink.ts";
import * as Orchestrator from "../Orchestrator.ts";
import * as ProviderAdapterRegistry from "../ProviderAdapterRegistry.ts";
import { CLAUDE_MODEL_SELECTION, CODEX_MODEL_SELECTION } from "./fixtures/shared.ts";
import * as ProviderReplayHarness from "./ProviderReplayHarness.ts";

const CLAUDE_DRIVER = ProviderDriverKind.make("claudeAgent");
const CODEX_DRIVER = ProviderDriverKind.make("codex");
const ANTIGRAVITY_DRIVER = ProviderDriverKind.make("antigravity");

// Mirrors AntigravityProviderCapabilitiesV2 in Adapters/AntigravityAdapterV2.ts (unexported).
const ANTIGRAVITY_CAPABILITIES = {
  ...AcpProviderCapabilitiesV2,
  sessions: {
    ...AcpProviderCapabilitiesV2.sessions,
    supportsModelSwitchInSession: true,
    supportsRuntimeModeSwitchInSession: true,
  },
  tools: {
    ...AcpProviderCapabilitiesV2.tools,
    supportsMcpTools: true,
    supportsBackgroundWait: true,
  },
  subagents: {
    ...AcpProviderCapabilitiesV2.subagents,
    supportsSubagents: true,
  },
} satisfies OrchestrationV2ProviderCapabilities;

const NEON_MODEL_SELECTION: ModelSelection = {
  instanceId: ProviderInstanceId.make("antigravity-neon"),
  model: "gemini-4-neon",
};

interface CapturedTurn {
  readonly driver: ProviderDriverKind;
  readonly instanceId: ProviderInstanceId;
  readonly threadId: ThreadId;
  readonly text: string;
  readonly nativeThreadId: string | null;
  readonly runOrdinal: number;
}

function unimplemented(driver: ProviderDriverKind, detail: string) {
  return Effect.fail(new ProviderAdapter.ProviderAdapterProtocolError({ driver, detail }));
}

function makePortabilityAdapter(input: {
  readonly instanceId: ProviderInstanceId;
  readonly driver: ProviderDriverKind;
  readonly capabilities: OrchestrationV2ProviderCapabilities;
  readonly modelSelection: ModelSelection;
  readonly capturedTurns: Ref.Ref<ReadonlyArray<CapturedTurn>>;
  readonly responseByRunOrdinal: Readonly<Record<number, string>>;
  readonly reasoningByRunOrdinal?: Readonly<Record<number, string>>;
  readonly nativeThreadGeneration?: Ref.Ref<number>;
  readonly failResumeOnce?: Ref.Ref<boolean>;
  readonly holdRunOrdinal?: number;
  readonly holdTurn?: Deferred.Deferred<void>;
  readonly releaseTurn?: Deferred.Deferred<void>;
  readonly heldRunningToolCall?: { readonly id: TurnItemId; readonly toolName: string };
  readonly backgroundWork?: Ref.Ref<boolean>;
  readonly pendingBackgroundWork?: Ref.Ref<boolean>;
}): ProviderAdapter.ProviderAdapterV2["Service"] {
  return {
    instanceId: input.instanceId,
    driver: input.driver,
    getCapabilities: () => Effect.succeed(input.capabilities),
    planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" }),
    openSession: (sessionInput) =>
      Effect.gen(function* () {
        const events = yield* PubSub.unbounded<ProviderAdapter.ProviderAdapterV2Event>();
        const now = yield* DateTime.now;
        const providerSession: OrchestrationV2ProviderSession = {
          id: sessionInput.providerSessionId,
          driver: input.driver,
          providerInstanceId: input.instanceId,
          status: "ready",
          cwd: sessionInput.runtimePolicy.cwd ?? process.cwd(),
          model: input.modelSelection.model,
          capabilities: input.capabilities,
          createdAt: now,
          updatedAt: now,
          lastError: null,
        };
        return {
          instanceId: input.instanceId,
          driver: input.driver,
          providerSessionId: sessionInput.providerSessionId,
          providerSession,
          events: Stream.fromPubSub(events),
          unloadThread: () => Effect.void,
          ...(input.backgroundWork === undefined
            ? {}
            : {
                hasPendingBackgroundWork: Ref.get(input.backgroundWork),
                hasPendingBackgroundWorkForThread: () => Effect.succeed(false),
              }),
          ...(input.pendingBackgroundWork === undefined
            ? {}
            : {
                hasPendingBackgroundWorkForThread: () => Ref.get(input.pendingBackgroundWork!),
              }),
          ensureThread: (threadInput) =>
            Effect.gen(function* () {
              const createdAt = yield* DateTime.now;
              const gen =
                input.nativeThreadGeneration === undefined
                  ? ""
                  : `:${yield* Ref.getAndUpdate(input.nativeThreadGeneration, (n) => n + 1)}`;
              const nativeId = `${input.driver}:${threadInput.threadId}${gen}`;
              return {
                id: ProviderThreadId.make(`provider-thread:${nativeId}`),
                driver: input.driver,
                providerInstanceId: input.instanceId,
                providerSessionId: sessionInput.providerSessionId,
                appThreadId: threadInput.threadId,
                ownerNodeId: null,
                nativeThreadRef: { driver: input.driver, nativeId, strength: "strong" },
                nativeConversationHeadRef: null,
                status: "idle",
                firstRunOrdinal: null,
                lastRunOrdinal: null,
                handoffIds: [],
                contextUsage: null,
                forkedFrom: null,
                createdAt,
                updatedAt: createdAt,
              } satisfies OrchestrationV2ProviderThread;
            }),
          resumeThread: ({ providerThread }) =>
            Effect.gen(function* () {
              if (
                input.failResumeOnce !== undefined &&
                (yield* Ref.getAndSet(input.failResumeOnce, false))
              ) {
                return yield* unimplemented(input.driver, "simulated ACP session loss on return");
              }
              return providerThread;
            }),
          compactThread: () => unimplemented(input.driver, "compactThread unused"),
          startTurn: (turnInput) =>
            Effect.gen(function* () {
              yield* Effect.yieldNow;
              yield* Ref.update(input.capturedTurns, (turns) => [
                ...turns,
                {
                  driver: input.driver,
                  instanceId: input.instanceId,
                  threadId: turnInput.threadId,
                  text: turnInput.message.text,
                  nativeThreadId: turnInput.providerThread.nativeThreadRef?.nativeId ?? null,
                  runOrdinal: turnInput.runOrdinal,
                },
              ]);
              const providerTurnId = ProviderTurnId.make(
                `provider-turn:${input.driver}:${turnInput.threadId}:${turnInput.runOrdinal}`,
              );
              if (
                input.holdTurn !== undefined &&
                turnInput.runOrdinal === (input.holdRunOrdinal ?? 1)
              ) {
                const startedAt = yield* DateTime.now;
                yield* PubSub.publish(events, {
                  type: "provider_turn.updated",
                  driver: input.driver,
                  providerTurn: {
                    id: providerTurnId,
                    providerThreadId: turnInput.providerThread.id,
                    nodeId: turnInput.rootNodeId,
                    runAttemptId: turnInput.attemptId,
                    nativeTurnRef: null,
                    ordinal: turnInput.runOrdinal,
                    status: "running",
                    startedAt,
                    completedAt: null,
                  },
                });
                if (input.heldRunningToolCall !== undefined) {
                  yield* PubSub.publish(events, {
                    type: "turn_item.updated",
                    driver: input.driver,
                    turnItem: {
                      id: input.heldRunningToolCall.id,
                      threadId: turnInput.threadId,
                      runId: turnInput.runId,
                      nodeId: turnInput.rootNodeId,
                      providerThreadId: turnInput.providerThread.id,
                      providerTurnId,
                      nativeItemRef: null,
                      parentItemId: null,
                      ordinal: turnInput.runOrdinal * 100 + 1,
                      status: "running",
                      title: null,
                      startedAt,
                      completedAt: null,
                      updatedAt: startedAt,
                      type: "dynamic_tool",
                      toolName: input.heldRunningToolCall.toolName,
                      input: {},
                    },
                  });
                }
                yield* Deferred.succeed(input.holdTurn, undefined);
                if (input.releaseTurn !== undefined) {
                  yield* Deferred.await(input.releaseTurn);
                }
              }
              const eventTime = yield* DateTime.now;
              const response =
                input.responseByRunOrdinal[turnInput.runOrdinal] ??
                `${input.driver} visible reply ${turnInput.runOrdinal}`;
              const reasoning = input.reasoningByRunOrdinal?.[turnInput.runOrdinal];
              if (reasoning !== undefined) {
                yield* PubSub.publish(events, {
                  type: "turn_item.updated",
                  driver: input.driver,
                  turnItem: {
                    id: TurnItemId.make(
                      `turn-item:${input.driver}:${turnInput.threadId}:${turnInput.runOrdinal}:reasoning`,
                    ),
                    threadId: turnInput.threadId,
                    runId: turnInput.runId,
                    nodeId: turnInput.rootNodeId,
                    providerThreadId: turnInput.providerThread.id,
                    providerTurnId,
                    nativeItemRef: null,
                    parentItemId: null,
                    ordinal: turnInput.runOrdinal * 100 + 2,
                    status: "completed",
                    title: null,
                    startedAt: eventTime,
                    completedAt: eventTime,
                    updatedAt: eventTime,
                    type: "reasoning",
                    text: reasoning,
                    streaming: false,
                  },
                });
              }
              yield* PubSub.publish(events, {
                type: "provider_turn.updated",
                driver: input.driver,
                providerTurn: {
                  id: providerTurnId,
                  providerThreadId: turnInput.providerThread.id,
                  nodeId: turnInput.rootNodeId,
                  runAttemptId: turnInput.attemptId,
                  nativeTurnRef: {
                    driver: input.driver,
                    nativeId: `native-turn:${turnInput.threadId}:${turnInput.runOrdinal}`,
                    strength: "strong",
                  },
                  ordinal: turnInput.runOrdinal,
                  status: "completed",
                  startedAt: eventTime,
                  completedAt: eventTime,
                },
              });
              yield* PubSub.publish(events, {
                type: "turn_item.updated",
                driver: input.driver,
                turnItem: {
                  id: TurnItemId.make(
                    `turn-item:${input.driver}:${turnInput.threadId}:${turnInput.runOrdinal}:assistant`,
                  ),
                  threadId: turnInput.threadId,
                  runId: turnInput.runId,
                  nodeId: turnInput.rootNodeId,
                  providerThreadId: turnInput.providerThread.id,
                  providerTurnId,
                  nativeItemRef: null,
                  parentItemId: null,
                  ordinal: turnInput.runOrdinal * 100 + 3,
                  status: "completed",
                  title: null,
                  startedAt: eventTime,
                  completedAt: eventTime,
                  updatedAt: eventTime,
                  type: "assistant_message",
                  messageId: MessageId.make(
                    `message:${input.driver}:${turnInput.threadId}:${turnInput.runOrdinal}:assistant`,
                  ),
                  text: response,
                  streaming: false,
                },
              });
              yield* PubSub.publish(events, {
                type: "turn.terminal",
                driver: input.driver,
                providerThreadId: turnInput.providerThread.id,
                providerTurnId,
                runOrdinal: turnInput.runOrdinal,
                status: "completed",
                failure: null,
                threadDisposition: "reusable",
              });
            }),
          steerTurn: () => Effect.void,
          interruptTurn: () => Effect.void,
          respondToRuntimeRequest: () => Effect.void,
          readThreadSnapshot: () => unimplemented(input.driver, "readThreadSnapshot unused"),
          rollbackThread: () => unimplemented(input.driver, "rollbackThread unused"),
          forkThread: () => unimplemented(input.driver, "forkThread unused"),
        } satisfies ProviderAdapter.ProviderAdapterV2SessionRuntime;
      }),
  };
}

const waitForIdle = Effect.fn("CaptainPortabilityMatrix.waitForIdle")(function* (
  targetThreadId: ThreadId,
) {
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const eventSink = yield* EventSink.EventSinkV2;
  const isIdle = (projection: OrchestrationV2ThreadProjection) =>
    projection.runs.every(
      (run) => !["queued", "starting", "running", "waiting"].includes(run.status),
    );
  const afterSequence = yield* eventSink.latestSequence();
  const current = yield* orchestrator.getThreadProjection(targetThreadId);
  if (isIdle(current)) return current;
  const [idle] = yield* eventSink.stream({ afterSequence }).pipe(
    Stream.mapEffect(() => orchestrator.getThreadProjection(targetThreadId)),
    Stream.filter(isIdle),
    Stream.take(1),
    Stream.runCollect,
  );
  if (idle === undefined) {
    return yield* Effect.die(new Error("Event stream ended before thread went idle"));
  }
  return idle;
});

const seedCaptainRoot = Effect.fn("CaptainPortabilityMatrix.seedCaptainRoot")(function* (input: {
  readonly projectId: ProjectId;
  readonly captainThreadId: ThreadId;
  readonly seedThreadId: ThreadId;
  readonly modelSelection: ModelSelection;
  readonly cwd: string;
}) {
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const eventSink = yield* EventSink.EventSinkV2;
  yield* orchestrator.dispatch({
    type: "thread.create",
    commandId: CommandId.make(`matrix:seed:${input.seedThreadId}`),
    threadId: input.seedThreadId,
    projectId: input.projectId,
    createdBy: "user",
    creationSource: "web",
    title: "Captain portability seed",
    modelSelection: input.modelSelection,
    runtimeMode: "full-access",
    interactionMode: "default",
    branch: null,
    worktreePath: input.cwd,
  });
  const { thread } = yield* orchestrator.getThreadProjection(input.seedThreadId);
  yield* eventSink.write({
    events: [
      {
        id: EventId.make(`matrix:enroll:${input.captainThreadId}`),
        type: "thread.created",
        threadId: input.captainThreadId,
        providerInstanceId: input.modelSelection.instanceId,
        occurredAt: yield* DateTime.now,
        payload: {
          ...thread,
          id: input.captainThreadId,
          lineage: { ...thread.lineage, rootThreadId: input.captainThreadId },
        },
      },
    ],
  });
});

describe("captain portability offline test matrix", () => {
  it.live.each([
    {
      name: "claude -> codex -> claude",
      firstProvider: "claude" as const,
      secondProvider: "codex" as const,
      firstSelection: CLAUDE_MODEL_SELECTION,
      secondSelection: CODEX_MODEL_SELECTION,
      firstDriver: CLAUDE_DRIVER,
      secondDriver: CODEX_DRIVER,
    },
    {
      name: "codex -> claude -> codex",
      firstProvider: "codex" as const,
      secondProvider: "claude" as const,
      firstSelection: CODEX_MODEL_SELECTION,
      secondSelection: CLAUDE_MODEL_SELECTION,
      firstDriver: CODEX_DRIVER,
      secondDriver: CLAUDE_DRIVER,
    },
  ])(
    "preserves visible history, excludes private reasoning, and enforces generation on $name",
    ({
      name,
      firstProvider,
      secondProvider,
      firstSelection,
      secondSelection,
      firstDriver,
      secondDriver,
    }) =>
      Effect.gen(function* () {
        const slug = name.replaceAll(/[^a-z0-9]+/g, "-");
        const cwd = yield* checkpointWorkspace(`captain-matrix-${slug}`);
        const capturedTurns = yield* Ref.make<ReadonlyArray<CapturedTurn>>([]);
        const nativeThreadGeneration = yield* Ref.make(0);
        const captainThreadId = ThreadId.make(`thread:captain-matrix:${slug}`);
        const seedThreadId = ThreadId.make(`thread:captain-matrix-seed:${slug}`);
        const projectId = ProjectId.make(`project:captain-matrix:${slug}`);
        const credential = Redacted.make("synthetic-matrix-controller-credential");
        const origin = {
          seat: `matrix-seat-${slug}`,
          enrollment: `matrix-enrollment-${slug}`,
          environment: EnvironmentId.make("matrix-env"),
          thread: captainThreadId,
          parent: null,
        } as const;
        const gen1: CaptainGeneration = {
          generation: 1,
          provider: firstProvider,
          instance: firstSelection.instanceId,
        };
        const gen2: CaptainGeneration = {
          generation: 2,
          provider: secondProvider,
          instance: secondSelection.instanceId,
        };
        const gen3: CaptainGeneration = {
          generation: 3,
          provider: firstProvider,
          instance: firstSelection.instanceId,
        };
        const reservation = yield* Ref.make<
          typeof origin & CaptainGeneration & { readonly phase: "pending" | "active" }
        >({ ...origin, ...gen1, phase: "active" });

        const adapters = ProviderAdapterRegistry.layerFromAdapters([
          makePortabilityAdapter({
            instanceId: CLAUDE_MODEL_SELECTION.instanceId,
            driver: CLAUDE_DRIVER,
            capabilities: ClaudeProviderCapabilitiesV2,
            modelSelection: CLAUDE_MODEL_SELECTION,
            capturedTurns,
            nativeThreadGeneration,
            responseByRunOrdinal: {
              1: "VISIBLE_GEN1_FROM_CLAUDE",
              2: "VISIBLE_GEN2_FROM_CLAUDE",
              3: "VISIBLE_GEN3_FROM_CLAUDE",
            },
            reasoningByRunOrdinal: {
              1: "PRIVATE_REASONING_GEN1_CLAUDE",
              2: "PRIVATE_REASONING_GEN2_CLAUDE",
            },
          }),
          makePortabilityAdapter({
            instanceId: CODEX_MODEL_SELECTION.instanceId,
            driver: CODEX_DRIVER,
            capabilities: CodexProviderCapabilitiesV2,
            modelSelection: CODEX_MODEL_SELECTION,
            capturedTurns,
            nativeThreadGeneration,
            responseByRunOrdinal: {
              1: "VISIBLE_GEN1_FROM_CODEX",
              2: "VISIBLE_GEN2_FROM_CODEX",
              3: "VISIBLE_GEN3_FROM_CODEX",
            },
            reasoningByRunOrdinal: {
              1: "PRIVATE_REASONING_GEN1_CODEX",
              2: "PRIVATE_REASONING_GEN2_CODEX",
            },
          }),
        ]);

        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const captain = orchestrator.captainProviderSwitch!;
          yield* seedCaptainRoot({
            projectId,
            captainThreadId,
            seedThreadId,
            modelSelection: firstSelection,
            cwd,
          });

          const send = (key: string) =>
            Effect.gen(function* () {
              yield* orchestrator.dispatch({
                type: "message.dispatch",
                commandId: CommandId.make(`matrix:${slug}:${key}`),
                threadId: captainThreadId,
                messageId: MessageId.make(`matrix:${slug}:${key}`),
                createdBy: "user",
                creationSource: "web",
                text: key,
                attachments: [],
                dispatchMode: { type: "start_immediately" },
              });
              yield* waitForIdle(captainThreadId);
              yield* worker.drain();
            });

          // Generation 1: establish initial visible + private history.
          yield* send("gen1 work");
          assert.equal((yield* captain.readThread(credential))?.generation, 1);

          // Same-instance switch must be refused.
          const sameInstance = yield* Effect.result(
            captain.switchRoute(credential, gen1, { ...gen1, generation: 2 }, firstSelection),
          );
          assert.equal(sameInstance._tag, "Failure");

          // Generation 1 -> 2 forward switch.
          yield* Ref.set(reservation, { ...origin, ...gen2, phase: "pending" });
          yield* captain.switchRoute(credential, gen1, gen2, secondSelection);
          yield* worker.drain();
          assert.deepInclude(yield* captain.readThread(credential), { origin, ...gen2 });
          yield* Ref.set(reservation, { ...origin, ...gen2, phase: "active" });

          yield* send("gen2 continuation");

          // Generation 2 -> 3 reverse switch.
          yield* Ref.set(reservation, { ...origin, ...gen3, phase: "pending" });
          // Stale expected generation (gen1) and skipped generation (gen5) must both be refused.
          assert.equal(
            (yield* Effect.result(captain.switchRoute(credential, gen1, gen3, firstSelection)))
              ._tag,
            "Failure",
          );
          assert.equal(
            (yield* Effect.result(
              captain.switchRoute(credential, gen2, { ...gen3, generation: 5 }, firstSelection),
            ))._tag,
            "Failure",
          );
          yield* captain.switchRoute(credential, gen2, gen3, firstSelection);
          yield* worker.drain();
          assert.deepInclude(yield* captain.readThread(credential), { origin, ...gen3 });
          yield* Ref.set(reservation, { ...origin, ...gen3, phase: "active" });

          yield* send("gen3 reverse continuation");

          const turns = yield* Ref.get(capturedTurns);
          assert.lengthOf(turns, 3);
          assert.deepEqual(
            turns.map((turn) => [turn.threadId, turn.driver]),
            [
              [captainThreadId, firstDriver],
              [captainThreadId, secondDriver],
              [captainThreadId, firstDriver],
            ],
          );
          // Distinct native conversations across provider switch boundary.
          assert.notEqual(turns[0]!.nativeThreadId, turns[1]!.nativeThreadId);
          assert.notEqual(turns[1]!.nativeThreadId, turns[2]!.nativeThreadId);
          assert.notEqual(turns[0]!.nativeThreadId, turns[2]!.nativeThreadId);

          const expectedVisibleGen1 =
            firstProvider === "claude" ? "VISIBLE_GEN1_FROM_CLAUDE" : "VISIBLE_GEN1_FROM_CODEX";
          const expectedPrivateGen1 =
            firstProvider === "claude"
              ? "PRIVATE_REASONING_GEN1_CLAUDE"
              : "PRIVATE_REASONING_GEN1_CODEX";
          const expectedVisibleGen2 =
            secondProvider === "claude" ? "VISIBLE_GEN2_FROM_CLAUDE" : "VISIBLE_GEN2_FROM_CODEX";
          const expectedPrivateGen2 =
            secondProvider === "claude"
              ? "PRIVATE_REASONING_GEN2_CLAUDE"
              : "PRIVATE_REASONING_GEN2_CODEX";

          assert.include(turns[1]!.text, expectedVisibleGen1);
          assert.notInclude(turns[1]!.text, expectedPrivateGen1);
          assert.include(turns[2]!.text, expectedVisibleGen2);
          assert.include(turns[2]!.text, expectedVisibleGen1);
          assert.notInclude(turns[2]!.text, expectedPrivateGen1);
          assert.notInclude(turns[2]!.text, expectedPrivateGen2);
        }).pipe(
          Effect.provide(
            ProviderReplayHarness.layerWithRegistry(
              {
                name: `captain-matrix-${slug}`,
                runtimePolicyOverride: {
                  cwd,
                  approvalPolicy: "never",
                  sandboxPolicy: { type: "readOnly" },
                },
              },
              adapters,
              {
                captainSwitch: {
                  origin,
                  initial: gen1,
                  routes: {
                    claude: CLAUDE_MODEL_SELECTION.instanceId,
                    codex: CODEX_MODEL_SELECTION.instanceId,
                  },
                  receiptKey: Redacted.make("synthetic-matrix-receipt-key"),
                  controllerCredential: credential,
                  readReservation: () => Ref.get(reservation),
                },
              },
            ),
          ),
        );
      }),
  );

  it.live(
    "blocks captain switch while a running tool call or queued run is pending and succeeds once settled",
    () =>
      Effect.gen(function* () {
        const cwd = yield* checkpointWorkspace("captain-pending-tool-queue");
        const capturedTurns = yield* Ref.make<ReadonlyArray<CapturedTurn>>([]);
        const turn1Held = yield* Deferred.make<void>();
        const releaseTurn1 = yield* Deferred.make<void>();
        const captainThreadId = ThreadId.make("thread:captain-pending-tool-queue");
        const seedThreadId = ThreadId.make("thread:captain-pending-tool-queue-seed");
        const projectId = ProjectId.make("project:captain-pending-tool-queue");
        const credential = Redacted.make("synthetic-pending-controller-credential");
        const origin = {
          seat: "matrix-pending-seat",
          enrollment: "matrix-pending-enrollment",
          environment: EnvironmentId.make("matrix-env"),
          thread: captainThreadId,
          parent: null,
        } as const;
        const gen1: CaptainGeneration = {
          generation: 1,
          provider: "claude",
          instance: CLAUDE_MODEL_SELECTION.instanceId,
        };
        const gen2: CaptainGeneration = {
          generation: 2,
          provider: "codex",
          instance: CODEX_MODEL_SELECTION.instanceId,
        };
        const reservation = yield* Ref.make<
          typeof origin & CaptainGeneration & { readonly phase: "pending" | "active" }
        >({ ...origin, ...gen1, phase: "active" });

        const adapters = ProviderAdapterRegistry.layerFromAdapters([
          makePortabilityAdapter({
            instanceId: CLAUDE_MODEL_SELECTION.instanceId,
            driver: CLAUDE_DRIVER,
            capabilities: ClaudeProviderCapabilitiesV2,
            modelSelection: CLAUDE_MODEL_SELECTION,
            capturedTurns,
            responseByRunOrdinal: {
              1: "Turn 1 settled after tool",
              2: "Queued turn 2 settled",
            },
            holdRunOrdinal: 1,
            holdTurn: turn1Held,
            releaseTurn: releaseTurn1,
            heldRunningToolCall: {
              id: TurnItemId.make("turn-item:captain-pending-tool"),
              toolName: "Bash",
            },
          }),
          makePortabilityAdapter({
            instanceId: CODEX_MODEL_SELECTION.instanceId,
            driver: CODEX_DRIVER,
            capabilities: CodexProviderCapabilitiesV2,
            modelSelection: CODEX_MODEL_SELECTION,
            capturedTurns,
            responseByRunOrdinal: { 3: "Codex after pending work drained" },
          }),
        ]);

        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const eventSink = yield* EventSink.EventSinkV2;
          const captain = orchestrator.captainProviderSwitch!;
          const config = {
            origin,
            receiptKey: Redacted.make("synthetic-pending-receipt-key"),
          };

          yield* seedCaptainRoot({
            projectId,
            captainThreadId,
            seedThreadId,
            modelSelection: CLAUDE_MODEL_SELECTION,
            cwd,
          });

          // Start run 1 (holds with a running tool call) and queue run 2 behind it.
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("matrix-pending:msg1"),
            threadId: captainThreadId,
            messageId: MessageId.make("matrix-pending:msg1"),
            createdBy: "user",
            creationSource: "web",
            text: "Start running tool",
            attachments: [],
            dispatchMode: { type: "start_immediately" },
          });
          yield* Deferred.await(turn1Held);
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("matrix-pending:msg2"),
            threadId: captainThreadId,
            messageId: MessageId.make("matrix-pending:msg2"),
            createdBy: "user",
            creationSource: "web",
            text: "Queued follow-up",
            attachments: [],
            dispatchMode: { type: "queue_after_active" },
          });

          // Reserve gen 2 and attempt switch while active tool + queued run exist.
          yield* Ref.set(reservation, { ...origin, ...gen2, phase: "pending" });
          const blocked = yield* Effect.result(
            captain.switchRoute(credential, gen1, gen2, CODEX_MODEL_SELECTION),
          );
          assert.equal(blocked._tag, "Failure");
          if (blocked._tag === "Failure") {
            assert.equal(blocked.failure.reason, "Captain thread is stale or busy.");
          }
          // No switch event committed while busy.
          const switchEventsWhileBusy = yield* eventSink
            .readByCommandId({ commandId: captainSwitchCommandId(config, gen2) })
            .pipe(Stream.runCollect);
          assert.isEmpty(switchEventsWhileBusy);
          assert.equal(
            (yield* orchestrator.getThreadProjection(captainThreadId)).thread.providerInstanceId,
            CLAUDE_MODEL_SELECTION.instanceId,
          );

          // Settle both run 1 and queued run 2; now the same gen 2 switch succeeds.
          yield* Deferred.succeed(releaseTurn1, undefined);
          yield* waitForIdle(captainThreadId);
          yield* worker.drain();

          yield* captain.switchRoute(credential, gen1, gen2, CODEX_MODEL_SELECTION);
          yield* worker.drain();
          assert.deepInclude(yield* captain.readThread(credential), { origin, ...gen2 });
          yield* Ref.set(reservation, { ...origin, ...gen2, phase: "active" });

          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("matrix-pending:msg3"),
            threadId: captainThreadId,
            messageId: MessageId.make("matrix-pending:msg3"),
            createdBy: "user",
            creationSource: "web",
            text: "Wake on codex",
            attachments: [],
            dispatchMode: { type: "start_immediately" },
          });
          yield* waitForIdle(captainThreadId);
          yield* worker.drain();

          const turns = yield* Ref.get(capturedTurns);
          assert.lengthOf(turns, 3);
          assert.equal(turns[2]!.driver, CODEX_DRIVER);
          assert.include(turns[2]!.text, "Queued turn 2 settled");
        }).pipe(
          Effect.provide(
            ProviderReplayHarness.layerWithRegistry(
              {
                name: "captain-pending-tool-queue",
                runtimePolicyOverride: {
                  cwd,
                  approvalPolicy: "never",
                  sandboxPolicy: { type: "readOnly" },
                },
              },
              adapters,
              {
                captainSwitch: {
                  origin,
                  initial: gen1,
                  routes: {
                    claude: CLAUDE_MODEL_SELECTION.instanceId,
                    codex: CODEX_MODEL_SELECTION.instanceId,
                  },
                  receiptKey: Redacted.make("synthetic-pending-receipt-key"),
                  controllerCredential: credential,
                  readReservation: () => Ref.get(reservation),
                },
              },
            ),
          ),
        );
      }),
  );

  it.live(
    "holds reservation until native background work drains and recovers only an explicit rejection",
    () =>
      Effect.gen(function* () {
        const cwd = yield* checkpointWorkspace("captain-idle-bg-work");
        const capturedTurns = yield* Ref.make<ReadonlyArray<CapturedTurn>>([]);
        const claudeBackgroundWork = yield* Ref.make(true);
        const captainThreadId = ThreadId.make("thread:captain-idle-bg-work");
        const seedThreadId = ThreadId.make("thread:captain-idle-bg-work-seed");
        const projectId = ProjectId.make("project:captain-idle-bg-work");
        const credential = Redacted.make("synthetic-bg-controller-credential");
        const origin = {
          seat: "matrix-bg-seat",
          enrollment: "matrix-bg-enrollment",
          environment: EnvironmentId.make("matrix-env"),
          thread: captainThreadId,
          parent: null,
        } as const;
        const gen1: CaptainGeneration = {
          generation: 1,
          provider: "claude",
          instance: CLAUDE_MODEL_SELECTION.instanceId,
        };
        const gen2: CaptainGeneration = {
          generation: 2,
          provider: "codex",
          instance: CODEX_MODEL_SELECTION.instanceId,
        };
        const reservation = yield* Ref.make<
          typeof origin & CaptainGeneration & { readonly phase: "pending" | "active" }
        >({ ...origin, ...gen1, phase: "active" });

        const adapters = ProviderAdapterRegistry.layerFromAdapters([
          makePortabilityAdapter({
            instanceId: CLAUDE_MODEL_SELECTION.instanceId,
            driver: CLAUDE_DRIVER,
            capabilities: ClaudeProviderCapabilitiesV2,
            modelSelection: CLAUDE_MODEL_SELECTION,
            capturedTurns,
            responseByRunOrdinal: { 1: "Started detached background task" },
            backgroundWork: claudeBackgroundWork,
          }),
          makePortabilityAdapter({
            instanceId: CODEX_MODEL_SELECTION.instanceId,
            driver: CODEX_DRIVER,
            capabilities: CodexProviderCapabilitiesV2,
            modelSelection: CODEX_MODEL_SELECTION,
            capturedTurns,
            responseByRunOrdinal: {},
          }),
        ]);

        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const captain = orchestrator.captainProviderSwitch!;
          yield* seedCaptainRoot({
            projectId,
            captainThreadId,
            seedThreadId,
            modelSelection: CLAUDE_MODEL_SELECTION,
            cwd,
          });

          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("matrix-bg:msg1"),
            threadId: captainThreadId,
            messageId: MessageId.make("matrix-bg:msg1"),
            createdBy: "user",
            creationSource: "web",
            text: "Launch background work",
            attachments: [],
            dispatchMode: { type: "start_immediately" },
          });
          yield* waitForIdle(captainThreadId);
          yield* worker.drain();

          const reserve = Ref.set(reservation, { ...origin, ...gen2, phase: "pending" }).pipe(
            Effect.as(gen2.generation),
          );
          const switchToCodex = captain.switchRoute(credential, gen1, gen2, CODEX_MODEL_SELECTION, {
            reserve,
          });
          const refused = yield* Effect.flip(switchToCodex);
          assert.equal(refused.reason, "Captain thread is stale or busy.");
          assert.equal((yield* Ref.get(reservation)).phase, "active");
          assert.deepInclude(yield* captain.readThread(credential), { origin, ...gen1 });

          yield* Ref.set(claudeBackgroundWork, false);
          const outbox = yield* EffectOutbox.EffectOutboxV2;
          yield* outbox.enqueue([
            {
              id: "effect:captain-outstanding",
              availableAt: DateTime.add(yield* DateTime.now, { hours: 1 }),
              commandId: CommandId.make("captain-outstanding"),
              threadId: captainThreadId,
              request: {
                type: "provider-session.detach",
                providerSessionId: ProviderSessionId.make("session:captain-outstanding"),
              },
            },
          ]);
          assert.equal(
            (yield* Effect.flip(switchToCodex)).reason,
            "Captain thread is stale or busy.",
          );
          assert.equal((yield* Ref.get(reservation)).phase, "active");
          yield* outbox.cancelUnsettled({
            threadId: captainThreadId,
            effectTypes: ["provider-session.detach"],
            reason: "fixture settled",
          });
          // Simulate background work arriving *during* begin. Dispatch must reject
          // rather than kill it, and subsequent settlement cannot invent a success.
          const raced = yield* Effect.flip(
            captain.switchRoute(credential, gen1, gen2, CODEX_MODEL_SELECTION, {
              reserve: reserve.pipe(Effect.tap(() => Ref.set(claudeBackgroundWork, true))),
            }),
          );
          assert.equal(raced.reason, "Switch dispatch unavailable.");
          yield* Effect.flip(
            orchestrator.dispatch({
              type: "message.dispatch",
              commandId: CommandId.make("matrix-bg:premature"),
              threadId: captainThreadId,
              messageId: MessageId.make("matrix-bg:premature"),
              createdBy: "user",
              creationSource: "web",
              text: "Should not start while pending",
              attachments: [],
              dispatchMode: { type: "start_immediately" },
            }),
          );
          assert.equal((yield* Ref.get(reservation)).phase, "pending");
          assert.isNull(yield* captain.readThread(credential));
          yield* Ref.set(claudeBackgroundWork, false);
          yield* Effect.flip(captain.switchRoute(credential, gen1, gen2, CODEX_MODEL_SELECTION));
          yield* captain.switchRoute(credential, gen1, gen2, CODEX_MODEL_SELECTION, {
            resume: true,
          });
          yield* worker.drain();
          assert.deepInclude(yield* captain.readThread(credential), { origin, ...gen2 });
          yield* Effect.flip(
            captain.switchRoute(credential, gen1, gen2, CODEX_MODEL_SELECTION, { resume: true }),
          );
        }).pipe(
          Effect.provide(
            ProviderReplayHarness.layerWithRegistry(
              {
                name: "captain-idle-bg-work",
                runtimePolicyOverride: {
                  cwd,
                  approvalPolicy: "never",
                  sandboxPolicy: { type: "readOnly" },
                },
              },
              adapters,
              {
                captainSwitch: {
                  origin,
                  initial: gen1,
                  routes: {
                    claude: CLAUDE_MODEL_SELECTION.instanceId,
                    codex: CODEX_MODEL_SELECTION.instanceId,
                  },
                  receiptKey: Redacted.make("synthetic-bg-receipt-key"),
                  controllerCredential: credential,
                  readReservation: () => Ref.get(reservation),
                },
              },
            ),
          ),
        );
      }),
  );

  it.live.each([
    {
      name: "antigravity(neon) -> claude -> antigravity(neon) [resume]",
      peerDriver: CLAUDE_DRIVER,
      peerSelection: CLAUDE_MODEL_SELECTION,
      peerCapabilities: ClaudeProviderCapabilitiesV2,
      loseNeonSessionOnReturn: false,
    },
    {
      name: "antigravity(neon) -> codex -> antigravity(neon) [resume]",
      peerDriver: CODEX_DRIVER,
      peerSelection: CODEX_MODEL_SELECTION,
      peerCapabilities: CodexProviderCapabilitiesV2,
      loseNeonSessionOnReturn: false,
    },
    {
      name: "antigravity(neon) -> codex -> antigravity(neon) [fresh-replacement]",
      peerDriver: CODEX_DRIVER,
      peerSelection: CODEX_MODEL_SELECTION,
      peerCapabilities: CodexProviderCapabilitiesV2,
      loseNeonSessionOnReturn: true,
    },
  ])(
    "supports ordinary-tier bidirectional $name with inline visible handoff",
    ({ name, peerDriver, peerSelection, peerCapabilities, loseNeonSessionOnReturn }) =>
      Effect.gen(function* () {
        const slug = name.replaceAll(/[^a-z0-9]+/g, "-");
        const cwd = yield* checkpointWorkspace(`neon-ordinary-${slug}`);
        const capturedTurns = yield* Ref.make<ReadonlyArray<CapturedTurn>>([]);
        const neonNativeGeneration = yield* Ref.make(1);
        const failResumeOnce = yield* Ref.make(loseNeonSessionOnReturn);
        const testThreadId = ThreadId.make(`thread:neon-ordinary:${slug}`);
        const testProjectId = ProjectId.make(`project:neon-ordinary:${slug}`);

        const adapters = ProviderAdapterRegistry.layerFromAdapters([
          makePortabilityAdapter({
            instanceId: NEON_MODEL_SELECTION.instanceId,
            driver: ANTIGRAVITY_DRIVER,
            capabilities: ANTIGRAVITY_CAPABILITIES,
            modelSelection: NEON_MODEL_SELECTION,
            capturedTurns,
            nativeThreadGeneration: neonNativeGeneration,
            failResumeOnce,
            responseByRunOrdinal: {
              1: "VISIBLE_NEON_TURN1",
              3: "VISIBLE_NEON_TURN3_RETURN",
            },
            reasoningByRunOrdinal: {
              1: "PRIVATE_NEON_REASONING_TURN1",
            },
          }),
          makePortabilityAdapter({
            instanceId: peerSelection.instanceId,
            driver: peerDriver,
            capabilities: peerCapabilities,
            modelSelection: peerSelection,
            capturedTurns,
            responseByRunOrdinal: {
              2: "VISIBLE_PEER_TURN2",
            },
            reasoningByRunOrdinal: {
              2: "PRIVATE_PEER_REASONING_TURN2",
            },
          }),
        ]);

        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          yield* orchestrator.dispatch({
            type: "thread.create",
            commandId: CommandId.make(`neon:${slug}:create`),
            threadId: testThreadId,
            projectId: testProjectId,
            createdBy: "user",
            creationSource: "web",
            title: `Ordinary ${name}`,
            modelSelection: NEON_MODEL_SELECTION,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: cwd,
          });

          const send = (step: number, text: string, modelSelection: ModelSelection) =>
            Effect.gen(function* () {
              yield* orchestrator.dispatch({
                type: "message.dispatch",
                commandId: CommandId.make(`neon:${slug}:msg-${step}`),
                threadId: testThreadId,
                messageId: MessageId.make(`neon:${slug}:msg-${step}`),
                createdBy: "user",
                creationSource: "web",
                text,
                attachments: [],
                modelSelection,
                dispatchMode: { type: "start_immediately" },
              });
              yield* waitForIdle(testThreadId);
              yield* worker.drain();
            });

          yield* send(1, "Start on Neon", NEON_MODEL_SELECTION);
          yield* send(2, "Switch to peer", peerSelection);
          yield* send(3, "Return to Neon", NEON_MODEL_SELECTION);

          const turns = yield* Ref.get(capturedTurns);
          assert.lengthOf(turns, 3);
          assert.deepEqual(
            turns.map((turn) => [turn.threadId, turn.driver]),
            [
              [testThreadId, ANTIGRAVITY_DRIVER],
              [testThreadId, peerDriver],
              [testThreadId, ANTIGRAVITY_DRIVER],
            ],
          );
          if (loseNeonSessionOnReturn) {
            // Forced replacement after resume failure opens a fresh native session and carries full bounded visible history.
            assert.notEqual(turns[0]!.nativeThreadId, turns[2]!.nativeThreadId);
            assert.include(turns[2]!.text, "VISIBLE_NEON_TURN1");
            assert.notInclude(turns[2]!.text, "PRIVATE_NEON_REASONING_TURN1");
          } else {
            // Antigravity ACP resumes its native session and carries peer delta inline.
            assert.equal(turns[0]!.nativeThreadId, turns[2]!.nativeThreadId);
          }
          // Turn 2 receives Neon's visible output without private reasoning.
          assert.include(turns[1]!.text, "VISIBLE_NEON_TURN1");
          assert.notInclude(turns[1]!.text, "PRIVATE_NEON_REASONING_TURN1");
          // Turn 3 returning to Neon receives peer's visible output inline without private reasoning.
          assert.include(turns[2]!.text, "VISIBLE_PEER_TURN2");
          assert.notInclude(turns[2]!.text, "PRIVATE_PEER_REASONING_TURN2");
        }).pipe(
          Effect.provide(
            ProviderReplayHarness.layerWithRegistry(
              {
                name: `neon-ordinary-${slug}`,
                runtimePolicyOverride: {
                  cwd,
                  approvalPolicy: "never",
                  sandboxPolicy: { type: "readOnly" },
                },
              },
              adapters,
            ),
          ),
        );
      }),
  );

  it.live(
    "refuses an ordinary-tier switch away from Antigravity while background work is pending and allows it once settled",
    () =>
      Effect.gen(function* () {
        const cwd = yield* checkpointWorkspace("neon-bg-refusal");
        const capturedTurns = yield* Ref.make<ReadonlyArray<CapturedTurn>>([]);
        const neonBackgroundWork = yield* Ref.make(true);
        const testThreadId = ThreadId.make("thread:neon-bg-refusal");
        const testProjectId = ProjectId.make("project:neon-bg-refusal");

        const adapters = ProviderAdapterRegistry.layerFromAdapters([
          makePortabilityAdapter({
            instanceId: NEON_MODEL_SELECTION.instanceId,
            driver: ANTIGRAVITY_DRIVER,
            capabilities: ANTIGRAVITY_CAPABILITIES,
            modelSelection: NEON_MODEL_SELECTION,
            capturedTurns,
            responseByRunOrdinal: { 1: "Neon started a background command" },
            pendingBackgroundWork: neonBackgroundWork,
          }),
          makePortabilityAdapter({
            instanceId: CODEX_MODEL_SELECTION.instanceId,
            driver: CODEX_DRIVER,
            capabilities: CodexProviderCapabilitiesV2,
            modelSelection: CODEX_MODEL_SELECTION,
            capturedTurns,
            responseByRunOrdinal: {},
          }),
        ]);

        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          yield* orchestrator.dispatch({
            type: "thread.create",
            commandId: CommandId.make("neon-bg:create"),
            threadId: testThreadId,
            projectId: testProjectId,
            createdBy: "user",
            creationSource: "web",
            title: "Neon background refusal",
            modelSelection: NEON_MODEL_SELECTION,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: cwd,
          });
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("neon-bg:msg1"),
            threadId: testThreadId,
            messageId: MessageId.make("neon-bg:msg1"),
            createdBy: "user",
            creationSource: "web",
            text: "Start background command",
            attachments: [],
            modelSelection: NEON_MODEL_SELECTION,
            dispatchMode: { type: "start_immediately" },
          });
          yield* waitForIdle(testThreadId);
          yield* worker.drain();

          const refused = yield* orchestrator
            .dispatch({
              type: "thread.model-selection.set",
              commandId: CommandId.make("neon-bg:switch-busy"),
              threadId: testThreadId,
              modelSelection: CODEX_MODEL_SELECTION,
            })
            .pipe(Effect.flip);
          assert.include(String(refused.cause), "still running background agents or commands");
          assert.equal(
            (yield* orchestrator.getThreadProjection(testThreadId)).thread.providerInstanceId,
            NEON_MODEL_SELECTION.instanceId,
          );

          yield* Ref.set(neonBackgroundWork, false);
          yield* orchestrator.dispatch({
            type: "thread.model-selection.set",
            commandId: CommandId.make("neon-bg:switch-idle"),
            threadId: testThreadId,
            modelSelection: CODEX_MODEL_SELECTION,
          });
          yield* worker.drain();
          assert.equal(
            (yield* orchestrator.getThreadProjection(testThreadId)).thread.providerInstanceId,
            CODEX_MODEL_SELECTION.instanceId,
          );
        }).pipe(
          Effect.provide(
            ProviderReplayHarness.layerWithRegistry(
              {
                name: "neon-bg-refusal",
                runtimePolicyOverride: {
                  cwd,
                  approvalPolicy: "never",
                  sandboxPolicy: { type: "readOnly" },
                },
              },
              adapters,
            ),
          ),
        );
      }),
  );

  it.effect(
    "enforces the Neon tier cap by refusing an antigravity driver on the enrolled captain controller",
    () =>
      Effect.gen(function* () {
        const credential = Redacted.make("synthetic-neon-cap-credential");
        const origin = {
          seat: "neon-cap-seat",
          enrollment: "neon-cap-enrollment",
          environment: EnvironmentId.make("matrix-env"),
          thread: ThreadId.make("thread:neon-cap"),
          parent: null,
        } as const;
        const initial: CaptainGeneration = {
          generation: 1,
          provider: "claude",
          instance: CLAUDE_MODEL_SELECTION.instanceId,
        };
        const target: CaptainGeneration = {
          generation: 2,
          provider: "codex",
          instance: CODEX_MODEL_SELECTION.instanceId,
        };
        let phase: "active" | "pending" = "active";
        let dispatches = 0;
        const captain = makeCaptainProviderSwitch(
          {
            origin,
            initial,
            routes: {
              claude: CLAUDE_MODEL_SELECTION.instanceId,
              codex: CODEX_MODEL_SELECTION.instanceId,
            },
            receiptKey: Redacted.make("synthetic-neon-cap-receipt-key"),
            controllerCredential: credential,
            readReservation: () =>
              Effect.sync(() => ({
                ...origin,
                ...(phase === "active" ? initial : target),
                phase,
              })),
          },
          {
            withLock: (effect) => effect,
            readEffective: Effect.succeed({
              instance: CLAUDE_MODEL_SELECTION.instanceId,
              driver: ANTIGRAVITY_DRIVER,
              busy: false,
              hasLiveSession: true,
              model: "gemini-4-neon",
            }),
            isCurrentCredential: () => Effect.succeed(true),
            commandState: () => Effect.succeed("absent" as const),
            hasSwitchReceipt: () => Effect.succeed(false),
            apply: () =>
              Effect.sync(() => {
                dispatches += 1;
              }),
          },
        );

        // Even with a matching instance id, an antigravity driver is not an enrolled captain provider.
        assert.isNull(yield* captain.readThread(credential));
        const claimCtx = yield* captain.claimContext({
          environment: origin.environment,
          thread: origin.thread,
          session: "current-session",
          instance: CLAUDE_MODEL_SELECTION.instanceId,
        });
        assert.isNull(claimCtx?.callerObservation);

        phase = "pending";
        const switched = yield* Effect.result(
          captain.switchRoute(credential, initial, target, CODEX_MODEL_SELECTION),
        );
        assert.equal(switched._tag, "Failure");
        if (switched._tag === "Failure") {
          assert.equal(switched.failure.reason, "Captain thread is stale or busy.");
        }
        assert.equal(dispatches, 0);
      }),
  );
});
