import { assert, it } from "@effect/vitest";
import { ProviderSessionId, type ThreadId } from "@t3tools/contracts";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import { CodexThreadRoleError } from "../provider/CodexThreadRoles.ts";
import { Provider, Story, Thread } from "./story/Story.ts";

const message = "The configured Codex thread role file is unreadable or empty.";
const roleFailure = (thread: ThreadId) =>
  Story.projection(thread, ({ runs, turnItems, contextHandoffs }) => {
    assert.equal(runs.at(-1)?.status, "failed");
    assert.isNull(runs.at(-1)?.startedAt);
    assert.isEmpty(contextHandoffs);
    const errors = turnItems.filter((item) => item.type === "error");
    assert.lengthOf(errors, 1);
    assert.equal(errors[0]?.title, "Provider turn failed to start");
    assert.equal(errors[0]?.failure?.class, "provider_error");
    assert.equal(errors[0]?.failure?.message, message);
  });

const retryDelays = ["100 millis", "200 millis", "400 millis", "800 millis"] as const;

it.effect(
  "fails the run without abandoning the native thread when resume fails with CodexThreadRoleError",
  () => {
    const thread = Thread.ref("role-resume");
    const story = Story.make({
      name: "role-resume",
      providers: { codex: { scriptResumeThread: true } },
    });
    const refused = [
      Story.call(Provider.resumeThread, {
        threadId: thread,
        nativeThreadId: `native:codex:${thread}`,
      }),
      Story.fail(
        Provider.resumeThread,
        ({ driver, providerThreadId }) =>
          new ProviderAdapter.ProviderAdapterResumeThreadError({
            driver,
            providerThreadId,
            providerSessionId: ProviderSessionId.make("resume-provider-session"),
            cause: new CodexThreadRoleError({ message }),
          }),
      ),
    ];
    return story(
      Story.runningTurn(thread, "Establish conversation"),
      Story.emit(Provider.turnCompleted(thread)),
      Story.emit(Provider.streamEnded(thread)),
      Story.when(Thread.send(thread, "Continue")),
      refused,
      ...retryDelays.map((delay) => [Story.advance(delay), ...refused]),
      Story.runs(thread, ["completed", "failed"]),
      roleFailure(thread),
      Story.projection(thread, ({ providerThreads }) => {
        assert.lengthOf(providerThreads, 1);
        assert.equal(providerThreads[0]?.nativeThreadRef?.nativeId, `native:codex:${thread}`);
        assert.notEqual(providerThreads[0]?.status, "error");
      }),
    );
  },
);

const forkStory = Story.make({ name: "role-fork" });
const parent = Thread.ref("role-parent");
const child = Thread.ref("role-child");
const fork = [
  ...Story.runningTurn(parent, "Gather requirements"),
  Story.emit(Provider.assistantMessage(parent, "PARENT_HISTORY")),
  Story.emit(Provider.turnCompleted(parent)),
  Story.when(Thread.fork(parent, child, { title: "Role fork" })),
  Story.when(Thread.send(child, "Continue on fork")),
];
const failFork = (refresh: boolean) => [
  Story.call(Provider.forkThread, { threadId: child }),
  Story.fail(
    Provider.forkThread,
    ({ driver, sourceProviderThreadId }) =>
      new ProviderAdapter.ProviderAdapterForkThreadError({
        driver,
        providerThreadId: sourceProviderThreadId,
        cause: refresh
          ? new ProviderAdapter.ProviderAdapterProtocolError({
              driver,
              reason: "native_thread_refresh_required",
              detail: "a Codex thread role requires portable fork history",
            })
          : new CodexThreadRoleError({ message }),
      }),
  ),
];

it.effect(
  "falls back to portable fork history on the first attempt when a bound Codex role requires replacement",
  () =>
    forkStory(
      fork,
      failFork(true),
      Story.turnStarts(child, /PARENT_HISTORY[\s\S]*Continue on fork/),
      Story.emit(Provider.turnCompleted(child)),
      Story.runs(child, ["completed"]),
      Story.projection(child, ({ contextTransfers }) => {
        assert.deepEqual(
          contextTransfers.map((transfer) => transfer.status),
          ["resolved_portable"],
        );
      }),
    ),
);

it.effect("fails a native fork cleanly without portable fallback when role loading fails", () =>
  forkStory(
    fork,
    failFork(false),
    ...retryDelays.map((delay) => [Story.advance(delay), ...failFork(false)]),
    Story.runs(child, ["failed"]),
    roleFailure(child),
  ),
);
