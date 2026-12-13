import { assert, it } from "@effect/vitest";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import { Provider, Story, Thread } from "./story/Story.ts";

it.effect("recovers a warm resumeTurn when the native conversation requires replacement", () => {
  const thread = Thread.ref("warm-role-recovery");
  const story = Story.make({
    name: "warm-role-recovery",
    providers: { codex: { supportsResumeTurn: true } },
  });
  return story(
    Story.runningTurn(thread, "Original request"),
    Story.emit(Provider.turnInterrupted(thread)),
    Story.when(Thread.continue(thread)),
    Story.call(Provider.resumeTurn, { threadId: thread }),
    Story.fail(
      Provider.resumeTurn,
      ({ driver, threadId, providerThreadId, runId }) =>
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
    Story.turnStarts(thread, /Continue where you left off\.$/),
    Story.emit(Provider.turnCompleted(thread)),
    Story.runs(thread, ["interrupted", "completed"]),
    Story.projection(thread, ({ providerThreads, contextHandoffs }) => {
      assert.equal(
        providerThreads.at(-1)?.nativeThreadRef?.nativeId,
        `native:replacement:1:codex:${thread}`,
      );
      assert.lengthOf(contextHandoffs, 1);
    }),
  );
});
