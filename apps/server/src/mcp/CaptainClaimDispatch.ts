import * as Effect from "effect/Effect";
import {
  type CaptainClaimContext,
  type CaptainProviderSwitch,
  CaptainSwitchError,
} from "../orchestration-v2/CaptainProviderSwitch.ts";
import { McpInvocationContext } from "./McpInvocationContext.ts";

/** Tool implementations supply only the acquisition request. MCP admission sets caller scope. */
export const dispatchCaptainAcquisition = Effect.fn("dispatchCaptainAcquisition")(function* <
  Request,
  A,
  E,
>(
  captain: CaptainProviderSwitch,
  acquire: (context: CaptainClaimContext, request: Request) => Effect.Effect<A, E>,
  request: Request,
) {
  const scope = yield* McpInvocationContext;
  const caller = scope.thread;
  if (caller !== undefined && scope.client === undefined) {
    const context = yield* captain.claimContext({
      environment: scope.environmentId,
      thread: caller.threadId,
      session: caller.providerSessionId,
      instance: caller.providerInstanceId,
      subagent: caller.subagent,
    });
    if (context !== null) return yield* acquire(context, request);
  }
  return yield* new CaptainSwitchError({ reason: "Canonical captain session required." });
});

export const dispatchCaptainClaim = <A, E>(
  captain: CaptainProviderSwitch,
  claim: (context: CaptainClaimContext, taskId: string) => Effect.Effect<A, E>,
  taskId: string,
) => dispatchCaptainAcquisition(captain, claim, taskId);
