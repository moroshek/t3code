import { OrchestratorMcpClientRequestId, OrchestratorMcpFailure } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import { McpSchema, Tool, Toolkit } from "effect/ai";

import type { CaptainAcquisition } from "../orchestration-v2/CaptainCpAdapter.ts";
import { CaptainResult, type CaptainStage1 } from "../orchestration-v2/CaptainPrivateTransport.ts";
import { dispatchCaptainAcquisition } from "./CaptainClaimDispatch.ts";
import * as McpInvocationContext from "./McpInvocationContext.ts";
import * as ThreadManagement from "../orchestration-v2/ThreadManagementService.ts";
import * as McpToolAccess from "./McpToolAccess.ts";

const common = {
  success: CaptainResult,
  failure: OrchestratorMcpFailure,
  failureMode: "return" as const,
  dependencies: [
    McpInvocationContext.McpInvocationContext,
    ThreadManagement.ThreadManagementService,
  ],
};

const Claim = Tool.make("t3_cp_captain_claim", {
  ...common,
  description: "Claim a specific control-plane task as the enrolled captain.",
  parameters: Schema.Struct({
    taskId: Schema.String.check(Schema.isPattern(/^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i)),
    expectedRevision: Schema.optionalKey(Schema.Int.check(Schema.isGreaterThanOrEqualTo(0))),
  }),
})
  .annotate(Tool.Readonly, false)
  .annotate(Tool.Destructive, false)
  .annotate(Tool.Idempotent, false)
  .annotate(Tool.OpenWorld, false)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);

const Pull = Tool.make("t3_cp_captain_pull", {
  ...common,
  description:
    "Claim the next eligible control-plane task as the enrolled captain. Use a unique clientRequestId for each new pull. Reuse it after a lost reply or timeout to recover the original result.",
  parameters: Schema.Struct({ clientRequestId: OrchestratorMcpClientRequestId }),
})
  .annotate(Tool.Readonly, false)
  .annotate(Tool.Destructive, false)
  .annotate(Tool.Idempotent, true)
  .annotate(Tool.OpenWorld, false)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);

export const CaptainAcquisitionToolkit = Toolkit.make(Claim, Pull);

export function layerCaptainAcquisitionHandlers(stage: CaptainStage1["mcp"]) {
  const acquire = (request: CaptainAcquisition) =>
    dispatchCaptainAcquisition(stage.captain, stage.acquire, request).pipe(
      Effect.mapError(
        (error) =>
          new OrchestratorMcpFailure({
            code: "orchestration_error",
            message: error.reason,
          }),
      ),
    );

  return McpToolAccess.toLayer(CaptainAcquisitionToolkit, {
    t3_cp_captain_claim: McpToolAccess.actsAsCaller((params) =>
      acquire({
        verb: "claim",
        taskId: params.taskId,
        ...(params.expectedRevision === undefined
          ? {}
          : { expectedRevision: params.expectedRevision }),
      }),
    ),
    t3_cp_captain_pull: McpToolAccess.actsAsCaller(({ clientRequestId }) =>
      acquire({ verb: "pull", clientRequestId }),
    ),
  });
}
