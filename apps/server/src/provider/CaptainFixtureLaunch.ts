// @effect-diagnostics-next-line nodeBuiltinImport:off -- Validate pinned fixture paths synchronously.
import * as NodePath from "node:path";
import * as Context from "effect/Context";

/**
 * Server-owned configuration for an isolated launch test. The executable is an unprivileged
 * client of the fixture supervisor. A process wrapper running as the controller is insufficient.
 * Do not populate this from a provider setting, provider environment, request or CLI option.
 */
export interface CaptainFixtureLaunch {
  readonly client: string;
  readonly workspace: string;
  readonly threadId: string;
  readonly codexInstanceId: string;
  readonly claudeExecutable: string;
  readonly mcpEndpoint?: string;
}

export class CaptainFixtureLaunchConfig extends Context.Reference<CaptainFixtureLaunch | undefined>(
  "t3/provider/CaptainFixtureLaunch",
  { defaultValue: () => undefined },
) {}

export function validateCaptainFixtureLaunch(
  input: CaptainFixtureLaunch,
  platform: string,
): CaptainFixtureLaunch {
  if (platform !== "linux") {
    throw new Error("The captain fixture requires the Linux identity supervisor.");
  }
  for (const path of [input.client, input.workspace, input.claudeExecutable]) {
    if (!NodePath.isAbsolute(path) || NodePath.normalize(path) !== path) {
      throw new Error("The captain fixture requires fixed absolute paths.");
    }
  }
  if (!input.threadId || !input.codexInstanceId) {
    throw new Error("The captain fixture requires a fixed thread and provider instances.");
  }
  if (
    input.mcpEndpoint !== undefined &&
    !/^http:\/\/127\.0\.0\.1:[1-9][0-9]{0,4}\/mcp$/.test(input.mcpEndpoint)
  ) {
    throw new Error("The captain fixture requires its fixed loopback MCP endpoint.");
  }
  return Object.freeze({ ...input });
}
