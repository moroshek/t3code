import type { ProviderInstanceId, ThreadId } from "@t3tools/contracts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as Digest from "effect/crypto/Digest";
import * as Effect from "effect/Effect";
import type * as FileSystem from "effect/FileSystem";
import type * as Path from "effect/Path";
import * as Schema from "effect/Schema";

const ExactNonEmptyString = Schema.String.check(Schema.isMinLength(1));

const Bindings = Schema.fromJsonString(
  Schema.Array(
    Schema.Struct({
      threadId: ExactNonEmptyString,
      instanceId: ExactNonEmptyString,
      roleFile: ExactNonEmptyString,
    }),
  ),
);
const decodeBindings = Schema.decodeEffect(Bindings);

export class CodexThreadRoleError extends Schema.TaggedError<CodexThreadRoleError>()(
  "CodexThreadRoleError",
  { message: Schema.String },
) {}

export interface CodexThreadRole {
  readonly instructions: string;
  readonly digest: string;
}

export const readCodexThreadRole = Effect.fn("CodexThreadRoles.read")(function* ({
  fs,
  digest,
  path,
  bindingsFile,
  threadId,
  instanceId,
}: {
  readonly fs: FileSystem.FileSystem;
  readonly digest: Digest.Digest["Service"];
  readonly path: Path.Path;
  readonly bindingsFile: string | undefined;
  readonly threadId: ThreadId | null;
  readonly instanceId: ProviderInstanceId;
}) {
  if (
    bindingsFile === undefined ||
    threadId === null ||
    IdAllocator.isDelegatedTaskThread(threadId)
  ) {
    return undefined;
  }
  const invalidBindings = () =>
    new CodexThreadRoleError({
      message: "The server's Codex thread role bindings file is missing or invalid.",
    });
  if (!path.isAbsolute(bindingsFile)) return yield* invalidBindings();
  const bindings = yield* fs.stat(bindingsFile).pipe(
    Effect.filterOrFail((info) => info.type === "File", invalidBindings),
    Effect.andThen(fs.readFileString(bindingsFile)),
    Effect.flatMap(decodeBindings),
    Effect.mapError(invalidBindings),
  );
  const matches = bindings.filter(
    (binding) => binding.threadId === threadId && binding.instanceId === instanceId,
  );
  const [binding] = matches;
  if (binding === undefined) return undefined;
  if (matches.length > 1 || !path.isAbsolute(binding.roleFile)) {
    return yield* invalidBindings();
  }
  const unreadableRole = () =>
    new CodexThreadRoleError({
      message: "The configured Codex thread role file is unreadable or empty.",
    });
  const instructions = yield* fs.stat(binding.roleFile).pipe(
    Effect.filterOrFail((info) => info.type === "File", unreadableRole),
    Effect.andThen(fs.readFileString(binding.roleFile)),
    Effect.mapError(unreadableRole),
  );
  if (instructions.trim() === "") return yield* unreadableRole();
  const roleIdentity = `${threadId.length}:${threadId}${instanceId.length}:${instanceId}${instructions}`;
  return {
    instructions,
    digest: yield* digest.digestHex(Digest.sha256, new TextEncoder().encode(roleIdentity)),
  } satisfies CodexThreadRole;
});
