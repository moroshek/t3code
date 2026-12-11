import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import { CommandId, ProviderInstanceId, ThreadId } from "@t3tools/contracts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as Digest from "effect/crypto/Digest";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";

import { codexAppServerEnvironment } from "./CodexProvider.ts";
import { readCodexThreadRole } from "./CodexThreadRoles.ts";

const testLayer = Layer.mergeAll(NodeServices.layer, NodeCrypto.layer);

describe("CodexThreadRoles", () => {
  it.effect("matches exact threadId and instanceId without trimming whitespace", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const digest = yield* Digest.Digest;
      const path = yield* Path.Path;
      const dir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-codex-roles-unit-" });
      const bindingsFile = path.join(dir, "roles.json");
      const roleFile = path.join(dir, "role.md");
      const threadId = ThreadId.make("mcp:exact-thread");
      const instanceId = ProviderInstanceId.make("codex");
      yield* fs.writeFileString(roleFile, "Exact standing role");
      yield* fs.writeFileString(
        bindingsFile,
        JSON.stringify([
          { threadId: ` ${threadId}`, instanceId, roleFile },
          { threadId, instanceId: `${instanceId} `, roleFile },
        ]),
      );

      const padded = yield* readCodexThreadRole({
        fs,
        digest,
        path,
        bindingsFile,
        threadId,
        instanceId,
      });
      assert.isUndefined(padded);

      yield* fs.writeFileString(bindingsFile, JSON.stringify([{ threadId, instanceId, roleFile }]));
      const matched = yield* readCodexThreadRole({
        fs,
        digest,
        path,
        bindingsFile,
        threadId,
        instanceId,
      });
      assert.equal(matched?.instructions, "Exact standing role");
      assert.match(matched?.digest ?? "", /^[a-f0-9]{64}$/);
    }).pipe(Effect.scoped, Effect.provide(testLayer)),
  );

  it.effect("rejects non-file manifests, relative paths, duplicates, and empty role files", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const digest = yield* Digest.Digest;
      const path = yield* Path.Path;
      const dir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-codex-roles-errors-" });
      const bindingsFile = path.join(dir, "roles.json");
      const roleFile = path.join(dir, "role.md");
      const threadId = ThreadId.make("mcp:role-error-thread");
      const instanceId = ProviderInstanceId.make("codex");

      const read = (file: string | undefined, targetThreadId: ThreadId = threadId) =>
        readCodexThreadRole({
          fs,
          digest,
          path,
          bindingsFile: file,
          threadId: targetThreadId,
          instanceId,
        });

      assert.equal((yield* Effect.flip(read(dir)))._tag, "CodexThreadRoleError");
      assert.equal((yield* Effect.flip(read("relative/roles.json")))._tag, "CodexThreadRoleError");

      yield* fs.writeFileString(
        bindingsFile,
        JSON.stringify([{ threadId, instanceId, roleFile: "relative.md" }]),
      );
      assert.equal((yield* Effect.flip(read(bindingsFile)))._tag, "CodexThreadRoleError");

      yield* fs.writeFileString(roleFile, "   \n\t  ");
      yield* fs.writeFileString(bindingsFile, JSON.stringify([{ threadId, instanceId, roleFile }]));
      assert.equal((yield* Effect.flip(read(bindingsFile)))._tag, "CodexThreadRoleError");

      yield* fs.writeFileString(roleFile, "Valid role");
      yield* fs.writeFileString(
        bindingsFile,
        JSON.stringify([
          { threadId, instanceId, roleFile },
          { threadId, instanceId, roleFile },
        ]),
      );
      assert.equal((yield* Effect.flip(read(bindingsFile)))._tag, "CodexThreadRoleError");

      const delegatedThreadId = IdAllocator.derive.delegatedTaskThread({
        commandId: CommandId.make("codex-role-delegated-check"),
      });
      assert.isUndefined(yield* read(bindingsFile, delegatedThreadId));
    }).pipe(Effect.scoped, Effect.provide(testLayer)),
  );

  it("strips T3CODE_CODEX_THREAD_ROLES_FILE from the spawned Codex app-server environment", () => {
    const env = codexAppServerEnvironment({
      PATH: "/usr/bin",
      T3CODE_CODEX_THREAD_ROLES_FILE: "/etc/t3code/roles.json",
    });
    assert.equal(env.PATH, "/usr/bin");
    assert.isUndefined(env.T3CODE_CODEX_THREAD_ROLES_FILE);
    assert.isString(env.CODEX_INTERNAL_ORIGINATOR_OVERRIDE);
  });
});
