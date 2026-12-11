import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as PlatformError from "effect/PlatformError";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

/** Controller services have no ambient shell or Git execution in this graph. */
export const layer = Layer.succeed(
  ChildProcessSpawner.ChildProcessSpawner,
  ChildProcessSpawner.make(
    Effect.fn("CaptainProcessPolicy.denySpawn")(() =>
      Effect.fail(
        PlatformError.badArgument({
          module: "CaptainProcessPolicy",
          method: "spawn",
          description: "Controller-side process execution is unavailable.",
        }),
      ),
    ),
  ),
);
