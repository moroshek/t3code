// @effect-diagnostics globalDate:off -- Grant and session deadlines apply at the HTTP boundary.
import * as Effect from "effect/Effect";
import * as HttpServerRequest from "effect/http/HttpServerRequest";
import type { AuthenticatedSession, EnvironmentAuth } from "../auth/EnvironmentAuth.ts";
import {
  type CaptainOwnerChannel,
  type CaptainOwnerSession,
  sameCaptainOwnerOrigin,
} from "./CaptainOwnerBridge.ts";
import type { CaptainOrigin } from "./CaptainProviderSwitch.ts";

export interface CaptainOwnerGrant extends CaptainOwnerSession {
  readonly subject: string;
  readonly revokedAt: number | null;
}

export function makeCaptainOwnerChannel(input: {
  readonly ownerId: string;
  readonly origin: CaptainOrigin;
  readonly browserOrigin: string;
  readonly journal: CaptainOwnerChannel["journal"];
  readonly auth: Pick<EnvironmentAuth["Service"], "authenticateHttpRequest" | "listClientSessions">;
  // Trusted administrator-provisioned authority. Read fresh on every check.
  readonly readGrant: () => Promise<CaptainOwnerGrant | null>;
}): CaptainOwnerChannel {
  // Authenticate each individual request once. Subsequent checks must not replay
  // a proof-of-possession credential, but still check live session and grant state.
  const principals = new WeakMap<Request, Promise<AuthenticatedSession>>();

  return {
    ownerId: input.ownerId,
    browserOrigin: input.browserOrigin,
    journal: input.journal,
    async authenticate(request) {
      let principal = principals.get(request);
      if (principal === undefined) {
        principal = Effect.runPromise(
          input.auth.authenticateHttpRequest(HttpServerRequest.fromWeb(request)),
        );
        principals.set(request, principal);
      }
      const session = await principal;
      const grant = await input.readGrant();
      if (
        grant === null ||
        grant.revokedAt !== null ||
        grant.ownerId !== input.ownerId ||
        grant.grantId.length === 0 ||
        grant.subject !== session.subject ||
        grant.sessionId !== session.sessionId ||
        !sameCaptainOwnerOrigin(grant.origin, input.origin) ||
        !Number.isFinite(grant.expiresAt) ||
        session.expiresAt === undefined
      )
        return null;

      const active = (
        await Effect.runPromise(input.auth.listClientSessions(session.sessionId))
      ).find(
        (candidate) =>
          candidate.sessionId === session.sessionId && candidate.subject === session.subject,
      );
      if (active === undefined) return null;
      const expiresAt = Math.min(
        grant.expiresAt,
        session.expiresAt.epochMilliseconds,
        active.expiresAt.epochMilliseconds,
      );
      return expiresAt > Date.now()
        ? {
            ownerId: grant.ownerId,
            grantId: grant.grantId,
            sessionId: session.sessionId,
            expiresAt,
            origin: input.origin,
          }
        : null;
    },
  };
}
