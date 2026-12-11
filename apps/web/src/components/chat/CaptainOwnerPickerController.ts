import {
  CaptainOwnerIntentHeader,
  CaptainOwnerPath,
  CaptainOwnerReadback,
  CaptainOwnerSwitchReply,
} from "@t3tools/contracts";
import * as Schema from "effect/Schema";
import {
  type CaptainPickerController,
  type CaptainPickerScope,
  sameCaptainPickerScope,
} from "./CaptainPickerSession.ts";

const decodeReadback = Schema.decodeUnknownSync(CaptainOwnerReadback);
const decodeSwitchReply = Schema.decodeUnknownSync(CaptainOwnerSwitchReply);

// The owner composition provides its authenticated transport and disposes of this
// controller when the owner session or its enrolled root changes.
export function createCaptainOwnerPickerController(
  binding: CaptainPickerScope,
  send: (path: string, init: RequestInit) => Promise<Response>,
): CaptainPickerController {
  const scope = { ...binding };
  let offer: string | null = null;

  return {
    scope,
    async readback() {
      offer = null;
      const reply = await send(CaptainOwnerPath, {
        method: "GET",
        cache: "no-store",
        redirect: "error",
        signal: AbortSignal.timeout(5_000),
      });
      if (!reply.ok) throw new Error("Owner readback unavailable");
      const snapshot = decodeReadback(await reply.json());
      if (!sameCaptainPickerScope(scope, snapshot.scope)) throw new Error("Owner scope changed");
      if (snapshot.status !== "active") return snapshot;
      offer = reply.headers.get(CaptainOwnerIntentHeader);
      return offer === null ? { ...snapshot, eligibleInstances: [] } : snapshot;
    },
    async submitSwitch(targetInstanceId) {
      const intent = offer;
      offer = null;
      if (intent === null) throw new Error("Refresh owner readback");
      const reply = await send(CaptainOwnerPath, {
        method: "POST",
        cache: "no-store",
        redirect: "error",
        signal: AbortSignal.timeout(5_000),
        headers: { "content-type": "application/json", [CaptainOwnerIntentHeader]: intent },
        body: JSON.stringify({ targetInstanceId }),
      });
      if (!reply.ok) throw new Error("Owner switch outcome unavailable");
      const result = decodeSwitchReply(await reply.json());
      if (!sameCaptainPickerScope(scope, result.scope)) throw new Error("Owner scope changed");
      return result;
    },
  };
}
