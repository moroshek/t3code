import * as Schema from "effect/Schema";
import { ProviderInstanceId } from "./providerInstance.ts";

export const CaptainOwnerPath = "/private/captain-owner";
export const CaptainOwnerIntentHeader = "x-captain-switch-intent";

export const CaptainPickerScope = Schema.Struct({
  environmentId: Schema.String,
  threadId: Schema.String,
});

export const CaptainOwnerReservation = Schema.Struct({
  instanceId: ProviderInstanceId,
  generation: Schema.Int.check(Schema.isGreaterThanOrEqualTo(1)),
});

export const CaptainOwnerSwitchInput = Schema.Struct({ targetInstanceId: ProviderInstanceId });

export const CaptainOwnerReadback = Schema.Union([
  Schema.Struct({
    scope: CaptainPickerScope,
    status: Schema.Literal("active"),
    route: Schema.Struct({ ...CaptainOwnerReservation.fields, model: Schema.String }),
    eligibleInstances: Schema.Array(
      Schema.Struct({ instanceId: ProviderInstanceId, label: Schema.String }),
    ),
    priorIntentSettled: Schema.Boolean,
  }),
  Schema.Struct({
    scope: CaptainPickerScope,
    status: Schema.Literal("pending"),
    reservation: CaptainOwnerReservation,
  }),
  Schema.Struct({ scope: CaptainPickerScope, status: Schema.Literal("unavailable") }),
]);

export const CaptainOwnerSwitchReply = Schema.Union([
  Schema.Struct({
    scope: CaptainPickerScope,
    status: Schema.Literal("reserved"),
    reservation: CaptainOwnerReservation,
  }),
  Schema.Struct({ scope: CaptainPickerScope, status: Schema.Literal("refused") }),
]);
