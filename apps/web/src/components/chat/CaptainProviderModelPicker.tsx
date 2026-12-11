import { useGT } from "gt-react";
import { type ComponentProps, useSyncExternalStore } from "react";

import { Button } from "../ui/button";
import {
  type CaptainPickerScope,
  type CaptainPickerSession,
  sameCaptainPickerScope,
} from "./CaptainPickerSession";
import { ProviderModelPicker } from "./ProviderModelPicker";

type PickerProps = ComponentProps<typeof ProviderModelPicker>;

// Dormant until an owner-only composition can provide a bound authenticated session.
export function CaptainProviderModelPicker({
  scope,
  session,
  picker,
}: {
  readonly scope: CaptainPickerScope;
  readonly session?: CaptainPickerSession;
  readonly picker: PickerProps;
}) {
  if (
    session === undefined ||
    picker.environmentId !== scope.environmentId ||
    !sameCaptainPickerScope(scope, session.scope)
  ) {
    return <ProviderModelPicker {...picker} />;
  }
  return <BoundPicker picker={picker} session={session} />;
}

function BoundPicker({
  picker,
  session,
}: {
  readonly picker: PickerProps;
  readonly session: CaptainPickerSession;
}) {
  const gt = useGT();
  const { busy, choices, committed, status } = useSyncExternalStore(
    session.subscribe,
    session.getSnapshot,
    session.getSnapshot,
  );

  const {
    selectedModels: _selectedModels,
    onToggleModel: _onToggleModel,
    onOpenProviderSetup: _onOpenProviderSetup,
    ...singleModelPicker
  } = picker;
  const pickerCaughtUp = committed?.instanceId === picker.activeInstanceId;
  const ready = status === "ready" || status === "refused";
  const canChooseModel = ready && !busy && pickerCaughtUp && !picker.disabled;
  const notice =
    status === "pending"
      ? gt("Provider switch pending.")
      : status === "refused"
        ? gt("Provider switch refused.")
        : status === "recovery"
          ? gt("Could not verify the provider. Check switch status.")
          : status === "checking"
            ? gt("Checking provider status…")
            : null;
  return (
    <div className="flex flex-wrap items-center gap-2">
      {committed !== null && (
        <ProviderModelPicker
          {...singleModelPicker}
          // The isolated picker cannot use stock environment discovery or catalog refresh.
          environmentId={null}
          activeInstanceId={committed.instanceId}
          model={pickerCaughtUp ? picker.model : committed.model}
          instanceEntries={picker.instanceEntries.filter(
            ({ instanceId }) => instanceId === committed.instanceId,
          )}
          modelOptionsByInstance={
            new Map([
              [committed.instanceId, picker.modelOptionsByInstance.get(committed.instanceId) ?? []],
            ])
          }
          disabled={!canChooseModel}
          onInstanceModelChange={(instanceId, model) => {
            const current = session.getSnapshot();
            if (
              canChooseModel &&
              !current.busy &&
              (current.status === "ready" || current.status === "refused") &&
              current.committed?.instanceId === instanceId &&
              current.committed.generation === committed.generation &&
              picker.activeInstanceId === instanceId
            ) {
              picker.onInstanceModelChange(instanceId, model);
            }
          }}
        />
      )}
      {!picker.disabled &&
        choices.map(({ instanceId, label }) => (
          <Button
            key={instanceId}
            size="xs"
            variant="outline"
            disabled={busy}
            onClick={() => void session.select(instanceId)}
          >
            {gt("Switch to {instance}", { instance: label })}
          </Button>
        ))}
      <span role="status" className="text-xs text-muted-foreground">
        {notice}
      </span>
      <Button size="xs" variant="ghost" disabled={busy} onClick={() => void session.refresh()}>
        {gt("Check switch status")}
      </Button>
    </div>
  );
}
