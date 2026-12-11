import type { ProviderInstanceId } from "@t3tools/contracts";

export interface CaptainPickerScope {
  readonly environmentId: string;
  readonly threadId: string;
}

interface Reservation {
  readonly generation: number;
  readonly instanceId: ProviderInstanceId;
}

interface CommittedRoute extends Reservation {
  readonly model: string;
}

interface EligibleInstance {
  readonly instanceId: ProviderInstanceId;
  readonly label: string;
}

type Readback = { readonly scope: CaptainPickerScope } & (
  | {
      readonly status: "active";
      readonly route: CommittedRoute;
      readonly eligibleInstances: ReadonlyArray<EligibleInstance>;
      readonly priorIntentSettled?: boolean;
    }
  | { readonly status: "pending"; readonly reservation: Reservation }
  | { readonly status: "unavailable" }
);

type SwitchReply = { readonly scope: CaptainPickerScope } & (
  | { readonly status: "reserved"; readonly reservation: Reservation }
  | { readonly status: "refused" }
);

// Supply only from an authenticated owner composition bound to one ordinary enrollment.
// Both methods are scoped by that binding. A read of "active" requires independent
// committed CP and canonical T3 route proof. Any uncertain submission must reject.
export interface CaptainPickerController {
  readonly scope: CaptainPickerScope;
  readonly readback: () => Promise<Readback>;
  readonly submitSwitch: (targetInstanceId: ProviderInstanceId) => Promise<SwitchReply>;
}

interface PickerState {
  readonly status: "checking" | "ready" | "pending" | "refused" | "recovery";
  readonly committed: CommittedRoute | null;
  readonly choices: ReadonlyArray<EligibleInstance>;
  readonly busy: boolean;
}

export const sameCaptainPickerScope = (a: CaptainPickerScope, b: CaptainPickerScope) =>
  a.environmentId === b.environmentId && a.threadId === b.threadId;

const sameReservation = (a: Reservation, b: Reservation) =>
  a.generation === b.generation && a.instanceId === b.instanceId;

export function createCaptainPickerSession(controller: CaptainPickerController) {
  const scope = { ...controller.scope };
  const listeners = new Set<() => void>();
  let state: PickerState = { status: "checking", committed: null, choices: [], busy: false };
  let floor: Reservation | null = null;
  let expected: Reservation | null = null;
  let refused = false;
  let uncertain = false;

  function publish(update: Partial<PickerState>) {
    state = { ...state, ...update };
    for (const listener of listeners) listener();
  }

  async function read() {
    const snapshot = await controller.readback().catch(() => null);
    if (
      snapshot === null ||
      !sameCaptainPickerScope(scope, snapshot.scope) ||
      snapshot.status === "unavailable"
    ) {
      publish({ status: "recovery", choices: [] });
      return;
    }

    const route = snapshot.status === "active" ? snapshot.route : snapshot.reservation;
    if (
      floor !== null &&
      (route.generation < floor.generation ||
        (route.generation === floor.generation && !sameReservation(route, floor)))
    ) {
      publish({ status: expected && !uncertain ? "pending" : "recovery", choices: [] });
      return;
    }
    if (
      uncertain &&
      expected !== null &&
      snapshot.status === "active" &&
      snapshot.priorIntentSettled === true &&
      state.committed !== null &&
      sameReservation(route, state.committed) &&
      route.generation === expected.generation - 1
    ) {
      expected = null;
      refused = true;
    }
    if (expected !== null && !sameReservation(route, expected)) {
      // A later committed switch can supersede this one. Require another read before
      // presenting that route as ready, and never report the earlier switch as committed.
      if (route.generation >= expected.generation) {
        floor = route;
        expected = null;
        publish({ status: "recovery", choices: [] });
      } else {
        publish({ status: uncertain ? "recovery" : "pending", choices: [] });
      }
      return;
    }
    floor = route;
    uncertain = false;
    if (snapshot.status === "pending") {
      if (state.committed && sameReservation(route, state.committed)) {
        publish({ status: "recovery", choices: [] });
        return;
      }
      expected = route;
      refused = false;
      publish({ status: "pending", choices: [] });
      return;
    }

    expected = null;
    refused &&= state.committed !== null && sameReservation(state.committed, route);
    publish({
      status: refused ? "refused" : "ready",
      committed: snapshot.route,
      choices: snapshot.eligibleInstances.filter(
        ({ instanceId }) => instanceId !== snapshot.route.instanceId,
      ),
    });
  }

  async function refresh() {
    if (state.busy) return;
    publish({ busy: true });
    await read();
    publish({ busy: false });
  }

  async function select(target: ProviderInstanceId) {
    const { committed, choices, busy } = state;
    if (busy || committed === null || !choices.some(({ instanceId }) => instanceId === target)) {
      return;
    }
    expected = { instanceId: target, generation: committed.generation + 1 };
    refused = false;
    uncertain = true;
    publish({ status: "pending", choices: [], busy: true });
    const reply = await controller.submitSwitch(target).catch(() => null);
    if (reply !== null && sameCaptainPickerScope(scope, reply.scope)) {
      if (reply.status === "refused") {
        expected = null;
        refused = true;
        uncertain = false;
      } else if (
        reply.reservation.instanceId === target &&
        reply.reservation.generation >= expected.generation
      ) {
        expected = reply.reservation;
        floor = reply.reservation;
        uncertain = false;
      }
    }
    await read();
    publish({ busy: false });
  }

  return {
    scope,
    subscribe(listener: () => void) {
      listeners.add(listener);
      if (listeners.size === 1) void refresh();
      return () => {
        listeners.delete(listener);
      };
    },
    getSnapshot: () => state,
    refresh,
    select,
  };
}

export type CaptainPickerSession = ReturnType<typeof createCaptainPickerSession>;
