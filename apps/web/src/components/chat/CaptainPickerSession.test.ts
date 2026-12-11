import type { ProviderInstanceId } from "@t3tools/contracts";
import { expect, it } from "vite-plus/test";

import { type CaptainPickerController, createCaptainPickerSession } from "./CaptainPickerSession";

const claude = "approved-claude" as ProviderInstanceId;
const codex = "approved-codex" as ProviderInstanceId;
const sibling = "unapproved-codex" as ProviderInstanceId;
const scope = { environmentId: "captain-environment", threadId: "root-thread" };
const initial = { generation: 1, instanceId: claude, model: "claude-model" };
const reserved = { generation: 2, instanceId: codex };
const changed = { ...reserved, model: "codex-model" };
const fallback = { ...initial, generation: 3 };
const eligibleInstances = [
  { instanceId: claude, label: "Claude" },
  { instanceId: codex, label: "Codex" },
];
const active = (route = initial) =>
  ({ scope, status: "active", route, eligibleInstances }) as const;
const pending = { scope, status: "pending", reservation: reserved } as const;

function fixture() {
  type Readback = Awaited<ReturnType<CaptainPickerController["readback"]>>;
  let readback: Readback = active();
  const sent: unknown[][] = [];
  const reply =
    Promise.withResolvers<Awaited<ReturnType<CaptainPickerController["submitSwitch"]>>>();
  const controller: CaptainPickerController = {
    scope,
    readback: async () => readback,
    submitSwitch: (...input) => {
      sent.push(input);
      return reply.promise;
    },
  };
  return {
    session: createCaptainPickerSession(controller),
    controller,
    observe: (snapshot: Readback) => {
      readback = snapshot;
    },
    sent,
    reply,
  };
}

it("offers eligible targets and sends only the selected alternate instance", async () => {
  const { session, sent, reply, observe } = fixture();
  await session.refresh();
  expect(session.getSnapshot().choices).toEqual([eligibleInstances[1]]);
  await session.select(claude);
  await session.select(sibling);
  expect(sent).toEqual([]);
  const pick = session.select(codex);
  expect(session.getSnapshot()).toMatchObject({
    status: "pending",
    committed: initial,
    choices: [],
  });
  await session.select(codex);
  await session.refresh();
  expect(sent).toEqual([[codex]]);
  observe(pending);
  reply.resolve({ ...pending, status: "reserved" });
  await pick;
  expect(session.getSnapshot()).toMatchObject({ status: "pending", committed: initial });
  observe(active(changed));
  await session.refresh();
  expect(session.getSnapshot()).toMatchObject({ status: "ready", committed: changed });
});

it("keeps pending across late, stale, and conflicting readbacks", async () => {
  const { session, reply, observe } = fixture();
  await session.refresh();
  const pick = session.select(codex);
  reply.resolve({ ...pending, status: "reserved" });
  await pick;
  expect(session.getSnapshot().status).toBe("pending");
  observe(active({ ...initial, generation: 2 }));
  await session.refresh();
  expect(session.getSnapshot()).toMatchObject({ status: "pending", committed: initial });
  observe(active(changed));
  await session.refresh();
  observe(active(initial));
  await session.refresh();
  expect(session.getSnapshot()).toMatchObject({
    status: "recovery",
    committed: changed,
    choices: [],
  });
});

it("rebuilds a pending switch from durable state after restart", async () => {
  const { controller, sent, observe } = fixture();
  observe(pending);
  const restarted = createCaptainPickerSession(controller);
  await restarted.refresh();
  expect(restarted.getSnapshot()).toMatchObject({
    status: "pending",
    committed: null,
    choices: [],
  });
  await restarted.select(codex);
  expect(sent).toEqual([]);
  observe(active(changed));
  await restarted.refresh();
  expect(restarted.getSnapshot()).toMatchObject({ status: "ready", committed: changed });
  expect(restarted.scope).toEqual(scope);
});

it("rejects a readback for the same thread name in another environment or for a sibling thread", async () => {
  const { session, reply, observe } = fixture();
  await session.refresh();
  const pick = session.select(codex);
  reply.resolve({ ...pending, status: "reserved", scope: { ...scope, threadId: "sibling" } });
  observe({ ...active(changed), scope: { ...scope, environmentId: "other-environment" } });
  await pick;
  expect(session.getSnapshot()).toMatchObject({
    status: "recovery",
    committed: initial,
    choices: [],
  });
  observe({ ...active(changed), scope: { ...scope, threadId: "sibling" } });
  await session.refresh();
  expect(session.getSnapshot().committed).toEqual(initial);
  observe(active(changed));
  await session.refresh();
  expect(session.getSnapshot().committed).toEqual(changed);
});

it("recovers a lost reply through readback and accepts a later verified fallback on the same thread", async () => {
  const { session, reply, observe, sent } = fixture();
  await session.refresh();
  const pick = session.select(codex);
  reply.reject(new Error("reply lost"));
  await pick;
  expect(session.getSnapshot()).toMatchObject({ status: "recovery", choices: [] });
  observe(pending);
  await session.refresh();
  expect(session.getSnapshot().status).toBe("pending");
  observe(active(changed));
  await session.refresh();
  expect(session.getSnapshot().committed).toEqual(changed);
  observe(active(fallback));
  await session.refresh();
  expect(session.getSnapshot()).toMatchObject({ status: "ready", committed: fallback });
  expect(session.scope).toEqual(scope);
  expect(sent).toEqual([[codex]]);
});

it("shows a definite refusal with the original route and current eligibility", async () => {
  const { session, reply, observe } = fixture();
  await session.refresh();
  const pick = session.select(codex);
  observe({ ...active(), eligibleInstances: [] });
  reply.resolve({ scope, status: "refused" });
  await pick;
  expect(session.getSnapshot()).toMatchObject({
    status: "refused",
    committed: initial,
    choices: [],
  });
});

it("recovers when a later fallback supersedes a pending reservation before readback", async () => {
  const { session, controller, observe, reply, sent } = fixture();
  await session.refresh();
  const pick = session.select(codex);
  const restarted = createCaptainPickerSession(controller);
  observe(pending);
  await restarted.refresh();
  reply.resolve({ ...pending, status: "reserved" });
  observe(active(fallback));
  await pick;
  await restarted.refresh();
  for (const picker of [session, restarted]) {
    expect(picker.getSnapshot()).toMatchObject({ status: "recovery", choices: [] });
    await picker.refresh();
    expect(picker.getSnapshot()).toMatchObject({ status: "ready", committed: fallback });
  }
  expect(sent).toEqual([[codex]]);
});

it("waits for the exact reservation when the controller was ahead of the picker", async () => {
  const { session, observe, reply } = fixture();
  await session.refresh();
  const pick = session.select(codex);
  reply.resolve({ ...pending, status: "reserved", reservation: { ...reserved, generation: 4 } });
  observe(active(changed));
  await pick;
  expect(session.getSnapshot()).toMatchObject({ status: "pending", committed: initial });
  observe(active({ ...changed, generation: 4 }));
  await session.refresh();
  expect(session.getSnapshot()).toMatchObject({
    status: "ready",
    committed: {
      ...changed,
      generation: 4,
    },
  });
});
