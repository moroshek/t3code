import type { EnvironmentId, ProviderInstanceId } from "@t3tools/contracts";
import { GTProvider, initializeGT } from "gt-react";
import { renderToStaticMarkup } from "react-dom/server";
import { expect, it, vi } from "vite-plus/test";

import { type CaptainPickerController, createCaptainPickerSession } from "./CaptainPickerSession";
import { CaptainProviderModelPicker } from "./CaptainProviderModelPicker";

initializeGT({ defaultLocale: "en", locales: ["en"] });

const environmentId = "synthetic-environment" as EnvironmentId;
const scope = { environmentId, threadId: "synthetic-root" };
const claude = "claude-enrolled" as ProviderInstanceId;
const codex = "codex-enrolled" as ProviderInstanceId;
const route = { instanceId: claude, generation: 1, model: "Claude model" };
const reservation = { instanceId: codex, generation: 2 };
const picker = {
  environmentId,
  activeInstanceId: claude,
  model: route.model,
  lockedProvider: null,
  instanceEntries: [],
  modelOptionsByInstance: new Map(),
  onInstanceModelChange: vi.fn(),
};

it("renders eligible selection, refusal, pending, and recovery in the dormant wrapper", async () => {
  type Readback = Awaited<ReturnType<CaptainPickerController["readback"]>>;
  const active: Readback = {
    scope,
    status: "active",
    route,
    eligibleInstances: [{ instanceId: codex, label: "Approved Codex" }],
  };
  let snapshot: Readback = active;
  const controller: CaptainPickerController = {
    scope,
    readback: async () => snapshot,
    submitSwitch: async () => ({ scope, status: "refused" }),
  };
  const session = createCaptainPickerSession(controller);
  const markup = () =>
    renderToStaticMarkup(
      <GTProvider locale="en" translations={{}}>
        <CaptainProviderModelPicker scope={scope} session={session} picker={picker} />
      </GTProvider>,
    );

  await session.refresh();
  expect(markup()).toContain("Switch to Approved Codex");
  await session.select(codex);
  expect(markup()).toContain("Provider switch refused.");

  snapshot = { scope, status: "pending", reservation };
  await session.refresh();
  expect(markup()).toContain("Provider switch pending.");
  expect(markup()).not.toContain("Switch to Approved Codex");
  snapshot = { scope, status: "unavailable" };
  await session.refresh();
  expect(markup()).toContain("Could not verify the provider.");
  expect(markup()).toContain("Check switch status");
});

it("renders the ordinary model picker for an unbound thread", () => {
  const readback = vi.fn(async () => ({ scope, status: "unavailable" }) as const);
  const session = createCaptainPickerSession({
    scope,
    readback,
    submitSwitch: async () => ({ scope, status: "refused" }),
  });
  const html = renderToStaticMarkup(
    <GTProvider locale="en" translations={{}}>
      <CaptainProviderModelPicker
        scope={{ ...scope, threadId: "unbound" }}
        session={session}
        picker={picker}
      />
    </GTProvider>,
  );
  expect(html).toContain("Claude model");
  expect(html).not.toContain("Check switch status");
  expect(readback).not.toHaveBeenCalled();
});
