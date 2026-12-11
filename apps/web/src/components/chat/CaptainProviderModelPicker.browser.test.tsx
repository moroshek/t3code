import { EnvironmentId, ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts";
import { expect, it, vi } from "vite-plus/test";
import { page } from "vite-plus/test/browser";

import { render } from "../../../test/render";
import { deriveProviderInstanceEntries } from "../../providerInstances";
import { type CaptainPickerController, createCaptainPickerSession } from "./CaptainPickerSession";
import { CaptainProviderModelPicker } from "./CaptainProviderModelPicker";

const scope = { environmentId: EnvironmentId.make("synthetic"), threadId: "captain-root" };
const claude = ProviderInstanceId.make("approved-claude");
const codex = ProviderInstanceId.make("approved-codex");
const unapproved = ProviderInstanceId.make("unapproved");
const original = { generation: 1, instanceId: claude, model: "original" };
const reservation = { generation: 2, instanceId: codex };
const instances = deriveProviderInstanceEntries(
  [claude, codex, unapproved].map((instanceId) => ({
    instanceId,
    driver: ProviderDriverKind.make("codex"),
    enabled: true,
    installed: true,
    version: null,
    status: "ready",
    auth: { status: "authenticated" },
    checkedAt: "2026-01-01T00:00:00.000Z",
    models: [],
    slashCommands: [],
    skills: [],
  })),
);
const picker = {
  environmentId: scope.environmentId,
  activeInstanceId: claude,
  model: "original",
  lockedProvider: null,
  instanceEntries: instances,
  modelOptionsByInstance: new Map([
    [
      claude,
      [
        { slug: "original", name: "Original model" },
        { slug: "same-instance", name: "Same instance model" },
      ],
    ],
    [codex, [{ slug: "next", name: "Next model" }]],
    [unapproved, [{ slug: "unapproved", name: "Unapproved model" }]],
  ]),
};

it("keeps the ordinary model handler for the committed instance and sends cross-instance intent separately", async () => {
  type Readback = Awaited<ReturnType<CaptainPickerController["readback"]>>;
  let snapshot: Readback = {
    scope,
    status: "active",
    route: original,
    eligibleInstances: [{ instanceId: codex, label: "Approved Codex" }],
  };
  const submitSwitch = vi.fn(async (instanceId: ProviderInstanceId) => {
    snapshot = { scope, status: "pending", reservation };
    return { scope, status: "reserved", reservation: { ...reservation, instanceId } } as const;
  });
  const session = createCaptainPickerSession({
    scope,
    readback: async () => snapshot,
    submitSwitch,
  });
  const onInstanceModelChange = vi.fn();
  await using screen = await render(
    <CaptainProviderModelPicker
      scope={scope}
      session={session}
      picker={{ ...picker, onInstanceModelChange }}
    />,
  );
  const switchButton = screen.getByRole("button", { name: "Switch to Approved Codex" });
  await expect.element(switchButton).toBeEnabled();
  await screen.getByRole("button", { name: "Original model" }).click();
  await page.getByPlaceholder("Search models...").fill("Same instance");
  await page.getByRole("option", { name: /Same instance model/ }).click();
  expect(onInstanceModelChange).toHaveBeenCalledExactlyOnceWith(claude, "same-instance");

  await switchButton.click();
  await expect.element(screen.getByRole("status")).toHaveTextContent("Provider switch pending.");
  await expect.element(screen.getByRole("button", { name: "Original model" })).toBeDisabled();
  expect(submitSwitch).toHaveBeenCalledExactlyOnceWith(codex);
  expect(onInstanceModelChange).toHaveBeenCalledTimes(1);
  snapshot = {
    scope,
    status: "active",
    route: { ...reservation, model: "next" },
    eligibleInstances: [],
  };
  await screen.getByRole("button", { name: "Check switch status" }).click();
  await expect.element(screen.getByRole("button", { name: "Next model" })).toBeVisible();
  await expect.element(screen.getByText("Provider switch pending.")).not.toBeInTheDocument();
});

it("uses the ordinary picker for a different thread without consulting the captain controller", async () => {
  const readback = vi.fn(async () => ({ scope, status: "unavailable" }) as const);
  const submitSwitch = vi.fn(async () => ({ scope, status: "refused" }) as const);
  const session = createCaptainPickerSession({ scope, readback, submitSwitch });
  const onInstanceModelChange = vi.fn();
  await using screen = await render(
    <CaptainProviderModelPicker
      scope={{ ...scope, threadId: "ordinary-thread" }}
      session={session}
      picker={{ ...picker, onInstanceModelChange }}
    />,
  );
  await expect
    .element(screen.getByRole("button", { name: "Check switch status" }))
    .not.toBeInTheDocument();
  await screen.getByRole("button", { name: "Original model" }).click();
  await page.getByPlaceholder("Search models...").fill("Unapproved");
  await page.getByRole("option", { name: /Unapproved model/ }).click();
  expect(onInstanceModelChange).toHaveBeenCalledExactlyOnceWith(unapproved, "unapproved");
  expect(readback).not.toHaveBeenCalled();
  expect(submitSwitch).not.toHaveBeenCalled();
});
