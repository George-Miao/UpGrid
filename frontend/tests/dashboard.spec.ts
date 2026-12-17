import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { expect, test } from "@playwright/test";

let oobeWebhookServer: Server;
let oobeWebhookUrl = "";
let oobeWebhookBody = "";

test.beforeAll(async () => {
  oobeWebhookServer = createServer((request, response) => {
    const chunks: Buffer[] = [];
    request.on("data", (chunk: Buffer) => chunks.push(chunk));
    request.on("end", () => {
      oobeWebhookBody = Buffer.concat(chunks).toString("utf8");
      response.writeHead(204).end();
    });
  });
  await new Promise<void>((resolve) => oobeWebhookServer.listen(0, "127.0.0.1", resolve));
  oobeWebhookUrl = `http://127.0.0.1:${(oobeWebhookServer.address() as AddressInfo).port}/hook`;
});

test.afterAll(async () => {
  oobeWebhookServer.closeAllConnections();
  await new Promise<void>((resolve, reject) => oobeWebhookServer.close((error) => (error ? reject(error) : resolve())));
});

test("follows the system color scheme", async ({ page }) => {
  await page.emulateMedia({ colorScheme: "light" });
  await page.goto("/");
  const app = page.locator("upgrid-app");
  await expect(page.getByRole("button", { name: "Theme: System" })).toBeVisible();
  await expect(app).toHaveCSS("color-scheme", "light");
  await expect(app).toHaveCSS("color", "rgb(22, 33, 28)");

  await page.emulateMedia({ colorScheme: "dark" });
  await expect(app).toHaveCSS("color-scheme", "dark");
  await expect(app).toHaveCSS("color", "rgb(237, 247, 242)");
});

test("shows a linked logo and online status in the brand header", async ({ page }) => {
  await page.goto("/");
  const brand = page.locator("upgrid-app").locator("header .brand");
  const logo = brand.getByRole("link", { name: "UpGrid overview" });
  const theme = page.getByRole("button", { name: "Theme: System" });
  await expect(theme.locator("iconify-icon")).toBeVisible();
  await expect(logo.locator('img[alt="UpGrid"]')).toBeVisible();
  await expect(brand).toContainText("Online");
  await expect(brand.locator(".status-dot")).toHaveClass(/online/);
  await page.getByRole("link", { name: "Alerts" }).click();
  await logo.click();
  await expect(page).toHaveURL(/\/$/);
  await expect(page.getByRole("heading", { name: "Overview" })).toBeVisible();
});

test("centers the tab bar in the viewport", async ({ page }) => {
  await page.goto("/");

  const nav = await page.getByRole("navigation", { name: "Primary" }).boundingBox();
  const viewport = page.viewportSize();
  expect(nav).not.toBeNull();
  expect(viewport).not.toBeNull();
  expect(Math.abs(nav!.x + nav!.width / 2 - viewport!.width / 2)).toBeLessThan(2);
});

test("cycles and remembers an explicit theme", async ({ page }) => {
  await page.emulateMedia({ colorScheme: "light" });
  await page.goto("/");
  const app = page.locator("upgrid-app");
  await page.getByRole("button", { name: "Theme: System" }).click();
  await expect(page.getByRole("button", { name: "Theme: Dark" })).toBeVisible();
  await expect(app).toHaveCSS("color-scheme", "dark");

  await page.reload();
  await expect(page.getByRole("button", { name: "Theme: Dark" })).toBeVisible();
  await expect(app).toHaveCSS("color-scheme", "dark");

  await page.getByRole("button", { name: "Theme: Dark" }).click();
  await expect(page.getByRole("button", { name: "Theme: Bright" })).toBeVisible();
  await expect(app).toHaveCSS("color-scheme", "light");

  await page.getByRole("button", { name: "Theme: Bright" }).click();
  await expect(page.getByRole("button", { name: "Theme: System" })).toBeVisible();
});

test("fills the viewport without browser-default padding", async ({ page }) => {
  await page.goto("/");
  await expect(page.locator("body")).toHaveCSS("margin", "0px");
  await expect(page.locator("upgrid-app")).toHaveCSS("min-height", "720px");
});

test("shows project footer links with icons", async ({ page }) => {
  await page.setViewportSize({ width: 1280, height: 1200 });
  await page.goto("/");
  const footer = page.getByRole("contentinfo", { name: "Project information" });
  await expect(footer.getByRole("link", { name: "A Project by Pop" })).toHaveAttribute("href", "https://miao.dev");
  const github = footer.getByRole("link", { name: "GitHub" });
  const website = footer.getByRole("link", { name: "upgrid.rs" });
  const compio = footer.getByRole("link", { name: "Compio" });
  const openraft = footer.getByRole("link", { name: "OpenRaft" });
  await expect(github).toHaveAttribute("href", "https://github.com/George-Miao/UpGrid");
  await expect(website).toHaveAttribute("href", "https://upgrid.rs");
  await expect(compio).toHaveAttribute("href", "https://compio.rs/");
  await expect(openraft).toHaveAttribute("href", "https://github.com/databendlabs/openraft");
  await expect(footer).toContainText("Proudly powered by Compio and OpenRaft");
  await expect(compio).toHaveCSS("text-decoration-line", "underline");
  await expect(github.locator("iconify-icon")).toBeVisible();
  await expect(website.locator("iconify-icon")).toBeVisible();
  const bounds = await footer.boundingBox();
  expect(bounds).not.toBeNull();
  expect(Math.abs(bounds!.y + bounds!.height - 1200)).toBeLessThan(2);
});

test("disables maximum redirects when redirects are not followed", async ({ page }) => {
  await page.goto("/");
  await page.getByRole("button", { name: "Add target" }).click();
  const addTarget = page.getByRole("dialog", { name: "Add target" });
  await addTarget.getByLabel("Name").fill("Redirect settings");
  await addTarget.getByLabel("URL").fill("https://example.com");
  await addTarget.getByRole("button", { name: "Create target" }).click();

  await page.getByRole("button", { name: "Redirect settings" }).click();
  const details = page.getByRole("dialog", { name: "Target details" });
  await details.getByRole("tab", { name: "General" }).click();
  const followRedirects = details.getByRole("switch", { name: "Follow redirects" });
  const maxRedirects = details.getByLabel("Maximum redirects");
  await expect(maxRedirects).toBeEnabled();
  await followRedirects.uncheck();
  await expect(maxRedirects).toBeDisabled();
  await followRedirects.check();
  await expect(maxRedirects).toBeEnabled();
});

test("explains why an invalid target action is disabled", async ({ page }) => {
  await page.goto("/");
  await page.getByRole("button", { name: "Add target" }).click();
  const dialog = page.getByRole("dialog", { name: "Add target" });
  const generalTab = dialog.getByRole("tab", { name: "General" });
  await expect(generalTab).toHaveAttribute("tabindex", "-1");
  const tabBackground = await generalTab.evaluate((tab) => getComputedStyle(tab).backgroundColor);
  await generalTab.hover();
  await expect.poll(() => generalTab.evaluate((tab) => getComputedStyle(tab).backgroundColor)).toBe(tabBackground);
  await dialog.getByRole("tab", { name: "Assertions" }).click();
  await expect(dialog.getByRole("tab", { name: "Assertions" })).toHaveAttribute("tabindex", "-1");
  await expect(generalTab).toHaveAttribute("aria-selected", "false");

  const submit = dialog.getByRole("button", { name: "Create target" });
  await expect(submit).toBeDisabled();
  const disabledColors = await submit.evaluate((button) => {
    const style = getComputedStyle(button);
    return [style.backgroundColor, style.borderTopColor, style.color].map((color) => color.match(/\d+/g)?.slice(0, 3).map(Number) ?? []);
  });
  for (const channels of disabledColors) {
    expect(channels).toHaveLength(3);
    expect(Math.max(...channels) - Math.min(...channels)).toBeLessThan(12);
  }
  await dialog.locator("upgrid-form-submit").hover();
  await expect(dialog.getByRole("tooltip")).toContainText("Please fill out name");
});

test("explains unchanged and invalid target edits", async ({ page }) => {
  await page.goto("/");
  await page.getByRole("button", { name: "Add target" }).click();
  const create = page.getByRole("dialog", { name: "Add target" });
  await create.getByLabel("Name").fill("Hidden validation target");
  await create.getByLabel("URL").fill("https://example.com/health");
  await create.getByRole("button", { name: "Create target" }).click();

  await page.getByRole("button", { name: "Hidden validation target" }).click();
  const dialog = page.getByRole("dialog", { name: "Target details" });
  const submit = dialog.getByRole("button", { name: "Save changes" });
  await dialog.getByRole("tab", { name: "General" }).click();
  await expect(submit).toBeDisabled();
  await expect(dialog.getByRole("tooltip")).toBeHidden();

  await dialog.getByLabel("Name").fill("");
  await dialog.getByRole("tab", { name: "Assertions" }).click();
  await expect(submit).toBeDisabled();
  await dialog.locator("upgrid-form-submit").hover();
  await expect(dialog.getByRole("tooltip")).toContainText("Please fill out name");
});

test("shows target creation errors inside the dialog", async ({ page }) => {
  await page.goto("/");
  await page.getByRole("button", { name: "Add target" }).click();
  const dialog = page.getByRole("dialog", { name: "Add target" });
  await dialog.getByLabel("Name").fill("Rejected target");
  await dialog.getByLabel("URL").fill("https://example.com/health");
  const message = "Assertion regular expression is invalid";
  await page.route("**/api/v1/targets", async (route) => {
    if (route.request().method() !== "POST") {
      await route.continue();
      return;
    }
    await route.fulfill({ status: 400, json: { error: message } });
  });

  await dialog.getByRole("button", { name: "Create target" }).click();

  await expect(dialog.getByRole("alert")).toHaveText(message);
  const submit = dialog.getByRole("button", { name: "Create target" });
  await expect(submit).toBeDisabled();
  await dialog.locator("upgrid-form-submit").hover();
  await expect(dialog.getByRole("tooltip")).toHaveText(message);
  await dialog.getByLabel("Name").fill("Corrected target");
  await expect(submit).toBeEnabled();
});

test("shows target update errors inside the dialog", async ({ page }) => {
  await page.goto("/");
  await page.getByRole("button", { name: "Add target" }).click();
  const create = page.getByRole("dialog", { name: "Add target" });
  await create.getByLabel("Name").fill("Rejected target update");
  await create.getByLabel("URL").fill("https://example.com/health");
  await create.getByRole("button", { name: "Create target" }).click();

  await page.getByRole("button", { name: "Rejected target update" }).click();
  const dialog = page.getByRole("dialog", { name: "Target details" });
  await dialog.getByRole("tab", { name: "General" }).click();
  await dialog.getByLabel("Name").fill("Rejected renamed target");
  await dialog.getByRole("tab", { name: "Assertions" }).click();
  const message = "Assertion regular expression is invalid";
  await page.route("**/api/v1/targets/*", async (route) => {
    if (route.request().method() !== "PUT") {
      await route.continue();
      return;
    }
    await route.fulfill({ status: 400, json: { error: message } });
  });

  await dialog.getByRole("button", { name: "Save changes" }).click();

  await expect(dialog.getByRole("alert")).toHaveText(message);
});

test("creates a target from the embedded dashboard", async ({ page }) => {
  await page.goto("/");

  await expect(page.getByRole("heading", { name: "Overview" })).toBeVisible();
  await page.getByRole("button", { name: "Add target" }).click();
  const addTarget = page.getByRole("dialog", { name: "Add target" });
  const [dialogHead, formTabs] = await Promise.all([addTarget.locator(".dialog-head").boundingBox(), addTarget.locator(".form-tabs").boundingBox()]);
  expect(dialogHead).not.toBeNull();
  expect(formTabs).not.toBeNull();
  expect(formTabs!.y).toBeGreaterThanOrEqual(dialogHead!.y);
  expect(formTabs!.y + formTabs!.height).toBeLessThanOrEqual(dialogHead!.y + dialogHead!.height);
  const [typeField, endpointField] = await Promise.all([addTarget.getByLabel(/^Type\b/).boundingBox(), addTarget.getByLabel("URL / endpoint").boundingBox()]);
  expect(typeField).not.toBeNull();
  expect(endpointField).not.toBeNull();
  expect(endpointField!.width).toBeGreaterThan(typeField!.width * 1.5);
  await addTarget.getByRole("tab", { name: "Notifications" }).click();
  const channelEmpty = addTarget.locator("upgrid-empty-state", { hasText: "No notification channels are available" });
  await expect(channelEmpty).toContainText("No notification channels are available");
  await expect(channelEmpty.locator(".illustration")).toBeVisible();
  const [channelEmptyBounds, channelOptionsBounds] = await Promise.all([channelEmpty.boundingBox(), addTarget.locator(".channel-options").boundingBox()]);
  expect(channelEmptyBounds).not.toBeNull();
  expect(channelOptionsBounds).not.toBeNull();
  expect(Math.abs(channelEmptyBounds!.x - channelOptionsBounds!.x)).toBeLessThan(1);
  expect(Math.abs(channelEmptyBounds!.width - channelOptionsBounds!.width)).toBeLessThan(1);
  await addTarget.getByRole("tab", { name: "General" }).click();
  await addTarget.getByLabel("Name").fill("Playwright target");
  await addTarget.getByLabel("URL").fill("https://example.com/health");
  await addTarget.getByRole("button", { name: "Create target" }).click();

  const target = page.getByRole("button", { name: "Playwright target" });
  await expect(target).toBeVisible();
  await expect(target).toContainText("https://example.com/health");
});

test("creates and edits ordered HTTP assertions", async ({ page }) => {
  await page.goto("/");
  await page.getByRole("button", { name: "Add target" }).click();
  const create = page.getByRole("dialog", { name: "Add target" });
  await create.getByLabel("Name").fill("Assertion target");
  await create.getByLabel("URL").fill(new URL("/healthz", page.url()).toString());
  await expect(create.getByLabel("Expected status", { exact: true })).not.toBeVisible();
  await create.getByRole("tab", { name: "Assertions" }).click();
  await expect(create.getByRole("tab", { name: "Assertions" })).toHaveAttribute("aria-selected", "true");
  const expectedStatus = create.getByLabel("Expected status", { exact: true });
  await expect(expectedStatus).toHaveValue("200-299");
  await expect(create.getByLabel("Status assertion type")).toBeDisabled();
  await expect(create.getByRole("tab", { name: "General" })).toHaveAttribute("aria-selected", "false");
  await expect(create.locator("upgrid-http-assertion-editor fieldset")).toHaveCount(0);
  const assertionEmpty = create.locator("upgrid-http-assertion-editor upgrid-empty-state");
  await expect(create.getByRole("button", { name: "Add assertion" })).toHaveCSS("font-weight", "400");
  await expect(assertionEmpty).toContainText("No additional assertions");
  const illustration = assertionEmpty.locator(".illustration");
  const [emptyIllustration, emptyIcon, emptyText] = await Promise.all([illustration.boundingBox(), illustration.locator("iconify-icon").boundingBox(), assertionEmpty.locator("p").boundingBox()]);
  expect(emptyIllustration).not.toBeNull();
  expect(emptyIcon).not.toBeNull();
  expect(emptyText).not.toBeNull();
  expect(Math.abs(emptyIllustration!.x + emptyIllustration!.width / 2 - (emptyText!.x + emptyText!.width / 2))).toBeLessThan(1);
  expect(emptyIllustration!.y + emptyIllustration!.height).toBeLessThan(emptyText!.y);
  expect(emptyIllustration!.width).toBe(emptyIcon!.width);
  expect(emptyIllustration!.height).toBe(emptyIcon!.height);
  await expect(illustration).toHaveCSS("border-top-style", "none");
  await expect(illustration).toHaveCSS("background-color", "rgba(0, 0, 0, 0)");
  await expect(illustration).toHaveCSS("box-shadow", "none");
  const emptyState = assertionEmpty.locator(".state");
  await expect(emptyState).toHaveCSS("border-top-style", "none");
  await expect(emptyState).toHaveCSS("background-color", "rgba(0, 0, 0, 0)");

  for (let index = 0; index < 6; index += 1) {
    await create.getByRole("button", { name: "Add assertion" }).click();
  }
  const assertionControls = [create.getByLabel("Assertion 1 type"), create.getByRole("button", { name: "Move assertion 1 up" }), create.getByRole("button", { name: "Move assertion 1 down" }), create.getByRole("button", { name: "Remove assertion 1" })];
  const controlBoxes = await Promise.all(assertionControls.map((control) => control.boundingBox()));
  for (const box of controlBoxes) expect(box).not.toBeNull();
  for (const box of controlBoxes.slice(1)) {
    expect(Math.abs(box!.y - controlBoxes[0]!.y)).toBeLessThan(1);
    expect(Math.abs(box!.height - controlBoxes[0]!.height)).toBeLessThan(1);
  }
  const kinds = ["body_contains", "body_regex", "json_path", "response_header", "latency", "script"];
  for (const [index, kind] of kinds.entries()) {
    await create.getByLabel(`Assertion ${index + 1} type`).selectOption(kind);
  }
  await create.getByRole("button", { name: "About script assertion 6" }).focus();
  const scriptReference = create.getByRole("link", { name: "Read the script assertion reference" });
  await expect(scriptReference).toBeVisible();
  await expect(scriptReference).toHaveAttribute("href", "https://upgrid.rs/reference/script-assertions/");
  await create.getByLabel("Assertion 1 required text").fill("ok");
  await create.getByLabel("Assertion 2 regular expression").fill("ok|healthy");
  await create.getByLabel("Assertion 3 JSONPath").fill("$.healthy");
  await create.getByLabel("Assertion 4 header name").fill("content-type");
  await create.getByLabel("Assertion 5 maximum milliseconds").fill("60000");
  await create.getByLabel("Assertion 6 script").fill("status >= 200");
  await expectedStatus.fill("200-204,206");
  await create.getByRole("button", { name: "Create target" }).click();
  await expect(create).toBeHidden();

  const created = (await (await page.request.get("/api/v1/targets")).json()).find((target: { name: string }) => target.name === "Assertion target");
  expect(created.assertions.map((assertion: { kind: string }) => assertion.kind)).toEqual(kinds);
  expect(created.accepted_statuses).toEqual([
    { start: 200, end: 204 },
    { start: 206, end: 206 },
  ]);

  await page.getByRole("button", { name: "Assertion target" }).click();
  const edit = page.getByRole("dialog", { name: "Target details" });
  await edit.getByRole("tab", { name: "Assertions" }).click();
  await expect(edit.getByLabel("Expected status", { exact: true })).toHaveValue("200-204,206");
  await edit.getByLabel("Expected status", { exact: true }).fill("201,204-205");
  await edit.getByLabel("Assertion 1 required text").fill("healthy");
  await expect(edit.getByRole("button", { name: "Save changes" })).toBeEnabled();
  await edit.getByLabel("Assertion 2 regular expression").fill("healthy|ready");
  await edit.getByLabel("Assertion 3 JSONPath").fill("$.ready");
  await edit.getByLabel("Assertion 3 expected value").fill("true");
  await edit.getByLabel("Assertion 4 header name").fill("server");
  await edit.getByLabel("Assertion 4 header value").fill("UpGrid");
  await edit.getByLabel("Assertion 5 maximum milliseconds").fill("30000");
  await edit.getByLabel("Assertion 6 script").fill("status == 200 && latency_ms < 30000");
  await edit.getByRole("button", { name: "Move assertion 6 up" }).click();
  await expect(edit.getByLabel("Assertion 5 script")).toBeVisible();
  await expect(edit.getByLabel("Assertion 6 maximum milliseconds")).toBeVisible();
  await edit.getByRole("button", { name: "Save changes" }).click();
  await expect(edit).toBeHidden();

  const updated = await (await page.request.get(`/api/v1/targets/${created.id}`)).json();
  expect(updated.accepted_statuses).toEqual([
    { start: 201, end: 201 },
    { start: 204, end: 205 },
  ]);
  expect(updated.assertions.map((assertion: { kind: string }) => assertion.kind)).toEqual(["body_contains", "body_regex", "json_path", "response_header", "script", "latency"]);
  expect(updated.assertions[2]).toMatchObject({ path: "$.ready", expected: "true" });
  expect(updated.assertions[3]).toMatchObject({ name: "server", value: "UpGrid" });
  expect(updated.assertions[4]).toMatchObject({ source: "status == 200 && latency_ms < 30000" });
});

test("creates and edits a target with custom CA and mutual TLS secrets", async ({ page }) => {
  await page.goto("/");

  const createSecret = async (name: string, value: string) => {
    await page.getByRole("button", { name: "Add secret" }).click();
    const dialog = page.getByRole("dialog", { name: "Add secret" });
    await dialog.getByLabel("Name").fill(name);
    await dialog.getByLabel("Value").fill(value);
    await dialog.getByRole("button", { name: "Create secret" }).click();
    await expect(dialog).toBeHidden();
  };
  await createSecret("Browser private CA", "private-ca-pem");
  await createSecret("Browser client certificate", "client-certificate-pem");
  await createSecret("Browser client private key", "client-private-key-pem");

  const secrets: { id: string; name: string }[] = await (await page.request.get("/api/v1/secrets")).json();
  const caSecretId = secrets.find((secret) => secret.name === "Browser private CA")?.id;
  const certificateSecretId = secrets.find((secret) => secret.name === "Browser client certificate")?.id;
  const privateKeySecretId = secrets.find((secret) => secret.name === "Browser client private key")?.id;
  expect(caSecretId).toBeDefined();
  expect(certificateSecretId).toBeDefined();
  expect(privateKeySecretId).toBeDefined();

  await page.getByRole("button", { name: "Add target" }).click();
  const create = page.getByRole("dialog", { name: "Add target" });
  await create.getByLabel("Name").fill("Mutual TLS target");
  await create.getByLabel("URL / endpoint").fill("https://example.com/health");
  await create.getByLabel("Custom CA bundle secret").selectOption(caSecretId!);
  await create.getByLabel("Client certificate secret").selectOption(certificateSecretId!);
  await create.getByLabel("Client private key secret").selectOption(privateKeySecretId!);
  await create.getByRole("button", { name: "Create target" }).click();
  await expect(create).toBeHidden();

  const targets = await (await page.request.get("/api/v1/targets")).json();
  const created = targets.find((target: { name: string }) => target.name === "Mutual TLS target");
  expect(created).toMatchObject({
    tls_ca_secret_id: caSecretId,
    tls_client_certificate_secret_id: certificateSecretId,
    tls_client_private_key_secret_id: privateKeySecretId,
  });
  await expect(page.getByText("private-ca-pem")).toHaveCount(0);
  const deleteReferencedSecret = page.getByRole("button", { name: "Delete secret Browser client certificate" });
  await expect(deleteReferencedSecret).toBeDisabled();
  const disabledColors = await deleteReferencedSecret.evaluate((button) => {
    const style = getComputedStyle(button);
    return [style.backgroundColor, style.borderTopColor, style.color].map((color) => color.match(/\d+/g)?.slice(0, 3).map(Number) ?? []);
  });
  for (const color of disabledColors) expect(Math.max(...color) - Math.min(...color)).toBeLessThanOrEqual(16);

  await page.getByRole("button", { name: "Mutual TLS target" }).click();
  const edit = page.getByRole("dialog", { name: "Target details" });
  await edit.getByRole("tab", { name: "General" }).click();
  await expect(edit.getByLabel("Custom CA bundle secret")).toHaveValue(created.tls_ca_secret_id);
  await expect(edit.getByLabel("Client certificate secret")).toHaveValue(created.tls_client_certificate_secret_id);
  await expect(edit.getByLabel("Client private key secret")).toHaveValue(created.tls_client_private_key_secret_id);
  await edit.getByLabel("Custom CA bundle secret").selectOption("");
  await edit.getByRole("button", { name: "Save changes" }).click();
  await expect(edit).toBeHidden();

  const updated = await (await page.request.get(`/api/v1/targets/${created.id}`)).json();
  expect(updated.tls_ca_secret_id).toBeNull();
  expect(updated.tls_client_certificate_secret_id).toBe(created.tls_client_certificate_secret_id);
  expect(updated.tls_client_private_key_secret_id).toBe(created.tls_client_private_key_secret_id);
});

test("creates and edits a TCP-connect target", async ({ page }) => {
  await page.goto("/");
  const service = new URL(page.url());
  await page.getByRole("button", { name: "Add target" }).click();
  const addTarget = page.getByRole("dialog", { name: "Add target" });

  await addTarget.getByLabel("Method").fill("POST");
  await addTarget.getByLabel(/^Type\b/).selectOption("tcp");
  await expect(addTarget.getByLabel("Method")).toBeHidden();
  await expect(addTarget.getByLabel("Method")).toBeDisabled();
  await expect(addTarget.getByLabel("URL")).toHaveAttribute("placeholder", "database.internal:5432");
  await addTarget.getByLabel("Name").fill("Local TCP service");
  await addTarget.getByLabel("URL").fill(`${service.hostname}:${service.port}`);
  await addTarget.getByRole("tab", { name: "Evaluation" }).click();
  await addTarget.getByLabel("Interval (seconds)").fill("1");
  await addTarget.getByLabel("Failures before down").fill("1");
  await addTarget.getByRole("button", { name: "Create target" }).click();

  const target = page.getByRole("button", { name: "Local TCP service" });
  await expect(target).toContainText("TCP");
  await expect(target).toContainText(`tcp://${service.hostname}:${service.port}`);
  await expect(target.locator(".state")).toHaveClass(/up/, { timeout: 15_000 });
  await target.click();

  const details = page.getByRole("dialog", { name: "Target details" });
  await details.getByRole("tab", { name: "General" }).click();
  await expect(details.getByLabel(/^Type\b/)).toHaveValue("TCP");
  await expect(details.getByLabel("Method")).toHaveCount(0);
  await details.getByLabel("Name").fill("Renamed TCP service");
  await details.getByRole("button", { name: "Save changes" }).click();

  await expect(page.getByRole("button", { name: "Renamed TCP service" })).toBeVisible();
});

test("creates DNS, ICMP, and TLS target kinds", async ({ page }) => {
  await page.goto("/");
  const service = new URL(page.url());
  for (const [kind, endpoint] of [
    ["dns", "localhost"],
    ["icmp", "192.0.2.1"],
    ["tls", `${service.hostname}:${service.port}`],
  ] as const) {
    await page.getByRole("button", { name: "Add target" }).click();
    const dialog = page.getByRole("dialog", { name: "Add target" });
    await dialog.getByLabel(/^Type\b/).selectOption(kind);
    await dialog.getByLabel("Name").fill(`${kind.toUpperCase()} target`);
    await dialog.getByLabel("URL").fill(endpoint);
    await dialog.getByRole("button", { name: "Create target" }).click();

    const target = page.getByRole("button", { name: `${kind.toUpperCase()} target`, exact: true });
    await expect(target).toContainText(kind.toUpperCase());
    await expect(target).toContainText(`${kind}://${endpoint}`);
  }
});

test("configures multi-location target evaluation", async ({ page }) => {
  await page.goto("/");
  await page.getByRole("button", { name: "Add target" }).click();
  const create = page.getByRole("dialog", { name: "Add target" });
  await create.getByLabel("Name").fill("Multi-location target");
  await create.getByLabel("URL").fill("https://example.com/health");
  await create.getByRole("tab", { name: "Evaluation" }).click();
  await create.getByLabel("Evaluation locations").fill("3");
  await create.getByRole("button", { name: "Create target" }).click();
  await expect(create).toBeHidden();

  const created = (await (await page.request.get("/api/v1/targets")).json()).find((target: { name: string }) => target.name === "Multi-location target");
  expect(created.locations).toBe(3);

  await expect(page.getByRole("button", { name: "Multi-location target" })).toContainText("3 locations");
  await page.getByRole("button", { name: "Multi-location target" }).click();
  const edit = page.getByRole("dialog", { name: "Target details" });
  await edit.getByRole("tab", { name: "Evaluation" }).click();
  await expect(edit.getByLabel("Evaluation locations")).toHaveValue("3");
  await edit.getByLabel("Evaluation locations").fill("2");
  await edit.getByRole("button", { name: "Save changes" }).click();
  await expect(edit).toBeHidden();

  const updated = await (await page.request.get(`/api/v1/targets/${created.id}`)).json();
  expect(updated.locations).toBe(2);
  await expect(page.getByRole("button", { name: "Multi-location target" })).toContainText("2 locations");
});

test("trashes, restores, and permanently deletes a target", async ({ page }) => {
  await page.goto("/");
  await page.getByRole("button", { name: "Add target" }).click();
  const addTarget = page.getByRole("dialog", { name: "Add target" });
  await addTarget.getByLabel("Name").fill("Target lifecycle");
  await addTarget.getByLabel("URL").fill("http://127.0.0.1:18080/healthz");
  await addTarget.getByRole("button", { name: "Create target" }).click();

  const target = page.getByRole("button", { name: "Target lifecycle" });
  await expect(target).not.toContainText("waiting", { timeout: 15_000 });
  await expect(target.locator(".mini-chart")).toBeVisible();
  await expect(target.locator(".mini-bar").first()).toBeVisible();
  await target.click();
  await expect(page.getByRole("heading", { name: "Target details" })).toBeVisible();
  await expect(page.getByRole("heading", { name: "Evaluation history" })).toBeVisible();
  await expect(page.getByRole("heading", { name: "Long-term summary" })).toBeVisible();
  const historyResponse = await page.request.get(`/api/v1/targets/${(await (await page.request.get("/api/v1/targets")).json()).find((item: { name: string }) => item.name === "Target lifecycle").id}/history?limit=1`);
  expect(historyResponse.ok()).toBe(true);
  const longTermHistory = await historyResponse.json();
  expect(longTermHistory.items).toHaveLength(1);
  expect(longTermHistory.items[0].samples).toBeGreaterThanOrEqual(1);
  expect(longTermHistory.items[0].successes + longTermHistory.items[0].failures).toBe(longTermHistory.items[0].samples);
  await expect(page.getByLabel("Long-term evaluation summary")).toContainText(`${longTermHistory.items[0].availability_percent.toFixed(2)}%`);
  const details = page.getByRole("dialog", { name: "Target details" });
  await expect(details.locator(".dialog-head p")).toHaveCount(0);
  await expect(details.getByRole("button", { name: "Close", exact: true })).toHaveCount(0);
  await expect(details.getByRole("button", { name: "Close target details" }).locator("iconify-icon")).toBeVisible();
  await expect(details.getByRole("button", { name: "Move target to trash" }).locator("iconify-icon")).toBeVisible();
  const pause = details.getByRole("button", { name: "Pause evaluations" });
  await expect(pause).toHaveClass(/warning/);
  await expect(pause).toHaveCSS("background-color", "rgba(0, 0, 0, 0)");
  await expect(pause.locator("iconify-icon")).toBeVisible();
  await expect(details.locator(".danger-actions").getByRole("button")).toHaveCount(2);
  await expect(details.getByRole("button", { name: "Save changes" })).toHaveCount(0);
  const history = details.getByRole("list", { name: /Recent evaluation latency, 0 to/ });
  await expect(history).toBeVisible();
  await expect(history.getByRole("listitem").first()).toBeVisible();
  const topology = await (await page.request.get("/api/v1/cluster")).json();
  const evaluation = await history.getByRole("listitem").first().getAttribute("aria-label");
  expect(topology.members.some((member: { name: string }) => evaluation?.includes(`Executed by ${member.name}`))).toBe(true);
  await expect(details.locator(".chart-scale span")).toHaveCount(3);
  await expect(details.locator(".chart-scale").getByText("0 ms", { exact: true })).toBeVisible();
  await details.getByRole("tab", { name: "General" }).click();
  const save = details.getByRole("button", { name: "Save changes" });
  await expect(save).toBeDisabled();
  await expect(save).toHaveCSS("cursor", "not-allowed");
  const followRedirects = details.getByRole("switch", { name: "Follow redirects" });
  await followRedirects.uncheck();
  await expect(save).toBeEnabled();
  await followRedirects.check();
  await expect(save).toBeDisabled();
  const name = details.getByLabel("Name", { exact: true });
  await name.fill("Temporary name");
  await expect(save).toBeEnabled();
  await name.fill("Target lifecycle");
  await expect(save).toBeDisabled();
  await name.fill("Renamed lifecycle target");
  await expect(save).toBeEnabled();
  await details.getByRole("tab", { name: "Evaluation" }).click();
  await details.getByLabel("Failures before down").fill("5");
  await save.click();
  await expect(page.getByText("Renamed lifecycle target")).toBeVisible();
  await page.getByRole("button", { name: "Renamed lifecycle target" }).click();
  page.once("dialog", (dialog) => dialog.accept());
  await page.getByRole("dialog", { name: "Target details" }).getByRole("button", { name: "Move target to trash" }).click();
  await expect(page.getByText("Renamed lifecycle target")).not.toBeVisible();

  await page.getByRole("link", { name: "Trash" }).click();
  const retentionTooltip = page.locator("#trash-retention-help");
  await expect(retentionTooltip).toBeHidden();
  await page.getByRole("button", { name: "About deleted target retention" }).focus();
  await expect(retentionTooltip).toBeVisible();
  const trashed = page.getByRole("region", { name: "Trashed targets" }).getByText("Renamed lifecycle target", { exact: true });
  await expect(trashed).toBeVisible();
  page.once("dialog", (dialog) => dialog.accept());
  await page.getByRole("button", { name: "Restore" }).click();
  await expect(trashed).not.toBeVisible();

  await page.getByRole("link", { name: "Overview", exact: true }).click();
  const restored = page.getByRole("button", { name: "Renamed lifecycle target" });
  await expect(restored).toBeVisible();
  await restored.click();
  const restoredDetails = page.getByRole("dialog", { name: "Target details" });
  await expect(
    restoredDetails
      .getByRole("list", { name: /Recent evaluation latency, 0 to/ })
      .getByRole("listitem")
      .first(),
  ).toBeVisible();
  page.once("dialog", (dialog) => dialog.accept());
  await restoredDetails.getByRole("button", { name: "Move target to trash" }).click();

  await page.getByRole("link", { name: "Trash" }).click();
  await expect(page.getByText("Renamed lifecycle target", { exact: true })).toBeVisible();
  page.once("dialog", (dialog) => dialog.accept());
  await page.getByRole("button", { name: "Delete permanently" }).click();
  await expect(page.getByText("Renamed lifecycle target", { exact: true })).not.toBeVisible();
});

test("configures notification resources and creates a join URL", async ({ page }) => {
  await page.goto("/");

  await page.getByRole("button", { name: "Add secret" }).click();
  await page.getByRole("dialog", { name: "Add secret" }).getByLabel("Name").fill("Webhook token");
  await page.getByRole("dialog", { name: "Add secret" }).getByLabel("Value").fill("not-returned-by-api");
  await page.getByRole("button", { name: "Create secret" }).click();
  await expect(page.getByRole("region", { name: "Secrets", exact: true }).getByText("Webhook token", { exact: true })).toBeVisible();

  await page.getByRole("link", { name: "Alerts" }).click();
  await page.getByRole("button", { name: "Add channel" }).click();
  const channel = page.getByRole("dialog", { name: "Add channel" });
  await channel.getByLabel("Name").fill("Operations webhook");
  await channel.getByLabel("Webhook URL").fill("https://example.com/upgrid-hook");
  await channel.getByRole("button", { name: "Create channel" }).click();
  await expect(page.getByRole("region", { name: "Notification channels" }).getByText("Operations webhook", { exact: true })).toBeVisible();

  page.once("dialog", (dialog) => dialog.accept());
  await page.getByRole("button", { name: "Delete channel Operations webhook" }).click();
  await expect(page.getByRole("region", { name: "Notification channels" }).getByText("Operations webhook", { exact: true })).not.toBeVisible();
  await page.getByRole("link", { name: "Overview", exact: true }).click();
  page.once("dialog", (dialog) => dialog.accept());
  await page.getByRole("button", { name: "Delete secret Webhook token" }).click();
  await expect(page.getByRole("region", { name: "Secrets", exact: true }).getByText("Webhook token", { exact: true })).not.toBeVisible();

  await page.getByRole("link", { name: "Cluster" }).click();
  await expect(page.getByRole("button", { name: "Add node" })).toHaveCount(0);
  await expect(page.getByRole("button", { name: "Join cluster" })).toHaveCount(0);
  await page.getByRole("button", { name: "Create token" }).click();
  const config = page.getByRole("dialog", { name: "Create join token" });
  await expect(config.locator(".dialog-head p")).toHaveCount(0);
  await expect(config.locator("#join-token-config-help")).toBeHidden();
  await expect(config.getByLabel("Expiration (days)")).toBeFocused();
  const configHelp = config.getByRole("button", { name: "About join token settings" });
  await configHelp.focus();
  await expect(config.locator("#join-token-config-help")).toContainText("Choose how many days the token remains valid");
  await expect(config.getByRole("button", { name: "Create token" })).toBeEnabled();
  await expect(config.getByLabel("Expiration (days)")).toHaveValue("1");
  await expect(config.getByLabel("Unit")).toHaveCount(0);
  const unlimited = config.getByRole("switch", { name: "Unlimited uses" });
  await expect(unlimited).not.toBeChecked();
  await expect(config.getByLabel("Maximum uses")).toHaveValue("1");
  await expect(config.getByLabel("Maximum uses")).toBeEnabled();
  await unlimited.check();
  await expect(config.getByLabel("Maximum uses")).toBeDisabled();
  await unlimited.uncheck();
  await expect(config.getByLabel("Maximum uses")).toBeEnabled();
  await config.getByLabel("Expiration (days)").fill("2");
  await config.getByLabel("Maximum uses").fill("2");
  await config.getByRole("button", { name: "Create token" }).click();
  const join = page.getByRole("dialog", { name: "Join token created" });
  await expect(join.locator(".dialog-head p")).toHaveCount(0);
  await expect(join.locator("#join-token-url-help")).toBeHidden();
  await expect(join.getByRole("button", { name: "Close" })).toBeFocused();
  await join.getByRole("button", { name: "About join token credentials" }).focus();
  await expect(join.locator("#join-token-url-help")).toContainText("This URL contains cluster credentials");
  await expect(join.locator(".join-url")).toHaveText(/^up:\/\/.+/);
  await join.getByRole("button", { name: "Close" }).click();
  await expect(page.getByRole("region", { name: "Join tokens" }).getByText("1 stored")).toBeVisible();
  await expect(page.getByRole("region", { name: "Join tokens" }).getByText("2 uses left")).toBeVisible();
  page.once("dialog", (dialog) => dialog.accept());
  await page.getByRole("button", { name: /Revoke join token/ }).click();
  await expect(page.getByRole("region", { name: "Join tokens" }).getByText("0 stored")).toBeVisible();
});

test("keeps join token help hidden and contained on a narrow screen", async ({ page }) => {
  await page.setViewportSize({ width: 292, height: 600 });
  await page.goto("/cluster");
  await page.getByRole("button", { name: "Create token" }).click();
  const dialog = page.getByRole("dialog", { name: "Create join token" });
  const help = dialog.locator("#join-token-config-help");
  await expect(help).toBeHidden();
  await expect(dialog.getByLabel("Expiration (days)")).toBeFocused();
  await dialog.getByRole("button", { name: "About join token settings" }).focus();
  await expect(help).toBeVisible();
  const [dialogBox, tooltipBox] = await Promise.all([dialog.boundingBox(), dialog.getByRole("tooltip").boundingBox()]);
  expect(dialogBox).not.toBeNull();
  expect(tooltipBox).not.toBeNull();
  expect(tooltipBox!.x).toBeGreaterThanOrEqual(dialogBox!.x);
  expect(tooltipBox!.x + tooltipBox!.width).toBeLessThanOrEqual(dialogBox!.x + dialogBox!.width);
});

test("pauses and resumes cluster-wide evaluations", async ({ page }) => {
  await page.goto("/");
  await page.getByRole("button", { name: "Add target" }).click();
  const addTarget = page.getByRole("dialog", { name: "Add target" });
  await addTarget.getByLabel("Name").fill("Pausing target");
  await addTarget.getByLabel("URL").fill("https://example.com");
  await addTarget.getByRole("button", { name: "Create target" }).click();

  await page.getByRole("button", { name: "Pausing target" }).click();
  await page.getByRole("button", { name: "Pause evaluations" }).click();
  const pausedTarget = page.getByRole("button", { name: "Pausing target" });
  await expect(pausedTarget).toContainText("Paused");
  await expect(pausedTarget.locator(".state")).toHaveClass(/paused/);

  await page.getByRole("button", { name: "Pausing target" }).click();
  const resume = page.getByRole("button", { name: "Resume evaluations" });
  await expect(resume).toHaveClass(/success/);
  await expect(resume).toHaveCSS("background-color", "rgba(0, 0, 0, 0)");
  await resume.hover();
  await expect(resume).toHaveCSS("border-color", "rgb(7, 95, 58)");
  await resume.click();
  await expect(page.getByRole("button", { name: "Pausing target" })).not.toContainText("Paused");
});

test("shows the local Raft topology and leader", async ({ page }) => {
  await page.goto("/");
  await page.getByRole("link", { name: "Cluster" }).click();

  const cluster = page.getByRole("region", { name: "Cluster topology" });
  const expectedAddress = process.env.UPGRID_EXPECTED_REACHABLE_ADDRESS ?? "up://127.0.0.1:18451";
  await expect(cluster.getByText(expectedAddress)).toBeVisible();
  await expect(cluster.locator(".resource strong")).not.toBeEmpty();
  await expect(cluster.locator(".resource code")).toContainText(expectedAddress);
  await expect(cluster.getByText("Leader")).toBeVisible();
  await expect(cluster.getByText("This node")).toBeVisible();
});

test("lists each unavailable directed cluster route", async ({ page }) => {
  const first = "00000000-0000-0000-0000-000000000001";
  const second = "00000000-0000-0000-0000-000000000002";
  await page.route("**/api/v1/cluster", (route) =>
    route.fulfill({
      json: {
        leader_node_id: first,
        local_node_id: first,
        degraded: true,
        connectivity_failures: [
          { source_node_id: first, destination_node_id: second },
          { source_node_id: second, destination_node_id: first },
        ],
        members: [
          { id: first, name: "source node", reachable_addresses: [], leader: true, local: true, draining: false, active_assignments: 0 },
          { id: second, name: "destination node", reachable_addresses: [], leader: false, local: false, draining: false, active_assignments: 0 },
        ],
      },
    }),
  );

  await page.goto("/cluster");

  const notice = page.getByRole("status");
  await expect(notice).toContainText("Cluster connectivity is degraded.");
  const routes = notice.getByRole("listitem");
  await expect(routes).toHaveCount(2);
  await expect(routes.nth(0)).toContainText("source node");
  await expect(routes.nth(0)).toContainText(first);
  await expect(routes.nth(0)).toContainText("destination node");
  await expect(routes.nth(0)).toContainText(second);
});

test("dismisses a startup compatibility warning", async ({ page }) => {
  await page.goto(process.env.UPGRID_WARNING_URL ?? "http://127.0.0.1:18083");
  await page.getByLabel("Username").fill("admin");
  await page.getByLabel("Password").fill("test-password");
  await page.getByRole("button", { name: "Sign in" }).click();
  const warning = page.getByRole("status");
  await expect(warning).toContainText("Configured join token is invalid");
  await warning.getByRole("button", { name: "Dismiss" }).click();
  await expect(warning).toHaveCount(0);
  await page.reload();
  await expect(page.getByRole("status")).toHaveCount(0);
});

test("filters and bulk-pauses selected targets", async ({ page }, testInfo) => {
  await page.goto("/");
  const suffix = `${testInfo.repeatEachIndex}-${testInfo.retry}`;
  const alpha = `Search alpha ${suffix}`;
  const beta = `Search beta ${suffix}`;
  for (const name of [alpha, beta]) {
    await page.getByRole("button", { name: "Add target" }).click();
    const dialog = page.getByRole("dialog", { name: "Add target" });
    await dialog.getByLabel("Name").fill(name);
    await dialog.getByLabel("URL").fill("https://example.com");
    await dialog.getByRole("button", { name: "Create target" }).click();
    await expect(dialog).not.toBeVisible();
    await expect(page.getByRole("button", { name })).toBeVisible();
  }

  await page.getByLabel("Search targets").fill(`alpha ${suffix}`);
  await expect(page.getByRole("button", { name: alpha })).toBeVisible();
  await expect(page.getByRole("button", { name: beta })).not.toBeVisible();
  await page.getByRole("checkbox", { name: `Select ${alpha}` }).check();
  const pauseSelected = page.getByRole("button", { name: "Pause selected" });
  await expect(page.getByRole("button", { name: "Unselect all" }).locator("iconify-icon")).toBeVisible();
  const actionsMargin = await page.locator(".bulk-actions").evaluate((element) => Number.parseFloat(getComputedStyle(element).marginLeft));
  expect(actionsMargin).toBeGreaterThan(0);
  await expect(pauseSelected).toHaveClass(/warning/);
  await expect(pauseSelected.locator("iconify-icon")).toBeVisible();
  await expect(page.getByRole("button", { name: "Resume selected" })).toHaveCount(0);
  await pauseSelected.click();
  await expect(page.getByRole("button", { name: alpha })).toContainText("Paused");

  await page.getByRole("checkbox", { name: `Select ${alpha}` }).check();
  await expect(page.getByRole("button", { name: "Pause selected" })).toHaveCount(0);
  const resumeSelected = page.getByRole("button", { name: "Resume selected" });
  await expect(resumeSelected).toHaveClass(/success/);
  await expect(resumeSelected.locator("iconify-icon")).toBeVisible();
  await resumeSelected.click();
  await expect(page.getByRole("button", { name: alpha })).not.toContainText("Paused");

  await page.getByRole("checkbox", { name: `Select ${alpha}` }).check();
  await page.getByRole("button", { name: "Unselect all" }).click();
  await expect(page.locator(".bulk")).toHaveCount(0);
  await expect(page.getByRole("checkbox", { name: `Select ${alpha}` })).not.toBeChecked();
});

test("navigation opens dedicated Alert and Cluster pages", async ({ page }) => {
  await page.goto("/");

  const summary = page.getByRole("region", { name: "Target summary" });
  const secrets = page.getByRole("region", { name: "Secrets" });
  const targets = page.getByRole("region", { name: "Targets" });
  const [summaryBox, secretsBox, targetsBox] = await Promise.all([summary.boundingBox(), secrets.boundingBox(), targets.boundingBox()]);
  expect(summaryBox).not.toBeNull();
  expect(secretsBox).not.toBeNull();
  expect(targetsBox).not.toBeNull();
  expect(summaryBox!.x).toBeLessThan(secretsBox!.x);
  expect(Math.abs(summaryBox!.y - secretsBox!.y)).toBeLessThan(2);
  expect(Math.abs(summaryBox!.width - secretsBox!.width)).toBeLessThan(2);
  expect(targetsBox!.y).toBeGreaterThanOrEqual(Math.max(summaryBox!.y + summaryBox!.height, secretsBox!.y + secretsBox!.height));
  await expect(page.getByRole("region", { name: "Notification channels" })).toHaveCount(0);

  await expect(page.getByRole("link", { name: "Targets" })).toHaveCount(0);
  await page.getByRole("link", { name: "Alerts" }).click();
  await expect(page).toHaveURL(/\/alerts$/);
  await expect(page.getByRole("link", { name: "Alerts" })).toHaveClass(/active/);
  await expect(page.getByRole("heading", { name: "Alerts", level: 1 })).toBeVisible();
  await expect(page.getByRole("region", { name: "Targets" })).toHaveCount(0);
  await expect(page.getByRole("region", { name: "Notification channels" })).toBeVisible();
  const [alertBox, transitionBox, channelsBox] = await Promise.all([page.getByRole("region", { name: "Alert history" }).boundingBox(), page.getByRole("region", { name: "Availability transition history" }).boundingBox(), page.getByRole("region", { name: "Notification channels" }).boundingBox()]);
  expect(alertBox).not.toBeNull();
  expect(transitionBox).not.toBeNull();
  expect(channelsBox).not.toBeNull();
  expect(alertBox!.y + alertBox!.height).toBeLessThanOrEqual(transitionBox!.y);
  expect(transitionBox!.x).toBeLessThan(channelsBox!.x);
  expect(Math.abs(transitionBox!.y - channelsBox!.y)).toBeLessThan(2);
  const [transitionHead, channelsHead] = await Promise.all([page.getByRole("region", { name: "Availability transition history" }).locator(".panel-head").boundingBox(), page.getByRole("region", { name: "Notification channels" }).locator(".panel-head").boundingBox()]);
  expect(Math.abs(transitionHead!.height - channelsHead!.height)).toBeLessThan(1);
  await expect(page.getByRole("region", { name: "Notification channels" }).getByRole("button", { name: "Add channel" })).toHaveCount(0);

  await page.getByRole("link", { name: "Cluster" }).click();
  await expect(page).toHaveURL(/\/cluster$/);
  await expect(page.getByRole("link", { name: "Cluster" })).toHaveClass(/active/);
  await expect(page.getByRole("region", { name: "Cluster topology" })).toBeInViewport();
  const [nodesBox, tokensBox] = await Promise.all([page.getByRole("region", { name: "Cluster topology" }).boundingBox(), page.getByRole("region", { name: "Join tokens" }).boundingBox()]);
  expect(nodesBox).not.toBeNull();
  expect(tokensBox).not.toBeNull();
  expect(nodesBox!.x).toBeLessThan(tokensBox!.x);
  expect(Math.abs(nodesBox!.y - tokensBox!.y)).toBeLessThan(2);
  await expect(page.getByRole("heading", { name: "Alerts" })).toHaveCount(0);
});

test("keeps primary navigation visible on mobile", async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await page.goto("/");

  const navigation = page.getByRole("navigation", { name: "Primary" });
  await expect(navigation).toBeVisible();
  await expect(navigation.getByRole("link", { name: "Overview", exact: true })).toBeVisible();
  await expect(navigation.getByRole("link", { name: "Alerts" })).toBeVisible();
  await expect(navigation.getByRole("link", { name: "Cluster" })).toBeVisible();
  await page.evaluate(() => {
    (window as typeof window & { tabScrollCalls: number }).tabScrollCalls = 0;
    Element.prototype.scrollIntoView = () => {
      (window as typeof window & { tabScrollCalls: number }).tabScrollCalls += 1;
    };
  });
  await navigation.getByRole("link", { name: "Alerts" }).click();
  await expect(page).toHaveURL(/\/alerts$/);
  await expect.poll(() => page.evaluate(() => (window as typeof window & { tabScrollCalls: number }).tabScrollCalls)).toBe(0);
});

test("keeps Target tabs in the compact dialog title bar", async ({ page }) => {
  await page.setViewportSize({ width: 468, height: 800 });
  await page.goto("/");
  await page.getByRole("button", { name: "Add target" }).click();

  const dialog = page.getByRole("dialog", { name: "Add target" });
  const tabList = dialog.getByRole("tablist", { name: "Target settings" });
  const notificationsTab = dialog.getByRole("tab", { name: "Notifications" });
  const [title, tabs, notifications] = await Promise.all([dialog.getByRole("heading", { name: "Add target" }).boundingBox(), tabList.boundingBox(), notificationsTab.boundingBox()]);
  expect(title).not.toBeNull();
  expect(tabs).not.toBeNull();
  expect(notifications).not.toBeNull();
  expect(Math.abs(title!.y + title!.height / 2 - (tabs!.y + tabs!.height / 2))).toBeLessThan(2);
  expect(notifications!.x + notifications!.width).toBeLessThanOrEqual(tabs!.x + tabs!.width);
  await expect(tabList).toHaveCSS("border-radius", "14px");
  await expect(notificationsTab).toHaveCSS("border-radius", "10px");
});

test("keeps target switches attached to their labels and stacks narrow fields", async ({ page }) => {
  await page.setViewportSize({ width: 703, height: 800 });
  await page.goto("/");
  await page.getByRole("button", { name: "Add target" }).click();

  const dialog = page.getByRole("dialog", { name: "Add target" });
  const field = dialog.locator('upgrid-toggle-switch[name="follow_redirects"]');
  const control = dialog.getByRole("switch", { name: "Follow redirects" });
  const method = dialog.getByLabel("Method");
  const maximum = dialog.getByLabel("Maximum redirects");
  let [fieldBox, controlBox, methodBox, maximumBox] = await Promise.all([field.boundingBox(), control.boundingBox(), method.boundingBox(), maximum.boundingBox()]);
  expect(fieldBox).not.toBeNull();
  expect(controlBox).not.toBeNull();
  expect(methodBox).not.toBeNull();
  expect(maximumBox).not.toBeNull();
  expect(controlBox!.x - fieldBox!.x).toBeLessThan(150);
  const controlCenters = [controlBox!, methodBox!, maximumBox!].map((box) => box.y + box.height / 2);
  expect(Math.max(...controlCenters) - Math.min(...controlCenters)).toBeLessThan(2);
  expect(await dialog.evaluate((element) => element.scrollWidth - element.clientWidth)).toBe(0);
  await page.setViewportSize({ width: 390, height: 844 });
  [fieldBox, controlBox, maximumBox] = await Promise.all([field.boundingBox(), control.boundingBox(), maximum.boundingBox()]);
  expect(fieldBox).not.toBeNull();
  expect(controlBox).not.toBeNull();
  expect(maximumBox).not.toBeNull();
  expect(maximumBox!.y).toBeGreaterThan(fieldBox!.y + fieldBox!.height + 8);
});

test("aligns compact Target rows on mobile", async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await page.goto("/");

  const row = page.locator(".target-wrap", { has: page.getByText("Node", { exact: true }) }).first();
  await expect(row.locator(".mini-chart")).toBeVisible({ timeout: 15_000 });
  const [bounds, checkbox, title, state, chart, latency] = await Promise.all([row.boundingBox(), row.locator(".select-target").boundingBox(), row.locator("h3").boundingBox(), row.locator(".state").boundingBox(), row.locator(".mini-chart").boundingBox(), row.locator(".latency").boundingBox()]);
  for (const box of [bounds, checkbox, title, state, chart, latency]) expect(box).not.toBeNull();
  expect(Math.abs(checkbox!.y + checkbox!.height / 2 - (title!.y + title!.height / 2))).toBeLessThan(8);
  expect(Math.abs(state!.y + state!.height / 2 - (title!.y + title!.height / 2))).toBeLessThan(8);
  expect(Math.abs(chart!.y + chart!.height / 2 - (latency!.y + latency!.height / 2))).toBeLessThan(8);
  expect(bounds!.height).toBeLessThan(130);
  expect(bounds!.x + bounds!.width).toBeLessThanOrEqual(390);
});

test("renames a Node Target and shows its evaluation history", async ({ page }) => {
  await page.goto("/");

  const node = page.locator(".target-wrap", { has: page.getByText("Node", { exact: true }) }).first();
  await expect(node).toBeVisible();
  await expect(node.getByText("Node", { exact: true })).toBeVisible();
  await expect(node.getByText(/RPC · up:\/\//)).toBeVisible();
  await expect(node.locator(".state")).toHaveClass(/up/, { timeout: 15_000 });
  await expect(node.locator(".select-target")).toBeDisabled();
  const [name, badge] = await Promise.all([node.locator("h3").boundingBox(), node.getByText("Node", { exact: true }).boundingBox()]);
  expect(name).not.toBeNull();
  expect(badge).not.toBeNull();
  expect(badge!.x).toBeGreaterThan(name!.x + name!.width);
  await expect(node.locator(".mini-chart")).toBeVisible({ timeout: 15_000 });

  const originalName = (await node.locator("h3").textContent())!;
  const renamed = `${originalName}-renamed`;
  await node.locator("button.target").click();
  const details = page.getByRole("dialog", { name: "Node details" });
  const detailsTab = details.getByRole("tab", { name: "Details" });
  const tabList = details.getByRole("tablist", { name: "Node details" });
  const close = details.getByRole("button", { name: "Close Node details" });
  await expect(detailsTab).toHaveAttribute("aria-selected", "true");
  const [tabsBox, closeBox] = await Promise.all([tabList.boundingBox(), close.boundingBox()]);
  expect(tabsBox).not.toBeNull();
  expect(closeBox).not.toBeNull();
  expect(tabsBox!.x + tabsBox!.width).toBeLessThanOrEqual(closeBox!.x - 8);
  await expect(tabList).toHaveCSS("border-radius", "14px");
  await expect(detailsTab).toHaveCSS("border-radius", "10px");
  await expect(close).toHaveCSS("border-radius", "14px");
  await expect(details.getByRole("listitem").first()).toHaveAttribute("aria-label", /reachable.*Executed by/);
  await expect(details.getByRole("button", { name: "Save changes" })).toHaveCount(0);
  await details.getByRole("tab", { name: "General" }).click();
  await expect(details.getByLabel("RPC URL")).toBeDisabled();
  await expect(details.getByRole("button", { name: "Save changes" })).toBeDisabled();
  await details.getByRole("textbox", { name: "Name", exact: true }).fill(renamed);
  await details.getByRole("button", { name: "Save changes" }).click();
  await expect(page.getByRole("button", { name: renamed })).toBeVisible();

  await page.getByRole("button", { name: renamed }).click();
  await page.getByRole("dialog", { name: "Node details" }).getByRole("tab", { name: "General" }).click();
  await page.getByRole("dialog", { name: "Node details" }).getByRole("textbox", { name: "Name", exact: true }).fill(originalName);
  await page.getByRole("dialog", { name: "Node details" }).getByRole("button", { name: "Save changes" }).click();
  await expect(page.getByRole("button", { name: originalName })).toBeVisible();
});

test("copying a join URL confirms success", async ({ page }) => {
  await page.goto("/cluster");

  await page.getByRole("button", { name: "Create token" }).click();
  await page.getByRole("dialog", { name: "Create join token" }).getByLabel("Expiration (days)").fill("2");
  await page.getByRole("dialog", { name: "Create join token" }).getByRole("button", { name: "Create token" }).click();
  const join = page.getByRole("dialog", { name: "Join token created" });
  await join.getByRole("button", { name: "Copy URL" }).click();
  await expect(join.getByRole("button", { name: "Copied" })).toBeVisible();
});

test("clicking a modal backdrop closes it", async ({ page }) => {
  await page.goto("/");
  await page.getByRole("button", { name: "Add target" }).click();
  const dialog = page.getByRole("dialog", { name: "Add target" });
  await expect(dialog).toBeVisible();
  await page.mouse.click(4, 4);
  await expect(dialog).not.toBeVisible();
});

test("target hover highlights the checkbox and content as one row", async ({ page }) => {
  await page.goto("/");

  await page.getByRole("button", { name: "Add target" }).click();
  const addTarget = page.getByRole("dialog", { name: "Add target" });
  await addTarget.getByLabel("Name").fill("Hover target");
  await addTarget.getByLabel("URL").fill("https://example.com");
  await addTarget.getByRole("button", { name: "Create target" }).click();
  const target = page.getByRole("button", { name: "Hover target" });
  await target.hover();
  await expect.poll(() => target.evaluate((element) => getComputedStyle(element).backgroundColor)).not.toBe("rgba(0, 0, 0, 0)");
  const backgrounds = await target.evaluate((element) => ({
    button: getComputedStyle(element).backgroundColor,
    row: getComputedStyle(element.parentElement!).backgroundColor,
  }));
  expect(backgrounds.row).toBe(backgrounds.button);
  expect(backgrounds.row).not.toBe("rgba(0, 0, 0, 0)");
});

test("serves unauthenticated health checks during first-run setup", async () => {
  const setupUrl = process.env.UPGRID_NEW_SETUP_URL ?? "http://127.0.0.1:18082";
  const response = await fetch(`${setupUrl}/healthz`);

  expect(response.status).toBe(200);
  await expect(response.json()).resolves.toEqual({ status: "ok" });
});

test("keeps the first-run Cluster choice compact", async ({ page }) => {
  await page.setViewportSize({ width: 735, height: 560 });
  const setupUrl = process.env.UPGRID_NEW_SETUP_URL ?? "http://127.0.0.1:18082";
  await page.goto(setupUrl);
  const setup = page.getByRole("region", { name: "UpGrid setup" });
  await expect(setup.getByRole("textbox", { name: "Node name" })).toHaveCount(1);

  const divider = setup.getByText("Or", { exact: true });
  const [create, separator, join, token, joinButton] = await Promise.all([setup.locator(".cluster-create").boundingBox(), divider.boundingBox(), setup.locator(".cluster-join").boundingBox(), setup.getByLabel("Join token").boundingBox(), setup.getByRole("button", { name: "Join cluster" }).boundingBox()]);
  expect(create).not.toBeNull();
  expect(separator).not.toBeNull();
  expect(join).not.toBeNull();
  expect(token).not.toBeNull();
  expect(joinButton).not.toBeNull();
  expect(create!.y + create!.height).toBeLessThanOrEqual(separator!.y);
  expect(separator!.y + separator!.height).toBeLessThanOrEqual(join!.y);
  expect(join!.y + join!.height).toBeLessThanOrEqual(590);
  expect(token!.x + token!.width).toBeLessThanOrEqual(joinButton!.x - 9);
  expect(Math.abs(token!.height - joinButton!.height)).toBeLessThan(1);

  const [shell, header, flow] = await Promise.all([page.locator(".setup-shell").boundingBox(), page.locator(".setup-shell header").boundingBox(), setup.boundingBox()]);
  expect(shell).not.toBeNull();
  expect(header).not.toBeNull();
  expect(flow).not.toBeNull();
  const spaceAbove = flow!.y - (header!.y + header!.height);
  const spaceBelow = shell!.y + shell!.height - (flow!.y + flow!.height);
  expect(Math.abs(spaceAbove - spaceBelow)).toBeLessThan(30);

  await setup.getByText("Network settings", { exact: true }).click();
  const configuredDiscovery = setup.getByLabel("Configured discovery service URL 1");
  await expect(configuredDiscovery).toBeDisabled();
  await expect(configuredDiscovery).toHaveValue("http://127.0.0.1:9/configured");
  await expect(setup.getByLabel("Additional discovery service URL 1")).toHaveValue("");

  const script = await page.request.get(`${setupUrl}/assets/upgrid.js`);
  expect(script.ok()).toBeTruthy();
  expect(script.headers()["cache-control"]).toBe("no-store");
});

test("keeps dashboard routes inside OOBE before Cluster setup", async ({ page }) => {
  const setupUrl = process.env.UPGRID_NEW_SETUP_URL ?? "http://127.0.0.1:18082";
  await page.goto(`${setupUrl}/cluster`);
  await expect(page).toHaveURL(/\/setup$/);
  await expect(page.getByRole("heading", { name: "Choose your cluster" })).toBeVisible();
  await expect(page.getByRole("navigation", { name: "Primary" })).toHaveCount(0);
});

test("creates a Cluster and optional resources through OOBE", async ({ page }) => {
  await page.context().clearCookies();
  await page.goto(process.env.UPGRID_NEW_SETUP_URL ?? "http://127.0.0.1:18082");
  await expect(page).toHaveURL(/\/setup$/);
  const setup = page.getByRole("region", { name: "UpGrid setup" });
  await setup.getByRole("textbox", { name: "Node name" }).first().fill("playwright-primary");
  await setup.getByRole("textbox", { name: "Administrator username" }).fill("playwright-admin");
  await setup.getByLabel("Administrator password").fill("playwright-password");
  const repeatPassword = setup.getByLabel("Repeat password");
  const createCluster = setup.getByRole("button", { name: "Create new cluster" });
  await repeatPassword.fill("different-password");
  await expect(createCluster).toBeDisabled();
  await repeatPassword.fill("playwright-password");
  page.once("dialog", (dialog) => dialog.accept());
  await createCluster.click();

  await expect(page).toHaveURL(/\/setup\/channel$/, { timeout: 20_000 });
  const channelForm = page.locator("upgrid-notification-channel-form");
  await channelForm.getByLabel("Type").selectOption("smtp");
  await expect(channelForm.getByLabel("SMTP host")).toBeVisible();
  await channelForm.getByLabel("Type").selectOption("webhook");
  await channelForm.getByLabel("Webhook URL").fill(oobeWebhookUrl);
  oobeWebhookBody = "";
  await channelForm.getByRole("button", { name: "Send test" }).click();
  await expect(channelForm.getByRole("status")).toHaveText("Test sent");
  expect(JSON.parse(oobeWebhookBody)).toMatchObject({ event: "test" });
  await channelForm.getByLabel("Name").fill("OOBE webhook");
  await channelForm.getByRole("button", { name: "Create and continue" }).click();

  await expect(page).toHaveURL(/\/setup\/target$/);
  await page.getByLabel("Name").fill("OOBE target");
  await page.getByLabel("URL").fill("https://example.com/health");
  const channelChoices = page.getByRole("group", { name: "Notification channels" });
  await expect(channelChoices).toHaveCSS("border-top-style", "none");
  await channelChoices.getByRole("switch", { name: "OOBE webhook" }).check();
  await page.getByRole("button", { name: "Create and finish" }).click();

  await expect(page).toHaveURL(/\/$/);
  await expect(page.getByRole("heading", { name: "Overview" })).toBeVisible();
  await expect(page.getByText("OOBE target")).toBeVisible();
});

test("joins a fresh node to the Cluster from its WebUI", async ({ page, request }) => {
  const invitation = await request.post("/api/v1/join-tokens", {
    data: { expires_in_seconds: 600 },
  });
  expect(invitation.ok()).toBeTruthy();
  const token = await invitation.json();

  await page.goto(process.env.UPGRID_SETUP_URL ?? "http://127.0.0.1:18081");
  await expect(page).toHaveURL(/\/setup$/);
  await expect(page.getByRole("heading", { name: "Choose your cluster" })).toBeVisible();
  await expect(page.getByRole("navigation", { name: "Primary" })).toHaveCount(0);
  await expect(page.getByRole("button", { name: "Create token" })).toHaveCount(0);
  const setup = page.getByRole("region", { name: "UpGrid setup" });
  await setup.getByRole("textbox", { name: "Node name" }).last().fill("playwright-worker");
  await setup.getByText("Network settings", { exact: true }).click();
  await expect(setup.getByText("No address is configured. You can leave this empty while discovery is pending.")).toBeVisible();
  await expect(setup.getByLabel("Configured reachable address 1")).toHaveCount(0);
  const joiningRaftPort = process.env.UPGRID_JOINING_RAFT_PORT ?? "18452";
  await setup.getByLabel("Additional reachable address 1").fill(`localhost:${joiningRaftPort}`);
  await setup.getByLabel("Additional discovery service URL 1").fill("http://127.0.0.1:9/nodes");
  await setup.getByLabel("Join token").fill(token.url);
  let releaseJoin = () => {};
  const joinHeld = new Promise<void>((resolve) => {
    releaseJoin = resolve;
  });
  await page.route("**/api/v1/cluster/join", async (route) => {
    await joinHeld;
    await route.continue();
  });
  await setup.getByRole("button", { name: "Join cluster" }).click();
  await expect(setup.getByRole("status")).toHaveText("Joining cluster. Checking route connectivity.");
  await expect(setup.getByRole("textbox", { name: "Node name" }).last()).toBeDisabled();
  await expect(setup.getByLabel("Join token")).toBeDisabled();
  releaseJoin();
  await expect(page).toHaveURL(/\/setup\/channel$/, { timeout: 20_000 });
  await expect(page.getByRole("heading", { name: "Add a notification channel" })).toBeVisible();
  await expect(page.getByText(/already configured/)).toBeVisible();
  await page.goto(`${process.env.UPGRID_SETUP_URL ?? "http://127.0.0.1:18081"}/setup`);
  await expect(page).toHaveURL(/\/setup\/channel$/);
  await page.getByRole("button", { name: "Skip" }).click();
  await expect(page).toHaveURL(/\/setup\/target$/);
  await expect(page.getByRole("heading", { name: "Monitor your first target" })).toBeVisible();
  await expect(page.getByText(/already configured/)).toBeVisible();
  await page.getByRole("button", { name: "Skip" }).click();
  await expect(page).toHaveURL(/\/$/);
  await expect(page.getByRole("heading", { name: "Overview" })).toBeVisible();
  await page.getByRole("link", { name: "Cluster" }).click();
  await expect(page.getByRole("region", { name: "Cluster topology" }).locator(".resource")).toHaveCount(2);
  await expect(page.getByText("playwright-worker")).toBeVisible();
  const worker = page.getByRole("region", { name: "Cluster topology" }).locator(".resource", {
    hasText: "playwright-worker",
  });
  await expect(worker).toContainText(`up://localhost:${joiningRaftPort}`);
});

test("drains and removes a remote Cluster Node", async ({ page }) => {
  await page.goto("/cluster");
  const topology = page.getByRole("region", { name: "Cluster topology" });
  const member = topology.locator(".resource", { hasText: "playwright-worker" });
  await expect(member.getByRole("button", { name: "Replace failed" })).toBeVisible();

  await member.getByRole("button", { name: "Drain" }).click();
  await expect(member.getByText("Draining", { exact: true })).toBeVisible();
  await member.getByRole("button", { name: "Cancel drain" }).click();
  await expect(member.getByText("Draining", { exact: true })).toHaveCount(0);

  await member.getByRole("button", { name: "Drain" }).click();
  const remove = member.getByRole("button", { name: "Remove" });
  await expect(remove).toBeVisible({ timeout: 15_000 });
  page.once("dialog", (dialog) => dialog.accept());
  await remove.click();
  await expect(member).toHaveCount(0);
});

test("discovers and cleans up unused Secrets", async ({ page }) => {
  await page.goto("/");
  await page.getByRole("button", { name: "Add secret" }).click();
  const dialog = page.getByRole("dialog", { name: "Add secret" });
  await dialog.getByLabel("Name").fill("Unused cleanup Secret");
  await dialog.getByLabel("Value").fill("delete-me");
  await dialog.getByRole("button", { name: "Create secret" }).click();

  const secrets = page.getByRole("region", { name: "Secrets", exact: true });
  const unused = secrets.locator(".resource", { hasText: "Unused cleanup Secret" });
  await expect(unused).toContainText("Unused");
  page.once("dialog", (confirmation) => confirmation.accept());
  await secrets.getByRole("button", { name: /Delete unused/ }).click();
  await expect(unused).not.toBeVisible();
});
