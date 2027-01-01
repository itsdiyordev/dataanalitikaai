import { expect, test } from "@playwright/test";

test.describe("Frontend foundation smoke flows", () => {
  test("redirects root to English dashboard with no console errors", async ({ page }) => {
    const consoleErrors: string[] = [];
    page.on("console", (msg) => {
      if (msg.type() === "error") consoleErrors.push(msg.text());
    });

    await page.goto("/");
    await expect(page).toHaveURL(/\/en\/dashboard$/);
    await expect(page.locator("html")).toHaveAttribute("lang", "en");
    await expect(page.getByRole("heading", { level: 1, name: "Workspace Overview" })).toBeVisible();
    expect(consoleErrors).toEqual([]);
  });

  test("renders Russian localization and switches language preserving route", async ({ page }) => {
    await page.goto("/en/datasets");
    await expect(page.getByRole("heading", { level: 1, name: "Datasets" })).toBeVisible();

    await page.getByTestId("language-switcher").click();
    await page.getByTestId("lang-option-ru").click();

    await expect(page).toHaveURL(/\/ru\/datasets$/);
    await expect(page.locator("html")).toHaveAttribute("lang", "ru");
    await expect(page.getByRole("heading", { level: 1, name: "Датасеты" })).toBeVisible();
  });

  test("navigates across foundation routes", async ({ page }) => {
    await page.goto("/en/dashboard");
    await page.getByRole("link", { name: /Analysis/ }).first().click();
    await expect(page).toHaveURL(/\/en\/analysis$/);
    await expect(page.getByRole("heading", { level: 1, name: "Analysis Workspace" })).toBeVisible();

    await page.getByRole("link", { name: /Settings/ }).first().click();
    await expect(page).toHaveURL(/\/en\/settings$/);
    await expect(page.getByRole("heading", { level: 1, name: "Settings" })).toBeVisible();
  });

  test("switches theme between light and dark and persists", async ({ page }) => {
    await page.goto("/en/settings");
    await page.getByTestId("settings-theme-dark").click();
    await expect(page.locator("html")).toHaveClass(/dark/);

    await page.reload();
    await expect(page.locator("html")).toHaveClass(/dark/);

    await page.getByTestId("settings-theme-light").click();
    await expect(page.locator("html")).not.toHaveClass(/dark/);
  });

  test("opens mobile navigation sheet on narrow viewport", async ({ page }) => {
    await page.setViewportSize({ width: 390, height: 844 });
    await page.goto("/en/dashboard");
    await page.getByTestId("mobile-menu-trigger").click();
    await expect(page.getByTestId("mobile-nav-sheet")).toBeVisible();
    await page.getByTestId("mobile-nav-sheet").getByRole("link", { name: /Datasets/ }).click();
    await expect(page).toHaveURL(/\/en\/datasets$/);
  });
});
