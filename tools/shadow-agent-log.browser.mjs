// Offline browser regression for the Shadow Agent Log. No account or gateway is needed.
import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { resolve } from "node:path";
const { chromium } = createRequire(import.meta.url)("playwright");

const assets = resolve(import.meta.dirname, "../backend/app/shadow_portal_web");
const origin = "http://127.0.0.1:9002";
const at = time => `2027-01-02T18:${time}+00:00`;
const step = (tool, time, duration_ms = 900, status = "done") => ({ tool, status, started_at: at(time), duration_ms });
const claimed = [step("github_get_pr", "50:01"), step("github_claim_review", "50:04", 2100)];
const submitting = step("github_submit_review", "50:40", null, "running");
const hostile = "<img src=x onerror=alert(1)>";

const browser = await chromium.launch({ headless: true });
try {
  for (const [width, height] of [[1280, 800], [390, 844]]) {
    const page = await browser.newPage({ viewport: { width, height } });
    const errors = [];
    page.on("pageerror", error => errors.push(error.message));
    let online = true;
    let failing = false;
    const running = { request_id: 4, requester: "claude", profile: "ryan", skill: "review", pr_number: 512,
      status: "running", created_at: at("49:50"), started_at: at("50:01"), finished_at: null, last_step: submitting };
    const entries = [running,
      { request_id: 3, requester: "claude", profile: "chatgpt", skill: "merge", pr_number: 444, status: "blocked",
        created_at: at("40:00"), started_at: at("40:02"), finished_at: at("40:32"),
        last_step: step("github_merge_pr", "40:30", 400, "failed") },
      { request_id: 2, requester: "sam", profile: null, skill: "code-review", pr_number: 533, status: "completed",
        created_at: "2027-01-01T18:00:00+00:00", started_at: null, finished_at: "2027-01-01T18:01:05+00:00", last_step: null }];
    const details = {
      4: { ...running, request: hostile, result: null, steps: [...claimed, submitting] },
      3: { ...entries[1], request: "Merge it", steps: [entries[1].last_step], result: "Not finished: Main is red." },
      2: { ...entries[2], request: "Check edge cases", steps: [], result: "No defect found." },
    };
    await page.route("**/*", async route => {
      const url = new URL(route.request().url());
      if (url.protocol === "data:") return route.continue();
      assert.equal(url.origin, origin);
      if (url.pathname === "/shadow-requests") return route.fulfill({ path: resolve(assets, "index.html") });
      if (url.pathname.startsWith("/shadow-requests/assets/"))
        return route.fulfill({ path: resolve(assets, url.pathname.split("/").at(-1)) });
      if (url.pathname === "/local/session") return route.fulfill({ json: { csrf: "token" } });
      assert.equal(route.request().headers()["x-gateway-csrf"], "token");
      if (failing) return route.fulfill({ status: 502, json: { detail: "The log is unavailable." } });
      if (url.pathname === "/local/shadow-requests/result")
        return route.fulfill({ json: details[url.searchParams.get("request_id")] });
      assert.equal(url.pathname, "/local/shadow-requests");
      return route.fulfill({ json: { entries, gateway: { online, active_jobs: 1, capacity: 4, profiles: ["chatgpt", "ryan"] } } });
    });
    await page.goto(origin + "/shadow-requests");
    const row = id => page.locator(`[data-request="${id}"]`);
    await row(4).waitFor();
    assert.equal(await page.locator("h1").innerText(), "Shadow Agent Log");
    assert.match(await page.locator("#gateway").innerText(), /Online\. 1 of 4 running\. .*chatgpt, ryan/);
    assert.match(await row(4).innerText(), /ryan · Review PR #512[\s\S]*Asked by claude · Now: Submit the review[\s\S]*Running/);
    assert.match(await row(3).innerText(), /chatgpt · Merge PR #444[\s\S]*Took 30s · Stopped at: Merge the PR[\s\S]*Not finished/);
    assert.match(await row(2).innerText(), /Asked by sam · Took 1m 5s/);
    assert.equal(await page.locator("#log h2").count(), 2);

    // An open running job follows new steps, then shows its result.
    await row(4).locator(".entry").click();
    await row(4).locator(".steps li").nth(2).waitFor();
    assert.equal(await row(4).locator(".note").innerText(), hostile);
    assert.equal(await page.locator("#log img").count(), 0);
    if (process.env.SHOTS) await page.screenshot({ path: `${process.env.SHOTS}-${width}.png` });
    Object.assign(running, { status: "completed", finished_at: at("51:01"), last_step: { ...submitting, status: "done", duration_ms: 20000 } });
    details[4] = { ...running, request: hostile, steps: [...claimed, running.last_step], result: "Reviewed PR #512: approved." };
    await row(4).getByText("Reviewed PR #512: approved.").waitFor({ timeout: 8000 });
    assert.match(await row(4).innerText(), /Took 1m 0s/);
    assert.equal(await row(4).locator(".entry").getAttribute("aria-expanded"), "true");

    await page.selectOption("#filter", "blocked");
    assert.equal(await page.locator("article").count(), 1);
    await page.selectOption("#agent", "ryan");
    assert.match(await page.locator("#status").innerText(), /No entries match/);
    await page.selectOption("#filter", "");
    await page.selectOption("#job", "review");
    assert.equal(await page.locator("article").count(), 1);

    // A failed refresh keeps the entries and says so.
    online = false;
    await page.getByText("Offline.").waitFor({ timeout: 8000 });
    failing = true;
    await page.getByText("Not updated. The log is unavailable.").waitFor({ timeout: 8000 });
    assert.equal(await page.locator("article").count(), 1);
    assert.equal(await page.evaluate(() => document.documentElement.scrollWidth - innerWidth), 0);
    assert.deepEqual(errors, []);
    await page.close();
  }
} finally {
  await browser.close();
}
console.log("Shadow Agent Log: desktop and phone checks passed.");
