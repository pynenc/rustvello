// Record the rate limits page: a burst, the bar filling up, the line draining.
//
//   cargo test -p rustvello-monitoring --test monitoring_rate_limits \
//     rate_limit_clip_fixture -- --ignored --nocapture
//   PLAYWRIGHT_MODULE=/tmp/rustvello-browser/node_modules/playwright \
//     node scripts/monitoring_rate_limits_clip.cjs http://127.0.0.1:PORT OUT_DIR
//
// Start it within 15 seconds of the fixture. Needs ffmpeg. Writes
// rate-limits.webp and rate-limits.gif, at five times the speed.
const assert = require("node:assert/strict");
const { execFileSync } = require("node:child_process");
const fs = require("node:fs");
const os = require("node:os");
const path = require("node:path");
const { chromium } = require(process.env.PLAYWRIGHT_MODULE || "playwright");

const FRAMES = 80;
const FRAME_MS = 1000;

(async () => {
  const [base, out] = process.argv.slice(2);
  assert(base && out, "Pass the fixture base URL and an output directory");
  const frames = fs.mkdtempSync(path.join(os.tmpdir(), "rate-limits-clip-"));
  const browser = await chromium.launch({
    channel: process.env.PLAYWRIGHT_CHANNEL,
  });
  try {
    const page = await browser.newPage({
      viewport: { width: 1280, height: 620 },
    });
    // Without the menu, and only as high as the two limits need
    await page.addInitScript(() =>
      localStorage.setItem("rustvello-menu", "small"),
    );
    const clip = { x: 52, y: 0, width: 1228, height: 340 };
    await page.goto(`${base}/rate-limits`);
    let sawLine = false;
    for (let index = 0; index < FRAMES; index += 1) {
      const started = Date.now();
      await page
        .getByRole("button", { name: "Refresh" })
        .click({ noWaitAfter: true });
      await page.waitForLoadState("networkidle");
      sawLine ||= (await page.locator(".rate-state-holds").count()) > 0;
      const name = `${String(index).padStart(3, "0")}.png`;
      await page.screenshot({ path: path.join(frames, name), clip });
      await page.waitForTimeout(Math.max(0, FRAME_MS - (Date.now() - started)));
    }
    assert(sawLine, "no limit held work back during the recording");
    fs.mkdirSync(out, { recursive: true });
    const input = [
      "-y",
      "-framerate",
      "5",
      "-i",
      path.join(frames, "%03d.png"),
    ];
    const encode = (name, options) =>
      execFileSync("ffmpeg", [...input, ...options, path.join(out, name)], {
        stdio: ["ignore", "ignore", "inherit"],
      });
    encode("rate-limits.webp", ["-loop", "0", "-quality", "70"]);
    encode("rate-limits.gif", [
      "-vf",
      "scale=960:-1,split[a][b];[a]palettegen=max_colors=64[p];[b][p]paletteuse",
    ]);
  } finally {
    await browser.close();
    fs.rmSync(frames, { recursive: true, force: true });
  }
})();
