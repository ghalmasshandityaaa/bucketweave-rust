// Chromium for tests/browser.rs: one JSON command per line on stdin, one JSON answer per line on
// stdout. Needs the package playwright-core where NODE_PATH or a node_modules folder finds it.
const { createInterface } = require("node:readline");
const { chromium } = require("playwright-core");

(async () => {
  const browser = await chromium.launch();
  const page = await browser.newPage();
  for await (const line of createInterface({ input: process.stdin })) {
    const { goto, upload, until, evaluate } = JSON.parse(line);
    let answer;
    try {
      if (goto) await page.goto(goto);
      if (upload) {
        await page.setInputFiles("#file", upload);
        await page.click("button");
        await page.waitForFunction((text) => document.querySelector("#status").textContent.includes(text), until);
      }
      answer = { value: (evaluate ? await page.evaluate(evaluate) : null) ?? null };
    } catch (error) {
      answer = { error: String(error) };
    }
    console.log(JSON.stringify(answer));
  }
  await browser.close();
})();
