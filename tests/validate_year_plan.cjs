/* Run against generated fixture reports with Playwright available on NODE_PATH. */
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { pathToFileURL } = require('node:url');
const { chromium } = require('playwright');

async function main() {
  const [reportDirectory, plotlyScript, artifactDirectory] = process.argv.slice(2);
  assert(reportDirectory && plotlyScript && artifactDirectory,
    'Usage: node tests/validate_year_plan.cjs REPORT_DIRECTORY PLOTLY_JS ARTIFACT_DIRECTORY');
  fs.mkdirSync(artifactDirectory, { recursive: true });
  const browser = await chromium.launch({ headless: true });
  const page = await browser.newPage({ viewport: { width: 1440, height: 1000 } });
  page.setDefaultTimeout(120000);
  const errors = [];
  page.on('pageerror', error => errors.push(error.message));
  // Use the Python installation's matching Plotly bundle, without a CDN dependency.
  await page.route('https://cdn.plot.ly/**', route => route.fulfill({ path: plotlyScript, contentType: 'application/javascript' }));
  let baseline;
  const checked = [];
  try {
    for (const filename of ['project_report_with_hours.html', 'project_report.html']) {
      await page.goto(pathToFileURL(path.join(reportDirectory, filename)).href, { waitUntil: 'domcontentloaded', timeout: 120000 });
      await page.waitForFunction(() => window.Plotly && document.querySelector('.period-nn.active .plotly-graph-div')?.data?.length);
      const selections = [
        ['1-week', null], ['2-weeks', null], ['Year (to-date)', null],
        ...Array.from({ length: 12 }, (_, i) => ['Month', `monthly-2026-${String(i + 1).padStart(2, '0')}`]),
      ];
      for (const [group, month] of selections) {
        await page.getByRole('button', { name: group, exact: true }).click();
        if (month) await page.locator(`#btn-month-${month}`).click();
        const chart = page.locator('.period-nn.active .plotly-graph-div');
        await chart.waitFor({ state: 'visible' });
        const actual = await chart.evaluate(el => el.data.map(t => ({ x: t.x, text: t.text, color: t.marker.color, width: t.width, customdata: t.customdata })));
        if (!baseline) baseline = actual;
        assert.deepEqual(actual, baseline, `${filename}: ${group} ${month || ''}`);
        const december = actual.find(t => t.customdata[0][0] === 'December 2026');
        assert.equal(december.color, '#E1011A');
        assert.match(december.customdata[0][1], /Expected in month/);
        assert.match(december.customdata[0][3], /Available \(remaining/);
        if (month === 'monthly-2026-11') {
          await chart.evaluate(el => window.Plotly.Fx.hover(el, [{ curveNumber: el.data.findIndex(t => t.customdata[0][0] === 'December 2026'), pointNumber: 0 }]));
          await page.waitForFunction(() => [...document.querySelectorAll('.period-nn.active .hoverlayer text')].some(el => /Expected in month/.test(el.textContent)));
          await page.screenshot({ path: path.join(artifactDirectory, filename.replace('.html', '-november.png')) });
        }
        checked.push(`${filename}: ${month || group}`);
      }
      const duplicates = await page.evaluate(() => {
        const ids = [...document.querySelectorAll('[id]')]
          .filter(el => el.namespaceURI === 'http://www.w3.org/1999/xhtml')
          .map(el => el.id);
        return ids.filter((id, index) => ids.indexOf(id) !== index);
      });
      assert.deepEqual(duplicates, []);
    }
    assert.deepEqual(errors, []);
    fs.writeFileSync(path.join(artifactDirectory, 'browser-validation.json'), JSON.stringify({ status: 'passed', selections: checked, browserErrors: errors }, null, 2));
    console.log(`Passed ${checked.length} browser selections, December hover checks and unique-ID checks; no page errors`);
  } finally {
    await browser.close();
  }
}
main().catch(error => { console.error(error); process.exitCode = 1; });
