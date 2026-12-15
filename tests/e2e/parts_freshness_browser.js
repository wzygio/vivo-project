const { chromium } = require(process.env.PLAYWRIGHT_MODULE_PATH);
const path = require('node:path');
const assert = require('node:assert/strict');

(async () => {
  const browser = await chromium.launch({channel: 'chrome', headless: true});
  try {
    const page = await browser.newPage({viewport: {width: 1750, height: 940}});
    await page.addInitScript(() => { delete window.showSaveFilePicker; });
    const errors = [];
    page.on('pageerror', e => errors.push(e.message));
    await page.goto(process.env.VIVO_Z622_BROWSER_URL);
    const table = page.getByTestId('stDataFrame').last();
    const count = page.getByTestId('stMetricValue').first();
    async function download(name) {
      await table.hover();
      const pending = page.waitForEvent('download');
      await table.getByRole('button', {name: 'Download as CSV', exact: true}).click();
      const csv = await pending;
      await csv.saveAs(path.join(process.env.PARTS_TEST_DATA, name + '.csv'));
      assert.equal(await page.getByTestId('stException').count(), 0);
      assert.doesNotMatch(await page.locator('body').innerText(), /暂时无法|暂不可用|Traceback|admin=true|管理员/);
    }
    await table.waitFor({timeout: 100000});
    const total = await count.innerText();
    console.log('All rows', total);
    await download('all');
    await page.locator('.st-key-parts_filter_equipment_types').getByRole('combobox').click();
    await page.getByRole('option', {name: 'PVD', exact: true}).click();
    await page.keyboard.press('Escape');
    await page.waitForFunction(old => document.querySelector('[data-testid="stMetricValue"]')?.innerText !== old, total);
    await download('pvd');
    await page.reload();
    await table.waitFor({timeout: 60000});
    await download('reload');
    assert.deepEqual(errors, []);
  } finally {
    await browser.close();
  }
})().catch(error => { console.error(error); process.exitCode = 1; });
