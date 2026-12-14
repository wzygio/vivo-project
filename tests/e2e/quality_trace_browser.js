// Use run_quality_trace_browser.py. The Python runner owns all service lifetimes.
const { chromium } = require(process.env.PLAYWRIGHT_MODULE_PATH);
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const output = process.env.TRACE_E2E_OUTPUT;
const published = process.env.TRACE_E2E_CASE === 'published';
const counters = () => {
  const events = fs.readFileSync(process.env.TRACE_E2E_COUNTERS, 'ascii').split(/\r?\n/);
  return Object.fromEntries(['page', 'preview', 'request'].map(k => [k, events.filter(e => e === k).length]));
};

(async () => {
  const browser = await chromium.launch({ headless: true, channel: 'chrome' });
  const errors = [];
  const steps = {};
  try {
    const page = await browser.newPage({ viewport: { width: 1440, height: 1000 }, acceptDownloads: true });
    page.on('pageerror', error => errors.push(error.name));
    page.setDefaultTimeout(published ? 120000 : 18000);
    const button = name => page.getByRole('button', { name, exact: true });
    const text = value => page.getByText(value, { exact: true });
    const set = async (selector, value) => {
      const input = page.locator(selector);
      await input.fill(value);
      await input.press('Tab');
    };
    const check = async label => {
      assert.equal(await page.getByTestId('stException').count(), 0);
      const body = await page.locator('body').innerText();
      assert(!/MUST_NOT_LEAK|synthetic source detail|管理员|admin=true|VIVO_TRACE_/i.test(body));
      assert(!body.includes(process.env.VIVO_TRACE_API_KEY));
      assert.deepEqual(errors, []);
      steps[label] = counters();
      console.log(label, steps[label]);
    };
    const waitResult = async () => {
      await text('Z517 · 追溯结果').waitFor();
      await button('下载本次查询 JSON').first().waitFor();
    };
    const download = async () => {
      const event = page.waitForEvent('download');
      await button('下载本次查询 JSON').first().click();
      const result = await event;
      const raw = fs.readFileSync(await result.path(), 'utf8');
      assert(!raw.includes('MUST_NOT_LEAK') && !raw.includes(process.env.VIVO_TRACE_API_KEY));
      return JSON.parse(raw);
    };
    const root = process.env.VIVO_Z622_BROWSER_URL;
    await page.goto(published ? root + '/不良追溯分析' : root);
    await page.getByRole('heading', { name: '不良追溯分析', exact: true }).waitFor();
    const submit = button('查询');
    await submit.waitFor();
    assert(await submit.isDisabled());
    await check('initial');
    assert.equal(counters().request, 0);
    const product = page.locator('.st-key-quality_trace_product').getByRole('combobox');
    await product.click();
    await page.getByRole('option', { name: /^Z517/ }).click();
    if (!published) await set('.st-key-quality_trace_lots textarea', '001，001');
    await set('.st-key-quality_trace_sheets textarea', process.env.TRACE_E2E_SHEET);
    await text(published ? '待查询 1 个 ID，已合并 0 个重复项。' : '待查询 2 个 ID，已合并 1 个重复项。').waitFor();
    await check('preview');
    assert.equal(counters().request, 0);
    await submit.click();
    await waitResult();
    const result = await download();
    assert(result.matches.length > 0 && result.meta.product === 'Z517');
    assert(result.matches.some(m => m.matched_inputs.some(i => i.id === process.env.TRACE_E2E_SHEET)));
    if (published) assert(result.matches.some(m => m.factor === 'SPC-CPK'));
    await check('manual');
    if (!published) {
      assert.equal(result.matches.length, 2);
      await page.screenshot({ path: path.join(output, 'manual.png'), fullPage: true });
      await set('input[placeholder^="输入 ID、站点"]', 'nothing');
      await text('当前筛选未找到匹配明细。').waitFor();
      await text('各因子覆盖情况').click();
      await check('local');
      assert.equal(counters().request, 1);
      assert.equal(counters().page, steps.initial.page);
      assert(counters().preview > steps.manual.preview);
      await set('.st-key-quality_trace_sheets textarea', 'EMPTY');
      await button('下载本次查询 JSON').waitFor({ state: 'detached' });
      await submit.click();
      await text('可查范围内未命中。').waitFor();
      await check('empty');
      await set('.st-key-quality_trace_sheets textarea', 'PARTIAL');
      await button('下载本次查询 JSON').waitFor({ state: 'detached' });
      await submit.click();
      await page.getByText(/部分来源不可用/).waitFor();
      assert.equal((await download()).meta.complete, false);
      await check('partial');
      await set('.st-key-quality_trace_sheets textarea', 'ERROR');
      await button('下载本次查询 JSON').waitFor({ state: 'detached' });
      await submit.click();
      await page.getByText(/所选来源暂时无法提供结果/).waitFor();
      assert.equal(await button('下载本次查询 JSON').count(), 0);
      await check('failure');
      await text('上传文件').click();
      const file = page.locator('input[type="file"]');
      const csv = buffer => file.setInputFiles({ name: 'ids.csv', mimeType: 'text/csv', buffer: Buffer.from(buffer) });
      await csv('product,lot_id,sheet_id\nUNKNOWN,001,00000000002');
      await page.getByText(/有 1 行输入需要修正/).waitFor();
      assert(await submit.isDisabled());
      await csv('product,lot_id,sheet_id,unrelated\nZ517,001,00000000002,hidden');
      await text('待查询 2 个 ID，已合并 0 个重复项。').waitFor();
      assert.equal(counters().request, 4);
      await submit.click();
      await waitResult();
      const fromCsv = await download();
      assert.deepEqual(fromCsv.matches, result.matches);
      assert(!JSON.stringify(fromCsv).includes('hidden'));
      await check('csv');
      await file.setInputFiles({
        name: 'batch.xlsx', mimeType: 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
        buffer: Buffer.from(process.env.TRACE_E2E_XLSX, 'base64'),
      });
      await button('下载本次查询 JSON').waitFor({ state: 'detached' });
      await text('待查询 2 个 ID，已合并 0 个重复项。').waitFor();
      await page.screenshot({ path: path.join(output, 'xlsx.png'), fullPage: true });
      assert.equal(counters().request, 5);
      await submit.click();
      await waitResult();
      assert.deepEqual((await download()).matches, result.matches);
      await check('xlsx');
      await submit.click();
      for (let i = 0; i < 100 && counters().request < 7; ++i) await page.waitForTimeout(50);
      assert.equal(counters().request, 7);
      await waitResult();
      await check('repeat');
      await page.setViewportSize({ width: 390, height: 844 });
      await page.getByTestId('stMain').hover({ position: { x: 10, y: 150 } });
      const scrollY = () => page.getByTestId('stMain').evaluate(el => el.scrollTop);
      await page.mouse.wheel(0, -9000);
      await page.waitForFunction(() => document.querySelector('[data-testid="stMain"]').scrollTop === 0);
      await page.mouse.wheel(0, 650);
      await page.waitForFunction(() => document.querySelector('[data-testid="stMain"]').scrollTop > 0);
      assert((await scrollY()) > 0);
      await page.screenshot({ path: path.join(output, 'narrow.png') });
      await check('narrow');
      assert.equal(counters().page, steps.initial.page);
      await page.setViewportSize({ width: 1440, height: 1000 });
      await csv('custom\n00000000002');
      await page.getByText('请选择 Lot 或 Sheet 所在的列。').waitFor();
      const select = async (label, name) => {
        const control = page.getByRole('combobox', { name: label, exact: true });
        await control.click();
        await page.getByRole('option', { name }).click();
      };
      await select('Sheet 列', 'custom');
      await text('没有产品列时，请指定该文件对应的产品。').waitFor();
      await select('文件对应产品', /^Z517/);
      await text('待查询 1 个 ID，已合并 0 个重复项。').waitFor();
      await submit.click();
      await waitResult();
      assert.equal((await download()).summary.input_count, 1);
      await check('single_column');
      await csv('product,sheet_id\nM678,00000000002\nZ517,00000000002');
      await button('下载本次查询 JSON').waitFor({ state: 'detached' });
      await text('待查询 2 个 ID，已合并 0 个重复项。').waitFor();
      await submit.click();
      await waitResult();
      await text('M678 · 追溯结果').waitFor();
      assert.equal(await button('下载本次查询 JSON').count(), 2);
      await check('multi_product');
      await page.reload();
      await submit.waitFor();
      assert(await submit.isDisabled());
      assert.equal(await button('下载本次查询 JSON').count(), 0);
      await check('reload');
      assert(counters().page > steps.initial.page);
      assert.equal(counters().request, 10);
    }
    fs.writeFileSync(path.join(output, 'checks.json'), JSON.stringify(steps, null, 2));
  } finally {
    await browser.close();
  }
})().catch(error => { console.error(error); process.exitCode = 1; });
