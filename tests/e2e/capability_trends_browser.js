const { chromium } = require(process.env.PLAYWRIGHT_MODULE_PATH);
const path = require('node:path');
const fs = require('node:fs');

(async () => {
  const output = process.env.VIVO_CAPABILITY_BROWSER_OUTPUT;
  const base = process.env.VIVO_CAPABILITY_BROWSER_URL;
  const browser = await chromium.launch({ headless: true, channel: 'chrome' });
  const errors = [];
  try {
    const page = await browser.newPage({ viewport: { width: 1440, height: 1080 } });
    page.on('pageerror', error => errors.push(error.message));
    const text = value => page.getByText(value, { exact: true }).waitFor();
    const query = metric => page.locator(`.st-key-${metric}_monitor_query_submit button`);
    const chartSelector = '.js-plotly-plot:not(details:not([open]) *, [role="tabpanel"][hidden] *)';
    const plots = page.locator(`${chartSelector}:visible`);
    const filterPanel = metric =>
      page.getByTestId('stExpander').filter({ hasText: `${metric.toUpperCase()} 筛选条件` });
    const open = async metric => {
      const panel = filterPanel(metric);
      await panel.waitFor();
      if (!await panel.locator('details').first().evaluate(node => node.open)) await panel.locator('summary').first().click();
    };
    const waitPlots = (count) => page.waitForFunction(({ selector, count }) =>
      [...document.querySelectorAll(selector)].filter(node => node.getClientRects().length).length === count,
    { selector: chartSelector, count }).catch(async error => {
      console.error('Chart count:', await plots.count(), 'Page errors:', await page.getByTestId('stException').allTextContents());
      throw error;
    });
    const clean = async () => {
      const body = await page.locator('body').innerText();
      if (/PRIVATE_SOURCE_PATH|PRIVATE_DETAIL|最新项目明细|admin=true|Traceback/.test(body)) throw Error('Private details leaked');
      if (await page.getByTestId('stException').count()) throw Error('Streamlit exception');
    };
    await page.goto(base);
    await text('📊 CPK达标率趋势图');
    if (!await query('cpm').count()) throw Error('CPM unavailable in ordinary mode');
    if (await plots.count()) throw Error('Chart created before query');
    if (await page.locator('[data-testid="stExpander"] details[open]').count()) throw Error('Filters not collapsed');
    await open('cpk');
    await query('cpk').click();
    await waitPlots(1);
    const productPanel = filterPanel('cpk').getByTestId('stExpander').filter({ hasText: '各产品趋势图' });
    if (await productPanel.locator('details').evaluate(node => node.open)) throw Error('Product expander initially open');
    await text('CPK calls: 1');
    await text('Page runs: 1');
    if (await page.locator('.st-key-cpk_monitor_factories').count()) throw Error('Obsolete factory filter');
    const plot = await plots.first().evaluate(node => ({
      bars: node.data.filter(trace => trace.type === 'bar').map(trace => ({ x: trace.x, y: trace.y, color: trace.marker.color })),
      lines: node.data.filter(trace => trace.type === 'scatter').map(trace => ({ x: trace.x, y: trace.y, yaxis: trace.yaxis })),
      categoryarray: node.layout.xaxis.categoryarray,
    }));
    if (plot.bars.length !== 2 || plot.lines.length !== 2) throw Error('Wrong combo chart series');
    if (new Set(plot.bars.map(trace => trace.color)).size !== 2) throw Error('Period colors not distinct');
    if (!plot.lines.every(trace => trace.yaxis === 'y2')) throw Error('Rate axis not independent');
    if (plot.lines[1].y.slice(-2).some(rate => rate !== 1)) throw Error('Zero denominator is not 100%');
    if (JSON.stringify(plot.categoryarray) !== JSON.stringify(['M7','M8','M9','M10','M11','W44','W45','W46','W47'])) throw Error('Expected all five months and four weeks without the year');
    await plots.first().locator('.bartext').getByText('100', { exact: true }).waitFor();
    await plots.first().locator('.textpoint').getByText('90.00%', { exact: true }).first().waitFor();
    await plots.first().locator('.annotation-text').getByText('0', { exact: true }).first().waitFor();
    await clean();
    await plots.first().scrollIntoViewIfNeeded();
    await plots.first().screenshot({ path: path.join(output, 'ordinary-chart.png') });
    const chartBox = await plots.first().boundingBox();
    const beforeScroll = await page.evaluate(() => ({
      main: document.querySelector('[data-testid="stMain"]').scrollTop,
      document: document.scrollingElement.scrollTop,
    }));
    const beforeRange = await plots.first().evaluate(node => JSON.stringify(node._fullLayout.xaxis.range));
    await page.mouse.move(chartBox.x + chartBox.width / 2, chartBox.y + chartBox.height / 2);
    await page.mouse.wheel(0, -250);
    await page.waitForTimeout(300);
    const afterScroll = await page.evaluate(() => ({
      main: document.querySelector('[data-testid="stMain"]').scrollTop,
      document: document.scrollingElement.scrollTop,
    }));
    if (JSON.stringify(beforeScroll) === JSON.stringify(afterScroll)) throw Error('Wheel over chart did not scroll the page');
    if (beforeRange !== await plots.first().evaluate(node => JSON.stringify(node._fullLayout.xaxis.range))) throw Error('Wheel zoom changed chart coordinates');
    await productPanel.locator('summary').click();
    await waitPlots(2);
    let activeProductPlot = productPanel.getByRole('tabpanel').locator('.js-plotly-plot');
    await activeProductPlot.locator('.bartext').getByText('40', { exact: true }).waitFor();
    await productPanel.getByRole('tab', { name: /M678/ }).click();
    activeProductPlot = productPanel.getByRole('tabpanel').locator('.js-plotly-plot');
    await activeProductPlot.locator('.bartext').getByText('60', { exact: true }).waitFor();
    await activeProductPlot.locator('.textpoint').getByText('90.00%', { exact: true }).first().waitFor();
    const countAxis = await activeProductPlot.evaluate(node => ({
      range: node._fullLayout.yaxis.range, step: node._fullLayout.yaxis.dtick,
    }));
    if (countAxis.range[0] !== 0 || countAxis.range[1] !== 90 || countAxis.step !== 10) throw Error('Expected clearance under the descending monthly line for 60 projects');
    await productPanel.getByRole('tab', { name: /Z571/ }).click();
    await activeProductPlot.locator('.textpoint').getByText('85.37%', { exact: true }).waitFor();
    const productPeriods = await activeProductPlot.evaluate(node => node.layout.xaxis.categoryarray);
    if (productPeriods.length !== 7 || productPeriods[0] !== 'M5') throw Error('Wrong Z571 start month');
    const gaps = await activeProductPlot.evaluate(node => {
      const markers = [...node.querySelectorAll('.scatterlayer .points .point')];
      return [...node.querySelectorAll('.barlayer .point')].filter(bar => bar.textContent === '82').map(bar => {
        const box = bar.querySelector('path').getBoundingClientRect();
        const marker = markers.map(point => point.getBoundingClientRect())
          .find(point => Math.abs(point.x + point.width / 2 - box.x - box.width / 2) < 2);
        return box.top - marker.bottom;
      });
    });
    if (gaps.length !== 1 || gaps.some(gap => gap < 10)) throw Error('Z571 bar overlaps rate marker');
    console.log('Z571 marker clearance in pixels', gaps);
    await text('CPK calls: 1');
    await text('Page runs: 1');
    const details = filterPanel('cpk').getByTestId('stExpander').filter({ hasText: '监控参数与统计口径' });
    await details.locator('summary').click();
    for (const name of ['月度参数', '周度参数', '各期统计口径']) {
      await details.getByRole('tab', { name }).click();
      await details.getByRole('tabpanel').getByTestId('stDataFrame').waitFor();
    }
    await text('CPK calls: 1');
    await clean();
    await productPanel.screenshot({ path: path.join(output, 'product-tabs.png') });
    await page.screenshot({ path: path.join(output, 'ordinary.png'), fullPage: true });
    await page.goto(`${base}/?admin=true`);
    await open('cpk');
    await open('cpm');
    await query('cpk').click();
    await waitPlots(1);
    await query('cpm').click();
    await waitPlots(2);
    await text('CPK calls: 1');
    await text('CPM calls: 1');
    await text('Page runs: 1');
    await query('cpk').click();
    await text('CPK calls: 2');
    await text('CPM calls: 1');
    await text('Page runs: 1');
    for (const width of [1440, 768, 375]) {
      await page.setViewportSize({ width, height: 1000 });
      await plots.first().scrollIntoViewIfNeeded();
      const overflow = await page.evaluate(() => document.documentElement.scrollWidth > document.documentElement.clientWidth + 2);
      if (overflow) throw Error(`Page overflow at ${width}`);
      await page.screenshot({ path: path.join(output, `admin-${width}.png`), fullPage: true });
    }
    await page.setViewportSize({ width: 1440, height: 1080 });
    await page.goto(base);
    await open('cpk');
    const scenario = page.getByRole('combobox', { name: 'Fixture scenario', exact: true });
    await scenario.click();
    await page.getByRole('option', { name: 'failure', exact: true }).click();
    await query('cpk').click();
    await text('CPK 数据读取失败，请稍后重试。');
    await waitPlots(0);
    await clean();
    await scenario.click();
    await page.getByRole('option', { name: 'empty', exact: true }).click();
    await query('cpk').click();
    await waitPlots(1);
    await clean();
    await page.getByRole('button', { name: 'Fixture full page reload', exact: true }).click();
    await text('Page runs: 4');
    if (errors.length) throw Error(errors.join('\n'));
    fs.writeFileSync(path.join(output, 'browser-result.json'), JSON.stringify({ passed: true, plot, checks: [
      'actual history page', 'query gate', 'CPM available in ordinary mode', 'collapsed filters', 'bar counts and rate line',
      'only monthly and weekly series', 'lines split at period boundaries', 'zero count 100%', 'all monitored months/four weeks',
      'fragment isolation and retained sibling result', 'failure safe UI', 'empty data', '1440/768/375 layouts',
      'weekly and monthly project tabs and period methods', 'wheel over chart scrolls page without zooming',
      'visible count and rate labels on summary and product charts', 'nested product expander with client-side tabs',
    ] }, null, 2));
    console.log('Capability trend browser E2E passed');
  } finally {
    await browser.close();
  }
})().catch(error => { console.error(error); process.exitCode = 1; });
