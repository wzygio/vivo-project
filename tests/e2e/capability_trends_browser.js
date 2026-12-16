const { chromium } = require(process.env.PLAYWRIGHT_MODULE_PATH);
const path = require('node:path');
const fs = require('node:fs');

(async () => {
  const output = process.env.VIVO_BOARD_BROWSER_OUTPUT;
  const base = process.env.VIVO_BOARD_BROWSER_URL;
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
    const readChart = chart => chart.evaluate(node => ({
      bars: node.data.filter(trace => trace.type === 'bar').map(trace => ({
        name: trace.name, x: trace.x, y: trace.y, color: trace.marker.color,
        position: trace.textposition, anchor: trace.insidetextanchor,
      })),
      lines: node.data.filter(trace => trace.type === 'scatter').map(trace => ({
        x: trace.x, y: trace.y, yaxis: trace.yaxis, totals: trace.customdata,
      })),
      categoryarray: node.layout.xaxis.categoryarray,
      mode: node.layout.barmode,
    }));
    const checkStack = plot => {
      if (plot.mode !== 'stack' || plot.bars.map(bar => bar.name).join() !== '达标数,不达数') throw Error('Wrong count series');
      if (new Set(plot.bars.map(trace => trace.color)).size !== 2) throw Error('Count colors not distinct');
      if (!plot.bars.every(bar => bar.position === 'inside' && bar.anchor === 'middle')) throw Error('Segment labels not centered');
      if (!plot.bars.every(bar => bar.x.join() === plot.categoryarray.join())) throw Error('Misaligned bars');
      const totals = plot.bars[0].y.map((count, i) => count + plot.bars[1].y[i]);
      if (totals.join() !== plot.lines.flatMap(line => line.totals).join()) throw Error('Stack does not match project totals');
      if (!plot.lines.every(trace => trace.yaxis === 'y2')) throw Error('Rate axis not independent');
      if (!plot.lines.every(line => new Set(line.x.map(period => period[0])).size === 1)) throw Error('Connected monthly and weekly rates');
      return totals;
    };
    const plot = await readChart(plots.first());
    if (checkStack(plot).join() !== '100,10,10,20,10,8,10,0,0') throw Error('Wrong monthly/weekly totals');
    if (plot.lines.length !== 2 || plot.bars[0].y[0] !== 90 || plot.bars[1].y[0] !== 10) throw Error('Wrong summary counts');
    if (plot.lines[1].y.slice(-2).some(rate => rate !== 1)) throw Error('Zero denominator is not 100%');
    if (JSON.stringify(plot.categoryarray) !== JSON.stringify(['M7','M8','M9','M10','M11','W44','W45','W46','W47'])) throw Error('Expected all five months and four weeks without the year');
    const label = (chart, value) => chart.locator('.bartext').getByText(value, { exact: true }).first().waitFor();
    await label(plots.first(), '90');
    await label(plots.first(), '10');
    await plots.first().locator('.textpoint').getByText('90.00%', { exact: true }).first().waitFor();
    await plots.first().locator('.annotation-text').getByText('0', { exact: true }).first().waitFor();
    await clean();
    await plots.first().scrollIntoViewIfNeeded();
    await plots.first().screenshot({ path: path.join(output, 'ordinary-chart.png') });
    const firstBar = await plots.first().locator('.barlayer .point path').first().boundingBox();
    await page.mouse.move(firstBar.x + firstBar.width / 2, firstBar.y + firstBar.height / 2);
    const tooltip = plots.first().locator('.hoverlayer');
    await tooltip.getByText(/达标率：90.00%/).first().waitFor();
    const tooltipText = (await tooltip.textContent()).replace(/\s/g, '');
    for (const item of ['达标数：90', '不达数：10', '总项目数：100', '达标率：90.00%']) {
      if (!tooltipText.includes(item)) throw Error('Missing tooltip item ' + item + ' in ' + tooltipText);
    }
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
    await label(activeProductPlot, '36');
    await label(activeProductPlot, '4');
    checkStack(await readChart(activeProductPlot));
    await productPanel.getByRole('tab', { name: /M678/ }).click();
    activeProductPlot = productPanel.getByRole('tabpanel').locator('.js-plotly-plot');
    await label(activeProductPlot, '54');
    await label(activeProductPlot, '6');
    checkStack(await readChart(activeProductPlot));
    await activeProductPlot.locator('.textpoint').getByText('90.00%', { exact: true }).first().waitFor();
    const countAxis = await activeProductPlot.evaluate(node => ({
      range: node._fullLayout.yaxis.range, step: node._fullLayout.yaxis.dtick,
    }));
    if (countAxis.range[0] !== 0 || countAxis.range[1] !== 90 || countAxis.step !== 10) throw Error('Expected clearance under the descending monthly line for 60 projects');
    await productPanel.getByRole('tab', { name: /Z571/ }).click();
    await activeProductPlot.locator('.textpoint').getByText('85.37%', { exact: true }).waitFor();
    const productPeriods = await activeProductPlot.evaluate(node => node.layout.xaxis.categoryarray);
    if (productPeriods.length !== 7 || productPeriods[0] !== 'M5') throw Error('Wrong Z571 start month');
    checkStack(await readChart(activeProductPlot));
    const gap = await activeProductPlot.evaluate(node => {
      const centerX = box => box.x + box.width / 2;
      const centerY = box => box.y + box.height / 2;
      const traces = node.querySelectorAll('.barlayer .trace.bars');
      const counts = ['70', '12'].map((count, i) => {
        const segment = [...traces[i].querySelectorAll('.point')].find(item => item.textContent.trim() === count);
        const box = segment.querySelector('path').getBoundingClientRect();
        const text = segment.querySelector('.bartext').getBoundingClientRect();
        if (Math.abs(centerX(box) - centerX(text)) > 2 || Math.abs(centerY(box) - centerY(text)) > 2.5) {
          throw Error('Count label off center for ' + count);
        }
        return box;
      });
      if (Math.abs(counts[0].top - counts[1].bottom) > 1 || Math.abs(centerX(counts[0]) - centerX(counts[1])) > 1) {
        throw Error('Count segments are not stacked');
      }
      const marker = [...node.querySelectorAll('.scatterlayer .points .point')]
        .map(point => point.getBoundingClientRect()).find(point => Math.abs(centerX(point) - centerX(counts[1])) < 2);
      return counts[1].top - marker.bottom;
    });
    if (gap < 10) throw Error('Z571 bar overlaps rate marker');
    console.log('Z571 marker clearance in pixels', gap);
    await activeProductPlot.screenshot({ path: path.join(output, 'z571-stacked.png') });
    await productPanel.getByRole('tab', { name: /Z622/ }).click();
    await label(activeProductPlot, '409');
    checkStack(await readChart(activeProductPlot));
    const labelGap = await activeProductPlot.evaluate(node => {
      // W46 contains just 2 passes and 1 failure next to a 410-item month.
      const [passed, failed] = [...node.querySelectorAll('.barlayer .trace.bars')].map(trace => {
        const text = [...trace.querySelectorAll('.bartext')].filter(el => el.textContent.trim()).at(-1);
        const digits = text.textContent.trim();
        const offset = text.textContent.indexOf(digits);
        const range = new Range();
        range.setStart(text.firstChild, offset);
        range.setEnd(text.firstChild, offset + digits.length);
        return { digits, bounds: range.getBoundingClientRect() };
      });
      if (passed.digits !== '2' || failed.digits !== '1') throw Error('Missing count on short stack');
      return failed.bounds.left - passed.bounds.right;
    });
    if (labelGap < 2) throw Error('Short stack labels overlap');
    console.log('Short stack label gap in pixels', labelGap);
    await activeProductPlot.screenshot({ path: path.join(output, 'small-segments.png') });
    await productPanel.getByRole('tab', { name: /Z571/ }).click();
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
    checkStack(await readChart(plots.nth(1)));
    const cpmProducts = filterPanel('cpm').getByTestId('stExpander').filter({ hasText: '各产品趋势图' });
    await cpmProducts.locator('summary').click();
    await waitPlots(3);
    const cpmProduct = cpmProducts.getByRole('tabpanel').locator('.js-plotly-plot');
    await label(cpmProduct, '36');
    checkStack(await readChart(cpmProduct));
    await cpmProducts.locator('summary').click();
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
      await page.waitForFunction(selector => {
        const node = document.querySelector(selector);
        return Math.abs(node.offsetWidth - node._fullLayout.width) < 2;
      }, chartSelector);
      const geometry = await plots.first().evaluate(node => {
        const labels = [...node.querySelectorAll('.textpoint text')].map(text => text.getBoundingClientRect());
        const container = node.closest('[data-testid="stElementContainer"]');
        return {
          width: node.offsetWidth, scrollWidth: container.scrollWidth, viewport: container.clientWidth,
          gap: Math.min(...labels.slice(1).map((box, i) => box.left - labels[i].right)),
        };
      });
      console.log('Labels at', width, geometry);
      if (!Number.isFinite(geometry.gap) || geometry.gap < 3) throw Error('Rate labels overlap at width ' + width);
      if (width === 375) {
        const container = page.locator('.st-key-cpk_monitor_pass_rate_chart').first();
        await container.screenshot({ path: path.join(output, 'mobile-chart.png') });
        await container.hover();
        await page.mouse.wheel(geometry.scrollWidth, 0);
        await page.waitForFunction(() => {
          const root = document.querySelector('.st-key-cpk_monitor_pass_rate_chart');
          return root.scrollLeft > 0 && root.scrollLeft + root.clientWidth >= root.scrollWidth - 2;
        });
        await container.screenshot({ path: path.join(output, 'mobile-weeks.png') });
      }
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
      'actual history page', 'query gate', 'CPM available in ordinary mode', 'collapsed filters', 'stacked pass/fail counts and rate lines',
      'CPK and CPM summary and product stacks', 'centered labels and Z571 line clearance',
      'only monthly and weekly series', 'lines split at period boundaries', 'zero count 100%', 'all monitored months/four weeks',
      'fragment isolation and retained sibling result', 'failure safe UI', 'empty data', '1440/768/375 layouts',
      'stacked counts and total in unified hover', 'thin segments', 'horizontal access to last week on narrow screens',
      'weekly and monthly project tabs and period methods', 'wheel over chart scrolls page without zooming',
      'visible count and rate labels on summary and product charts', 'nested product expander with client-side tabs',
    ] }, null, 2));
    console.log('Capability trend browser E2E passed');
  } finally {
    await browser.close();
  }
})().catch(error => { console.error(error); process.exitCode = 1; });
