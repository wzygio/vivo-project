async page => {
  // Exercise Streamlit's native download fallback without an OS save dialog.
  await page.addInitScript(() => { delete window.showSaveFilePicker; });
  const errors = [];
  page.on('pageerror', error => errors.push(error.message));
  await page.setViewportSize({ width: 1365, height: 1000 });
  await page.goto('http://localhost:8521');
  const manual = page.locator('.st-key-iqc_lifetime_manual_results');
  const table = manual.getByTestId('stDataFrame');
  await page.getByText('请点击“查询”查看寿命测试数据。', { exact: true }).waitFor({ timeout: 90000 });
  if (await table.count() || await page.locator('.js-plotly-plot').count()) throw new Error('Results shown before query');
  await page.getByRole('button', { name: '查询', exact: true }).click();
  await table.waitFor({ timeout: 90000 });
  await page.waitForFunction(() => document.querySelectorAll('.js-plotly-plot').length === 9);
  if (await page.getByRole('combobox').count() !== 3) throw new Error('Expected product, status and batch filters');
  if (await page.getByRole('button', { name: /刷新数据|刷新缓存/ }).count()) throw new Error('Normal view exposes maintenance controls');
  const expanders = manual.getByTestId('stExpander');
  if (await expanders.count() !== 4) throw new Error('Expected one product/batch expander and three metric children');
  const jncd = expanders.nth(3);
  if (await jncd.locator('.js-plotly-plot').count() !== 1 ||
      JSON.stringify(await jncd.getByTestId('stText').allTextContents()) !== JSON.stringify(['W'])) throw new Error('JNCD must show only W');
  const expander = expanders.nth(1);
  const boxes = await expander.locator('.js-plotly-plot').evaluateAll(elements => elements.map(el => {
    const r = el.getBoundingClientRect(); return { x: r.x, y: r.y };
  }));
  if (boxes.length !== 4 || boxes.some((box, i) =>
      Math.abs(box.y - boxes[Math.floor(i / 2) * 2].y) > 2 ||
      (i % 2 === 1 && box.x <= boxes[i - 1].x) ||
      (i >= 2 && box.y <= boxes[i - 2].y))) throw new Error('Decay charts are not in a two-by-two grid');
  const legendOverlap = await expander.locator('.js-plotly-plot').evaluateAll(elements => elements.some(el => {
    const legend = el.querySelector('.legend').getBoundingClientRect();
    const plot = el.querySelector('.nsewdrag').getBoundingClientRect();
    return legend.bottom > plot.top + 1;
  }));
  if (legendOverlap) throw new Error('Legend overlaps measurement curves');
  await expander.locator('summary').click();
  await expander.locator('details:not([open])').waitFor({ state: 'attached' });
  await expander.locator('summary').click();
  if (await page.getByRole('spinbutton').count()) throw new Error('Manual pagination remains');
  const charts = await page.locator('.js-plotly-plot').evaluateAll(elements => elements.map(el => ({
    traces: el.data.filter(t => t.mode !== 'markers').map(t => ({ name: t.name, x: t.x, y: t.y, hover: t.hovertemplate,
      predicted: t.showlegend === false, color: t.line.color, dash: t.line.dash,
      group: t.legendgroup, labels: t.customdata })),
    xaxis: el.layout.xaxis.title.text, yaxis: el.layout.yaxis.title.text,
    dtick: el.layout.xaxis.dtick, tickformat: el.layout.xaxis.tickformat,
  })));
  for (const chart of charts) {
    const observed = chart.traces.filter(trace => !trace.predicted);
    const predicted = chart.traces.filter(trace => trace.predicted);
    if (observed.length !== 5 || predicted.length !== 5 || chart.xaxis !== '测试时间' || !['效率衰减', '亮度衰减', 'JNCD'].includes(chart.yaxis)) throw new Error('Wrong axes or traces');
    if (chart.dtick !== 100 || chart.tickformat !== '.0f') throw new Error('Wrong time tick precision');
    for (const [index, trace] of observed.entries()) {
      if (!/^[1-9]\d*$/.test(trace.name) ||
          (index && Number(trace.name) <= Number(observed[index - 1].name))) throw new Error('Invalid sample legend');
      if (trace.x.join(',') !== '0,100,200,300,400') throw new Error('Time order changed');
      if (!trace.hover.includes('样品编号')) throw new Error('Hover lacks anonymous identity');
      const forecast = predicted.find(item => item.group === trace.group);
      const slope = [-150, -50, 50, 150].reduce((sum, weight, i) => sum + weight * trace.y[i + 1], 0) / 50000;
      const expected = trace.y[4] + slope * 800;
      if (!forecast || forecast.x.join(',') !== '400,1200' ||
          Math.abs(forecast.y[1] - expected) > 1e-10 || forecast.dash !== 'dash' ||
          forecast.color !== trace.color || forecast.labels[1] !== '预测') throw new Error('Wrong 1200H forecast');
    }
  }
  await page.getByRole('combobox', { name: '产品型号', exact: true }).click();
  await page.getByRole('option', { name: /^M678(?:（.*）)?$/ }).click();
  await page.keyboard.press('Escape');
  await page.getByRole('combobox', { name: '产品状态', exact: true }).click();
  await page.getByRole('option', { name: '屏体', exact: true }).click();
  await page.keyboard.press('Escape');
  await page.getByRole('combobox', { name: '蒸镀批次', exact: true }).click();
  await page.getByRole('option', { name: '2026/3/10', exact: true }).click();
  await page.keyboard.press('Escape');
  await page.getByRole('button', { name: '查询', exact: true }).click();
  await table.waitFor();
  await page.locator('.js-plotly-plot').first().locator('.scatterlayer .trace').first().locator('.point').first().hover({ force: true });
  await page.locator('.hoverlayer').first().getByText(/样品编号/).waitFor();
  await page.screenshot({ path: 'live-hover.png', fullPage: true });
  const exposed = await page.evaluate(() => document.body.innerText +
    JSON.stringify([...document.querySelectorAll('.js-plotly-plot')].map(el => el.data)));
  if (/L3MR|panel_id|private-|admin=true|管理员|m3dwd|Traceback/.test(exposed)) throw new Error('Internal content leaked');
  for (const width of [1365, 768, 390]) {
    await page.setViewportSize({ width, height: 1000 });
    await page.waitForTimeout(350);
    if (await page.evaluate(() => document.documentElement.scrollWidth > document.documentElement.clientWidth)) throw new Error(`Page overflow at ${width}`);
    await table.scrollIntoViewIfNeeded();
    await page.screenshot({ path: `live-${width}.png`, fullPage: true });
  }
  await page.setViewportSize({ width: 1365, height: 1000 });
  await table.hover();
  const pending = page.waitForEvent('download');
  await table.getByRole('button', { name: 'Download as CSV', exact: true }).click();
  const download = await pending;
  await download.saveAs('native-lifetime-live.csv');
  await page.goto('http://localhost:8521/?admin=true');
  await page.getByRole('button', { name: '查询', exact: true }).click();
  await table.waitFor({ timeout: 90000 });
  if (await page.getByRole('button', { name: /刷新数据/ }).count()) throw new Error('Snapshot control should be absent');
  await page.getByRole('button', { name: '🔄 刷新缓存', exact: true }).click();
  await page.getByText('🔄 缓存已刷新 · 代码与配置已重载', { exact: true }).waitFor();
  await table.waitFor({ timeout: 90000 });
  if (await page.locator('[data-testid="stException"]').count() || errors.length) throw new Error(errors.join('\n') || 'Streamlit exception');
  return { status: 'passed', source: 'live M3', rows: 100, columns: 16, charts: 9, layout: 'two-by-two decay charts; W only for JNCD', forecastHours: 1200, filters: 3, tickStep: 100, headerCacheRefresh: true, viewports: [1365, 768, 390] };
}
