const { chromium } = require(process.env.PLAYWRIGHT_MODULE_PATH);
const path = require("node:path");
const fs = require("node:fs");
const output = process.env.VIVO_BOARD_BROWSER_OUTPUT;
const base = process.env.VIVO_BOARD_BROWSER_URL;

async function verify(page) {
  // 自动预警看板 预警矩阵 E2E（隔离 fixture，tests/e2e/fixtures/alert_matrix_app.py）
  // 覆盖：矩阵区渲染存在性、四态单元格、点击 🔴 懒加载详情、点击非 🔴 说明文案、
  //       st.cache_data 命中与「刷新缓存后矩阵重建」。
  // 定位锚点：每个单元格容器的 st-key-matrix_cell_<row>_<prod> class（help tooltip
  // 会把 button 渲染两次，故不以 button 文本计数，而以 keyed 容器为准）。
  await page.goto(base);
  await page
    .getByText(/🟢 达标（无预警）｜🔴 有预警/)
    .first()
    .waitFor({ timeout: 120_000 });

  // ---- 1. 渲染存在性：标题 / 图例 / 行标签 / 产品列头 ----
  await page
    .getByText(/🟢 达标（无预警）｜🔴 有预警（点击查看详情）/)
    .waitFor({ timeout: 30_000 });
  // 行区在标题/图例之后渲染，等待最后一行出现再断言
  await page.getByText("IQC 寿命规格预警", { exact: true }).waitFor({ timeout: 60_000 });
  const rowKeys = [
    "aoi_rs_oos",
    "aoi_tt_oos",
    "spc_oos",
    "spc_cpk_trend",
    "spc_cpm_trend",
    "ctq_oos",
    "yield_lot_oos",
    "yield_trend_fluctuation",
    "qtime_sheet_oos",
    'ijp_aa_oos', 'ijp_hole_oos', 'parts_oos', 'iqc_evaporation_ng', 'iqc_lifetime_oos',
  ];
  const products = ["M678", "Z571"];
  const rowLabels = [
    "AOI_RS Sheet/Lot 超规",
    "AOI_TT Sheet/Lot 超规",
    "SPC 单片异常",
    "SPC 趋势波动（CPK）",
    "SPC 趋势波动（CPM）",
    "CTQ 单片异常",
    "Yield 单片异常（Lot 超规）",
    "Yield 趋势波动",
    "Q-Time 单片异常",
    'IJP AA区超规', 'IJP 孔区超规', '关键备件超规', 'IQC 蒸镀材料NG', 'IQC 寿命规格预警',
  ];
  const bodyText = await page.evaluate(() => document.body.innerText);
  for (const label of [...rowLabels, "M678", "Z571", "监控参数"]) {
    if (!bodyText.includes(label)) {
      throw new Error(`矩阵缺少预期文本: ${label}`);
    }
  }

  // ---- 2. 单元格分布 ----
  await page.waitForFunction(({ rowKeys, products }) => rowKeys.every(row =>
    products.every(product => document.querySelector(".st-key-matrix_cell_" + row + "_" + product + " button"))
  ), { rowKeys, products });
  const cellStates = await page.evaluate(
    ({ rowKeys, products }) => {
      const states = {};
      for (const rowKey of rowKeys) {
        for (const prod of products) {
          const container = document.querySelector(
            `.st-key-matrix_cell_${rowKey}_${prod}`,
          );
          if (!container) {
            states[`${rowKey}|${prod}`] = "MISSING";
            continue;
          }
          const button = container.querySelector("button");
          states[`${rowKey}|${prod}`] = button
            ? button.innerText.trim()
            : "NO_BUTTON";
        }
      }
      return states;
    },
    { rowKeys, products },
  );
  const stateValues = Object.values(cellStates);
  const tally = icon => stateValues.filter(value => value === icon).length;
  const counts = {
    alert: tally("🔴"),
    noData: tally("⚪"),
    error: tally("⬜"),
    ok: tally("🟢"),
  };
  const expected = { alert: 4, noData: 0, error: 1, ok: rowKeys.length * products.length - 5 };
  for (const [key, want] of Object.entries(expected)) {
    if (counts[key] !== want) {
      throw new Error(
        `四态数量不符 ${key}: 实际 ${counts[key]}，期望 ${want}；明细 ${JSON.stringify(cellStates)}`,
      );
    }
  }

  // 单元格点击：rerun 会替换 DOM，每次点击前重新定位 keyed 容器内的按钮。
  const clickCell = async (rowKey, prod) => {
    const key = ".st-key-matrix_cell_" + rowKey + "_" + prod;
    const selector = "button" + key + ", " + key + " button";
    await page.waitForSelector(selector, { timeout: 15_000 });
    await page.locator(selector).first().click();
  };

  const waitBodyText = async (pattern, timeout = 120_000) => {
    await page.waitForFunction(
      source => new RegExp(source).test(document.body.innerText),
      pattern.source,
      { timeout },
    );
  };

  // ---- 3. 点击 🔴（Q-Time × M678）→ 详情懒加载（明细表 + 图像容器）----
  await clickCell("qtime_sheet_oos", "M678");
  await waitBodyText(/🔍 预警详情｜M678 × Q-Time 单片异常/);
  await waitBodyText(/检测到 1 条已确认超规/);
  await page
    .locator('div[data-testid="stPlotlyChart"]')
    .first()
    .waitFor({ timeout: 180_000 });
  await page.screenshot({
    path: "output/test-results/alert_matrix_detail_qtime_e2e.png",
    fullPage: false,
  });

  // ---- 4. 点击 🟢 → 达标说明，无详情 ----
  await clickCell("aoi_rs_oos", "M678");
  await waitBodyText(/该产品该项上一周期无预警（达标）。/);

  // ---- 5. 后端无数据在界面上显示达标，禁止输出原始台账消息 ----
  await clickCell("ctq_oos", "M678");
  await waitBodyText(/🔍 预警详情｜M678 × CTQ 单片异常/);
  await waitBodyText(/该产品该项上一周期无预警（达标）。/);

  // ---- 6. 加载失败仅展示业务提示 ----
  await clickCell("yield_lot_oos", "Z571");
  await waitBodyText(/数据加载失败，请稍后重试。/);
  if (/修饰工作簿|Traceback/.test(await page.locator("body").innerText())) {
    throw Error("预警详情暴露原始读取错误");
  }
  await page.screenshot({
    path: "output/test-results/alert_matrix_board_e2e.png",
    fullPage: false,
  });

  // ---- 7. 缓存命中与刷新重建（?mode=cache，真实 st.cache_data 包装）----
  await page.goto(`${base}/?mode=cache`);
  await page.getByText(/matrix-build-token:/).waitFor({ timeout: 120_000 });
  const readToken = async () =>
    (await page.getByText(/matrix-build-token:/).innerText()).trim();

  const tokenInitial = await readToken();
  const stable = page.getByText(/matrix-stable-token:/);
  const neighbor = await stable.innerText();
  await clickCell("aoi_rs_oos", "M678");
  await waitBodyText(/matrix-selected: aoi_rs_oos\|M678/);
  if (await readToken() !== tokenInitial) throw Error("普通重跑未命中矩阵缓存");

  await page.locator("button.st-key-matrix_fixture_refresh, .st-key-matrix_fixture_refresh button").first().click();
  await page.waitForFunction(
    previous => !document.body.innerText.includes(previous)
      && document.body.innerText.includes("matrix-build-token:"),
    tokenInitial,
  );
  const tokenRebuilt = await readToken();
  if (tokenRebuilt === tokenInitial) throw Error("刷新后目标单元格未重建");
  if (await stable.innerText() !== neighbor) throw Error("定向刷新影响未选中的单元格");
  await page.screenshot({
    path: "output/test-results/alert_matrix_cache_rebuild_e2e.png",
    fullPage: false,
  });

  return { counts, tokenInitial, tokenRebuilt };
}

(async () => {
  const browser = await chromium.launch({ headless: true, channel: "chrome" });
  const errors = [];
  try {
    const page = await browser.newPage({ viewport: { width: 1440, height: 1080 } });
    page.on("pageerror", error => errors.push(error.message));
    const result = await verify(page);
    if (errors.length || await page.getByTestId("stException").count()) {
      throw Error("浏览器或页面运行异常 " + errors.join("\n"));
    }
    fs.writeFileSync(path.join(output, "browser-result.json"), JSON.stringify({ passed: true, ...result }));
    console.log("Alert matrix browser E2E passed", result.counts);
  } finally {
    await browser.close();
  }
})().catch(error => { console.error(error); process.exitCode = 1; });
