async page => {
  // AOI_TT监控报表 Sheet 与 Lot 超规预警中心 E2E
  await page.goto("http://localhost:8503/AOI_TT监控报表?admin=true");
  await page
    .getByRole("heading", { name: "筛选", exact: true })
    .waitFor({ timeout: 600_000 });

  const statusRegex =
    /检测到 \d+ 条Sheet 与 Lot 超规预警|上一周未发现Sheet 与 Lot 超规|当前产品暂无Sheet 与 Lot 超规明细数据/;

  const centerSummary = page
    .locator("summary")
    .filter({ hasText: "Sheet 与 Lot 超规预警中心（上一周" });
  await centerSummary.waitFor({ timeout: 120_000 });

  // 折叠的 Expander 内容不在 DOM 中：无警时需点击展开。
  // 用 eval 点击绕过 locator actionability（rerun 替换 DOM 时 locator 点击会静默失败）；
  // rerun 可能重置折叠态，重试至多 5 次。
  let statusVisible = (await page.getByText(statusRegex).count()) > 0;
  for (let attempt = 0; attempt < 5 && !statusVisible; attempt += 1) {
    await page.evaluate(() => {
      const s = [...document.querySelectorAll("summary")].find(x =>
        x.innerText.includes("Sheet 与 Lot 超规预警中心"),
      );
      if (s) s.click();
    });
    statusVisible = await page
      .waitForFunction(
        re => new RegExp(re).test(document.body.innerText),
        statusRegex.source,
        { timeout: 60_000 },
      )
      .then(() => true)
      .catch(() => false);
  }
  if (!statusVisible) {
    throw new Error("Sheet 与 Lot 超规预警中心未渲染任何状态文案（警报/正常/无数据）。");
  }

  const hasAlerts =
    (await page.getByText(/检测到 \d+ 条Sheet 与 Lot 超规预警/).count()) > 0;
  const imageExpander = page.getByText(/🚨 Sheet 与 Lot 超规预警指标图像（\d+ 个指标）/);
  if (hasAlerts) {
    await imageExpander.first().waitFor({ timeout: 300_000 });
  } else if ((await imageExpander.count()) !== 0) {
    throw new Error("无Sheet 与 Lot 超规预警时仍渲染了预警指标图像。");
  }

  await page.screenshot({
    path: "output/test-results/aoi_tt_oos_alert_e2e.png",
    fullPage: false,
  });

  return { hasAlerts };
}
