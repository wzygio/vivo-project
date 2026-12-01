async page => {
  // Open the target Yield dashboard in an isolated playwright-cli session first.
  const panel = page.locator('[data-testid="stExpander"]').filter({
    hasText: "良率周报导出（PPT）",
  });
  const generate = panel.getByRole("button", { name: "生成上周报告（PPT）", exact: false });
  const downloadButton = panel.getByRole("button", { name: "下载上周报告（PPT）", exact: false });
  const query = page.locator("button").filter({ hasText: /^查询$/ });
  await panel.or(query).first().waitFor({ timeout: 180_000 });
  if (!(await panel.isVisible())) {
    await query.click();
  }
  await panel.waitFor({ timeout: 180_000 });
  if (!(await generate.isVisible())) {
    await panel.getByText("良率周报导出（PPT）", { exact: true }).click();
  }
  const caption = await panel.getByText(/上一周 \d{4}-W\d{2}/).innerText();
  const week = caption.match(/\d{4}-W\d{2}/)[0];
  await generate.click();

  const error = panel.getByText(/良率周报.*(?:失败|无法)/);
  await Promise.race([
    downloadButton.waitFor({ timeout: 240_000 }),
    error.waitFor({ timeout: 240_000 }).then(async () => { throw new Error(await error.innerText()); }),
  ]);
  if (await page.locator('[data-testid="stException"]').count()) {
    throw new Error("The dashboard displays a Streamlit exception");
  }

  const [download] = await Promise.all([
    page.waitForEvent("download", { timeout: 30_000 }),
    downloadButton.click(),
  ]);
  const filename = `良率周报_${week}.pptx`;
  if (download.suggestedFilename() !== filename) {
    throw new Error(`Unexpected weekly report filename: ${download.suggestedFilename()}`);
  }
  await download.saveAs(`output/test-results/yield-weekly-export/${filename}`);
  return { week, filename, caption };
}
