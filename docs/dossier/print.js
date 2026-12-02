// HTML -> PDF (A4) avec le Chromium de l'image minlag/mermaid-cli (Puppeteer). Usage : node print.js in.html out.pdf "Titre"
const puppeteer = require("puppeteer");
(async () => {
  const [input, output, title] = process.argv.slice(2);
  const browser = await puppeteer.launch({
    executablePath: process.env.CHROME_BIN || "/usr/bin/chromium-browser",
    args: ["--no-sandbox", "--disable-gpu", "--font-render-hinting=none"],
  });
  const page = await browser.newPage();
  await page.goto("file://" + require("path").resolve(input), { waitUntil: "networkidle0" });
  const small = "font-size:8px;color:#777;width:100%;padding:0 14mm;font-family:Helvetica,Arial,sans-serif;";
  await page.pdf({
    path: output, format: "A4", printBackground: true, preferCSSPageSize: true,
    displayHeaderFooter: true,
    headerTemplate: `<div style="${small}text-align:right">${title || ""}</div>`,
    footerTemplate: `<div style="${small}text-align:center"><span class="pageNumber"></span> / <span class="totalPages"></span></div>`,
  });
  await browser.close();
  console.log("PDF écrit : " + output);
})().catch((e) => { console.error(e); process.exit(1); });
