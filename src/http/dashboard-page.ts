/**
 * Static HTML shell for the built-in React `/dashboard` status UI.
 *
 * The React app (`src/dashboard/`) is pre-bundled via `npm run build:dashboard` into
 * `src/http/dashboard-assets.generated.ts` and served from `${basePath}/app.js` and
 * `${basePath}/app.css` under a strict CSP with zero `'unsafe-inline'`.
 */

const FAVICON_SVG = encodeURIComponent(
  `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 16 16" shape-rendering="crispEdges">` +
    `<rect x="5" y="1" width="1" height="1" fill="#1f69eb"/>` +
    `<rect x="10" y="1" width="1" height="1" fill="#1f69eb"/>` +
    `<rect x="3" y="2" width="1" height="1" fill="#1f69eb"/>` +
    `<rect x="6" y="2" width="1" height="1" fill="#1f69eb"/>` +
    `<rect x="8" y="2" width="1" height="1" fill="#1f69eb"/>` +
    `<rect x="11" y="2" width="1" height="1" fill="#1f69eb"/>` +
    `<rect x="13" y="2" width="1" height="1" fill="#1f69eb"/>` +
    `<rect x="4" y="3" width="2" height="1" fill="#1f69eb"/>` +
    `<rect x="7" y="3" width="3" height="1" fill="#1f69eb"/>` +
    `<rect x="11" y="3" width="2" height="1" fill="#1f69eb"/>` +
    `<rect x="2" y="4" width="1" height="1" fill="#1f69eb"/>` +
    `<rect x="4" y="4" width="4" height="1" fill="#1f69eb"/>` +
    `<rect x="9" y="4" width="4" height="1" fill="#1f69eb"/>` +
    `<rect x="14" y="4" width="1" height="1" fill="#1f69eb"/>` +
    `<rect x="3" y="5" width="9" height="1" fill="#1f69eb"/>` +
    `<rect x="13" y="5" width="1" height="1" fill="#1f69eb"/>` +
    `<rect x="2" y="6" width="1" height="1" fill="#1f69eb"/>` +
    `<rect x="4" y="6" width="2" height="1" fill="#1f69eb"/>` +
    `<rect x="10" y="6" width="3" height="1" fill="#1f69eb"/>` +
    `<rect x="3" y="7" width="3" height="1" fill="#1f69eb"/>` +
    `<rect x="10" y="7" width="4" height="1" fill="#1f69eb"/>` +
    `<rect x="1" y="8" width="1" height="1" fill="#1f69eb"/>` +
    `<rect x="3" y="8" width="3" height="1" fill="#1f69eb"/>` +
    `<rect x="10" y="8" width="3" height="1" fill="#1f69eb"/>` +
    `<rect x="14" y="8" width="1" height="1" fill="#1f69eb"/>` +
    `<rect x="2" y="9" width="4" height="1" fill="#1f69eb"/>` +
    `<rect x="10" y="9" width="4" height="1" fill="#1f69eb"/>` +
    `<rect x="3" y="10" width="5" height="1" fill="#1f69eb"/>` +
    `<rect x="9" y="10" width="5" height="1" fill="#1f69eb"/>` +
    `<rect x="2" y="11" width="1" height="1" fill="#1f69eb"/>` +
    `<rect x="4" y="11" width="3" height="1" fill="#1f69eb"/>` +
    `<rect x="8" y="11" width="5" height="1" fill="#1f69eb"/>` +
    `<rect x="4" y="12" width="2" height="1" fill="#1f69eb"/>` +
    `<rect x="7" y="12" width="2" height="1" fill="#1f69eb"/>` +
    `<rect x="10" y="12" width="3" height="1" fill="#1f69eb"/>` +
    `<rect x="5" y="13" width="2" height="1" fill="#1f69eb"/>` +
    `<rect x="8" y="13" width="1" height="1" fill="#1f69eb"/>` +
    `<rect x="10" y="13" width="2" height="1" fill="#1f69eb"/>` +
    `<rect x="6" y="14" width="1" height="1" fill="#1f69eb"/>` +
    `<rect x="9" y="14" width="1" height="1" fill="#1f69eb"/>` +
    `<rect x="6" y="6" width="4" height="4" fill="#ffffff"/>` +
    `</svg>`
);

export function renderDashboardHtml(basePath: string): string {
  const cleanBase = basePath.replace(/\/+$/, "");
  return `<!doctype html>
<html lang="en" data-theme="dark">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width,initial-scale=1" />
  <title>electric-ts — Status</title>
  <link rel="icon" type="image/svg+xml" href="data:image/svg+xml,${FAVICON_SVG}" />
  <link rel="stylesheet" href="${cleanBase}/app.css" />
  <script defer src="${cleanBase}/app.js"></script>
</head>
<body>
  <div id="root"></div>
</body>
</html>
`;
}
