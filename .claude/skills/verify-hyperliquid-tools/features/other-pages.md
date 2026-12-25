# Other pages (smoke only)

## Sub-features
Unit Dashboard (default), Kinetiq Dashboard, HIP-4 Markets, Trial Details, Liquidity Analysis.

## How to get to it (user POV)
Sidebar links. The default page loads at `/`.

## Driving it with Playwright
`shoot_pages.py` opens each route, checks for exceptions and the header, and takes a screenshot. It stays logged out, so content behind Login is not covered. These pages are not mapped in depth. Add a file here when a change touches one.

## Gotchas
- Trial Details and the auth flow need the `[auth]` secrets in `.streamlit/secrets.toml`. Never print or commit them, and do not drive a login.
