## Hyperliquid Tools

### Running

`streamlit run home.py`

Tested with python 3.13

### Live liquidity (work in progress)

`src/live_books/` is the base for a live cross-venue liquidity page. It is not wired into any page yet, so the existing
`pages/liquidity_analysis.py` is unchanged.

- `book.py` builds the cumulative quantity and notional of each book side once per update. A clip size is then one binary
  search, so adding clip sizes costs almost nothing. The result matched the old `calculate_slippage` to 0.005 bps on 2,400
  random clip prices, and the old function takes about 4 times longer to build and 30 times longer per set of clip prices
  on a 500-level book (measured on one machine, treat as a rough guide).
- `history.py` keeps price history in fixed-size ring buffers, so the oldest value is overwritten and memory never grows.
  The fine ring is 1s steps for 1h and the coarse ring is 10s steps for 3d, stored as float32. For 36 series (6 venues times
  6 tokens) with mid plus buy and sell VWAP at one clip, that is about 11 MB for the 3-day ring.
- `trading-tools` is installed from `requirements-trading-tools.txt` at a pinned commit and supplies the venue adapters and websocket
  feeds (Hyperliquid, Extended, RISEx, Phoenix). The Arb Opportunities page uses it today. Planned next: a background store
  with REST fallback per market, and the live liquidity page. Variational and TxFlow would be REST only.

### Tests

Run `python -m pytest -q` (needs `pytest` and trading-tools). The tests do not touch the network. GitHub Actions runs them
(`.github/workflows/tests.yml`) and mypy (`typecheck.yml`) on every pull request and on `main`. trading-tools is a
private repo, so CI runs without it and skips the tests that need it, including most Arb Opportunities page tests. Run the
full suite locally before you merge a change to that page.

### Arb Opportunities (funding screener)

`pages/arb_opportunities.py` ranks cross-venue funding carry, using the `trading-tools` scanner (`src/funding_arbs.py`).
Venues: Phoenix, Variational, RISEx, Hyperliquid, Extended, Pacifica, Nado, QFEX, Ondo Perps, Arcus and Bulk. Bulk has no public funding history, so its 24h and 7d columns show the current rate, and the page's own recording builds the history.

- **Table.** One compact line per pair: the pair and its short and long venues, verdict, net APR, expected APR (net APR times sustain), break-even, sustainability, spread risk,
  open interest and 24h volume. Verdict, risk and sustain are colour coded. Sustain caps the verdict: under 80% is at most OK, under 50% is MARGINAL, and no figure means at most OK. Sustain is green from 80% and amber from 50%. The Details panel opens with a "Why <verdict>" list. Each factor has a coloured dot: break-even, each warning and sustain, green when it allows GOOD, orange when it caps at OK, red when it makes the pair MARGINAL. The panel also shows how often the carry changed sign in the last 7 recorded days. On a phone the table shows pair, verdict, Details and net APR. Column tooltips break into short paragraphs, and the Verdict tooltip lists GOOD, OK, MARGINAL and the warnings on separate lines.
  Net APR is the carry after the round trip cost and adverse basis for the chosen hold (3 days by default), as a yearly rate. Pairs that lose money over the hold are hidden unless you switch that off in Filters. Volume and open
  interest show only where a venue reports them.
- **Detail.** Press Details on a row to open a side panel with the 24h, 7d and 30d carry averages, the fee and slippage of each leg, the mid basis and
  the volume and open interest of both legs. `src/arb_view.py` draws it.
- **No loading screen.** `src/snapshot_cache.py` builds the venue snapshot in a background thread. The page shows a small "loading venues" status
  and polls every 3 seconds until the first build is ready, then refreshes the order books every 2 minutes. An old
  snapshot is served while a new one builds.
- **History.** `src/funding_history.py` stores one funding sample per venue, ticker and hour in the table
  `funding_samples` (Postgres through `DATABASE_URL` on Railway, a local sqlite file otherwise) and keeps 35 days.
  `src/arb_runtime.py` starts a recorder thread from `home.py` when the server boots. It samples once an hour and reuses
  the page's snapshot when it is warm. The 24h, 7d and 30d averages and the 30 day sustain figure come from these
  samples, so they fill in over the first month. The 7 day sustain column comes from the venues' own history. Where a venue has none (Variational, TxFlow), it uses
  the recorded hours instead, once 24 shared hours are stored. A
  database error turns recording off and the page still works.
- **Fees.** Taker fees come from trading-tools' `bot/venues.toml`. Change the pinned trading-tools commit in
  `requirements-trading-tools.txt` to pick up new venues or fees.

### HIP-4 Markets

`pages/hip4_dashboard.py` lists active and recently settled HIP-4 prediction markets from Hydromancer (needs
`HYDROMANCER_API_KEY`). A market that comes back without stats shows zero prices, volume and traders.

### Referrals and donations

Every page shows a sticky header and a fixed footer. `home.py` renders both from `src/utils/render_utils.py`.

- The header button opens the referral links and their codes.
- The footer shows the site author and the donation address, with a copy button.
- All links, codes and perks come from `REFERRALS`. Change them there only.
- `referral("Extended")` returns a venue's entry. The Liquidity Analysis tables use it for the Trade button, with the perk on hover.
- `venue_referral("Hyperliquid")` shows a sign-up line with the perk on the Hyperliquid pages.
- `src/auth/db_utils.py` checks trial payments against `donation_address`. Change the address only on purpose.

### Deployment

Currently deployed with Railway (referral code: https://railway.com?referralCode=_uracj)

`trading-tools` is a private repo, so installing it needs a token, and only the web service installs it. It lives in
`requirements-trading-tools.txt`, apart from `requirements.txt`, so cron services and other jobs build without a token.

1. Create a fine-grained GitHub token with read-only "Contents" access to `mfnatiq/trading-tools` only.
2. On the web service, add it as a service variable named `GH_TOKEN`.
3. On the web service, set the custom build command to `pip install -r requirements-trading-tools.txt`. Railway runs it
   after the normal install of `requirements.txt`, and pip fills in `${GH_TOKEN}` from the variable.

To pick up a new trading-tools version, change the commit sha in `requirements-trading-tools.txt`. Locally, export
`GH_TOKEN`, then run `pip install -r requirements.txt -r requirements-trading-tools.txt`. Without trading-tools the
Arb Opportunities page shows a short unavailable note and the other pages work.

Last Updated: 2026-04-19
