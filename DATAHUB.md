# The Data Hub

The Data Hub records market, economic and company data, keeps it point-in-time, and hands it to the trading
systems as dataframes. It has four parts.

The Data Hub is a **midend project** (owner, 2026-12-02): with arcium_midend (the contract, the service registry and
the Data Hub API at api.arciumsignals.com) it makes up the midend layer between the backend and the site. What the
site shows that has to be calculated is recorded here by the Data Hub bot (the `datahub` connection) on a schedule,
stored in the warehouse, and served by the API; the site only displays it.

| Part | What it is | Where you use it |
|---|---|---|
| **Sources** | The APIs data comes from: OANDA, Yahoo, SEC EDGAR, FRED, Webull, CFTC. | Settings (`hub_services/source_manager/source_manager.settings`), credentials on the site. |
| **Recording lists** | What gets recorded: named lists of symbols, each with what to record for them (bars at which rates, fundamentals, estimates, filings, options) and an on/off switch. | arciumsignals `/datahub/recording` (admin). |
| **Streams** | Every recorded series: one symbol, from one source, at one rate or kind. Each has rows, first and last time, and freshness. | arciumsignals `/datahub/streams`: search a symbol, see all of its streams, preview, download. |
| **Datasets** | Tables built from streams for training: fundamentals with rolling ratios, earnings estimates with SUE, and filing text with sentiment and impact. | Python: `from hub_services.datasets import load` returns pandas DataFrames. arciumsignals `/datahub/datasets` shows what each holds. |

Underneath, the recorder that already runs on the droplet and the laptop stays as it is. The only two machines that
record are the droplet and the laptop, and each keeps its own database copy.
- **Recorder:** the source manager with its scheduled jobs and point-in-time storage, in the `wh_*` tables.
- **Older names:** "hooks" and "trackers" are the recorder's internal names. You don't need them: a hook
  is one stream's recording job, and a tracker is a recording list.

## Time and intervals
- **Time:** every timestamp is stored in UTC and converted for display (America/New_York for US markets).
  A value is only visible from the moment it became public; a filing's numbers, for example, appear the day after
  their filing date.
- **Intervals:** each interval has exactly one standard code: M1 … M30, H1 … H12, D, W, Mo (month), Q (quarter),
  A (year). Every other spelling (d, day, 1d, daily …) maps to one code, and an ambiguous spelling is rejected.

## Datasets

### 1. Fundamentals with rolling ratios (`fundamentals`)
- **Source:** SEC EDGAR company facts (XBRL). These are point-in-time: each period keeps the value from its first
  filing, stamped the day after that filing.
- **Rows:** one per company per period, quarterly (Q) or annual (A).
- **Statements:** income, balance sheet, cash flow and per-share figures.
- **TTM:** for flows (revenue, net income, operating cash flow, capex, EPS), the sum of the last 4 quarters.
- **Rolling ratios:** each stated as of a date, using that day's close and the latest filed figures:
  - valuation: P/E (TTM), P/B, P/S, EV/EBITDA, FCF yield;
  - returns and margins: ROE, ROA, gross, operating and net margin;
  - balance sheet: debt to equity, current ratio, interest coverage;
  - growth: q/q and y/y.
- **Load:** `load('fundamentals', 'AAPL', freq='Q')`, or with ratios on daily dates:
  `load('ratios', 'AAPL', start=..., end=...)`.

### 2. Earnings estimates and SUE (`estimates`, `sue`)
- **Source:** Yahoo, recorded daily.
  - **Estimate trend:** the consensus EPS for the current and next quarter, today and as it was 7, 30, 60 and
    90 days ago.
  - **Estimate spread:** the analyst count, low and high.
  - **Announcements:** each date with its reported EPS, final estimate and surprise.
- **History:** estimates as they were 3, 2 and 1 months before past announcements are only available from paid
  vendors (I/B/E/S, Zacks). The Data Hub builds them forward: from the day recording starts, every quarter gets its
  own record.
- **SUE:** for each announcement, at four horizons (3 months, 2 months, 1 month and the day of, i.e. the last
  estimate before the release):
  - surprise = actual EPS − the estimate at that horizon;
  - SUE = surprise ÷ the standard deviation of the last 8 quarters' surprises (at least 4 needed). It falls back
    to ÷ the analysts' high−low range when there aren't enough quarters.
- **Load:** `load('sue', 'AAPL')` returns one row per announcement, with `eps_actual`, `est_3m`, `est_2m`,
  `est_1m`, `est_0d`, `surprise_*`, `sue_*`, and stamped at the announcement.

### 3. Filing text with sentiment and impact (`filings_text`)
- **Source:** SEC EDGAR. Every filing (8-K and its exhibits, 10-Q, 10-K, S-4, 425, Form 4, 144 …) is stored as
  text, as a time series stamped at its EDGAR acceptance time.
- **Section text:** kept for each 8-K item, and for the MD&A and risk factors of 10-Qs and 10-Ks.
- **Sentiment:** a score from −1 to 1, from the Loughran–McDonald finance word lists (positive, negative,
  uncertainty, litigious), counted per section.
- **Material event value:** the dollar amounts the filing states for its event (agreement value, purchase price,
  debt created).
- **Impact:** event value ÷ owners' equity (StockholdersEquity from the last 10-Q/10-K filed before the event),
  signed by the event's direction and sentiment.
- **Load:** `load('filings_text', 'AAPL', forms=['8-K'])` returns text and scores per filing;
  `load('filing_events', 'AAPL')` returns only the scored numbers, ready as model inputs.

## Recording lists (what to record for a list's symbols)
- **Bars:** any rates, from the list's preferred source (stocks: Webull, then Yahoo; FX: OANDA).
- **Fundamentals:** SEC company facts, checked daily.
- **Estimates:** the Yahoo estimate trend and announcements, daily.
- **Filings:** SEC filings with their text, checked every 15 minutes in market hours.
- **Options:** chains, every 5 minutes in market hours plus full chains daily.

A list's symbols come from a portfolio (the site's Portfolio Maker), a fund's holdings, or typed symbols.
