# StockSite

A small, dark-themed family investment portfolio dashboard. It reads a local trades file, fetches live prices and FX rates, and shows allocations, performance vs the S&P 500, and per-member returns.

![StockSite overview](screenshot.png)

## Run locally

```bash
python server.py
```

Then open <http://localhost:8000>.

## Data

The server expects two files in the project root:

- `instruments.json` — maps tickers to names, ISINs, and Yahoo symbols.
- `trades.csv` — the trade ledger. This file is excluded from the repository for privacy.

Create your own `trades.csv` with columns such as `#,Date,Symbol,Asset,Action,Quantity,Price (€),Total (€),Buyer`.
