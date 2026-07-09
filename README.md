# US Stock Tracker

Real-time US stock dashboard powered by [Financial Modeling Prep](https://financialmodelingprep.com) (FMP).

## Features

- **20 major US stocks** tracked (Magnificent 7, major semiconductors, and other large caps)
- **Live 30-second price polling** — all data fetched by the backend; the browser never contacts the API provider
- **Interactive table** showing company name, current price, change %, day low, day high, and trade volume
- **Click any row** → opens a 30-second-interval trend chart (Chart.js) that auto-refreshes
- **30-minute history snapshots** persisted to local JSON files in `data/history/`
- **Demo mode** — works immediately with simulated data when no API key is set

> **Note on SpaceX:** SpaceX is a privately held company and is **not publicly traded**, so it cannot be included in a live stock tracker. The 20 tracked names are all US-listed public companies.

## Tracked Stocks

| Sector | Symbols |
|---|---|
| Magnificent 7 | AAPL, MSFT, GOOGL, AMZN, NVDA, META, TSLA |
| Semiconductors | AMD, INTC, AVGO, QCOM, TXN, MU, AMAT, ARM, MRVL, LRCX |
| Financials | JPM, V |
| Healthcare | UNH |

## Architecture

```
Browser ──(5s poll)──▶ Flask /api/data ──▶ in-memory cache (_cache)
                       Flask /api/trend      │
                              ▲             in-memory 30s trend (_trend)
   Background thread (30s) ───┘             │
        └──▶ FMP /stable/quote              │
                                            ▼
                          Every 30 min → data/history/YYYY-MM-DD.json
```

- **Backend**: Python Flask + background thread; single batch API call per cycle
- **Frontend**: single-page table + Chart.js trend graph
- **Persistence**: per-30-minute snapshots merged into dated JSON files

## Quick Start (Local)

### 1. Run in demo mode (no API key needed)

```bash
pip install -r requirements.txt
python app.py
```

Open [http://localhost:5000](http://localhost:5000) — you'll see simulated live data.

### 2. Run with live data

```bash
cp env.example .env
# Edit .env and set FMP_API_KEY=your_actual_key
pip install -r requirements.txt
python app.py
```

### 3. Run with Docker

```bash
docker compose up --build
```

## Configuration

All settings live in `.env` (see `env.example`):

| Variable | Default | Description |
|---|---|---|
| `FMP_API_KEY` | *(empty → demo mode)* | Your FMP API key |
| `FMP_API_BASE` | `https://financialmodelingprep.com/stable` | API base URL |
| `REFRESH_INTERVAL` | `30` | Seconds between quote polls |
| `PERSIST_INTERVAL` | `1800` | Seconds between history saves (30 min) |
| `HISTORY_DIR` | `./data/history` | Where JSON snapshots are stored |
| `PORT` | `5000` | Flask port |

## API Endpoints

| Endpoint | Description |
|---|---|
| `GET /` | Dashboard UI |
| `GET /api/health` | Backend status, mode, last updated |
| `GET /api/data` | All current quotes + stock metadata |
| `GET /api/stocks` | Static stock list |
| `GET /api/trend/<symbol>` | 30s-interval trend points for a symbol |
| `GET /api/history` | List of saved history dates |
| `GET /api/history/<day>` | Persisted history for a specific date |

## Project Structure

```
├── app.py                 # Flask backend + background fetcher
├── templates/
│   └── index.html         # Dashboard frontend (table + Chart.js)
├── data/history/          # 30-minute JSON snapshots (auto-created)
├── requirements.txt
├── Dockerfile
├── docker-compose.yml
└── env.example
```

## Deployment (Docker)

```bash
docker compose up --build -d
```

The container persists history to a named Docker volume (`history_data` → `/app/data`).