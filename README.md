# Indian Stock Market ETL Pipeline

End-to-end ETL pipeline and web dashboard for Indian (BSE) stock market data. Apache Airflow (via Astro CLI) fetches daily OHLCV data from the Alpha Vantage API, transforms and upserts it into PostgreSQL, a FastAPI backend exposes the data as REST endpoints, and a lightweight HTML/JS dashboard displays it.

Tracked stocks: `RELIANCE.BSE`, `TCS.BSE`, `INFY.BSE`, `SBIN.BSE`, `HDFCBANK.BSE`.

---

## Architecture

```mermaid
flowchart LR
    AV["Alpha Vantage API"] --> AF["Airflow DAG\n(stock_etl_pipeline)"]
    AF --> PG["PostgreSQL\n(stock_data table)"]
    PG --> API["FastAPI Backend\n(:8000)"]
    API --> UI["HTML/JS Dashboard\n(frontend/index.html)"]
```

---

## Project Structure

```text
ETL-Stock/
├── dags/
│   └── etlstock.py            # Airflow DAG (extract -> transform -> load with dynamic mapping)
├── backend/
│   ├── main.py                # FastAPI REST API
│   ├── requirements.txt       # Backend Python dependencies
│   └── .env                   # Backend DATABASE_URL (ignored by git)
├── frontend/
│   └── index.html             # Static stock market dashboard
├── airflow_settings.yaml      # Local Airflow connections/variables (ignored by git)
├── docker-compose.yml         # Optional standalone Postgres 16 compose file (not used by Astro)
├── Dockerfile                 # Astro Runtime base image
├── requirements.txt           # Airflow provider dependencies
└── .env                       # Alpha Vantage API key (ignored by git)
```

---

## Prerequisites

- [Docker Desktop](https://www.docker.com/products/docker-desktop/)
- [Astro CLI](https://www.astronomer.io/docs/astro/cli/install-cli)
- Python 3.10+ (for the FastAPI backend)
- A free [Alpha Vantage API key](https://www.alphavantage.co/support/#api-key)

---

## 1. Run the Airflow ETL Pipeline

### Create root `.env`

In the project root (`ETL-Stock/.env`), add your Alpha Vantage API key:

```env
API=your_alpha_vantage_api_key
```

### (Recommended) Pin Astro's Postgres port

By default, Astro assigns a random host port to its Postgres container on each restart. Pin it once so your backend `.env` doesn't break after restarts:

```powershell
astro config set postgres.port 5433
```

*(Make sure port `5433` is free on your machine.)*

### Start Airflow

```powershell
astro dev start
```

Open the Airflow UI at `http://localhost:8080`.

### Configure Airflow Connections

Add these connections in **Admin -> Connections** (or in `airflow_settings.yaml`):

| Conn ID | Type | Host | Schema / DB | Login | Password | Port |
| --- | --- | --- | --- | --- | --- | --- |
| `stock_data_api` | HTTP | `https://www.alphavantage.co` | — | — | — | — |
| `postgres_default` | Postgres | `postgres` *(or your Astro Postgres container name)* | `postgres` | `postgres` | `postgres` | `5432` |

> **Note:** `astro dev start` ignores `docker-compose.yml` and runs its own Postgres 15 container with the default `postgres` database. If you want to use the separate Postgres 16 container from `docker-compose.yml` automatically with Astro, move its service into a `docker-compose.override.yml` file (using a different service name than `postgres`, on the `airflow` network) and point `postgres_default` to it.

### Rate Limits & Idempotency

- Alpha Vantage's free tier allows **1 request/second** and **25 requests/day**.
- `extract_stock_data` uses `max_active_tis_per_dag=1` and `time.sleep(2)` so the 5 mapped tasks run sequentially without hitting the burst limit.
- `load_stock_data` uses `max_active_tis_per_dag=1` and `ON CONFLICT (symbol, date) DO UPDATE`, so re-running the DAG for the same trading date updates the row instead of failing with a duplicate key error.

### Database Schema

The DAG automatically creates the `stock_data` table if it does not exist:

```sql
CREATE TABLE IF NOT EXISTS stock_data (
    symbol VARCHAR(30) NOT NULL,
    date DATE NOT NULL,
    open NUMERIC(15, 4),
    high NUMERIC(15, 4),
    low NUMERIC(15, 4),
    close NUMERIC(15, 4),
    volume BIGINT,
    timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (symbol, date)
);
```

---

## 2. Run the FastAPI Backend

```powershell
cd backend
python -m venv venv
.\venv\Scripts\Activate.ps1    # Linux/macOS: source venv/bin/activate
pip install -r requirements.txt
```

Create `backend/.env`:

```env
DATABASE_URL=postgresql://postgres:postgres@127.0.0.1:5433/postgres
```

*(If you did not pin `postgres.port`, check the current mapped port with `docker ps` and replace `5433` accordingly. Using `127.0.0.1` instead of `localhost` avoids IPv6 `::1` resolution mismatches on Windows.)*

Start the API server:

```powershell
uvicorn main:app --reload
```

API runs at `http://localhost:8000` (interactive docs at `http://localhost:8000/docs`).

### Endpoints

| Method | Path | Description |
| --- | --- | --- |
| `GET` | `/` | Health check message |
| `GET` | `/symbols` | List all available stock symbols |
| `GET` | `/stocks` | Get all stored stock records |
| `GET` | `/stocks/{symbol}` | Get historical records for a symbol |
| `GET` | `/stocks/{symbol}/latest` | Get the latest record for a symbol |
| `GET` | `/stocks/{symbol}/date/{stock_date}` | Get record for a symbol and date (`YYYY-MM-DD`) |

---

## 3. Open the Frontend Dashboard

Open `frontend/index.html` directly in your browser (or serve it with a local static server). It fetches data from `http://localhost:8000`, displays Open/High/Low/Close (INR), Volume, and intraday `%` change, and updates automatically when you switch stocks.

---

## Troubleshooting

- **`FATAL: database "stock_db" does not exist`** — Astro's default Postgres container only creates the `postgres` database. Either set `postgres_default`'s Schema/DB to `postgres` or create `stock_db` manually.
- **`password authentication failed for user "postgres"` on `localhost:5432`** — `backend/.env` is likely hitting a local Postgres installation on port `5432` instead of Docker. Use `127.0.0.1` and the host port shown in `docker ps` for the Astro Postgres container.
- **`Connection refused` after restarting Astro** — Astro assigns a random Postgres host port unless pinned. Run `astro config set postgres.port 5433` and restart Astro, or update `backend/.env` with the new port from `docker ps`.
- **Only 1 of 5 stocks extracted** — Alpha Vantage free-tier rate limit (1 req/sec). Make sure `extract_stock_data` keeps `max_active_tis_per_dag=1` and `time.sleep(2)`.
- **Editing DAG files** — Astro mounts `dags/` into the containers, so you do **not** need to restart Astro after editing `dags/etlstock.py`; wait ~10–30s for the DAG processor to re-parse it.
