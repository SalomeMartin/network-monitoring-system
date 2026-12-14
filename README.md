# Network Monitoring System

## Folder layout
- `data/raw/`: input CSV files.
- `noc/pipeline.py`: chunked CSV ingestion, normalization, deduplication, KPI calculations and detection.
- `noc/web.py`: Flask dashboard routes.
- `noc/templates/index.html`: dashboard layout.
- `noc/static/style.css`: dashboard styling.
- `outputs/`: generated SQLite database.

## Required input schemas
`kpi_5min.csv`: `ingest_seq,ts,cell_id,dl_bytes_total,prb_util,rrc_conn,drop_calls,call_attempts,avail_sec`

`cells.csv`: `cell_id,site_id,cluster,vendor,band_mhz`

`maintenance.csv`: `ticket,site_id,activity,start_ist,end_ist`

## Run on Windows
1. Create and activate a virtual environment.
2. Install `requirements.txt`.
3. Ensure the required CSV files are in `data/raw/`.
4. Copy `.env.example` to `.env` if you want to change settings.
5. Run `python run.py`.
6. Open `http://127.0.0.1:5000` in a browser.

## Implemented rules
- R1: highest `ingest_seq` per `(cell_id, ts)` wins.
- R2: late tolerance is configured as 2 hours.
- R3: traffic uses counter deltas; first reading is zero; counter reset uses current counter; decimal GB uses 1,000,000,000 bytes.
- R4: down only when `avail_sec == 0`; missing availability is not down.
- R5: at least three consecutive 5-minute down intervals; overlapping incidents for the same site are merged.
- R6: planned only when the entire merged site incident falls inside a maintenance window.
- R7: PRB values outside 0-100 and blanks are excluded from the average.

## Sleeping-cell note
The app labels candidates using a provisional heuristic: availability > 0, RRC connections = 0 and traffic delta = 0 for consecutive intervals. Confirm the official threshold against the assignment specification.

## Change request
- Late KPI rows from `kpi_late.csv` were incorporated.
- Highest `ingest_seq` per cell and timestamp is retained.
- Incident detection uses a minimum of three consecutive down intervals.
- A6 total traffic after the change: 60,248.23 GB.
- A7 unplanned incidents after the change: 