# Network Monitoring System

## Folder layout
- `data/raw/`: private input CSV files (do not commit them).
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
3. Copy the three CSV files into `data/raw/` using the exact filenames above.
4. Copy `.env.example` to `.env` if you want to change settings.
5. Run `python run.py`.
6. Open `http://127.0.0.1:5000` in a browser.
7. Click **Run / Refresh Pipeline**.

## Implemented rules
- R1: highest `ingest_seq` per `(cell_id, ts)` wins.
- R2: late tolerance is configured as 2 hours. This CSV replay sorts by event time before calculating cell sequences; it is not a live network stream or a proof of live watermark behavior.
- R3: traffic uses counter deltas; first reading is zero; counter reset uses current counter; decimal GB uses 1,000,000,000 bytes.
- R4: down only when `avail_sec == 0`; missing availability is not down.
- R5: at least two consecutive 5-minute down intervals; overlapping incidents for the same site are merged.
- R6: planned only when the entire merged site incident falls inside a maintenance window.
- R7: PRB values outside 0-100 and blanks are excluded from the average.

## Sleeping-cell note
The provided project context did not include an official sleeping-cell formula. The app therefore labels candidates using a transparent provisional heuristic: availability > 0, RRC connections = 0 and traffic delta = 0 for at least six consecutive intervals (30 minutes). Set `SLEEPING_MIN_CONSECUTIVE_INTERVALS` in `.env` only after checking the assignment's official threshold. Do not present this heuristic as an official telecom definition.

## Important limitations to address before final submission
- The app is a local CSV replay, not a live Kafka/network telemetry service.
- `WORKERS` controls parallel chunk normalization; SQLite writes are serialized.
- The 2-hour late-arrival setting is recorded, but true streaming watermark/revision behavior needs a live ingestion source and should be implemented if the evaluator expects a continuously running stream.
- Heatmap uses PRB by cell and interval; it is a time matrix, not a geographic map.
- Protect the dashboard with authentication before deployment.
