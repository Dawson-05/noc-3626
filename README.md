# DigiPlus NOC-3626

Private assessment CSVs are stored in `data/` and generated local files in `outputs/`. Both directories are excluded from Git.

## Run

```bash
cd ~/Desktop/noc-3626
.venv/bin/python -m pipeline.processor --workers 4 --apply-change
.venv/bin/uvicorn backend.server:app --reload
```

Open http://127.0.0.1:8000 to access the dashboard.

The dashboard displays incidents, a selectable 480-cell interval map, and sleeping-cell evidence. API responses include `handover_ref: "NOC-3626"`.

## Method

- CSV data is processed in bounded 10,000-row chunks.
- Parser workers validate incoming chunks.
- SQLite retains the latest `ingest_seq` for each `(cell_id, ts)` to handle late and duplicate records.
- Counter deltas are calculated chronologically for each cell.
- First readings are treated as zero, and counter decreases are handled as resets.
- Missing readings are not automatically classified as outages.
- Unplanned cell outages require three consecutive intervals.
- Same-site overlapping outages are merged.
- Maintenance classification uses full containment after IST-to-UTC conversion.
- Decommissioned cells are handled separately.

## Data Finding

The actual data contradicts the supplied PRB scaling rule:
- BRAVO is already percentage-scaled.
- CHARLIE uses a 0–1 ratio and must be multiplied by 100.

## Change Request

The change request was applied successfully:
- 112 late rows merged.
- 40 affected cells recalculated.
- Unplanned incident threshold updated to three consecutive intervals.

## Final Results

- A1: 272452 clean readings
- A2: 63081.06 GB total traffic
- A3: 15 unplanned incidents
- A4: 42.07% mean PRB utilization
- A6: 63081.06 GB after change
- A7: 15 unplanned incidents after change