DGP1.eyJ2IjoxLCJyIjoiMjMyMDU4IiwibiI6IkRhd3NvbiBHb25zYWx2ZXMiLCJzIjoxNzk3MjI3Njg2Mzg3LCJhIjp7ImExIjoiMjcyNDUyIiwiYTIiOiI2MzA4MS4wNiIsImE0IjoiNDIuMDclIiwiYTMiOiIxNSIsImE1IjoiTUgyMzE2LTEsXG5NSDI1MjMtMSxcbk1INjEyMS0xLFxuTUg3NTg4LTIsXG5NSDg3MTgtMixcbk1IOTgyMS0zIiwiYTYiOiI2MywwODEuMDYgR0IiLCJhNyI6IjE1In0sInQiOnsiYTUiOls1MzA0NzAwLDUzMjU2MjZdLCJhMSI6WzUzNDMzMzIsNzQyODMyOF0sImEyIjpbNTM1MjgzNSw3MzU0MDM5XSwiYTMiOls1MzYzNDkwLDczNjM0MjNdLCJhNiI6WzcyMDcyMTUsNzIwNzIxNV0sImE3IjpbNzIxOTE1OCw3MjE5MTU4XSwiYTQiOls3MjczMjQyLDcyNzMyNDJdfSwiY3IiOjM1OTIzMDksImciOjc0MzI0NjN9.1gxdnrr

# DigiPlus NOC-3626

Private assessment CSVs are in `data/` and generated local files are in `outputs/`; both are ignored by Git.

## Run

```bash
cd ~/Desktop/noc-3626
.venv/bin/python -m pipeline.processor --workers 4
.venv/bin/uvicorn backend.server:app --reload
```

Open http://127.0.0.1:8000. The console shows incidents, a selectable 480-cell interval map, and sleeping-cell evidence. Every API response has `handover_ref: "NOC-3626"`.

## Method

The CSV is read in bounded 10,000-row chunks. One or four parser workers validate chunks while SQLite keeps the largest `ingest_seq` for each `(cell_id, ts)`, which is safe for late arrivals. Counter deltas are chronological per cell; first readings are zero and decreases are resets. Missing rows never mean down.

Cell outages require two adjacent, present zero-availability readings. Same-site overlapping outages merge; a maintenance classification requires full containment after IST-to-UTC conversion. Decommissioned-at values are retained in the derived data so post-decommission silence is not presented as an outage.

## Finding

The actual data reverses the supplied PRB rule: BRAVO is already percentage-scaled and CHARLIE is a 0–1 ratio, multiplied by 100.

## Benchmark

1 worker: 19,596 rows/s; 4 workers: 20,140 rows/s. SQLite writes limit the parallel gain.

## Pending

The change request was not supplied, so A6/A7 and the final receipt are deliberately pending. Do not submit preliminary output as final answers.
