"""Streaming NOC-3626 processor with incremental late-row support."""
from __future__ import annotations

import argparse
import csv
import json
import sqlite3
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path

UTC = timezone.utc
IST = timezone(timedelta(hours=5, minutes=30))
STEP = timedelta(minutes=5)
REF = "NOC-3626"
FIELDS = (
    "ingest_seq", "ts", "cell_id", "dl_bytes_total", "prb_util",
    "rrc_conn", "drop_calls", "call_attempts", "avail_sec",
)
SCHEMA = """
CREATE TABLE stage(ingest_seq INTEGER,ts TEXT,cell_id TEXT,dl_bytes_total INTEGER,
 prb_util REAL,rrc_conn INTEGER,drop_calls INTEGER,call_attempts INTEGER,avail_sec INTEGER);
CREATE TABLE readings(ingest_seq INTEGER NOT NULL,ts TEXT NOT NULL,cell_id TEXT NOT NULL,
 dl_bytes_total INTEGER NOT NULL,prb_util REAL,rrc_conn INTEGER,drop_calls INTEGER,
 call_attempts INTEGER,avail_sec INTEGER,PRIMARY KEY(cell_id,ts));
CREATE INDEX readings_cell_ts ON readings(cell_id,ts);
CREATE TABLE derived(ingest_seq INTEGER,ts TEXT,cell_id TEXT,site_id TEXT,cluster TEXT,
 vendor TEXT,decommissioned_at TEXT,avail_sec INTEGER,delta INTEGER,prb_percent REAL,
 first_reading INTEGER,PRIMARY KEY(cell_id,ts));
CREATE INDEX derived_site_ts ON derived(site_id,ts);
"""
UPSERT = """
INSERT INTO readings
SELECT * FROM stage WHERE 1
ON CONFLICT(cell_id,ts) DO UPDATE SET
 ingest_seq=excluded.ingest_seq,
 dl_bytes_total=excluded.dl_bytes_total,
 prb_util=excluded.prb_util,
 rrc_conn=excluded.rrc_conn,
 drop_calls=excluded.drop_calls,
 call_attempts=excluded.call_attempts,
 avail_sec=excluded.avail_sec
WHERE excluded.ingest_seq>readings.ingest_seq
"""


def stamp(value):
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if not parsed.tzinfo:
        raise ValueError(f"timezone missing: {value}")
    return parsed.astimezone(UTC)


def iso(value):
    return value.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def chunks(path, size):
    with path.open(newline="", encoding="utf8") as handle:
        reader = csv.DictReader(handle)
        if tuple(reader.fieldnames or ()) != FIELDS:
            raise ValueError(f"Unexpected KPI columns in {path}")
        while True:
            batch = []
            for _ in range(size):
                try:
                    batch.append(next(reader))
                except StopIteration:
                    break
            if not batch:
                return
            yield batch


def parse(rows):
    try:
        return [
            (
                int(row["ingest_seq"]), iso(stamp(row["ts"])), row["cell_id"],
                int(row["dl_bytes_total"]),
                float(row["prb_util"]) if row["prb_util"] else None,
                int(row["rrc_conn"]), int(row["drop_calls"]),
                int(row["call_attempts"]), int(row["avail_sec"]),
            )
            for row in rows
        ]
    except (KeyError, ValueError, TypeError) as exc:
        raise ValueError(f"Bad KPI row: {row}") from exc


def ingest(path, db, workers, size):
    """Initial full ingestion. This intentionally creates a fresh database."""
    if workers not in (1, 4):
        raise ValueError("workers must be 1 or 4")
    if db.exists():
        db.unlink()
    db.parent.mkdir(parents=True, exist_ok=True)
    seen = 0
    with sqlite3.connect(db) as conn, ThreadPoolExecutor(max_workers=workers) as pool:
        conn.executescript(SCHEMA)
        batch = []
        for chunk in chunks(path, size):
            batch.append(chunk)
            if len(batch) < workers:
                continue
            for parsed in pool.map(parse, batch):
                conn.executemany("INSERT INTO stage VALUES(?,?,?,?,?,?,?,?,?)", parsed)
                seen += len(parsed)
            conn.execute(UPSERT)
            conn.execute("DELETE FROM stage")
            conn.commit()
            batch = []
        for parsed in pool.map(parse, batch):
            conn.executemany("INSERT INTO stage VALUES(?,?,?,?,?,?,?,?,?)", parsed)
            seen += len(parsed)
        if batch:
            conn.execute(UPSERT)
            conn.execute("DELETE FROM stage")
            conn.commit()
        clean = conn.execute("SELECT count(*) FROM readings").fetchone()[0]
    return seen, clean


def ingest_late(path, db, workers, size):
    """Merge a late feed into an existing database without deleting it."""
    if workers not in (1, 4):
        raise ValueError("workers must be 1 or 4")
    if not db.exists():
        raise FileNotFoundError(f"Existing database not found: {db}")
    affected = set()
    seen = 0
    with sqlite3.connect(db) as conn, ThreadPoolExecutor(max_workers=workers) as pool:
        tables = {
            row[0] for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            )
        }
        if not {"readings", "derived", "stage"}.issubset(tables):
            raise RuntimeError("Database is missing required NOC tables")
        for chunk in chunks(path, size):
            parsed = list(pool.map(parse, [chunk]))[0]
            conn.executemany("INSERT INTO stage VALUES(?,?,?,?,?,?,?,?,?)", parsed)
            affected.update(row[2] for row in parsed)
            seen += len(parsed)
            conn.execute(UPSERT)
            conn.execute("DELETE FROM stage")
            conn.commit()
    return seen, affected


def cells(path):
    with path.open(newline="", encoding="utf8") as handle:
        result = {row["cell_id"]: row for row in csv.DictReader(handle)}
    if len(result) != 480:
        raise ValueError(f"Expected 480 cells, found {len(result)}")
    return result


def maintenance(path):
    result = {}
    with path.open(newline="", encoding="utf8") as handle:
        for row in csv.DictReader(handle):
            start = datetime.strptime(row["start_ist"], "%Y-%m-%d %H:%M")
            end = datetime.strptime(row["end_ist"], "%Y-%m-%d %H:%M")
            start = start.replace(tzinfo=IST).astimezone(UTC)
            end = end.replace(tzinfo=IST).astimezone(UTC)
            if end <= start:
                raise ValueError("Bad maintenance window")
            result.setdefault(row["site_id"], []).append((start, end))
    return result


def vendor_factors(conn, meta):
    maxima = {}
    for cell_id, maximum in conn.execute(
        "SELECT cell_id,max(prb_util) FROM readings "
        "WHERE prb_util IS NOT NULL GROUP BY cell_id"
    ):
        vendor = meta[cell_id]["vendor"]
        maxima[vendor] = max(maxima.get(vendor, 0), maximum)
    return {vendor: (100 if maximum <= 1 else 1)
            for vendor, maximum in maxima.items()}


def derive_full(db, meta):
    """Build all derived rows for the initial full run."""
    with sqlite3.connect(db) as conn:
        factors = vendor_factors(conn, meta)
        conn.execute("DELETE FROM derived")
        last = {}
        batch = []
        query = conn.execute(
            "SELECT ingest_seq,ts,cell_id,dl_bytes_total,prb_util,avail_sec "
            "FROM readings ORDER BY cell_id,ts"
        )
        for ingest_seq, ts, cell_id, total, prb, avail in query:
            if cell_id not in meta:
                raise ValueError(f"Unknown cell {cell_id}")
            info = meta[cell_id]
            first = cell_id not in last
            delta = 0 if first else total - last[cell_id]
            if delta < 0:
                delta = total
            last[cell_id] = total
            batch.append((
                ingest_seq, ts, cell_id, info["site_id"], info["cluster"],
                info["vendor"], info["decommissioned_at"] or None, avail,
                delta, None if prb is None else prb * factors[info["vendor"]],
                int(first),
            ))
            if len(batch) >= 10000:
                conn.executemany(
                    "INSERT INTO derived VALUES(?,?,?,?,?,?,?,?,?,?,?)", batch
                )
                batch = []
        if batch:
            conn.executemany(
                "INSERT INTO derived VALUES(?,?,?,?,?,?,?,?,?,?,?)", batch
            )
        conn.commit()
        return factors


def derive_affected(db, meta, affected):
    """Recalculate complete chronological histories only for changed cells."""
    with sqlite3.connect(db) as conn:
        factors = vendor_factors(conn, meta)
        for cell_id in sorted(affected):
            if cell_id not in meta:
                raise ValueError(f"Unknown cell {cell_id}")
            info = meta[cell_id]
            conn.execute("DELETE FROM derived WHERE cell_id=?", (cell_id,))
            previous = None
            batch = []
            rows = conn.execute(
                "SELECT ingest_seq,ts,dl_bytes_total,prb_util,avail_sec "
                "FROM readings WHERE cell_id=? ORDER BY ts", (cell_id,)
            )
            for ingest_seq, ts, total, prb, avail in rows:
                first = previous is None
                delta = 0 if first else total - previous
                if delta < 0:
                    delta = total
                previous = total
                batch.append((
                    ingest_seq, ts, cell_id, info["site_id"], info["cluster"],
                    info["vendor"], info["decommissioned_at"] or None, avail,
                    delta, None if prb is None else prb * factors[info["vendor"]],
                    int(first),
                ))
            if batch:
                conn.executemany(
                    "INSERT INTO derived VALUES(?,?,?,?,?,?,?,?,?,?,?)", batch
                )

        # A late PRB value can change a vendor's scale inference. Keep every
        # derived PRB value consistent with the newly measured vendor factor.
        for vendor, factor in factors.items():
            conn.execute(
                """UPDATE derived SET prb_percent=(
                     SELECT CASE WHEN readings.prb_util IS NULL THEN NULL
                                 ELSE readings.prb_util * ? END
                     FROM readings
                     WHERE readings.cell_id=derived.cell_id AND readings.ts=derived.ts
                   ) WHERE vendor=?""",
                (factor, vendor),
            )
        conn.commit()
        return factors


def csv_rows(path, fields, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)


def outages(conn, required_intervals=2):
    result = []
    run = []
    prior = None
    active = None

    def flush():
        if len(run) >= required_intervals:
            result.append((
                run[0][1], {active}, stamp(run[0][2]),
                stamp(run[-1][2]) + STEP,
            ))

    for cell_id, site_id, ts, avail in conn.execute(
        "SELECT cell_id,site_id,ts,avail_sec FROM derived ORDER BY cell_id,ts"
    ):
        now = stamp(ts)
        if cell_id != active:
            flush()
            active = cell_id
            run = []
            prior = None
        if avail == 0 and (prior is None or now == prior + STEP):
            run.append((cell_id, site_id, ts))
        else:
            flush()
            run = [(cell_id, site_id, ts)] if avail == 0 else []
        prior = now
    flush()
    return result


def incidents(raw, windows):
    grouped = {}
    for site_id, cell_ids, start, end in raw:
        grouped.setdefault(site_id, []).append((cell_ids, start, end))
    result = []
    for site_id, records in grouped.items():
        merged = []
        for cell_ids, start, end in sorted(records, key=lambda item: item[1]):
            if merged and start < merged[-1][2]:
                merged[-1] = (
                    merged[-1][0] | cell_ids,
                    merged[-1][1],
                    max(end, merged[-1][2]),
                )
            else:
                merged.append((cell_ids, start, end))
        for cell_ids, start, end in merged:
            planned = any(
                window_start <= start and end <= window_end
                for window_start, window_end in windows.get(site_id, [])
            )
            result.append({
                "site_id": site_id,
                "start_utc": iso(start),
                "end_utc": iso(end),
                "duration_minutes": int((end - start).total_seconds() / 60),
                "affected_cell_count": len(cell_ids),
                "affected_cells": ";".join(sorted(cell_ids)),
                "classification": "planned" if planned else "unplanned",
            })
    return sorted(result, key=lambda row: (row["start_utc"], row["site_id"]))


def sleeping(conn, output_dir):
    query = """
    SELECT d2.cell_id,d2.site_id,d2.ts,d1.ts
    FROM derived d2 JOIN derived d1
      ON d1.cell_id=d2.cell_id AND substr(d1.ts,12,5)=substr(d2.ts,12,5)
    WHERE d2.ts>='2026-12-08T00:00:00Z'
      AND d2.first_reading=0 AND d2.avail_sec>0 AND d2.delta=0
      AND d1.ts<'2026-12-08T00:00:00Z'
      AND d1.avail_sec>0 AND d1.delta>0
    ORDER BY d2.cell_id,d2.ts
    """
    found = {}
    for row in conn.execute(query):
        found.setdefault(row[0], []).append(row)
    suspects = sorted(cell_id for cell_id, rows in found.items() if len(rows) >= 12)
    csv_rows(
        output_dir / "sleeping_suspects.csv",
        ["cell_id", "site_id", "zero_traffic_busy_intervals",
         "first_candidate_utc", "day1_comparison_utc", "evidence"],
        [{
            "cell_id": cell_id,
            "site_id": found[cell_id][0][1],
            "zero_traffic_busy_intervals": len(found[cell_id]),
            "first_candidate_utc": found[cell_id][0][2],
            "day1_comparison_utc": found[cell_id][0][3],
            "evidence": "available on day 2 with zero traffic in >=12 intervals whose day-1 time had traffic",
        } for cell_id in suspects],
    )
    return suspects


def write_outputs(db, meta, project, output_dir, input_rows, clean, factors,
                  a6=None, a7=None, change_status="pending: change request not applied",
                  incident_intervals=2):
    with sqlite3.connect(db) as conn:
        processed_fields = [
            "ingest_seq", "ts_utc", "cell_id", "site_id", "cluster", "vendor",
            "decommissioned_at", "avail_sec", "dl_bytes_delta",
            "traffic_gb_decimal", "prb_util_percent", "first_reading",
        ]
        processed = (
            dict(zip(processed_fields, row))
            for row in conn.execute(
                """SELECT ingest_seq,ts,cell_id,site_id,cluster,vendor,
                   coalesce(decommissioned_at,''),avail_sec,delta,
                   printf('%.9f',delta/1000000000.0),
                   coalesce(printf('%.6f',prb_percent),''),first_reading
                   FROM derived ORDER BY cell_id,ts"""
            )
        )
        csv_rows(output_dir / "processed_readings.csv", processed_fields, processed)
        incident_rows = incidents(
            outages(conn, required_intervals=incident_intervals),
            maintenance(project / "data/maintenance.csv"),
        )
        csv_rows(
            output_dir / "incidents.csv",
            ["site_id", "start_utc", "end_utc", "duration_minutes",
             "affected_cell_count", "affected_cells", "classification"],
            incident_rows,
        )
        suspects = sleeping(conn, output_dir)
        total, mean = conn.execute(
            "SELECT sum(delta),avg(prb_percent) FROM derived"
        ).fetchone()
        clean_actual = conn.execute("SELECT count(*) FROM readings").fetchone()[0]

    answers = {
        "A1_clean_readings": clean_actual,
        "A2_total_traffic_gb": round(total / 1e9, 2),
        "A3_unplanned_incidents": sum(
            row["classification"] == "unplanned" for row in incident_rows
        ),
        "A4_mean_prb_percent": round(mean, 2) if mean is not None else None,
        "A5_sleeping_cells": suspects,
        "A6_total_traffic_after_change_gb": a6,
        "A7_unplanned_incidents_after_change": a7,
        "change_request_status": change_status,
    }
    report = {
        "handover_ref": REF,
        "input_rows": input_rows,
        "clean_readings": clean_actual,
        "cells": len(meta),
        "prb_multiplier_by_vendor": factors,
        "answers": answers,
    }
    output_dir.mkdir(parents=True, exist_ok=True)
    (output_dir / "results.json").write_text(
        json.dumps(report, indent=2) + "\n", encoding="utf8"
    )
    return report


def run(project, workers, db, output_dir, size):
    output_dir.mkdir(parents=True, exist_ok=True)
    input_rows, clean = ingest(project / "data/kpi_5min.csv", db, workers, size)
    meta = cells(project / "data/cells.csv")
    factors = derive_full(db, meta)
    return write_outputs(
        db, meta, project, output_dir, input_rows, clean, factors,
        change_status="pending: change request not applied",
        incident_intervals=2,
    )


def apply_change(project, workers, db, output_dir, size):
    """Apply only the late CSV to the existing DB, then calculate A6/A7."""
    meta = cells(project / "data/cells.csv")
    late_path = project / "data/kpi_late.csv"
    if not late_path.exists():
        raise FileNotFoundError(f"Late file not found: {late_path}")

    late_rows, affected = ingest_late(late_path, db, workers, size)
    factors = derive_affected(db, meta, affected)

    # A6 uses the refreshed chronological counter deltas. A7 uses the
    # requested three consecutive zero-availability intervals.
    report = write_outputs(
        db, meta, project, output_dir,
        input_rows=late_rows,
        clean=None,
        factors=factors,
        incident_intervals=3,
        change_status=f"applied: merged {late_rows} late rows; recalculated {len(affected)} affected cells; incident threshold is 3 consecutive intervals",
    )
    report["answers"]["A6_total_traffic_after_change_gb"] = report["answers"]["A2_total_traffic_gb"]
    report["answers"]["A7_unplanned_incidents_after_change"] = report["answers"]["A3_unplanned_incidents"]
    (output_dir / "results.json").write_text(
        json.dumps(report, indent=2) + "\n", encoding="utf8"
    )
    return report


def benchmark(project, size):
    with tempfile.TemporaryDirectory(prefix="noc-bench-") as directory:
        for workers in (1, 4):
            start = time.perf_counter()
            report = run(
                project, workers, Path(directory) / f"{workers}.db",
                Path(directory) / str(workers), size,
            )
            elapsed = time.perf_counter() - start
            print(
                f"workers={workers} elapsed_seconds={elapsed:.3f} "
                f"rows_per_second={report['input_rows']/elapsed:.0f}"
            )


def main():
    project = Path(__file__).resolve().parents[1]
    parser = argparse.ArgumentParser()
    parser.add_argument("--workers", type=int, choices=(1, 4), default=4)
    parser.add_argument("--chunk-size", type=int, default=10000)
    parser.add_argument("--db", type=Path, default=project / "outputs/noc-3626.sqlite")
    parser.add_argument("--output-dir", type=Path, default=project / "outputs")
    parser.add_argument("--benchmark", action="store_true")
    parser.add_argument(
        "--apply-change", action="store_true",
        help="merge data/kpi_late.csv into the existing database and apply the 3-interval rule",
    )
    args = parser.parse_args()
    if args.chunk_size < 1:
        parser.error("--chunk-size must be positive")
    if args.benchmark and args.apply_change:
        parser.error("--benchmark and --apply-change cannot be combined")
    if args.benchmark:
        benchmark(project, args.chunk_size)
    elif args.apply_change:
        print(json.dumps(
            apply_change(project, args.workers, args.db, args.output_dir, args.chunk_size),
            indent=2,
        ))
    else:
        print(json.dumps(
            run(project, args.workers, args.db, args.output_dir, args.chunk_size),
            indent=2,
        ))


if __name__ == "__main__":
    main()
