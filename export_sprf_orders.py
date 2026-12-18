"""Export SPRF submitted-order headers (Order# + DO No) to a CSV.

Dec-18 user ask: pull November-December SPRF Order# and DO numbers
out for a review.  Generic enough to reuse monthly -- --from and
--to override the default (current Nov 1 .. Dec 31) and pick any
date range.

Columns in the output CSV:
    submitted_at, order_no, sd_no (= DO No), status_sap,
    sold_to, sold_to_name, submitted_by_bde

status_sap meaning (from the CS flip on the orders list):
    Y  SAP DO entered  (CS has flipped the flag -- sd_no normally
                        carries one or more DO numbers)
    N  pending in CS   (no DO entered yet)
    R  rejected by MGMT
    anything else is a draft or special marker.

Usage
-----
    python export_sprf_orders.py
        # defaults: current-year Nov 1 .. Dec 31, writes
        # sprf_orders_YYYYMMDD_HHMM.csv in the working directory

    python export_sprf_orders.py --from 2026-11-01 --to 2026-12-31
    python export_sprf_orders.py --out "D:/exports/sprf_oct.csv"
    python export_sprf_orders.py --only-with-do
        # keep only rows where sd_no (DO No) is non-empty

Env (reuses app.py's DB_* vars):
    DB_HOST / DB_PORT / DB_USER / DB_PASS / DB_NAME
"""
from __future__ import annotations

import argparse
import csv
import os
import sys
from datetime import date, datetime

try:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")
except Exception:
    pass


def _connect():
    try:
        import mysql.connector
    except Exception as e:
        print(f"[fatal] mysql.connector import failed: {e}", file=sys.stderr)
        sys.exit(1)
    # dotenv is optional -- the operator PC loads .env at app startup,
    # but a one-off manual run from a bare PowerShell may not have it.
    try:
        from dotenv import load_dotenv
        load_dotenv()
    except Exception:
        pass
    cfg = {
        "host": os.getenv("DB_HOST", "127.0.0.1"),
        "port": int(os.getenv("DB_PORT", "3306")),
        "user": os.getenv("DB_USER", "root"),
        "password": os.getenv("DB_PASS", ""),
        "database": os.getenv("DB_NAME", "my_new_database"),
    }
    return mysql.connector.connect(**cfg)


def _parse_date(s: str) -> date:
    s = (s or "").strip()
    for fmt in ("%Y-%m-%d", "%Y/%m/%d", "%d/%m/%Y", "%d-%m-%Y"):
        try:
            return datetime.strptime(s, fmt).date()
        except ValueError:
            continue
    raise SystemExit(f"[fatal] cannot parse date '{s}'. "
                     f"Use YYYY-MM-DD.")


def main() -> int:
    this_year = date.today().year
    default_from = date(this_year, 11, 1).isoformat()
    default_to   = date(this_year, 12, 31).isoformat()

    ap = argparse.ArgumentParser(
        description="Export SPRF submitted-order headers "
                    "(Order# + DO No) over a date range to CSV.")
    ap.add_argument("--from", dest="date_from", default=default_from,
                    help=f"Start date inclusive (default: {default_from})")
    ap.add_argument("--to",   dest="date_to",   default=default_to,
                    help=f"End date inclusive   (default: {default_to})")
    ap.add_argument("--out",  default="",
                    help="Output CSV path (default: "
                         "sprf_orders_<YYYYMMDD_HHMM>.csv in cwd).")
    ap.add_argument("--only-with-do", action="store_true",
                    help="Keep only rows whose sd_no (DO No) is non-"
                         "empty, i.e. CS has already entered the SAP DO.")
    args = ap.parse_args()

    d_from = _parse_date(args.date_from)
    d_to   = _parse_date(args.date_to)
    if d_to < d_from:
        print(f"[fatal] --to ({d_to}) is before --from ({d_from})",
              file=sys.stderr)
        return 2

    # Build the output path.  Explicit --out wins; otherwise stamp one
    # into the working directory so repeated runs don't overwrite.
    out_path = args.out.strip()
    if not out_path:
        stamp = datetime.now().strftime("%Y%m%d_%H%M")
        out_path = f"sprf_orders_{stamp}.csv"

    # NB: the submitted_at DATETIME is kept in Sydney local time by the
    # orchestrator, so a plain date-range comparison is correct for
    # the operator's "November-December" slice without timezone math.
    #   >=  d_from 00:00:00
    #   <   d_to+1 00:00:00  (so d_to is inclusive end-of-day)
    sql = (
        "SELECT submitted_at, order_no, sd_no, status_sap, "
        "       sold_to, sold_to_name, submitted_by_bde "
        "FROM submitted_orders "
        "WHERE submitted_at >= %s "
        "  AND submitted_at <  DATE_ADD(%s, INTERVAL 1 DAY) "
        "ORDER BY submitted_at"
    )

    conn = _connect()
    cur  = conn.cursor(dictionary=True)
    try:
        cur.execute(sql, (d_from.isoformat(), d_to.isoformat()))
        rows = cur.fetchall() or []
    finally:
        try: cur.close()
        except Exception: pass
        try: conn.close()
        except Exception: pass

    if args.only_with_do:
        rows = [r for r in rows if (r.get("sd_no") or "").strip()]

    print(f"[sprf_export] window : {d_from.isoformat()} .. {d_to.isoformat()}")
    print(f"[sprf_export] rows   : {len(rows):,}")
    if rows:
        _by_status = {}
        for r in rows:
            st = (r.get("status_sap") or "").strip() or "(blank)"
            _by_status[st] = _by_status.get(st, 0) + 1
        print(f"[sprf_export] status : {_by_status}")

    HEAD = ["submitted_at", "order_no", "sd_no", "status_sap",
            "sold_to", "sold_to_name", "submitted_by_bde"]
    with open(out_path, "w", newline="", encoding="utf-8-sig") as f:
        w = csv.DictWriter(f, fieldnames=HEAD, extrasaction="ignore")
        w.writeheader()
        for r in rows:
            # DATETIME → string so csv.writer handles it.
            if r.get("submitted_at") is not None:
                r["submitted_at"] = r["submitted_at"].strftime(
                    "%Y-%m-%d %H:%M:%S")
            w.writerow(r)

    print(f"[sprf_export] wrote  : {os.path.abspath(out_path)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
