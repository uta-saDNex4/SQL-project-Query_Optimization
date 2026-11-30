"""Terminal Backup CLI Demo Runner for Chapter 19: Query Optimization.

Reuses PRESETS and benchmark functions from demo_server.py so terminal output
stays 100% consistent with the interactive web demo.
"""

from __future__ import annotations

import argparse
import os
import sys

DEMO_DIR = os.path.dirname(os.path.abspath(__file__))
if DEMO_DIR not in sys.path:
    sys.path.insert(0, DEMO_DIR)

from demo_server import PRESETS, get_catalog_stats, run_preset_pair  # noqa: E402
from setup_db import DB_PATH, build_database  # noqa: E402


def _format_plan(plan_steps: list[dict]) -> str:
    return "\n".join(f"      - {step['detail']}" for step in plan_steps)


def run_all_benchmarks(preset_filter: str | None = None, show_catalog: bool = False) -> int:
    if not os.path.exists(DB_PATH):
        print("Building company_ch19.db first...")
        build_database(DB_PATH)

    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")

    print("=" * 92)
    print(" DEMO CHƯƠNG 19 (CLI MODE) — XỬ LÝ & TỐI ƯU HÓA TRUY VẤN")
    print(" Lược đồ COMPANY (Elmasri & Navathe) | SQLite Query Planner (Warm Buffer Pool)")
    print("=" * 92)

    if show_catalog:
        cat = get_catalog_stats(DB_PATH)
        print(f"\n[Catalog] DB Size: {cat['db_size_mb']} MB | SQLite: {cat['sqlite_version']} | Triggers: {len(cat['triggers'])}")
        for tbl in cat["tables"]:
            print(f"  - {tbl['table']:<18} : {tbl['rows']:>10,} dòng")
        print("  Salary Histogram (Hình 19.4):")
        for b in cat["salary_histogram"]:
            print(f"    * {b['bucket']:<14} : {b['count']:>7,} dòng")

    selected = [p for p in PRESETS if preset_filter is None or p["id"] == preset_filter]
    if not selected:
        print(f"Không tìm thấy preset '{preset_filter}'. Danh sách ID:")
        for p in PRESETS:
            print(f"  - {p['id']}")
        return 1

    summary_rows = []
    for p in selected:
        res = run_preset_pair(p["id"], DB_PATH)
        bad, good = res["bad"], res["good"]
        print(f"\n[{p['section']}] {p['title']}")
        print(f"  Before ({p['bad_label']}): {bad['elapsed_ms']:.2f} ms | rows={bad['row_count']:,}")
        print(_format_plan(bad["plan"]))
        print(f"  After  ({p['good_label']}): {good['elapsed_ms']:.2f} ms | rows={good['row_count']:,}")
        print(_format_plan(good["plan"]))
        if res["expect_diff"]:
            b_val = bad["rows"][0][0] if bad["rows"] else bad["row_count"]
            g_val = good["rows"][0][0] if good["rows"] else good["row_count"]
            status_str = f"Trap:{b_val}!= {g_val}"
            print(f"  => Speedup: {res['speedup']}x | Semantic Trap: Wrong JOIN={b_val:,} vs Semi-Join={g_val:,}")
        else:
            status_str = "Match" if res["row_match"] else "DIFF"
            print(f"  => Speedup: {res['speedup']}x nhanh hơn | Kết quả khớp: {res['row_match']}")
        summary_rows.append((p["id"], p["section"], bad["elapsed_ms"], good["elapsed_ms"], res["speedup"], status_str))

    print("\n" + "=" * 92)
    print(f"{'Scenario ID':<22} {'Mục sách':<22} {'Before(ms)':>10} {'After(ms)':>10} {'Speedup':>9} {'Status':>14}")
    print("-" * 92)
    for pid, sec, b_ms, g_ms, spd, status in summary_rows:
        print(f"{pid:<22} {sec:<22} {b_ms:>10.2f} {g_ms:>10.2f} {spd:>8.2f}x {status:>14}")
    print("=" * 92)
    return 0


def main() -> None:
    parser = argparse.ArgumentParser(description="Run Chapter 19 Query Optimization CLI demo")
    parser.add_argument("--preset", type=str, default=None, help="Run a single preset id")
    parser.add_argument("--catalog", action="store_true", help="Print table counts, triggers, and Salary histogram")
    args = parser.parse_args()
    raise SystemExit(run_all_benchmarks(preset_filter=args.preset, show_catalog=args.catalog))


if __name__ == "__main__":
    main()
