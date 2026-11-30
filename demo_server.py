"""Interactive Web Demo Server for Database Systems Chapter 19: Query Optimization.

Zero-dependency Python 3.14 standard library server (http.server + sqlite3)
shuffling live EXPLAIN QUERY PLAN outputs, warmed-cache execution latencies,
visual Before/After comparison charts, catalog statistics, histograms, and
incremental-maintenance triggers on the scaled COMPANY database.
"""

from __future__ import annotations

import argparse
import functools
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import re
import sqlite3
import sys
import threading
import time
import urllib.parse
import webbrowser
from typing import Any

DEMO_DIR = os.path.dirname(os.path.abspath(__file__))
if DEMO_DIR not in sys.path:
    sys.path.insert(0, DEMO_DIR)

from setup_db import DB_PATH, build_database  # noqa: E402

PORT_DEFAULT = 8019
DEFAULT_TIMEOUT_SEC = 4.0


class QueryTimeoutError(RuntimeError):
    """Raised when a read-only SQLite query exceeds the execution timeout."""


PRESETS: list[dict[str, Any]] = [
    {
        "id": "heuristic_aquarius",
        "section": "Mục 19.1 / Hình 19.2",
        "title": "1. Heuristic Query Tree ('Aquarius' + Bdate)",
        "summary": (
            "Đẩy phép chọn Pname='Aquarius' xuống trước khi nối giúp thu gọn 2.000 dự án thành 1 dòng, "
            "tránh quét toàn bộ 100k EMPLOYEE (Bdate > '1957-12-31') rồi lặp sang 200k WORKS_ON."
        ),
        "bad_label": "Cây thô chưa tối ưu (EMPLOYEE -> WORKS_ON -> PROJECT)",
        "bad_sql": (
            "SELECT E.Lname, E.Fname, E.Bdate\n"
            "FROM EMPLOYEE E\n"
            "CROSS JOIN WORKS_ON W\n"
            "CROSS JOIN PROJECT P\n"
            "WHERE P.Pname = 'Aquarius'\n"
            "  AND P.Pnumber = W.Pno\n"
            "  AND W.Essn = E.Ssn\n"
            "  AND E.Bdate > '1957-12-31'\n"
            "ORDER BY E.Ssn;"
        ),
        "good_label": "Cây Heuristic (PROJECT -> WORKS_ON -> EMPLOYEE)",
        "good_sql": (
            "SELECT E.Lname, E.Fname, E.Bdate\n"
            "FROM PROJECT P\n"
            "JOIN WORKS_ON W ON P.Pnumber = W.Pno\n"
            "JOIN EMPLOYEE E ON W.Essn = E.Ssn\n"
            "WHERE P.Pname = 'Aquarius'\n"
            "  AND E.Bdate > '1957-12-31'\n"
            "ORDER BY E.Ssn;"
        ),
        "takeaway": (
            "Lưu ý mô phỏng: SQLite không có cờ tắt join-reordering nên vế trái dùng CROSS JOIN để "
            "cố định thứ tự cây ngây thơ (E -> W -> P) như trước tối ưu đại số quan hệ (Hình 19.2), "
            "khớp đầy đủ cả điều kiện E.Bdate > '1957-12-31' trong giáo trình."
        ),
    },
    {
        "id": "subquery_unnesting",
        "section": "Mục 19.2.2",
        "title": "2. Subquery Unnesting (EXISTS -> Join phẳng)",
        "summary": (
            "Làm phẳng truy vấn con EXISTS tương quan giúp bộ tối ưu xuất phát từ chỉ mục "
            "idx_dept_zip (Zipcode='30332') thay vì lặp lại truy vấn con cho từng nhân viên."
        ),
        "bad_label": "EXISTS tương quan (Quét 100k EMPLOYEE)",
        "bad_sql": (
            "SELECT E.Ssn, E.Lname, E.Salary\n"
            "FROM EMPLOYEE E\n"
            "WHERE EXISTS (\n"
            "  SELECT 1\n"
            "  FROM DEPARTMENT D\n"
            "  WHERE D.Dnumber = E.Dno\n"
            "    AND D.Zipcode = '30332'\n"
            ");"
        ),
        "good_label": "Unnested Join (Đi từ idx_dept_zip -> idx_emp_dno)",
        "good_sql": (
            "SELECT E.Ssn, E.Lname, E.Salary\n"
            "FROM DEPARTMENT D\n"
            "JOIN EMPLOYEE E ON D.Dnumber = E.Dno\n"
            "WHERE D.Zipcode = '30332';"
        ),
        "takeaway": (
            "EXPLAIN cho thấy vế trái chạy CORRELATED SCALAR SUBQUERY 1 trên từng dòng của 100k EMPLOYEE. "
            "Khi unnest thành Join phẳng, DBMS tra đúng 1 phòng ban qua idx_dept_zip rồi lấy 787 nhân viên."
        ),
    },
    {
        "id": "semijoin_trap",
        "section": "Mục 19.2.2 — Query Q(SJ)",
        "title": "3. Bẫy Semi-Join khi khử EXISTS (Sai kết quả!)",
        "summary": (
            "Bài toán: Đếm số PHÒNG BAN có ít nhất 1 nhân viên lương > 200.000. Nếu khử EXISTS cẩu thả "
            "thành INNER JOIN thường (không có DISTINCT/Semi-Join), kết quả bị nhân bản sai lệch nghiêm trọng!"
        ),
        "bad_label": "Unnest SAI thành INNER JOIN (Bị trùng dòng!)",
        "bad_sql": (
            "SELECT COUNT(*) AS Matched_Departments\n"
            "FROM DEPARTMENT D\n"
            "JOIN EMPLOYEE E ON D.Dnumber = E.Dno\n"
            "WHERE E.Salary > 200000;"
        ),
        "good_label": "Chuẩn Semi-Join (EXISTS dừng ngay khi gặp 1 dòng)",
        "good_sql": (
            "SELECT COUNT(*) AS Matched_Departments\n"
            "FROM DEPARTMENT D\n"
            "WHERE EXISTS (\n"
            "  SELECT 1\n"
            "  FROM EMPLOYEE E\n"
            "  WHERE E.Dno = D.Dnumber\n"
            "    AND E.Salary > 200000\n"
            ");"
        ),
        "expect_diff": True,
        "takeaway": (
            "CẢNH BÁO NGỮ NGHĨA (Mục 19.2.2): INNER JOIN đếm ra 6.939 dòng (sai vì lặp theo từng nhân viên), "
            "trong khi Semi-Join (EXISTS) trả về đúng 125 phòng ban và nhanh hơn vì dừng sớm ngay ở nhân viên đầu tiên!"
        ),
    },
    {
        "id": "view_merging",
        "section": "Mục 19.2.3",
        "title": "4. View Merging & Đẩy chọn vào View GROUP BY",
        "summary": (
            "Nếu thực thi View thống kê theo từng phòng ban trước khi lọc Dno=5, hệ thống phải "
            "vật thể hóa toàn bộ 100k nhân viên; View Merging đẩy WHERE Dno=5 thẳng xuống bảng gốc."
        ),
        "bad_label": "Không gộp View (MATERIALIZE toàn bộ 100k dòng)",
        "bad_sql": (
            "WITH Dept_Summary_View AS MATERIALIZED (\n"
            "  SELECT Dno, COUNT(*) AS Emp_count,\n"
            "         ROUND(AVG(Salary), 2) AS Avg_sal\n"
            "  FROM EMPLOYEE\n"
            "  GROUP BY Dno\n"
            ")\n"
            "SELECT Dno, Emp_count, Avg_sal\n"
            "FROM Dept_Summary_View\n"
            "WHERE Dno = 5;"
        ),
        "good_label": "View Merging (Đẩy WHERE Dno = 5 vào bảng gốc)",
        "good_sql": (
            "SELECT Dno, COUNT(*) AS Emp_count,\n"
            "       ROUND(AVG(Salary), 2) AS Avg_sal\n"
            "FROM EMPLOYEE\n"
            "WHERE Dno = 5\n"
            "GROUP BY Dno;"
        ),
        "takeaway": (
            "MATERIALIZE tạo bảng tạm gom nhóm toàn bộ 125 phòng ban (100k dòng), còn View Merging chỉ "
            "tìm đúng 787 dòng của phòng 5 qua idx_emp_dno — tăng tốc hàng trăm lần!"
        ),
    },
    {
        "id": "op2_low_selectivity",
        "section": "Mục 19.2.4 & 19.3.3",
        "title": "5. OP2 Độ chọn thấp (Dno > 5: S1a vs S6b)",
        "summary": (
            "Khi ~96% số dòng thỏa Dno > 5, đi qua chỉ mục thứ cấp không gom cụm idx_emp_dno "
            "gây ~96k lần nhảy ngẫu nhiên và thua nặng so với quét tuần tự S1a."
        ),
        "bad_label": "Ép dùng chỉ mục phạm vi (S6b: idx_emp_dno)",
        "bad_sql": (
            "SELECT E.Ssn, E.Lname, E.Address, E.Salary\n"
            "FROM EMPLOYEE E INDEXED BY idx_emp_dno\n"
            "WHERE E.Dno > 5;"
        ),
        "good_label": "Quét tuần tự toàn bảng (S1a: NOT INDEXED)",
        "good_sql": (
            "SELECT E.Ssn, E.Lname, E.Address, E.Salary\n"
            "FROM EMPLOYEE E NOT INDEXED\n"
            "WHERE E.Dno > 5;"
        ),
        "takeaway": (
            "SQLite chuẩn không bật STAT4 range histogram nên tự động đoán nhầm Dno > 5 chọn lọc cao và "
            "chọn idx_emp_dno! Đây là lý do Mục 19.3.3 cần Histogram và Mục 19.9.5 cần Plan Hints."
        ),
    },
    {
        "id": "op3_high_selectivity",
        "section": "Mục 19.3.3",
        "title": "6. OP3 Độ chọn cao (Dno = 5: S1a vs S6a)",
        "summary": (
            "Đối chiếu với OP2: khi hệ số chọn SL = 1/125 (~0.8%, ~787 dòng), chính chỉ mục "
            "idx_emp_dno đó chỉ đọc <1% trang dữ liệu và vượt trội hoàn toàn quét tuần tự."
        ),
        "bad_label": "Quét tuần tự toàn bảng (S1a: NOT INDEXED)",
        "bad_sql": (
            "SELECT E.Ssn, E.Lname, E.Address, E.Salary\n"
            "FROM EMPLOYEE E NOT INDEXED\n"
            "WHERE E.Dno = 5;"
        ),
        "good_label": "Chỉ mục B+ Tree thứ cấp (S6a: idx_emp_dno)",
        "good_sql": (
            "SELECT E.Ssn, E.Lname, E.Address, E.Salary\n"
            "FROM EMPLOYEE E INDEXED BY idx_emp_dno\n"
            "WHERE E.Dno = 5;"
        ),
        "takeaway": (
            "Cùng bảng, cùng chỉ mục, đảo ngược người thắng: hiệu quả của chỉ mục phụ thuộc trực tiếp vào "
            "hệ số chọn lọc (Selectivity Factor SL)."
        ),
    },
    {
        "id": "materialized_view",
        "section": "Mục 19.2.4 & 19.4.1",
        "title": "7. Materialized View & Trigger đồng bộ (MV)",
        "summary": (
            "Tính sẵn COUNT, SUM, AVG trong MV_DEPT_SUMMARY thay thế bước quét-gom nhóm 100k EMPLOYEE "
            "bằng phép đọc tức thời 125 dòng; dữ liệu được đồng bộ tự động qua 3 SQLite Triggers."
        ),
        "bad_label": "Tính tổng hợp trực tiếp trên 100k EMPLOYEE",
        "bad_sql": (
            "SELECT D.Dnumber, D.Dname,\n"
            "       COUNT(E.Ssn) AS Emp_count,\n"
            "       SUM(E.Salary) AS Total_sal,\n"
            "       ROUND(AVG(E.Salary), 2) AS Avg_sal\n"
            "FROM DEPARTMENT D\n"
            "JOIN EMPLOYEE E ON D.Dnumber = E.Dno\n"
            "GROUP BY D.Dnumber, D.Dname\n"
            "ORDER BY D.Dnumber;"
        ),
        "good_label": "Viết lại truy vấn đọc MV_DEPT_SUMMARY",
        "good_sql": (
            "SELECT D.Dnumber, D.Dname,\n"
            "       M.Emp_count, M.Total_sal,\n"
            "       ROUND(M.Avg_sal, 2) AS Avg_sal\n"
            "FROM MV_DEPT_SUMMARY M\n"
            "JOIN DEPARTMENT D ON M.Dno = D.Dnumber\n"
            "ORDER BY D.Dnumber;"
        ),
        "takeaway": (
            "CSDL cài sẵn 3 Triggers (AFTER INSERT/UPDATE/DELETE trên EMPLOYEE) để cập nhật tăng dần "
            "(Incremental View Maintenance) cho Emp_count, Total_sal, Avg_sal (xem DDL ở tab Catalog)."
        ),
    },
    {
        "id": "join_ordering_q2",
        "section": "Mục 19.6 — Query Q2",
        "title": "8. Thứ tự phép nối theo chi phí (Q2: Stafford)",
        "summary": (
            "Query Q2 nối PROJECT(Plocation='Stafford'), DEPARTMENT và EMPLOYEE (quản lý). "
            "Bắt đầu từ EMPLOYEE quét 100k dòng; bắt đầu từ PROJECT chỉ chạm đúng 10 dự án."
        ),
        "bad_label": "Cây lệch trái xấu (EMPLOYEE -> DEPARTMENT -> PROJECT)",
        "bad_sql": (
            "SELECT P.Pnumber, P.Dnum, E.Lname, E.Address, E.Bdate\n"
            "FROM EMPLOYEE E\n"
            "CROSS JOIN DEPARTMENT D\n"
            "CROSS JOIN PROJECT P\n"
            "WHERE E.Ssn = D.Mgr_ssn\n"
            "  AND D.Dnumber = P.Dnum\n"
            "  AND P.Plocation = 'Stafford';"
        ),
        "good_label": "Cây Selinger tối ưu (PROJECT -> DEPARTMENT -> EMPLOYEE)",
        "good_sql": (
            "SELECT P.Pnumber, P.Dnum, E.Lname, E.Address, E.Bdate\n"
            "FROM PROJECT P\n"
            "JOIN DEPARTMENT D ON P.Dnum = D.Dnumber\n"
            "JOIN EMPLOYEE E ON D.Mgr_ssn = E.Ssn\n"
            "WHERE P.Plocation = 'Stafford';"
        ),
        "takeaway": (
            "Với 3 quan hệ có 3! = 6 cây lệch trái. Quy hoạch động Selinger loại sớm các nhánh quét "
            "100k EMPLOYEE và chọn P -> D -> E qua idx_proj_ploc."
        ),
    },
    {
        "id": "star_schema",
        "section": "Mục 19.8",
        "title": "9. Star Schema Join (Fact WORKS_ON + Dims)",
        "summary": (
            "Trong lược đồ hình sao (Fact WORKS_ON 200k dòng nối 2 Dimension PROJECT & DEPARTMENT), "
            "lọc các chiều nhỏ trước giúp tránh quét toàn bảng Fact và loại bỏ Temp B-Tree GROUP BY."
        ),
        "bad_label": "Quét bảng Fact WORKS_ON trước (SCAN W + Temp B-Tree)",
        "bad_sql": (
            "SELECT P.Pnumber, D.Dname,\n"
            "       COUNT(*) AS Emp_count,\n"
            "       ROUND(SUM(W.Hours), 1) AS Total_hours\n"
            "FROM WORKS_ON W\n"
            "CROSS JOIN PROJECT P\n"
            "CROSS JOIN DEPARTMENT D\n"
            "WHERE W.Pno = P.Pnumber\n"
            "  AND P.Dnum = D.Dnumber\n"
            "  AND P.Plocation = 'Stafford'\n"
            "  AND D.Zipcode IN ('30001', '30026')\n"
            "GROUP BY P.Pnumber, D.Dname\n"
            "ORDER BY P.Pnumber;"
        ),
        "good_label": "Lọc chiều PROJECT/DEPT trước -> tra Fact qua idx_wo_pno",
        "good_sql": (
            "SELECT P.Pnumber, D.Dname,\n"
            "       COUNT(*) AS Emp_count,\n"
            "       ROUND(SUM(W.Hours), 1) AS Total_hours\n"
            "FROM PROJECT P\n"
            "JOIN DEPARTMENT D ON P.Dnum = D.Dnumber\n"
            "JOIN WORKS_ON W ON W.Pno = P.Pnumber\n"
            "WHERE P.Plocation = 'Stafford'\n"
            "  AND D.Zipcode IN ('30001', '30026')\n"
            "GROUP BY P.Pnumber, D.Dname\n"
            "ORDER BY P.Pnumber;"
        ),
        "takeaway": (
            "Lọc tập hợp khóa Dimension nhỏ trước (tương tự cơ chế Bitmap/Star Join Transformation "
            "Mục 19.8) giúp tra trực tiếp các khối liên quan trên Fact WORKS_ON và bỏ bước TEMP B-TREE GROUP BY."
        ),
    },
    {
        "id": "topk_limit",
        "section": "Mục 19.7.4",
        "title": "10. Top-k Optimization (Salary DESC LIMIT 10)",
        "summary": (
            "Không dùng chỉ mục trên Salary, DBMS phải quét 100k dòng và sắp xếp bằng Temp B-Tree. "
            "Với idx_emp_sal (Salary DESC, Ssn ASC), duyệt tuần tự đầu chỉ mục và dừng sớm đúng 10 dòng đầu tiên."
        ),
        "bad_label": "Quét toàn bảng + Sắp xếp Temp B-Tree (NOT INDEXED)",
        "bad_sql": (
            "SELECT Ssn, Fname, Lname, Salary, Dno\n"
            "FROM EMPLOYEE NOT INDEXED\n"
            "ORDER BY Salary DESC, Ssn ASC\n"
            "LIMIT 10;"
        ),
        "good_label": "Duyệt chỉ mục & Dừng sớm O(k) (idx_emp_sal)",
        "good_sql": (
            "SELECT Ssn, Fname, Lname, Salary, Dno\n"
            "FROM EMPLOYEE INDEXED BY idx_emp_sal\n"
            "ORDER BY Salary DESC, Ssn ASC\n"
            "LIMIT 10;"
        ),
        "takeaway": (
            "Thực thi đường ống (pipelined execution) + chỉ mục giảm dần loại bỏ hoàn toàn toán tử chặn (blocking sort)."
        ),
    },
    {
        "id": "semantic_join_elim",
        "section": "Mục 19.10",
        "title": "11. Semantic Optimization (Khử Join khóa ngoại)",
        "summary": (
            "Dựa vào ràng buộc toàn vẹn WORKS_ON.Essn -> EMPLOYEE.Ssn và truy vấn không chọn cột nào "
            "của EMPLOYEE, bước nối 100k EMPLOYEE hoàn toàn thừa và có thể lược bỏ an toàn."
        ),
        "bad_label": "Join thừa kiểm tra khóa ngoại trên 200k dòng",
        "bad_sql": (
            "SELECT COUNT(*) AS Assignment_count,\n"
            "       ROUND(AVG(W.Hours), 2) AS Avg_hours\n"
            "FROM WORKS_ON W\n"
            "JOIN EMPLOYEE E ON W.Essn = E.Ssn\n"
            "WHERE W.Hours > 25.0;"
        ),
        "good_label": "Rút gọn ngữ nghĩa (Khử bảng EMPLOYEE)",
        "good_sql": (
            "SELECT COUNT(*) AS Assignment_count,\n"
            "       ROUND(AVG(W.Hours), 2) AS Avg_hours\n"
            "FROM WORKS_ON W\n"
            "WHERE W.Essn IS NOT NULL\n"
            "  AND W.Hours > 25.0;"
        ),
        "takeaway": (
            "SQLite không tự khử join khóa ngoại nên ở vế trái vẫn tra Ssn từng dòng. Viết lại câu truy vấn "
            "bảo toàn ràng buộc Essn IS NOT NULL cho cùng kết quả (75.024 dòng, Avg=34.98) nhanh hơn ~5 lần."
        ),
    },
]

SANDBOX_SNIPPETS: list[dict[str, str]] = [
    {
        "label": "Sex='M' (1% -> 1.000 dòng)",
        "sql": "SELECT Ssn, Lname, Salary FROM EMPLOYEE WHERE Sex = 'M';",
    },
    {
        "label": "Sex='F' (99% -> STAT1 đoán nhầm 50k!)",
        "sql": "SELECT Ssn, Lname, Salary FROM EMPLOYEE WHERE Sex = 'F';",
    },
    {
        "label": "Mâu thuẫn ngữ nghĩa (0 dòng)",
        "sql": "SELECT Ssn, Lname, Salary FROM EMPLOYEE WHERE Salary > 500000 AND Salary < 30000;",
    },
    {
        "label": "Xem bảng thống kê sqlite_stat1",
        "sql": "SELECT tbl, idx, stat FROM sqlite_stat1 ORDER BY tbl, idx;",
    },
    {
        "label": "Bẫy Tích Descartes (Thử EXPLAIN trước!)",
        "sql": "SELECT COUNT(*) FROM EMPLOYEE E CROSS JOIN WORKS_ON W;",
    },
]

_WRITE_KEYWORD_RE = re.compile(
    r"\b(INSERT|UPDATE|DELETE|DROP|ALTER|CREATE|REPLACE|ATTACH|DETACH|VACUUM|REINDEX|PRAGMA)\b",
    re.IGNORECASE,
)


def _strip_sql_comments_and_trailing_semicolon(sql: str) -> str:
    cleaned = re.sub(r"--[^\n]*", "", sql)
    cleaned = re.sub(r"/\*.*?\*/", "", cleaned, flags=re.DOTALL).strip()
    if cleaned.endswith(";"):
        cleaned = cleaned[:-1].strip()
    return cleaned


def validate_readonly_sql(sql: str) -> str:
    """Ensure user SQL is a single read-only SELECT / WITH / EXPLAIN statement."""
    cleaned = _strip_sql_comments_and_trailing_semicolon(sql)
    if not cleaned:
        raise ValueError("Câu truy vấn SQL không được để trống.")
    if ";" in cleaned:
        raise ValueError("Chỉ cho phép thực thi một câu lệnh SQL duy nhất trong Sandbox.")
    upper = cleaned.lstrip().upper()
    if not (upper.startswith("SELECT") or upper.startswith("WITH") or upper.startswith("EXPLAIN")):
        raise ValueError("Chỉ cho phép câu lệnh chỉ đọc SELECT, WITH hoặc EXPLAIN.")
    match = _WRITE_KEYWORD_RE.search(cleaned)
    if match:
        raise ValueError(f"Từ khóa '{match.group(1).upper()}' bị chặn ở chế độ Demo chỉ đọc.")
    return cleaned


def _open_readonly_connection(db_path: str) -> sqlite3.Connection:
    if not os.path.exists(db_path):
        build_database(db_path=db_path)
    from pathlib import Path
    uri = Path(os.path.abspath(db_path)).as_uri() + "?mode=ro"
    conn = sqlite3.connect(uri, uri=True)
    conn.execute("PRAGMA query_only = ON;")
    return conn


def run_query_benchmark(
    sql: str,
    db_path: str = DB_PATH,
    row_limit: int = 20,
    explain_only: bool = False,
    timeout_sec: float = DEFAULT_TIMEOUT_SEC,
    warmup: bool = False,
) -> dict[str, Any]:
    """Validate, inspect EXPLAIN QUERY PLAN, and time read-only SQL execution with timeout."""
    cleaned = validate_readonly_sql(sql)
    conn = _open_readonly_connection(db_path)
    try:
        plan_steps: list[dict[str, Any]] = []
        upper = cleaned.lstrip().upper()
        if not upper.startswith("EXPLAIN"):
            plan_rows = conn.execute(f"EXPLAIN QUERY PLAN {cleaned}").fetchall()
            plan_steps = [{"id": r[0], "parent": r[1], "detail": r[3]} for r in plan_rows]

        if explain_only:
            return {
                "elapsed_ms": 0.0,
                "row_count": 0,
                "columns": [],
                "rows": [],
                "plan": plan_steps,
                "truncated": False,
                "explain_only": True,
            }

        deadline = time.perf_counter() + (timeout_sec * 2 if warmup else timeout_sec)

        def _check_timeout() -> int:
            return 1 if time.perf_counter() > deadline else 0

        conn.set_progress_handler(_check_timeout, 50000)

        try:
            if warmup:
                warmup_cur = conn.execute(cleaned)
                warmup_cur.fetchall()

            t0 = time.perf_counter()
            cur = conn.execute(cleaned)
            columns = [desc[0] for desc in cur.description] if cur.description else []
            all_rows = cur.fetchall()
            elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 2)
        except sqlite3.OperationalError as exc:
            if "interrupted" in str(exc).lower():
                raise QueryTimeoutError(
                    f"Truy vấn đã bị ngắt sau {timeout_sec:.1f}s để bảo vệ server "
                    "(có thể do tích Descartes hoặc quét quá lớn). Hãy dùng nút 'Chỉ xem EXPLAIN PLAN' trước!"
                ) from exc
            raise

        sample_rows = [list(r) for r in all_rows[:row_limit]]
        return {
            "elapsed_ms": elapsed_ms,
            "row_count": len(all_rows),
            "columns": columns,
            "rows": sample_rows,
            "plan": plan_steps,
            "truncated": len(all_rows) > row_limit,
            "explain_only": False,
        }
    finally:
        conn.set_progress_handler(None, 0)
        conn.close()


def run_preset_pair(preset_id: str, db_path: str = DB_PATH) -> dict[str, Any]:
    """Run warmed Before and After SQL queries for a preset ID and return comparative metrics."""
    preset = next((p for p in PRESETS if p["id"] == preset_id), None)
    if preset is None:
        raise KeyError(f"Unknown preset_id: {preset_id}")

    bad_res = run_query_benchmark(preset["bad_sql"], db_path=db_path, warmup=True)
    good_res = run_query_benchmark(preset["good_sql"], db_path=db_path, warmup=True)

    speedup = (
        round(bad_res["elapsed_ms"] / good_res["elapsed_ms"], 2)
        if good_res["elapsed_ms"] > 0
        else 0.0
    )
    row_match = bad_res["row_count"] == good_res["row_count"] and (
        bad_res["rows"] == good_res["rows"] if row_match_content_ordered(preset) else True
    )
    return {
        "preset": preset,
        "bad": bad_res,
        "good": good_res,
        "speedup": speedup,
        "row_match": row_match,
        "expect_diff": bool(preset.get("expect_diff", False)),
    }


def row_match_content_ordered(preset: dict[str, Any]) -> bool:
    """Return True when both queries enforce matching row order or single-row aggregates."""
    good_u = preset["good_sql"].upper()
    bad_u = preset["bad_sql"].upper()
    return ("ORDER BY" in good_u and "ORDER BY" in bad_u) or (
        "COUNT(" in good_u and "GROUP BY" not in good_u
    )


def get_catalog_stats(db_path: str = DB_PATH) -> dict[str, Any]:
    """Read table counts, sqlite_stat1 stats, triggers, Sex skew, and Salary histogram."""
    conn = _open_readonly_connection(db_path)
    try:
        tables = []
        for tbl in ("DEPARTMENT", "EMPLOYEE", "PROJECT", "WORKS_ON", "MV_DEPT_SUMMARY"):
            cnt = conn.execute(f"SELECT COUNT(*) FROM {tbl}").fetchone()[0]
            tables.append({"table": tbl, "rows": cnt})

        indexes = [
            {"name": r[0], "table": r[1], "sql": r[2]}
            for r in conn.execute(
                "SELECT name, tbl_name, sql FROM sqlite_master "
                "WHERE type='index' ORDER BY tbl_name, name"
            ).fetchall()
        ]

        triggers = [
            {"name": r[0], "table": r[1], "sql": r[2]}
            for r in conn.execute(
                "SELECT name, tbl_name, sql FROM sqlite_master "
                "WHERE type='trigger' ORDER BY name"
            ).fetchall()
        ]

        stat1 = [
            {"table": r[0], "index": r[1] or "(table)", "stat": r[2]}
            for r in conn.execute(
                "SELECT tbl, idx, stat FROM sqlite_stat1 ORDER BY tbl, idx"
            ).fetchall()
        ]

        sex_dist = [
            {"sex": r[0], "count": r[1]}
            for r in conn.execute(
                "SELECT Sex, COUNT(*) FROM EMPLOYEE GROUP BY Sex ORDER BY Sex"
            ).fetchall()
        ]

        salary_hist = [
            {"bucket": r[0], "count": r[1]}
            for r in conn.execute(
                """
                SELECT bucket, COUNT(*) FROM (
                    SELECT CASE
                        WHEN Salary < 40000 THEN '30k - 40k'
                        WHEN Salary < 70000 THEN '40k - 70k'
                        WHEN Salary < 120000 THEN '70k - 120k'
                        WHEN Salary < 200000 THEN '120k - 200k'
                        ELSE '200k - 500k'
                    END AS bucket,
                    CASE
                        WHEN Salary < 40000 THEN 1
                        WHEN Salary < 70000 THEN 2
                        WHEN Salary < 120000 THEN 3
                        WHEN Salary < 200000 THEN 4
                        ELSE 5
                    END AS ord
                    FROM EMPLOYEE
                ) GROUP BY bucket, ord ORDER BY ord
                """
            ).fetchall()
        ]

        db_size_mb = round(os.path.getsize(db_path) / (1024 * 1024), 2)
        return {
            "db_path": os.path.abspath(db_path),
            "db_size_mb": db_size_mb,
            "sqlite_version": sqlite3.sqlite_version,
            "tables": tables,
            "indexes": indexes,
            "triggers": triggers,
            "stat1": stat1,
            "sex_distribution": sex_dist,
            "salary_histogram": salary_hist,
        }
    finally:
        conn.close()


HTML_PAGE = r"""<!DOCTYPE html>
<html lang="vi">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width, initial-scale=1.0" />
<title>QueryOpt Workbench — Chapter 19 (Elmasri &amp; Navathe)</title>
<style>
  :root {
    --bg: #F4F6F9;
    --surface: #FFFFFF;
    --surface-2: #F8FAFC;
    --rail: #0F233D;
    --rail-hover: #1B375C;
    --navy: #1E3A5F;
    --blue: #2563EB;
    --blue-soft: #EFF6FF;
    --emerald: #059669;
    --emerald-soft: #ECFDF5;
    --red: #DC2626;
    --red-soft: #FEF2F2;
    --amber: #D97706;
    --amber-soft: #FFFBEB;
    --text: #0F172A;
    --text-2: #334155;
    --muted: #64748B;
    --border: #E2E8F0;
    --border-strong: #CBD5E1;
    --radius: 12px;
    --shadow: 0 2px 12px rgba(15, 23, 42, 0.05);
  }
  * { box-sizing: border-box; }
  body {
    margin: 0;
    font-family: "Inter", "Segoe UI", system-ui, -apple-system, sans-serif;
    background: var(--bg);
    color: var(--text);
    font-size: 14.5px;
    line-height: 1.5;
    display: flex;
    min-height: 100vh;
  }
  body.projector-mode { font-size: 17px; }

  aside.rail {
    width: 225px;
    flex-shrink: 0;
    background: linear-gradient(180deg, #0B192C 0%, var(--rail) 100%);
    color: #E2E8F0;
    display: flex;
    flex-direction: column;
    padding: 20px 14px;
    position: sticky;
    top: 0;
    height: 100vh;
    border-right: 1px solid rgba(255,255,255,0.08);
  }
  .brand {
    padding: 4px 10px 18px;
    border-bottom: 1px solid rgba(255,255,255,0.1);
    margin-bottom: 18px;
  }
  .brand-title { font-weight: 800; font-size: 1.12rem; color: #fff; letter-spacing: 0.3px; }
  .brand-sub { font-size: 0.76rem; color: #93C5FD; margin-top: 3px; }

  .nav-group { display: flex; flex-direction: column; gap: 6px; flex: 1; }
  .nav-btn {
    display: flex;
    align-items: center;
    gap: 10px;
    width: 100%;
    text-align: left;
    background: transparent;
    border: 1px solid transparent;
    color: #CBD5E1;
    padding: 11px 12px;
    border-radius: 10px;
    font-size: 0.9rem;
    font-weight: 600;
    cursor: pointer;
    transition: all 0.15s ease;
  }
  .nav-btn:hover { background: var(--rail-hover); color: #fff; }
  .nav-btn.active {
    background: var(--blue);
    color: #fff;
    box-shadow: 0 4px 12px rgba(37, 99, 235, 0.35);
  }
  .rail-footer {
    border-top: 1px solid rgba(255,255,255,0.1);
    padding-top: 14px;
    display: flex;
    flex-direction: column;
    gap: 8px;
  }
  .db-pill {
    background: rgba(255,255,255,0.08);
    border: 1px solid rgba(255,255,255,0.15);
    border-radius: 8px;
    padding: 8px 10px;
    font-size: 0.76rem;
    color: #CBD5E1;
  }
  .proj-btn {
    background: rgba(255,255,255,0.1);
    border: 1px solid rgba(147,197,253,0.4);
    color: #fff;
    padding: 8px 10px;
    border-radius: 8px;
    font-size: 0.8rem;
    font-weight: 600;
    cursor: pointer;
    text-align: center;
  }
  .proj-btn.active { background: var(--emerald); border-color: #6EE7B7; }

  main.workspace {
    flex: 1;
    min-width: 0;
    padding: 18px 26px 48px;
    max-width: 1440px;
  }
  .panel { display: none; }
  .panel.active { display: block; }

  @media (max-width: 900px) {
    body { flex-direction: column; }
    aside.rail { width: 100%; height: auto; position: static; flex-direction: row; flex-wrap: wrap; align-items: center; justify-content: space-between; }
    .brand { border-bottom: none; margin-bottom: 0; padding: 0; }
    .nav-group { flex-direction: row; flex: initial; }
    .rail-footer { border-top: none; padding-top: 0; flex-direction: row; }
  }

  /* Quick Guide Banner for first-time testers */
  .guide-tip {
    background: linear-gradient(90deg, #EFF6FF 0%, #F0FDF4 100%);
    border: 1px solid #BFDBFE;
    border-radius: 10px;
    padding: 9px 14px;
    margin-bottom: 12px;
    font-size: 0.85rem;
    color: var(--navy);
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 10px;
    flex-wrap: wrap;
  }

  .control-deck {
    background: var(--surface);
    border: 1px solid var(--border);
    border-radius: var(--radius);
    padding: 14px 18px;
    margin-bottom: 14px;
    box-shadow: var(--shadow);
    display: flex;
    flex-direction: column;
    gap: 10px;
  }
  .deck-top {
    display: flex;
    justify-content: space-between;
    align-items: center;
    flex-wrap: wrap;
    gap: 12px;
  }
  .filter-pills { display: flex; gap: 6px; flex-wrap: wrap; }
  .pill {
    background: var(--surface-2);
    border: 1px solid var(--border);
    color: var(--text-2);
    padding: 5px 12px;
    border-radius: 999px;
    font-size: 0.78rem;
    font-weight: 600;
    cursor: pointer;
    transition: all 0.12s;
  }
  .pill:hover { border-color: var(--blue); color: var(--blue); }
  .pill.active { background: var(--navy); color: #fff; border-color: var(--navy); }

  .scenario-bar {
    display: flex;
    align-items: center;
    gap: 10px;
    flex-wrap: wrap;
  }
  .scenario-select {
    flex: 1;
    min-width: 260px;
    padding: 10px 12px;
    border-radius: 9px;
    border: 1px solid var(--border-strong);
    background: var(--surface-2);
    color: var(--navy);
    font-weight: 700;
    font-size: 0.94rem;
    cursor: pointer;
  }
  .icon-btn {
    background: var(--surface-2);
    border: 1px solid var(--border-strong);
    color: var(--navy);
    padding: 10px 14px;
    border-radius: 9px;
    font-weight: 700;
    cursor: pointer;
  }
  .icon-btn:hover { background: var(--blue-soft); border-color: var(--blue); }
  .run-btn {
    background: linear-gradient(135deg, #2563EB 0%, #1D4ED8 100%);
    color: #fff;
    border: none;
    padding: 11px 24px;
    border-radius: 10px;
    font-weight: 700;
    font-size: 0.96rem;
    cursor: pointer;
    box-shadow: 0 4px 14px rgba(37, 99, 235, 0.35);
    white-space: nowrap;
    transition: transform 0.12s ease, box-shadow 0.15s ease;
  }
  .run-btn:hover { transform: translateY(-1px); box-shadow: 0 6px 18px rgba(37, 99, 235, 0.42); }
  .run-btn:disabled { opacity: 0.7; cursor: wait; transform: none; }

  .summary-strip {
    display: flex;
    align-items: center;
    gap: 10px;
    font-size: 0.87rem;
    color: var(--text-2);
    background: var(--surface-2);
    padding: 8px 12px;
    border-radius: 8px;
    border-left: 4px solid var(--blue);
  }
  .sec-badge {
    background: var(--navy);
    color: #fff;
    font-size: 0.72rem;
    font-weight: 700;
    padding: 2px 8px;
    border-radius: 6px;
    white-space: nowrap;
  }

  /* Hero Visual Stage */
  .visual-stage {
    display: grid;
    grid-template-columns: 1.65fr 1fr;
    gap: 16px;
    margin-bottom: 14px;
  }
  @media (max-width: 1120px) { .visual-stage { grid-template-columns: 1fr; } }

  .svg-card, .stepper-card {
    background: var(--surface);
    border: 1px solid var(--border);
    border-radius: var(--radius);
    box-shadow: var(--shadow);
    display: flex;
    flex-direction: column;
    overflow: hidden;
  }
  .stage-head {
    padding: 10px 16px;
    background: var(--surface-2);
    border-bottom: 1px solid var(--border);
    display: flex;
    justify-content: space-between;
    align-items: center;
    font-weight: 700;
    font-size: 0.88rem;
    color: var(--navy);
  }
  .live-cost-bar {
    padding: 10px 16px;
    background: #FAFBFD;
    border-bottom: 1px solid var(--border);
    display: flex;
    align-items: center;
    gap: 12px;
    font-size: 0.8rem;
  }
  .cost-track {
    flex: 1;
    height: 12px;
    background: #E2E8F0;
    border-radius: 999px;
    overflow: hidden;
  }
  .cost-bar-fill {
    height: 100%;
    width: 100%;
    border-radius: 999px;
    transition: width 0.65s cubic-bezier(0.22, 1, 0.36, 1), background-color 0.45s ease;
  }
  .svg-canvas-wrap {
    flex: 1;
    min-height: 280px;
    background-color: #FAFBFD;
    background-image: radial-gradient(#CBD5E1 1px, transparent 1px);
    background-size: 18px 18px;
    display: flex;
    align-items: center;
    justify-content: center;
    padding: 10px;
  }
  .svg-canvas-wrap svg { width: 100%; height: auto; max-height: 300px; overflow: visible; }

  /* Smooth SVG Element Animations */
  .anim-node {
    transition: transform 0.65s cubic-bezier(0.34, 1.35, 0.64, 1), opacity 0.45s ease;
  }
  .anim-rect {
    transition: fill 0.45s ease, stroke 0.45s ease, stroke-width 0.3s ease;
  }
  .flow-dash {
    stroke-dasharray: 7 5;
    animation: dashMove 1.1s linear infinite;
  }
  @keyframes dashMove { to { stroke-dashoffset: -24; } }
  @keyframes pulseGlow {
    0%, 100% { filter: drop-shadow(0 0 2px rgba(37,99,235,0.25)); }
    50% { filter: drop-shadow(0 0 10px rgba(37,99,235,0.6)); }
  }
  .active-glow { animation: pulseGlow 1.6s ease-in-out infinite; }

  .step-list { padding: 12px; display: flex; flex-direction: column; gap: 8px; flex: 1; }
  .step-item {
    border: 1px solid var(--border);
    background: var(--surface-2);
    border-radius: 9px;
    padding: 9px 12px;
    cursor: pointer;
    transition: all 0.25s ease;
    border-left: 4px solid var(--border-strong);
    opacity: 0.72;
  }
  .step-item:hover { opacity: 1; border-color: var(--blue); }
  .step-item.active {
    opacity: 1;
    background: var(--blue-soft);
    border-color: var(--blue);
    border-left-color: var(--blue);
    box-shadow: 0 3px 10px rgba(37, 99, 235, 0.16);
    transform: translateX(3px);
  }
  .step-item.bad-step.active { background: var(--red-soft); border-color: var(--red); border-left-color: var(--red); }
  .step-item.good-step.active { background: var(--emerald-soft); border-color: var(--emerald); border-left-color: var(--emerald); }
  .step-head { font-weight: 700; font-size: 0.84rem; color: var(--navy); display: flex; justify-content: space-between; }
  .step-desc { font-size: 0.79rem; color: var(--text-2); margin-top: 2px; }
  .step-controls {
    padding: 10px 12px;
    border-top: 1px solid var(--border);
    background: var(--surface-2);
    display: flex;
    gap: 8px;
  }
  .ctl-btn {
    flex: 1;
    background: var(--surface);
    border: 1px solid var(--border-strong);
    color: var(--navy);
    padding: 7px 10px;
    border-radius: 7px;
    font-size: 0.8rem;
    font-weight: 700;
    cursor: pointer;
  }
  .ctl-btn:hover { background: var(--blue-soft); border-color: var(--blue); }

  .kpi-row {
    display: grid;
    grid-template-columns: repeat(4, 1fr);
    gap: 12px;
    margin-bottom: 14px;
  }
  @media (max-width: 900px) { .kpi-row { grid-template-columns: repeat(2, 1fr); } }
  .kpi {
    background: var(--surface);
    border: 1px solid var(--border);
    border-radius: 10px;
    padding: 12px 15px;
    box-shadow: var(--shadow);
  }
  .kpi .lbl { font-size: 0.74rem; font-weight: 700; color: var(--muted); text-transform: uppercase; }
  .kpi .num { font-size: 1.35rem; font-weight: 800; color: var(--navy); margin-top: 2px; }
  .kpi.bad .num { color: var(--red); }
  .kpi.good .num { color: var(--emerald); }
  .kpi.speed { background: var(--blue-soft); border-color: #BFDBFE; }
  .kpi.speed .num { color: var(--blue); }
  .kpi.warn { background: var(--red-soft); border-color: #FECACA; }
  .kpi.warn .num { color: var(--red); font-size: 1.05rem; }

  .diff-grid { display: grid; grid-template-columns: 1fr 1fr; gap: 16px; }
  @media (max-width: 1080px) { .diff-grid { grid-template-columns: 1fr; } }
  .code-card {
    background: var(--surface);
    border: 1px solid var(--border);
    border-radius: var(--radius);
    overflow: hidden;
    box-shadow: var(--shadow);
  }
  .code-head {
    padding: 10px 14px;
    font-weight: 700;
    font-size: 0.88rem;
    display: flex;
    justify-content: space-between;
    align-items: center;
  }
  .code-head.bad { background: var(--red-soft); color: #991B1B; border-bottom: 1px solid #FECACA; }
  .code-head.good { background: var(--emerald-soft); color: #065F46; border-bottom: 1px solid #A7F3D0; }
  .code-body { padding: 12px 14px; }
  pre.sql-box {
    background: #0F172A;
    color: #E2E8F0;
    padding: 11px 13px;
    border-radius: 8px;
    font-family: "JetBrains Mono", Consolas, monospace;
    font-size: 0.82rem;
    line-height: 1.48;
    overflow-x: auto;
    margin: 0 0 12px;
  }
  .kw { color: #60A5FA; font-weight: 700; }
  .str { color: #34D399; }
  .num-lit { color: #FBBF24; }

  .plan-list { display: flex; flex-direction: column; gap: 5px; margin-top: 6px; }
  .p-node {
    display: flex;
    align-items: center;
    gap: 8px;
    padding: 7px 10px;
    border-radius: 7px;
    font-family: "JetBrains Mono", Consolas, monospace;
    font-size: 0.78rem;
    border: 1px solid var(--border);
    background: var(--surface-2);
  }
  .p-node.scan { background: var(--red-soft); border-color: #FECACA; color: #991B1B; }
  .p-node.search { background: var(--emerald-soft); border-color: #A7F3D0; color: #065F46; }
  .p-node.temp { background: var(--amber-soft); border-color: #FDE68A; color: #92400E; }
  .p-tag {
    font-family: "Inter", sans-serif;
    font-size: 0.66rem;
    font-weight: 800;
    padding: 2px 6px;
    border-radius: 4px;
    color: #fff;
    background: var(--muted);
    white-space: nowrap;
  }
  .p-node.scan .p-tag { background: var(--red); }
  .p-node.search .p-tag { background: var(--emerald); }
  .p-node.temp .p-tag { background: var(--amber); }

  .takeaway-box {
    margin-top: 14px;
    background: var(--surface);
    border: 1px solid var(--border);
    border-left: 4px solid var(--amber);
    padding: 12px 16px;
    border-radius: 10px;
    font-size: 0.89rem;
    color: var(--text-2);
  }

  .card {
    background: var(--surface);
    border: 1px solid var(--border);
    border-radius: var(--radius);
    padding: 16px;
    box-shadow: var(--shadow);
  }
  table.data-table { width: 100%; border-collapse: collapse; font-size: 0.82rem; margin-top: 10px; }
  table.data-table th, table.data-table td { border: 1px solid var(--border); padding: 7px 9px; text-align: left; }
  table.data-table th { background: var(--navy); color: #fff; }
  table.data-table tr:nth-child(even) td { background: var(--surface-2); }

  textarea.sql-editor {
    width: 100%;
    min-height: 140px;
    font-family: "JetBrains Mono", Consolas, monospace;
    font-size: 0.9rem;
    padding: 12px;
    border-radius: 9px;
    border: 1px solid var(--border);
    background: #0F172A;
    color: #F8FAFC;
  }
  .bar-row { display: flex; align-items: center; gap: 10px; margin: 8px 0; font-size: 0.85rem; }
  .bar-label { width: 120px; font-weight: 600; }
  .bar-track { flex: 1; background: #E2E8F0; height: 22px; border-radius: 6px; overflow: hidden; }
  .bar-fill { background: linear-gradient(90deg, var(--navy), var(--blue)); height: 100%; }
  .bar-val { width: 115px; text-align: right; font-family: Consolas, monospace; font-size: 0.8rem; }
  .error-box { background: var(--red-soft); border: 1px solid #FECACA; color: #991B1B; padding: 10px 14px; border-radius: 8px; margin-top: 10px; font-weight: 600; }
  pre.ddl-box { background: #0F172A; color: #E2E8F0; padding: 10px; border-radius: 8px; font-family: Consolas, monospace; font-size: 0.76rem; overflow-x: auto; }
</style>
</head>
<body>

<aside class="rail">
  <div class="brand">
    <div class="brand-title">QueryOpt Lab</div>
    <div class="brand-sub">Chapter 19 &bull; Elmasri 7th Ed</div>
  </div>
  <div class="nav-group">
    <button class="nav-btn active" onclick="switchView('lab', this)">&#9889; Optimization Lab</button>
    <button class="nav-btn" onclick="switchView('sandbox', this)">&#128269; SQL Playground</button>
    <button class="nav-btn" onclick="switchView('catalog', this)">&#128202; Catalog &amp; Stats</button>
  </div>
  <div class="rail-footer">
    <button id="proj-toggle" class="proj-btn" onclick="toggleProjector()">Projector Mode</button>
    <div id="db-badge" class="db-pill">Loading DB...</div>
  </div>
</aside>

<main class="workspace">
  <section id="view-lab" class="panel active">
    <div class="guide-tip">
      <span><strong>Hướng dẫn nhanh:</strong> Chọn kịch bản bên dưới rồi nhấn <strong>&#9654; Run &amp; Animate Demo</strong> — mô hình sẽ tự động chạy qua 4 bước biến đổi song song với đo tốc độ thật trên 302.000+ dòng!</span>
      <span id="anim-status" style="font-weight:700; color:var(--blue);">Sẵn sàng</span>
    </div>

    <div class="control-deck">
      <div class="deck-top">
        <div class="filter-pills" id="cat-filters">
          <button class="pill active" onclick="filterGroup('all', this)">Tất cả (11)</button>
          <button class="pill" onclick="filterGroup('19.1', this)">19.1–19.2 Trees &amp; Views</button>
          <button class="pill" onclick="filterGroup('19.3', this)">19.3–19.4 Select &amp; Cost</button>
          <button class="pill" onclick="filterGroup('19.6', this)">19.6–19.7 Joins &amp; Top-k</button>
          <button class="pill" onclick="filterGroup('19.8', this)">19.8–19.10 DW &amp; Semantic</button>
        </div>
        <button id="run-preset-btn" class="run-btn" onclick="runAndAnimatePreset()">&#9654; Run &amp; Animate Demo</button>
      </div>

      <div class="scenario-bar">
        <button class="icon-btn" onclick="prevNextPreset(-1)" title="Kịch bản trước">&#9664;</button>
        <select id="scenario-select" class="scenario-select" onchange="selectPreset(this.value)"></select>
        <button class="icon-btn" onclick="prevNextPreset(1)" title="Kịch bản tiếp">&#9654;</button>
      </div>

      <div class="summary-strip">
        <span id="p-section" class="sec-badge"></span>
        <span id="p-summary"></span>
      </div>
    </div>

    <!-- HERO ANIMATED SVG STAGE -->
    <div class="visual-stage">
      <div class="svg-card">
        <div class="stage-head">
          <span id="svg-stage-title">Mô phỏng trực quan quá trình tối ưu hóa</span>
          <span id="svg-step-badge" style="color:var(--blue); font-size:0.82rem;">Step 1 / 4</span>
        </div>
        <div class="live-cost-bar">
          <strong style="color:var(--navy); white-space:nowrap;">Chi phí ước lượng (I/O):</strong>
          <div class="cost-track"><div id="cost-bar-fill" class="cost-bar-fill" style="width:100%; background:#DC2626;"></div></div>
          <strong id="cost-pct-label" style="min-width:115px; text-align:right; color:#DC2626;">100% (Chưa tối ưu)</strong>
        </div>
        <div id="svg-canvas" class="svg-canvas-wrap"></div>
      </div>

      <div class="stepper-card">
        <div class="stage-head">
          <span>Các bước biến đổi (Tự chạy khi ấn Run)</span>
        </div>
        <div id="step-list" class="step-list"></div>
        <div class="step-controls">
          <button class="ctl-btn" onclick="stepMove(-1)">&#9664; Bước trước</button>
          <button class="ctl-btn" onclick="playSteps()">&#9654; Phát lại</button>
          <button class="ctl-btn" onclick="stepMove(1)">Bước tiếp &#9654;</button>
        </div>
      </div>
    </div>

    <div class="kpi-row">
      <div class="kpi bad"><div class="lbl">Before (Chưa tối ưu)</div><div id="m-bad" class="num">--</div></div>
      <div class="kpi good"><div class="lbl">After (Đã tối ưu)</div><div id="m-good" class="num">--</div></div>
      <div class="kpi speed"><div class="lbl">Cải thiện tốc độ</div><div id="m-speed" class="num">--</div></div>
      <div id="m-rows-box" class="kpi"><div class="lbl">Số dòng kết quả</div><div id="m-rows" class="num">--</div></div>
    </div>

    <div class="diff-grid">
      <div class="code-card">
        <div class="code-head bad"><span id="bad-label">Before</span><span id="bad-time"></span></div>
        <div class="code-body">
          <pre id="bad-sql" class="sql-box"></pre>
          <strong style="font-size:0.8rem; color:var(--navy);">EXPLAIN QUERY PLAN (BEFORE):</strong>
          <div id="bad-plan" class="plan-list"><div class="p-node"><span class="p-tag">WAIT</span><span>Nhấn "Run &amp; Animate Demo" ở trên để chạy thật.</span></div></div>
        </div>
      </div>
      <div class="code-card">
        <div class="code-head good"><span id="good-label">After</span><span id="good-time"></span></div>
        <div class="code-body">
          <pre id="good-sql" class="sql-box"></pre>
          <strong style="font-size:0.8rem; color:var(--navy);">EXPLAIN QUERY PLAN (AFTER):</strong>
          <div id="good-plan" class="plan-list"><div class="p-node"><span class="p-tag">WAIT</span><span>Nhấn "Run &amp; Animate Demo" ở trên để chạy thật.</span></div></div>
        </div>
      </div>
    </div>

    <div id="p-takeaway" class="takeaway-box"></div>

    <div class="card" style="margin-top:14px;">
      <strong style="color:var(--navy);">Dữ liệu mẫu trả về (10 dòng đầu từ câu tối ưu)</strong>
      <div id="sample-table-wrap" style="overflow-x:auto; color:var(--muted); margin-top:6px;">Chưa chạy benchmark.</div>
    </div>
  </section>

  <section id="view-sandbox" class="panel">
    <div class="card">
      <h2 style="margin:0 0 10px; font-size:1.15rem; color:var(--navy);">SQL Playground (Read-Only Sandbox &bull; Timeout 4s)</h2>
      <div class="filter-pills" id="sandbox-chips" style="margin-bottom:10px;"></div>
      <textarea id="sandbox-sql" class="sql-editor">SELECT E.Ssn, E.Lname, E.Salary, D.Dname
FROM EMPLOYEE E
JOIN DEPARTMENT D ON E.Dno = D.Dnumber
WHERE E.Salary > 250000
LIMIT 15;</textarea>
      <div style="margin-top:12px; display:flex; gap:10px; align-items:center; flex-wrap:wrap;">
        <button id="sb-run-btn" class="run-btn" onclick="runSandboxSql(false)">&#9654; Execute &amp; Time</button>
        <button id="sb-exp-btn" class="icon-btn" onclick="runSandboxSql(true)">EXPLAIN Only (Safe)</button>
        <span id="sb-metrics" style="font-weight:700; color:var(--navy);"></span>
      </div>
      <div id="sb-error" class="error-box" style="display:none;"></div>
      <div style="margin-top:14px;">
        <strong style="color:var(--navy);">EXPLAIN QUERY PLAN</strong>
        <div id="sb-plan" class="plan-list"></div>
      </div>
      <div style="margin-top:14px; overflow-x:auto;" id="sb-table"></div>
    </div>
  </section>

  <section id="view-catalog" class="panel">
    <div class="diff-grid">
      <div class="card">
        <h3 style="margin-top:0; color:var(--navy);">Salary Histogram (Section 19.3.3 / Figure 19.4)</h3>
        <div id="hist-bars"></div>
        <h4 style="margin-top:20px; color:var(--navy);">Skewed Sex Distribution (1% 'M' vs 99% 'F' — Section 19.9.5)</h4>
        <div id="sex-bars"></div>
        <h4 style="margin-top:20px; color:var(--navy);">Incremental View Maintenance Triggers (Section 19.2.4)</h4>
        <div id="cat-triggers"></div>
      </div>
      <div class="card">
        <h3 style="margin-top:0; color:var(--navy);">Table Sizes &amp; Catalog Statistics (sqlite_stat1)</h3>
        <div id="cat-tables"></div>
        <h4 style="margin-top:18px; color:var(--navy);">ANALYZE Index Statistics (sqlite_stat1)</h4>
        <div id="cat-stat1" style="max-height:430px; overflow-y:auto;"></div>
      </div>
    </div>
  </section>
</main>

<script>
let PRESETS = [];
let FILTERED_PRESETS = [];
let CURRENT_ID = null;
let CUR_STEP = 0;
let STEP_TIMER = null;
let ACTIVE_SCENE = null;

function toggleProjector() {
  document.body.classList.toggle('projector-mode');
  document.getElementById('proj-toggle').classList.toggle('active');
}

function switchView(name, btn) {
  document.querySelectorAll('.panel').forEach(p => p.classList.remove('active'));
  document.querySelectorAll('.nav-btn').forEach(b => b.classList.remove('active'));
  document.getElementById('view-' + name).classList.add('active');
  btn.classList.add('active');
}

function escapeHtml(s) {
  return String(s).replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
}

function highlightSql(sql) {
  let s = escapeHtml(sql);
  s = s.replace(/'([^']*)'/g, `<span class="str">'$1'</span>`);
  s = s.replace(/\b(\d+(?:\.\d+)?)\b/g, `<span class="num-lit">$1</span>`);
  const kws = ['SELECT','FROM','WHERE','CROSS JOIN','INNER JOIN','LEFT JOIN','JOIN','ON','AND','OR','NOT','IN','EXISTS','GROUP BY','HAVING','ORDER BY','LIMIT','DESC','ASC','AS','COUNT','SUM','IS NOT NULL','IS NULL'];
  for (const kw of kws) s = s.replace(new RegExp(`\\b(${kw})\\b`, 'g'), `<span class="kw">$1</span>`);
  return s;
}

/* ---------- DOM-PRESERVING ANIMATED SVG ENGINE ---------- */
const SVG_DEFS = `<defs>
  <marker id="arr" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse">
    <path d="M 0 1 L 10 5 L 0 9 z" fill="#475569"/>
  </marker>
  <marker id="arr-green" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse">
    <path d="M 0 1 L 10 5 L 0 9 z" fill="#059669"/>
  </marker>
  <marker id="arr-red" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse">
    <path d="M 0 1 L 10 5 L 0 9 z" fill="#DC2626"/>
  </marker>
</defs>`;

function mountScene(id) {
  const wrap = document.getElementById('svg-canvas');
  if (id === 'heuristic_aquarius') {
    ACTIVE_SCENE = 'tree';
    wrap.innerHTML = `<svg id="scene-svg" viewBox="0 0 680 270">${SVG_DEFS}
      <!-- Dynamic Edges -->
      <line id="e-root-top" x1="340" y1="54" x2="340" y2="76" stroke="#475569" stroke-width="2.2"/>
      <line id="e-top-l" x1="340" y1="116" x2="210" y2="145" stroke="#475569" stroke-width="2.2"/>
      <line id="e-top-r" x1="340" y1="116" x2="500" y2="145" stroke="#475569" stroke-width="2.2"/>
      <line id="e-mid-l" x1="210" y1="185" x2="115" y2="215" stroke="#475569" stroke-width="2.2"/>
      <line id="e-mid-r" x1="210" y1="185" x2="305" y2="215" stroke="#475569" stroke-width="2.2"/>
      <!-- Animated data pulse dot -->
      <circle r="4.5" fill="#2563EB"><animateMotion dur="1.6s" repeatCount="indefinite" path="M 115 215 L 210 165 L 340 96 L 340 34"/></circle>

      <!-- Root -->
      <g id="n-root" class="anim-node" transform="translate(260,12)">
        <rect class="anim-rect" width="160" height="42" rx="10" fill="#EFF6FF" stroke="#2563EB" stroke-width="2"/>
        <text x="80" y="20" text-anchor="middle" font-weight="800" font-size="13" fill="#0F172A">π Lname</text>
        <text id="t-root-sub" x="80" y="34" text-anchor="middle" font-size="10.5" fill="#475569">Root Output</text>
      </g>

      <!-- Top Operator -->
      <g id="n-top" class="anim-node" transform="translate(220,74)">
        <rect id="r-top" class="anim-rect" width="240" height="42" rx="10" fill="#FEE2E2" stroke="#DC2626" stroke-width="2"/>
        <text id="t-top-main" x="120" y="20" text-anchor="middle" font-weight="700" font-size="12.5" fill="#0F172A">σ (All Filters) + ×</text>
        <text id="t-top-sub" x="120" y="35" text-anchor="middle" font-size="10.5" fill="#991B1B">Late Selection!</text>
      </g>

      <!-- Mid Operator -->
      <g id="n-mid" class="anim-node" transform="translate(120,142)">
        <rect id="r-mid" class="anim-rect" width="180" height="42" rx="10" fill="#FEE2E2" stroke="#DC2626" stroke-width="2"/>
        <text id="t-mid-main" x="90" y="20" text-anchor="middle" font-weight="700" font-size="12.5" fill="#0F172A">× (Cross Product)</text>
        <text id="t-mid-sub" x="90" y="35" text-anchor="middle" font-size="10.5" fill="#991B1B">Huge intermediate!</text>
      </g>

      <!-- Leaf EMPLOYEE (Moves!) -->
      <g id="n-emp" class="anim-node" transform="translate(30,212)">
        <rect id="r-emp" class="anim-rect" width="165" height="46" rx="10" fill="#F8FAFC" stroke="#64748B" stroke-width="2"/>
        <text x="82" y="20" text-anchor="middle" font-weight="700" font-size="12.5" fill="#0F172A">EMPLOYEE</text>
        <text id="t-emp-sub" x="82" y="36" text-anchor="middle" font-size="10.5" fill="#475569">100,000 rows</text>
      </g>

      <!-- Leaf WORKS_ON -->
      <g id="n-wo" class="anim-node" transform="translate(225,212)">
        <rect id="r-wo" class="anim-rect" width="155" height="46" rx="10" fill="#F8FAFC" stroke="#64748B" stroke-width="2"/>
        <text x="77" y="20" text-anchor="middle" font-weight="700" font-size="12.5" fill="#0F172A">WORKS_ON</text>
        <text id="t-wo-sub" x="77" y="36" text-anchor="middle" font-size="10.5" fill="#475569">200,000 rows</text>
      </g>

      <!-- Leaf PROJECT (Moves from Right to Left!) -->
      <g id="n-proj" class="anim-node" transform="translate(420,142)">
        <rect id="r-proj" class="anim-rect" width="175" height="46" rx="10" fill="#F8FAFC" stroke="#64748B" stroke-width="2"/>
        <text x="87" y="20" text-anchor="middle" font-weight="700" font-size="12.5" fill="#0F172A">PROJECT</text>
        <text id="t-proj-sub" x="87" y="36" text-anchor="middle" font-size="10.5" fill="#475569">2,000 rows</text>
      </g>

      <!-- Moving Filter Badge: Pname='Aquarius' -->
      <g id="n-badge-p" class="anim-node" transform="translate(255,50)" opacity="0">
        <rect width="145" height="24" rx="12" fill="#059669"/>
        <text x="72" y="16" text-anchor="middle" font-weight="700" font-size="10.5" fill="#fff">σ Pname='Aquarius'</text>
      </g>
    </svg>`;
  } else if (id === 'op2_low_selectivity' || id === 'op3_high_selectivity') {
    ACTIVE_SCENE = 'blocks';
    let blocksHtml = '';
    for (let i = 0; i < 24; i++) {
      const col = i % 6, row = Math.floor(i / 6);
      blocksHtml += `<rect id="blk-${i}" class="anim-rect" x="${370 + col*46}" y="${58 + row*44}" width="38" height="34" rx="6" fill="#F1F5F9" stroke="#94A3B8" stroke-width="1.5"/>`;
    }
    wrap.innerHTML = `<svg id="scene-svg" viewBox="0 0 680 265">${SVG_DEFS}
      <g transform="translate(25,25)">
        <rect width="265" height="210" rx="12" fill="#EFF6FF" stroke="#2563EB" stroke-width="2"/>
        <text x="132" y="26" text-anchor="middle" font-weight="800" font-size="13" fill="#1E3A5F">B+-Tree Index (idx_emp_dno)</text>
        <rect x="85" y="45" width="95" height="30" rx="6" fill="#fff" stroke="#2563EB" stroke-width="1.5"/>
        <text x="132" y="64" text-anchor="middle" font-size="11" font-weight="700">Root (x=2)</text>
        <line x1="132" y1="75" x2="75" y2="105" stroke="#2563EB" stroke-width="1.5"/>
        <line x1="132" y1="75" x2="190" y2="105" stroke="#2563EB" stroke-width="1.5"/>
        <rect x="30" y="105" width="90" height="28" rx="6" fill="#fff" stroke="#2563EB" stroke-width="1.5"/>
        <rect x="145" y="105" width="90" height="28" rx="6" fill="#fff" stroke="#2563EB" stroke-width="1.5"/>
        <text x="75" y="123" text-anchor="middle" font-size="10.5">Leaf RIDs</text>
        <text x="190" y="123" text-anchor="middle" font-size="10.5">Leaf RIDs</text>
        <text id="blk-status" x="132" y="175" text-anchor="middle" font-weight="700" font-size="12" fill="#1E3A5F">Ready...</text>
      </g>
      <text x="505" y="42" text-anchor="middle" font-weight="800" font-size="13" fill="#1E3A5F">Disk Blocks (EMPLOYEE b=2,000)</text>
      ${blocksHtml}
      <line id="idx-ray" x1="290" y1="145" x2="370" y2="145" stroke="#2563EB" stroke-width="3" class="flow-dash" marker-end="url(#arr)"/>
    </svg>`;
  } else {
    ACTIVE_SCENE = 'pipeline';
    const items = getPipelineData(id);
    let nodes = '', paths = '';
    items.forEach((it, i) => {
      const x = 18 + i * 168;
      nodes += `
        <g id="pipe-${i}" class="anim-node" transform="translate(${x},65)">
          <rect id="prect-${i}" class="anim-rect" width="144" height="104" rx="12" fill="${it[2]}" stroke="${it[3]}" stroke-width="2"/>
          <text x="72" y="42" text-anchor="middle" font-weight="800" font-size="12.5" fill="#0F172A">${escapeHtml(it[0])}</text>
          <text x="72" y="66" text-anchor="middle" font-family="Consolas,monospace" font-size="10.5" fill="#334155">${escapeHtml(it[1])}</text>
          <text id="pbadge-${i}" x="72" y="90" text-anchor="middle" font-weight="700" font-size="10" fill="${it[3]}">STAGE ${i+1}</text>
        </g>`;
      if (i < 3) {
        paths += `<line x1="${x+144}" y1="117" x2="${x+166}" y2="117" stroke="#64748B" stroke-width="2.5" class="flow-dash" marker-end="url(#arr)"/>`;
      }
    });
    wrap.innerHTML = `<svg id="scene-svg" viewBox="0 0 680 235">${SVG_DEFS}
      ${paths}
      <circle id="pipe-dot" r="5.5" fill="#2563EB">
        <animateMotion dur="2.2s" repeatCount="indefinite" path="M 90 117 L 594 117"/>
      </circle>
      ${nodes}
    </svg>`;
  }
}

function getPipelineData(id) {
  const map = {
    subquery_unnesting: [
      ['100k EMPLOYEE', 'Correlated Loop', '#FEE2E2', '#DC2626'],
      ['Decorrelation', 'Remove EXISTS', '#FEF3C7', '#D97706'],
      ['idx_dept_zip', '1 Dept (30332)', '#EFF6FF', '#2563EB'],
      ['idx_emp_dno', 'Fast Index Join', '#ECFDF5', '#059669']
    ],
    semijoin_trap: [
      ['DEPARTMENT', '125 Depts', '#EFF6FF', '#2563EB'],
      ['Inner Join Trap', 'Duplicate Rows!', '#FEE2E2', '#DC2626'],
      ['Semi-Join (S=)', 'EXISTS / IN', '#FEF3C7', '#D97706'],
      ['Exact Count', 'Stop at 1st match', '#ECFDF5', '#059669']
    ],
    view_merging: [
      ['200k WORKS_ON', 'Full Scan', '#FEE2E2', '#DC2626'],
      ['View GROUP BY', 'Early Aggregate', '#FEF3C7', '#D97706'],
      ['View Merging', 'Push Aquarius', '#EFF6FF', '#2563EB'],
      ['Late GROUP BY', 'Tiny subset!', '#ECFDF5', '#059669']
    ],
    materialized_view: [
      ['100k EMPLOYEE', 'Live GROUP BY', '#FEE2E2', '#DC2626'],
      ['MV_DEPT_SUMMARY', '125 Cached Rows', '#EFF6FF', '#2563EB'],
      ['3 Triggers (I/U/D)', 'Incremental Sync', '#FEF3C7', '#D97706'],
      ['Instant Read', '< 1 ms latency', '#ECFDF5', '#059669']
    ],
    cost_join_q2: [
      ['EMP First (100k)', 'Slow Join Order', '#FEE2E2', '#DC2626'],
      ['Catalog Stats', 'Check Sizes & Idx', '#FEF3C7', '#D97706'],
      ['PROJECT Stafford', 'Filter 2,000→10', '#EFF6FF', '#2563EB'],
      ['DEPT → EMP_SSN', '50 Block Accesses', '#ECFDF5', '#059669']
    ],
    star_join: [
      ['200k FACT Table', 'Avoid Full Scan', '#FEE2E2', '#DC2626'],
      ['Filter Small Dims', 'PROJECT & EMP', '#EFF6FF', '#2563EB'],
      ['Key Intersection', 'Narrow RIDs', '#FEF3C7', '#D97706'],
      ['Probe FACT Idx', 'idx_wo_pno', '#ECFDF5', '#059669']
    ],
    topk_limit: [
      ['100k EMPLOYEE', 'Full Table Scan', '#FEE2E2', '#DC2626'],
      ['TEMP B-TREE Sort', 'Sorts all 100k!', '#FEF3C7', '#D97706'],
      ['idx_emp_salary', 'Pre-sorted DESC', '#EFF6FF', '#2563EB'],
      ['LIMIT 10 Stop', 'Zero Sort Cost', '#ECFDF5', '#059669']
    ],
    semantic_opt: [
      ['EMP ⋈ DEPT', 'Redundant Join', '#FEE2E2', '#DC2626'],
      ['Check FK Constraint', 'Dno → Dnumber', '#EFF6FF', '#2563EB'],
      ['Join Elimination', 'Drop DEPARTMENT', '#FEF3C7', '#D97706'],
      ['Single Table Scan', 'Check Dno NOT NULL', '#ECFDF5', '#059669']
    ]
  };
  return map[id] || map.cost_join_q2;
}

function updateSceneForStep(step) {
  // Update Cost Progress Bar
  const costBar = document.getElementById('cost-bar-fill');
  const costLbl = document.getElementById('cost-pct-label');
  const pcts = [100, 48, 12, 2];
  const cols = ['#DC2626', '#D97706', '#2563EB', '#059669'];
  const lbls = ['100% (Rất chậm)', '48% (Đang giảm)', '12% (Tối ưu)', '1–2% (Nhanh nhất!)'];
  costBar.style.width = pcts[step] + '%';
  costBar.style.backgroundColor = cols[step];
  costLbl.textContent = lbls[step];
  costLbl.style.color = cols[step];

  if (ACTIVE_SCENE === 'tree') {
    const nEmp = document.getElementById('n-emp');
    const nProj = document.getElementById('n-proj');
    const nWo = document.getElementById('n-wo');
    const bP = document.getElementById('n-badge-p');
    const rTop = document.getElementById('r-top');
    const rMid = document.getElementById('r-mid');
    const tTopM = document.getElementById('t-top-main');
    const tTopS = document.getElementById('t-top-sub');
    const tMidM = document.getElementById('t-mid-main');
    const tMidS = document.getElementById('t-mid-sub');

    if (step === 0) {
      // Canonical: E & W on left, P on right
      nEmp.setAttribute('transform', 'translate(30,212)');
      nWo.setAttribute('transform', 'translate(225,212)');
      nProj.setAttribute('transform', 'translate(420,142)');
      bP.setAttribute('transform', 'translate(265,45)'); bP.setAttribute('opacity', '0');
      rTop.setAttribute('fill', '#FEE2E2'); rTop.setAttribute('stroke', '#DC2626');
      rMid.setAttribute('fill', '#FEE2E2'); rMid.setAttribute('stroke', '#DC2626');
      tTopM.textContent = 'σ (All Filters) + ×'; tTopS.textContent = 'Late Selection!';
      tMidM.textContent = '× (Cross Product)'; tMidS.textContent = '100k × 200k rows!';
    } else if (step === 1) {
      // Step 2: Push sigma down onto PROJECT
      nEmp.setAttribute('transform', 'translate(30,212)');
      nWo.setAttribute('transform', 'translate(225,212)');
      nProj.setAttribute('transform', 'translate(420,142)');
      bP.setAttribute('transform', 'translate(435,112)'); bP.setAttribute('opacity', '1');
      rTop.setAttribute('fill', '#FEF3C7'); rTop.setAttribute('stroke', '#D97706');
      tTopM.textContent = '× + Join Conditions'; tTopS.textContent = 'σ pushed down to leaves';
    } else if (step === 2) {
      // Step 3: PROJECT & EMPLOYEE swap positions visually!
      nProj.setAttribute('transform', 'translate(30,212)');
      bP.setAttribute('transform', 'translate(45,182)'); bP.setAttribute('opacity', '1');
      nWo.setAttribute('transform', 'translate(225,212)');
      nEmp.setAttribute('transform', 'translate(420,142)');
      rMid.setAttribute('fill', '#EFF6FF'); rMid.setAttribute('stroke', '#2563EB');
      tMidM.textContent = 'Drive from PROJECT (1 row)'; tMidS.textContent = 'Swapped leaves!';
    } else {
      // Step 4: Equijoins & Push Projections (All Green!)
      nProj.setAttribute('transform', 'translate(30,212)');
      bP.setAttribute('transform', 'translate(45,182)'); bP.setAttribute('opacity', '1');
      nWo.setAttribute('transform', 'translate(225,212)');
      nEmp.setAttribute('transform', 'translate(420,142)');
      rTop.setAttribute('fill', '#ECFDF5'); rTop.setAttribute('stroke', '#059669');
      rMid.setAttribute('fill', '#ECFDF5'); rMid.setAttribute('stroke', '#059669');
      tTopM.textContent = '⋈ Essn = Ssn (Index)'; tTopS.textContent = 'π pushed • ~160 rows';
      tMidM.textContent = '⋈ Pnumber = Pno'; tMidS.textContent = 'Uses idx_wo_pno!';
    }
  } else if (ACTIVE_SCENE === 'blocks') {
    const isOp2 = (CURRENT_ID === 'op2_low_selectivity');
    const stText = document.getElementById('blk-status');
    const ray = document.getElementById('idx-ray');
    for (let i = 0; i < 24; i++) {
      const b = document.getElementById(`blk-${i}`);
      if (step <= 1) {
        if (isOp2) {
          // OP2: random scattered red blocks (almost all!)
          const hit = (i % 5 !== 4);
          b.setAttribute('fill', hit ? '#FEE2E2' : '#F1F5F9');
          b.setAttribute('stroke', hit ? '#DC2626' : '#94A3B8');
        } else {
          // OP3: scanning all blocks in red
          b.setAttribute('fill', '#FEE2E2'); b.setAttribute('stroke', '#DC2626');
        }
      } else {
        if (isOp2) {
          // OP2 chooses sequential scan (green wave across blocks)
          b.setAttribute('fill', '#ECFDF5'); b.setAttribute('stroke', '#059669');
        } else {
          // OP3 chooses Index Seek (only 2 green blocks!)
          const hit = (i === 7 || i === 14);
          b.setAttribute('fill', hit ? '#10B981' : '#F1F5F9');
          b.setAttribute('stroke', hit ? '#059669' : '#CBD5E1');
        }
      }
    }
    if (step <= 1) {
      stText.textContent = isOp2 ? 'S6b Range: 5,004 random I/Os!' : 'S1a Scan: Reads 2,000 blocks!';
      stText.setAttribute('fill', '#DC2626');
      ray.setAttribute('stroke', '#DC2626');
    } else {
      stText.textContent = isOp2 ? 'Chosen: S1a Scan (2,000 seq)' : 'Chosen: S6a Index Seek (82 I/O)';
      stText.setAttribute('fill', '#059669');
      ray.setAttribute('stroke', '#059669');
    }
  } else if (ACTIVE_SCENE === 'pipeline') {
    for (let i = 0; i < 4; i++) {
      const g = document.getElementById(`pipe-${i}`);
      const r = document.getElementById(`prect-${i}`);
      if (!g || !r) continue;
      if (i === step) {
        g.setAttribute('transform', `translate(${18 + i*168}, 48) scale(1.04)`);
        r.setAttribute('stroke-width', '3.5');
        g.classList.add('active-glow');
      } else {
        g.setAttribute('transform', `translate(${18 + i*168}, 65) scale(1.0)`);
        r.setAttribute('stroke-width', '1.8');
        g.classList.remove('active-glow');
      }
    }
  }
}

const STEP_DETAILS = {
  heuristic_aquarius: [
    {t: "1. Canonical Tree", d: "Tích Đề-các toàn bộ (E × W) × P rồi mới lọc ở đỉnh."},
    {t: "2. Push SELECT (σ)", d: "Đẩy Pname='Aquarius' trượt xuống sát bảng PROJECT."},
    {t: "3. Reorder Leaves", d: "PROJECT (chỉ còn 1 dòng) đổi chỗ sang trái làm bảng dẫn động."},
    {t: "4. Equijoin & Push π", d: "Gộp (× + σ) thành ⋈ và cắt bớt cột thừa trung gian."}
  ],
  subquery_unnesting: [
    {t: "1. Correlated EXISTS", d: "Quét 100k EMPLOYEE rồi lặp lại truy vấn con liên tục."},
    {t: "2. Decorrelation", d: "Khử khối lồng ghép vì D.Dnumber là khóa chính duy nhất."},
    {t: "3. Index Seek (DEPT)", d: "Dùng idx_dept_zip tìm đúng 1 phòng ban Zip='30332'."},
    {t: "4. Index Join (EMP)", d: "Nối thẳng sang idx_emp_dno lấy đúng nhân viên khớp."}
  ],
  semijoin_trap: [
    {t: "1. Query Q(SJ)", d: "Đếm số DEPARTMENT có nhân viên lương > 200k."},
    {t: "2. Inner Join Trap", d: "Unnest thành JOIN thường gây nhân bản sai kết quả!"},
    {t: "3. Semi-Join (S=)", d: "Dùng EXISTS/IN: chỉ giữ mỗi phòng ban tối đa 1 lần."},
    {t: "4. Accurate Count", d: "Trả về đúng số lượng phòng ban duy nhất."}
  ],
  op2_low_selectivity: [
    {t: "1. Range Dno > 5", d: "Độ chọn thấp: khớp > 90% số dòng bảng EMPLOYEE."},
    {t: "2. Secondary Range (S6b)", d: "Đọc ngẫu nhiên từng block rải rác tốn 5,004 block."},
    {t: "3. Cost Check", d: "CS1a (2,000) < CS6b (5,004) nên chỉ mục bị loại."},
    {t: "4. Choose S1a Scan", d: "Optimizer chọn quét tuần tự Full Table Scan."}
  ],
  op3_high_selectivity: [
    {t: "1. Equality Dno = 5", d: "Độ chọn cao: chỉ khớp ~800 / 100,000 nhân viên."},
    {t: "2. Linear Scan (S1a)", d: "Quét tuần tự 100k dòng tốn toàn bộ 2,000 block."},
    {t: "3. B+-Tree Seek (S6a)", d: "Tra qua cây chỉ mục idx_emp_dno đến đúng lá."},
    {t: "4. Choose S6a Index", d: "Chi phí rất nhỏ → Chọn Index Seek cực nhanh."}
  ]
};

function getStepsForPreset(id) {
  return STEP_DETAILS[id] || [
    {t: "1. Initial Plan", d: "Kế hoạch ngây thơ chưa tối ưu tốn nhiều I/O / RAM."},
    {t: "2. Algebraic Rewrite", d: "Áp dụng biến đổi tương đương hoặc loại bỏ thừa."},
    {t: "3. Cost & Index", d: "Ước lượng chi phí qua System Catalog & chọn Index."},
    {t: "4. Optimal Execution", d: "Thực thi nhanh nhất với kết quả chính xác 100%."}
  ];
}

function renderStepsList() {
  const steps = getStepsForPreset(CURRENT_ID);
  document.getElementById('step-list').innerHTML = steps.map((st, idx) => {
    const cls = idx === 0 ? 'bad-step' : (idx === 3 ? 'good-step' : '');
    return `
      <div class="step-item ${cls} ${idx === CUR_STEP ? 'active' : ''}" onclick="setStep(${idx})">
        <div class="step-head"><span>${escapeHtml(st.t)}</span><span>${idx+1}/4</span></div>
        <div class="step-desc">${escapeHtml(st.d)}</div>
      </div>
    `;
  }).join('');
  document.getElementById('svg-step-badge').textContent = `Step ${CUR_STEP + 1} / ${steps.length}`;
  updateSceneForStep(CUR_STEP);
}

function setStep(idx) {
  CUR_STEP = (idx + 4) % 4;
  renderStepsList();
}

function stepMove(delta) {
  clearInterval(STEP_TIMER);
  setStep(CUR_STEP + delta);
}

function playSteps(onComplete) {
  clearInterval(STEP_TIMER);
  setStep(0);
  let stepCount = 0;
  document.getElementById('anim-status').textContent = 'Đang chạy bước 1 / 4...';
  STEP_TIMER = setInterval(() => {
    stepCount++;
    setStep(stepCount);
    document.getElementById('anim-status').textContent = `Đang chạy bước ${stepCount + 1} / 4...`;
    if (stepCount >= 3) {
      clearInterval(STEP_TIMER);
      document.getElementById('anim-status').textContent = 'Hoàn tất mô phỏng & đo lường!';
      if (onComplete) onComplete();
    }
  }, 950);
}

function renderPlanVisual(plan) {
  if (!plan || !plan.length) return '<div class="p-node"><span class="p-tag">EMPTY</span><span>Không có dòng kế hoạch.</span></div>';
  return plan.map(p => {
    const d = p.detail || '';
    let cls = '', tag = 'OP';
    if (d.includes('SCAN') && !d.includes('USING INDEX') && !d.includes('COVERING INDEX')) { cls = 'scan'; tag = 'SCAN'; }
    else if (d.includes('CORRELATED') || d.includes('TEMP B-TREE') || d.includes('MATERIALIZE')) { cls = 'temp'; tag = 'TEMP/SUB'; }
    else if (d.includes('COVERING INDEX') || d.includes('SEARCH') || d.includes('USING INDEX')) { cls = 'search'; tag = 'INDEX'; }
    return `<div class="p-node ${cls}"><span class="p-tag">${tag}</span><span>${escapeHtml(d)}</span></div>`;
  }).join('');
}

function renderTable(cols, rows, limit=10) {
  if (!cols || !cols.length) return '<div style="color:#64748B; margin-top:8px;">Không có dữ liệu dòng trả về.</div>';
  const show = rows.slice(0, limit);
  let html = '<table class="data-table"><thead><tr>' + cols.map(c => `<th>${escapeHtml(c)}</th>`).join('') + '</tr></thead><tbody>';
  for (const r of show) html += '<tr>' + r.map(v => `<td>${escapeHtml(v === null ? 'NULL' : v)}</td>`).join('') + '</tr>';
  html += '</tbody></table>';
  return html;
}

function filterGroup(prefix, btn) {
  document.querySelectorAll('#cat-filters .pill').forEach(b => b.classList.remove('active'));
  btn.classList.add('active');
  if (prefix === 'all') FILTERED_PRESETS = PRESETS.slice();
  else if (prefix === '19.1') FILTERED_PRESETS = PRESETS.filter(p => p.section.includes('19.1') || p.section.includes('19.2'));
  else if (prefix === '19.3') FILTERED_PRESETS = PRESETS.filter(p => p.section.includes('19.3') || p.section.includes('19.4'));
  else if (prefix === '19.6') FILTERED_PRESETS = PRESETS.filter(p => p.section.includes('19.6') || p.section.includes('19.7'));
  else FILTERED_PRESETS = PRESETS.filter(p => p.section.includes('19.8') || p.section.includes('19.10'));
  populateDropdown();
  if (FILTERED_PRESETS.length) selectPreset(FILTERED_PRESETS[0].id);
}

function populateDropdown() {
  document.getElementById('scenario-select').innerHTML = FILTERED_PRESETS.map(
    p => `<option value="${p.id}">[${escapeHtml(p.section)}] ${escapeHtml(p.title)}</option>`
  ).join('');
}

function prevNextPreset(delta) {
  if (!FILTERED_PRESETS.length) return;
  const idx = FILTERED_PRESETS.findIndex(p => p.id === CURRENT_ID);
  selectPreset(FILTERED_PRESETS[(idx + delta + FILTERED_PRESETS.length) % FILTERED_PRESETS.length].id);
}

function selectPreset(id) {
  CURRENT_ID = id;
  clearInterval(STEP_TIMER);
  CUR_STEP = 0;
  document.getElementById('scenario-select').value = id;
  document.getElementById('anim-status').textContent = 'Sẵn sàng — Nhấn Run & Animate Demo';
  const p = PRESETS.find(x => x.id === id);
  if (!p) return;
  document.getElementById('p-section').textContent = p.section;
  document.getElementById('p-summary').textContent = p.summary;
  document.getElementById('bad-label').textContent = p.bad_label;
  document.getElementById('good-label').textContent = p.good_label;
  document.getElementById('bad-sql').innerHTML = highlightSql(p.bad_sql);
  document.getElementById('good-sql').innerHTML = highlightSql(p.good_sql);
  document.getElementById('p-takeaway').innerHTML = `<strong>Ghi chú giáo trình:</strong> ${escapeHtml(p.takeaway)}`;
  mountScene(id);
  renderStepsList();

  document.getElementById('m-bad').textContent = '--';
  document.getElementById('m-good').textContent = '--';
  document.getElementById('m-speed').textContent = '--';
  document.getElementById('m-rows').textContent = '--';
  document.getElementById('m-rows-box').classList.remove('warn');
  document.getElementById('bad-time').textContent = '';
  document.getElementById('good-time').textContent = '';
  document.getElementById('bad-plan').innerHTML = '<div class="p-node"><span class="p-tag">WAIT</span><span>Nhấn "Run &amp; Animate Demo" ở trên để chạy thật.</span></div>';
  document.getElementById('good-plan').innerHTML = '<div class="p-node"><span class="p-tag">WAIT</span><span>Nhấn "Run &amp; Animate Demo" ở trên để chạy thật.</span></div>';
  document.getElementById('sample-table-wrap').textContent = 'Chưa chạy benchmark.';
}

/* Synchronized 1-Click Run Benchmark + Auto-Step SVG Animation */
async function runAndAnimatePreset() {
  if (!CURRENT_ID) return;
  const btn = document.getElementById('run-preset-btn');
  btn.disabled = true;
  btn.textContent = 'Running & Animating...';

  // Start visual animation (Step 1 -> 2 -> 3 -> 4) in parallel with real DB benchmark
  const animPromise = new Promise(resolve => playSteps(resolve));
  const fetchPromise = fetch(`/api/run-preset?id=${encodeURIComponent(CURRENT_ID)}`).then(r => r.json().then(d => ({ok: r.ok, data: d})));

  try {
    const [_, res] = await Promise.all([animPromise, fetchPromise]);
    if (!res.ok) { alert(res.data.error || 'Error'); return; }
    const data = res.data;
    const bMs = data.bad.elapsed_ms;
    const gMs = data.good.elapsed_ms;
    const pctSaved = bMs > 0 ? ((bMs - gMs) / bMs * 100).toFixed(1) : '0.0';
    document.getElementById('m-bad').textContent = `${bMs.toFixed(2)} ms`;
    document.getElementById('m-good').textContent = `${gMs.toFixed(2)} ms`;
    document.getElementById('m-speed').textContent = `${data.speedup}x (-${pctSaved}%)`;

    const rowsBox = document.getElementById('m-rows-box');
    if (data.expect_diff) {
      const bVal = (data.bad.rows && data.bad.rows[0]) ? data.bad.rows[0][0].toLocaleString() : data.bad.row_count;
      const gVal = (data.good.rows && data.good.rows[0]) ? data.good.rows[0][0].toLocaleString() : data.good.row_count;
      rowsBox.classList.add('warn');
      document.getElementById('m-rows').textContent = `Sai: ${bVal} ≠ ${gVal}`;
    } else {
      rowsBox.classList.remove('warn');
      document.getElementById('m-rows').textContent = `${data.good.row_count.toLocaleString()} (${data.row_match ? 'Khớp 100%' : 'Khác'})`;
    }

    document.getElementById('bad-time').textContent = `${bMs.toFixed(2)} ms`;
    document.getElementById('good-time').textContent = `${gMs.toFixed(2)} ms`;
    document.getElementById('bad-plan').innerHTML = renderPlanVisual(data.bad.plan);
    document.getElementById('good-plan').innerHTML = renderPlanVisual(data.good.plan);
    document.getElementById('sample-table-wrap').innerHTML = renderTable(data.good.columns, data.good.rows, 10);
    document.getElementById('anim-status').textContent = `Hoàn tất! Tối ưu nhanh hơn ${data.speedup}x`;
  } finally {
    btn.disabled = false;
    btn.innerHTML = '&#9654; Run &amp; Animate Demo';
  }
}

async function runSandboxSql(explainOnly=false) {
  const sql = document.getElementById('sandbox-sql').value;
  const errBox = document.getElementById('sb-error');
  errBox.style.display = 'none';
  const resp = await fetch('/api/run-sql', {
    method: 'POST', headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({sql, explain_only: explainOnly})
  });
  const data = await resp.json();
  if (!resp.ok) { errBox.textContent = data.error || 'SQL Error'; errBox.style.display = 'block'; return; }
  if (data.explain_only) {
    document.getElementById('sb-metrics').textContent = 'EXPLAIN Only (Safe mode)';
    document.getElementById('sb-table').innerHTML = '';
  } else {
    document.getElementById('sb-metrics').textContent = `${data.elapsed_ms.toFixed(2)} ms | Rows: ${data.row_count.toLocaleString()}`;
    document.getElementById('sb-table').innerHTML = renderTable(data.columns, data.rows, 20);
  }
  document.getElementById('sb-plan').innerHTML = renderPlanVisual(data.plan);
}

async function loadInit() {
  const metaResp = await fetch('/api/presets');
  const meta = await metaResp.json();
  PRESETS = meta.presets;
  FILTERED_PRESETS = PRESETS.slice();
  populateDropdown();

  const chipsEl = document.getElementById('sandbox-chips');
  chipsEl.innerHTML = meta.snippets.map((s, idx) => `<button class="pill" onclick="loadSnippet(${idx})">${escapeHtml(s.label)}</button>`).join('');
  window._SNIPPETS = meta.snippets;

  const catResp = await fetch('/api/catalog');
  const cat = await catResp.json();
  document.getElementById('db-badge').textContent = `SQLite ${cat.sqlite_version} • ${cat.db_size_mb} MB • 302k rows`;

  const totalSal = cat.salary_histogram.reduce((a, x) => a + x.count, 0) || 1;
  const maxSal = Math.max(...cat.salary_histogram.map(x => x.count), 1);
  document.getElementById('hist-bars').innerHTML = cat.salary_histogram.map(b => `
    <div class="bar-row"><div class="bar-label">${escapeHtml(b.bucket)}</div>
    <div class="bar-track"><div class="bar-fill" style="width:${(b.count/maxSal*100).toFixed(1)}%"></div></div>
    <div class="bar-val">${b.count.toLocaleString()} (${(b.count/totalSal*100).toFixed(1)}%)</div></div>
  `).join('');

  const totalSex = cat.sex_distribution.reduce((a, x) => a + x.count, 0) || 1;
  const maxSex = Math.max(...cat.sex_distribution.map(x => x.count), 1);
  document.getElementById('sex-bars').innerHTML = cat.sex_distribution.map(b => `
    <div class="bar-row"><div class="bar-label">Sex = '${escapeHtml(b.sex)}'</div>
    <div class="bar-track"><div class="bar-fill" style="width:${(b.count/maxSex*100).toFixed(1)}%"></div></div>
    <div class="bar-val">${b.count.toLocaleString()} (${(b.count/totalSex*100).toFixed(1)}%)</div></div>
  `).join('');

  document.getElementById('cat-triggers').innerHTML = (cat.triggers || []).map(t => `
    <div style="margin-bottom:8px;"><strong style="font-size:0.82rem;color:var(--navy);">${escapeHtml(t.name)}</strong><pre class="ddl-box">${escapeHtml(t.sql)}</pre></div>
  `).join('');
  document.getElementById('cat-tables').innerHTML = renderTable(['Table', 'Rows'], cat.tables.map(t => [t.table, t.rows.toLocaleString()]), 20);
  document.getElementById('cat-stat1').innerHTML = renderTable(['Table', 'Index', 'sqlite_stat1'], cat.stat1.map(s => [s.table, s.index, s.stat]), 50);

  if (PRESETS.length) selectPreset(PRESETS[0].id);
}

function loadSnippet(idx) {
  document.getElementById('sandbox-sql').value = window._SNIPPETS[idx].sql;
  document.getElementById('sb-error').style.display = 'none';
}

loadInit();
</script>
</body>
</html>
"""

class DemoRequestHandler(BaseHTTPRequestHandler):
    """HTTP request handler serving the single-file UI and JSON API endpoints."""

    db_path: str = DB_PATH

    def log_message(self, format: str, *args: Any) -> None:
        return  # Keep terminal output quiet during live presentation

    def _send_json(self, status: int, payload: Any) -> None:
        raw = json.dumps(payload).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def _send_html(self, html: str) -> None:
        raw = html.encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Cache-Control", "no-store, no-cache, must-revalidate, max-age=0")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self) -> None:
        parsed = urllib.parse.urlparse(self.path)
        if parsed.path in ("/", "/index.html"):
            self._send_html(HTML_PAGE)
            return
        if parsed.path == "/api/presets":
            self._send_json(200, {"presets": PRESETS, "snippets": SANDBOX_SNIPPETS})
            return
        if parsed.path == "/api/catalog":
            try:
                self._send_json(200, get_catalog_stats(self.db_path))
            except Exception as exc:
                self._send_json(500, {"error": str(exc)})
            return
        if parsed.path == "/api/run-preset":
            qs = urllib.parse.parse_qs(parsed.query)
            preset_id = qs.get("id", [""])[0]
            try:
                self._send_json(200, run_preset_pair(preset_id, self.db_path))
            except KeyError as exc:
                self._send_json(404, {"error": str(exc)})
            except QueryTimeoutError as exc:
                self._send_json(408, {"error": str(exc)})
            except Exception as exc:
                self._send_json(500, {"error": str(exc)})
            return
        self._send_json(404, {"error": "Not found"})

    def do_POST(self) -> None:
        parsed = urllib.parse.urlparse(self.path)
        if parsed.path != "/api/run-sql":
            self._send_json(404, {"error": "Not found"})
            return
        length = int(self.headers.get("Content-Length", "0"))
        body = self.rfile.read(length) if length > 0 else b"{}"
        try:
            payload = json.loads(body.decode("utf-8"))
            sql = payload.get("sql", "")
            explain_only = bool(payload.get("explain_only", False))
            result = run_query_benchmark(sql, db_path=self.db_path, explain_only=explain_only)
            self._send_json(200, result)
        except QueryTimeoutError as exc:
            self._send_json(408, {"error": str(exc)})
        except ValueError as exc:
            self._send_json(400, {"error": str(exc)})
        except sqlite3.Error as exc:
            self._send_json(400, {"error": f"Lỗi SQLite: {exc}"})
        except Exception as exc:
            self._send_json(500, {"error": str(exc)})


def create_server(host: str = "127.0.0.1", port: int = PORT_DEFAULT, db_path: str = DB_PATH) -> ThreadingHTTPServer:
    """Ensure DB exists and construct the HTTP server bound to host:port."""
    if not os.path.exists(db_path):
        build_database(db_path=db_path)
    handler_cls = type(
        "BoundDemoHandler",
        (DemoRequestHandler,),
        {"db_path": db_path},
    )
    return ThreadingHTTPServer((host, port), handler_cls)


def main() -> None:
    parser = argparse.ArgumentParser(description="Chapter 19 Query Optimization Live Demo Server")
    parser.add_argument("--port", type=int, default=PORT_DEFAULT, help="Port to bind (default: 8019)")
    parser.add_argument("--no-browser", action="store_true", help="Do not auto-open the web browser")
    args = parser.parse_args()

    if not os.path.exists(DB_PATH):
        print("Database missing; building company_ch19.db...")
        build_database(DB_PATH)

    server = create_server(port=args.port, db_path=DB_PATH)
    url = f"http://localhost:{args.port}"
    print(f"Chapter 19 Query Optimization Demo running at {url}")
    print("Press Ctrl+C to stop.")
    if not args.no_browser:
        threading.Timer(0.6, functools.partial(webbrowser.open, url)).start()
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nStopping demo server.")
        server.server_close()


if __name__ == "__main__":
    main()
