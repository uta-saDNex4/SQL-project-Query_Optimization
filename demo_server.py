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
<title>Chapter 19 Demo — Query Optimization (Elmasri &amp; Navathe)</title>
<style>
  :root {
    --bg: #F1F5F9;
    --surface: #FFFFFF;
    --surface-alt: #F8FAFC;
    --navy: #1E3A5F;
    --navy-deep: #0F233D;
    --blue: #2E5BBA;
    --blue-soft: #EFF6FF;
    --emerald: #059669;
    --emerald-soft: #ECFDF5;
    --emerald-border: #A7F3D0;
    --red: #DC2626;
    --red-soft: #FEF2F2;
    --red-border: #FECACA;
    --amber: #D97706;
    --amber-soft: #FFFBEB;
    --amber-border: #FDE68A;
    --text: #0F172A;
    --text-secondary: #334155;
    --muted: #64748B;
    --border: #CBD5E1;
    --border-light: #E2E8F0;
    --radius: 12px;
    --shadow: 0 2px 10px rgba(15, 23, 42, 0.06);
  }
  * { box-sizing: border-box; }
  body {
    margin: 0;
    font-family: "Inter", "Segoe UI", system-ui, -apple-system, sans-serif;
    background: var(--bg);
    color: var(--text);
    line-height: 1.5;
    font-size: 15px;
    transition: font-size 0.15s ease;
  }
  body.projector-mode {
    font-size: 17.5px;
  }
  header {
    background: linear-gradient(135deg, var(--navy-deep) 0%, var(--navy) 60%, #264B7A 100%);
    color: #fff;
    padding: 16px 28px;
    border-bottom: 3px solid var(--blue);
    display: flex;
    justify-content: space-between;
    align-items: center;
    flex-wrap: wrap;
    gap: 14px;
    box-shadow: 0 4px 12px rgba(15, 35, 61, 0.18);
  }
  header h1 { margin: 0; font-size: 1.35rem; font-weight: 700; letter-spacing: 0.2px; }
  header .sub { font-size: 0.86rem; color: #CBD5E1; margin-top: 3px; }
  .header-actions { display: flex; align-items: center; gap: 10px; flex-wrap: wrap; }
  .badge {
    background: rgba(255, 255, 255, 0.12);
    border: 1px solid rgba(255, 255, 255, 0.28);
    color: #E2E8F0;
    padding: 6px 14px;
    border-radius: 999px;
    font-size: 0.82rem;
    font-weight: 600;
  }
  .proj-btn {
    background: rgba(46, 91, 186, 0.35);
    border: 1px solid #93C5FD;
    color: #FFFFFF;
    padding: 6px 14px;
    border-radius: 999px;
    font-size: 0.82rem;
    font-weight: 600;
    cursor: pointer;
    transition: all 0.15s ease;
  }
  .proj-btn:hover { background: var(--blue); }
  .proj-btn.active { background: #10B981; border-color: #6EE7B7; color: #064E3B; }

  .container { max-width: 1440px; margin: 20px auto; padding: 0 22px 56px; }
  .tabs { display: flex; gap: 10px; margin-bottom: 18px; flex-wrap: wrap; }
  .tab-btn {
    border: 1px solid var(--border);
    background: var(--surface);
    color: var(--navy);
    font-weight: 600;
    padding: 10px 20px;
    border-radius: 10px;
    cursor: pointer;
    font-size: 0.94rem;
    transition: all 0.15s ease;
    box-shadow: 0 1px 2px rgba(0,0,0,0.03);
  }
  .tab-btn:hover { border-color: var(--blue); background: var(--blue-soft); }
  .tab-btn.active {
    background: var(--navy);
    color: #fff;
    border-color: var(--navy);
    box-shadow: 0 4px 12px rgba(30, 58, 95, 0.25);
  }
  .panel { display: none; }
  .panel.active { display: block; }

  .layout {
    display: grid;
    grid-template-columns: 330px 1fr;
    gap: 20px;
    align-items: start;
  }
  @media (max-width: 1020px) {
    .layout { grid-template-columns: 1fr; }
  }
  .card {
    background: var(--surface);
    border: 1px solid var(--border-light);
    border-radius: var(--radius);
    padding: 18px;
    box-shadow: var(--shadow);
  }

  .sidebar-sticky { position: sticky; top: 16px; }
  .preset-list { display: flex; flex-direction: column; gap: 6px; }
  .preset-item {
    text-align: left;
    background: var(--surface-alt);
    border: 1px solid var(--border-light);
    border-left: 4px solid transparent;
    border-radius: 9px;
    padding: 10px 12px;
    cursor: pointer;
    transition: all 0.14s ease;
  }
  .preset-item:hover { background: var(--blue-soft); border-color: #BFDBFE; }
  .preset-item.active {
    background: var(--blue-soft);
    border-color: var(--blue);
    border-left: 4px solid var(--blue);
    box-shadow: 0 2px 6px rgba(46, 91, 186, 0.12);
  }
  .preset-sec { font-size: 0.72rem; font-weight: 700; color: var(--blue); margin-bottom: 2px; }
  .preset-title { font-weight: 600; font-size: 0.89rem; color: var(--navy); margin: 0; }

  .banner {
    background: var(--surface);
    border: 1px solid var(--border-light);
    border-left: 5px solid var(--blue);
    padding: 16px 20px;
    border-radius: var(--radius);
    margin-bottom: 16px;
    display: flex;
    justify-content: space-between;
    align-items: center;
    gap: 16px;
    flex-wrap: wrap;
    box-shadow: var(--shadow);
  }
  .sec-tag {
    display: inline-block;
    background: var(--blue-soft);
    color: var(--blue);
    padding: 2px 10px;
    border-radius: 999px;
    font-size: 0.76rem;
    font-weight: 700;
    letter-spacing: 0.3px;
    margin-bottom: 4px;
  }
  .run-btn {
    background: linear-gradient(135deg, var(--blue) 0%, var(--navy) 100%);
    color: #fff;
    border: none;
    padding: 11px 22px;
    border-radius: 9px;
    font-weight: 700;
    font-size: 0.94rem;
    cursor: pointer;
    white-space: nowrap;
    box-shadow: 0 3px 10px rgba(46, 91, 186, 0.25);
    transition: transform 0.1s ease, box-shadow 0.15s ease;
  }
  .run-btn:hover { transform: translateY(-1px); box-shadow: 0 5px 14px rgba(46, 91, 186, 0.32); }
  .run-btn:disabled { opacity: 0.6; cursor: wait; transform: none; }
  .sec-btn {
    background: var(--surface);
    color: var(--navy);
    border: 1px solid var(--border);
    padding: 10px 18px;
    border-radius: 9px;
    font-weight: 600;
    font-size: 0.92rem;
    cursor: pointer;
    white-space: nowrap;
  }
  .sec-btn:hover { background: var(--surface-alt); border-color: var(--navy); }
  .sec-btn:disabled { opacity: 0.6; cursor: wait; }

  .metrics-bar {
    display: grid;
    grid-template-columns: repeat(auto-fit, minmax(185px, 1fr));
    gap: 14px;
    margin-bottom: 14px;
  }
  .metric-box {
    background: var(--surface);
    border: 1px solid var(--border-light);
    border-radius: var(--radius);
    padding: 14px 16px;
    box-shadow: var(--shadow);
    border-top: 3px solid var(--border);
  }
  .metric-box .label { font-size: 0.78rem; color: var(--muted); font-weight: 600; text-transform: uppercase; letter-spacing: 0.3px; }
  .metric-box .val { font-size: 1.42rem; font-weight: 800; color: var(--navy); margin-top: 4px; }
  .metric-box.bad { border-top-color: var(--red); }
  .metric-box.bad .val { color: var(--red); }
  .metric-box.good { border-top-color: var(--emerald); }
  .metric-box.good .val { color: var(--emerald); }
  .metric-box.speedup { border-top-color: var(--blue); background: var(--blue-soft); }
  .metric-box.speedup .val { color: var(--blue); }
  .metric-box.warn { border-top-color: var(--red); background: var(--red-soft); }
  .metric-box.warn .val { color: var(--red); font-size: 1.08rem; }

  .flow-card {
    background: var(--surface);
    border: 1px solid var(--border-light);
    border-radius: var(--radius);
    padding: 16px 18px;
    margin-bottom: 14px;
    box-shadow: var(--shadow);
  }
  .flow-header {
    display: flex;
    justify-content: space-between;
    align-items: center;
    flex-wrap: wrap;
    gap: 10px;
    margin-bottom: 12px;
  }
  .flow-title { font-weight: 700; font-size: 0.94rem; color: var(--navy); }
  .flow-controls { display: flex; gap: 6px; align-items: center; }
  .step-btn {
    background: var(--surface-alt);
    border: 1px solid var(--border);
    color: var(--navy);
    padding: 4px 11px;
    border-radius: 6px;
    font-size: 0.8rem;
    font-weight: 600;
    cursor: pointer;
  }
  .step-btn:hover { background: var(--blue-soft); border-color: var(--blue); }
  .flow-steps {
    display: grid;
    grid-template-columns: repeat(auto-fit, minmax(175px, 1fr));
    gap: 10px;
    align-items: stretch;
  }
  .flow-node {
    background: var(--surface-alt);
    border: 1px solid var(--border-light);
    border-radius: 9px;
    padding: 10px 12px;
    position: relative;
    cursor: pointer;
    transition: all 0.2s ease;
  }
  .flow-node.active {
    background: var(--blue-soft);
    border-color: var(--blue);
    box-shadow: 0 3px 10px rgba(46, 91, 186, 0.16);
    transform: translateY(-2px);
  }
  .flow-node.good-node.active {
    background: var(--emerald-soft);
    border-color: var(--emerald);
  }
  .flow-node.bad-node.active {
    background: var(--red-soft);
    border-color: var(--red);
  }
  .flow-num {
    display: inline-block;
    font-size: 0.72rem;
    font-weight: 800;
    background: var(--navy);
    color: #fff;
    padding: 1px 7px;
    border-radius: 999px;
    margin-bottom: 5px;
  }
  .flow-node.active .flow-num { background: var(--blue); }
  .flow-node.good-node.active .flow-num { background: var(--emerald); }
  .flow-node.bad-node.active .flow-num { background: var(--red); }
  .flow-node-title { font-weight: 700; font-size: 0.85rem; color: var(--navy); margin-bottom: 3px; }
  .flow-node-desc { font-size: 0.79rem; color: var(--text-secondary); line-height: 1.38; }

  .chart-card {
    background: var(--surface);
    border: 1px solid var(--border-light);
    border-radius: var(--radius);
    padding: 14px 18px;
    margin-bottom: 16px;
    box-shadow: var(--shadow);
  }
  .cmp-row { display: flex; align-items: center; gap: 12px; margin: 8px 0; font-size: 0.88rem; }
  .cmp-label { width: 135px; font-weight: 700; color: var(--navy); }
  .cmp-track { flex: 1; background: #E2E8F0; height: 24px; border-radius: 8px; overflow: hidden; }
  .cmp-fill-bad {
    background: linear-gradient(90deg, #F87171, #DC2626);
    height: 100%;
    transition: width 0.4s cubic-bezier(0.22, 1, 0.36, 1);
  }
  .cmp-fill-good {
    background: linear-gradient(90deg, #34D399, #059669);
    height: 100%;
    transition: width 0.4s cubic-bezier(0.22, 1, 0.36, 1);
  }
  .cmp-val { width: 100px; text-align: right; font-family: "JetBrains Mono", Consolas, monospace; font-weight: 700; }
  .fair-note { font-size: 0.78rem; color: var(--muted); margin-top: 6px; }

  .compare-grid {
    display: grid;
    grid-template-columns: 1fr 1fr;
    gap: 16px;
  }
  @media (max-width: 1150px) {
    .compare-grid { grid-template-columns: 1fr; }
  }
  .side-card {
    border: 1px solid var(--border-light);
    border-radius: var(--radius);
    overflow: hidden;
    background: var(--surface);
    box-shadow: var(--shadow);
  }
  .side-head {
    padding: 12px 16px;
    font-weight: 700;
    font-size: 0.92rem;
    display: flex;
    justify-content: space-between;
    align-items: center;
  }
  .side-head.bad { background: var(--red-soft); color: #991B1B; border-bottom: 2px solid var(--red-border); }
  .side-head.good { background: var(--emerald-soft); color: #065F46; border-bottom: 2px solid var(--emerald-border); }
  .side-body { padding: 14px 16px; }

  pre.sql-box {
    background: #0F172A;
    color: #E2E8F0;
    padding: 12px 14px;
    border-radius: 8px;
    font-family: "JetBrains Mono", Consolas, "Courier New", monospace;
    font-size: 0.84rem;
    line-height: 1.5;
    overflow-x: auto;
    margin: 0 0 14px;
  }
  .kw { color: #60A5FA; font-weight: 700; }
  .str { color: #34D399; }
  .num { color: #FBBF24; }

  .plan-visual {
    display: flex;
    flex-direction: column;
    gap: 6px;
    margin-top: 8px;
  }
  .plan-node {
    display: flex;
    align-items: center;
    gap: 10px;
    background: var(--surface-alt);
    border: 1px solid var(--border-light);
    border-left: 4px solid var(--muted);
    border-radius: 8px;
    padding: 8px 12px;
    font-family: "JetBrains Mono", Consolas, monospace;
    font-size: 0.8rem;
  }
  .plan-node.scan { background: var(--red-soft); border-color: var(--red-border); border-left-color: var(--red); color: #991B1B; }
  .plan-node.search { background: var(--emerald-soft); border-color: var(--emerald-border); border-left-color: var(--emerald); color: #065F46; }
  .plan-node.temp { background: var(--amber-soft); border-color: var(--amber-border); border-left-color: var(--amber); color: #92400E; }
  .plan-badge {
    font-family: "Inter", sans-serif;
    font-size: 0.68rem;
    font-weight: 800;
    padding: 2px 7px;
    border-radius: 5px;
    white-space: nowrap;
    text-transform: uppercase;
  }
  .plan-node.scan .plan-badge { background: #DC2626; color: #fff; }
  .plan-node.search .plan-badge { background: #059669; color: #fff; }
  .plan-node.temp .plan-badge { background: #D97706; color: #fff; }
  .plan-node.other .plan-badge { background: #475569; color: #fff; }
  .plan-arrow { text-align: center; color: var(--muted); font-size: 0.78rem; line-height: 1; user-select: none; }

  .plan-legend {
    display: flex;
    gap: 16px;
    flex-wrap: wrap;
    font-size: 0.79rem;
    color: var(--muted);
    margin-top: 10px;
    padding: 8px 12px;
    background: var(--surface);
    border-radius: 8px;
    border: 1px solid var(--border-light);
  }
  .takeaway {
    margin-top: 14px;
    background: var(--amber-soft);
    border: 1px solid var(--amber-border);
    border-left: 5px solid var(--amber);
    padding: 12px 16px;
    border-radius: var(--radius);
    font-size: 0.92rem;
    color: #78350F;
  }

  table.data-table {
    width: 100%;
    border-collapse: collapse;
    font-size: 0.84rem;
    margin-top: 10px;
  }
  table.data-table th, table.data-table td {
    border: 1px solid var(--border-light);
    padding: 8px 10px;
    text-align: left;
  }
  table.data-table th {
    background: var(--navy);
    color: #fff;
    font-weight: 600;
  }
  table.data-table tr:nth-child(even) td { background: var(--surface-alt); }

  textarea.sql-editor {
    width: 100%;
    min-height: 140px;
    font-family: "JetBrains Mono", Consolas, monospace;
    font-size: 0.92rem;
    padding: 14px;
    border-radius: 10px;
    border: 1px solid var(--border);
    background: #0F172A;
    color: #F8FAFC;
    resize: vertical;
  }
  .chip-row { display: flex; gap: 8px; flex-wrap: wrap; margin: 12px 0; }
  .chip {
    background: var(--surface-alt);
    border: 1px solid var(--border);
    border-radius: 999px;
    padding: 6px 14px;
    font-size: 0.82rem;
    font-weight: 600;
    color: var(--navy);
    cursor: pointer;
    transition: all 0.12s ease;
  }
  .chip:hover { background: var(--blue-soft); border-color: var(--blue); }

  .bar-row { display: flex; align-items: center; gap: 10px; margin: 8px 0; font-size: 0.86rem; }
  .bar-label { width: 125px; font-weight: 600; color: var(--text-secondary); }
  .bar-track { flex: 1; background: #E2E8F0; height: 22px; border-radius: 6px; overflow: hidden; }
  .bar-fill { background: linear-gradient(90deg, var(--navy), var(--blue)); height: 100%; }
  .bar-val { width: 115px; text-align: right; font-family: "JetBrains Mono", Consolas, monospace; font-size: 0.82rem; }
  .error-box {
    background: var(--red-soft);
    border: 1px solid var(--red-border);
    color: #991B1B;
    padding: 10px 14px;
    border-radius: 8px;
    margin-top: 10px;
    font-weight: 600;
  }
  pre.ddl-box {
    background: #0F172A;
    color: #E2E8F0;
    padding: 10px 12px;
    border-radius: 8px;
    font-family: Consolas, monospace;
    font-size: 0.78rem;
    overflow-x: auto;
    margin: 6px 0 0;
  }
</style>
</head>
<body>
<header>
  <div>
    <h1>Chapter 19 Demo: Query Processing &amp; Optimization</h1>
    <div class="sub">COMPANY Schema (Elmasri &amp; Navathe 7th Ed) &bull; Live SQLite Query Planner &amp; Benchmarks &bull; PTIT</div>
  </div>
  <div class="header-actions">
    <button id="proj-toggle" class="proj-btn" onclick="toggleProjectorMode()">Projector Mode (Chữ lớn)</button>
    <div id="db-badge" class="badge">Đang tải thống kê CSDL...</div>
  </div>
</header>

<div class="container">
  <div class="tabs">
    <button class="tab-btn active" onclick="switchTab('benchmarks', this)">1. So sánh Before / After (11 Kịch bản)</button>
    <button class="tab-btn" onclick="switchTab('sandbox', this)">2. SQL Sandbox &amp; EXPLAIN PLAN</button>
    <button class="tab-btn" onclick="switchTab('catalog', this)">3. System Catalog, Triggers &amp; Histograms</button>
  </div>

  <div id="tab-benchmarks" class="panel active">
    <div class="layout">
      <div class="card sidebar-sticky">
        <h3 style="margin-top:0; margin-bottom:10px; color:var(--navy); font-size:1rem;">Kịch bản theo Chương 19</h3>
        <div id="preset-list" class="preset-list"></div>
      </div>

      <div>
        <div class="banner">
          <div style="flex:1; min-width:260px;">
            <div id="p-section" class="sec-tag"></div>
            <h2 id="p-title" style="margin:4px 0 6px; font-size:1.22rem; color:var(--navy);">Chọn một kịch bản demo</h2>
            <div id="p-summary" style="font-size:0.92rem; color:var(--text-secondary);"></div>
          </div>
          <button id="run-preset-btn" class="run-btn" onclick="runCurrentPreset()">&#9654; Chạy so sánh (Run)</button>
        </div>

        <div class="flow-card">
          <div class="flow-header">
            <div class="flow-title">Sơ đồ các bước thuật toán (Step-by-Step Operation Flow)</div>
            <div class="flow-controls">
              <button class="step-btn" onclick="stepFlow(-1)">&#9664; Trước</button>
              <button class="step-btn" onclick="stepFlow(1)">Tiếp &#9654;</button>
              <button class="step-btn" onclick="playFlow()">&#9654; Tự động chạy</button>
            </div>
          </div>
          <div id="flow-steps" class="flow-steps"></div>
        </div>

        <div class="metrics-bar">
          <div class="metric-box bad"><div class="label">Trước tối ưu (Before)</div><div id="m-bad" class="val">--</div></div>
          <div class="metric-box good"><div class="label">Sau tối ưu (After)</div><div id="m-good" class="val">--</div></div>
          <div class="metric-box speedup"><div class="label">Hệ số tăng tốc</div><div id="m-speed" class="val">--</div></div>
          <div id="m-rows-box" class="metric-box"><div class="label">Số dòng kết quả</div><div id="m-rows" class="val">--</div></div>
        </div>

        <div class="chart-card">
          <div class="cmp-row">
            <div class="cmp-label">Trước tối ưu</div>
            <div class="cmp-track"><div id="cmp-bar-bad" class="cmp-fill-bad" style="width:0%"></div></div>
            <div id="cmp-val-bad" class="cmp-val">--</div>
          </div>
          <div class="cmp-row">
            <div class="cmp-label">Sau tối ưu</div>
            <div class="cmp-track"><div id="cmp-bar-good" class="cmp-fill-good" style="width:0%"></div></div>
            <div id="cmp-val-good" class="cmp-val">--</div>
          </div>
          <div class="fair-note">* Đo trên warm buffer pool (sau khi làm ấm bộ đệm) để phản ánh trung thực chi phí kế hoạch thực thi.</div>
        </div>

        <div class="compare-grid">
          <div class="side-card">
            <div class="side-head bad"><span id="bad-label">Trước tối ưu</span><span id="bad-time"></span></div>
            <div class="side-body">
              <pre id="bad-sql" class="sql-box"></pre>
              <strong style="font-size:0.84rem; color:var(--navy);">SƠ ĐỒ THỰC THI (EXPLAIN QUERY PLAN):</strong>
              <div id="bad-plan" class="plan-visual"><div class="plan-node other"><span class="plan-badge">READY</span><span>Nhấn "Chạy so sánh (Run)" để xem kế hoạch thực thi.</span></div></div>
            </div>
          </div>
          <div class="side-card">
            <div class="side-head good"><span id="good-label">Sau tối ưu</span><span id="good-time"></span></div>
            <div class="side-body">
              <pre id="good-sql" class="sql-box"></pre>
              <strong style="font-size:0.84rem; color:var(--navy);">SƠ ĐỒ THỰC THI (EXPLAIN QUERY PLAN):</strong>
              <div id="good-plan" class="plan-visual"><div class="plan-node other"><span class="plan-badge">READY</span><span>Nhấn "Chạy so sánh (Run)" để xem kế hoạch thực thi.</span></div></div>
            </div>
          </div>
        </div>

        <div class="plan-legend">
          <span><strong style="color:#DC2626;">&#9632; FULL SCAN</strong>: Quét toàn bảng (tốn chi phí I/O)</span>
          <span><strong style="color:#059669;">&#9632; INDEX SEARCH / COVERING</strong>: Tra chỉ mục B+-Tree (nhanh)</span>
          <span><strong style="color:#D97706;">&#9632; TEMP B-TREE / SUBQUERY</strong>: Sắp xếp tạm / Truy vấn lồng</span>
        </div>

        <div id="p-takeaway" class="takeaway"></div>

        <div class="card" style="margin-top:16px;">
          <strong style="color:var(--navy);">Dữ liệu mẫu trả về (10 dòng đầu từ câu truy vấn Sau tối ưu)</strong>
          <div id="sample-table-wrap" style="overflow-x:auto; color:var(--muted); margin-top:6px;">Nhấn "Chạy so sánh (Run)" để xem dữ liệu kết quả.</div>
        </div>
      </div>
    </div>
  </div>

  <div id="tab-sandbox" class="panel">
    <div class="card">
      <h3 style="margin-top:0; color:var(--navy);">SQL Sandbox Tương tác (Chỉ đọc &bull; Tự ngắt sau 4s)</h3>
      <div class="chip-row" id="sandbox-chips"></div>
      <textarea id="sandbox-sql" class="sql-editor">SELECT E.Ssn, E.Lname, E.Salary, D.Dname
FROM EMPLOYEE E
JOIN DEPARTMENT D ON E.Dno = D.Dnumber
WHERE E.Salary > 250000
LIMIT 15;</textarea>
      <div style="margin-top:12px; display:flex; gap:10px; align-items:center; flex-wrap:wrap;">
        <button id="sb-run-btn" class="run-btn" onclick="runSandboxSql(false)">&#9654; Thực thi &amp; Đo chi phí</button>
        <button id="sb-exp-btn" class="sec-btn" onclick="runSandboxSql(true)">Chỉ xem EXPLAIN PLAN (An toàn)</button>
        <span id="sb-metrics" style="font-weight:700; color:var(--navy);"></span>
      </div>
      <div id="sb-error" class="error-box" style="display:none;"></div>
      <div style="margin-top:16px;">
        <strong style="color:var(--navy);">SƠ ĐỒ KẾ HOẠCH THỰC THI (EXPLAIN QUERY PLAN)</strong>
        <div id="sb-plan" class="plan-visual"><div class="plan-node other"><span class="plan-badge">INFO</span><span>Nhập SQL hoặc chọn mẫu phía trên rồi bấm Thực thi / Chỉ xem EXPLAIN.</span></div></div>
      </div>
      <div style="margin-top:16px; overflow-x:auto;" id="sb-table"></div>
    </div>
  </div>

  <div id="tab-catalog" class="panel">
    <div class="compare-grid">
      <div class="card">
        <h3 style="margin-top:0; color:var(--navy);">Biểu đồ Histogram Lương (Mục 19.3.3 / Hình 19.4)</h3>
        <div id="hist-bars"></div>
        <h4 style="margin-top:20px; color:var(--navy);">Phân bố lệch giới tính Sex (1% 'M' vs 99% 'F' — Mục 19.9.5)</h4>
        <div id="sex-bars"></div>
        <h4 style="margin-top:20px; color:var(--navy);">Triggers cập nhật tăng dần MV_DEPT_SUMMARY (Mục 19.2.4)</h4>
        <div id="cat-triggers"></div>
      </div>
      <div class="card">
        <h3 style="margin-top:0; color:var(--navy);">Kích thước bảng &amp; Thống kê Catalog (sqlite_stat1)</h3>
        <div id="cat-tables"></div>
        <h4 style="margin-top:18px; color:var(--navy);">Chi tiết thống kê ANALYZE (sqlite_stat1)</h4>
        <div id="cat-stat1" style="max-height:420px; overflow-y:auto;"></div>
      </div>
    </div>
  </div>
</div>

<script>
let PRESETS = [];
let CURRENT_ID = null;
let FLOW_IDX = 0;
let FLOW_TIMER = null;

const OPERATION_FLOWS = {
  heuristic_aquarius: [
    {t: "1. Canonical Tree", d: "Tích Đề-các (E × W) × P rồi mới lọc ở đỉnh cây.", cls: "bad-node"},
    {t: "2. Push SELECT (σ)", d: "Đẩy Pname='Aquarius' xuống PROJECT và Bdate xuống EMPLOYEE.", cls: ""},
    {t: "3. Reorder Leaves", d: "Đảo PROJECT (chỉ còn 1 dòng) lên làm bảng dẫn đầu.", cls: ""},
    {t: "4. Equijoin & Push π", d: "Chuyển × + σ thành ⋈ và cắt bỏ cột thừa trung gian.", cls: "good-node"}
  ],
  subquery_unnesting: [
    {t: "1. Correlated EXISTS", d: "Quét từng dòng trong 100k EMPLOYEE rồi lặp truy vấn con.", cls: "bad-node"},
    {t: "2. Decorrelation", d: "Gỡ bỏ khối lồng ghép vì D.Dnumber là khóa chính duy nhất.", cls: ""},
    {t: "3. Index Lookup", d: "Dùng idx_dept_zip tìm đúng 1 phòng ban Zip='30332'.", cls: ""},
    {t: "4. Index Join", d: "Nối thẳng sang idx_emp_dno lấy đúng nhân viên khớp.", cls: "good-node"}
  ],
  semijoin_trap: [
    {t: "1. Query Q(SJ)", d: "Đếm số DEPARTMENT có ít nhất 1 nhân viên lương > 200k.", cls: ""},
    {t: "2. Inner Join Trap", d: "Unnest thành JOIN thường gây nhân bản số lượng phòng ban!", cls: "bad-node"},
    {t: "3. Semi-Join (S=)", d: "Dùng EXISTS hoặc IN: chỉ giữ mỗi DEPARTMENT tối đa 1 lần.", cls: ""},
    {t: "4. Accurate Count", d: "Kết quả đếm chính xác tuyệt đối số phòng ban thỏa mãn.", cls: "good-node"}
  ],
  view_merging: [
    {t: "1. Materialized View", d: "View GROUP BY gom nhóm toàn bộ 200k WORKS_ON trước khi lọc.", cls: "bad-node"},
    {t: "2. View Merging", d: "Gộp định nghĩa view vào khối truy vấn ngoài (QG → QT).", cls: ""},
    {t: "3. Push Selection", d: "Đẩy Pname='Aquarius' vào trước khi thực hiện GROUP BY.", cls: ""},
    {t: "4. Late Aggregation", d: "Chỉ gom nhóm trên vài dòng sau lọc — giảm mạnh chi phí.", cls: "good-node"}
  ],
  op2_low_selectivity: [
    {t: "1. Range Dno > 5", d: "Độ chọn thấp: khớp hơn 90% số dòng trong 100k EMPLOYEE.", cls: ""},
    {t: "2. Index Range (S6b)", d: "Bắn tia ngẫu nhiên vào từng block rải rác → CS6b rất cao.", cls: "bad-node"},
    {t: "3. Cost Comparison", d: "So sánh CS1a (Table Scan) < CS6b (Secondary Range Index).", cls: ""},
    {t: "4. Choose S1a Scan", d: "Optimizer chủ động chọn Full Table Scan tuần tự cho nhanh.", cls: "good-node"}
  ],
  op3_high_selectivity: [
    {t: "1. Equality Dno = 5", d: "Độ chọn cao: chỉ khớp ~800 / 100,000 nhân viên (0.8%).", cls: ""},
    {t: "2. Linear Scan (S1a)", d: "Quét toàn bộ 100k dòng tốn chi phí rất lớn.", cls: "bad-node"},
    {t: "3. B+-Tree Seek (S6a)", d: "Đi qua x tầng chỉ mục idx_emp_dno đến đúng lá.", cls: ""},
    {t: "4. Choose S6a Index", d: "CS6a = x + 1 + s << b_E → Chọn Index Seek cực nhanh.", cls: "good-node"}
  ],
  materialized_view: [
    {t: "1. Live Aggregation", d: "Mỗi lần hỏi lại quét 100k EMPLOYEE + JOIN + GROUP BY.", cls: "bad-node"},
    {t: "2. Store MV Table", d: "Lưu sẵn kết quả tổng hợp vào bảng MV_DEPT_SUMMARY.", cls: ""},
    {t: "3. Trigger Sync", d: "3 Triggers INSERT/UPDATE/DELETE cập nhật tăng dần.", cls: ""},
    {t: "4. Instant Read", d: "Truy vấn đọc thẳng 125 dòng từ MV chỉ mất < 1 ms.", cls: "good-node"}
  ],
  cost_join_q2: [
    {t: "1. Query Q2 (Stafford)", d: "Nối PROJECT, DEPARTMENT và EMPLOYEE (Hình 19.6).", cls: ""},
    {t: "2. Naive Order", d: "Xuất phát từ EMPLOYEE (100k) quét nối ngược lên → chậm.", cls: "bad-node"},
    {t: "3. Catalog Stats", d: "Dùng thống kê số dòng & chỉ mục PROJ_PLOC, EMP_SSN.", cls: ""},
    {t: "4. Optimal Plan", d: "Lọc PROJECT='Stafford' trước → DEPT → EMP_SSN (chi phí thấp nhất).", cls: "good-node"}
  ],
  star_join: [
    {t: "1. Star Query", d: "Bảng Fact WORKS_ON (200k) nối nhiều bảng Dimension.", cls: ""},
    {t: "2. Scan Fact First", d: "Quét toàn bộ bảng Fact trước gây nghẽn I/O nặng.", cls: "bad-node"},
    {t: "3. Filter Dims First", d: "Lọc các chiều nhỏ (PROJECT, EMPLOYEE) ra tập khóa hẹp.", cls: ""},
    {t: "4. Probe Fact Index", d: "Tra cứu đúng các dòng thỏa mãn trên bảng Fact.", cls: "good-node"}
  ],
  topk_limit: [
    {t: "1. Unindexed Sort", d: "Quét 100k dòng + tạo TEMP B-TREE sắp xếp toàn bộ rồi mới cắt.", cls: "bad-node"},
    {t: "2. Index on Salary", d: "Sử dụng chỉ mục sắp xếp sẵn idx_emp_salary(Salary DESC).", cls: ""},
    {t: "3. Pipelined Scan", d: "Đọc theo thứ tự giảm dần từ đầu chỉ mục B+-Tree.", cls: ""},
    {t: "4. Early Stop (LIMIT)", d: "Dừng ngay khi lấy đủ K=10 dòng đầu tiên (0 sort cost).", cls: "good-node"}
  ],
  semantic_opt: [
    {t: "1. Redundant Join", d: "Truy vấn nối EMPLOYEE với DEPARTMENT dù không lấy cột của D.", cls: "bad-node"},
    {t: "2. Check FK & NOT NULL", d: "Kiểm tra ràng buộc toàn vẹn: mọi E.Dno hợp lệ đều khớp D.Dnumber.", cls: ""},
    {t: "3. Join Elimination", d: "Loại bỏ hoàn toàn bảng DEPARTMENT khỏi cây truy vấn.", cls: ""},
    {t: "4. Single Table Scan", d: "Chỉ cần kiểm tra E.Dno IS NOT NULL trên 1 bảng duy nhất.", cls: "good-node"}
  ]
};

function toggleProjectorMode() {
  document.body.classList.toggle('projector-mode');
  const btn = document.getElementById('proj-toggle');
  btn.classList.toggle('active');
}

function switchTab(id, btn) {
  document.querySelectorAll('.panel').forEach(p => p.classList.remove('active'));
  document.querySelectorAll('.tab-btn').forEach(b => b.classList.remove('active'));
  document.getElementById('tab-' + id).classList.add('active');
  btn.classList.add('active');
}

function highlightSql(sql) {
  let s = escapeHtml(sql);
  s = s.replace(/'([^']*)'/g, `<span class="str">'$1'</span>`);
  s = s.replace(/\b(\d+(?:\.\d+)?)\b/g, `<span class="num">$1</span>`);
  const kws = ['SELECT','FROM','WHERE','CROSS JOIN','INNER JOIN','LEFT JOIN','JOIN','ON','AND','OR','NOT','IN','EXISTS','GROUP BY','HAVING','ORDER BY','LIMIT','DESC','ASC','AS','COUNT','SUM','IS NOT NULL','IS NULL'];
  for (const kw of kws) {
    const re = new RegExp(`\\b(${kw})\\b`, 'g');
    s = s.replace(re, `<span class="kw">$1</span>`);
  }
  return s;
}

function renderFlow(presetId) {
  clearInterval(FLOW_TIMER);
  FLOW_IDX = 0;
  const steps = OPERATION_FLOWS[presetId] || [
    {t: "1. Input Query", d: "Phân tích cú pháp SQL.", cls: ""},
    {t: "2. Transform", d: "Áp dụng quy tắc tương đương / Unnesting.", cls: ""},
    {t: "3. Cost Model", d: "Ước lượng chi phí I/O qua Catalog.", cls: ""},
    {t: "4. Execution", d: "Thực thi kế hoạch tối ưu.", cls: "good-node"}
  ];
  const wrap = document.getElementById('flow-steps');
  wrap.innerHTML = steps.map((st, idx) => `
    <div class="flow-node ${st.cls} ${idx === 0 ? 'active' : ''}" onclick="setFlowStep(${idx})">
      <div class="flow-num">STEP ${idx + 1}</div>
      <div class="flow-node-title">${escapeHtml(st.t)}</div>
      <div class="flow-node-desc">${escapeHtml(st.d)}</div>
    </div>
  `).join('');
}

function setFlowStep(idx) {
  const nodes = document.querySelectorAll('#flow-steps .flow-node');
  if (!nodes.length) return;
  FLOW_IDX = (idx + nodes.length) % nodes.length;
  nodes.forEach((n, i) => n.classList.toggle('active', i === FLOW_IDX));
}

function stepFlow(delta) {
  clearInterval(FLOW_TIMER);
  setFlowStep(FLOW_IDX + delta);
}

function playFlow() {
  clearInterval(FLOW_TIMER);
  setFlowStep(0);
  let count = 0;
  FLOW_TIMER = setInterval(() => {
    count++;
    setFlowStep(FLOW_IDX + 1);
    if (count >= 3) clearInterval(FLOW_TIMER);
  }, 1100);
}

function renderPlanVisual(plan) {
  if (!plan || !plan.length) {
    return '<div class="plan-node other"><span class="plan-badge">EMPTY</span><span>Không có dòng kế hoạch thực thi.</span></div>';
  }
  return plan.map((p, idx) => {
    const d = p.detail || '';
    let cls = 'other';
    let badge = 'STEP';
    if (d.includes('SCAN') && !d.includes('USING INDEX') && !d.includes('COVERING INDEX')) {
      cls = 'scan'; badge = 'FULL SCAN';
    } else if (d.includes('CORRELATED') || d.includes('TEMP B-TREE') || d.includes('MATERIALIZE')) {
      cls = 'temp'; badge = d.includes('CORRELATED') ? 'SUBQUERY' : 'TEMP/SORT';
    } else if (d.includes('COVERING INDEX')) {
      cls = 'search'; badge = 'COVERING IDX';
    } else if (d.includes('SEARCH') || d.includes('USING INDEX')) {
      cls = 'search'; badge = 'INDEX SEEK';
    }
    const arrow = idx > 0 ? '<div class="plan-arrow">&#8595;</div>' : '';
    return `${arrow}<div class="plan-node ${cls}"><span class="plan-badge">${badge}</span><span>${escapeHtml(d)}</span></div>`;
  }).join('');
}

function escapeHtml(s) {
  return String(s).replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
}

function renderTable(cols, rows, limit=10) {
  if (!cols || !cols.length) return '<div style="color:#64748B; margin-top:8px;">Không có dữ liệu dòng trả về.</div>';
  const show = rows.slice(0, limit);
  let html = '<table class="data-table"><thead><tr>' + cols.map(c => `<th>${escapeHtml(c)}</th>`).join('') + '</tr></thead><tbody>';
  for (const r of show) {
    html += '<tr>' + r.map(v => `<td>${escapeHtml(v === null ? 'NULL' : v)}</td>`).join('') + '</tr>';
  }
  html += '</tbody></table>';
  return html;
}

function resetMetricsDisplay() {
  document.getElementById('m-bad').textContent = '--';
  document.getElementById('m-good').textContent = '--';
  document.getElementById('m-speed').textContent = '--';
  document.getElementById('m-rows').textContent = '--';
  document.getElementById('m-rows-box').classList.remove('warn');
  document.getElementById('bad-time').textContent = '';
  document.getElementById('good-time').textContent = '';
  document.getElementById('cmp-bar-bad').style.width = '0%';
  document.getElementById('cmp-bar-good').style.width = '0%';
  document.getElementById('cmp-val-bad').textContent = '--';
  document.getElementById('cmp-val-good').textContent = '--';
  const promptHtml = '<div class="plan-node other"><span class="plan-badge">READY</span><span>Sẵn sàng — Dự đoán kế hoạch rồi nhấn "Chạy so sánh (Run)".</span></div>';
  document.getElementById('bad-plan').innerHTML = promptHtml;
  document.getElementById('good-plan').innerHTML = promptHtml;
  document.getElementById('sample-table-wrap').textContent = 'Nhấn "Chạy so sánh (Run)" để xem dữ liệu kết quả.';
}

function selectPreset(id) {
  CURRENT_ID = id;
  document.querySelectorAll('.preset-item').forEach(el => {
    el.classList.toggle('active', el.dataset.id === id);
  });
  const p = PRESETS.find(x => x.id === id);
  if (!p) return;
  document.getElementById('p-section').textContent = p.section;
  document.getElementById('p-title').textContent = p.title;
  document.getElementById('p-summary').textContent = p.summary;
  document.getElementById('bad-label').textContent = p.bad_label;
  document.getElementById('good-label').textContent = p.good_label;
  document.getElementById('bad-sql').innerHTML = highlightSql(p.bad_sql);
  document.getElementById('good-sql').innerHTML = highlightSql(p.good_sql);
  document.getElementById('p-takeaway').innerHTML = `<strong>Điểm nhấn Chương 19:</strong> ${escapeHtml(p.takeaway)}`;
  renderFlow(id);
  resetMetricsDisplay();
}

async function runCurrentPreset() {
  if (!CURRENT_ID) return;
  const btn = document.getElementById('run-preset-btn');
  btn.disabled = true;
  btn.textContent = 'Đang chạy...';
  try {
    const resp = await fetch(`/api/run-preset?id=${encodeURIComponent(CURRENT_ID)}`);
    const data = await resp.json();
    if (!resp.ok) {
      alert(data.error || 'Lỗi chạy benchmark');
      return;
    }
    const bMs = data.bad.elapsed_ms;
    const gMs = data.good.elapsed_ms;
    document.getElementById('m-bad').textContent = `${bMs.toFixed(2)} ms`;
    document.getElementById('m-good').textContent = `${gMs.toFixed(2)} ms`;
    const pctSaved = bMs > 0 ? ((bMs - gMs) / bMs * 100).toFixed(1) : '0.0';
    document.getElementById('m-speed').textContent = `${data.speedup}x (-${pctSaved}%)`;

    const rowsBox = document.getElementById('m-rows-box');
    if (data.expect_diff) {
      const bVal = (data.bad.rows && data.bad.rows[0]) ? data.bad.rows[0][0].toLocaleString() : data.bad.row_count;
      const gVal = (data.good.rows && data.good.rows[0]) ? data.good.rows[0][0].toLocaleString() : data.good.row_count;
      rowsBox.classList.add('warn');
      document.getElementById('m-rows').textContent = `Bẫy sai: ${bVal} ≠ ${gVal}`;
    } else {
      rowsBox.classList.remove('warn');
      document.getElementById('m-rows').textContent =
        `${data.good.row_count.toLocaleString()} (${data.row_match ? 'Khớp 100%' : 'Khác biệt'})`;
    }

    const maxMs = Math.max(bMs, gMs, 0.01);
    document.getElementById('cmp-bar-bad').style.width = `${Math.max((bMs / maxMs) * 100, 2).toFixed(1)}%`;
    document.getElementById('cmp-bar-good').style.width = `${Math.max((gMs / maxMs) * 100, 2).toFixed(1)}%`;
    document.getElementById('cmp-val-bad').textContent = `${bMs.toFixed(2)} ms`;
    document.getElementById('cmp-val-good').textContent = `${gMs.toFixed(2)} ms`;

    document.getElementById('bad-time').textContent = `${bMs.toFixed(2)} ms`;
    document.getElementById('good-time').textContent = `${gMs.toFixed(2)} ms`;
    document.getElementById('bad-plan').innerHTML = renderPlanVisual(data.bad.plan);
    document.getElementById('good-plan').innerHTML = renderPlanVisual(data.good.plan);
    document.getElementById('sample-table-wrap').innerHTML = renderTable(data.good.columns, data.good.rows, 10);
    setFlowStep(3);
  } finally {
    btn.disabled = false;
    btn.innerHTML = '&#9654; Chạy so sánh (Run)';
  }
}

async function runSandboxSql(explainOnly=false) {
  const sql = document.getElementById('sandbox-sql').value;
  const errBox = document.getElementById('sb-error');
  const runBtn = document.getElementById('sb-run-btn');
  const expBtn = document.getElementById('sb-exp-btn');
  errBox.style.display = 'none';
  runBtn.disabled = true;
  expBtn.disabled = true;
  try {
    const resp = await fetch('/api/run-sql', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({sql, explain_only: explainOnly})
    });
    const data = await resp.json();
    if (!resp.ok) {
      errBox.textContent = data.error || 'Lỗi truy vấn SQL';
      errBox.style.display = 'block';
      document.getElementById('sb-metrics').textContent = '';
      return;
    }
    if (data.explain_only) {
      document.getElementById('sb-metrics').textContent = 'Chế độ Chỉ xem EXPLAIN PLAN (Không quét dữ liệu thật)';
      document.getElementById('sb-table').innerHTML = '';
    } else {
      document.getElementById('sb-metrics').textContent =
        `Thời gian: ${data.elapsed_ms.toFixed(2)} ms | Số dòng: ${data.row_count.toLocaleString()}${data.truncated ? ' (hiện 20 dòng đầu)' : ''}`;
      document.getElementById('sb-table').innerHTML = renderTable(data.columns, data.rows, 20);
    }
    document.getElementById('sb-plan').innerHTML = renderPlanVisual(data.plan);
  } finally {
    runBtn.disabled = false;
    expBtn.disabled = false;
  }
}

async function loadInit() {
  const metaResp = await fetch('/api/presets');
  const meta = await metaResp.json();
  PRESETS = meta.presets;
  const listEl = document.getElementById('preset-list');
  listEl.innerHTML = PRESETS.map(p => `
    <button class="preset-item" data-id="${p.id}" onclick="selectPreset('${p.id}')">
      <div class="preset-sec">${escapeHtml(p.section)}</div>
      <div class="preset-title">${escapeHtml(p.title)}</div>
    </button>
  `).join('');

  const chipsEl = document.getElementById('sandbox-chips');
  chipsEl.innerHTML = meta.snippets.map((s, idx) =>
    `<button class="chip" data-idx="${idx}">${escapeHtml(s.label)}</button>`
  ).join('');
  chipsEl.querySelectorAll('.chip').forEach(btn => {
    btn.onclick = () => {
      document.getElementById('sandbox-sql').value = meta.snippets[btn.dataset.idx].sql;
      document.getElementById('sb-error').style.display = 'none';
      document.getElementById('sb-metrics').textContent = 'Đã nạp mẫu SQL — chọn Thực thi hoặc Chỉ xem EXPLAIN PLAN.';
    };
  });

  const catResp = await fetch('/api/catalog');
  const cat = await catResp.json();
  document.getElementById('db-badge').textContent = `SQLite ${cat.sqlite_version} • ${cat.db_size_mb} MB • 302k+ rows`;

  const totalSal = cat.salary_histogram.reduce((acc, x) => acc + x.count, 0) || 1;
  const maxSal = Math.max(...cat.salary_histogram.map(x => x.count), 1);
  document.getElementById('hist-bars').innerHTML = cat.salary_histogram.map(b => {
    const pct = (b.count / totalSal * 100).toFixed(1);
    return `
      <div class="bar-row">
        <div class="bar-label">${escapeHtml(b.bucket)}</div>
        <div class="bar-track"><div class="bar-fill" style="width:${(b.count/maxSal*100).toFixed(1)}%"></div></div>
        <div class="bar-val">${b.count.toLocaleString()} (${pct}%)</div>
      </div>
    `;
  }).join('');

  const totalSex = cat.sex_distribution.reduce((acc, x) => acc + x.count, 0) || 1;
  const maxSex = Math.max(...cat.sex_distribution.map(x => x.count), 1);
  document.getElementById('sex-bars').innerHTML = cat.sex_distribution.map(b => {
    const pct = (b.count / totalSex * 100).toFixed(1);
    return `
      <div class="bar-row">
        <div class="bar-label">Sex = '${escapeHtml(b.sex)}'</div>
        <div class="bar-track"><div class="bar-fill" style="width:${(b.count/maxSex*100).toFixed(1)}%"></div></div>
        <div class="bar-val">${b.count.toLocaleString()} (${pct}%)</div>
      </div>
    `;
  }).join('');

  document.getElementById('cat-triggers').innerHTML = (cat.triggers || []).map(t => `
    <div style="margin-bottom:10px;">
      <div style="font-size:0.84rem; font-weight:700; color:var(--navy);">${escapeHtml(t.name)} (trên bảng ${escapeHtml(t.table)})</div>
      <pre class="ddl-box">${escapeHtml(t.sql)}</pre>
    </div>
  `).join('') || '<div style="color:var(--muted);">Chưa có trigger.</div>';

  document.getElementById('cat-tables').innerHTML = renderTable(
    ['Bảng', 'Số dòng'],
    cat.tables.map(t => [t.table, t.rows.toLocaleString()]),
    20
  );
  document.getElementById('cat-stat1').innerHTML = renderTable(
    ['Bảng', 'Chỉ mục', 'sqlite_stat1 (n_rows, avg_rows_per_key...)'],
    cat.stat1.map(s => [s.table, s.index, s.stat]),
    50
  );

  if (PRESETS.length) selectPreset(PRESETS[0].id);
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
