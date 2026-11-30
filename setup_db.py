"""Build and populate the Chapter 19 COMPANY SQLite database (company_ch19.db).

Schema matches Elmasri & Navathe (7th ed.), Chapter 19:
- DEPARTMENT (125 rows)
- EMPLOYEE (100,000 rows, shuffled Dno for realistic nonclustering I/O)
- PROJECT (2,000 rows, including 'Aquarius' and 'Stafford' projects)
- WORKS_ON (200,000 rows)
- MV_DEPT_SUMMARY (Materialized summary view table of dept counts & salaries)
"""

import os
import random
import sqlite3
import time

DB_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "company_ch19.db")


def build_database(db_path: str = DB_PATH, force: bool = False) -> str:
    if os.path.exists(db_path) and not force:
        return db_path
    if os.path.exists(db_path):
        os.remove(db_path)

    t0 = time.perf_counter()
    conn = sqlite3.connect(db_path)
    cur = conn.cursor()
    cur.execute("PRAGMA journal_mode = OFF;")
    cur.execute("PRAGMA synchronous = OFF;")
    cur.execute("PRAGMA temp_store = MEMORY;")

    cur.executescript("""
        CREATE TABLE DEPARTMENT (
            Dnumber INTEGER PRIMARY KEY,
            Dname   TEXT NOT NULL,
            Mgr_ssn TEXT NOT NULL,
            Zipcode TEXT NOT NULL
        );

        CREATE TABLE EMPLOYEE (
            Ssn       TEXT PRIMARY KEY,
            Fname     TEXT NOT NULL,
            Lname     TEXT NOT NULL,
            Bdate     TEXT NOT NULL,
            Address   TEXT NOT NULL,
            Sex       TEXT NOT NULL,
            Salary    INTEGER NOT NULL,
            Super_ssn TEXT,
            Dno       INTEGER NOT NULL REFERENCES DEPARTMENT(Dnumber)
        );

        CREATE TABLE PROJECT (
            Pnumber   INTEGER PRIMARY KEY,
            Pname     TEXT NOT NULL,
            Plocation TEXT NOT NULL,
            Dnum      INTEGER NOT NULL REFERENCES DEPARTMENT(Dnumber)
        );

        CREATE TABLE WORKS_ON (
            Essn  TEXT NOT NULL REFERENCES EMPLOYEE(Ssn),
            Pno   INTEGER NOT NULL REFERENCES PROJECT(Pnumber),
            Hours REAL NOT NULL,
            PRIMARY KEY (Essn, Pno)
        );
    """)

    rng = random.Random(42)

    # 125 departments; department 5 is in Zipcode '30332' (matching Sec. 19.2.2)
    depts = [
        (i, "Research" if i == 5 else f"Dept_{i}", f"{i:09d}", "30332" if i == 5 else f"{30000 + i}")
        for i in range(1, 126)
    ]
    cur.executemany("INSERT INTO DEPARTMENT VALUES (?, ?, ?, ?)", depts)

    # 100,000 employees with skewed salary distribution (matching Fig. 19.4 shape)
    # and randomized Dno (so idx_emp_dno is genuinely nonclustering!)
    salary_buckets = [
        (30000, 40000, 0.22),
        (40000, 70000, 0.38),
        (70000, 120000, 0.21),
        (120000, 200000, 0.12),
        (200000, 500000, 0.07),
    ]
    cum_weights = []
    acc = 0.0
    for lo, hi, w in salary_buckets:
        acc += w
        cum_weights.append((acc, lo, hi))

    def pick_salary():
        r = rng.random()
        for threshold, lo, hi in cum_weights:
            if r <= threshold:
                return rng.randrange(lo, hi + 1, 500)
        return 60000

    emps = []
    for i in range(1, 100001):
        yr = 1950 + (i % 45)
        sex = "M" if i % 100 == 0 else "F"  # 1% M, 99% F (mirrors Sec. 19.9.5 skew!)
        sal = pick_salary()
        super_ssn = f"{((i - 1) // 10) * 10 + 1:09d}"
        dno = rng.randint(1, 125)
        emps.append((
            f"{i:09d}",
            f"Fname_{i}",
            f"Lname_{i}",
            f"{yr:04d}-{(i % 12) + 1:02d}-{(i % 28) + 1:02d}",
            f"{i} Tech Park Ave, Block {i % 500}",
            sex,
            sal,
            super_ssn,
            dno,
        ))
    cur.executemany("INSERT INTO EMPLOYEE VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)", emps)

    # 2,000 projects; #777 is 'Aquarius', 10 projects are in 'Stafford' (NDV=200)
    projs = [
        (
            i,
            "Aquarius" if i == 777 else f"Proj_{i}",
            "Stafford" if i % 200 == 0 else f"City_{i % 200}",
            (i % 125) + 1,
        )
        for i in range(1, 2001)
    ]
    cur.executemany("INSERT INTO PROJECT VALUES (?, ?, ?, ?)", projs)

    # 200,000 WORKS_ON rows (each employee on 2 projects; ~100 employees on Aquarius)
    hour_choices = [10.0, 12.5, 15.0, 20.0, 24.0, 30.0, 35.0, 40.0]
    wo = []
    for i in range(1, 100001):
        p1 = 777 if i <= 100 else ((i % 2000) + 1)
        p2 = ((i * 7) % 2000) + 1
        if p1 == p2:
            p2 = (p1 % 2000) + 1
        wo.append((f"{i:09d}", p1, rng.choice(hour_choices)))
        wo.append((f"{i:09d}", p2, rng.choice(hour_choices)))
    cur.executemany("INSERT INTO WORKS_ON VALUES (?, ?, ?)", wo)

    # Indexes, Materialized Summary View, and Incremental Maintenance Triggers (Sec. 19.2.4)
    cur.executescript("""
        CREATE INDEX idx_emp_dno ON EMPLOYEE(Dno);
        CREATE INDEX idx_emp_sal ON EMPLOYEE(Salary DESC, Ssn ASC);
        CREATE INDEX idx_emp_sex ON EMPLOYEE(Sex);
        CREATE INDEX idx_proj_pname ON PROJECT(Pname);
        CREATE INDEX idx_proj_ploc ON PROJECT(Plocation);
        CREATE INDEX idx_dept_zip ON DEPARTMENT(Zipcode);
        CREATE INDEX idx_dept_mgr ON DEPARTMENT(Mgr_ssn);
        CREATE INDEX idx_wo_pno ON WORKS_ON(Pno);

        CREATE TABLE MV_DEPT_SUMMARY (
            Dno       INTEGER PRIMARY KEY,
            Emp_count INTEGER NOT NULL,
            Total_sal INTEGER NOT NULL,
            Avg_sal   REAL NOT NULL
        );

        INSERT INTO MV_DEPT_SUMMARY (Dno, Emp_count, Total_sal, Avg_sal)
        SELECT Dno, COUNT(*), SUM(Salary), AVG(Salary)
        FROM EMPLOYEE
        GROUP BY Dno;

        CREATE TRIGGER trg_mv_emp_insert
        AFTER INSERT ON EMPLOYEE
        WHEN NEW.Dno IS NOT NULL
        BEGIN
            INSERT INTO MV_DEPT_SUMMARY (Dno, Emp_count, Total_sal, Avg_sal)
            VALUES (NEW.Dno, 1, NEW.Salary, CAST(NEW.Salary AS REAL))
            ON CONFLICT(Dno) DO UPDATE SET
                Emp_count = Emp_count + 1,
                Total_sal = Total_sal + NEW.Salary,
                Avg_sal   = CAST(Total_sal + NEW.Salary AS REAL) / (Emp_count + 1);
        END;

        CREATE TRIGGER trg_mv_emp_delete
        AFTER DELETE ON EMPLOYEE
        WHEN OLD.Dno IS NOT NULL
        BEGIN
            UPDATE MV_DEPT_SUMMARY
            SET Emp_count = Emp_count - 1,
                Total_sal = Total_sal - OLD.Salary,
                Avg_sal   = CASE
                    WHEN Emp_count - 1 > 0
                    THEN CAST(Total_sal - OLD.Salary AS REAL) / (Emp_count - 1)
                    ELSE 0.0
                END
            WHERE Dno = OLD.Dno;
            DELETE FROM MV_DEPT_SUMMARY WHERE Dno = OLD.Dno AND Emp_count <= 0;
        END;

        CREATE TRIGGER trg_mv_emp_update
        AFTER UPDATE OF Salary, Dno ON EMPLOYEE
        BEGIN
            UPDATE MV_DEPT_SUMMARY
            SET Emp_count = Emp_count - 1,
                Total_sal = Total_sal - OLD.Salary,
                Avg_sal   = CASE
                    WHEN Emp_count - 1 > 0
                    THEN CAST(Total_sal - OLD.Salary AS REAL) / (Emp_count - 1)
                    ELSE 0.0
                END
            WHERE Dno = OLD.Dno;
            DELETE FROM MV_DEPT_SUMMARY WHERE Dno = OLD.Dno AND Emp_count <= 0;

            INSERT INTO MV_DEPT_SUMMARY (Dno, Emp_count, Total_sal, Avg_sal)
            VALUES (NEW.Dno, 1, NEW.Salary, CAST(NEW.Salary AS REAL))
            ON CONFLICT(Dno) DO UPDATE SET
                Emp_count = Emp_count + 1,
                Total_sal = Total_sal + NEW.Salary,
                Avg_sal   = CAST(Total_sal + NEW.Salary AS REAL) / (Emp_count + 1);
        END;

        ANALYZE;
    """)
    conn.commit()
    conn.close()
    dt = time.perf_counter() - t0
    print(f"Built {db_path} ({os.path.getsize(db_path):,} bytes) in {dt:.2f}s")
    return db_path


if __name__ == "__main__":
    build_database(force=True)
