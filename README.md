# Demo Trực Quan Chương 19 — Xử lý & Tối ưu hóa Truy vấn (Query Optimization)

Ứng dụng demo thực nghiệm môn **Cơ sở dữ liệu** (giáo trình *Fundamentals of Database Systems* — Elmasri & Navathe, 7th ed., Chương 19), cho phép chạy và đo trực tiếp `EXPLAIN QUERY PLAN`, thời gian thực thi (trên buffer pool đã làm ấm), biểu đồ Histogram/Catalog và đồng bộ Materialized View bằng Trigger.

> **Không cần cài đặt thư viện ngoài (`pip install`)** — 100% sử dụng Thư viện Chuẩn Python (`http.server`, `sqlite3`, `json`).

---

## 1. Yêu cầu hệ thống

- **Python 3.10 trở lên** (đi kèm SQLite >= 3.35).
- Trình duyệt web hiện đại (Chrome, Edge, Firefox, Safari).

---

## 2. Cách tải về và chạy trên máy bất kỳ

### Cách 1: Tải bằng Git
```bash
git clone https://github.com/uta-saDNex4/SQL-project-Query_Optimization.git
cd SQL-project-Query_Optimization
python demo_server.py
```

### Cách 2: Tải file ZIP từ GitHub
1. Trên GitHub bấm **Code** -> **Download ZIP** và giải nén.
2. **Trên Windows:** bấm đúp file **`run_demo.bat`** (hoặc mở Terminal trong thư mục rồi chạy `python demo_server.py`).
3. **Trên macOS / Linux:**
   ```bash
   python3 demo_server.py
   ```

Trình duyệt sẽ tự mở địa chỉ **`http://localhost:8019`**.  
*(Ở lần chạy đầu tiên, hệ thống tự động tạo cơ sở dữ liệu `company_ch19.db` ~26.8 MB trong khoảng 1–2 giây).*

### Chạy dự phòng trên Terminal (CLI)
```bash
python run_cli_demo.py --catalog
```
Hoặc chạy riêng 1 kịch bản:
```bash
python run_cli_demo.py --preset view_merging
```
Khởi tạo lại cơ sở dữ liệu sạch từ đầu:
```bash
python setup_db.py --force
```

---

## 3. Tính năng chính

- **So sánh Before / After (11 Kịch bản Chương 19):**
  1. `Heuristic Query Tree ('Aquarius' + Bdate)` *(Mục 19.1 / Hình 19.2)*
  2. `Subquery Unnesting (EXISTS -> Join phẳng)` *(Mục 19.2.2)*
  3. `Bẫy Semi-Join khi khử EXISTS (Sai kết quả!)` *(Mục 19.2.2 — Query Q(SJ))*
  4. `View Merging & Đẩy chọn vào View GROUP BY` *(Mục 19.2.3)*
  5. `OP2 Độ chọn thấp (Dno > 5: S1a vs S6b)` *(Mục 19.2.4 & 19.3.3)*
  6. `OP3 Độ chọn cao (Dno = 5: S1a vs S6a)` *(Mục 19.3.3)*
  7. `Materialized View & Trigger đồng bộ (MV)` *(Mục 19.2.4 & 19.4.1)*
  8. `Thứ tự phép nối theo chi phí (Q2: Stafford)` *(Mục 19.6)*
  9. `Star Schema Join (Fact WORKS_ON + Dims)` *(Mục 19.8)*
  10. `Top-k Optimization (Salary DESC LIMIT 10)` *(Mục 19.7.4)*
  11. `Semantic Optimization (Khử Join khóa ngoại)` *(Mục 19.10)*
- **SQL Sandbox An toàn:** Chế độ chỉ đọc (`PRAGMA query_only = ON`), tự ngắt truy vấn vượt quá **4 giây** (`set_progress_handler`), và nút **Chỉ xem EXPLAIN PLAN (An toàn)** trước khi thực thi.
- **System Catalog, Triggers & Histograms:** Hiển thị biểu đồ lệch lương Hình 19.4, phân bố lệch `Sex` (`1% 'M'` vs `99% 'F'`), thống kê `sqlite_stat1` và mã nguồn 3 Triggers (`AFTER INSERT/UPDATE/DELETE`) bảo trì `MV_DEPT_SUMMARY`.

---

## 4. Cấu trúc mã nguồn

| Tệp | Chức năng |
| --- | --- |
| `setup_db.py` | Khởi tạo lược đồ `COMPANY` (~302k+ dòng), index & 3 triggers cho `MV_DEPT_SUMMARY` |
| `demo_server.py` | Web server offline (`localhost:8019`) + API đo thời gian & giao diện so sánh trực quan |
| `run_cli_demo.py` | Công cụ chạy benchmark toàn bộ kịch bản trên terminal |
| `run_demo.bat` | Tập tin khởi chạy nhanh bằng một cú nhấp chuột trên Windows |
| `DEMO_SCRIPT_VI.md` | Kịch bản hướng dẫn thuyết trình và trả lời câu hỏi phản biện |
