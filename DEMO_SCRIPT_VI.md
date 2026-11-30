# Kịch Bản Thuyết Trình Demo Thực Tế — Chapter 19: Query Optimization

**Môn học / Lớp:** Cơ sở dữ liệu — `E24CQCE01-N` (PTIT)  
**Giảng viên hướng dẫn:** Cô Nguyễn Thị Tuyết Hải  
**Dữ liệu thực nghiệm (`company_ch19.db`):** Lược đồ `COMPANY` chuẩn Elmasri & Navathe (~26.8 MB, 100.000 `EMPLOYEE`, 200.000 `WORKS_ON`, 2.000 `PROJECT`, 125 `DEPARTMENT`, cùng bảng `MV_DEPT_SUMMARY` có **3 SQLite Triggers** đồng bộ tự động).

---

## 1. Hướng dẫn khởi chạy trước khi lên bảng (Offline 100%)

1. Tải repo về (`git clone https://github.com/dotruc1526/demopart2.git`) rồi mở PowerShell/Terminal tại thư mục `demopart2`:
   ```bash
   cd demopart2
   ```
   *(Lưu ý: ở lần chạy đầu tiên, hệ thống sẽ tự sinh file `company_ch19.db` trong khoảng ~2 giây).*
2. **Cách 1 (Chiếu máy chiếu): Giao diện Web trực quan tiếng Việt**
   ```powershell
   python demo_server.py
   ```
   Trình duyệt tự mở `http://localhost:8019`:
   - Cột trái hiển thị gọn sạch **11 tên demo** (không ghi rối part/người trình bày).
   - Khi bấm chọn một kịch bản, **web KHÔNG tự chạy trước** — hãy **đặt câu hỏi cho cả lớp/cô đoán vế nào nhanh hơn**, rồi mới bấm **"Chạy so sánh (Run)"** để bung kết quả + biểu đồ cột ngang **Trước / Sau**.
   - Cả hai vế được đo trên **buffer pool đã làm ấm (warm run)** để loại bỏ sai số cache lạnh đĩa.
3. **Cách 2 (Dự phòng Terminal): Chạy CLI**
   ```powershell
   python run_cli_demo.py --catalog
   ```
4. **Nếu muốn khởi tạo lại CSDL sạch từ đầu:**
   ```powershell
   python setup_db.py --force
   ```

---

## 2. Hướng dẫn trình diễn 11 Kịch bản Demo (theo mạch lý thuyết Chương 19)

1. **`1. Heuristic Query Tree ('Aquarius' + Bdate)` (Mục 19.1 / Hình 19.2):**
   - Bổ sung đầy đủ cả điều kiện `E.Bdate > '1957-12-31'` giống hệt Truy vấn `Q` trong giáo trình.
   - Giải thích rõ: Vế trái dùng `CROSS JOIN` không phải "mẹo viết SQL tệ" mà là **chốt kỹ thuật ép SQLite giữ nguyên thứ tự cây thô `EMPLOYEE -> WORKS_ON -> PROJECT`** trước tối ưu; Vế phải áp dụng Heuristic đẩy chọn `P.Pname = 'Aquarius'` xuống sớm nhất để rút 2.000 dự án thành 1 dòng (~20x nhanh hơn).
2. **`2. Subquery Unnesting (EXISTS -> Join phẳng)` (Mục 19.2.2):**
   - Vế trái chạy `EXISTS` tương quan thực thụ (`CORRELATED SCALAR SUBQUERY 1` trên toàn bộ 100k `EMPLOYEE`). Vế phải unnest thành Join phẳng xuất phát từ `idx_dept_zip` (`'30332'`) -> `idx_emp_dno` (~7x nhanh hơn, cùng 787 dòng).
3. **`3. Bẫy Semi-Join khi khử EXISTS (Sai kết quả!)` (Mục 19.2.2 — Query `Q(SJ)`):**
   - **Điểm nhấn học thuật rất đắt giá:** Nếu unnest `EXISTS` thành `INNER JOIN` thường mà quên Semi-Join/DISTINCT để đếm phòng ban có nhân viên lương `> 200.000`, kết quả bị phình sai thành **6.939** (nhân bản theo số nhân viên) thay vì **125** phòng ban! Đồng thời `EXISTS` chạy **ngắn mạch** dừng ngay khi gặp nhân viên đầu tiên nên nhanh hơn cả `INNER JOIN`.
4. **`4. View Merging & Đẩy chọn vào View GROUP BY` (Mục 19.2.3):**
   - Không gộp View (`MATERIALIZE`) buộc DBMS tính `GROUP BY` cho toàn bộ 100.000 dòng trước rồi mới lọc `Dno = 5` (~390 ms); View Merging đẩy `WHERE Dno = 5` xuống thẳng bảng gốc qua `idx_emp_dno` (~2–3 ms, **tăng tốc >100 lần**).
5. **`5. OP2 Độ chọn thấp (Dno > 5: S1a vs S6b)` (Mục 19.2.4 & 19.3.3):**
   - Với ~96% số dòng thỏa mãn (~96k dòng), chỉ mục thứ cấp không gom cụm `idx_emp_dno` (`S6b`) nhảy trang đĩa ngẫu nhiên nên **thua nặng** quét tuần tự `S1a` (`NOT INDEXED`).
6. **`6. OP3 Độ chọn cao (Dno = 5: S1a vs S6a)` (Mục 19.3.3):**
   - Đối chiếu ngay với kịch bản 5: Cùng bảng, cùng `idx_emp_dno`, nhưng với `SL ≈ 0.8%` (~787 dòng), chỉ mục thắng tuyệt đối.
7. **`7. Materialized View & Trigger đồng bộ (MV)` (Mục 19.2.4 & 19.4.1):**
   - Thay phép tính `COUNT/SUM/AVG` trên 100k dòng bằng đọc `MV_DEPT_SUMMARY` (125 dòng, <1 ms). Nhấn mạnh CSDL có **3 SQLite Triggers thực thụ (`AFTER INSERT`, `AFTER UPDATE`, `AFTER DELETE`)** cập nhật tăng dần `Emp_count`, `Total_sal`, `Avg_sal` (có thể mở tab Catalog để cho cô xem mã DDL Trigger thật).
8. **`8. Thứ tự phép nối theo chi phí (Q2: Stafford)` (Mục 19.6):**
   - Với 3 bảng (`3! = 6` cây lệch trái), quy hoạch động Selinger loại bỏ nhánh `EMPLOYEE -> DEPARTMENT -> PROJECT` và chọn `PROJECT (Plocation='Stafford', 10 dòng) -> DEPARTMENT -> EMPLOYEE`.
9. **`9. Star Schema Join (Fact WORKS_ON + Dims)` (Mục 19.8):**
   - So sánh quét bảng Fact `WORKS_ON` (200k dòng) + `TEMP B-TREE GROUP BY` với chiến lược lọc Dimension nhỏ (`PROJECT`, `DEPARTMENT`) trước rồi tra Fact qua `idx_wo_pno` (loại bỏ `TEMP B-TREE GROUP BY`).
10. **`10. Top-k Optimization (Salary DESC LIMIT 10)` (Mục 19.7.4):**
    - Loại bỏ toán tử chặn `USE TEMP B-TREE FOR ORDER BY` bằng cách duyệt trực tiếp chỉ mục `idx_emp_sal(Salary DESC, Ssn ASC)` và dừng sớm $O(k)$.
11. **`11. Semantic Optimization (Khử Join khóa ngoại)` (Mục 19.10):**
    - `WORKS_ON.Hours` phân bố đa dạng thực tế (`10..40` giờ); khử bảng `EMPLOYEE` dựa trên ràng buộc khóa ngoại `Essn -> Ssn` bảo toàn đúng `75.024` dòng và `Avg_hours = 34.98` nhưng nhanh hơn ~5 lần.

---

## 3. Sandbox An toàn & Bảo vệ Server (Tab SQL Sandbox)

- **Nút "Chỉ xem EXPLAIN PLAN (An toàn)":** Giúp chiếu thử cây thực thi trước mà không làm treo máy.
- **Bảo vệ Timeout 4.0 giây (`conn.set_progress_handler`):** Nếu gõ nhầm tích Descartes như mẫu chip **`Bẫy Tích Descartes`** (`SELECT COUNT(*) FROM EMPLOYEE E CROSS JOIN WORKS_ON W`), hệ thống tự ngắt an toàn sau 4s và báo lỗi rõ ràng thay vì đơ server.
- **Thử nhanh Histogram / `sqlite_stat1`:** Bấm 2 chip `Sex='M'` (1%) vs `Sex='F'` (99%) và `Xem bảng thống kê sqlite_stat1` để chứng minh vì sao `STAT1` (đoán 50/50 = `50,000`) không đủ nếu thiếu Histogram!

---

## 4. Câu hỏi phản biện dễ gặp từ Giảng viên & Cách trả lời nhanh

1. **Hỏi:** *"Tại sao `BEFORE` trong Preset 1 và 8 phải dùng `CROSS JOIN`?"*
   - **Trả lời:** Trong PostgreSQL/Oracle ta có thể tắt join reordering hoặc dùng hint `/*+ LEADING(...) */`. SQLite không có session flag tắt join optimizer, nên tài liệu chính thức của SQLite quy định `CROSS JOIN` là hint ép đúng thứ tự nối trái-sang-phải như cây thô trước tối ưu, giúp sinh viên nhìn tận mắt chi phí của cây xấu ngay trên cùng một CSDL.
2. **Hỏi:** *"Bảng `MV_DEPT_SUMMARY` là bảng tĩnh hay có đồng bộ khi dữ liệu thay đổi?"*
   - **Trả lời:** Có đồng bộ tăng dần thực thụ ạ! Em đã cài sẵn 3 Trigger `trg_mv_emp_insert`, `trg_mv_emp_update`, `trg_mv_emp_delete` (hiển thị nguyên văn DDL trong tab **System Catalog, Triggers & Histograms**), tính lại `Avg_sal = Total_sal / Emp_count` theo đúng lý thuyết cập nhật tăng dần Mục 19.2.4.
3. **Hỏi:** *"Nếu trong lúc demo gõ nhầm câu SQL nối chéo không điều kiện (Cartesian product) làm treo máy thì sao?"*
   - **Trả lời:** Server chạy ở chế độ chỉ đọc (`PRAGMA query_only = ON`) kết hợp `set_progress_handler` tự động ngắt bất kỳ câu truy vấn nào vượt quá 4 giây, đồng thời có nút **Chỉ xem EXPLAIN PLAN** để kiểm tra cây kế hoạch trước khi thực thi.
4. **Hỏi:** *"Việc chạy vế Before trước vế After có làm kết quả After bị nhanh giả tạo do OS cache không?"*
   - **Trả lời:** Em đã xử lý công bằng ở backend (`warmup=True`): cả hai câu Before và After đều làm ấm trang bộ nhớ buffer pool trước khi đo thời gian thực, nên sự chênh lệch tốc độ phản ánh đúng bản chất thuật toán & chiến lược quét/nối.
