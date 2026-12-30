# Two-Phase Commit (2PC) Simulator with Write-Ahead Logging (WAL)

## (A) Thông tin Trường, Môn học & Sinh viên

| Thông tin | Chi tiết |
| :--- | :--- |
| **Trường / Khoa** | Khoa Công nghệ Thông tin 2 — Học viện Công nghệ Bưu chính Viễn thông - Phân viện Thành phố Hồ Chí Minh |
| **Môn học phần** | `INT1405` — Các Hệ thống Phân tán (Distributed Systems) |
| **Nhóm bài tập** | Nhóm 2 — Bài giữa kỳ (Midterm Exam Labs) |
| **Chương / Bài giảng** | Lecture 05 — Transactions and Fault Tolerance (Slides 53–54) |
| **Sinh viên thực hiện** | **Lê Vũ Hảo** |
| **Mã sinh viên** | `N23DCCN154` |
| **Email trường** | `n23dccn154@student.ptithcm.edu.vn` |
| **Giảng viên hướng dẫn** | TS. Lê Hà Thanh (`lehathanh@ptithcm.edu.vn`) |

---

## (B) Mô tả bài tập, Hướng dẫn cài đặt & Minh chứng thực thi

### 1. Mô tả bài tập theo yêu cầu môn học
Mô phỏng giao thức đồng thuận nguyên tử **Two-Phase Commit (2PC)** gồm `1 Coordinator` + `3 Participants` (`P1, P2, P3`) chạy trên các TCP Socket Servers với nhật ký bền vững **Write-Ahead Log (WAL)** có `os.fsync()` và mã kiểm toàn vẹn **CRC32**:
- Chuẩn hóa máy trạng thái hữu hạn (FSM) qua hai pha `VOTE_REQUEST` / `VOTE_COMMIT` / `VOTE_ABORT` và `GLOBAL_COMMIT` / `GLOBAL_ABORT`.
- Ghi log đồng bộ xuống đĩa **trước** khi gửi thông điệp mạng (*Write-Ahead Logging invariant*).
- Tiêm lỗi (*Failure Injection*) và phục hồi sau sự cố trên 10 kịch bản `S1`–`S10` (bao gồm tái hiện chính xác `Tx 101 Lock Conflict`, sập nguồn Participant/Coordinator, torn-write & CRC tamper).

**Tiêu chí đánh giá (Rubric):**
- 2PC Protocol & State Machines (40%)
- Stable Storage Write-Ahead Logging (30%)
- Failure Injection & Log Recovery Test (20%)
- Design Report & Documentation (10%)

### 2. Cấu trúc thư mục dự án
- `twopc-lab/twopc/coordinator.py`, `participant.py`, `node.py`: Socket servers Coordinator & 3 Participant với FSM và xử lý sự cố.
- `twopc-lab/twopc/wal.py`: Bộ ghi nhận WAL đồng bộ `fsync` + checksum CRC32 + khôi phục torn-tail.
- `twopc-lab/twopc/cluster.py`, `scenarios.py`, `common.py`: Điều phối cụm, tiêm lỗi và 10 kịch bản `S1`–`S10`.
- `twopc-lab/run_lab.py`, `run_node.py`, `tests/test_lab.py`: Trình chạy và kiểm thử tự động.
- `twopc-lab/output/run_output.txt` & `twopc-lab/sample_output/run_output.txt`: Output chạy thực tế.
- `screenshots/demo_output.png`: Ảnh chụp màn hình kết quả chạy.
- `docs/Bao_Cao_Lab5_Two_Phase_Commit_2PC.docx`: Báo cáo chi tiết thiết kế và thực nghiệm.

### 3. Môi trường & Hướng dẫn cài đặt
- **Công nghệ sử dụng:** Python 3.8+ (thư viện chuẩn `socket`, `threading`, `json`, `zlib`, `os.fsync`, `unittest`).
- **Cài đặt phụ thuộc:**
Không cần cài đặt thư viện ngoài (chỉ cần Python 3.8+).

### 4. Cách thực thi (chạy) chương trình
```bash
# Di chuyển vào thư mục mã nguồn twopc-lab
cd twopc-lab

# 1. Chạy toàn bộ 10 kịch bản kiểm thử (85/85 checks PASS)
python run_lab.py

# 2. Chạy riêng kịch bản S1 (trace mẫu Tx 101 trên Slide 54)
python run_lab.py --only S1

# 3. Chạy unittest suite (10/10 OK)
python -m unittest discover -s tests -v
```

### 5. Ảnh chụp màn hình kết quả chạy chương trình
![Kết quả chạy chương trình Lab 05](screenshots/demo_output.png)

### 6. Báo cáo thiết kế, Phân tích kỹ thuật & Kết quả kiểm thử
#### 6.1. Thiết kế Giao thức 2PC & Write-Ahead Logging (WAL)
- **Máy trạng thái Coordinator (`INIT -> WAIT -> COMMIT/ABORT -> END_TX`):** Ghi log `START_2PC`, `GLOBAL_COMMIT` hoặc `GLOBAL_ABORT` đồng bộ xuống đĩa (`flush()` + `os.fsync()`) **trước** khi gửi bất kỳ gói tin quyết định nào. Bộ kiểm toán `audit_wal_rule()` tự động xác minh thứ tự `WAL:*` luôn đứng trước `SEND:*` trên từng kịch bản.
- **Định dạng WAL chịu lỗi đĩa (`wal.py`):** Mỗi bản ghi dạng `<crc32>\t<json>\n`; khi khởi động lại sau mất điện (`rebuild()`), bản ghi ghi dở cuối file (*torn tail*) được tự động cắt bỏ an toàn và bản ghi bị sai lệch CRC32 sẽ chặn phục hồi phần dữ liệu hỏng.

#### 6.2. Giới hạn Blocking & Cơ chế phục hồi
- **Khôi phục In-Doubt (`S5`, `S8`):** Khi Participant sập trong trạng thái `READY` (đã giữ khóa và bỏ phiếu `VOTE_COMMIT`), lúc khởi động lại sẽ hỏi Coordinator hoặc các Participant đồng đẳng (*Cooperative Termination*) để lấy quyết định cuối (`GLOBAL_COMMIT`/`GLOBAL_ABORT`) và giải phóng khóa.
- **Điểm nghẽn Blocking cố hữu của 2PC (`S9`):** Khi Coordinator chết trong trạng thái `WAIT` đồng thời một Participant đang giữ phiếu (`P1` chết khi đang `READY`) không liên lạc được, các Participant còn lại (`P2, P3`) dù sống vẫn buộc phải giữ khóa và chờ vô hạn (*BLOCKED*) vì không thể chắc chắn `P1` và Coordinator đã chọn Commit hay Abort.

#### 6.3. Kết quả kiểm thử (`run_lab.py` — 85/85 checks PASS, `unittest` 10/10 OK)
| Nhóm kịch bản | Nội dung kiểm chứng | Trạng thái |
| :--- | :--- | :---: |
| **S1 – S2** | `Tx 101` P3 lock conflict (`VOTE_ABORT`) & Commit bền vững qua reboot | `PASS` |
| **S3 – S6** | Participant crash tại `INIT`, chậm mạng, crash ở `READY` & REDO sau log | `PASS` |
| **S7 – S9** | Coordinator crash ở `WAIT` (presumed abort), crash ở `COMMIT` & chứng minh Blocking | `PASS` |
| **S10** | Kiểm thử trực tiếp `fsync`, torn write truncation, CRC32 tamper & WAL audit | `PASS` |

- Log đầy đủ của lần chạy kiểm thử gần nhất: [`twopc-lab/output/run_output.txt`](twopc-lab/output/run_output.txt)
- Báo cáo chi tiết định dạng Word đính kèm: [`docs/Bao_Cao_Lab5_Two_Phase_Commit_2PC.docx`](docs/Bao_Cao_Lab5_Two_Phase_Commit_2PC.docx)
