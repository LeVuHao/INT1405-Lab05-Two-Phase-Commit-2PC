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

- Log đầy đủ của lần chạy kiểm thử gần nhất được lưu tại: [`twopc-lab/output/run_output.txt`](twopc-lab/output/run_output.txt)
- Báo cáo chi tiết định dạng Word đính kèm tại: [`docs/Bao_Cao_Lab5_Two_Phase_Commit_2PC.docx`](docs/Bao_Cao_Lab5_Two_Phase_Commit_2PC.docx)
