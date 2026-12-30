#!/bin/sh
# Chạy toàn bộ bài lab (Linux/macOS). Kết quả cũng được ghi vào output/run_output.txt
cd "$(dirname "$0")" && python3 run_lab.py "$@"
