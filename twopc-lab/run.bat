@echo off
REM Chay toan bo bai lab (Windows). Ket qua cung duoc ghi vao output\run_output.txt
cd /d "%~dp0"
python run_lab.py %*
