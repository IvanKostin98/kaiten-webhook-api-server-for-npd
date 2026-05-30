@echo off
chcp 65001 >nul
set PYTHONIOENCODING=utf-8
set TEST_MODE=true
set ALERTS_ENABLED=false
cd /d "%~dp0"
python -m pytest tests/pytests -v %*

