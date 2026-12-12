@echo off
cd /d "%~dp0"
python -m jupyter nbconvert --to notebook --execute --inplace --ExecutePreprocessor.timeout=1800 notebooks\Member_4_Feature_Engineering_EDA.ipynb
if errorlevel 1 (echo Member 4 run FAILED) else (echo Member 4 run completed)
pause
