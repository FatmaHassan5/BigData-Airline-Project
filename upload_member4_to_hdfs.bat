@echo off
cd /d "%~dp0"
call hdfs dfs -put -f data\processed\flight_delay_model_data.parquet /user/hp/bigdata_project/advanced/ml/
call hdfs dfs -put -f reports\member4_eda_results.json /user/hp/bigdata_project/processed/
call hdfs dfs -ls -R /user/hp/bigdata_project/advanced/ml
pause
