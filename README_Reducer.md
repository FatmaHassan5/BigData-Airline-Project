# Hadoop Reducer and Combiner: Run Instructions

`scripts/reducer.py` receives the Mapper output sorted by airline (`AIRLINE<TAB>1,DELAY_FLAG`)
and prints one line per airline:

`airline<TAB>completed_flights<TAB>delayed_flights<TAB>delay_percentage`

A flight counts as delayed when its arrival delay is 15 minutes or more.

## Requirements
Windows PowerShell, Python 3 on PATH, Hadoop 3.2.4 installed in `C:\hadoop`.
The reducer uses only the Python standard library.

## Steps
Run from the project root, with the eight `part-*.csv` files in `data\processed\mapper_input_tsv`.

```powershell
# 1. Copy to a path without spaces
mkdir C:\airline\input
copy .\scripts\mapper.py C:\airline\
copy .\scripts\reducer.py C:\airline\
copy .\scripts\combiner.py C:\airline\
copy .\data\processed\mapper_input_tsv\part-*.csv C:\airline\input\
cd C:\airline

# 2. Start HDFS and upload the input
& C:\hadoop\sbin\start-dfs.cmd
hdfs dfs -mkdir -p /airline
hdfs dfs -put input /airline/

# 3. Run Hadoop Streaming (local mode, without YARN)
hadoop jar C:\hadoop\share\hadoop\tools\lib\hadoop-streaming-3.2.4.jar -D "mapreduce.framework.name=local" -mapper "python C:/airline/mapper.py" -combiner "python C:/airline/combiner.py" -reducer "python C:/airline/reducer.py" -input /airline/input -output /airline/output 2>&1 | Tee-Object hadoop_log.txt

# 4. Show the result
hdfs dfs -cat /airline/output/part-*
```

To run again, delete the old output first: `hdfs dfs -rm -r /airline/output`

## Result of the recorded run
2,268,105 input records, 14 airlines, 502,915 delayed flights.

| Run | Records passed to reducer | Job time | Log |
|---|---|---|---|
| Without Combiner | 2,268,105 | 15.15 s | `logs/hadoop_log.txt` |
| With Combiner | 112 | 20.21 s | `logs/hadoop_log_combiner.txt` |

The command above runs with the Combiner. Each time comes from a single run.
Output: `reports/hadoop_output.txt`.
