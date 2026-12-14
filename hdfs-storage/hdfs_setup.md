# HDFS Setup and Data Storage Documentation

## 1. Project Overview

This document describes the HDFS setup, storage structure, dataset upload, configuration, and data accessibility verification for the Big Data Analytics Final Project.

**Assigned Task:** HDFS & Data Storage

**Dataset:** BTS On-Time Reporting Carrier On-Time Performance.

## 2. Environment Configuration

- Operating System: Windows 11
- Hadoop Version: 3.4.2
- Java Version: JDK 17.0.20.1 LTS (64-bit)
- Python Version: 3.13.3
- PySpark Version: 3.5.5
- Apache Spark Version: 3.5.5
- HDFS URI: `hdfs://localhost:9000`
- Deployment: Single-Node HDFS
- Replication Factor: 1
- Block Size: 134217728 bytes (128 MiB)

### Environment Variables

- `HADOOP_HOME`: `C:\hadoop`
- `JAVA_HOME`: `C:\java\jdk-17.0.20.1`

### Hadoop Configuration Files

Configuration directory:

`C:\hadoop\etc\hadoop\`

**core-site.xml**

```xml
<configuration>
    <property>
        <name>fs.defaultFS</name>
        <value>hdfs://localhost:9000</value>
    </property>
</configuration>
```

**hdfs-site.xml**

```xml
<configuration>
    <property>
        <name>dfs.replication</name>
        <value>1</value>
    </property>

    <property>
        <name>dfs.namenode.name.dir</name>
        <value>file:///E:/hadoop_data/namenode</value>
    </property>

    <property>
        <name>dfs.datanode.data.dir</name>
        <value>file:///E:/hadoop_data/datanode</value>
    </property>
</configuration>
```

The configuration values were verified using Hadoop commands:

```cmd
hdfs getconf -confKey fs.defaultFS
hdfs getconf -confKey dfs.replication
hdfs getconf -confKey dfs.blocksize
```

Verified results:

- HDFS URI: `hdfs://localhost:9000`
- Replication: `1`
- Block Size: `134217728` bytes

## 3. HDFS Services

The following Hadoop services were verified as running using the `jps` command:

- NameNode
- DataNode
- SecondaryNameNode

The deployment uses one active DataNode on the local machine.

### Starting HDFS

```cmd
C:\hadoop\sbin\start-dfs.cmd
```

### Stopping HDFS

```cmd
C:\hadoop\sbin\stop-dfs.cmd
```

### Checking Running Services

```cmd
jps
```

### NameNode Web Interface

`http://localhost:9870`

## 4. Storage Configuration

- NameNode Directory: `E:\hadoop_data\namenode`
- DataNode Directory: `E:\hadoop_data\datanode`
- HDFS Project Root: `/user/hp/bigdata_project`

## 5. HDFS Directory Structure

The following project directory structure was created and verified:

```text
/user/hp/bigdata_project/
    raw/
    staging/
    cleaned/
    processed/
    samples/
    mapreduce/
        input/
        output/
    advanced/
        ml/
        streaming/
    logs/
```

### Creating the Directory Structure

The following command was used:

```cmd
hdfs dfs -mkdir -p /user/hp/bigdata_project/raw /user/hp/bigdata_project/staging /user/hp/bigdata_project/cleaned /user/hp/bigdata_project/processed /user/hp/bigdata_project/samples /user/hp/bigdata_project/mapreduce/input /user/hp/bigdata_project/mapreduce/output /user/hp/bigdata_project/advanced/ml /user/hp/bigdata_project/advanced/streaming /user/hp/bigdata_project/logs
```

### Verifying the Directory Structure

```cmd
hdfs dfs -ls -R /user/hp/bigdata_project
```

The directory structure was verified successfully.

The `raw` directory contains the four selected original CSV files. The `mapreduce/input` and `mapreduce/output` directories are currently empty and available for subsequent processing tasks.

## 6. Dataset Information

**Dataset Name:** BTS On-Time Reporting Carrier On-Time Performance.

**Dataset Source:** U.S. Bureau of Transportation Statistics (BTS).

**Official Dataset URL:**

https://www.transtats.bts.gov/Fields.asp?gnoyr_VQ=FGJ

### Selected Data

Four months from 2025 were selected:

- January 2025
- April 2025
- July 2025
- November 2025

### Files Stored in HDFS

| File | Size (bytes) |
|---|---:|
| `flights_2025_01.csv` | 243,177,378 |
| `flights_2025_04.csv` | 264,080,573 |
| `flights_2025_07.csv` | 286,174,102 |
| `flights_2025_11.csv` | 258,071,953 |
| **Total** | **1,051,504,006** |

Total dataset size: approximately 1.05 GB (1002.8 MiB).

**HDFS Storage Location:**

`/user/hp/bigdata_project/raw/`

The selected original CSV files are stored once in the `raw` directory to avoid unnecessary duplication.

## 7. HDFS Data Upload and Operations

### Uploading Files

Example command:

```cmd
hdfs dfs -put E:\data\csv\flights_2025_01.csv /user/hp/bigdata_project/raw/
```

The same command was used for the other three selected CSV files.

### Listing Stored Files

```cmd
hdfs dfs -ls -h /user/hp/bigdata_project/raw
```

### Checking Storage Usage

```cmd
hdfs dfs -du -s -h /user/hp/bigdata_project/raw
```

Verified storage usage:

`1002.8 M`

### Reading Data from HDFS

```cmd
hdfs dfs -cat /user/hp/bigdata_project/raw/flights_2025_01.csv | more
```

This command displays the contents of a stored file page by page.

### Checking File System Health

```cmd
hdfs fsck /user/hp/bigdata_project -files -blocks
```

### Checking DataNode Status and Capacity

```cmd
hdfs dfsadmin -report
```

## 8. HDFS Health Verification

The final HDFS health check returned the following results:

| Metric | Result |
|---|---:|
| Filesystem Status | HEALTHY |
| Number of DataNodes | 1 |
| Number of Racks | 1 |
| Total Directories | 13 |
| Total Files | 4 |
| Total Validated Blocks | 9 |
| Minimally Replicated Blocks | 9 (100%) |
| Over-replicated Blocks | 0 |
| Under-replicated Blocks | 0 |
| Mis-replicated Blocks | 0 |
| Missing Blocks | 0 |
| Corrupt Blocks | 0 |
| Missing Replicas | 0 |

The total validated block size was 1,051,504,006 bytes, with an average block size of 116,833,778 bytes.

All 9 blocks were minimally replicated according to the configured replication factor of 1. No under-replicated, over-replicated, mis-replicated, or corrupt blocks were found.

The filesystem status was confirmed as:

`The filesystem under path '/user/hp/bigdata_project' is HEALTHY.`

All selected dataset files were successfully stored and verified in HDFS.

## 9. DataNode Status and Capacity

The `hdfs dfsadmin -report` command returned:

- Live DataNodes: 1
- Configured Capacity: approximately 140.82 GiB
- Present Capacity: approximately 88.86 GiB
- DFS Remaining Capacity: approximately 87.87 GiB (94.35 GB)
- DFS Used: approximately 1010.63 MiB
- DFS Used Percentage: approximately 1.11%
- Total Blocks: 9
- Under-replicated Blocks: 0
- Corrupt Blocks: 0
- Missing Blocks: 0

The DataNode was active, and no missing, corrupt, or under-replicated blocks were reported.

## 10. PySpark Integration and HDFS Read Test

PySpark was configured and tested successfully with the local HDFS environment.

### Test Configuration

- PySpark Version: 3.5.5
- Spark Version: 3.5.5
- HDFS URI: `hdfs://localhost:9000`
- Input Directory: `/user/hp/bigdata_project/raw/`

### Test Command

```cmd
python -c "from pyspark.sql import SparkSession; s=SparkSession.builder.appName('All_Flights_Test').getOrCreate(); df=s.read.option('header','true').option('inferSchema','false').csv('hdfs://localhost:9000/user/hp/bigdata_project/raw/flights_2025_*.csv'); print('Columns:',len(df.columns)); print('Rows:',df.count()); df.select('FlightDate','Reporting_Airline','Origin','Dest','ArrDelay').show(5,truncate=False); s.stop()"
```

### Test Results

| Metric | Result |
|---|---:|
| Files Read | 4 |
| Columns | 110 |
| Rows | 2,325,675 |
| Read Status | Successful |

The test successfully read all four selected CSV files directly from HDFS and displayed sample records.

The following columns were also accessed successfully:

- `FlightDate`
- `Reporting_Airline`
- `Origin`
- `Dest`
- `ArrDelay`

### CSV Schema Warning

A schema warning appeared during the PySpark read test, indicating that an additional `_c109` column was expected but not found in the CSV data. The exact cause has not been confirmed.

This issue should be investigated during the data-cleaning stage to verify the CSV structure and ensure consistent column formatting.

The data was still read successfully, and all four selected files were accessible from HDFS.

The original files stored in HDFS were not modified by this read test.

**Note:** This test verifies PySpark accessibility to HDFS. It does not represent a multi-node Spark cluster performance evaluation.

## 11. HDFS Permissions

The verified HDFS permissions were:

- Directories: `drwxr-xr-x`
- Files: `-rw-r--r--`

The project directories and files are accessible for reading and listing under the current user permissions.

## 12. Generated Reports

The following reports were generated and saved locally:

1. `E:\data\hdfs_structure.txt`
2. `E:\data\hdfs_fsck_report.txt`

These reports contain the HDFS directory structure and final file system health information.

## 13. Limitations and Notes

- The current deployment is a single-node HDFS environment, not a multi-node cluster.
- The replication factor is configured to 1 because the deployment uses one DataNode.
- The selected original dataset files are stored in the `raw` directory.
- The `mapreduce/input` and `mapreduce/output` directories are currently empty and available for subsequent processing tasks.
- PySpark successfully accessed and read the selected files from HDFS.
- The `_c109` schema warning requires further investigation during data cleaning; its exact cause has not yet been confirmed.
- Hadoop Streaming execution is outside the scope of this assigned HDFS and Data Storage task.

## 14. Conclusion

The HDFS storage environment was successfully configured and verified.

All four selected BTS flight dataset files were uploaded to HDFS, and the filesystem health checks confirmed that all 9 blocks were minimally replicated according to the configured replication factor, with no missing or corrupt blocks.

The project storage structure was created and documented, and PySpark integration was successfully tested, confirming that the selected data can be accessed and read directly from HDFS for subsequent Big Data Analytics processing tasks.
