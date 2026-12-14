# Times the Hadoop Streaming job on 25/50/75/100 % of the input, with and without the combiner.
# Run from the project root in PowerShell, with HDFS/YARN-less local Hadoop already started (start-dfs.cmd).
#   powershell -ExecutionPolicy Bypass -File scripts\member9\run_mapreduce_scalability.ps1
# Output: results\member9\mapreduce_times.csv  +  mr_output_<pct>_<variant>.txt (for the correctness check)
param(
    [int]$Runs = 3,
    [string]$StreamingJar = "C:\hadoop\share\hadoop\tools\lib\hadoop-streaming-3.2.4.jar"
)
$ErrorActionPreference = "Continue"      # Hadoop writes INFO lines to stderr; do not treat them as errors
$out  = "results\member9"
$csv  = "$out\mapreduce_times.csv"
$log  = "logs\member9_mapreduce_scalability_log.txt"
New-Item -ItemType Directory -Force $out, "logs" | Out-Null
"input_percent,variant,run,seconds" | Out-File $csv -Encoding ascii
"" | Out-File $log -Encoding ascii

$parts = @(Get-ChildItem "data\processed\mapper_input_tsv\part-*.csv" | Sort-Object Name)
if ($parts.Count -eq 0) { throw "No part-*.csv found. Run from the project root." }

foreach ($pct in 25, 50, 75, 100) {
    $k  = [int][math]::Max(1, [math]::Round($parts.Count * $pct / 100))
    $in = "/airline/input_$pct"
    hdfs dfs -rm -r -f $in 2>&1 | Out-Null
    hdfs dfs -mkdir -p $in
    $parts | Select-Object -First $k | ForEach-Object { hdfs dfs -put $_.FullName $in }
    Write-Host "== $pct% : $k part files -> $in"

    foreach ($variant in "no_combiner", "combiner") {
        $o = "/airline/out_${pct}_${variant}"
        for ($r = 1; $r -le $Runs; $r++) {
            hdfs dfs -rm -r -f $o 2>&1 | Out-Null
            $files = "scripts\mapper.py,scripts\reducer.py"
            $jobArgs = @("jar", $StreamingJar)
            if ($variant -eq "combiner") { $files += ",scripts\combiner.py" }
            $jobArgs += @("-files", $files, "-mapper", "python mapper.py")
            if ($variant -eq "combiner") { $jobArgs += @("-combiner", "python combiner.py") }
            $jobArgs += @("-reducer", "python reducer.py", "-input", $in, "-output", $o)

            $sw = [Diagnostics.Stopwatch]::StartNew()
            & hadoop @jobArgs 2>&1 | Out-File -Append -Encoding ascii $log
            $sw.Stop()
            if ($LASTEXITCODE -ne 0) { throw "Hadoop job failed ($pct% $variant run $r). See $log" }
            $sec = [math]::Round($sw.Elapsed.TotalSeconds, 2)
            "$pct,$variant,$r,$sec" | Out-File -Append -Encoding ascii $csv
            Write-Host ("   {0,-12} run {1}: {2} s" -f $variant, $r, $sec)
        }
        # ASCII on purpose: PowerShell's default redirection writes UTF-16 (that is what broke hadoop_output.txt)
        hdfs dfs -cat "$o/part-*" | Out-File -Encoding ascii "$out\mr_output_${pct}_${variant}.txt"
    }
}
Write-Host "Done -> $csv"
