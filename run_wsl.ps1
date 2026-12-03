param(
    [Parameter(ValueFromRemainingArguments = $true)]
    [string[]]$SparkArguments
)

$ErrorActionPreference = 'Stop'
$windowsPath = $PSScriptRoot.Replace('\', '/')
$linuxPath = wsl.exe -d Ubuntu -- wslpath -u $windowsPath
if ($LASTEXITCODE -ne 0) { throw 'Cannot resolve repository path in WSL.' }

wsl.exe -d Ubuntu -- env PYSPARK_PYTHON=/home/denis/spark-env311/bin/python /home/denis/spark/bin/spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.10 "$($linuxPath.Trim())/streaming.py" @SparkArguments
if ($LASTEXITCODE -ne 0) { throw 'Spark Streaming failed.' }
