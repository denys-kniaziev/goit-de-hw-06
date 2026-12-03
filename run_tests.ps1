$ErrorActionPreference = 'Stop'
Push-Location $PSScriptRoot
try {
    & .venv/Scripts/python.exe -m unittest discover -s tests -p test_sensor.py -v
    if ($LASTEXITCODE -ne 0) { throw 'Sensor tests failed.' }
    $windowsPath = $PSScriptRoot.Replace('\', '/')
    $linuxPath = wsl.exe -d Ubuntu -- wslpath -u $windowsPath
    if ($LASTEXITCODE -ne 0) { throw 'Cannot resolve repository path in WSL.' }
    wsl.exe -d Ubuntu -- env PYTHONPATH=/home/denis/spark/python:/home/denis/spark/python/lib/py4j-0.10.9.9-src.zip PYSPARK_PYTHON=/home/denis/spark-env311/bin/python /home/denis/spark-env311/bin/python "$($linuxPath.Trim())/tests/test_streaming.py"
    if ($LASTEXITCODE -ne 0) { throw 'Spark tests failed.' }
} finally {
    Pop-Location
}
