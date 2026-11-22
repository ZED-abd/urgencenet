param(
    [Parameter(Mandatory)]
    [ValidateSet('01_cluster', '02_rdd', '03_dataframes')]
    [string]$Notebook,
    [string]$SparkHome = 'C:\Spark'
)

$ErrorActionPreference = 'Stop'
Set-Location (Split-Path -Parent $PSScriptRoot)
$python = (Get-Command python).Source
$env:SPARK_HOME = $SparkHome
$sparkFiles = Get-ChildItem -LiteralPath (Join-Path $SparkHome 'python/lib') -Filter '*.zip'
$env:PYTHONPATH = ($sparkFiles.FullName -join ';')
$env:PYSPARK_PYTHON = $python
$env:URGENCENET_LOCAL = '1'
$env:SPARK_LOCAL_IP = '127.0.0.1'
$env:SPARK_LOCAL_HOSTNAME = 'localhost'
$env:PYSPARK_SUBMIT_ARGS = '--driver-memory 192m --conf spark.testing.memory=536870912 pyspark-shell'
$env:SPARK_SUBMIT_OPTS = '-Xms48m -XX:+UseSerialGC -XX:ActiveProcessorCount=2 -XX:ReservedCodeCacheSize=64m'
$env:PYTHONUTF8 = '1'

# Les cellules du projet sont du Python standard. Ce lanceur économise un noyau séparé.
& $python scripts/execute_notebook.py "notebooks/$Notebook.ipynb"
exit $LASTEXITCODE

