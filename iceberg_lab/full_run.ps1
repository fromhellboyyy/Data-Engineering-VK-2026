$out = "results\full_run.txt"
New-Item -ItemType Directory -Force results | Out-Null
Set-Content -Path $out -Value "" -Encoding ASCII

function Step([string]$title, [string]$scriptArgs) {
    Write-Host "== $title =="
    Add-Content -Path $out -Value "`n########## $title ##########" -Encoding ASCII
    cmd /c "docker run --rm -v ""%CD%:/work"" -w /work iceberg-lab python $scriptArgs >> $out 2>&1"
}

Step "make csv" "make_csv.py"
Step "wipe bucket" "init_storage.py wipe"
Remove-Item catalog\iceberg_catalog.db -ErrorAction SilentlyContinue
Step "bronze" "bronze.py"
Step "silver" "silver.py"
Step "gold v1 hw3 (min 30)" "gold.py --min 30 --mode create --tag hw3"
Step "compare hw3" "compare_hw3.py"
Step "gold v2 (min 10)" "gold.py --min 10 --mode overwrite"
Step "snapshots hw3 vs v2" "snapshots.py hw3"
Step "s3 objects list" "init_storage.py list"
Write-Host "DONE: $out"
