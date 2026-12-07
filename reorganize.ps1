param([switch]$DryRun)

Set-Location $PSScriptRoot
$moved = 0

$dirs = "1_exploration","2_bronze","3_silver","4_gold","5_scenarios","6_lakehouse_demos","7_governance"
if (-not $DryRun) {
    foreach ($d in $dirs) { New-Item -ItemType Directory -Force "scripts\$d" | Out-Null }
}

$map = @(
 @("exploration\analyze_oceanpulse.py",  "scripts\1_exploration"),
 @("exploration\phase1_checks.py",       "scripts\1_exploration"),
 @("exploration\phase1_make_batches.py", "scripts\1_exploration"),
 @("ingestion\bronze_*.py",              "scripts\2_bronze"),
 @("ingestion\cleanup_bronze.py",        "scripts\2_bronze"),
 @("ingestion\silver_*.py",              "scripts\3_silver"),
 @("ingestion\ref_tables.py",            "scripts\3_silver"),
 @("ingestion\gold_build.py",            "scripts\4_gold"),
 @("ingestion\phase5_*.py",              "scripts\5_scenarios"),
 @("ingestion\phase6_*.py",              "scripts\6_lakehouse_demos"),
 @("ingestion\phase7_*.py",              "scripts\7_governance")
)

foreach ($m in $map) {
    $files = Get-ChildItem -Path $m[0] -File -ErrorAction SilentlyContinue
    foreach ($f in $files) {
        $dest = Join-Path $m[1] $f.Name
        if ($DryRun) { Write-Host "  [dry run] $($f.Name) -> $($m[1])"; continue }
        Move-Item -LiteralPath $f.FullName -Destination $dest
        Write-Host "  moved $($f.Name) -> $($m[1])"
        $moved++
    }
}

Write-Host "`nMoved: $moved file(s)"

if (-not $DryRun -and (Test-Path "ingestion")) {
    $left = Get-ChildItem "ingestion" -Force -Recurse |
            Where-Object { $_.FullName -notmatch "__pycache__" -and -not $_.PSIsContainer }
    if (-not $left) {
        Remove-Item "ingestion" -Recurse -Force
        Write-Host "Empty 'ingestion' folder removed."
    } else {
        Write-Host "'ingestion' still contains:"
        $left | ForEach-Object { Write-Host "  $($_.FullName)" }
    }
}