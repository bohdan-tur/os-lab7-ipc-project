param(
    [string]$BrokerLog = "out\journal_broker.csv",
    [string]$ArchiveLog = "out\journal_archive.csv",
    [string]$OutLog = "out\journal.csv"
)

$rows = @()
if (Test-Path $BrokerLog) { $rows += Import-Csv -Path $BrokerLog -Delimiter ';' }
if (Test-Path $ArchiveLog) { $rows += Import-Csv -Path $ArchiveLog -Delimiter ';' }

$lines = @("timestamp_ms;pid;role;client_id;req_or_evt;operation;result")
$lines += $rows |
    Sort-Object { [int64]$_.timestamp_ms } |
    ForEach-Object {
        "$($_.timestamp_ms);$($_.pid);$($_.role);$($_.client_id);$($_.req_or_evt);$($_.operation);$($_.result)"
    }

[System.IO.File]::WriteAllLines((Join-Path (Get-Location) $OutLog), $lines, (New-Object System.Text.UTF8Encoding($false)))
Write-Host "[MERGE] Written $($rows.Count) rows to $OutLog"
