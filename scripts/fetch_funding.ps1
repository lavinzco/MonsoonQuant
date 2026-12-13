# Public market data only. Run from the fHFT root with PowerShell 7.
$ErrorActionPreference = 'Stop'
$out = 'audit/20261213'
New-Item -ItemType Directory -Force $out | Out-Null
foreach ($symbol in 'US500','SKHYNIX') {
    $url = "https://portfolio-api.bulk.trade/v1/markets/$symbol-USD/funding-rates?from=2026-12-10T23:00:00Z&to=2026-12-13T00:01:00Z"
    $reply = (Invoke-WebRequest -Uri $url -TimeoutSec 20).Content | ConvertFrom-Json -DateKind String
    if ($reply.symbol -ne "$symbol-USD" -or !$reply.rates -or $reply.nextAfter) { throw "Unexpected BULK response $symbol" }
    $reply.rates | Export-Csv -Encoding utf8 "$out/bulk_$symbol.csv"
}
foreach ($period in 3600,60) {
    $rows = foreach ($start in 1796943600,1797076800,1797098400) {
        $body = @{instrument_name='US500-PERP';period=$period;start_timestamp=1000L*$start;end_timestamp=1000L*($start+21600)-1} | ConvertTo-Json
        $reply = Invoke-RestMethod -Uri 'https://api.derive.xyz/v3/public/get_funding_rate_history' -Method Post -Body $body -ContentType 'application/json' -TimeoutSec 20
        if (!$reply.result.funding_rate_history) { throw "Missing Derive history $start" }
        $reply.result.funding_rate_history | Where-Object { $_.currency -eq 'US500' -and $_.timestamp -ge 1000L*$start -and $_.timestamp -lt 1000L*($start+21600) }
    }
    $name = if ($period -eq 60) {'minute'} else {'hourly'}
    $rows | Export-Csv -Encoding utf8 "$out/derive_$name.csv"
}

$ref = (Invoke-WebRequest 'https://api.qfex.com/funding/SKHYNIX-KRW?intervalMinutes=60&fromISO=2026-12-10T23:00:00Z&toISO=2026-12-13T00:00:00Z' -TimeoutSec 20).Content | ConvertFrom-Json -DateKind String
if (!$ref.data) {throw 'Empty QFEX history'}
$ref.data | Export-Csv -Encoding utf8 "$out/qfex_SKHYNIX.csv"
foreach ($coin in 'WLFI','ZRO') {
    $request = @{type='fundingHistory';coin=$coin;startTime=1796943600000;endTime=1797120059999} | ConvertTo-Json
    $history = Invoke-RestMethod -Uri 'https://api.hyperliquid.xyz/info' -Method Post -Body $request -ContentType 'application/json' -TimeoutSec 20
    if (!$history -or ($history.coin | Where-Object {$_ -ne $coin})) {throw "Invalid history $coin"}
    $history | Export-Csv -Encoding utf8 "$out/hl_$coin.csv"
}
