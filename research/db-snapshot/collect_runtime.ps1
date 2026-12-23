$ErrorActionPreference='Stop'
$root='D:\桌面\考研英语'
Write-Output ('NOW_LOCAL='+(Get-Date -Format o))
Write-Output '--- matching runtime processes (sanitized) ---'
$all=Get-CimInstance Win32_Process
$procs=$all | Where-Object { ($_.CommandLine -and ($_.CommandLine -match '考研英语|v3-orchestrator|full-progress|headless|active-chunk')) -or ($_.Name -match '^(node|python|dsh|DSH)') } | Sort-Object CreationDate
$rows=@()
foreach($p in $procs){
  $cl=[string]$p.CommandLine
  $markers=@()
  foreach($pat in @('v3-orchestrator\.mjs','full-progress\.mjs','stat-v4-session-resource\.mjs','dsh-usage\.mjs','active-chunk','headless','electron','vite','node\.exe','python\.exe')){ if($cl -match $pat){ $markers += $matches[0] } }
  $hasProject=($cl -match '考研英语')
  $rows += [pscustomobject]@{pid=$p.ProcessId;ppid=$p.ParentProcessId;name=$p.Name;createdUtc=if($p.CreationDate){$p.CreationDate.ToUniversalTime().ToString('o')}else{$null};workingSetMB=[math]::Round($p.WorkingSetSize/1MB,1);hasProjectPath=$hasProject;cmdMarkers=($markers -join ',');cmdLen=$cl.Length}
}
$rows | ConvertTo-Json -Depth 5
Write-Output '--- process name counts ---'
Get-Process | Where-Object {$_.ProcessName -match 'node|python|dsh'} | Group-Object ProcessName | Select-Object Name,Count | ConvertTo-Json
Write-Output '--- selected runtime file metadata ---'
$files=@('var\production\v3-control.sqlite','var\production\v3-control.sqlite-wal','var\production\v3-control.sqlite-shm','var\production\scheduler.sqlite','var\pipeline.sqlite','reports\full-production-status.v1.json','reports\v3-execution-checkpoint.v1.json','reports\v3-execution-checkpoint.v1.md','var\v3-tasks\active-chunk.json','var\v3-tasks\last-claim.json','var\v3-tasks\current-session.json')
$out=@()
foreach($rel in $files){
  $f=Join-Path $root $rel
  if(Test-Path -LiteralPath $f){ $fi=Get-Item -LiteralPath $f; $out += [pscustomobject]@{relative=$rel;length=$fi.Length;mtimeUtc=$fi.LastWriteTimeUtc.ToString('o');mtimeLocalPlus08=$fi.LastWriteTime.ToString('o')} } else { $out += [pscustomobject]@{relative=$rel;length=$null;mtimeUtc='MISSING';mtimeLocalPlus08=$null} }
}
$out | ConvertTo-Json -Depth 5
Write-Output '--- recent local write groups (last 20 min) ---'
$cut=(Get-Date).AddMinutes(-20)
$groups=@{}
Get-ChildItem -LiteralPath $root -Recurse -File -Force -ErrorAction SilentlyContinue | Where-Object { $_.LastWriteTime -ge $cut -and $_.FullName -notmatch '\\.git\\|\\.idea\\|\.tmp-' } | ForEach-Object {
  $rel=$_.FullName.Substring($root.Length+1)
  $parts=$rel.Split('\\')
  if($parts.Length -ge 3){$key=($parts[0..1] -join '/')}else{$key=$parts[0]}
  if(-not $groups.ContainsKey($key)){ $groups[$key]=[pscustomobject]@{group=$key;files=0;maxMtimeUtc=$_.LastWriteTimeUtc.ToString('o');sampleExt=$_.Extension} }
  $groups[$key].files += 1
  if($_.LastWriteTimeUtc.ToString('o') -gt $groups[$key].maxMtimeUtc){ $groups[$key].maxMtimeUtc=$_.LastWriteTimeUtc.ToString('o') }
}
$groups.Values | Sort-Object maxMtimeUtc -Descending | Select-Object -First 20 | ConvertTo-Json -Depth 5
Write-Output '--- latest reports files ---'
Get-ChildItem -LiteralPath (Join-Path $root 'reports') -File | Sort-Object LastWriteTime -Descending | Select-Object -First 8 Name,Length,@{n='mtimeUtc';e={$_.LastWriteTimeUtc.ToString('o')}},@{n='mtimeLocalPlus08';e={$_.LastWriteTime.ToString('o')}} | ConvertTo-Json -Depth 5