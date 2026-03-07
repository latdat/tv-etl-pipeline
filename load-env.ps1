Get-Content $PSScriptRoot\.env `
  | Where-Object { $_ -notmatch '^\s*#' -and $_ -match '=' } `
  | ForEach-Object {
      $name, $value = $_ -split '=', 2
      [System.Environment]::SetEnvironmentVariable($name.Trim(), $value.Trim(), 'Process')
  }

$env:PGPASSWORD = $env:REDSHIFT_PASSWORD
$env:SBT_OPTS   = '-Xmx20g -Xms8g -XX:+UseG1GC'

Write-Host '✅ .env loaded' -ForegroundColor Green