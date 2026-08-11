<#
Nessie(metadata) + MinIO(data) 동시 초기화
-------------------------------------------
cd C:\workspace\lakehouse\scripts
(1) .\reset-lakehouse.ps1
(2) C:\workspace\lakehouse\scripts\reset-lakehouse.ps1
(3) & "C:\workspace\lakehouse\scripts\reset-lakehouse.ps1"  #경로에 공백 있을 경우
#>
$ErrorActionPreference = "Stop"
Push-Location "$PSScriptRoot\..\docker"
try {
    docker compose --profile core down
    Remove-Item -Recurse -Force ".\volumes\minio", ".\volumes\nessie" -ErrorAction SilentlyContinue
    docker compose --profile core up -d
    Write-Host ">>> Nessie(metadata) + MinIO(data) 동시 초기화 완료"
} finally { Pop-Location }