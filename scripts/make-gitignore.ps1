<#
GitHub Commit 대상 제외
-------------------------------------------
cd C:\workspace\lakehouse
(1) .\scripts\make-gitignore.ps1
(2) C:\workspace\lakehouse\scripts\make-gitignore.ps1
(3) & "C:\workspace\lakehouse\scripts\make-gitignore.ps1"  #경로에 공백 있을 경우
#>
@"
.spark-tmp/
.venv/
docker/init/
docker/volumes/
jars/
landing/
__pycache__/
*.pyc
.env
.ipynb_checkpoints/
"@ | Out-File -Encoding utf8 .gitignore