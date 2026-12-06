# Chạy thử một job sourcing nguồn -> S3 raw -> job_log; -Mode dry (chỉ đọc nguồn) | local (ghi S3 thật) | glue (mặc định, qua Lambda trigger).
# Yêu cầu cho local/glue: credential còn hạn (. .\docs\iam\assume.ps1).

param(
    [string]$Job = "berka_order",
    [ValidateSet("dry", "local", "glue")]
    [string]$Mode = "glue",
    [string]$EnvName = "dev",
    [string]$Region = "ap-southeast-1"
)

$ErrorActionPreference = "Stop"
$repoRoot = Split-Path -Parent $PSScriptRoot
$python = Join-Path $repoRoot ".venv\Scripts\python.exe"
if (-not (Test-Path $python)) { $python = "python" }
# Console Windows mac dinh cp1252: in duong dan tieng Viet (OneDrive "Tài liệu") lam Python chet UnicodeEncodeError
$env:PYTHONUTF8 = "1"

# Tìm file YAML theo tên job — tên file là duy nhất trên toàn cây (xem sourcing_etl/README.md)
$yml = Get-ChildItem (Join-Path $repoRoot "sourcing_etl\sources") -Recurse -Filter "$Job.yml" |
    Select-Object -First 1
if (-not $yml) { throw "Khong thay sourcing_etl/sources/**/$Job.yml" }
$relYml = $yml.FullName.Substring($repoRoot.Length + 1).Replace("\", "/")

$prefix = "fingraph-$EnvName"
$jobLogTable = "$prefix-src-job-log"

Push-Location $repoRoot
try {
    # ---------- 1. Doc nguon: luon chay truoc, re va bat loi YAML som ----------
    # Goi reader truc tiep (khong qua sourcing.main --dry-run vi runner van ghi RUN# vao DynamoDB).
    Write-Host "== [1] Doc nguon $Job ($relYml)" -ForegroundColor Cyan
    & $python -c @"
from sourcing.config import load_config
from sourcing.readers import build_reader
cfg = load_config('$relYml')
lines, n, first = 0, 0, None
with build_reader(cfg) as r:
    for b in r.read(None):
        lines += len(b.records)
        n += b.meta.get('records', len(b.records))
        first = first or (b.records[0] if b.records else None)
print('  ', lines, 'dong raw |', n, 'ban ghi nghiep vu')
# raw_mode=response: ban ghi nghiep vu nam trong _response theo _records_path
rec = first
if first and '_response' in first:
    rec = first['_response']
    for part in filter(None, (first.get('_records_path') or '').split('.')):
        rec = rec.get(part) if isinstance(rec, dict) else None
    rec = rec[0] if isinstance(rec, list) and rec else rec
if isinstance(rec, dict):
    cols = [k for k in rec if not k.startswith('_src_')]
    print('  ', len(cols), 'cot:', ', '.join(cols[:25]), '...' if len(cols) > 25 else '')
    print('   mau:', {k: rec[k] for k in cols[:12]})
"@
    if ($LASTEXITCODE -ne 0) { throw "Doc nguon that bai — sua YAML truoc khi chay tiep" }
    if ($Mode -eq "dry") { return }

    # ---------- 2. Credential ----------
    if (-not $env:AWS_ACCESS_KEY_ID) {
        throw "Chua co credential. Chay assume.ps1 cua repo ha tang (docs\iam\assume.ps1)"
    }
    # Bucket: bien moi truong LAKEHOUSE_BUCKET, hoac .env (sinh bang scripts/gen-env.ps1 o repo ha tang).
    $bucket = $env:LAKEHOUSE_BUCKET
    $envFile = Join-Path $repoRoot ".env"
    if (-not $bucket -and (Test-Path $envFile)) {
        $bucket = (Get-Content $envFile |
            Where-Object { $_ -match '^LAKEHOUSE_BUCKET=' }) -replace '^LAKEHOUSE_BUCKET=', ''
    }
    if (-not $bucket) {
        throw "Thieu LAKEHOUSE_BUCKET. Dat bien moi truong, hoac sinh .env bang gen-env.ps1 -Out (repo ha tang)"
    }
    Write-Host "== [2] Bucket: $bucket | job_log: $jobLogTable" -ForegroundColor Cyan

    $startedAt = (Get-Date).ToUniversalTime()

    # ---------- 3. Chay ----------
    if ($Mode -eq "local") {
        Write-Host "== [3] Chay tren may, ghi S3 that" -ForegroundColor Cyan
        & $python -m sourcing.main --config $relYml --RAW_BUCKET $bucket --JOBLOG_TABLE $jobLogTable
        if ($LASTEXITCODE -ne 0) { throw "Job that bai (exit $LASTEXITCODE)" }
    }
    else {
        # Chay qua Lambda trigger -> Step Functions tren Glue job DUNG CHUNG cua profile (dung duong chay that).
        $fn = "$prefix-trigger"
        Write-Host "== [3] Lambda $fn {job_id: src.$Job}, doi toi da 14 phut" -ForegroundColor Cyan
        $payload = Join-Path ([System.IO.Path]::GetTempPath()) "run-source-payload.json"
        $out = Join-Path ([System.IO.Path]::GetTempPath()) "run-source-out.json"
        # PS 5.1 nuot dau nhay kep khi truyen JSON cho aws.exe -> ghi file, UTF-8 khong BOM
        [System.IO.File]::WriteAllText($payload, "{`"job_id`": `"src.$Job`", `"chain`": false, `"wait_seconds`": 840}",
            (New-Object System.Text.UTF8Encoding($false)))
        aws lambda invoke --function-name $fn --cli-binary-format raw-in-base64-out `
            --cli-read-timeout 900 --region $Region --payload "file://$payload" $out | Out-Null
        if ($LASTEXITCODE -ne 0) { throw "Khong goi duoc $fn" }
        $res = Get-Content $out -Raw | ConvertFrom-Json
        Write-Host ("   status={0} glue_job={1} run_id={2} release={3}" -f $res.status, $res.glue_job, $res.run_id, $res.etl_release)
        if ($res.console) { Write-Host "   $($res.console)" }
        if (-not $res.ok -or $res.status -ne "SUCCEEDED") {
            Write-Host ($res | ConvertTo-Json -Depth 6) -ForegroundColor Yellow
            throw "Lan chay khong thanh cong: $($res.status) $($res.error)"
        }
    }

    # ---------- 4. Kiem ket qua ----------
    Write-Host "== [4] File moi tren S3" -ForegroundColor Cyan
    $dataset = & $python -c "from sourcing.config import load_config; print(load_config('$relYml').raw_path)"
    aws s3api list-objects-v2 --bucket $bucket --prefix "$dataset/" --region $Region `
        --query "Contents[?LastModified>='$($startedAt.ToString("yyyy-MM-ddTHH:mm:ss"))'].[Key,Size]" --output table

    Write-Host "== [5] Lan chay gan nhat trong job_log" -ForegroundColor Cyan
    # PS 5.1 nuot dau nhay kep khi truyen cho aws.exe -> ghi JSON ra file (xem SETUP-LOG muc 7)
    $tmp = [System.IO.Path]::GetTempFileName()
    $vals = '{":j":{"S":"' + $Job + '"},":p":{"S":"RUN#"}}'
    [System.IO.File]::WriteAllText($tmp, $vals, (New-Object System.Text.UTF8Encoding($false)))
    aws dynamodb query --table-name $jobLogTable --region $Region `
        --key-condition-expression "job_name = :j AND begins_with(run_key, :p)" `
        --expression-attribute-values "file://$tmp" `
        --no-scan-index-forward --max-items 1 `
        --query "Items[0].{run:run_key.S,status:status.S,records:records_written.N,files:files_written.N}" --output table
    Remove-Item $tmp
}
finally {
    Pop-Location
}
