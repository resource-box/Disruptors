# ANALYSIS_REPORT.md / DESIGN_P1.md 검증 시나리오 재현 스크립트
# - 네트워크 없이 로컬 Maven 캐시(%USERPROFILE%\.m2)의 jar만 사용한다.
# - 라이브러리 소스(src/main/java)를 그대로 컴파일해 검증한다 (현재 소스 = 1.1.0).
# 사용: powershell -ExecutionPolicy Bypass -File Agent_Generated\verify\run.ps1 [-SkipPerf]
#
# 클래스 구성
#   VerifyP1    : 1.1.0 P1 적용 검증 (PASS/FAIL 23개 항목)
#   ExitLossP1  : JVM 종료(shutdown hook) 시 미처리 이벤트 유실 여부
#   Verify      : 분석 보고서(1.0.1)의 시나리오 A~G. 1.1.0 소스로 실행하면 C/D/E는 개선된 결과가 나온다
#   ExitLoss    : 분석 보고서(1.0.1)의 JVM 종료 유실 측정용 (1.1.0에서는 shutdown hook 순서 때문에 중간값이 출력됨)
#   YamlLeak    : 라이브러리 jar의 application.yaml이 소비자 설정에 섞이는지 확인
#   Perf/Perf2  : 분석 보고서 I1~I5 측정, PerfP1: 1.1.0 대기 전략별 처리량, PerfAB: 1.0.1/1.1.0 공통 API 처리량
param([switch]$SkipPerf)
$ErrorActionPreference = 'Stop'

$repo  = Resolve-Path (Join-Path $PSScriptRoot '..\..')
$m2    = Join-Path $env:USERPROFILE '.m2\repository'
$out   = Join-Path $env:TEMP 'disruptors-verify'
$sv    = '6.2.19'   # Spring Framework (Boot 3.5.x 계열)
$boot  = '3.5.15'

function Get-Jar($g, $a, $v) {
    $p = Join-Path $m2 ("{0}\{1}\{2}\{1}-{2}.jar" -f ($g -replace '\.', '\'), $a, $v)
    if (-not (Test-Path $p)) { throw "missing jar in local Maven cache: $p" }
    return $p
}

$cp = @(
    (Get-Jar 'com.lmax' 'disruptor' '4.0.0')
    (Get-Jar 'org.springframework' 'spring-core' $sv)
    (Get-Jar 'org.springframework' 'spring-beans' $sv)
    (Get-Jar 'org.springframework' 'spring-aop' $sv)
    (Get-Jar 'org.springframework' 'spring-expression' $sv)
    (Get-Jar 'org.springframework' 'spring-context' $sv)
    (Get-Jar 'org.springframework' 'spring-jcl' $sv)
) -join ';'
$lombok = Get-Jar 'org.projectlombok' 'lombok' '1.18.30'
$bootCp = @((Get-Jar 'org.springframework.boot' 'spring-boot' $boot), (Get-Jar 'org.yaml' 'snakeyaml' '2.4')) -join ';'

Remove-Item -Recurse -Force $out -ErrorAction SilentlyContinue
$lib = Join-Path $out 'libclasses'; $cls = Join-Path $out 'classes'
New-Item -ItemType Directory -Force $lib, $cls | Out-Null

$libSrc = Get-ChildItem (Join-Path $repo 'src\main\java\com\resourcebox\Disruptors\*.java') | ForEach-Object FullName
& javac -encoding UTF-8 --release 17 -proc:full -processorpath $lombok -cp "$cp;$lombok" -d $lib @libSrc
if ($LASTEXITCODE -ne 0) { throw 'library compile failed' }
$hSrc = Get-ChildItem (Join-Path $PSScriptRoot 'src\verify\*.java') | ForEach-Object FullName
& javac -encoding UTF-8 --release 17 -nowarn -cp "$cp;$lib;$bootCp" -d $cls @hSrc
if ($LASTEXITCODE -ne 0) { throw 'harness compile failed' }

# 이하 java 실행은 라이브러리 로그(JUL)를 stderr로 출력한다. Windows PowerShell 5.1은 2>$null로 버린 stderr도
# 오류 레코드로 취급하므로, Stop 상태로 두면 스크립트가 중단된다.
$ErrorActionPreference = 'Continue'

Write-Host '##### VerifyP1 (1.1.0 P1 checks)'
& java -cp "$cp;$lib;$cls" verify.VerifyP1
if ($LASTEXITCODE -ne 0) { Write-Warning 'VerifyP1 reported FAIL items' }

Write-Host '##### ExitLossP1 (x3)'
1..3 | ForEach-Object { & java -cp "$cp;$lib;$cls" verify.ExitLossP1 2>$null | Select-String 'after lifecycle stop' }

Write-Host '##### Verify (analysis report scenarios A~G)'
& java -cp "$cp;$lib;$cls" verify.Verify 2>$null

Write-Host '##### YamlLeak'
$y = Join-Path $out 'yaml'
New-Item -ItemType Directory -Force "$y\libjar", "$y\c1", "$y\c2", "$y\c3" | Out-Null
Copy-Item -Recurse "$lib\com" "$y\libjar\"
# 1.1.0에서는 application.yaml이 삭제되었다. 있는 경우(1.0.x 소스)에만 jar에 넣는다.
$libYaml = Join-Path $repo 'src\main\resources\application.yaml'
if (Test-Path $libYaml) { Copy-Item $libYaml "$y\libjar\" }
& jar cf "$y\Disruptors-lib.jar" -C "$y\libjar" .
Set-Content -Encoding ascii "$y\c1\application.properties" "LMAX.list.size=8`nLMAX.buffer.multiplier=1"
Set-Content -Encoding ascii "$y\c2\application.yaml" "spring:`n  application:`n    name: consumer-app`nLMAX:`n  list:`n    size: 8"
Set-Content -Encoding ascii "$y\c3\application.yaml" "LMAX:`n  list:`n    size: 8"
foreach ($c in 'c1', 'c2', 'c3') {
    & java -cp "$y\$c;$y\Disruptors-lib.jar;$cp;$bootCp;$cls" verify.YamlLeak $c 2>$null | Select-String 'spring.application.name'
}

if (-not $SkipPerf) {
    Write-Host '##### Perf (I1~I4) - 다른 부하가 없는 상태에서 실행할 것'
    & java -Xms512m -Xmx512m -cp "$cp;$lib;$cls" verify.Perf 2>$null
    Write-Host '##### Perf2 (I5) - 동일 토폴로지, 대기 전략만 교체'
    & java -Xms512m -Xmx512m -cp "$cp;$lib;$cls" verify.Perf2 2>$null
    Write-Host '##### PerfP1 - 1.1.0 설정 경로의 대기 전략별 처리량'
    & java -Xms512m -Xmx512m -cp "$cp;$lib;$cls" verify.PerfP1 2>$null
}
