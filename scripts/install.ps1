# Bellows release installer for Windows — same contract as scripts/install.sh:
# download bell-<version>-win-x64.zip from GitHub Releases, verify its SHA-256 against
# checksums.txt, drop bell.exe into the install dir and add that dir to the USER PATH.
# NativeAOT means no .NET runtime: Windows 10+ ships the UCRT in-box, that's the whole
# dependency list (belt-and-braces check: a missing UCRT would fail at bell --version).
[CmdletBinding()]
param(
    [string]$Version = $env:BELL_VERSION,   # release tag (v-prefix optional); default: latest
    [string]$Prefix = "$env:LOCALAPPDATA\Programs\bell",
    [string]$Token = $(if ($env:GH_TOKEN) { $env:GH_TOKEN } elseif ($env:GITHUB_TOKEN) { $env:GITHUB_TOKEN } else { '' }),
    [switch]$NoPath                          # skip the PATH edit
)
$ErrorActionPreference = 'Stop'
# PS 5.1 (inbox on Windows) defaults to TLS that GitHub API rejects:
[Net.ServicePointManager]::SecurityProtocol = [Net.ServicePointManager]::SecurityProtocol -bor 3072
$repo = if ($env:BELL_REPO) { $env:BELL_REPO } else { 'patrikpop10/bellows' }

function Invoke-GitHubApi($uri) {
    $headers = @{ Accept = 'application/vnd.github+json' }
    if ($Token) { $headers['Authorization'] = "Bearer $Token" }
    Invoke-RestMethod -Uri $uri -Headers $headers
}

if (-not $Version) {
    $Version = (Invoke-GitHubApi "https://api.github.com/repos/$repo/releases/latest").tag_name
    if (-not $Version) { throw 'could not resolve the latest release (private repo? pass -Token)' }
}
$Version = $Version.TrimStart('v')

$release = Invoke-GitHubApi "https://api.github.com/repos/$repo/releases/tags/v$Version"
$zip = $release.assets | Where-Object { $_.name -eq "bell-$Version-win-x64.zip" }
$sum = $release.assets | Where-Object { $_.name -eq 'checksums.txt' }
if (-not $zip -or -not $sum) { throw "release v$Version is missing the win-x64 asset or checksums.txt" }

$tmp = Join-Path ([IO.Path]::GetTempPath()) "bellows-install-$PID"
New-Item -ItemType Directory -Path $tmp | Out-Null
try {
    $headers = @{}
    if ($Token) { $headers['Authorization'] = "Bearer $Token" }

    function Get-GitHubAsset($asset, $dest) {
        # api.github.com asset URLs need the octet-stream Accept + token (private repo)
        Invoke-WebRequest -Uri "https://api.github.com/repos/$repo/releases/assets/$($asset.id)" `
            -Headers ($headers + @{ Accept = 'application/octet-stream' }) -OutFile $dest -UseBasicParsing
    }

    $zipPath = Join-Path $tmp $zip.name
    $sumPath = Join-Path $tmp 'checksums.txt'
    Get-GitHubAsset $zip $zipPath
    Get-GitHubAsset $sum $sumPath

    # checksums.txt lines: "<hash>  <name>" (binary mode prefixes the name with *)
    $line = Get-Content $sumPath | Where-Object { $_ -match [regex]::Escape($zip.name) } | Select-Object -First 1
    if (-not $line) { throw "checksums.txt has no entry for $($zip.name)" }
    $want = ($line -split '\s+')[0].ToLower()
    $got = (Get-FileHash -Path $zipPath -Algorithm SHA256).Hash.ToLower()
    if ($want -ne $got) { throw "checksum mismatch for $($zip.name): expected $want, got $got" }
    Write-Host "bellows-install: verified $($zip.name) ($got)"

    $stage = Join-Path $tmp 'extract'
    Expand-Archive -Path $zipPath -DestinationPath $stage
    $bell = Join-Path $stage 'bell.exe'
    if (-not (Test-Path $bell)) { throw 'zip did not contain bell.exe' }

    New-Item -ItemType Directory -Path $Prefix -Force | Out-Null
    Move-Item -Path $bell -Destination (Join-Path $Prefix 'bell.exe') -Force

    if (-not $NoPath) {
        $userPath = [Environment]::GetEnvironmentVariable('Path', 'User')
        if (($userPath -split ';') -notcontains $Prefix) {
            [Environment]::SetEnvironmentVariable('Path', "$Prefix;$userPath", 'User')
            Write-Host "bellows-install: added $Prefix to the user PATH — new terminals pick it up"
        }
        $env:Path = "$Prefix;$env:Path"
    }

    & (Join-Path $Prefix 'bell.exe') --version
    Write-Host "bellows-install: installed $Prefix\bell.exe (v$Version, win-x64)"
} finally {
    Remove-Item -Recurse -Force $tmp -ErrorAction SilentlyContinue
}
