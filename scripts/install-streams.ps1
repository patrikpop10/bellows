# Bellows Streams sidecar installer for Windows — same contract as scripts/install-streams.sh:
# download bstreams-<version>-win-x64.zip from the latest `bstreams-v*` GitHub Release, verify
# its SHA-256 against checksums.txt, drop bstreams.exe into the install dir and add that dir to
# the USER PATH. NativeAOT means no .NET runtime: Windows 10+ ships the UCRT in-box.
[CmdletBinding()]
param(
    [string]$Version = $env:BSTREAMS_VERSION,   # release tag (bstreams-v-prefix / v-prefix optional); default: latest
    [string]$Prefix = "$env:LOCALAPPDATA\Programs\bstreams",
    [string]$Token = $(if ($env:GH_TOKEN) { $env:GH_TOKEN } elseif ($env:GITHUB_TOKEN) { $env:GITHUB_TOKEN } else { '' }),
    [switch]$NoPath                          # skip the PATH edit
)
$ErrorActionPreference = 'Stop'
# PS 5.1 (inbox on Windows) defaults to TLS that GitHub API rejects:
[Net.ServicePointManager]::SecurityProtocol = [Net.ServicePointManager]::SecurityProtocol -bor 3072
$repo = if ($env:BSTREAMS_REPO) { $env:BSTREAMS_REPO } else { 'patrikpop10/bellows' }

function Invoke-GitHubApi($uri) {
    $headers = @{ Accept = 'application/vnd.github+json' }
    if ($Token) { $headers['Authorization'] = "Bearer $Token" }
    Invoke-RestMethod -Uri $uri -Headers $headers
}

if (-not $Version) {
    # Streams releases use the separate bstreams-v* tag line; GitHub releases/latest belongs to bell.
    $releases = @(Invoke-GitHubApi "https://api.github.com/repos/$repo/releases?per_page=100")
    $rel = $releases | Where-Object { $_.tag_name -like 'bstreams-v*' } | Select-Object -First 1
    if (-not $rel) { throw 'could not resolve the latest Streams release (private repo? pass -Token)' }
    $Version = $rel.tag_name
}
if ($Version.StartsWith('bstreams-')) { $Version = $Version.Substring('bstreams-'.Length) }
$Version = $Version.TrimStart('v')
$tag = "bstreams-v$Version"

$release = Invoke-GitHubApi "https://api.github.com/repos/$repo/releases/tags/$tag"
$zip = $release.assets | Where-Object { $_.name -eq "bstreams-$Version-win-x64.zip" }
$sum = $release.assets | Where-Object { $_.name -eq 'checksums.txt' }
if (-not $zip -or -not $sum) { throw "release $tag is missing the win-x64 asset or checksums.txt" }

$tmp = Join-Path ([IO.Path]::GetTempPath()) "bellows-streams-install-$PID"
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
    Write-Host "bellows-streams-install: verified $($zip.name) ($got)"

    $stage = Join-Path $tmp 'extract'
    Expand-Archive -Path $zipPath -DestinationPath $stage
    $bstreams = Join-Path $stage 'bstreams.exe'
    if (-not (Test-Path $bstreams)) { throw 'zip did not contain bstreams.exe' }

    New-Item -ItemType Directory -Path $Prefix -Force | Out-Null
    Move-Item -Path $bstreams -Destination (Join-Path $Prefix 'bstreams.exe') -Force

    if (-not $NoPath) {
        $userPath = [Environment]::GetEnvironmentVariable('Path', 'User')
        if (($userPath -split ';') -notcontains $Prefix) {
            [Environment]::SetEnvironmentVariable('Path', "$Prefix;$userPath", 'User')
            Write-Host "bellows-streams-install: added $Prefix to the user PATH — new terminals pick it up"
        }
        $env:Path = "$Prefix;$env:Path"
    }

    & (Join-Path $Prefix 'bstreams.exe') --version
    Write-Host "bellows-streams-install: installed $Prefix\bstreams.exe (bstreams-$Version, win-x64)"
} finally {
    Remove-Item -Recurse -Force $tmp -ErrorAction SilentlyContinue
}
