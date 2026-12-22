#!/usr/bin/env bash
# Bellows release installer (M7 assets, M8 portability floor). Fetches the NativeAOT
# binary for this machine, verifies its SHA-256 against the release checksums.txt,
# installs it on PATH. The AOT binary is self-contained native code: NO .NET SDK,
# NO clang, NO runtime — those are build-from-source requirements only. The one
# real floor is glibc >= 2.34 (what the published build links; verified via objdump
# against the shipped v0.1.0 asset: libc + libm + ld.so, nothing else).
set -euo pipefail

REPO="${BELL_REPO:-patrikpop10/bellows}"
VERSION="${BELL_VERSION:-}"   # release tag (v-prefix optional); empty = latest
PREFIX="${BELL_PREFIX:-}"     # install dir; empty = ~/.local/bin, else /usr/local/bin
ADD_PATH=1

die() { echo "bellows-install: $*" >&2; exit 1; }
note() { echo "bellows-install: $*"; }

usage() {
  cat <<'EOF'
usage: install.sh [--version TAG] [--prefix DIR] [--no-path]
  --version TAG   release to install (default: latest)
  --prefix DIR    install directory (default: ~/.local/bin, fallback /usr/local/bin)
  --no-path       don't add the install dir to PATH via the shell rc
env: BELL_REPO, BELL_VERSION, BELL_PREFIX, GH_TOKEN/GITHUB_TOKEN (optional — repo is public;
           set only when pointing BELL_REPO at a private fork)
EOF
}

while [ $# -gt 0 ]; do
  case "$1" in
    --version) [ $# -ge 2 ] || die "--version needs a value"; VERSION="$2"; shift 2 ;;
    --prefix)  [ $# -ge 2 ] || die "--prefix needs a value";  PREFIX="$2";  shift 2 ;;
    --no-path) ADD_PATH=0; shift ;;
    -h|--help) usage; exit 0 ;;
    *)         usage >&2; die "unknown option: $1" ;;
  esac
done

# ---- platform gate ----------------------------------------------------------
case "$(uname -s)" in
  Linux) ;;
  Darwin) die "no macOS asset in the release matrix yet (M8) — build from source: dotnet publish tools/Bellows.Cli -c Release (needs .NET 11 SDK + clang)" ;;
  MINGW*|MSYS*|CYGWIN*) die "Windows: run scripts/install.ps1 (pwsh) instead" ;;
  *) die "unsupported OS: $(uname -s)" ;;
esac
case "$(uname -m)" in
  x86_64) RID="linux-x64" ;;
  aarch64|arm64) RID="linux-arm64" ;;
  *) die "unsupported arch: $(uname -m) (matrix: linux-x64, linux-arm64 — M8)" ;;
esac

# CPU floor (M8 — docs/PORTABILITY.md §1/§3, measured on masked CPUs): the published linux-x64
# binary is NativeAOT's own baseline, x86-64-v2 = SSE4.2 + POPCNT (Nehalem, 2008+). The binary
# does self-check and refuses with SIGABRT on older silicon, but that arrives as a bare
# "missing instruction sets" line AFTER the download — saying why here costs one grep.
# x86-64 only: the arm64 baseline is an untested cell (§4), so this script must not invent a floor
# for it.
if [ "$RID" = linux-x64 ] && [ -r /proc/cpuinfo ]; then
  FLAGS=$(grep -m1 -E '^(flags|features)' /proc/cpuinfo || true)
  # word-exact, not substring: cpuinfo tokens are space-delimited and a substring test would
  # happily accept a hypothetical sse4_2x.
  if ! { grep -qw sse4_2 <<<"$FLAGS" && grep -qw popcnt <<<"$FLAGS"; }; then
    die "CPU lacks SSE4.2/POPCNT (x86-64-v2 floor) — the published binary needs Nehalem (2008) or newer; see docs/PORTABILITY.md"
  fi
fi

# glibc floor: the binary needs symbol versions up to GLIBC_2.34. musl can never
# load it (dynamic-linker mismatch), so fail with a pointer instead of a loader error.
LDD_INFO=$(ldd --version 2>/dev/null | head -n1 || true)
case "$LDD_INFO" in
  *musl*) die "musl libc detected — release binaries are glibc-linked; use a glibc container or build from source" ;;
esac
GLIBC=$(printf '%s' "$LDD_INFO" | grep -oE '[0-9]+\.[0-9]+$' || true)
if [ -n "$GLIBC" ] && [ "$(printf '2.34\n%s\n' "$GLIBC" | sort -V | head -n1)" != "2.34" ]; then
  die "glibc $GLIBC < 2.34 — too old for the published binary (Ubuntu 22.04+/Debian 11+/Fedora 35+/RHEL 9+)"
fi

command -v tar >/dev/null 2>&1 || die "tar is required"
if command -v sha256sum >/dev/null 2>&1; then SHA() { sha256sum "$@"; }
elif command -v shasum >/dev/null 2>&1; then SHA() { shasum -a 256 "$@"; }
else die "sha256sum (or shasum) is required to verify the release checksum"; fi

# ---- downloader: gh if present (private-repo aware), else curl + API --------
TOKEN="${GH_TOKEN:-${GITHUB_TOKEN:-}}"
if command -v gh >/dev/null 2>&1; then DOWNLOADER=gh
elif command -v curl >/dev/null 2>&1; then DOWNLOADER=curl
else die "need gh or curl on PATH"; fi

curl_api() { # api path -> json on stdout
  local url="https://api.github.com/$1"
  if [ -n "$TOKEN" ]; then curl -fsSL -H "Accept: application/vnd.github+json" -H "Authorization: Bearer $TOKEN" "$url"
  else curl -fsSL -H "Accept: application/vnd.github+json" "$url"; fi
}

if [ -z "$VERSION" ]; then
  # NB: capture the JSON before parsing it — grep -m1 inside a curl pipe trips pipefail (curl 23)
  if [ "$DOWNLOADER" = gh ]; then VERSION=$(gh api "repos/$REPO/releases/latest" --jq .tag_name)
  else VERSION=$(curl_api "repos/$REPO/releases/latest" | sed -n 's/.*"tag_name": *"\([^"]*\)".*/\1/p' | head -n1); fi
  [ -n "$VERSION" ] || die "could not resolve the latest release (private repo? export GH_TOKEN)"
fi
VERSION="${VERSION#v}"

JSON=""
if [ "$DOWNLOADER" = curl ]; then
  JSON=$(curl_api "repos/$REPO/releases/tags/v$VERSION")
fi
url_for() { # asset file name -> api asset url (browser_download_url 404s for private
  # releases even with a Bearer token — only the api octet-stream endpoint honors auth)
  printf '%s' "$JSON" | grep -B4 "\"name\": \"$1\"" | grep -m1 'releases/assets/' | sed 's/.*"\(https[^"]*\)".*/\1/'
}
fetch() { # asset file name -> $TMP/name
  local name="$1" url
  if [ "$DOWNLOADER" = gh ]; then
    gh release download "v$VERSION" -R "$REPO" -p "$name" -D "$TMP"
  else
    url=$(url_for "$name"); [ -n "$url" ] || die "asset not found in release v$VERSION: $name"
    curl -fsSL -H "Accept: application/octet-stream" ${TOKEN:+-H "Authorization: Bearer $TOKEN"} -o "$TMP/$name" "$url"
  fi
}

# ---- download + verify + extract --------------------------------------------
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT
fetch "bell-$VERSION-$RID.tar.gz"
fetch "checksums.txt"
( cd "$TMP" && SHA -c checksums.txt --ignore-missing ) | grep -F "bell-$VERSION-$RID.tar.gz"
tar xzf "$TMP/bell-$VERSION-$RID.tar.gz" -C "$TMP"
[ -f "$TMP/bell" ] || die "tarball did not contain the bell binary"

# ---- install ----------------------------------------------------------------
SUDO=""
if [ -z "$PREFIX" ]; then
  PREFIX="$HOME/.local/bin"
  if ! mkdir -p "$PREFIX" 2>/dev/null; then
    PREFIX=/usr/local/bin
    SUDO=$(command -v sudo || die "cannot write to $HOME/.local/bin and sudo is unavailable")
  fi
fi
$SUDO mkdir -p "$PREFIX"
$SUDO install -m 0755 "$TMP/bell" "$PREFIX/bell"

# ---- PATH -------------------------------------------------------------------
case ":$PATH:" in
  *":$PREFIX:"*) ;;
  *)
    if [ "$ADD_PATH" = 1 ]; then
      case "$(basename "${SHELL:-sh}")" in
        zsh)  RC="$HOME/.zshrc" ;;
        bash) RC="$HOME/.bashrc" ;;
        *)    RC="$HOME/.profile" ;;
      esac
      LINE="export PATH=\"$PREFIX:\$PATH\" # bell"
      grep -qxF "$LINE" "$RC" 2>/dev/null || echo "$LINE" >> "$RC"
      note "added $PREFIX to PATH in $RC — open a new shell (or: source $RC)"
    else
      note "$PREFIX is not on PATH — export PATH=\"$PREFIX:\$PATH\" or drop --no-path"
    fi
    ;;
esac

# ---- smoke: a loader error here is the real gate ----------------------------
"$PREFIX/bell" --version
note "installed $PREFIX/bell (v$VERSION, $RID)"
