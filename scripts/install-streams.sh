#!/usr/bin/env bash
# Bellows Streams sidecar installer. Fetches the NativeAOT `bstreams` binary for this
# machine from the latest `bstreams-v*` release, verifies its SHA-256 against the
# release checksums.txt, installs it on PATH. Same contract as scripts/install.sh for
# `bell`, but against the separate Streams release line (`bstreams-v*` tags) and
# `bstreams-<version>-<rid>` assets. No .NET SDK / clang / runtime needed to run it;
# x86-64-v2 + glibc >= 2.34 floors are the same as the bell NativeAOT binary.
set -euo pipefail

REPO="${BSTREAMS_REPO:-patrikpop10/bellows}"
VERSION="${BSTREAMS_VERSION:-}"   # release tag (bstreams-v-prefix / v-prefix optional); empty = latest
PREFIX="${BSTREAMS_PREFIX:-}"     # install dir; empty = ~/.local/bin, fallback /usr/local/bin
ADD_PATH=1

die() { echo "bellows-streams-install: $*" >&2; exit 1; }
note() { echo "bellows-streams-install: $*"; }

usage() {
  cat <<'EOF'
usage: install-streams.sh [--version TAG] [--prefix DIR] [--no-path]
  --version TAG   Streams release to install (default: latest bstreams-v* release;
                  accepts bstreams-v0.3.0, v0.3.0, or 0.3.0)
  --prefix DIR    install directory (default: ~/.local/bin, fallback /usr/local/bin)
  --no-path       don't add the install dir to PATH via the shell rc
env: BSTREAMS_REPO, BSTREAMS_VERSION, BSTREAMS_PREFIX, GH_TOKEN/GITHUB_TOKEN (optional — repo is public;
           set only when pointing BSTREAMS_REPO at a private fork)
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
  Darwin) die "no macOS asset in the Streams release matrix yet — build from source: dotnet publish tools/Bellows.Streams -c Release (needs .NET 11 SDK + clang)" ;;
  MINGW*|MSYS*|CYGWIN*) die "Windows: run scripts/install-streams.ps1 (pwsh) instead" ;;
  *) die "unsupported OS: $(uname -s)" ;;
esac
case "$(uname -m)" in
  x86_64) RID="linux-x64" ;;
  aarch64|arm64) RID="linux-arm64" ;;
  *) die "unsupported arch: $(uname -m) (matrix: linux-x64, linux-arm64)" ;;
esac

# Same NativeAOT CPU floor as bell (x86-64-v2 = SSE4.2 + POPCNT); arm64 floor not invented.
if [ "$RID" = linux-x64 ] && [ -r /proc/cpuinfo ]; then
  FLAGS=$(grep -m1 -E '^(flags|features)' /proc/cpuinfo || true)
  if ! { grep -qw sse4_2 <<<"$FLAGS" && grep -qw popcnt <<<"$FLAGS"; }; then
    die "CPU lacks SSE4.2/POPCNT (x86-64-v2 floor) — the published binary needs Nehalem (2008) or newer"
  fi
fi

# glibc floor: NativeAOT links up to GLIBC_2.34; musl can never load it.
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
  # Streams releases are tagged bstreams-v* and are NOT GitHub's releases/latest (bell owns that).
  if [ "$DOWNLOADER" = gh ]; then
    VERSION=$(gh api "repos/$REPO/releases?per_page=100" --jq '[.[] | select(.tag_name | startswith("bstreams-v"))][0].tag_name')
  else
    VERSION=$(curl_api "repos/$REPO/releases?per_page=100" \
      | grep -o '"tag_name": *"[^"]*"' \
      | sed -n 's/.*"\(bstreams-v[^"]*\)".*/\1/p' | head -n1)
  fi
  [ -n "$VERSION" ] || die "could not resolve the latest Streams release (private repo? export GH_TOKEN)"
fi
# accept bstreams-v0.3.0, v0.3.0 or 0.3.0
VERSION="${VERSION#bstreams-}"
VERSION="${VERSION#v}"
TAG="bstreams-v$VERSION"

JSON=""
if [ "$DOWNLOADER" = curl ]; then
  JSON=$(curl_api "repos/$REPO/releases/tags/$TAG")
fi
url_for() { # asset file name -> api asset url
  printf '%s' "$JSON" | grep -B4 "\"name\": \"$1\"" | grep -m1 'releases/assets/' | sed 's/.*"\(https[^"]*\)".*/\1/'
}
fetch() { # asset file name -> $TMP/name
  local name="$1" url
  if [ "$DOWNLOADER" = gh ]; then
    gh release download "$TAG" -R "$REPO" -p "$name" -D "$TMP"
  else
    url=$(url_for "$name"); [ -n "$url" ] || die "asset not found in release $TAG: $name"
    curl -fsSL -H "Accept: application/octet-stream" ${TOKEN:+-H "Authorization: Bearer $TOKEN"} -o "$TMP/$name" "$url"
  fi
}

# ---- download + verify + extract --------------------------------------------
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT
fetch "bstreams-$VERSION-$RID.tar.gz"
fetch "checksums.txt"
( cd "$TMP" && SHA -c checksums.txt --ignore-missing ) | grep -F "bstreams-$VERSION-$RID.tar.gz"
tar xzf "$TMP/bstreams-$VERSION-$RID.tar.gz" -C "$TMP"
[ -f "$TMP/bstreams" ] || die "tarball did not contain the bstreams binary"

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
$SUDO install -m 0755 "$TMP/bstreams" "$PREFIX/bstreams"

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
      LINE="export PATH=\"$PREFIX:\$PATH\" # bstreams"
      grep -qxF "$LINE" "$RC" 2>/dev/null || echo "$LINE" >> "$RC"
      note "added $PREFIX to PATH in $RC — open a new shell (or: source $RC)"
    else
      note "$PREFIX is not on PATH — export PATH=\"$PREFIX:\$PATH\" or drop --no-path"
    fi
    ;;
esac

# ---- smoke: a loader error here is the real gate ----------------------------
"$PREFIX/bstreams" --version
note "installed $PREFIX/bstreams (bstreams-$VERSION, $RID)"
