#!/usr/bin/env bash
# Make sure this machine (the control machine: start.sh builds pbft_main here) has a Go new
# enough for go.mod. setup.sh runs it first; it can also be run alone.
#
#   scripts/cluster/ensure_go.sh
#
# - Uses /usr/local/go/bin/go, else the go on PATH, if its version is at least go.mod's `go`
#   line. Nothing is installed then.
# - Otherwise installs GO_VERSION (below; the version the paper's runs were built with) from
#   go.dev into /usr/local/go: the tarball's sha256 is checked against go.dev's published list
#   before anything is replaced, and an existing /usr/local/go is removed first. Needs sudo
#   unless the directory is writable. Adds /usr/local/go/bin to PATH in ~/.profile if it is not
#   there yet; start.sh finds it there either way.
# - GO_INSTALL_DIR=<dir> installs into <dir>/go instead (for testing; start.sh only looks in
#   /usr/local/go and on PATH).
set -euo pipefail

GO_VERSION="1.26.3"
REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
PREFIX="${GO_INSTALL_DIR:-/usr/local}"
GOROOT_DIR="$PREFIX/go"

need="$(awk '$1 == "go" { print $2; exit }' "$REPO_DIR/go.mod")"
[[ -n "$need" ]] || { echo "ensure_go: no go line in go.mod" >&2; exit 1; }

# version_ok <go binary>: its version is >= go.mod's.
version_ok() {
    local v
    v="$("$1" env GOVERSION 2>/dev/null)" || return 1 # e.g. go1.26.3
    python3 - "${v#go}" "$need" <<'EOF'
import re, sys
def key(s):
    return [int(x) for x in re.findall(r"\d+", s)[:3]] + [0] * 3
sys.exit(0 if key(sys.argv[1])[:3] >= key(sys.argv[2])[:3] else 1)
EOF
}

for go in "$GOROOT_DIR/bin/go" "$(command -v go 2>/dev/null || true)"; do
    if [[ -n "$go" && -x "$go" ]] && version_ok "$go"; then
        echo "Go OK: $go is $("$go" env GOVERSION) (go.mod needs $need)"
        exit 0
    fi
done

case "$(uname -m)" in
    x86_64) arch=amd64 ;;
    aarch64 | arm64) arch=arm64 ;;
    *) echo "ensure_go: no Go download for $(uname -m); install Go >= $need yourself" >&2; exit 1 ;;
esac
file="go${GO_VERSION}.linux-${arch}.tar.gz"
echo "Installing Go $GO_VERSION into $GOROOT_DIR (go.mod needs $need; none found new enough)"

tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
python3 - "$file" "$tmp/$file" <<'EOF'
import hashlib, json, sys, urllib.request
name, out = sys.argv[1], sys.argv[2]
with urllib.request.urlopen("https://go.dev/dl/?mode=json&include=all", timeout=60) as r:
    releases = json.load(r)
want = next((f["sha256"] for rel in releases for f in rel["files"] if f["filename"] == name), None)
if not want:
    sys.exit(f"ensure_go: {name} is not in go.dev's release list")
h = hashlib.sha256()
with urllib.request.urlopen("https://go.dev/dl/" + name, timeout=600) as r, open(out, "wb") as f:
    while chunk := r.read(1 << 20):
        h.update(chunk)
        f.write(chunk)
if h.hexdigest() != want:
    sys.exit(f"ensure_go: sha256 mismatch for {name}: got {h.hexdigest()}, want {want}")
print(f"downloaded {name}, sha256 {want} matches go.dev")
EOF

SUDO=""
mkdir -p "$PREFIX" 2>/dev/null || true
[[ -w "$PREFIX" ]] || SUDO="sudo -n"
$SUDO rm -rf "$GOROOT_DIR"
$SUDO tar -C "$PREFIX" -xzf "$tmp/$file"
version_ok "$GOROOT_DIR/bin/go" || { echo "ensure_go: installed Go does not run" >&2; exit 1; }
echo "Go OK: $GOROOT_DIR/bin/go is $("$GOROOT_DIR/bin/go" env GOVERSION)"

if [[ "$PREFIX" == /usr/local ]] && ! grep -qs '/usr/local/go/bin' "$HOME/.profile"; then
    echo 'export PATH=$PATH:/usr/local/go/bin' >> "$HOME/.profile"
    echo "added /usr/local/go/bin to PATH in ~/.profile (new logins)"
fi
