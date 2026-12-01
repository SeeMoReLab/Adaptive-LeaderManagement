#!/usr/bin/env bash
# After downloading and checking taj-results.tar.gz (section 3 of the README), the rest in one command:
# unpack our runs, install the pinned packages, and rebuild every table and figure of the paper.
#
#   figures/unpack_and_reproduce.sh [--archive FILE] [--dest DIR] [--out DIR] [--no-venv]
#
# 1. The data: unpacks the archive (default: taj-results.tar.gz in the repository root) into
#    paper_results/, or into DIR/paper_results/ with --dest DIR.
# 2. The packages: figures/requirements.txt, the exact versions the paper's figures were made with,
#    into .venv/. Where python3 cannot make a venv (Ubuntu without python3-venv) or with --no-venv,
#    they are installed for the current user instead (pip --user).
# 3. figures/reproduce_all.sh: the tables, figures and printed numbers are written next to the runs,
#    in paper_results/ (or DIR/paper_results/ with --dest; elsewhere with --out DIR). Its last line should read
#    "Every table and figure reproduced: all 12 outputs match."
set -euo pipefail
FIG="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO="$(cd "$FIG/.." && pwd)"

ARCHIVE="" DEST="" OUT="" VENV=1
while (( $# )); do
    case "$1" in
        --archive) ARCHIVE="${2:-}"; shift 2 ;;
        --dest) DEST="${2:-}"; shift 2 ;;
        --out) OUT="${2:-}"; shift 2 ;;
        --no-venv) VENV=0; shift ;;
        -h|--help) sed -n '2,/^set -euo/p' "${BASH_SOURCE[0]}" | sed '$d; s/^# \{0,1\}//'; exit 0 ;;
        *) echo "Unknown argument $1 (see --help)" >&2; exit 2 ;;
    esac
done

# A path given on the command line is relative to where the script was run; the defaults are in the repo.
ARCHIVE="$(realpath -m "${ARCHIVE:-$REPO/taj-results.tar.gz}")"
DEST="$(realpath -m "${DEST:-$REPO}")"
OUT="${OUT:+$(realpath -m "$OUT")}"  # empty: next to the runs
cd "$REPO"

echo "== 1. The data"
[[ -f "$ARCHIVE" ]] || { echo "Error: no $ARCHIVE here: download it and check its SHA-256 first (README.md, section 3)." >&2; exit 2; }
mkdir -p "$DEST"
DATA="$DEST/paper_results"
echo "unpacking $ARCHIVE into $DATA/"
tar -xzf "$ARCHIVE" -C "$DEST"

echo "== 2. The packages (figures/requirements.txt)"
PY=python3 USER_FLAG=()
venv_ok() { [[ -x .venv/bin/python ]] && .venv/bin/python -m pip --version >/dev/null 2>&1; }
if (( VENV )) && ! venv_ok && [[ ! -e .venv ]]; then
    # Without python3-venv this fails halfway and leaves a .venv with no pip: remove that one.
    python3 -m venv .venv >/dev/null 2>&1 || rm -rf "$REPO/.venv"
fi
if (( VENV )) && venv_ok; then
    PY="$REPO/.venv/bin/python"
    echo "into .venv/"
else
    (( VENV )) && echo "no usable .venv/ (python3-venv is missing?): installing for this user (pip --user) instead"
    USER_FLAG=(--user)
fi
"$PY" -m pip install -q "${USER_FLAG[@]}" -r figures/requirements.txt

echo "== 3. Every table and figure"
PYTHON="$PY" figures/reproduce_all.sh "$DATA" ${OUT:+--out "$OUT"}
