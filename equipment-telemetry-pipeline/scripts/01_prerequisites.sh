#!/usr/bin/env bash
# ============================================================
# Script 01 – Prerequisites Check & Install
# ============================================================
set -euo pipefail

BOLD="\033[1m"; GREEN="\033[0;32m"; RED="\033[0;31m"; YELLOW="\033[1;33m"; RESET="\033[0m"

echo -e "\n${BOLD}══════════════════════════════════════════════${RESET}"
echo -e "${BOLD}  Equipment Telemetry Pipeline – Prerequisites${RESET}"
echo -e "${BOLD}══════════════════════════════════════════════${RESET}\n"

ok()   { echo -e "  ${GREEN}✔${RESET}  $1"; }
warn() { echo -e "  ${YELLOW}⚠${RESET}  $1"; }
fail() { echo -e "  ${RED}✘${RESET}  $1"; MISSING=1; }

MISSING=0

# ── Python 3.10+ ──────────────────────────────────────────────────────────────
if command -v python3 &>/dev/null; then
    PY_VER=$(python3 -c "import sys; print(f'{sys.version_info.major}.{sys.version_info.minor}')")
    PY_MAJOR=$(echo "$PY_VER" | cut -d. -f1)
    PY_MINOR=$(echo "$PY_VER" | cut -d. -f2)
    if [ "$PY_MAJOR" -ge 3 ] && [ "$PY_MINOR" -ge 10 ]; then
        ok "Python $PY_VER"
    else
        fail "Python $PY_VER – need 3.10+"
    fi
else
    fail "Python 3 not found – install from https://python.org"
fi

# ── pip ───────────────────────────────────────────────────────────────────────
if python3 -m pip --version &>/dev/null; then
    ok "pip $(python3 -m pip --version | awk '{print $2}')"
else
    fail "pip not found"
fi

# ── Node.js 18+ (for AWS CDK) ──────────────────────────────────────────────────
if command -v node &>/dev/null; then
    NODE_VER=$(node --version | sed 's/v//')
    NODE_MAJOR=$(echo "$NODE_VER" | cut -d. -f1)
    if [ "$NODE_MAJOR" -ge 18 ]; then
        ok "Node.js v$NODE_VER"
    else
        warn "Node.js v$NODE_VER – CDK recommends 18+. Install via https://nodejs.org"
    fi
else
    fail "Node.js not found – install from https://nodejs.org (needed for AWS CDK)"
fi

# ── AWS CDK ───────────────────────────────────────────────────────────────────
if command -v cdk &>/dev/null; then
    ok "AWS CDK $(cdk --version 2>/dev/null | head -1)"
else
    warn "AWS CDK not found – installing..."
    npm install -g aws-cdk && ok "AWS CDK installed" || fail "CDK install failed"
fi

# ── AWS CLI ───────────────────────────────────────────────────────────────────
if command -v aws &>/dev/null; then
    ok "AWS CLI $(aws --version 2>&1 | awk '{print $1}')"
else
    fail "AWS CLI not found – install from https://docs.aws.amazon.com/cli/latest/userguide/install-cliv2.html"
fi

# ── AWS credentials configured ────────────────────────────────────────────────
if aws sts get-caller-identity &>/dev/null; then
    ACCT=$(aws sts get-caller-identity --query Account --output text)
    REGION=$(aws configure get region 2>/dev/null || echo "not set")
    ok "AWS credentials OK – account=${ACCT} region=${REGION}"
else
    fail "AWS credentials not configured – run: aws configure"
fi

# ── Git ───────────────────────────────────────────────────────────────────────
if command -v git &>/dev/null; then
    ok "git $(git --version | awk '{print $3}')"
else
    fail "git not found – install from https://git-scm.com"
fi

echo ""
if [ "$MISSING" -eq 1 ]; then
    echo -e "${RED}Some prerequisites are missing. Fix them and re-run this script.${RESET}\n"
    exit 1
else
    echo -e "${GREEN}All prerequisites satisfied! Run script 02 next.${RESET}\n"
fi
