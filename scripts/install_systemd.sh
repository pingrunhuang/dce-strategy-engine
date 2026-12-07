#!/usr/bin/env bash

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TEMPLATE_DIR="$ROOT_DIR/deploy/systemd"
INSTALL_ENV_FILE="${1:-$TEMPLATE_DIR/trading-engine.service.env.example}"

if [[ ! -f "$INSTALL_ENV_FILE" ]]; then
    echo "Installer environment file not found: $INSTALL_ENV_FILE"
    exit 1
fi

set -a
# shellcheck disable=SC1090
source "$INSTALL_ENV_FILE"
set +a

RUN_USER="${RUN_USER:-}"
STRATEGY_NAME="${STRATEGY_NAME:-}"
PROJECT_ROOT="${PROJECT_ROOT:-}"
UNIT_DIR="${SYSTEMD_UNIT_DIR:-/etc/systemd/system}"
ENV_DIR="${TRADING_ENGINE_ENV_DIR:-/etc/trading-engine}"
SKIP_SYSTEMD_RELOAD="${SKIP_SYSTEMD_RELOAD:-false}"
SKIP_ROOT_CHECK="${SKIP_ROOT_CHECK:-false}"

if [[ "$EUID" -ne 0 && "$SKIP_ROOT_CHECK" != "true" ]]; then
    echo "Run this installer with sudo."
    exit 1
fi

if [[ -z "$PROJECT_ROOT" || "$PROJECT_ROOT" != /* ]]; then
    echo "PROJECT_ROOT must be an absolute path."
    exit 1
fi

if [[ ! -x "$PROJECT_ROOT/.venv/bin/python" ]]; then
    echo "Missing $PROJECT_ROOT/.venv/bin/python. Run 'uv sync' first."
    exit 1
fi

if [[ ! -f "$PROJECT_ROOT/run_engine.py" || ! -f "$PROJECT_ROOT/config.ini" ]]; then
    echo "Both run_engine.py and config.ini must exist under $PROJECT_ROOT."
    exit 1
fi

if ! id "$RUN_USER" >/dev/null 2>&1; then
    echo "Unknown run user: $RUN_USER"
    exit 1
fi

if [[ -z "$STRATEGY_NAME" ]]; then
    echo "STRATEGY_NAME is required in $INSTALL_ENV_FILE."
    exit 1
fi

if [[ ! "$STRATEGY_NAME" =~ ^[A-Za-z0-9][A-Za-z0-9_.-]*$ ]]; then
    echo "Invalid strategy name: $STRATEGY_NAME"
    echo "Use only letters, numbers, dot, underscore, and dash."
    exit 1
fi

if [[ "$STRATEGY_NAME" == *.service ]]; then
    echo "Pass only the strategy name, without the .service suffix."
    exit 1
fi

# usded later in the service file as EnvironmentFile variable
install -d "$UNIT_DIR" "$ENV_DIR"
TEMP_ENV_FILE="$(mktemp "$ENV_DIR/.$STRATEGY_NAME.env.XXXXXX")"
trap 'rm -f "$TEMP_ENV_FILE"' EXIT

ESCAPED_ROOT="${PROJECT_ROOT//\\/\\\\}"
ESCAPED_ROOT="${ESCAPED_ROOT//\"/\\\"}"
printf 'PROJECT_ROOT="%s"\n' "$ESCAPED_ROOT" > "$TEMP_ENV_FILE"

chmod 0600 "$TEMP_ENV_FILE"
mv "$TEMP_ENV_FILE" "$ENV_DIR/$STRATEGY_NAME.env"
trap - EXIT

sed \
    -e "s|@RUN_USER@|$RUN_USER|g" \
    -e "s|@TRADING_ENGINE_ENV_DIR@|$ENV_DIR|g" \
    "$TEMPLATE_DIR/trading-engine@.service" \
    > "$UNIT_DIR/trading-engine@.service"
chmod 0644 "$UNIT_DIR/trading-engine@.service"

if [[ "$SKIP_SYSTEMD_RELOAD" != "true" ]]; then
    systemctl disable "trading-engine@$STRATEGY_NAME.service" 2>/dev/null || true
    systemctl daemon-reload
fi

echo "Installed strategy service: trading-engine@$STRATEGY_NAME.service"
echo "Run user: $RUN_USER"
echo "Project root: $PROJECT_ROOT"
echo "Installer environment: $INSTALL_ENV_FILE"
echo "Instance environment: $ENV_DIR/$STRATEGY_NAME.env"
echo "External scheduler should manage this service with:"
echo "  systemctl start trading-engine@$STRATEGY_NAME.service"
echo "  systemctl stop trading-engine@$STRATEGY_NAME.service"
echo "  systemctl status trading-engine@$STRATEGY_NAME.service"
