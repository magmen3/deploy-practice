#!/usr/bin/env bash
# Ставит контроллер или агента на ВМ. Ubuntu 22.04/24.04, Debian 12.
# Запускать из корня репозитория: sudo ./deploy/install.sh controller|agent
set -euo pipefail

ROLE="${1:-}"
REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
APP_DIR=/opt/lxp
ENV_DIR=/etc/lxp
NODE_BIN=/usr/bin/node

usage() {
  echo "usage: sudo $0 controller|agent"
  exit 1
}

if [[ "$ROLE" != "controller" && "$ROLE" != "agent" ]]; then
  usage
fi
if [[ "${EUID}" -ne 0 ]]; then
  echo "нужен root, запустите через sudo" >&2
  exit 1
fi
if ! command -v node >/dev/null 2>&1; then
  echo "Node.js не найден. Поставьте Node.js 18+ (например, из NodeSource) и повторите" >&2
  exit 1
fi
if [[ ! -x "$NODE_BIN" ]]; then
  NODE_BIN="$(command -v node)"
fi

if ! id -u lxp >/dev/null 2>&1; then
  useradd --system --home "$APP_DIR" --shell /usr/sbin/nologin lxp
fi

mkdir -p "$APP_DIR" "$ENV_DIR"
if command -v rsync >/dev/null 2>&1; then
  rsync -a --delete --exclude node_modules --exclude .git "$REPO_DIR"/ "$APP_DIR"/
else
  cp -R "$REPO_DIR"/. "$APP_DIR"/
fi
chown -R lxp:lxp "$APP_DIR"

sed "s#/usr/bin/node#${NODE_BIN}#" "$REPO_DIR/deploy/systemd/lxp-${ROLE}.service" \
  > "/etc/systemd/system/lxp-${ROLE}.service"
chmod 0644 "/etc/systemd/system/lxp-${ROLE}.service"

if [[ ! -f "$ENV_DIR/${ROLE}.env" ]]; then
  install -m 0640 "$REPO_DIR/deploy/env/${ROLE}.env.example" "$ENV_DIR/${ROLE}.env"
  echo "создан $ENV_DIR/${ROLE}.env, поправьте адреса и NODE_ID, потом systemctl restart lxp-${ROLE}"
fi

systemctl daemon-reload
systemctl enable "lxp-${ROLE}"
systemctl restart "lxp-${ROLE}"
systemctl --no-pager --status "lxp-${ROLE}" || true
