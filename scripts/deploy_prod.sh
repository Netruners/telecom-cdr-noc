#!/usr/bin/env bash
set -euo pipefail

# Production deployment script for Dorsa Cloud VPS (Iran).
# Runs from a local machine inside Iran when GitHub Actions cannot reach port 22.

SERVER_HOST="${SERVER_HOST:-91.216.171.217}"
SERVER_USER="${SERVER_USER:-deploy}"
REMOTE_DIR="${REMOTE_DIR:-/opt/telecom-cdr-noc}"
ALLOW_NON_MAIN="${ALLOW_NON_MAIN:-0}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
cd "${REPO_ROOT}"

CURRENT_BRANCH="$(git rev-parse --abbrev-ref HEAD)"
if [ "${ALLOW_NON_MAIN}" != "1" ] && [ "${CURRENT_BRANCH}" != "main" ]; then
  echo "ERROR: Current branch is '${CURRENT_BRANCH}'. Switch to 'main' (or set ALLOW_NON_MAIN=1 for testing)."
  exit 1
fi

if [ -n "$(git status --porcelain)" ]; then
  echo "ERROR: Working tree has uncommitted changes. Commit or stash before deploying."
  exit 1
fi

SSH_OPTS=(-o BatchMode=no -o ConnectTimeout=10)
if [ -n "${SSH_KEY:-}" ]; then
  SSH_OPTS+=(-i "${SSH_KEY}")
fi

echo "==> Syncing '${CURRENT_BRANCH}' to ${SERVER_USER}@${SERVER_HOST}:${REMOTE_DIR} ..."
tar -czf - --exclude='.git' --exclude='.env' . | \
  ssh "${SSH_OPTS[@]}" "${SERVER_USER}@${SERVER_HOST}" \
  "mkdir -p '${REMOTE_DIR}' && tar -xzf - -C '${REMOTE_DIR}'"

echo "==> Deploying Docker Compose stack on ${SERVER_HOST} ..."
ssh "${SSH_OPTS[@]}" "${SERVER_USER}@${SERVER_HOST}" "bash -s" << EOF
set -euo pipefail
cd '${REMOTE_DIR}'

if [ ! -f .env ]; then
  echo "ERROR: ${REMOTE_DIR}/.env is missing on server!"
  exit 1
fi

docker compose pull
docker compose up -d --remove-orphans

echo "Waiting for Grafana health check..."
for i in \$(seq 1 24); do
  if curl -fsS http://127.0.0.1:3000/api/health > /dev/null; then
    echo "Grafana is healthy!"
    docker compose ps
    exit 0
  fi
  sleep 5
done

echo "ERROR: Grafana health check timed out!"
docker compose logs --tail=50 grafana
exit 1
EOF
