#!/usr/bin/env bash
set -euo pipefail
# Do not replace an existing Docker installation.
if command -v docker >/dev/null; then
  docker --version; docker compose version
  echo 'Docker already installed; no changes made.'; exit 0
fi
. /etc/os-release
[[ "$ID" == ubuntu ]] || { echo 'Ubuntu only'; exit 1; }
sudo apt-get update
sudo apt-get install -y ca-certificates curl python3 unzip
sudo install -m 0755 -d /etc/apt/keyrings
sudo curl -fsSL https://download.docker.com/linux/ubuntu/gpg -o /etc/apt/keyrings/docker.asc
sudo chmod a+r /etc/apt/keyrings/docker.asc
sudo tee /etc/apt/sources.list.d/docker.sources >/dev/null <<SOURCES
Types: deb
URIs: https://download.docker.com/linux/ubuntu
Suites: ${UBUNTU_CODENAME:-$VERSION_CODENAME}
Components: stable
Architectures: $(dpkg --print-architecture)
Signed-By: /etc/apt/keyrings/docker.asc
SOURCES
sudo apt-get update
sudo apt-get install -y docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin
sudo systemctl enable --now docker
sudo docker run --rm hello-world
printf 'Docker installed. If you choose non-root Docker access: sudo usermod -aG docker "$USER"; log out/in. Docker group is root-equivalent.\n'
