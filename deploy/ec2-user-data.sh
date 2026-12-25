#!/usr/bin/env bash
set -euo pipefail

# Bootstrap Amazon Linux 2023 (Arm64 / Graviton t4g.small) for Tomato Live (Option A).
dnf update -y
dnf install -y docker git cronie

# Configure Docker daemon log rotation to protect the 20 GB EBS volume over January.
mkdir -p /etc/docker
cat >/etc/docker/daemon.json <<'EOF'
{
  "log-driver": "json-file",
  "log-opts": {
    "max-size": "10m",
    "max-file": "3"
  }
}
EOF

systemctl enable --now docker
systemctl enable --now crond
usermod -aG docker ec2-user || true

# Install Docker Compose v2 plugin for linux/arm64 (aarch64).
ARCH="$(uname -m)"
if [ "$ARCH" = "aarch64" ]; then
  COMPOSE_BIN="docker-compose-linux-aarch64"
else
  COMPOSE_BIN="docker-compose-linux-x86_64"
fi
mkdir -p /usr/local/lib/docker/cli-plugins
curl -fsSL "https://github.com/docker/compose/releases/latest/download/${COMPOSE_BIN}" \
  -o /usr/local/lib/docker/cli-plugins/docker-compose
chmod +x /usr/local/lib/docker/cli-plugins/docker-compose

mkdir -p /opt/tomato-live /var/backups/tomato-live
chown -R ec2-user:ec2-user /opt/tomato-live /var/backups/tomato-live

