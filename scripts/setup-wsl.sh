#!/usr/bin/env bash
# Highwater — Phase 0 environment setup for WSL2 Ubuntu 24.04
# Idempotent: safe to re-run. Run as your normal user (NOT with sudo);
# it calls sudo internally so you're prompted once.

set -euo pipefail

GO_VERSION="1.27.0"
BOLD=$'\033[1m'; GREEN=$'\033[32m'; YELLOW=$'\033[33m'; RESET=$'\033[0m'
step() { echo; echo "${BOLD}==> $*${RESET}"; }
ok()   { echo "${GREEN}  ok${RESET} $*"; }
warn() { echo "${YELLOW}  !!${RESET} $*"; }

if [ "$(id -u)" -eq 0 ]; then
  echo "Run this as your normal user, not with sudo. It will call sudo itself." >&2
  exit 1
fi

step "Refreshing apt and installing base packages"
sudo apt-get update -qq
sudo apt-get install -y -qq \
  ca-certificates curl gnupg jq make build-essential git pkg-config unzip
ok "base packages"

# ---------------------------------------------------------------- Go
step "Installing Go ${GO_VERSION}"
if command -v /usr/local/go/bin/go >/dev/null 2>&1 && \
   /usr/local/go/bin/go version | grep -q "go${GO_VERSION}"; then
  ok "go${GO_VERSION} already installed"
else
  TARBALL="go${GO_VERSION}.linux-amd64.tar.gz"
  cd /tmp
  echo "  downloading ${TARBALL} ..."
  curl -fsSLO "https://go.dev/dl/${TARBALL}"
  sudo rm -rf /usr/local/go
  sudo tar -C /usr/local -xzf "${TARBALL}"
  rm -f "${TARBALL}"
  ok "installed to /usr/local/go"
fi

# PATH wiring (idempotent)
if ! grep -q '/usr/local/go/bin' "${HOME}/.bashrc" 2>/dev/null; then
  {
    echo ''
    echo '# Go toolchain'
    echo 'export PATH=$PATH:/usr/local/go/bin:$HOME/go/bin'
  } >> "${HOME}/.bashrc"
  ok "added Go to PATH in ~/.bashrc"
else
  ok "PATH already configured"
fi
export PATH=$PATH:/usr/local/go/bin:$HOME/go/bin

# ---------------------------------------------------------------- Docker
step "Installing Docker Engine"
if command -v docker >/dev/null 2>&1; then
  ok "docker already installed ($(docker --version))"
else
  sudo install -m 0755 -d /etc/apt/keyrings
  curl -fsSL https://download.docker.com/linux/ubuntu/gpg \
    | sudo gpg --batch --yes --dearmor -o /etc/apt/keyrings/docker.gpg
  sudo chmod a+r /etc/apt/keyrings/docker.gpg

  CODENAME="$(. /etc/os-release && echo "${VERSION_CODENAME}")"
  echo "deb [arch=amd64 signed-by=/etc/apt/keyrings/docker.gpg] https://download.docker.com/linux/ubuntu ${CODENAME} stable" \
    | sudo tee /etc/apt/sources.list.d/docker.list > /dev/null

  sudo apt-get update -qq
  sudo apt-get install -y -qq \
    docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin
  ok "docker engine installed"
fi

step "Enabling the Docker daemon (systemd is PID 1 here, so no Docker Desktop needed)"
sudo systemctl enable --now docker
sleep 2
if sudo systemctl is-active --quiet docker; then ok "docker.service active"; else warn "docker.service not active"; fi

step "Adding '${USER}' to the docker group"
if id -nG "${USER}" | tr ' ' '\n' | grep -qx docker; then
  ok "already in the docker group"
else
  sudo usermod -aG docker "${USER}"
  warn "group added — takes effect in a NEW shell (or run: wsl --shutdown from Windows)"
fi

# ---------------------------------------------------------------- Verify
step "Versions"
/usr/local/go/bin/go version
docker --version
jq --version
git --version

step "Kernel settings Couchbase will warn about (informational only)"
echo "  vm.swappiness            = $(cat /proc/sys/vm/swappiness)"
echo "  transparent_hugepage     = $(cat /sys/kernel/mm/transparent_hugepage/enabled 2>/dev/null || echo 'n/a')"
echo "  (Couchbase prefers swappiness=0 and THP=never. Harmless for a local test cluster;"
echo "   the server logs a warning and runs fine.)"

echo
echo "${GREEN}${BOLD}Phase 0 setup complete.${RESET}"
echo "Open a NEW WSL shell so the docker group applies, then verify with:"
echo "    docker run --rm hello-world"
