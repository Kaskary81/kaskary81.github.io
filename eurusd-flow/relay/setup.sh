#!/bin/bash
# NQ Flow CME relay - server setup (Ubuntu 24.04, e.g. DigitalOcean droplet).
# Run in the droplet console:
#   curl -fsSL https://kaskary81.github.io/eurusd-flow/relay/setup.sh | sudo bash
# Run it again later to update the relay (key and private link stay the same).
# New Databento key: NQ_RELAY_NEWKEY=1 in front of bash  (curl ... | sudo NQ_RELAY_NEWKEY=1 bash)
set -euo pipefail
BASE="${NQ_RELAY_BASE:-https://kaskary81.github.io/eurusd-flow/relay}"
DIR=/opt/nq-relay
APP="https://kaskary81.github.io/eurusd-flow/"
say() { printf '\n== %s\n' "$*"; }
[ "$(id -u)" = 0 ] || { echo "Run with sudo (or as root)."; exit 1; }

say "1/7 System packages (a new server first finishes its own updates: can take a few minutes)"
export DEBIAN_FRONTEND=noninteractive NEEDRESTART_MODE=a
command -v cloud-init >/dev/null && cloud-init status --wait >/dev/null 2>&1 || true
APT="apt-get -q -o DPkg::Lock::Timeout=900"
$APT update
$APT install -y python3 python3-venv curl ufw openssl ca-certificates qrencode >/dev/null
python3 -c 'import sys; sys.exit(0 if sys.version_info >= (3, 11) else 1)' || { echo "Needs Ubuntu 24.04 (Python 3.11 or newer)."; exit 1; }

say "2/7 Swap 1 GB (small server)"
if ! swapon --show | grep -q .; then
  fallocate -l 1G /swapfile && chmod 600 /swapfile && mkswap /swapfile >/dev/null && swapon /swapfile
  grep -q '^/swapfile' /etc/fstab || echo '/swapfile none swap sw 0 0' >> /etc/fstab
fi

say "3/7 Caddy (HTTPS in front of the relay)"
if ! command -v caddy >/dev/null; then
  if ! $APT install -y caddy >/dev/null 2>&1; then
    $APT install -y debian-keyring debian-archive-keyring apt-transport-https gnupg >/dev/null
    curl -1sLf 'https://dl.cloudsmith.io/public/caddy/stable/gpg.key' | gpg --dearmor --yes -o /usr/share/keyrings/caddy-stable-archive-keyring.gpg
    curl -1sLf 'https://dl.cloudsmith.io/public/caddy/stable/debian.deb.txt' > /etc/apt/sources.list.d/caddy-stable.list
    $APT update && $APT install -y caddy >/dev/null
  fi
fi

say "4/7 Relay program"
id nqrelay >/dev/null 2>&1 || useradd --system --home-dir "$DIR" --shell /usr/sbin/nologin nqrelay
mkdir -p "$DIR/data"
curl -fsSL "$BASE/nq_relay.py?$(date +%s)" -o "$DIR/nq_relay.py.new"
curl -fsSL "$BASE/requirements.txt?$(date +%s)" -o "$DIR/requirements.txt"
python3 -c "import ast,sys; ast.parse(open(sys.argv[1]).read())" "$DIR/nq_relay.py.new"
mv "$DIR/nq_relay.py.new" "$DIR/nq_relay.py"
[ -x "$DIR/.venv/bin/python" ] || python3 -m venv "$DIR/.venv"
"$DIR/.venv/bin/pip" install -q --upgrade pip
"$DIR/.venv/bin/pip" install -q -r "$DIR/requirements.txt"

say "5/7 Databento key and private link"
if [ ! -s "$DIR/key.txt" ] || [ "${NQ_RELAY_NEWKEY:-}" = 1 ]; then
  K=""
  while :; do
    echo "Paste your Databento API key (starts with db-) and press Enter."
    read -rsp "(it does not show on screen while you paste): " K </dev/tty; echo
    case "$K" in
      db-?????*)
        if "$DIR/.venv/bin/python" -c "import databento as d,sys; d.Historical(sys.argv[1]).metadata.list_datasets()" "$K" >/dev/null 2>&1; then
          echo "Key accepted by Databento."; break
        fi
        echo "Databento did not accept this key. Copy it again from databento.com > API keys and paste it." ;;
      *) echo "That is not a Databento key (it starts with db-). Try again." ;;
    esac
  done
  (umask 077; printf '%s' "$K" > "$DIR/key.txt"); unset K
fi
[ -s "$DIR/token.txt" ] || (umask 077; openssl rand -hex 20 > "$DIR/token.txt")
chown -R nqrelay:nqrelay "$DIR"
chmod 700 "$DIR"; chmod 600 "$DIR/key.txt" "$DIR/token.txt"
TOKEN=$(tr -d '\r\n ' < "$DIR/token.txt")

IP=$(curl -fs --max-time 3 http://169.254.169.254/metadata/v1/interfaces/public/0/ipv4/address || true)
[ -n "$IP" ] || IP=$(curl -fs --max-time 5 https://api.ipify.org || true)
[ -n "$IP" ] || IP=$(hostname -I | awk '{print $1}')
[[ "$IP" =~ ^[0-9]{1,3}(\.[0-9]{1,3}){3}$ ]] || { echo "Could not find this server's public IPv4 address."; exit 1; }
HOST="${IP//./-}.sslip.io"

say "6/7 Services (start at boot, restart by themselves)"
cat > /etc/systemd/system/nq-relay.service <<UNIT
[Unit]
Description=NQ Flow CME relay
After=network-online.target
Wants=network-online.target

[Service]
User=nqrelay
WorkingDirectory=$DIR
Environment=PYTHONUNBUFFERED=1
ExecStart=$DIR/.venv/bin/python -u $DIR/nq_relay.py --data $DIR/data --host 127.0.0.1 --port 8765 --public-url wss://$HOST
Restart=always
RestartSec=5
KillSignal=SIGINT
TimeoutStopSec=30
NoNewPrivileges=yes

[Install]
WantedBy=multi-user.target
UNIT
cat > /etc/caddy/Caddyfile <<CADDY
$HOST {
	reverse_proxy 127.0.0.1:8765
}
CADDY
ufw allow 22/tcp >/dev/null; ufw allow 80/tcp >/dev/null; ufw allow 443/tcp >/dev/null; ufw --force enable >/dev/null
systemctl daemon-reload
systemctl enable nq-relay caddy >/dev/null 2>&1
systemctl restart nq-relay caddy

say "7/7 Waiting for the HTTPS certificate (up to 2 min)"
ok=0
for _ in $(seq 1 40); do
  if curl -s -o /dev/null --max-time 5 "https://$HOST/"; then ok=1; break; fi
  sleep 3
done
sleep 2
systemctl is-active --quiet nq-relay || { echo "Relay did not start. Log:"; journalctl -u nq-relay -n 30 --no-pager; exit 1; }

echo
echo "=================================================================="
if [ "$ok" = 1 ]; then echo " Relay is running on this server."; else echo " Relay is running; HTTPS not confirmed yet (try the link in 2 min)."; fi
echo
LINK="${APP}#cme=wss://$HOST/?t=$TOKEN"
(umask 077; printf '%s\n' "$LINK" > /root/relay-link.txt)
echo " Open this private link once on each device (PC and phone),"
echo " tap 'Use it on this device', then choose CME relay (server) in Feed Settings:"
echo
echo "   $LINK"
echo
echo " Phone: scan this code with the camera (the link is also in /root/relay-link.txt):"
qrencode -t ansiutf8 "$LINK" 2>/dev/null || true
echo
echo " Keep this link private (personal use). Log: journalctl -u nq-relay -f"
echo "=================================================================="
