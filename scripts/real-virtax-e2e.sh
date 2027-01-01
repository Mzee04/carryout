#!/usr/bin/env bash
# Real Virtax end-to-end run for Carryout.
# Installs a single-node Virtax cluster on this host (official virtax-install),
# creates a machine with a data disk, backs the disk up with Carryout, changes
# the data, takes an incremental backup, restores into a second Virtax disk,
# and checks the restored bytes by SHA-256.
#
# Required env:
#   CARRYOUT_BIN   path to the carryout binary
#   OUT_DIR        directory for logs and results.json
# Optional:
#   VIRTAX_VERSION pinned release (default 0.1.30)
#   POOL_SIZE      file-pool size (default 16GiB)
set -euo pipefail

VIRTAX_VERSION="${VIRTAX_VERSION:-0.1.30}"
POOL_SIZE="${POOL_SIZE:-16GiB}"
CARRYOUT_BIN="${CARRYOUT_BIN:?CARRYOUT_BIN is required}"
OUT_DIR="${OUT_DIR:?OUT_DIR is required}"
DATA_DISK_SIZE="${DATA_DISK_SIZE:-256M}"
WORKDIR="${WORKDIR:-$HOME/virtax-one}"
RESTORE_PORT="${RESTORE_PORT:-18080}"

mkdir -p "$OUT_DIR/logs" "$OUT_DIR/images" "$OUT_DIR/repo"
LOG="$OUT_DIR/logs/e2e.log"
exec > >(tee -a "$LOG") 2>&1

step() { printf '\n======== %s ========\n' "$*"; }
fail() { echo "ERROR: $*" >&2; exit 1; }

json_id() {
  jq -r 'if type == "object" then (.id // .machine.id // .disk.id // .point.id // .network.id // empty) else empty end'
}

need_cmd() { command -v "$1" >/dev/null 2>&1 || fail "missing command: $1"; }

cleanup_pids=()
cleanup() {
  local pid
  for pid in "${cleanup_pids[@]+"${cleanup_pids[@]}"}"; do
    kill "$pid" >/dev/null 2>&1 || true
  done
}
trap cleanup EXIT

step "Host probe"
{
  echo "date: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "uname: $(uname -a)"
  echo "os: $(. /etc/os-release; echo "$PRETTY_NAME")"
  echo "glibc: $(getconf GNU_LIBC_VERSION)"
  echo "nproc: $(nproc)"
  free -h
  df -h /
  ip -br -4 addr || true
  ip route get 1.1.1.1 || true
  ls -l /dev/kvm || true
  grep -m1 flags /proc/cpuinfo | tr ' ' '\n' | grep -E '^(vmx|svm)$' || echo "no vmx/svm flag"
} | tee "$OUT_DIR/logs/probe.txt"

test -c /dev/kvm || fail "this host has no /dev/kvm"
KERNEL="$(uname -r)"
KERNEL_BASE="${KERNEL%%-*}"
python3 - "$KERNEL_BASE" <<'PY'
import sys
need = (6, 17)
have = tuple(int(x) for x in sys.argv[1].split(".")[:2])
if have < need:
    raise SystemExit(f"kernel {sys.argv[1]} is older than 6.17")
print(f"kernel ok: {sys.argv[1]}")
PY

need_cmd jq
need_cmd curl
need_cmd python3
test -x "$CARRYOUT_BIN" || fail "CARRYOUT_BIN is not executable: $CARRYOUT_BIN"

step "Enable KVM for this user"
echo 'KERNEL=="kvm", GROUP="kvm", MODE="0666", OPTIONS+="static_node=kvm"' | sudo tee /etc/udev/rules.d/99-kvm4all.rules
sudo udevadm control --reload-rules
sudo udevadm trigger --name-match=kvm
sleep 1
test -w /dev/kvm || fail "/dev/kvm is not writable after udev rule"
echo "KVM is writable"

step "Free disk used by unused preinstalled toolchains"
df -h /
sudo rm -rf /usr/local/lib/android /usr/share/dotnet /opt/ghc \
  /usr/local/share/boost /usr/local/lib/heroku /opt/hostedtoolcache/CodeQL \
  /usr/share/swift /usr/local/.ghcup || true
sudo docker system prune -af >/dev/null 2>&1 || true
sudo apt-get clean || true
df -h /
FREE_GIB="$(df -BG --output=avail / | tail -1 | tr -dc '0-9')"
echo "free after cleanup: ${FREE_GIB} GiB"
# Worker keeps ~20 GiB free besides the pool file.
test "$FREE_GIB" -ge 28 || fail "only ${FREE_GIB} GiB free after cleanup; need ~20 GiB plus pool ${POOL_SIZE}"

step "Install kernel headers and build tools for DKMS"
sudo DEBIAN_FRONTEND=noninteractive apt-get update -qq
if ! sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -qq \
    "linux-headers-$(uname -r)" dkms build-essential jq curl ca-certificates openssh-server; then
  echo "exact headers package missing; trying linux-headers-azure / generic"
  sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -qq \
    linux-headers-azure dkms build-essential jq curl ca-certificates openssh-server \
    || sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -qq \
      linux-headers-generic dkms build-essential jq curl ca-certificates openssh-server
fi
ls -ld "/lib/modules/$(uname -r)/build" || fail "kernel headers/build dir missing for $(uname -r)"

step "SSH to this host (virtax-install talks SSH)"
sudo systemctl enable --now ssh || sudo systemctl start ssh || sudo /usr/sbin/sshd
mkdir -p ~/.ssh && chmod 700 ~/.ssh
[ -f ~/.ssh/id_ed25519 ] || ssh-keygen -q -t ed25519 -N '' -f ~/.ssh/id_ed25519
grep -qxF "$(cat ~/.ssh/id_ed25519.pub)" ~/.ssh/authorized_keys 2>/dev/null \
  || cat ~/.ssh/id_ed25519.pub >> ~/.ssh/authorized_keys
chmod 600 ~/.ssh/authorized_keys
ROUTE="$(ip route get 1.1.1.1)"
DEV="$(echo "$ROUTE" | sed -n 's/.* dev \([^ ]*\).*/\1/p')"
CARD_IP="$(echo "$ROUTE" | sed -n 's/.* src \([^ ]*\).*/\1/p')"
echo "outside dev=$DEV card_ip=$CARD_IP"
python3 -c "import ipaddress,sys; ip=ipaddress.ip_address('$CARD_IP'); sys.exit(1 if ip in ipaddress.ip_network('10.64.0.0/10') else 0)" \
  || fail "card IP $CARD_IP overlaps machines block 10.64.0.0/10"
ssh-keyscan -H "$CARD_IP" >> ~/.ssh/known_hosts 2>/dev/null
ssh -o BatchMode=yes -o ConnectTimeout=10 "$USER@$CARD_IP" 'sudo -n true && echo ssh-sudo-ok'

step "Download pinned virtax-install and vx"
mkdir -p "$WORKDIR/bin"
cd "$WORKDIR"
BASE="https://storage.googleapis.com/virtax-releases/releases/$VIRTAX_VERSION"
curl -fsSLO "$BASE/virtax-install-linux-x86_64"
curl -fsSLO "$BASE/vx-linux-x86_64.tar.gz"
curl -fsSLO "$BASE/SHA256SUMS"
grep -E ' (virtax-install-linux-x86_64|vx-linux-x86_64\.tar\.gz)$' SHA256SUMS | sha256sum -c
chmod +x virtax-install-linux-x86_64
mv virtax-install-linux-x86_64 virtax-install
tar -xzf vx-linux-x86_64.tar.gz -C bin
VX="$WORKDIR/bin/vx"
"$VX" version || true

step "Write single-node cluster.toml"
cat > cluster.toml <<EOF
[release]
url = "https://storage.googleapis.com/virtax-releases"
version = "$VIRTAX_VERSION"

[cluster]
ssh = "$USER@$CARD_IP"
at = "$CARD_IP"
name_servers = ["1.1.1.1", "8.8.8.8"]

[[cluster.ranges]]
name = "ports"
use = "ports"
blocks = ["$CARD_IP/32"]
only = [{ from = 30000, to = 32767 }]

[[cluster.ranges]]
name = "hosts"
use = "hosts"
blocks = ["$CARD_IP/32"]

[cluster.worker]
outside = "$DEV"

[[control]]
name = "ctl-0"

[[worker]]
name = "worker-0"

[worker.storage.pools.local]
file = "/var/lib/virtax/pool.img"
size = "$POOL_SIZE"

[[ingress]]
name = "ingress-0"
addresses = ["$CARD_IP"]
EOF
cat cluster.toml
./virtax-install up cluster.toml --dry-run | tee "$OUT_DIR/logs/dry-run.log"

step "Install Virtax single-node cluster"
# Docker on GitHub runners leaves FORWARD at DROP; machines need these rules.
sudo iptables -I FORWARD -s 10.64.0.0/10 -j ACCEPT || true
sudo iptables -I FORWARD -d 10.64.0.0/10 -m conntrack --ctstate RELATED,ESTABLISHED -j ACCEPT || true
sudo iptables -I DOCKER-USER -s 10.64.0.0/10 -j ACCEPT || true
sudo iptables -I DOCKER-USER -d 10.64.0.0/10 -m conntrack --ctstate RELATED,ESTABLISHED -j ACCEPT || true
sudo sysctl -w net.ipv4.conf.all.rp_filter=2 || true
timeout 25m ./virtax-install up cluster.toml | tee "$OUT_DIR/logs/up.log"

export VIRTAX_API="$CARD_IP"
VIRTAX_API_KEY="$(cat .virtax-state/api-key)"
echo "::add-mask::$VIRTAX_API_KEY"
export VIRTAX_API_KEY
"$VX" node list | tee "$OUT_DIR/logs/nodes.txt"
"$VX" cluster version | tee "$OUT_DIR/logs/cluster-version.txt" || true
"$VX" cluster pool | tee "$OUT_DIR/logs/pool.txt" || true

step "Create network, boot disk, data disk, and a running machine"
NET="$("$VX" network create --name carryout --json | json_id)"
echo "network=$NET"
BOOT="$("$VX" disk from-image docker.io/library/busybox:1.37 --name carryout-boot --json | json_id)"
"$VX" disk wait "$BOOT"
DATA="$("$VX" disk create "$DATA_DISK_SIZE" --name carryout-data --json | json_id)"
"$VX" disk wait "$DATA"
"$VX" disk get "$DATA" | tee "$OUT_DIR/logs/data-disk.txt"
MACHINE_JSON="$("$VX" machine create "$BOOT" --name carryout-src --cpus 1 --memory 512M \
  --net "eth0=$NET" --block "data=$DATA:/data" --wait --json -- sleep 3600)"
echo "$MACHINE_JSON" | tee "$OUT_DIR/logs/machine-create.json"
MACHINE="$(echo "$MACHINE_JSON" | json_id)"
echo "machine=$MACHINE"
"$VX" machine wait "$MACHINE" running
"$VX" machine exec "$MACHINE" -- hostname
"$VX" machine exec "$MACHINE" -- df -h /data
"$VX" machine exec "$MACHINE" -- sh -c 'ls -l /dev /data; cat /proc/mounts'

write_payload() {
  local marker="$1"
  # Mix a repeated pattern with a unique marker so the second backup has both
  # shared and new chunks. Keep the payload well under the data disk size.
  "$VX" machine exec "$MACHINE" -- sh -c '
    set -e
    marker="$1"
    mkdir -p /data
    : > /data/payload.txt
    i=0
    while [ "$i" -lt 32 ]; do
      printf "carryout-block-%s-%04d\n" "$marker" "$i" >> /data/payload.txt
      i=$((i+1))
    done
    printf "marker=%s\n" "$marker" > /data/marker.txt
    dd if=/dev/urandom of=/data/blob.bin bs=1024 count=512
    sync
    ls -l /data
    sha256sum /data/payload.txt /data/marker.txt /data/blob.bin
  ' sh "$marker"
}

hash_data_files() {
  local machine="$1"
  "$VX" machine exec "$machine" -- sh -c 'sha256sum /data/payload.txt /data/marker.txt /data/blob.bin'
}

export_disk_raw() {
  local frozen_or_ready_disk="$1"
  local dest="$2"
  local copy helper helper_boot copy_json helper_json
  copy_json="$("$VX" disk copy "$frozen_or_ready_disk" --name "export-$(basename "$dest")" --json)"
  copy="$(echo "$copy_json" | json_id)"
  "$VX" disk wait "$copy"
  helper_boot="$("$VX" disk copy "$BOOT" --name "export-boot-$(basename "$dest")" --json | json_id)"
  "$VX" disk wait "$helper_boot"
  helper_json="$("$VX" machine create "$helper_boot" --name "export-$(basename "$dest")" --cpus 1 --memory 256M \
    --net "eth0=$NET" --block "data=$copy:/export" --wait --json -- sleep 3600)"
  helper="$(echo "$helper_json" | json_id)"
  "$VX" machine wait "$helper" running
  "$VX" machine exec "$helper" -- sh -c 'sync; df -h /export; cat /proc/mounts; ls -l /dev'
  local dev
  dev="$("$VX" machine exec "$helper" -- sh -c "awk '\$2==\"/export\"{print \$1}' /proc/mounts")"
  echo "export device for $dest: $dev"
  test -n "$dev" || fail "could not find mounted export device"
  # Stream the raw block device out of the guest. base64 keeps the exec pipe binary-safe.
  "$VX" machine exec "$helper" -- sh -c "dd if='$dev' bs=1M status=none | base64" \
    | tr -d '\n' | base64 -d > "$dest"
  local got
  got="$(stat -c%s "$dest")"
  echo "exported $dest: $got bytes"
  "$VX" disk get "$copy" --json | tee "$OUT_DIR/logs/export-$(basename "$dest").json" >/dev/null
  "$VX" machine stop "$helper" --force --wait || true
  "$VX" machine remove "$helper" --disks all || true
  "$VX" disk remove "$copy" || true
  test "$got" -gt 0 || fail "exported image is empty"
}

step "Write initial data onto the Virtax data disk"
write_payload "v1" | tee "$OUT_DIR/logs/write-v1.txt"
HASH_V1="$(hash_data_files "$MACHINE")"
echo "$HASH_V1" | tee "$OUT_DIR/logs/hash-v1.txt"

step "Capture point 1 with Carryout (Virtax exec quiesce)"
CAPTURE1="$OUT_DIR/capture-1.json"
"$CARRYOUT_BIN" capture \
  --virtax-machine "$MACHINE" \
  --disk-block data \
  --name carryout-v1 \
  --pre-quiesce "sync" \
  --post-quiesce "sync" \
  --json | tee "$CAPTURE1"
POINT1="$(jq -r .virtax.point_id "$CAPTURE1")"
FROZEN1="$(jq -r .virtax.frozen_disk_id "$CAPTURE1")"
echo "point1=$POINT1 frozen1=$FROZEN1"

step "Export frozen data disk 1 and back it up"
IMG1="$OUT_DIR/images/data-v1.raw"
export_disk_raw "$FROZEN1" "$IMG1"
BACKUP1_JSON="$OUT_DIR/backup-1.json"
backup1_start="$(date +%s.%N)"
"$CARRYOUT_BIN" backup \
  --repo "$OUT_DIR/repo" \
  --image "$IMG1" \
  --capture-record "$CAPTURE1" \
  --name carryout-v1 \
  --json | tee "$BACKUP1_JSON"
backup1_end="$(date +%s.%N)"
python3 -c "print('backup1_wall_sec=%.3f' % (float('$backup1_end') - float('$backup1_start')))" \
  | tee "$OUT_DIR/logs/backup-1.time"
"$CARRYOUT_BIN" verify --repo "$OUT_DIR/repo" --snapshot carryout-v1 --json | tee "$OUT_DIR/verify-1.json"

step "Change data on the live Virtax disk"
write_payload "v2" | tee "$OUT_DIR/logs/write-v2.txt"
HASH_V2="$(hash_data_files "$MACHINE")"
echo "$HASH_V2" | tee "$OUT_DIR/logs/hash-v2.txt"
test "$HASH_V1" != "$HASH_V2" || fail "data did not change between backups"

step "Capture point 2 and incremental backup"
CAPTURE2="$OUT_DIR/capture-2.json"
"$CARRYOUT_BIN" capture \
  --virtax-machine "$MACHINE" \
  --disk-block data \
  --name carryout-v2 \
  --pre-quiesce "sync" \
  --post-quiesce "sync" \
  --json | tee "$CAPTURE2"
FROZEN2="$(jq -r .virtax.frozen_disk_id "$CAPTURE2")"
IMG2="$OUT_DIR/images/data-v2.raw"
export_disk_raw "$FROZEN2" "$IMG2"
BACKUP2_JSON="$OUT_DIR/backup-2.json"
backup2_start="$(date +%s.%N)"
"$CARRYOUT_BIN" backup \
  --repo "$OUT_DIR/repo" \
  --image "$IMG2" \
  --capture-record "$CAPTURE2" \
  --parent carryout-v1 \
  --name carryout-v2 \
  --json | tee "$BACKUP2_JSON"
backup2_end="$(date +%s.%N)"
python3 -c "print('backup2_wall_sec=%.3f' % (float('$backup2_end') - float('$backup2_start')))" \
  | tee "$OUT_DIR/logs/backup-2.time"
"$CARRYOUT_BIN" verify --repo "$OUT_DIR/repo" --snapshot carryout-v2 --json | tee "$OUT_DIR/verify-2.json"
"$CARRYOUT_BIN" list --repo "$OUT_DIR/repo" --json | tee "$OUT_DIR/list.json"

step "Install cloudflared so Virtax can fetch a public restore URL"
CF="$OUT_DIR/cloudflared"
curl -fsSL -o "$CF" https://github.com/cloudflare/cloudflared/releases/latest/download/cloudflared-linux-amd64
chmod +x "$CF"
"$CF" tunnel --url "http://127.0.0.1:${RESTORE_PORT}" --no-autoupdate \
  > "$OUT_DIR/logs/cloudflared.log" 2>&1 &
cleanup_pids+=("$!")
ADVERTISE=""
for _ in $(seq 1 60); do
  ADVERTISE="$(grep -Eo 'https://[a-zA-Z0-9.-]+\.trycloudflare\.com' "$OUT_DIR/logs/cloudflared.log" | head -1 || true)"
  if [ -n "$ADVERTISE" ]; then
    break
  fi
  sleep 1
done
test -n "$ADVERTISE" || { cat "$OUT_DIR/logs/cloudflared.log"; fail "cloudflared did not publish a public URL"; }
echo "advertise_url=$ADVERTISE"
# Give the tunnel a moment to become reachable.
sleep 3

step "Restore snapshot carryout-v2 into a second Virtax disk"
RESTORE_JSON="$OUT_DIR/restore.json"
restore_start="$(date +%s.%N)"
"$CARRYOUT_BIN" restore \
  --repo "$OUT_DIR/repo" \
  --snapshot carryout-v2 \
  --virtax-disk-name carryout-restored \
  --bind "127.0.0.1:${RESTORE_PORT}" \
  --advertise-url "$ADVERTISE" \
  --json | tee "$RESTORE_JSON"
restore_end="$(date +%s.%N)"
python3 -c "print('restore_wall_sec=%.3f' % (float('$restore_end') - float('$restore_start')))" \
  | tee "$OUT_DIR/logs/restore.time"
RESTORED_DISK="$(jq -r .disk_id "$RESTORE_JSON")"
echo "restored_disk=$RESTORED_DISK"
"$VX" disk get "$RESTORED_DISK" | tee "$OUT_DIR/logs/restored-disk.txt"

step "Attach restored disk to a second machine and verify checksums"
REST_BOOT="$("$VX" disk copy "$BOOT" --name carryout-restore-boot --json | json_id)"
"$VX" disk wait "$REST_BOOT"
REST_JSON="$("$VX" machine create "$REST_BOOT" --name carryout-restored --cpus 1 --memory 256M \
  --net "eth0=$NET" --block "data=$RESTORED_DISK:/data" --wait --json -- sleep 3600)"
REST_MACHINE="$(echo "$REST_JSON" | json_id)"
"$VX" machine wait "$REST_MACHINE" running
HASH_RESTORED="$(hash_data_files "$REST_MACHINE")"
echo "$HASH_RESTORED" | tee "$OUT_DIR/logs/hash-restored.txt"
test "$HASH_V2" = "$HASH_RESTORED" || fail "restored file checksums do not match the live v2 data"

# Also restore locally and compare the raw image BLAKE3 already stored in the manifest.
LOCAL_RESTORE="$OUT_DIR/images/restored-v2.raw"
"$CARRYOUT_BIN" restore --repo "$OUT_DIR/repo" --snapshot carryout-v2 --output "$LOCAL_RESTORE" --json \
  | tee "$OUT_DIR/local-restore.json"
cmp -s "$IMG2" "$LOCAL_RESTORE" || fail "local restore of carryout-v2 does not match the exported v2 image"
echo "local restore matches exported v2 image"

step "Write measured results JSON"
python3 - "$OUT_DIR" "$KERNEL" "$VIRTAX_VERSION" "$CARD_IP" "$DEV" "$ADVERTISE" <<'PY'
import json, os, sys, time
out, kernel, virtax_version, card_ip, dev, advertise = sys.argv[1:]

def load(name):
    path = os.path.join(out, name)
    with open(path) as f:
        return json.load(f)

def time_field(name, key):
    path = os.path.join(out, "logs", name)
    if not os.path.exists(path):
        return None
    text = open(path).read().strip()
    if "=" in text:
        return float(text.split("=", 1)[1])
    return None

b1 = load("backup-1.json")
b2 = load("backup-2.json")
listed = load("list.json")
restore = load("restore.json")
summary = listed["summary"]

def snap_stats(manifest):
    s = manifest["stats"]
    return {
        "id": manifest["id"],
        "name": manifest["name"],
        "logical_bytes": manifest["logical_size"],
        "data_extent_bytes": s["data_extent_bytes"],
        "hole_bytes": s["hole_bytes"],
        "new_compressed_bytes": s["new_compressed_bytes"],
        "new_raw_bytes": s["new_raw_bytes"],
        "deduped_raw_bytes": s["deduped_raw_bytes"],
        "dedupe_ratio": s["dedupe_ratio"],
        "duration_ms": s["duration_ms"],
        "throughput_mib_per_sec": s["throughput_mib_per_sec"],
        "virtax_point_id": (manifest.get("virtax") or {}).get("point_id"),
        "virtax_disk_id": (manifest.get("virtax") or {}).get("frozen_disk_id"),
        "source_kind": manifest.get("source_kind"),
    }

stored = summary["total_stored_compressed_bytes"]
logical = summary["total_logical_bytes"]
data = summary["total_data_bytes"]
results = {
    "mode": "real-virtax",
    "measured_at_unix": int(time.time()),
    "environment": {
        "kernel": kernel,
        "virtax_version": virtax_version,
        "card_ip": card_ip,
        "outside_dev": dev,
        "github_run_id": os.environ.get("GITHUB_RUN_ID"),
        "github_sha": os.environ.get("GITHUB_SHA"),
        "github_repository": os.environ.get("GITHUB_REPOSITORY"),
        "runner_os": os.environ.get("RUNNER_OS"),
        "runner_arch": os.environ.get("RUNNER_ARCH"),
    },
    "snapshots": [snap_stats(b1), snap_stats(b2)],
    "repo": {
        "snapshot_count": summary["snapshot_count"],
        "unique_chunks": summary["unique_chunks"],
        "total_logical_bytes": logical,
        "total_data_bytes": data,
        "total_stored_compressed_bytes": stored,
        "logical_reduction_ratio": summary["overall_reduction_ratio"],
        "data_reduction_ratio": (data / stored) if stored else None,
    },
    "incremental": {
        "second_backup_deduped_raw_bytes": b2["stats"]["deduped_raw_bytes"],
        "second_backup_new_compressed_bytes": b2["stats"]["new_compressed_bytes"],
        "second_backup_dedupe_ratio": b2["stats"]["dedupe_ratio"],
    },
    "restore": {
        "disk_id": restore["disk_id"],
        "disk_name": restore["disk_name"],
        "bytes_streamed": restore["bytes_streamed"],
        "duration_ms": restore["duration_ms"],
        "throughput_mib_per_sec": (restore["bytes_streamed"] / (1024 * 1024))
            / (max(restore["duration_ms"], 1) / 1000.0),
        "advertise_url_host": advertise.split("/")[2] if advertise else None,
        "checksums_matched": True,
        "local_image_matched": True,
    },
    "wall_clock_sec": {
        "backup_v1": time_field("backup-1.time", "backup1_wall_sec"),
        "backup_v2": time_field("backup-2.time", "backup2_wall_sec"),
        "restore_virtax": time_field("restore.time", "restore_wall_sec"),
    },
}
path = os.path.join(out, "results.json")
with open(path, "w") as f:
    json.dump(results, f, indent=2)
    f.write("\n")
print(json.dumps(results, indent=2))
PY

step "REAL VIRTAX E2E PASS"
echo "results: $OUT_DIR/results.json"
