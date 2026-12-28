# Carryout

**Offsite incremental backup and cross-cluster streaming restore for [Virtax](https://github.com/boxd-sh/virtax) points and disks.**

Built in Rust for the **Virtax Holiday Hackathon (Dec 21, 2026 – Jan 2, 2027)**. Every line in this repository was written from scratch during the hackathon.

---

## Why Carryout?

Virtax gives you instant in-cluster copy-on-write snapshots (`Point`) and disk clones (`vx disk copy`) backed by the cluster's NVMe-oF or bucket pool. What Virtax does **not** ship out of the box is:

1. **Offsite, content-addressed incremental backups** of VM disks that survive total pool or cluster loss.
2. **Application-consistent capture** via a before-capture DB/FS quiesce hook inside running `oci` machines (`Inside/Exec`), with guaranteed after-capture unquiesce.
3. **Cross-fork deduplication** across Virtax points and forks derived from the same base disk.
4. **Zero-temp-file cross-cluster restore** that streams a raw disk image straight into a target Virtax cluster's `disk from-url` API.

---

## Architecture

```text
Source Virtax Cluster (or local sparse disk)
  │
  ├─ 1. Optional pre-capture quiesce hook (Inside/Exec: sync / fsfreeze / DB checkpoint)
  ├─ 2. Atomic Virtax Point capture (MachineHandle::capture -> PointHandle::ready)
  ├─ 3. Guaranteed post-capture unquiesce hook (runs even if capture fails)
  │
  ▼
carryout-core (Rust)
  ├─ Linux SEEK_DATA / SEEK_HOLE sparse extent scanner (skips unallocated holes)
  ├─ FastCDC v2020 content-defined chunking (16 KiB min / 64 KiB avg / 256 KiB max)
  ├─ BLAKE3 content addressing + all-zero chunk collapsing + zstd compression
  └─ Atomic content-addressed store: chunks/<hh>/<blake3>.zst + manifests/<id>.json
  │
  ▼
Streaming HTTP/1.1 Restore Server (O(1) RAM, zero temp files)
  ├─ Supports HEAD, GET, Content-Length, Accept-Ranges: bytes, Range: bytes=start-end
  ├─ Replays holes from a static 64 KiB zero buffer & decompresses+verifies chunks on the fly
  └─ Target Virtax cluster pulls directly via client.disks().from_url(public_url).wait()
```

### Workspace Crates

| Crate | Purpose |
| --- | --- |
| `crates/carryout-core` | `SEEK_DATA`/`SEEK_HOLE` scanner, FastCDC + BLAKE3 + zstd chunk store, quiesce lifecycle wrapper, and streaming HTTP/1.1 restore server |
| `crates/carryout-virtax` | Direct integration with the official `virtax = "0.1.25"` Rust SDK (`Client::from_env`, `MachineHandle::exec`, `MachineHandle::capture`, `PointHandle::ready`, `Disks::from_url`) |
| `crates/carryout-cli` | `carryout` binary (`backup`, `restore`, `list`, `verify`, `demo`, `bench`) with human-readable and `--json` output |

---

## Cold-Boot Quickstart (Zero Setup, < 60 Seconds)

No Virtax cluster is needed to verify the sparse scanner, quiesce hooks, cross-fork dedupe, and HTTP/1.1 streaming restore end to end:

```bash
# 1. Build and run all unit + integration tests
cargo test --workspace

# 2. Run the 60-second zero-setup local proof (base + 2 forks, quiesce hook,
#    cross-fork dedupe, HTTP/1.1 streaming restore, byte-for-byte BLAKE3 check)
cargo run --release --bin carryout -- demo --size-mib 64

# 3. Run the measured local benchmark
cargo run --release --bin carryout -- bench --size-mib 256 --data-mib 32 --forks 3 --delta-mib 4
```

---

## Using Carryout with a Live Virtax Cluster

Carryout reads cluster credentials from the same environment variables as `vx` (`VIRTAX_API` and `VIRTAX_API_KEY`).

### 1. Quiesce, capture a Virtax Point, and back up a disk image

```bash
export VIRTAX_API="https://api.cluster-a.example"
export VIRTAX_API_KEY="<your-api-key>"

carryout backup \
  --repo /var/backups/carryout \
  --virtax-machine mch_0123456789abcdef \
  --disk-block boot \
  --image /path/to/frozen-disk.raw \
  --name web-prod-daily \
  --pre-quiesce "sync && fsfreeze -f /data" \
  --post-quiesce "fsfreeze -u /data"
```

### 2. Cross-cluster streaming restore into Virtax `disk from-url`

```bash
export VIRTAX_API="https://api.cluster-b.example"
export VIRTAX_API_KEY="<target-cluster-api-key>"

carryout restore \
  --repo /var/backups/carryout \
  --snapshot web-prod-daily \
  --virtax-disk-name web-prod-restored \
  --bind 0.0.0.0:8080 \
  --advertise-url https://restore.example.com \
  --token "$(openssl rand -hex 16)"
```

Carryout binds the streaming HTTP/1.1 server on `--bind`, calls `client.disks().from_url(advertise_url + ...).wait()` on the target cluster, streams the raw image directly from compressed chunks and zero-filled holes, and shuts the server down as soon as the disk reaches `DiskState::Ready`.

### 3. Local sparse backup, inspect, verify, and restore

```bash
carryout backup --repo ./repo --image ./disk.raw --name snap-1 --pre-quiesce "sync"
carryout list   --repo ./repo
carryout verify --repo ./repo --snapshot snap-1
carryout restore --repo ./repo --snapshot snap-1 --output ./restored.raw --verify
```

---

## Measured Benchmarks (Real Runs Only)

**Environment:** Linux `x86_64`, kernel `6.12.115+`, 8 vCPUs, release build (`cargo build --release`), local ext4/virtual disk, zstd level 3, FastCDC 16 KiB / 64 KiB / 256 KiB. Workload mixes 60% structured ext4/DB-like pages and 40% high-entropy blocks inside sparse raw disk images.

### Run A: 4 × 256 MiB sparse disks (1.00 GiB logical, 32 MiB base + 3 forks × 4 MiB delta)

| Snapshot | Logical | Allocated Data | New Compressed | Deduped Raw | Time | Logical Throughput | Data Throughput |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `base` | 256.00 MiB | 32.00 MiB | 12.95 MiB | 0 B | 210 ms | 1,219.0 MiB/s | 152.4 MiB/s |
| `fork-1` | 256.00 MiB | 36.00 MiB | 1.62 MiB | 32.00 MiB | 111 ms | 2,306.3 MiB/s | 324.3 MiB/s |
| `fork-2` | 256.00 MiB | 36.00 MiB | 1.62 MiB | 32.00 MiB | 105 ms | 2,438.1 MiB/s | 342.9 MiB/s |
| `fork-3` | 256.00 MiB | 36.00 MiB | 1.62 MiB | 32.00 MiB | 113 ms | 2,265.5 MiB/s | 318.6 MiB/s |

- **Total stored on disk:** **17.80 MiB** for **1.00 GiB** logical (**57.54×** overall reduction; **7.87×** on 140 MiB allocated data).
- **HTTP/1.1 streaming restore (`fork-3`):** **256.00 MiB in 434 ms (589.9 MiB/s)**, byte-for-byte BLAKE3 verified.

### Run B: 4 × 1 GiB sparse disks (4.00 GiB logical, 64 MiB base + 3 forks × 8 MiB delta)

| Snapshot | Logical | Allocated Data | New Compressed | Deduped Raw | Time | Logical Throughput | Data Throughput |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `base` | 1.00 GiB | 64.00 MiB | 25.90 MiB | 0 B | 556 ms | 1,841.7 MiB/s | 115.1 MiB/s |
| `fork-1` | 1.00 GiB | 72.00 MiB | 3.23 MiB | 64.00 MiB | 298 ms | 3,436.2 MiB/s | 241.6 MiB/s |
| `fork-2` | 1.00 GiB | 72.00 MiB | 3.23 MiB | 64.00 MiB | 289 ms | 3,543.3 MiB/s | 249.1 MiB/s |
| `fork-3` | 1.00 GiB | 72.00 MiB | 3.23 MiB | 64.00 MiB | 299 ms | 3,424.7 MiB/s | 240.8 MiB/s |

- **Total stored on disk:** **35.60 MiB** for **4.00 GiB** logical (**115.06×** overall reduction; **7.87×** on 280 MiB allocated data).
- **HTTP/1.1 streaming restore (`fork-3`):** **1.00 GiB in 1,451 ms (705.7 MiB/s)**, byte-for-byte BLAKE3 verified.

---

## Honest Limits & Current Scope

1. **Tested locally vs. live Virtax cluster:** All unit tests, integration tests, `demo`, and `bench` numbers above were measured on a standalone Linux host (and verified in GitHub Actions on `ubuntu-26.04`). The `carryout-virtax` crate compiles and links against `virtax = "0.1.25"`, but live cluster end-to-end benchmarks require a KVM host with Linux kernel `>= 6.17` running a Virtax cluster.
2. **Public URL requirement for `disk from-url`:** Per Virtax's storage rules, workers fetch `from-url` images **only from public addresses** and reject loopback or RFC1918 private IPs. `carryout restore --virtax-disk-name` validates `--advertise-url` up front so you fail fast instead of waiting on a failed disk.
3. **Raw disk vs. OCI boot metadata:** Virtax `disk from-url` produces a raw block disk (bootable by `efi` machines or attachable as a data block to `oci` machines). Carryout preserves the source Point's metadata (machine kind, CPUs, memory, labels, tags, block name) in the snapshot manifest, but does not synthesize a new OCI `ImageSays` boot record.
4. **Disk extraction path on live clusters:** Virtax's control API does not currently expose a raw block-read RPC for frozen pool layers; on a live cluster, `carryout backup --virtax-machine` quiesces and captures the atomic Point via the control API and reads the exported/attached block device or sparse image path passed to `--image`.
5. **Encryption at rest:** Chunks are currently BLAKE3-verified and zstd-compressed in plaintext. Authenticated encryption (e.g. XChaCha20-Poly1305 per chunk) is a straightforward next step.

---

## CI Verification

GitHub Actions (`.github/workflows/ci.yml`) runs on `ubuntu-26.04` on every push and pull request:
- `cargo fmt --all -- --check`
- `cargo clippy --workspace --all-targets -- -D warnings`
- `cargo test --workspace`
- `carryout demo --size-mib 64 --json`
- `carryout bench --size-mib 64 --forks 2 --json`

## License

MIT — see [LICENSE](LICENSE).
