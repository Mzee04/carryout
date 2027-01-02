# Carryout

**Offsite deduplicated backup and streaming restore of [Virtax](https://github.com/boxd-sh/virtax) disks.**

Built in Rust for the **Virtax Holiday Hackathon (Dec 21, 2026 – Jan 2, 2027)**. Carryout was written from scratch during the hackathon; its dependencies are used under their own licenses.

> **Status:** Carryout has a checksum-verified live run against Virtax 0.1.30 on a GitHub-hosted ```ubuntu-26.04``` runner. See [Real Virtax run](#real-virtax-run). Virtax has no control-API call to download a point's disk, so the operator must export the raw disk image between capture and backup.

## Why Carryout?

Virtax provides copy-on-write snapshots (```Point```) and disk copies (```vx disk copy```) inside a cluster. Carryout adds:

1. **Backups stored outside the cluster**, in a directory you copy to separate storage, so losing the cluster does not lose the backup.
2. **Quiesce hooks** inside running ```oci``` machines (Virtax exec), with an unquiesce hook that also runs when the first hook or the capture fails.
3. **Content-based deduplication** across related disks. Every backup reads the whole input's allocated data and stores only chunks the repository does not already have.
4. **Streaming restore into another cluster**, which serves decompressed disk bytes directly to Virtax ```disk from-url```.

Only disk contents are backed up. Carryout does not save or restore the memory of a Virtax point.

## Local quickstart (no Virtax needed)

Requires Linux and Rust 1.100 or later.

```bash
git clone https://github.com/Mzee04/carryout.git
cd carryout
cargo build --release --locked

# Demo: synthetic base disk + 2 forks, local quiesce hooks, deduplication,
# and a verified HTTP restore over localhost
./target/release/carryout demo --size-mib 64

# Back up, list, verify, and restore your own raw disk image
./target/release/carryout backup  --repo ./repo --image ./disk.raw --name snap-1
./target/release/carryout list    --repo ./repo
./target/release/carryout verify  --repo ./repo --snapshot snap-1
./target/release/carryout restore --repo ./repo --snapshot snap-1 --output ./restored.raw
```

The first build downloads and compiles dependencies, so it takes longer than the demo itself. Run ```cargo test --workspace --locked``` for the test suite and ```./target/release/carryout --help``` for all commands.

To try it without a disk image, create a small sparse one:

```bash
truncate -s 64M disk.raw
printf 'hello carryout\n' | dd of=disk.raw conv=notrunc status=none
```

Local restore never overwrites an existing file. It writes a temporary file beside the destination, verifies it, and only then moves it into place.

Local backups can run hooks around the backup. The image is read between the two hooks:

```bash
./target/release/carryout backup --repo ./repo --image ./disk.raw --name snap-2 \
  --pre-quiesce "sync" --post-quiesce "echo done"
```

## Using Carryout with a Virtax cluster

Set both variables. If either is missing, Virtax commands exit with an error naming it.

```bash
export VIRTAX_API="https://api.cluster-a.example"
export VIRTAX_API_KEY="<your-api-key>"
export PATH="$PWD/target/release:$PATH"
```

### 1. Capture a point

```bash
carryout capture \
  --virtax-machine mch_0123456789abcdef \
  --disk-block boot \
  --name web-prod-daily \
  --pre-quiesce "sync" \
  --json > capture.json
```

This runs the pre-hook inside the machine, captures a point, runs the post-hook if one is given, and waits for the point to be ready. Hooks run only in running ```oci``` machines. On any hook you write, make the post-hook safe to run even if the pre-hook failed partway through. Freeze a data filesystem only if that is necessary; freezing the wrong filesystem can stall the machine.

### 2. Export the disk and back it up

Virtax has no disk-download API. `carryout export` copies the frozen disk, attaches that copy to a helper machine **unmounted** (`--block data=DISK` with no mount path), and writes the raw block device to a local file. Keep the image unchanged while backing it up.

```bash
carryout export \
  --virtax-point pnt_... \
  --disk-block boot \
  --output /path/to/frozen-disk.raw

carryout backup \
  --repo /var/backups/carryout \
  --image /path/to/frozen-disk.raw \
  --capture-record capture.json \
  --name web-prod-daily
```

Instead of ```--capture-record```, use ```--virtax-point pnt_...``` for a point captured with ```vx```. ```backup --virtax-machine ...``` still captures a new point and immediately reads ```--image```; use it only if that image already contains the data you intend to store. Carryout checks that the image and the Virtax disk have the same size, but it cannot check that their contents match.

Copy ```/var/backups/carryout``` to storage separate from the cluster to make the backup offsite. Carryout does not upload it anywhere itself.

### 3. Restore into a target cluster

```bash
export VIRTAX_API="https://api.cluster-b.example"
export VIRTAX_API_KEY="<target-cluster-api-key>"

carryout restore \
  --repo /var/backups/carryout \
  --snapshot web-prod-daily \
  --virtax-disk-name web-prod-restored \
  --bind 0.0.0.0:8080 \
  --advertise-url https://restore.example.com
```

Carryout verifies the snapshot, generates a random token for the restore URL, and serves the raw image. Prefer `Authorization: Bearer <token>` when the client can send headers. The query token remains because Virtax `disk from-url` can only fetch a URL; redact `token=` from logs and proxy access logs. The target cluster's workers must be able to reach ```--advertise-url```, which must route to ```--bind```. Use an HTTPS reverse proxy to protect the disk and token in transit. Carryout stops the server when the target disk finishes or fails.

To serve a snapshot yourself, use ```carryout restore --repo ./repo --snapshot snap-1 --serve 127.0.0.1:8080```. It prints the URL, including the token.

## Architecture

```text
source image or Linux block device (optionally with Virtax point metadata)
  │
  ▼
carryout-core
  ├─ Linux SEEK_DATA / SEEK_HOLE scan for regular files
  ├─ FastCDC content-defined chunks (16 KiB min / 64 KiB avg / 256 KiB max)
  ├─ BLAKE3 hashes, zero-chunk collapsing, zstd compression
  └─ chunks/<hh>/<blake3>.zst + manifests/<id>.json
  │
  ├─ local restore to a new sparse file
  └─ HTTP/1.1 stream (GET, HEAD, single byte ranges) ──► Virtax Disks::from_url
```

| Crate | Purpose |
| --- | --- |
| ```crates/carryout-core``` | Sparse reading, chunk storage, quiesce hooks, restore server |
| ```crates/carryout-virtax``` | Integration with the official ```virtax``` 0.1.25 Rust SDK |
| ```crates/carryout-cli``` | ```carryout``` command: ```capture```, ```export```, ```backup```, ```restore```, ```list```, ```verify```, ```demo```, ```bench```; add ```--json``` for JSON output |

## Local benchmarks (synthetic data, no Virtax cluster)

These benchmarks generate mostly sparse disk images. Each fork repeats the base data and adds a small amount of new data. Of the written pages, 60% repeat a short text pattern and 40% are pseudorandom. **These are not measurements of real VM disks or of Virtax**, and the reduction ratios mainly come from the large empty regions.

- **Stored compressed:** the sum of unique compressed chunk sizes referenced by the snapshots. It excludes filesystem allocation overhead and manifest files.
- **Restore:** one snapshot streamed over localhost HTTP to a file, including hashing the received bytes and syncing the output file.
- Environment: Linux ```x86_64```, kernel ```6.12.115+```, 8 vCPUs, release build, local ext4, zstd level 3.

### Run A

```bash
./target/release/carryout bench --size-mib 256 --data-mib 32 --forks 3 --delta-mib 4
```

| Snapshot | Logical | Allocated data | New compressed | Deduped raw | Time | Data throughput |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `base` | 256.00 MiB | 32.00 MiB | 12.95 MiB | 0 B | 276 ms | 115.9 MiB/s |
| `fork-1` | 256.00 MiB | 36.00 MiB | 1.62 MiB | 32.00 MiB | 119 ms | 302.5 MiB/s |
| `fork-2` | 256.00 MiB | 36.00 MiB | 1.62 MiB | 32.00 MiB | 105 ms | 342.9 MiB/s |
| `fork-3` | 256.00 MiB | 36.00 MiB | 1.62 MiB | 32.00 MiB | 111 ms | 324.3 MiB/s |

- **Stored compressed:** 17.80 MiB for 1.00 GiB logical (57.54×), or 140.00 MiB allocated data (7.87×).
- **Restore of fork-3:** 256.00 MiB in 427 ms (599.5 MiB/s); BLAKE3 matched the original.

### Run B

```bash
./target/release/carryout bench --size-mib 1024 --data-mib 64 --forks 3 --delta-mib 8
```

| Snapshot | Logical | Allocated data | New compressed | Deduped raw | Time | Data throughput |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `base` | 1.00 GiB | 64.00 MiB | 25.90 MiB | 0 B | 632 ms | 101.3 MiB/s |
| `fork-1` | 1.00 GiB | 72.00 MiB | 3.23 MiB | 64.00 MiB | 315 ms | 228.6 MiB/s |
| `fork-2` | 1.00 GiB | 72.00 MiB | 3.23 MiB | 64.00 MiB | 302 ms | 238.4 MiB/s |
| `fork-3` | 1.00 GiB | 72.00 MiB | 3.23 MiB | 64.00 MiB | 307 ms | 234.5 MiB/s |

- **Stored compressed:** 35.60 MiB for 4.00 GiB logical (115.06×), or 280.00 MiB allocated data (7.87×).
- **Restore of fork-3:** 1.00 GiB in 1,633 ms (627.1 MiB/s); BLAKE3 matched the original.

## Real Virtax run

These numbers come only from GitHub Actions run [53224562634](https://github.com/Mzee04/carryout/actions/runs/53224562634) (`Real Virtax run`, 2 Jan 2027). The measured `results.json` from that run is committed at [`docs/real-virtax-results.json`](docs/real-virtax-results.json) because the Actions artifact expires. That job installed Virtax 0.1.30 on an `ubuntu-26.04` runner with official `virtax-install`, created machine `mch_9fac187670ddfab73e9e` with a 256 MiB data disk, captured two points, exported each frozen disk with `carryout export`, backed both images up, restored the second snapshot into Virtax disk `dsk_74880d8ce953a92a6f34` **in the same cluster**, and checked the restored files by SHA-256. This was not a cross-cluster restore.

The live data was only about 2–3 MB on a 256 MiB disk (2007334 B allocated on v1, 2839214 B on v2). The 509.73× logical figure comes from sparseness. The allocated-data figure is **4.60×**.

`carryout export` copied each frozen disk, attached that copy **unmounted** to a helper machine (`--block data=DISK` with no mount path), and streamed the raw block device. An earlier passing run, [53191890823](https://github.com/Mzee04/carryout/actions/runs/53191890823), exported by mounting the copy at `/export`; those older figures are superseded by the run above.

Runner facts from that job:

- Image: Ubuntu 26.04.1 LTS, image `20261220.41.1`
- Kernel: `7.0.0-1024-azure`
- `/dev/kvm`: present
- CPUs / memory: 4 vCPUs, 15 GiB RAM
- Disk before the job: 85 GiB free of 145 GiB
- Virtax: release 0.1.30, cluster build `dba406df9d07b3d9`, rules 16

Carryout recorded these backup stats. Throughput is the snapshot's logical size divided by backup duration, so it includes sparse holes.

| Snapshot | Logical | Allocated data | New compressed | Deduped raw | Dedupe ratio | Time | Logical throughput |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `carryout-v1` | 268435456 B | 2007334 B | 526450 B | 0 B | 1.0 | 175 ms | 1462.9 MiB/s |
| `carryout-v2` | 268435456 B | 2839214 B | 526794 B | 696614 B | 1.325 | 176 ms | 1454.5 MiB/s |

Repository totals after both snapshots:

- **Stored compressed:** 1053244 B for 4846548 B allocated data (**4.60×**), or 536870912 B logical (509.73×, mostly sparse holes)
- **Unique chunks:** 24
- **Virtax restore of `carryout-v2`:** 268435456 B streamed in 4952 ms (51.7 MiB/s) into a second disk
- **SHA-256 of restored `/data/payload.txt`, `/data/marker.txt`, and `/data/blob.bin`:** matched the live v2 files
- **Local restore of `carryout-v2`:** matched the exported v2 image byte for byte

The restore used a public Cloudflare quick-tunnel URL because Virtax `disk from-url` fetches only public addresses, and the runner's card address is private (`10.1.0.234`).

## Honest limits

1. **Live cluster coverage is the Real Virtax run above.** That run used a 256 MiB data disk on one GitHub-hosted runner and restored into the same cluster. Local CI still runs the unit tests, demo, and a small synthetic benchmark.
2. **Export uses a helper machine.** Virtax still has no disk-download API. `carryout export` copies the frozen disk and reads the unmounted copy from a helper machine. Backup still checks size, not content identity, against the point.
3. **Restored disks only.** Virtax ```disk from-url``` creates a raw block disk. Carryout keeps source metadata (machine kind, CPUs, memory, labels, tags, block name) in its manifest, but does not recreate the machine, restore memory, or write OCI boot metadata. A restored OCI disk therefore cannot be assumed to boot as an ```oci``` machine; use a restored ```efi``` image to boot, or attach the disk as data.
4. **Public restore URL.** Virtax workers fetch ```from-url``` images only from public addresses. Carryout rejects obvious local and private addresses and ```localhost``` names before calling Virtax; DNS names are checked by Virtax itself.
5. **No encryption.** Chunks are compressed, not encrypted. Manifests also store source paths and hook commands, so do not put secrets in hook commands. New repositories, chunk files, and restored files are created with owner-only permissions on Unix; existing repository directory permissions are not changed. Encrypt offsite storage separately.
6. **No retention or cleanup.** Carryout cannot delete old snapshots or remove unused chunks.
7. **Interrupted hooks.** Unquiesce runs after ordinary errors, hook timeouts, SIGINT, and SIGTERM. It is not guaranteed if Carryout is killed with SIGKILL or the host fails.
8. **Concurrent changes.** Carryout rejects a regular input file if its size or modification time changes during backup. Still, supply a frozen disk or an image that nothing else writes to; changes to a block device are not detected.
9. **Captured points remain in Virtax.** Carryout does not remove the points it captures, and a failed import can leave a failed disk in the target cluster. Remove unneeded ones with ```vx```.

## CI

GitHub Actions (```.github/workflows/ci.yml```) runs on ```ubuntu-26.04``` for pushes to ```main``` and pull requests: ```cargo fmt --all -- --check```, ```cargo clippy --workspace --all-targets -- -D warnings```, ```cargo test --workspace```, a 64 MiB ```demo```, and a small ```bench```.

The separate [Real Virtax run](.github/workflows/real-virtax.yml) workflow runs on ```workflow_dispatch```, pushes to ```main```, and pull requests. It installs Virtax on the runner and uploads logs plus ```results.json``` as artifacts.

## License

MIT — see [LICENSE](LICENSE).
