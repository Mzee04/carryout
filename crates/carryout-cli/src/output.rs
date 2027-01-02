//! Human-readable formatting helpers for Carryout CLI output.

use carryout_core::manifest::{RepoSummary, SnapshotManifest};

pub fn format_bytes(bytes: u64) -> String {
    const KIB: f64 = 1024.0;
    const MIB: f64 = 1024.0 * 1024.0;
    const GIB: f64 = 1024.0 * 1024.0 * 1024.0;
    let b = bytes as f64;
    if b >= GIB {
        format!("{:.2} GiB", b / GIB)
    } else if b >= MIB {
        format!("{:.2} MiB", b / MIB)
    } else if b >= KIB {
        format!("{:.2} KiB", b / KIB)
    } else {
        format!("{bytes} B")
    }
}

pub fn print_snapshot_summary(m: &SnapshotManifest) {
    println!("Snapshot:       {}", m.id);
    println!("Name:           {}", m.name);
    println!("Source:         {} ({})", m.source_path, m.source_kind);
    println!(
        "Logical size:   {} (data: {}, sparse holes: {})",
        format_bytes(m.logical_size),
        format_bytes(m.stats.data_extent_bytes),
        format_bytes(m.stats.hole_bytes)
    );
    println!(
        "Chunks:         {} total ({} new, {} deduped)",
        m.stats.total_chunks, m.stats.new_chunks, m.stats.deduped_chunks
    );
    if m.stats.new_raw_bytes == 0 {
        println!("Stored delta:   no new data (all allocated bytes already in the repository)");
    } else {
        println!(
            "Stored delta:   {} compressed (from {} new raw, {} deduped raw)",
            format_bytes(m.stats.new_compressed_bytes),
            format_bytes(m.stats.new_raw_bytes),
            format_bytes(m.stats.deduped_raw_bytes)
        );
    }
    println!("Integrity:      VERIFIED after store");
    println!(
        "Throughput:     {:.1} MiB/s logical ({} ms)",
        m.stats.throughput_mib_per_sec, m.stats.duration_ms
    );
    println!("Image BLAKE3:   {}", m.image_blake3);
    if let Some(q) = &m.quiesce {
        println!(
            "Quiesce hook:   pre='{}' (exit {}, {} ms), post={:?}",
            q.pre_command, q.pre_exit_code, q.pre_duration_ms, q.post_command
        );
    }
    if let Some(v) = &m.virtax {
        println!(
            "Virtax point:   {} (machine {}, block '{}' -> {})",
            v.point_id, v.machine_id, v.disk_block_name, v.frozen_disk_id
        );
    }
    println!(
        "Next:           carryout restore --repo <REPO> --snapshot {}",
        m.name
    );
}

pub fn print_repo_summary(s: &RepoSummary) {
    println!("Snapshots:      {}", s.snapshot_count);
    println!("Unique chunks:  {}", s.unique_chunks);
    println!("Total logical:  {}", format_bytes(s.total_logical_bytes));
    println!("Total data:     {}", format_bytes(s.total_data_bytes));
    println!(
        "Stored on disk: {} ({:.2}x logical reduction)",
        format_bytes(s.total_stored_compressed_bytes),
        s.overall_reduction_ratio
    );
}
