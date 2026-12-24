//! The disks under test, in ONE place so the harness can later be pointed at other caches
//! (e.g. the Cloud `DistributedCache`) by editing only this file.
//!
//! - `p13_plain`: an ordinary local disk, the reference (no object storage, no cache).
//! - `p13_blob`: object storage of type `local_blob_storage` under the server directory.
//! - `p13_c_*`: `cache` disks over `p13_blob` (one over another cache disk) with different settings.

use std::path::Path;

pub const PLAIN: &str = "p13_plain";
pub const BLOB: &str = "p13_blob";

/// one cache disk: its name, the disk it wraps, and its settings (rendered into the XML as is)
pub struct CacheDisk {
    pub name: &'static str,
    pub over: &'static str,
    pub settings: &'static [(&'static str, &'static str)],
}

pub const CACHES: &[CacheDisk] = &[
    // small LRU cache: constant eviction, tiny segments, write-through cache, no background download
    CacheDisk {
        name: "p13_c_lru",
        over: BLOB,
        settings: &[
            ("max_size", "1048576"),
            ("max_file_segment_size", "65536"),
            ("boundary_alignment", "4096"),
            ("cache_policy", "LRU"),
            ("cache_on_write_operations", "1"),
            ("background_download_threads", "0"),
        ],
    },
    // SLRU with few elements and background download
    CacheDisk {
        name: "p13_c_slru",
        over: BLOB,
        settings: &[
            ("max_size", "2097152"),
            ("max_elements", "64"),
            ("max_file_segment_size", "131072"),
            ("boundary_alignment", "16384"),
            ("cache_policy", "SLRU"),
            ("slru_size_ratio", "0.5"),
            ("background_download_threads", "2"),
            ("background_download_max_file_segment_size", "32768"),
        ],
    },
    // bypass of large reads, asynchronous metadata loading
    CacheDisk {
        name: "p13_c_bypass",
        over: BLOB,
        settings: &[
            ("max_size", "8388608"),
            ("max_file_segment_size", "1048576"),
            ("boundary_alignment", "65536"),
            ("cache_policy", "LRU"),
            ("enable_bypass_cache_with_threshold", "1"),
            ("bypass_cache_threshold", "32768"),
            ("load_metadata_asynchronously", "1"),
            ("background_download_threads", "1"),
        ],
    },
    // large SLRU cache with write-through: mostly hits
    CacheDisk {
        name: "p13_c_big",
        over: BLOB,
        settings: &[
            ("max_size", "67108864"),
            ("max_file_segment_size", "2097152"),
            ("boundary_alignment", "262144"),
            ("cache_policy", "SLRU"),
            ("cache_on_write_operations", "1"),
            ("background_download_threads", "4"),
            ("reserve_granularity", "0"),
        ],
    },
    // tiny SLRU with a handful of elements and background free-space keeping
    CacheDisk {
        name: "p13_c_tiny",
        over: BLOB,
        settings: &[
            ("max_size", "262144"),
            ("max_elements", "8"),
            ("max_file_segment_size", "32768"),
            ("boundary_alignment", "4096"),
            ("cache_policy", "SLRU"),
            ("slru_size_ratio", "0.5"),
            ("cache_on_write_operations", "1"),
            ("background_download_threads", "1"),
            ("keep_free_space_size_ratio", "0.25"),
            ("keep_free_space_elements_ratio", "0.25"),
        ],
    },
    // split cache (system/data segments)
    CacheDisk {
        name: "p13_c_split",
        over: BLOB,
        settings: &[
            ("max_size", "2097152"),
            ("max_file_segment_size", "65536"),
            ("boundary_alignment", "4096"),
            ("cache_policy", "LRU"),
            ("use_split_cache", "1"),
            ("split_cache_ratio", "0.25"),
            ("background_download_threads", "2"),
        ],
    },
    // a cache over a cache disk (multi-layer cache, as in tests/config/config.d/storage_conf_local.xml)
    CacheDisk {
        name: "p13_c_multi",
        over: "p13_c_lru",
        settings: &[
            ("max_size", "4194304"),
            ("max_file_segment_size", "262144"),
            ("boundary_alignment", "8192"),
            ("cache_policy", "LRU"),
            ("cache_on_write_operations", "1"),
            ("background_download_threads", "2"),
        ],
    },
    // also holds the temporary data of the server (`temporary_data_in_cache`)
    CacheDisk {
        name: "p13_c_tmp",
        over: BLOB,
        settings: &[
            ("max_size", "4194304"),
            ("max_file_segment_size", "524288"),
            ("boundary_alignment", "4096"),
            ("cache_policy", "LRU"),
            ("cache_on_write_operations", "1"),
            ("background_download_threads", "1"),
        ],
    },
];

/// the cache that keeps temporary data (spilled sorts and aggregations)
pub const TMP_CACHE: &str = "p13_c_tmp";

pub fn cache_setting(c: &CacheDisk, name: &str) -> Option<&'static str> {
    c.settings.iter().find(|(k, _)| *k == name).map(|(_, v)| *v)
}

/// the caches a table on cache disk `i` goes through (top first): the cache itself and the caches below it
pub fn cache_chain(i: usize) -> Vec<&'static str> {
    let mut v = vec![CACHES[i].name];
    let mut over = CACHES[i].over;
    while let Some(c) = CACHES.iter().find(|c| c.name == over) {
        v.push(c.name);
        over = c.over;
    }
    v
}

/// `config.d` file with all disks; paths are under the server directory
pub fn config_xml(server_dir: &Path) -> String {
    let d = server_dir.display();
    let mut x = String::new();
    x.push_str("<clickhouse>\n");
    x.push_str(&format!("  <filesystem_caches_path>{d}/caches/</filesystem_caches_path>\n"));
    x.push_str("  <storage_configuration><disks>\n");
    x.push_str(&format!("    <{PLAIN}><type>local</type><path>{d}/plain/</path></{PLAIN}>\n"));
    x.push_str(&format!(
        "    <{BLOB}><type>object_storage</type><object_storage_type>local_blob_storage</object_storage_type><path>{d}/blob/</path></{BLOB}>\n"
    ));
    for c in CACHES {
        x.push_str(&format!("    <{n}><type>cache</type><disk>{o}</disk><path>{n}/</path>", n = c.name, o = c.over));
        for (k, v) in c.settings {
            x.push_str(&format!("<{k}>{v}</{k}>"));
        }
        x.push_str(&format!("</{}>\n", c.name));
    }
    x.push_str("  </disks></storage_configuration>\n");
    x.push_str(&format!("  <temporary_data_in_cache>{TMP_CACHE}</temporary_data_in_cache>\n"));
    x.push_str("</clickhouse>\n");
    x
}

/// Where a failpoint may be enabled: around a read query, or around a write (INSERT, OPTIMIZE).
#[derive(Clone, Copy, PartialEq)]
pub enum FpScope {
    Read,
    Write,
    Both,
}

/// Failpoints (src/Common/FailPoint.cpp) on the cache and object storage paths. Each one makes an
/// operation fail with an ordinary exception, slows it down, or simulates a race; none of them corrupts
/// data on purpose (`file_read_corrupt_data_without_direct_io` is excluded: it flips bytes of `.bin` files).
/// PAUSEABLE ones are excluded: they block until resumed.
pub const FAILPOINTS: &[(&str, FpScope)] = &[
    ("cache_filesystem_failure", FpScope::Both),
    ("cache_filesystem_failure_non_errno", FpScope::Both),
    ("file_cache_simulate_evicting_segment", FpScope::Read),
    ("file_cache_background_eviction_push_fail", FpScope::Both),
    ("file_cache_slru_downgrade_fail_before_finalize", FpScope::Read),
    ("file_cache_empty_key_directory_queue_memory_limit", FpScope::Both),
    ("file_cache_stall_free_space_ratio_keeping_thread", FpScope::Both),
    ("prefetched_reader_pool_failpoint", FpScope::Read),
    ("local_object_storage_slow_response", FpScope::Both),
    ("write_through_cache_fail", FpScope::Write),
    ("disk_object_storage_fail_commit_metadata_transaction", FpScope::Write),
    ("disk_object_storage_fail_precommit_metadata_transaction", FpScope::Write),
    ("local_object_storage_network_error_during_remove", FpScope::Write),
];

pub fn fps_for(scope: FpScope) -> Vec<&'static str> {
    FAILPOINTS.iter().filter(|(_, s)| *s == scope || *s == FpScope::Both).map(|(n, _)| *n).collect()
}
