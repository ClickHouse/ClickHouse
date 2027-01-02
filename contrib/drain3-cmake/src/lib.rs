//! C API of the `drain3` crate, see include/drain3.h.

use std::panic::{self, AssertUnwindSafe};
use std::ptr;
use std::slice;

use drain3::{Change, ClusterId, Config, Drain};

pub struct Drain3Miner(Drain);

/// `data` may be null when `size` is zero.
unsafe fn as_slice<'a>(data: *const u8, size: usize) -> &'a [u8] {
    if size == 0 {
        &[]
    } else {
        slice::from_raw_parts(data, size)
    }
}

/// See include/drain3.h.
#[no_mangle]
pub unsafe extern "C" fn drain3_create(
    similarity_threshold: f64,
    depth: u32,
    delimiters: *const u8,
    delimiters_size: usize,
    placeholder: *const u8,
    placeholder_size: usize,
) -> *mut Drain3Miner {
    let delimiters = as_slice(delimiters, delimiters_size);
    let placeholder = as_slice(placeholder, placeholder_size);

    let result = panic::catch_unwind(|| {
        if !delimiters.is_ascii() {
            return None;
        }
        let config = Config {
            sim_threshold: similarity_threshold,
            depth: depth as usize,
            extra_delimiters: delimiters.iter().map(|&c| char::from(c).to_string()).collect(),
            param_str: std::str::from_utf8(placeholder).ok()?.to_string(),
            ..Config::default()
        };
        Drain::new(config).ok()
    });

    match result {
        Ok(Some(drain)) => Box::into_raw(Box::new(Drain3Miner(drain))),
        _ => ptr::null_mut(),
    }
}

/// See include/drain3.h.
#[no_mangle]
pub unsafe extern "C" fn drain3_free(miner: *mut Drain3Miner) {
    if !miner.is_null() {
        drop(Box::from_raw(miner));
    }
}

/// See include/drain3.h.
#[no_mangle]
pub unsafe extern "C" fn drain3_train(
    miner: *mut Drain3Miner,
    message: *const u8,
    size: usize,
    template_changed: *mut u8,
) -> i64 {
    let drain = &mut (*miner).0;
    let message = as_slice(message, size);

    let result = panic::catch_unwind(AssertUnwindSafe(|| drain.train(&String::from_utf8_lossy(message))));

    match result {
        Ok(trained) => {
            *template_changed = u8::from(trained.change != Change::Unchanged);
            // The ids start from 1 and have no gaps, because `max_clusters` is not set.
            (trained.cluster_id.get() - 1) as i64
        }
        Err(_) => -1,
    }
}

/// See include/drain3.h.
#[no_mangle]
pub unsafe extern "C" fn drain3_get_template(
    miner: *const Drain3Miner,
    index: u64,
    data: *mut *const u8,
    size: *mut usize,
) -> i32 {
    let drain = &(*miner).0;
    match index.checked_add(1).and_then(ClusterId::new).and_then(|id| drain.cluster(id)) {
        Some(cluster) => {
            let template = cluster.template();
            *data = template.as_ptr();
            *size = template.len();
            0
        }
        None => -1,
    }
}
