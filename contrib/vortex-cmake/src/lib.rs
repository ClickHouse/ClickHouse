//! C bindings over the `vortex` crate for ClickHouse's `Vortex` input and output formats.
//! Scans export ClickHouse columns. Reads and writes are delegated back
//! through callbacks, so a file is always accessed through ClickHouse's own buffers - local disk,
//! S3, HTTP - with their throttling and accounting.
//!
//! Nothing here owns a thread. An `FFI_VortexRuntime` is two queues of pending work plus a way to
//! report that something became runnable; who runs it, when, and on how many threads is the
//! caller's decision, and the two queues can go to different thread pools. Without a notification
//! callback the runtime only advances on the thread already inside a call, which is enough for
//! opening a file and for writing one; a writer given a runtime with a callback compresses on the
//! caller's threads as well.
//!
//! Anything that can fail takes a `char ** error`. On failure it points at a message the caller has
//! to release with `vortex_ffi_free_string`.

// The handle and value types spell out that they live on the C boundary, the way `FFI_ArrowSchema`
// and `FFI_ArrowArray` do in the signatures right next to them.
#![allow(non_camel_case_types)]
// The expression builders are called through function pointers, which Clang CFI checks against the C type.
#![feature(cfi_encoding)]

// cbindgen writes the functions of these modules to `include/vortex_ffi.h` in this order, after those of this file.
pub mod exporter;
pub mod expr;
pub mod runtime;
pub mod scan;
pub mod writer;

mod session;

#[cfg(test)]
mod tests;

use std::any::Any;
use std::ffi::{c_char, CString};
use std::panic::{catch_unwind, AssertUnwindSafe};

use runtime::DropDeferredOnExit;

unsafe fn set_error(error: *mut *mut c_char, message: String) {
    if error.is_null() {
        return;
    }
    let message = CString::new(message.replace('\0', " "))
        .unwrap_or_else(|_| CString::new("invalid error message").expect("valid literal"));
    unsafe {
        *error = message.into_raw();
    }
}

fn panic_message(panic: &(dyn Any + Send)) -> String {
    let message = panic
        .downcast_ref::<&str>()
        .map(|s| s.to_string())
        .or_else(|| panic.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "unknown panic".to_string());
    format!("panic: {message}")
}

/// Runs `f` and turns anything that goes wrong, an error or a panic, into a message in `error` and
/// a return of `on_error`.
unsafe fn ffi_wrap<T, F>(error: *mut *mut c_char, on_error: T, f: F) -> T
where
    F: FnOnce() -> Result<T, String>,
{
    let _drop_deferred = DropDeferredOnExit;
    match catch_unwind(AssertUnwindSafe(f)) {
        Ok(Ok(value)) => value,
        Ok(Err(message)) => {
            unsafe { set_error(error, message) };
            on_error
        }
        Err(panic) => {
            unsafe { set_error(error, panic_message(panic.as_ref())) };
            on_error
        }
    }
}

/// Frees a string returned by this library, such as an error message.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_free_string(string: *mut c_char) {
    if !string.is_null() {
        unsafe { drop(CString::from_raw(string)) };
    }
}

#[no_mangle]
pub extern "C" fn vortex_ffi_version() -> *const c_char {
    concat!(env!("VORTEX_CRATE_VERSION"), "\0").as_ptr().cast()
}
