// Re-exports the enabled members, so that rustc links them, with the C functions they export, into the archive of
// this crate, the one static library of the workspace.
#[cfg(feature = "chdig")]
pub use _ch_rust_chdig;
#[cfg(feature = "delta_kernel")]
pub use _ch_rust_delta_kernel;
#[cfg(feature = "lance")]
pub use _ch_rust_lance;
#[cfg(feature = "dwarf")]
pub use _ch_rust_dwarf;
#[cfg(feature = "pco")]
pub use _ch_rust_pco;
#[cfg(feature = "polyglot")]
pub use _ch_rust_polyglot;
#[cfg(feature = "prql")]
pub use _ch_rust_prql;
#[cfg(feature = "vortex")]
pub use _ch_rust_vortex;
#[cfg(feature = "wasmtime")]
pub use _ch_rust_wasmtime;

/// Makes every panic of the Rust code abort the process, as `libfuzzer-sys` does for the fuzz targets of Rust crates.
/// The C functions of the members catch panics and return them as errors, and a fuzzer does not report errors. Only the
/// fuzzers call it.
#[no_mangle]
pub extern "C" fn ch_rust_abort_on_panic() {
    let default_hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        default_hook(info);
        std::process::abort();
    }));
}
