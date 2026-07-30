// Re-exports the enabled members, so that rustc links them, with the C functions they export, into the archive of
// this crate, the one static library of the workspace.
#[cfg(feature = "aho_corasick")]
pub use _ch_rust_aho_corasick;
#[cfg(feature = "chdig")]
pub use _ch_rust_chdig;
#[cfg(feature = "delta_kernel")]
pub use _ch_rust_delta_kernel;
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
