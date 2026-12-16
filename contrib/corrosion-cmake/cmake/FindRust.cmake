# `Corrosion.cmake` calls `find_package(Rust)` again after `find_rust` has found Rust in the same directory scope.
# The `FindRust.cmake` of Corrosion repeats all its work every time: `rustc --version` for every installed rustup
# toolchain, `rustup show`, `rustup target list`, `cargo --version` and so on. Reuse the result of the first call.
if (Rust_FOUND AND TARGET Rust::Rustc)
    return()
endif()

# When cross-compiling (the musl target counts), it also builds a crate with `cargo rustc` to find the native libraries
# for the host target, but nothing in Corrosion uses `Rust_CARGO_HOST_TARGET_LINK_NATIVE_LIBS` or
# `Rust_CARGO_HOST_TARGET_LINK_OPTIONS`. Defining them skips that build.
if (NOT DEFINED CACHE{Rust_CARGO_HOST_TARGET_LINK_NATIVE_LIBS})
    set(Rust_CARGO_HOST_TARGET_LINK_NATIVE_LIBS "" CACHE INTERNAL "Not used by Corrosion")
    set(Rust_CARGO_HOST_TARGET_LINK_OPTIONS "" CACHE INTERNAL "Not used by Corrosion")
endif()

include("${ClickHouse_SOURCE_DIR}/contrib/corrosion/cmake/FindRust.cmake")
