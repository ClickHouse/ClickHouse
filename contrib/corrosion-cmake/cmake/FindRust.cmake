# `Corrosion.cmake` calls `find_package(Rust)` again after `find_rust` has found Rust in the same directory scope.
# The `FindRust.cmake` of Corrosion repeats all its work every time: `rustc --version` for every installed rustup
# toolchain, `rustup show`, `rustup target list`, `cargo --version` and so on. Reuse the result of the first call.
if (Rust_FOUND AND TARGET Rust::Rustc)
    return()
endif()

include("${ClickHouse_SOURCE_DIR}/contrib/corrosion/cmake/FindRust.cmake")
