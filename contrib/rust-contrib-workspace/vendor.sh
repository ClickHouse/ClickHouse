#!/usr/bin/env bash

set -e

# std is required for sanitizers builds
# and we need to match toolchain version for std (to vendor proper dependencies)
TOOLCHAIN=nightly-2026-11-02
function cargo() { rustup run "$TOOLCHAIN" cargo "$@"; }
function rustc() { rustup run "$TOOLCHAIN" rustc "$@"; }
rustup component add --toolchain "$TOOLCHAIN" rust-src

CH_TOP_DIR=$(git rev-parse --show-toplevel)

cd "$CH_TOP_DIR/contrib/rust-contrib-workspace" || exit 1
# The workspace root is `contrib/Cargo.toml`, and its `Cargo.lock` is `contrib/Cargo.lock`.
# Update the Cargo.lock file only for changes of the manifests; to upgrade a dependency, run `cargo update -p <crate>` first
cargo update --workspace

#
# Generate the vendor dir:
#

# Clean the vendor repo
rm -rf "${CH_TOP_DIR:?}"/contrib/rust_vendor/*

cd "$CH_TOP_DIR"/contrib/rust-contrib-workspace || exit 1
cargo vendor --no-delete --locked --versioned-dirs --manifest-path Cargo.toml "$CH_TOP_DIR"/contrib/rust_vendor

#
# Handle extra dependencies that is now outside of workspace:
#

# delta-lake: cbindgen in its build script runs cargo metadata over its own workspace
cd "$CH_TOP_DIR"/contrib/delta-kernel-rs || exit 1
cargo vendor --no-delete --locked --versioned-dirs --manifest-path Cargo.toml "$CH_TOP_DIR"/contrib/rust_vendor

# Just in case
cd "$CH_TOP_DIR"/contrib/rust-contrib-workspace

# Standard library deps
RUSTC_ROOT=$(rustc --print=sysroot)
cargo vendor --no-delete --locked --versioned-dirs --manifest-path "$RUSTC_ROOT"/lib/rustlib/src/rust/library/std/Cargo.toml "$CH_TOP_DIR"/contrib/rust_vendor
cargo vendor --no-delete --locked --versioned-dirs --manifest-path "$RUSTC_ROOT"/lib/rustlib/src/rust/library/test/Cargo.toml "$CH_TOP_DIR"/contrib/rust_vendor

# Now let's remove windows crates - we don't support windows.
#
# Note, there is also cargo vendor-filterer that supports --platform, but it cannot be used due to:
# - it does not support --no-delete (and refuses to run on non-empty directory)
# - missing --locked
#
# Refs: https://github.com/rust-lang/cargo/issues/7058
rm -fr "$CH_TOP_DIR"/contrib/rust_vendor/windows*/lib/*.a
rm -fr "$CH_TOP_DIR"/contrib/rust_vendor/winapi*/lib/*.a
rm -fr "$CH_TOP_DIR"/contrib/rust_vendor/winapi*/lib/*.lib
rm -fr "$CH_TOP_DIR"/contrib/rust_vendor/windows*/lib/*.lib

# `crc-fast` (used by `object_store` for S3) declares `crate-type = ["lib", "cdylib", "staticlib"]`. Cargo builds every
# crate type of a dependency, and the shared library is linked with the default libraries of the target (`-lgcc_s`,
# `-lc`), which a cross build does not have. Only the `rlib` is used, so keep only it. Cargo verifies the files of a
# vendored crate, so `.cargo-checksum.json` gets the checksum of the new `Cargo.toml`.
for manifest in "$CH_TOP_DIR"/contrib/rust_vendor/crc-fast-*/Cargo.toml
do
    sed -i -z 's/crate-type = \[\n    "lib",\n    "cdylib",\n    "staticlib",\n\]/crate-type = ["lib"]/' "$manifest"
    if ! grep -q '^crate-type = \["lib"\]$' "$manifest"
    then
        echo "Cannot set the crate types in $manifest"
        exit 1
    fi
    checksum=$(sha256sum "$manifest" | cut -d' ' -f1)
    sed -i "s/\"Cargo.toml\":\"[0-9a-f]*\"/\"Cargo.toml\":\"$checksum\"/" "$(dirname "$manifest")/.cargo-checksum.json"
done

echo "*"
echo "* Do not forget to check contrib/corrosion-cmake/config.toml.in"
echo "* You need to make sure that it contains everything that is printed under"
echo "      'To use vendored sources, add this to your .cargo/config.toml for this project:'"
echo "*"
