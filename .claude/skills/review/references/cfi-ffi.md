# Function pointers between Rust and C++ under CFI

Fires when the diff adds or changes a function pointer that crosses between Rust and C or C++ in either direction: an `extern "C" fn` type, a struct field that holds one, a C++ function whose address is passed to Rust, or a Rust `extern "C" fn` whose address C++ calls. Also fires on a submodule bump of a Rust crate (`contrib/delta-kernel-rs` and the other crates under `rust/` and `contrib/`): read its commit range, which is not in the PR diff.

**Why it breaks**
With CFI (`ENABLE_CFI`) the Rust code is compiled with `-Zsanitizer=cfi -Zsanitizer-cfi-normalize-integers` (`contrib/corrosion-cmake/CMakeLists.txt`) and checked in the same link as the C++ code. Every indirect call checks that the type id of the callee equals the type id of the pointer type. rustc derives the id of a Rust signature, and clang the id of the C++ function, each from its own encoding of the types, and the two encodings differ for some types. A difference traps at the first call (`SIGTRAP` on aarch64, `SIGILL` on x86-64): the server dies. A build without CFI runs the same code without any error, so only CI jobs on a CFI build show it.

**Encodings that differ (each one crashed a CFI build)**
- A generic `#[repr(C)]` type (`EngineExecResult<T>`, `FfiSlice<T>`, `OptionalValue<T>`): rustc encodes only its name, clang adds the template arguments of the C++ declaration that cbindgen generates.
- A Rust reference `&T` or `&mut T` whose C++ declaration is a pointer.
- `NonNull<T>` (rustc encodes a pattern type) and `Option<...>`.
- A struct that is not `#[repr(C)]`: rustc encodes its crate path.
- A C++ type declared in a namespace: rustc encodes the bare name.

The safe forms are primitive integers, `bool`, raw pointers (`*const T`, `*mut T`, `*mut c_void`) to safe types, non-generic `#[repr(C)]` structs and enums declared in the global namespace of the C++ header, and function pointers whose own signatures follow the same rules.

**What to check**
For each such function pointer type, compare every parameter and the return type of the Rust declaration with the C++ declaration of each function stored in it or passed to it, recursively through function pointer parameters (a callback that receives another callback, such as a `push` into a sink). The fixes in the fork of `delta-kernel-rs` (commits "use C pointer types in callback signatures for CFI" and "use pointers instead of references in callback signatures for CFI") show the usual changes: a raw pointer instead of a reference, and a non-generic `#[repr(C)]` type for each instantiation instead of a generic one.

**Severity**
A mismatch on a path that a query or a background task reaches is a **Blocker**: it crashes every CFI build at the first call. Ask for a run of a test that reaches the call on a CFI build when the PR touches such signatures.
