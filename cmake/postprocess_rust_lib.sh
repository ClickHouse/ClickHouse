#!/usr/bin/env bash
#
# Post-process the static library (.a) of the Rust workspace in one pass:
#
# 1. Localize the C library symbols that the Rust archive defines and that ClickHouse also provides its own definitions
#    for (--localize <ref>...).
#
#    Rust static libraries bundle compiler_builtins and libm, which export standard C symbols (compiler-rt builtins like
#    __multi3/__divti3, libm functions like cbrt/sqrt, etc.) as globals. When linked before our own implementations,
#    these silently win, bypassing our -falign-functions=64, -march and other optimization flags.
#
#    Rather than a hand-maintained allowlist, we localize exactly the set of symbols that BOTH the Rust archive defines
#    as globals AND the reference libraries (libllvmlibc, compiler-rt builtins, the platform libm) define. This is
#    self-maintaining and fail-safe:
#      - A symbol is localized only when another definition exists in a library that the final binary links, so the
#        link always resolves it to that copy.
#      - Symbols Rust defines that nothing else provides (crate FFI entry points such as prql_to_sql, Rust runtime
#        helpers, and even libm functions absent from these references) are never in the intersection and are left
#        untouched.
#    Functions like memcpy/memset appear only as undefined references in the Rust archives, so they resolve from our
#    implementations at link time anyway and need no localization here.
#
#    The symbols are localized in the members of the archive, before the partial link of step 2, so that the Rust
#    code calls the copies of ClickHouse too.
#
# 2. Strip the internal symbols (--strip <ld>): partial-link all members into one object (which resolves the internal
#    cross-references), localize the Rust symbols - legacy mangling (`_ZN...17h<hash>E`, the standard library) and v0
#    (`_R...`, our crates), which C++ calls none of - and the strong globals of the objects built neither by rustc nor
#    by `cxx`: the C libraries that `-sys` crates compile and bundle (`ring`, Oniguruma, ...), and those of
#    `compiler_builtins`. ClickHouse links its own copies of many of them, and in the one object of the partial link
#    each is a duplicate definition, not an archive member the linker leaves unpulled. Then drop the symbols not
#    needed for relocations and repackage the object as an archive.
#
#    This dramatically reduces symbol table bloat from Rust libraries like prqlc, whose parser combinator (chumsky)
#    generates deeply nested generic types with very long symbol names.
#
# Both steps also drop .llvm_addrsig: objcopy (and ld -r) leave its sh_link at 0, and lld --icf=safe then warns that it
# ignores it (an error with --fatal-warnings). Without the table lld treats these objects conservatively, as it does
# when it ignores the table.
#
# The result depends only on the input archive, the defined globals of the reference libraries, the tools and this
# script, and is deterministic. With --cache-dir, it is kept there under a hash of all of them, so another build
# directory (or a CI run that restores the directory) with the same Rust library gets it without redoing the work.
#
# When the inputs have not changed since the script last wrote <output.a> in this build directory, it leaves the output
# untouched, so nothing is relinked.
#
# Usage: postprocess_rust_lib.sh <input.a> <output.a> <ar> <objcopy> <nm> [--strip <ld>] [--cache-dir <dir>]
#            [--localize <ref>...]
#
# <ref>... are the reference libraries whose defined symbols determine what to localize: libllvmlibc and
# clang_rt_builtins (ClickHouse-built static archives) and the platform libm (a sysroot/toolchain static archive or
# shared object).
#
# The ar/objcopy/nm/ld tools must come from a compatible LLVM toolchain (llvm-ar, llvm-objcopy, llvm-nm, ld.lld) to
# avoid LLVM version mismatches with Rust-compiled code. CMake resolves them and passes the full paths.
#
# Note on I/O: replacing an existing file by a rename makes ext4 (auto_da_alloc) write the new file to disk at once,
# which takes seconds for these hundreds of MiB on a busy disk. So every file is written under a new name, and the
# output is removed before the new one is renamed into place.

set -eu
# Bytewise ordering for sort, comm and globs: the order of the objects in the partial link is part of the result.
export LC_ALL=C

usage() {
    echo "Usage: $0 <input.a> <output.a> <ar> <objcopy> <nm> [--strip <ld>] [--cache-dir <dir>] [--localize <ref>...]" >&2
    exit 1
}

[ "$#" -ge 5 ] || usage
INPUT="$1"
OUTPUT="$2"
AR="$3"
OBJCOPY="$4"
NM="$5"
shift 5
LD=""
CACHE_DIR=""
REF_LIBS=()
LOCALIZE=0
while [ "$#" -gt 0 ]; do
    case "$1" in
        --strip) [ "$#" -ge 2 ] || usage; LD="$2"; shift 2 ;;
        --cache-dir) [ "$#" -ge 2 ] || usage; CACHE_DIR="$2"; shift 2 ;;
        --localize) LOCALIZE=1; shift; REF_LIBS=("$@"); break ;;
        *) usage ;;
    esac
done

if [ ! -f "$INPUT" ]; then
    echo "Error: Rust library not found: $INPUT" >&2
    exit 1
fi
INPUT=$(realpath "$INPUT")
if [ "$LOCALIZE" = 1 ] && [ "${#REF_LIBS[@]}" -eq 0 ]; then
    echo "Error: no reference libraries given; cannot decide which symbols to localize" >&2
    exit 1
fi
for ref in "${REF_LIBS[@]}"; do
    if [ ! -f "$ref" ]; then
        echo "Error: reference library not found: $ref" >&2
        exit 1
    fi
done

SELF="${BASH_SOURCE[0]}"
TOOLS=("$AR" "$OBJCOPY" "$NM")
[ -n "$LD" ] && TOOLS+=("$LD")

# Fast path: nothing changed since the last run in this build directory. The signature covers the files by path, size,
# modification time and inode, and the arguments.
STAMP="$OUTPUT.stamp"
signature() {
    printf '%s\n' "$@"
    stat -L -c '%n %s %Y %i' "$INPUT" "$SELF" "${TOOLS[@]}" "${REF_LIBS[@]}"
}
SIGNATURE=$(signature "$OUTPUT" "$LD" "$LOCALIZE")
if [ -f "$OUTPUT" ] && [ -f "$STAMP" ] && [ "$(cat "$STAMP")" = "$SIGNATURE" ]; then
    exit 0
fi

OUTPUT_DIR=$(dirname "$OUTPUT")
mkdir -p "$OUTPUT_DIR"
WORK_DIR=$(mktemp -d)
cleanup() { rm -rf "$WORK_DIR"; rm -f "$OUTPUT.tmp.$$"; }
trap cleanup EXIT

# Install a finished file as the output: under a new name, see the note on I/O.
install_output() {
    rm -f "$OUTPUT" "$STAMP"
    mv "$1" "$OUTPUT"
    printf '%s\n' "$SIGNATURE" > "$STAMP"
}

# Print the names of all globally-defined symbols in a library. Handles both static archives (plain nm) and shared
# objects (nm -D reads the dynamic symbol table of an otherwise-stripped .so); the union covers either kind. Glibc
# version suffixes such as @@GLIBC_2.27 are stripped so names compare against the Rust archive. nm may print per-member
# errors for non-ELF members (debug metadata, linker scripts); those are non-fatal as long as one member is read.
# T/D/B/C/W/V are the defined globals and i is an IFUNC (glibc resolves ceil, rint, trunc, ... this way); undefined (U)
# and local (lowercase) are excluded. Under ThinLTO the reference archives contain LLVM bitcode members, for which
# llvm-nm prints dashes instead of a hex address; accept both, otherwise the reference set comes out empty and nothing
# is localized (this is how the Rust cbrt shadowed the llvm-libc one in release builds, which set ENABLE_THINLTO).
defined_globals() {
    { "$NM" "$1" 2>/dev/null; "$NM" -D "$1" 2>/dev/null; } \
        | grep -E '^([0-9a-f]+|-+) [TDBCWVi] ' \
        | awk '{print $3}' \
        | sed 's/@.*//'
}

# Start reading the input at once. The partial link needs the members extracted; the hash goes into the cache key.
if [ -n "$LD" ]; then
    mkdir "$WORK_DIR/objs"
    "$AR" x --output="$WORK_DIR/objs" "$INPUT" &
    EXTRACT_PID=$!
fi
if [ -n "$CACHE_DIR" ]; then
    sha256sum < "$INPUT" > "$WORK_DIR/input.sha256" &
    HASH_PID=$!
fi

# Defined globals from our own reference libraries: the set we are allowed to localize in the Rust archive.
: > "$WORK_DIR/ref_syms.txt"
if [ "$LOCALIZE" = 1 ]; then
    REF_PIDS=()
    for ref in "${REF_LIBS[@]}"; do
        defined_globals "$ref" > "$WORK_DIR/ref.${#REF_PIDS[@]}" &
        REF_PIDS+=($!)
    done
    for pid in "${REF_PIDS[@]}"; do
        wait "$pid"
    done
    cat "$WORK_DIR"/ref.* | sort -u > "$WORK_DIR/ref_syms.txt"
    if [ ! -s "$WORK_DIR/ref_syms.txt" ]; then
        echo "Error: reference libraries produced no symbols; cannot localize Rust C symbols" >&2
        exit 1
    fi
fi

# The cache key: everything the result depends on.
KEY=""
if [ -n "$CACHE_DIR" ]; then
    wait "$HASH_PID"
    KEY=$({
        echo "postprocess_rust_lib v1 strip=${LD:+1} localize=$LOCALIZE"
        sha256sum < "$SELF"
        for tool in "${TOOLS[@]}"; do
            "$tool" --version 2>&1 | head -n 5
            sha256sum < "$(realpath "$tool")"
        done
        echo "reference symbols:"
        sha256sum < "$WORK_DIR/ref_syms.txt"
        echo "input:"
        cat "$WORK_DIR/input.sha256"
    } | sha256sum | cut -c1-40)
    CACHED="$CACHE_DIR/$KEY.a"
    if [ -f "$CACHED" ]; then
        # Use the cached result: a hard link if possible, nothing ever writes to these files in place. When another build
        # evicted it meanwhile, continue without it, with the extraction still running.
        if ln -f "$CACHED" "$OUTPUT.tmp.$$" 2>/dev/null || cp "$CACHED" "$OUTPUT.tmp.$$" 2>/dev/null; then
            if [ -n "$LD" ]; then
                kill "$EXTRACT_PID" 2>/dev/null || true
                wait "$EXTRACT_PID" 2>/dev/null || true
            fi
            touch "$CACHED" 2>/dev/null || true
            install_output "$OUTPUT.tmp.$$"
            exit 0
        fi
    fi
fi

# The defined globals of every member of the Rust archive, as `<member> <name> <type>`, read once for both steps.
# `-g --defined-only` gives the same set of globals as the filter of defined_globals: it lacks only local IFUNCs, which
# are local anyway. With the members extracted, nm reads them in parallel.
if [ -n "$LD" ]; then
    wait "$EXTRACT_PID"
    # Every nm writes its own file: the output of parallel writers to one pipe would interleave.
    mkdir "$WORK_DIR/nm"
    (cd "$WORK_DIR/objs" && find . -maxdepth 1 -name '*.o' -printf '%f\n' | sort \
        | xargs -d '\n' -r -n 32 -P 8 sh -c 'exec "$0" -A -P -g --defined-only "$@" > "../nm/$$" 2>/dev/null' "$NM")
    cat "$WORK_DIR"/nm/* \
        | awk '{ i = index($0, ": "); if (i == 0) next; n = split(substr($0, i + 2), f, " ");
                 if (n >= 2) print substr($0, 1, i - 1), f[1], f[2] }' > "$WORK_DIR/members.txt"
else
    "$NM" -A -P -g --defined-only "$INPUT" 2>/dev/null \
        | awk -v prefix="$INPUT[" '
            index($0, prefix) == 1 {
                rest = substr($0, length(prefix) + 1)
                end = index(rest, "]: ")
                if (end == 0) next
                n = split(substr(rest, end + 3), f, " ")
                if (n >= 2) print substr(rest, 1, end - 1), f[1], f[2]
            }' > "$WORK_DIR/members.txt"
fi
if [ ! -s "$WORK_DIR/members.txt" ]; then
    echo "Error: $NM produced no symbols for $INPUT; cannot post-process it" >&2
    exit 1
fi

# Localize the intersection: symbols the Rust archive defines that we also define.
: > "$WORK_DIR/localize.txt"
if [ "$LOCALIZE" = 1 ]; then
    awk '$3 ~ /^[TDBCWVi]$/ { sub(/@.*/, "", $2); print $2 }' "$WORK_DIR/members.txt" | sort -u > "$WORK_DIR/rust_syms.txt"
    comm -12 "$WORK_DIR/rust_syms.txt" "$WORK_DIR/ref_syms.txt" > "$WORK_DIR/localize.txt"
fi

RESULT="$OUTPUT.tmp.$$"
if [ -z "$LD" ]; then
    # Localization only: rewrite the archive. Some Rust archives contain non-ELF members (e.g. debug metadata objects)
    # that make llvm-objcopy fail on the archive; then process the ELF members one by one and repack.
    if [ ! -s "$WORK_DIR/localize.txt" ]; then
        cp "$INPUT" "$RESULT"
    elif ! "$OBJCOPY" --localize-symbols="$WORK_DIR/localize.txt" --remove-section=.llvm_addrsig "$INPUT" "$RESULT" 2>/dev/null; then
        rm -f "$RESULT"
        mkdir "$WORK_DIR/objs"
        (cd "$WORK_DIR/objs" && "$AR" x "$INPUT")
        for obj in "$WORK_DIR"/objs/*.o; do
            "$OBJCOPY" --localize-symbols="$WORK_DIR/localize.txt" --remove-section=.llvm_addrsig "$obj" 2>/dev/null || true
        done
        "$AR" rcs "$RESULT" "$WORK_DIR"/objs/*.o
    fi
else
    # Localize in the members that define a symbol to localize (in the others it is not defined, so there is nothing to
    # localize), in parallel. The partial link drops .llvm_addrsig of all of them.
    if [ -s "$WORK_DIR/localize.txt" ]; then
        awk 'NR == FNR { loc[$1] = 1; next } ($2 in loc) { print $1 }' "$WORK_DIR/localize.txt" "$WORK_DIR/members.txt" \
            | sort -u > "$WORK_DIR/localize_members.txt"
        while IFS= read -r member; do
            "$OBJCOPY" --localize-symbols="$WORK_DIR/localize.txt" --remove-section=.llvm_addrsig \
                "$WORK_DIR/objs/$member" "$WORK_DIR/objs/$member.localized" &
        done < "$WORK_DIR/localize_members.txt"
        wait
        while IFS= read -r member; do
            mv "$WORK_DIR/objs/$member.localized" "$WORK_DIR/objs/$member"
        done < "$WORK_DIR/localize_members.txt"
    fi

    # The strong globals of the bundled C libraries and of `compiler_builtins`. The objects of rustc are `*.rcgu.o`;
    # those of `cxx` are its runtime, `<hash>-cxx.o`, and the bridges, `<hash>-<file>.rs.o`, which define the C++ entry
    # points (the `cc` crate prefixes the name of every object with a hash). The symbols localized above are local now.
    # The first file is told by its name: `NR == FNR` would hold for the whole second file when the first is empty.
    { awk 'FILENAME == ARGV[1] { loc[$1] = 1; next }
        $1 ~ /\.o$/ && ($1 ~ /^compiler_builtins-.*\.rcgu\.o$/ || $1 !~ /(\.rcgu\.o|\.rs\.o|-cxx\.o)$/) \
            && $3 !~ /^[VvWw]$/ && !($2 in loc) { print $2 }' \
        "$WORK_DIR/localize.txt" "$WORK_DIR/members.txt" > "$WORK_DIR/bundled.txt"; } &
    BUNDLED_PID=$!

    # Partial link: combine all objects into one, resolving internal cross-references.
    "$LD" -r -o "$WORK_DIR/combined.o" "$WORK_DIR"/objs/*.o
    rm -rf "$WORK_DIR/objs"
    wait "$BUNDLED_PID"

    # Localize the Rust symbols and the bundled ones, then strip the unneeded locals.
    "$OBJCOPY" --wildcard --localize-symbol='_ZN*17h????????????????E*' --localize-symbol='_R[0-9A-Z]*' \
        --localize-symbols="$WORK_DIR/bundled.txt" \
        --strip-unneeded --remove-section=.llvm_addrsig "$WORK_DIR/combined.o" "$WORK_DIR/stripped.o"
    rm -f "$WORK_DIR/combined.o"

    "$AR" rcs "$RESULT" "$WORK_DIR/stripped.o"
fi

# Keep the result in the cache: under a temporary name, then linked into place, so that concurrent builds never see a
# partial file. Keep the most recently used entries only.
if [ -n "$KEY" ] && mkdir -p "$CACHE_DIR" 2>/dev/null; then
    # A hard link when the cache is on the same file system: nothing writes to these files in place.
    if ln "$RESULT" "$CACHED.tmp.$$" 2>/dev/null || cp "$RESULT" "$CACHED.tmp.$$" 2>/dev/null; then
        ln "$CACHED.tmp.$$" "$CACHED" 2>/dev/null || true
    fi
    rm -f "$CACHED.tmp.$$"
    # Names relative to the cache directory, which have no whitespace for xargs to split at, unlike the directory.
    (cd "$CACHE_DIR" && ls -t -- *.a 2>/dev/null | tail -n +"$((${RUST_POSTPROCESS_CACHE_ENTRIES:-4} + 1))" | xargs -r rm -f --)
fi

install_output "$RESULT"
