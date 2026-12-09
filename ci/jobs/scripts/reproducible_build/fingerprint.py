#!/usr/bin/env python3
"""The fingerprint of a build for the reproducibility check (see ci/jobs/reproducible_build.py).

    fingerprint.py <build directory> <output directory>

Writes, with paths relative to the build directory:
- binaries.sha256: the hashes of the binaries; the builds are reproducible if these are equal;
- sections.txt: the size and the hash of every section of the binaries, to tell what differs;
- objects.sha256: the hashes of the object files and the libraries, to tell which sources differ;
- generated.sha256: the hashes of the sources that the build generates;
- symbols.txt.zst: the names of the symbols of the stripped binary (it keeps the symbol table).
"""

import glob
import hashlib
import os
import shutil
import struct
import subprocess
import sys

BINARIES = [
    "programs/clickhouse",
    "programs/clickhouse-stripped",
    "programs/self-extracting/clickhouse",
]
ELF_BINARIES = BINARIES[:2]
OBJECT_SUFFIXES = (".o", ".a")
GENERATED_SUFFIXES = (".h", ".hpp", ".c", ".cc", ".cpp", ".cxx", ".inc", ".def", ".rs", ".S", ".s")
# Not outputs of the build: the intermediate files of Cargo (the Rust libraries are compared after it), the project
# that Corrosion builds during the configuration to find the libraries that Rust needs, and caches.
SKIPPED_DIRECTORIES = {"cargo", "corrosion", "thinlto-cache", "CMakeScratch"}


def sha256_of_file(path):
    digest = hashlib.sha256()
    with open(path, "rb") as f:
        while chunk := f.read(1 << 20):
            digest.update(chunk)
    return digest.hexdigest()


def elf_sections(path):
    """(name, size, sha256) of every section of a 64-bit little-endian ELF file."""
    with open(path, "rb") as f:
        header = f.read(64)
        if header[:4] != b"\x7fELF" or header[4] != 2 or header[5] != 1:
            raise ValueError(f"{path} is not a 64-bit little-endian ELF file")
        (section_offset,) = struct.unpack_from("<Q", header, 0x28)
        entry_size, count, names_index = struct.unpack_from("<HHH", header, 0x3A)
        f.seek(section_offset)
        table = f.read(entry_size * count)
        entries = []
        for i in range(count):
            name, kind, _, _, offset, size = struct.unpack_from("<IIQQQQ", table, i * entry_size)
            entries.append((name, kind, offset, size))
        _, _, names_offset, names_size = entries[names_index]
        f.seek(names_offset)
        names = f.read(names_size)
        result = []
        for name, kind, offset, size in entries:
            section_name = names[name : names.index(b"\0", name)].decode()
            digest = hashlib.sha256()
            if kind != 8:  # SHT_NOBITS has no data in the file
                f.seek(offset)
                remaining = size
                while remaining:
                    chunk = f.read(min(remaining, 1 << 20))
                    digest.update(chunk)
                    remaining -= len(chunk)
            result.append((section_name, size, digest.hexdigest()))
        return result


def build_files(build_dir, suffixes):
    for root, dirs, files in os.walk(build_dir):
        dirs[:] = sorted(d for d in dirs if d not in SKIPPED_DIRECTORIES and not d.startswith("."))
        for name in sorted(files):
            if name.endswith(suffixes):
                path = os.path.join(root, name)
                yield os.path.relpath(path, build_dir), path


def find_llvm_nm():
    for candidate in ["llvm-nm", *sorted(glob.glob("/usr/bin/llvm-nm-*"), reverse=True)]:
        found = shutil.which(candidate)
        if found:
            return found
    raise RuntimeError("llvm-nm is not found")


def main():
    build_dir, output_dir = sys.argv[1], sys.argv[2]
    os.makedirs(output_dir, exist_ok=True)

    with open(os.path.join(output_dir, "binaries.sha256"), "w") as out:
        for binary in BINARIES:
            out.write(f"{sha256_of_file(os.path.join(build_dir, binary))}  {binary}\n")

    with open(os.path.join(output_dir, "sections.txt"), "w") as out:
        for binary in ELF_BINARIES:
            for name, size, digest in elf_sections(os.path.join(build_dir, binary)):
                out.write(f"{binary}\t{name}\t{size}\t{digest}\n")

    for file_name, suffixes in (("objects.sha256", OBJECT_SUFFIXES), ("generated.sha256", GENERATED_SUFFIXES)):
        with open(os.path.join(output_dir, file_name), "w") as out:
            for relative, path in build_files(build_dir, suffixes):
                if os.path.isfile(path) and not os.path.islink(path):
                    out.write(f"{sha256_of_file(path)}  {relative}\n")

    symbols = subprocess.run(
        [find_llvm_nm(), "--just-symbol-name", os.path.join(build_dir, "programs/clickhouse-stripped")],
        check=True,
        capture_output=True,
    ).stdout
    symbols = b"".join(sorted(symbols.splitlines(keepends=True)))
    subprocess.run(
        ["zstd", "-q", "-19", "-T0", "-f", "-o", os.path.join(output_dir, "symbols.txt.zst")],
        input=symbols,
        check=True,
    )


if __name__ == "__main__":
    main()
