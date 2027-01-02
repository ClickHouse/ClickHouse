"""The writable part of the image of a ClickHouse binary: the sections `.data` and `.bss`."""

import os
import re
import shutil
import subprocess

SECTIONS = (".data", ".bss")


def tool(name):
    """Finds an LLVM tool: `LLVM_BIN_DIR`, then `PATH`, then the versioned names."""
    directory = os.environ.get("LLVM_BIN_DIR")
    if directory:
        return os.path.join(directory, name)
    for candidate in [name] + [f"{name}-{version}" for version in range(30, 15, -1)]:
        path = shutil.which(candidate)
        if path:
            return path
    raise RuntimeError(f"{name} is not found, set LLVM_BIN_DIR")


class Image:
    def __init__(self, binary):
        self.binary = binary
        self.sections = {}
        output = subprocess.check_output(
            [tool("llvm-readelf"), "-S", "-W", binary], text=True
        )
        for line in output.splitlines():
            match = re.match(
                r"\s+\[\s*\d+\]\s+(\S+)\s+\S+\s+([0-9a-f]+)\s+[0-9a-f]+\s+([0-9a-f]+)",
                line,
            )
            if match:
                self.sections[match.group(1)] = (
                    int(match.group(2), 16),
                    int(match.group(3), 16),
                )
        # The sections of a snapshot, in the order of the snapshot file: (start, size, offset in the file).
        self.parts = []
        offset = 0
        for name in SECTIONS:
            if name in self.sections:
                start, size = self.sections[name]
                self.parts.append((start, size, offset))
                offset += size
        self.size = offset

    def offset(self, address):
        """The offset of a virtual address in a snapshot file, or None."""
        for start, size, offset in self.parts:
            if start <= address < start + size:
                return offset + address - start
        return None

    def data_segment(self):
        """The file offset and the virtual address of the segment that holds `.data`."""
        data_start = self.sections[".data"][0]
        output = subprocess.check_output(
            [tool("llvm-readelf"), "-l", "-W", self.binary], text=True
        )
        for line in output.splitlines():
            fields = line.split()
            if fields and fields[0] == "LOAD":
                file_offset, address, size = (
                    int(fields[1], 16),
                    int(fields[2], 16),
                    int(fields[5], 16),
                )
                if address <= data_start < address + size:
                    return file_offset, address
        raise RuntimeError("the segment of .data is not found")
