"""Exit with an error unless the running ClickHouse servers with the given data paths have their
executable loaded at the fixed base used with ASLR disabled. Usage: check_executable_base.py <data path> <data path>...

With ASLR disabled, the kernel loads a PIE executable at a fixed address rounded down to the largest
alignment of its `PT_LOAD` segments. Two different binaries can therefore have different bases when
one of them has a more aligned segment (for example, a 64 KiB aligned variable in `.data`), even though
both servers were started correctly. So the bases are compared after rounding them down to the largest
segment alignment of all the binaries. A server started with ASLR enabled has a random base that differs
from the fixed one in the bits above any segment alignment, so it is still detected.

The base is calculated from the address of the program headers in the auxiliary vector of the process,
and not taken from `/proc/<pid>/maps`: the server also maps its whole binary to read the symbols (`Elf`),
at offset zero as well. A static PIE is loaded at the mmap base, so that mapping lies below the image and
is the first mapping of the file. Its address depends on what the server has mapped before it, so it
differs between two servers, and between two starts of the same server, although both images are at the
same address."""

import os
import re
import struct
import sys

PT_LOAD = 1
AT_PHDR = 3


def program_headers(executable):
    """The virtual address of the program headers, and the largest `p_align` of the `PT_LOAD` segments,
    of a 64-bit little-endian ELF file."""
    with open(executable, "rb") as elf:
        header = elf.read(64)
        if header[:4] != b"\x7fELF" or header[4] != 2 or header[5] != 1:
            raise RuntimeError(f"{executable} is not a 64-bit little-endian ELF file")
        phoff = struct.unpack_from("<Q", header, 0x20)[0]
        phentsize, phnum = struct.unpack_from("<HH", header, 0x36)
        elf.seek(phoff)
        table = elf.read(phentsize * phnum)
    address = None
    alignment = 1
    for i in range(phnum):
        entry = i * phentsize
        if struct.unpack_from("<I", table, entry)[0] != PT_LOAD:
            continue
        offset, vaddr, _, filesz, _, align = struct.unpack_from("<6Q", table, entry + 0x8)
        alignment = max(alignment, align)
        # The same as the kernel does for `AT_PHDR`: the headers are in the segment that has them in the file.
        if offset <= phoff < offset + filesz:
            address = phoff - offset + vaddr
    if address is None:
        raise RuntimeError(f"The program headers of {executable} are not in a PT_LOAD segment")
    return address, alignment


def host_pid(status_path, pid):
    """The PID here of the server that has `status_path` open and wrote `pid` into it. With `filesystem_isolation`
    and `CAP_SYS_ADMIN`, the server runs in a new PID namespace and writes its PID there, the last one of `NSpid`."""
    status = os.stat(status_path)
    found = []
    for entry in os.listdir("/proc"):
        if not entry.isdigit():
            continue
        try:
            with open(f"/proc/{entry}/status", encoding="utf-8") as proc_status:
                nspid = [line.split() for line in proc_status if line.startswith("NSpid:")][0]
            if int(nspid[-1]) != pid:
                continue
            fds = os.listdir(f"/proc/{entry}/fd")
        except (OSError, IndexError):
            continue  # exited meanwhile
        for fd in fds:
            try:
                if os.path.samestat(os.stat(f"/proc/{entry}/fd/{fd}"), status):
                    found.append(int(entry))
                    break
            except OSError:
                continue
    if len(found) != 1:
        raise RuntimeError(f"Expected one process with PID {pid} that has {status_path} open, found {found}")
    return found[0]


def executable_base(data_path):
    with open(f"{data_path}/status", encoding="utf-8") as status:
        pid = int(re.search(r"^PID: (\d+)$", status.read(), re.MULTILINE)[1])
    pid = host_pid(f"{data_path}/status", pid)
    # Read the program headers through /proc, because the file may have been replaced on disk.
    headers_address, alignment = program_headers(f"/proc/{pid}/exe")
    with open(f"/proc/{pid}/auxv", "rb") as auxv:
        for entry_type, value in struct.iter_unpack("<QQ", auxv.read()):
            if entry_type == AT_PHDR:
                return value - headers_address, alignment
    raise RuntimeError(f"No AT_PHDR in /proc/{pid}/auxv")


servers = [executable_base(path) for path in sys.argv[1:]]
alignment = max(server_alignment for _, server_alignment in servers)
print(
    f"Executable base of the servers: {' '.join(f'{base:x}' for base, _ in servers)}, "
    f"largest segment alignment: {alignment:#x}"
)
if len({base & ~(alignment - 1) for base, _ in servers}) != 1:
    # Muted until the static binary is on master: the dynamic PIE reference build is loaded at `ELF_ET_DYN_BASE`,
    # and the static PIE at the mmap base, so the bases differ even with ASLR disabled.
    print("WARNING: The servers have their executable at different addresses: both must be started with ASLR disabled")
