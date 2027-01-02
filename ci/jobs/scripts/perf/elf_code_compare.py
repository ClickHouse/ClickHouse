"""Read functions out of two ELF executables (aarch64 or x86-64) and tell whether a function has the same
machine code in both, apart from what legitimately depends on where the code and its targets were placed.
Used by `code_placement.py`.

No disassembler and no external tools: the symbol table gives the functions, and every address-dependent field
is checked by resolving its target on both sides to the same symbol and offset, also where the bytes of the
field are the same on both sides (the same bytes at another address, or with other data around, can lead to
another thing). A target that no symbol covers is never taken on trust: code has to be at the same distance
after a function of the same name, writable data at the same distance after a symbol of the same name, and
read-only data has to hold the same bytes (as many as the instruction reads, `UNNAMED_DATA_WINDOW` of them
when that is not known; every entry of a table of offsets into the function).

- aarch64: every instruction word is decoded as far as needed: the branches (`b`, `bl`, the conditional ones),
  `adr`, the loads of a literal, and `adrp` with the `add` or the load/store that completes the page address,
  wherever in the function it is; the offsets from the thread pointer.
- x86-64: the layout of every instruction is decoded (prefixes, opcode, ModRM, displacement, immediate; no
  operands or mnemonics). Bytes may differ only inside the 32-bit displacement of a `call`/`jmp`/`jcc` or of an
  operand relative to the instruction pointer, when the target is the same symbol and offset on both sides, or
  inside a 32-bit offset from the thread pointer that leads to the same thread-local variable.

Where an address is made of parts in different instructions (a page and its low bits, the thread pointer and an
offset from it), a field that differs is accepted only when the register is known to hold the other part on
every path that leads to the instruction. The paths are the direct branches of the function, the calls that
return, the handlers of exceptions with the calls that lead to them, which the unwind tables
(`.eh_frame_hdr`, `.eh_frame`, `.gcc_except_table`) tell, and the indirect jumps; see `follow_registers`.

The limits of that:
- The executables are taken to be position-independent: an absolute address in the code is not looked for.
- A part of an address is taken to be completed by the instructions above only: a page or the thread pointer
  that a function stores, passes on or adds to another register is not followed there. On x86-64 the thread
  pointer is known only where `mov %fs:0, %reg` loads it, and an offset from it only as a displacement, as the
  immediate of an `add`, or as a number that `mov $imm32, %reg` loads; in another form it is a number like any
  other, which has to be the same.
- A function is taken to be entered at its start, at the other symbols inside of it, at the places whose
  address it takes, by the unwinder at its handlers, and by its own indirect jumps where a straight run of
  instructions starts. A jump through a table to the middle of such a run is not seen (to take every
  instruction for a target of every indirect jump would reject 3% of the functions of a real executable); in
  code that a compiler made, a register holds the same part on every path to an instruction that uses it.
- What a field leads to is told by the symbol and the offset. The contents are compared only of read-only data:
  all of a symbol (of up to 1 MiB), and of data without a symbol what is said above, so a longer constant
  without a symbol that differs further is not told apart. The constant of an entry of `ProfileEvents` or
  `CurrentMetrics` only has to hold the number of an entry in both, as an entry added before it renumbers it.
  The distance between the rows of `ProfileEvents` of two CPUs only has to follow from the number of entries in
  both.
"""

import bisect
import mmap
import re
import struct
from collections import Counter

EM_X86_64 = 0x3E
EM_AARCH64 = 0xB7
STT_OBJECT, STT_FUNC, STT_TLS = 1, 2, 6
SHF_WRITE, SHF_ALLOC, SHF_EXECINSTR, SHF_TLS = 1, 2, 4, 0x400


class Elf:
    def __init__(self, path):
        self.path = path
        self.file = open(path, "rb")
        self.data = mmap.mmap(self.file.fileno(), 0, access=mmap.ACCESS_READ)
        d = self.data
        if d[:4] != b"\x7fELF" or d[4] != 2 or d[5] != 1:
            raise RuntimeError(f"{path} is not a 64-bit little-endian ELF file")
        self.machine = struct.unpack_from("<H", d, 0x12)[0]
        phoff, shoff = struct.unpack_from("<QQ", d, 0x20)
        phentsize, phnum, shentsize, shnum, shstrndx = struct.unpack_from("<HHHHH", d, 0x36)
        self.loads = []
        self.tls_size = 0  # distance from the start of the TLS segment to the thread pointer of x86-64
        self.tls_align = 1
        for i in range(phnum):
            p_type, p_flags, p_offset, p_vaddr, _, p_filesz, p_memsz, p_align = struct.unpack_from(
                "<IIQQQQQQ", d, phoff + i * phentsize
            )
            if p_type == 1:
                self.loads.append((p_vaddr, p_memsz, p_offset, p_filesz))
            elif p_type == 7:
                self.tls_align = max(p_align, 1)
                # The end of the segment is as far below the thread pointer as its address is above a
                # multiple of the alignment.
                self.tls_size = p_memsz + ((-p_vaddr - p_memsz) & (self.tls_align - 1))
        self.loads.sort()
        raw = [struct.unpack_from("<IIQQQQIIQQ", d, shoff + i * shentsize) for i in range(shnum)]
        names_offset = raw[shstrndx][4]
        self.sections = []  # (addr, size, name, flags, offset, type)
        symtab = None
        for name_off, sh_type, flags, addr, offset, size, link, _, _, entsize in raw:
            end = d.find(b"\0", names_offset + name_off)
            name = d[names_offset + name_off : end].decode()
            if flags & SHF_ALLOC and not flags & SHF_TLS:
                self.sections.append((addr, size, name, flags, offset, sh_type))
            if sh_type == 2:  # SHT_SYMTAB
                symtab = (offset, size, raw[link][4])
        self.sections.sort()
        self.section_addrs = [s[0] for s in self.sections]
        if symtab is None:
            raise RuntimeError(f"{path} has no symbol table")
        self.strtab = symtab[2]
        # (address, size, name offset) of functions; (address, size, name offset) of every sized symbol.
        functions, objects = [], []
        tls = []  # (offset in the TLS segment, size, name offset)
        labels = set()  # addresses of the labels in code

        def mapping(st_name):
            """Whether the name is of a mapping symbol of aarch64 (`$x`, `$d`, also with a suffix after a dot):
            it marks where code or data starts, and names nothing."""
            name = d[symtab[2] + st_name : symtab[2] + st_name + 3]
            return name[:2] in (b"$x", b"$d") and name[2:] in (b"\0", b".")

        for st_name, st_info, _, st_shndx, st_value, st_size in struct.iter_unpack(
            "<IBBHQQ", d[symtab[0] : symtab[0] + symtab[1]]
        ):
            kind = st_info & 0xF
            if not st_shndx or st_shndx >= 0xFF00:
                continue
            if kind == STT_FUNC:
                functions.append((st_value, st_size, st_name))
                objects.append((st_value, st_size, st_name))
            elif kind == STT_OBJECT:
                objects.append((st_value, st_size, st_name))
            elif kind == STT_TLS:
                if not mapping(st_name):
                    tls.append((st_value, st_size, st_name))
            elif kind == 0 and st_shndx < shnum and raw[st_shndx][2] & SHF_EXECINSTR and not mapping(st_name):
                labels.add(st_value)
        functions.sort()
        objects.sort()
        self.functions = functions
        self.function_addrs = [f[0] for f in functions]
        self.labels = sorted(labels)
        self.objects = objects
        self.object_addrs = [o[0] for o in objects]
        tls.sort()
        self.tls = tls
        self.tls_offsets = [t[0] for t in tls]
        self._by_name = None
        self._relocated = None
        self._unwind = None
        self._unwind_formats = {}
        self._thunks = {}
        self._symbols = {}
        self._constants = {}
        self.no_return = {}  # see `never_returns`

    def name(self, offset):
        start = self.strtab + offset
        return self.data[start : self.data.find(b"\0", start)].decode(errors="replace")

    def read(self, vaddr, size):
        """Bytes of the image at a virtual address, None where the file has none (`.bss`)."""
        for p_vaddr, _, p_offset, p_filesz in self.loads:
            if p_vaddr <= vaddr and vaddr + size <= p_vaddr + p_filesz:
                return self.data[p_offset + vaddr - p_vaddr : p_offset + vaddr - p_vaddr + size]
        return None

    def section(self, vaddr):
        i = bisect.bisect_right(self.section_addrs, vaddr) - 1
        if i >= 0:
            addr, size, name, flags, _, _ = self.sections[i]
            if vaddr < addr + size:
                return name, flags
        return None, 0

    def function_at(self, vaddr):
        """(start, size, [names]) of the function that covers `vaddr`, None if there is none.

        Code that no symbol covers (the compiler emits functions without a symbol, for example the thunks of
        merged functions) is a function too, as long as a function with a symbol is right before it: all the
        code from the end of that function to the next symbol, named after that function."""
        i = bisect.bisect_right(self.function_addrs, vaddr) - 1
        if i < 0:
            return None
        start = self.functions[i][0]
        # All symbols with this start address (aliases and functions folded by the linker).
        j = bisect.bisect_left(self.function_addrs, start)
        same = self.functions[j : i + 1]
        size = max(f[1] for f in same)
        if size == 0 and i + 1 < len(self.functions):
            size = self.functions[i + 1][0] - start
        names = sorted({self.name(f[2]) for f in same})
        if vaddr < start + size:
            return start, size, names
        if i + 1 == len(self.functions) or not self.section(vaddr)[1] & SHF_EXECINSTR:
            return None
        end = self.functions[i + 1][0]
        # A function that starts earlier may reach here: then this is a place inside of it without a name.
        if any(f[0] + f[1] > start + size for f in self.functions[max(j - 4, 0) : j]) or end - (start + size) > 1 << 16:
            return None
        return start + size, end - (start + size), [UNNAMED_AFTER + name for name in names]

    def target(self, vaddr):
        """What an address refers to, in a form that is the same in another build of the same code:
        ("sym", frozenset of names, offset) when a sized symbol covers it, else ("sec", section name, flags)."""
        i = bisect.bisect_right(self.object_addrs, vaddr) - 1
        for back in range(4):  # a symbol can be nested in a larger one that starts earlier
            if i - back < 0:
                break
            start, size, _ = self.objects[i - back]
            if vaddr < start + max(size, 1):
                known = self._symbols.get(start)
                if known is None:
                    j = bisect.bisect_left(self.object_addrs, start)
                    k = bisect.bisect_right(self.object_addrs, start)
                    known = frozenset(self.name(o[2]) for o in self.objects[j:k]), max(o[1] for o in self.objects[j:k])
                    self._symbols[start] = known
                return ("sym", known[0], vaddr - start, start, known[1])
        name, flags = self.section(vaddr)
        return ("sec", name, flags)

    def relocated(self, vaddr):
        """Whether the dynamic loader writes at this address (a relocation with an explicit addend)."""
        if self._relocated is None:
            self._relocated = set()
            for _, size, _, _, offset, sh_type in self.sections:
                if sh_type == 4:  # SHT_RELA
                    for r_offset, _, _ in struct.iter_unpack("<QQq", self.data[offset : offset + size - size % 24]):
                        self._relocated.add(r_offset)
        return vaddr in self._relocated

    def preceding_symbol(self, vaddr):
        """(frozenset of names, distance from its start) of the nearest symbol before an address that no symbol
        covers, if it is in the same section and not far; None otherwise. In another build of the same code,
        data without a name is at the same distance after the same symbol of its module."""
        i = bisect.bisect_right(self.object_addrs, vaddr) - 1
        if i < 0:
            return None
        start = self.objects[i][0]
        if vaddr - start > 1 << 20 or self.section(start)[0] != self.section(vaddr)[0]:
            return None
        j = bisect.bisect_left(self.object_addrs, start)
        return frozenset(self.name(o[2]) for o in self.objects[j : i + 1]), vaddr - start

    def constant(self, name):
        """The value of the read-only object of 8 bytes called `name`, None unless there is exactly one."""
        if name not in self._constants:
            needle = name.encode() + b"\0"
            start = self.strtab
            found = {o[0] for o in self.objects if o[1] == 8 and self.data[start + o[2] : start + o[2] + len(needle)] == needle}
            value = None
            if len(found) == 1:
                vaddr = found.pop()
                data = self.read(vaddr, 8)
                if data is not None and not self.section(vaddr)[1] & (SHF_WRITE | SHF_EXECINSTR):
                    value = struct.unpack("<Q", data)[0]
            self._constants[name] = value
        return self._constants[name]

    def through_thunk(self, vaddr):
        """The destination of an aarch64 range-extension thunk that starts at `vaddr`; `vaddr` itself otherwise."""
        if self.machine != EM_AARCH64:
            return vaddr
        known = self._thunks.get(vaddr)
        if known is None:
            known = self._thunks[vaddr] = self._through_thunk(vaddr)
        return known

    def _through_thunk(self, vaddr):
        for _ in range(3):
            i = bisect.bisect_left(self.function_addrs, vaddr)
            names = []
            while i < len(self.functions) and self.functions[i][0] == vaddr:
                names.append(self.name(self.functions[i][2]))
                i += 1
            if not any(name.startswith("__AArch64") and "Thunk" in name for name in names):
                return vaddr
            code = self.read(vaddr, 20)
            if code is None:
                return vaddr
            words = struct.unpack("<5I", code)
            at = vaddr
            if words[0] == 0xD503245F:  # bti c
                words = words[1:]
                at += 4
            w0, w1, w2 = words[:3]
            if w0 & 0x9F00001F == 0x90000010 and w1 & 0xFFC003FF == 0x91000210 and w2 == 0xD61F0200:
                # adrp x16, page; add x16, x16, low; br x16
                imm = sign_extend(((w0 >> 5) & 0x7FFFF) << 2 | (w0 >> 29) & 3, 21)
                vaddr = (at & ~0xFFF) + (imm << 12) + ((w1 >> 10) & 0xFFF)
            elif w0 == 0x58000050 and w1 == 0xD61F0200:  # ldr x16, [pc, #8]; br x16; .quad address
                vaddr = struct.unpack("<Q", self.read(at + 8, 8))[0]
            elif w0 >> 26 == 0b000101:  # b
                vaddr = at + sign_extend(w0 & 0x3FFFFFF, 26) * 4
            else:
                return vaddr
        return vaddr

    def _offset(self, vaddr):
        for p_vaddr, _, p_offset, p_filesz in self.loads:
            if p_vaddr <= vaddr < p_vaddr + p_filesz:
                return p_offset + vaddr - p_vaddr
        raise ValueError("not in the file")

    def _unwind_format(self, vaddr):
        """(encoding of the addresses, encoding of the pointer to the table of handlers) of the entries of
        `.eh_frame` that refer to the common entry at `vaddr`."""
        if vaddr not in self._unwind_formats:
            d = self.data
            p = self._offset(vaddr)
            length, zero, version = struct.unpack_from("<IIB", d, p)
            end = d.find(b"\0", p + 9)
            augmentation = d[p + 9 : end].decode()
            if length == 0xFFFFFFFF or zero or version not in (1, 3) or not augmentation.startswith("z"):
                raise ValueError("an entry of .eh_frame in a form that is not known")
            p = end + 1
            _, p = _uleb(d, p)
            _, p = _uleb(d, p)  # (signed, but only its length matters)
            p = p + 1 if version == 1 else _uleb(d, p)[1]
            _, p = _uleb(d, p)
            pointer = handlers = 0xFF
            for letter in augmentation[1:]:
                if letter == "R":
                    pointer = d[p]
                    p += 1
                elif letter == "L":
                    handlers = d[p]
                    p += 1
                elif letter == "P":
                    _, p = _unwind_value(d, p + 1, d[p], 0)
                elif letter not in "SBG":
                    raise ValueError("an entry of .eh_frame in a form that is not known")
            self._unwind_formats[vaddr] = pointer, handlers
        return self._unwind_formats[vaddr]

    def landing_pads(self, start, size):
        """Where the unwinder enters the function of `size` bytes that starts at `start`: {offset of a handler
        of exceptions in the function: [(first offset, end) of the code whose calls lead to it]}, from the
        unwind tables. None when that is not known: the function has no entry in them (`.eh_frame_hdr`), or
        the tables are in a form that is not read here."""
        d = self.data
        if self._unwind is None:
            self._unwind = [], []
            for addr, _, name, _, offset, _ in self.sections:
                # Version 1; the table is sorted pairs of 32-bit offsets from the section.
                if name == ".eh_frame_hdr" and d[offset : offset + 4] == b"\x01\x1b\x03\x3b":
                    count = struct.unpack_from("<I", d, offset + 8)[0]
                    table = struct.unpack_from(f"<{count * 2}i", d, offset + 12)
                    self._unwind = [addr + x for x in table[0::2]], [addr + x for x in table[1::2]]
        starts, entries = self._unwind
        i = bisect.bisect_left(starts, start)
        if i == len(starts) or starts[i] != start:
            return None
        pads = {}
        try:
            # A function can have several entries, one after another.
            while i < len(starts) and starts[i] < start + size:
                found = self._handlers(starts[i], entries[i])
                if found is None:
                    return None
                for pad, ranges in found.items():
                    pads.setdefault(pad - start, []).extend((first - start, end - start) for first, end in ranges)
                i += 1
        except (ValueError, KeyError, IndexError, struct.error):
            # A table in a form that is not read here: the handlers are not known, which accepts less.
            return None
        return pads

    def _handlers(self, begin, entry):
        """{address of a handler: [(first address, end) of the code whose calls lead to it]} of the entry of
        `.eh_frame` at `entry`, which has to be of the code that starts at `begin`; None when it is not."""
        d = self.data
        p = self._offset(entry)
        delta = entry - p
        length, common = struct.unpack_from("<II", d, p)
        if length == 0xFFFFFFFF or not common:
            return None
        pointer, handlers = self._unwind_format(entry + 4 - common)
        p += 8
        code, p = _unwind_value(d, p, pointer, p + delta)
        _, p = _unwind_value(d, p, pointer & 0x0F, 0)
        _, p = _uleb(d, p)
        if code != begin:
            return None
        if handlers == 0xFF or not _unwind_value(d, p, handlers & 0x0F, 0)[0]:
            return {}
        table, _ = _unwind_value(d, p, handlers, p + delta)
        p = self._offset(table)
        delta = table - p
        base = begin
        if d[p] != 0xFF:
            base, p = _unwind_value(d, p + 1, d[p], p + 1 + delta)
        else:
            p += 1
        if d[p] != 0xFF:
            _, p = _uleb(d, p + 1)
        else:
            p += 1
        encoding = d[p]
        if encoding & 0xF0:
            return None
        size, p = _uleb(d, p + 1)
        end = p + size
        pads = {}
        while p < end:
            first, p = _unwind_value(d, p, encoding, 0)
            length, p = _unwind_value(d, p, encoding, 0)
            pad, p = _unwind_value(d, p, encoding, 0)
            _, p = _uleb(d, p)
            if pad:
                pads.setdefault(base + pad, []).append((begin + first, begin + first + length))
        return pads

    def tls_target(self, offset):
        """(frozenset of names, offset in the variable) of the thread-local variable at an offset of the TLS segment."""
        i = bisect.bisect_right(self.tls_offsets, offset) - 1
        for back in range(4):
            if i - back < 0:
                break
            start, size, _ = self.tls[i - back]
            if offset < start + max(size, 1):
                j = bisect.bisect_left(self.tls_offsets, start)
                k = bisect.bisect_right(self.tls_offsets, start)
                return frozenset(self.name(t[2]) for t in self.tls[j:k]), offset - start
        return None

    def by_name(self, name):
        """[(start, size)] of the functions called `name`."""
        if self._by_name is None:
            index = {}
            for start, size, name_off in self.functions:
                name_ = self.name(name_off)
                index.setdefault(name_, []).append((start, size))
                normalized = normalize(name_)
                if normalized != name_ and not name_.startswith("__AArch64"):
                    index.setdefault(normalized, []).append((start, size))
            self._by_name = index
        if name.startswith(UNNAMED_AFTER):
            result = []
            for start, size in self.by_name(name[len(UNNAMED_AFTER) :]):
                function = self.function_at(start + size) if size else None
                if function is not None and function[0] == start + size and function[2][0].startswith(UNNAMED_AFTER):
                    result.append(function[:2])
            return result
        return self._by_name.get(name, []) or self._by_name.get(normalize(name), [])

    def starts_named(self, name):
        """(The starts of the functions called `name`, the starts of those called so apart from what `normalize`
        takes off a name)."""
        self.by_name(name)  # (makes the index)
        exact = {start for start, _ in self._by_name.get(name, [])}
        return exact, exact | {start for start, _ in self._by_name.get(normalize(name), [])}


# The name of the code without a symbol that follows a function is this and the name of the function.
UNNAMED_AFTER = "code without a symbol after "
_PROMOTED = re.compile(r"\.llvm\.\d+")
_THUNK = re.compile(r"^__AArch64(ADRP|AbsLong|AbsXOLong|BTI)Thunk_")


def normalize(name):
    """A name that is the same in another build of the same code: without the suffix that ThinLTO gives to a
    local symbol it promotes (a hash that changes with the other symbols of the module), and without the prefix
    of a range-extension thunk (the call then counts as a call of the function behind the thunk)."""
    return _THUNK.sub("", _PROMOTED.sub("", name))


def sign_extend(value, bits):
    return value - (1 << bits) if value & (1 << (bits - 1)) else value


def _uleb(d, p):
    """An unsigned number of variable length at `d[p]` -> (the number, the offset after it)."""
    value = shift = 0
    while True:
        byte = d[p]
        p += 1
        value |= (byte & 0x7F) << shift
        shift += 7
        if not byte & 0x80:
            return value, p


_UNWIND_FORMATS = {0x00: "<Q", 0x02: "<H", 0x03: "<I", 0x04: "<Q", 0x0A: "<h", 0x0B: "<i", 0x0C: "<q"}


def _unwind_value(d, p, encoding, vaddr):
    """A value of the unwind tables at `d[p]`, whose address is `vaddr` -> (the value, the offset after it)."""
    if encoding & 0x0F == 0x01:
        value, q = _uleb(d, p)
    else:
        form = _UNWIND_FORMATS[encoding & 0x0F]
        value, q = struct.unpack_from(form, d, p)[0], p + struct.calcsize(form)
    if encoding & 0x70 == 0x10:
        value += vaddr  # relative to itself
    elif encoding & 0xF0:
        raise ValueError("an encoding of the unwind tables that is not known")
    return value, q


_same_callee = {}


def same_tls(a, offset_a, b, offset_b):
    """Compare two offsets of the TLS segments. Returns None when they are in the same thread-local variable."""
    ta, tb = a.tls_target(offset_a), b.tls_target(offset_b)
    if ta is None or tb is None:
        return "an unnamed place of the TLS segment"
    return None if ta[1] == tb[1] and same_names(ta[0], tb[0]) else f"thread-local {sorted(ta[0])[0]}+{ta[1]:#x} / {sorted(tb[0])[0]}+{tb[1]:#x}"


def same_names(names_a, names_b):
    return bool({normalize(name) for name in names_a} & {normalize(name) for name in names_b})


# The lists that number their entries in order, and the constant of the size of each. An entry added to a list
# renumbers the entries after it, and the files of the lists are compiled without LTO (`src/CMakeLists.txt`),
# so the code loads the number of an entry from the constant of its name.
NUMBERED_LISTS = {
    "_ZN13ProfileEvents": "_ZN13ProfileEvents8Counters12num_countersE",
    "_ZN14CurrentMetrics": "_ZN14CurrentMetrics11num_metricsE",
}
_SOURCE_NAME = re.compile(r"(\d+)([A-Za-z_]\w*)E")


def entry_number(elf, vaddr, name):
    """Whether `name` is a variable of the namespace of a list of `NUMBERED_LISTS` and the 8 bytes at `vaddr`
    hold the number of an entry of that list in `elf` (less than its size)."""
    for prefix, size_name in NUMBERED_LISTS.items():
        match = _SOURCE_NAME.fullmatch(name, len(prefix)) if name.startswith(prefix) else None
        if match and len(match[2]) == int(match[1]):
            size, data = elf.constant(size_name), elf.read(vaddr, 8)
            return size is not None and data is not None and struct.unpack("<Q", data)[0] < size
    return False


# The distance between the rows of `ProfileEvents` of two CPUs, in bytes: as many 8-byte counters as the list has
# entries, in whole cache lines of 64 bytes. The code only multiplies it by the number of a CPU.
ROW_DISTANCE = "_ZN13ProfileEvents20per_cpu_stride_bytesE"


def row_distance(elf, vaddr, name):
    """Whether `name` is `ROW_DISTANCE` and the 8 bytes at `vaddr` follow from the number of entries in `elf`."""
    if name != ROW_DISTANCE:
        return False
    size, data = elf.constant(NUMBERED_LISTS["_ZN13ProfileEvents"]), elf.read(vaddr, 8)
    return size is not None and data is not None and struct.unpack("<Q", data)[0] == (size * 8 + 63) // 64 * 64


# The bytes of read-only data without a name that have to be the same when it is not known how many are read.
# It covers every operand of x86-64 whose size `x86_vector_width` does not tell. What is read further through an
# address that the code only takes (`lea`, `adr`) is not compared.
UNNAMED_DATA_WINDOW = 32


def same_target(a, va, b, vb, function_a=None, function_b=None, depth=0, strict=False, width=None):
    """Compare what two addresses refer to. Returns None when they are the same thing, else a reason.

    `strict` is for a field that is not known to be a part of an address: then only the same place of the
    function or of a symbol counts, not a place without a name, where less tells that the two values are
    addresses of one thing and not two numbers.
    `width` is the number of bytes that the instruction reads or writes at the address, when it is known."""
    if function_a is not None:
        sa, size = function_a
        sb, _ = function_b
        inside_a, inside_b = sa <= va < sa + size, sb <= vb < sb + size
        if inside_a or inside_b:
            return None if inside_a and inside_b and va - sa == vb - sb else "another place in the function"
    if va == 0 and vb == 0 and not strict:
        return None  # an undefined weak symbol on both sides
    va, vb = a.through_thunk(va), b.through_thunk(vb)
    ta, tb = a.target(va), b.target(vb)
    if strict and (ta[0] != "sym" or tb[0] != "sym"):
        return "a place without a name"
    if ta[0] == "sym" and tb[0] == "sym":
        if ta[2] == tb[2]:
            flags = a.section(ta[3])[1]
            if ta[1] & tb[1]:
                # Read-only data of the same name must also hold the same bytes: a lookup table that the
                # change edits makes identical code do other work. (Pointers are not in such sections of a
                # position-independent executable, so the bytes do not depend on addresses.)
                if flags & (SHF_WRITE | SHF_EXECINSTR) or not 0 < ta[4] <= 1 << 20:
                    return None
                if ta[4] == tb[4] and a.read(ta[3], ta[4]) == b.read(tb[3], tb[4]):
                    return None
                if ta[2] == 0 and ta[4] == tb[4] == 8 and any(
                    entry_number(a, ta[3], name) and entry_number(b, tb[3], name) for name in ta[1] & tb[1]
                ):
                    return None  # the same entry of a numbered list, renumbered
                if ta[2] == 0 and ta[4] == tb[4] == 8 and any(
                    row_distance(a, ta[3], name) and row_distance(b, tb[3], name) for name in ta[1] & tb[1]
                ):
                    return None  # the distance that follows from the size of the list
                return f"other contents of {sorted(ta[1] & tb[1])[0]}"
            if flags & SHF_EXECINSTR and ta[2] == 0 and depth < 3:
                # Two functions without a common name: the linker folds functions with identical code and
                # keeps the name of one of them, not always of the same one. A call of a function with
                # the same code is the same call.
                key = (a.path, b.path, ta[3], tb[3])
                if key not in _same_callee:
                    _same_callee[key] = True  # for recursion
                    _same_callee[key] = compare_function(a, (ta[3], ta[4]), b, (tb[3], tb[4]), depth + 1)[0]
                if _same_callee[key]:
                    return None
            constant = not flags & (SHF_WRITE | SHF_EXECINSTR) and ta[4] == tb[4] and 0 < ta[4] <= 1 << 20
            same_bytes = constant and a.read(ta[3], ta[4]) == b.read(tb[3], tb[4])
            if same_names(ta[1], tb[1]):
                # A promoted local symbol or a thunk. Constants of the same local name exist in many
                # modules, so they also have to hold the same bytes.
                if same_bytes or flags & (SHF_WRITE | SHF_EXECINSTR):
                    return None
            elif same_bytes and ta[4] >= 4:
                return None  # the same constant under another name (strings are numbered within a module)
        return f"{sorted(ta[1])[0]}+{ta[2]:#x} / {sorted(tb[1])[0]}+{tb[2]:#x}"
    if ta[0] != tb[0] or ta[1] != tb[1]:
        return f"{ta[1]} / {tb[1]}"
    if ta[1] is None:
        return "outside of the image"
    if ta[1].startswith(".got") and depth == 0:
        # A slot of the global offset table holds the link-time address of its symbol when the relative
        # relocations are packed (`.relr.dyn`). A slot that the dynamic loader fills has nothing to compare by.
        pa, pb = a.read(va, 8), b.read(vb, 8)
        if pa is not None and pb is not None and any(pa) and any(pb):
            return same_target(a, struct.unpack("<Q", pa)[0], b, struct.unpack("<Q", pb)[0], depth=1)
        if pa is not None and pb is not None and not any(pa) and not any(pb) and not a.relocated(va) and not b.relocated(vb):
            return None  # zero that nothing changes at run time (an undefined weak symbol): the code reads the same
        return "a slot of the global offset table that holds no address"
    if ta[2] & SHF_EXECINSTR:
        # Code without a symbol: the same place of the code that follows a function of the same name.
        ca, cb = a.function_at(va), b.function_at(vb)
        if ca is not None and cb is not None and va - ca[0] == vb - cb[0] and same_names(ca[2], cb[2]):
            return None
        if ca is None and cb is None:
            # Further in code without symbols: the same distance after a function of the same name.
            sa, sb = a.preceding_symbol(va), b.preceding_symbol(vb)
            if sa is not None and sb is not None and sa[1] == sb[1] and same_names(sa[0], sb[0]):
                return None
        return f"code without a name in {ta[1]}"
    if ta[2] & SHF_WRITE:
        # Writable data without a symbol has no contents to compare by (they change at run time, and
        # `.bss` has none): the same distance after a symbol of the same name.
        sa, sb = a.preceding_symbol(va), b.preceding_symbol(vb)
        if sa is not None and sb is not None and sa[1] == sb[1] and same_names(sa[0], sb[0]):
            return None
        return f"data without a name in {ta[1]}"
    # Read-only data without a symbol. A table of offsets relative to itself that lead into the function (a
    # `switch`): every entry has to lead to the same place. Else (constants, strings): the same bytes, as
    # many as are read, or a window of them when that is not known.
    if function_a is not None:
        sa, size = function_a
        sb, _ = function_b
        entries = 0
        for i in range(0, 1 << 16, 4):
            ea, eb = a.read(va + i, 4), b.read(vb + i, 4)
            if ea is None or eb is None:
                break
            pa = va + struct.unpack("<i", ea)[0]
            pb = vb + struct.unpack("<i", eb)[0]
            if not sa <= pa < sa + size and not sb <= pb < sb + size:
                break
            if pa - sa != pb - sb:
                return "a table of offsets with other targets"
            entries += 1
        if entries:
            return None
    count = UNNAMED_DATA_WINDOW if width is None else width
    da, db = a.read(va, count), b.read(vb, count)
    if da is not None and da == db:
        return None
    return f"other bytes of data without a name in {ta[1]}"


# What a register may hold where an instruction uses it. The parts of an address can be in different
# instructions (the page of `adrp` and the low bits of the `add` or the load that completes it; the thread
# pointer and an offset from it), so the registers that hold such a part are followed along the paths of the
# function (see `follow_registers`). A value is the set of what the register may hold, one for every path that
# leads to the instruction:
# - a part: ("page", index of the `adrp`), ("tp", 0) for the thread pointer, ("upper", index of the `add` that
#   added the upper part of an offset to the thread pointer), ("offset", offset of the instruction that loaded a
#   number);
# - None for anything else.
# A state is a dictionary of register -> value. A register that it does not have holds anything else.
_UNKNOWN = frozenset({None})
_THREAD_POINTER = frozenset({("tp", 0)})


def join_states(states):
    """What the registers may hold where the paths that end with these states meet."""
    if len(states) == 1:
        return states[0]
    merged = {}
    for register in set().union(*states):
        values = frozenset().union(*(state.get(register, _UNKNOWN) for state in states))
        if values != _UNKNOWN:
            merged[register] = values
    return merged


_DIRECT, _CALL, _INDIRECT = range(3)


def follow_registers(count, branch, idle, step, pads, entries=(), anywhere=False):
    """The states of the registers at the start of every straight run of the `count` instructions of a function.

    `branch(index)` tells where an instruction leads: None when only to the next one, else (the indexes of its
    targets inside the function, whether it leads to the next one as well, its kind: `_DIRECT` for a direct
    branch or a return, `_CALL`, `_INDIRECT` for an indirect jump).
    `idle(index)` tells whether an instruction does nothing (`nop`).
    `step(index, state)` applies an instruction to a state. It has to be monotonic: more values before give not
    less values after.
    `pads` is {index of the first instruction of a handler of exceptions: [(first index, end) of the
    instructions whose calls lead to it]}, None when that is not known.
    `entries` are the indexes of the instructions where the function is entered as well as at its start;
    `anywhere` tells that it may be entered at the start of every run.
    Returns (the first instructions of the runs in order, {first instruction of a run: the state before it}).

    A run starts at the function, at every target of a direct branch, at every handler, and after every branch
    and every call. The registers of a run hold what the runs that lead to it leave:
    - by a direct branch, or by running into it. A call that is seen never to return (see `never_returns`)
      does not lead to the next instruction, unless nothing else does: then it is taken to return, which is
      one more path, and more paths never accept more;
    - a handler is entered by the unwinder from the calls of its ranges, with what the registers hold after
      the call (the unwinder restores what a function has to preserve);
    - an indirect jump may lead to every run (where it leads is in a register; a jump out of the function,
      as a call in the place of a return, is not told from one into it);
    - a run that none of these lead to, when the handlers are not known, may be a handler: then every call
      is taken to lead to it, and it may hold anything else besides. But such a run of only `nop` is padding
      in front of an aligned target of a branch: nothing is taken to enter the function there, so it does
      not lead to the run after it.
    Where the function is entered, the registers may hold anything else besides. It is taken to be entered at
    its start and at `entries` (the other symbols inside of it, and the places whose address it takes), by the
    unwinder, and by its own indirect jumps only, which are taken to lead to where a run starts."""
    exits = {}
    leaders = {0}
    for index in range(count):
        leads = branch(index)
        if leads is not None:
            exits[index] = leads
            leaders.update(leads[0])
            leaders.add(index + 1)
    if pads:
        leaders.update(pad for pad in pads if 0 <= pad < count)
    leaders.update(entry for entry in entries if 0 < entry < count)
    leaders.discard(count)
    order = sorted(leaders)
    ends = dict(zip(order, order[1:] + [count]))
    sources = {start: [] for start in order}
    calls = []  # (index of a call, the run that it ends)
    silent = {}  # the run after a call that never returns -> the run of the call
    jumps = []  # the runs that end with an indirect jump
    for start in order:
        end = ends[start]
        targets, falls, kind = exits.get(end - 1, ((), True, _DIRECT))
        for target in set(targets):
            sources[target].append(start)
        if falls and end < count and end not in targets:
            sources[end].append(start)
        if kind == _CALL:
            calls.append((end - 1, start))
            if not falls and end < count:
                silent[end] = start
        elif kind == _INDIRECT:
            jumps.append(start)
    for pad, ranges in (pads or {}).items():
        if pad in sources:
            sources[pad] += [start for index, start in calls if any(first <= index < end for first, end in ranges)]
    unknown = set(order) if anywhere else {0}.union(entry for entry in entries if 0 < entry < count)
    padding = set()
    for start in order[1:]:
        if sources[start] or start in unknown or (pads and start in pads):
            continue  # (the unwinder does not enter a handler that no call leads to)
        if all(idle(index) for index in range(start, ends[start])):
            padding.add(start)
            if ends[start] < count:
                sources[ends[start]].remove(start)
        elif pads is None:
            unknown.add(start)
            sources[start] = [run for _, run in calls]
        elif start in silent:
            sources[start] = [silent[start]]
    if jumps:
        for start in order:
            if start not in padding:
                sources[start] = sources[start] + [run for run in jumps if run not in sources[start]]
    successors = {start: [] for start in order}
    for start in order:
        for source in sources[start]:
            successors[source].append(start)
    before = {start: {} for start in unknown}
    after = {}
    queue = sorted(before, reverse=True)
    queued = set(queue)
    while queue:
        start = queue.pop()
        queued.discard(start)
        state = dict(before[start])
        for index in range(start, ends[start]):
            step(index, state)
        if after.get(start) == state:
            continue
        after[start] = state
        for target in successors[start]:
            # (The states only grow, so what the other runs left is in the state of the target already.)
            merged = join_states([before[target], state]) if target in before else state
            if before.get(target) != merged:
                before[target] = merged
                if target not in queued:
                    queue.append(target)
                    queued.add(target)
    return order, before


def same_landing_pads(a, sa, b, sb, size):
    """`Elf.landing_pads` of a function, when it is the same on both sides; None otherwise."""
    pads = a.landing_pads(sa, size)
    return pads if pads == b.landing_pads(sb, size) else None


def entry_points(elf, start, size):
    """Where a function is entered other than at its start, as far as the symbols tell -> (the offsets of the
    other functions and of the labels inside of it (code in assembly has them), whether it may be entered at
    the start of every run as well). The latter is so for code without a symbol, which may be several
    functions: each of them starts after the end of the one before, where a run starts.
    None for a part that the compiler split off another function (`.cold`, `.__part.`): the function jumps
    into it at places that are not seen here, so the registers of such a part are not followed."""
    function = elf.function_at(start)
    if function is None or function[0] != start or any(".cold" in name or ".__part." in name for name in function[2]):
        return None
    entries = set()
    for addresses in (elf.function_addrs, elf.labels):
        i = bisect.bisect_right(addresses, start)
        j = bisect.bisect_left(addresses, start + size)
        entries.update(address - start for address in addresses[i:j])
    return entries, any(name.startswith(UNNAMED_AFTER) for name in function[2])


def never_returns(elf, vaddr, depth=0):
    """Whether the function that starts at `vaddr` is seen never to return to what called it (as `abort`, and
    as what throws an exception): its code has no return and no indirect jump, does not run past its end, and
    every jump out of it leads to such a function. Or it is `__stack_chk_fail`, which the compiler calls only
    where nothing follows (in musl it writes to the address 0 and has a return after that). False when that is
    not seen."""
    vaddr = elf.through_thunk(vaddr)
    known = elf.no_return.get(vaddr)
    if known is not None:
        return known
    if depth > 8:
        return False
    elf.no_return[vaddr] = False  # while it is looked at: a circle of jumps is not followed
    function = elf.function_at(vaddr)
    code = elf.read(vaddr, function[1]) if function is not None and function[0] == vaddr and function[1] else None
    result = function is not None and function[0] == vaddr and "__stack_chk_fail" in function[2]
    if code and not result:
        result = (_aarch64_never_returns if elf.machine == EM_AARCH64 else _x86_never_returns)(elf, vaddr, code, depth)
    elf.no_return[vaddr] = result
    return result


def _aarch64_never_returns(elf, start, code, depth):
    count = len(code) // 4
    if not count:
        return False
    at = code.find(b"\xc0\x03\x5f\xd6")  # `ret`: most functions have one
    while at >= 0:
        if at % 4 == 0:
            return False
        at = code.find(b"\xc0\x03\x5f\xd6", at + 1)
    words = struct.unpack(f"<{count}I", code[: count * 4])
    for index, w in enumerate(words):
        if w & 0x1C000000 != 0x14000000:
            continue
        if w & 0xFE000000 == 0xD6000000:  # br, blr, ret
            if (w >> 21) & 3 != 1:
                return False
            continue
        if w & 0xFC000000 == 0x14000000:  # b
            target = index + sign_extend(w & 0x3FFFFFF, 26)
        elif w & 0xFF000000 == 0x54000000 or w & 0x7E000000 == 0x34000000:  # b.cond, cbz, cbnz
            target = index + sign_extend((w >> 5) & 0x7FFFF, 19)
        elif w & 0x7E000000 == 0x36000000:  # tbz, tbnz
            target = index + sign_extend((w >> 5) & 0x3FFF, 14)
        elif w & 0xFC000000 == 0x94000000 or w & 0xFE000000 == 0xD4000000:
            continue  # bl; exceptions and system instructions
        else:
            return False  # a branch that is not known here
        if not 0 <= target < count and not never_returns(elf, start + target * 4, depth + 1):
            return False
    w = words[-1]
    if w & 0xFC000000 == 0x14000000 or w & 0xFFE0001F == 0xD4200000 or w >> 16 == 0:  # b, brk, udf
        return True
    return w >> 26 == 0b100101 and never_returns(elf, start + (count - 1 + sign_extend(w & 0x3FFFFFF, 26)) * 4, depth + 1)


def _x86_never_returns(elf, start, code, depth):
    size = len(code)
    p = 0
    while p < size:
        layout = x86_instruction(code, p)
        if layout is None:
            return False
        length, key, modrm = layout[:3]
        if key in (0xC2, 0xC3, 0xCA, 0xCB, 0xCF) or (key == 0xFF and modrm >> 3 & 7 in (4, 5)):
            return False  # ret, iret, an indirect jump
        target = None
        if 0x70 <= key <= 0x7F or 0xE0 <= key <= 0xE3 or key == 0xEB:
            target = p + length + sign_extend(code[p + length - 1], 8)
        elif key == 0xE9 or 0x180 <= key <= 0x18F:
            target = p + length + struct.unpack_from("<i", code, p + length - 4)[0]
        if target is not None and not 0 <= target < size and not never_returns(elf, start + target, depth + 1):
            return False
        last = p
        p += length
    length, key = x86_instruction(code, last)[:2]
    if key in (0xEB, 0xE9, 0x10B, 0xF4):  # jmp, ud2, hlt
        return True
    return key == 0xE8 and never_returns(elf, start + last + length + struct.unpack_from("<i", code, last + length - 4)[0], depth + 1)


_AARCH64_ALL = tuple(range(31))
_AARCH64_CALL = tuple(range(19)) + (30,)  # what a function may change


def aarch64_written(w):
    """The general registers that an aarch64 instruction may change: never less than it does change, and all
    of them for an instruction that is not known here."""
    group = (w >> 25) & 0xF
    if group & 0b1110 == 0b1000:  # data processing with an immediate
        return (w & 31,)
    if group & 0b0111 == 0b0101:  # data processing with registers
        return () if w & 0x1FE00000 == 0x1A400000 else (w & 31,)  # (a conditional comparison has flags there)
    if group & 0b0101 == 0b0100:  # loads and stores
        rt, rn, rt2, rs = w & 31, (w >> 5) & 31, (w >> 10) & 31, (w >> 16) & 31
        vector = w & (1 << 26)
        if w & 0x30000000 == 0x30000000:  # one register
            written = []
            if not vector and (w >> 22) & 3 and w & 0xC0C00000 != 0xC0800000:  # a load, not `prfm`
                written.append(rt)
            if not w & (1 << 24):
                if not w & (1 << 21):
                    if w & (1 << 10):
                        written.append(rn)  # the base is written back
                elif not w & 0xC00:
                    if w & 0x8000 and w & 0x3000:
                        return _AARCH64_ALL  # (loads and stores of 64 bytes)
                    written += [rt, rs]  # atomic operations in memory, `ldapr`
                elif w & 0x400:
                    written += [rt, rn]  # loads with pointer authentication
            return written
        if w & 0x30000000 == 0x20000000:  # a pair
            written = []
            if not vector and w & (1 << 22):
                written += [rt, rt2]
            if w & (1 << 23):
                written.append(rn)  # the base is written back
            return written
        if w & 0x31000000 == 0x10000000:  # a load of a literal
            return () if vector or w >> 30 == 3 else (rt,)
        if w & 0x30000000 == 0:
            if vector:
                return (rn,) if w & (1 << 23) else ()  # structures of vectors: the base is written back
            if not w & (1 << 24):
                # Exclusive access, compare and swap: a load goes to rt (and rt2), the status or the old value
                # to rs. `casp` works on pairs of registers.
                if w & 0x80A00000 == 0x00200000:
                    return (rs, (rs + 1) & 31, rt, (rt + 1) & 31)
                return (rt, rt2, rs)
        return _AARCH64_ALL
    if group & 0b0111 == 0b0111:  # vectors and floating point
        # Conversions to an integer and moves to a general register (`fmov`, `smov`, `umov`); not the other
        # way (`scvtf`, `ucvtf`, `fmov` to a vector register).
        if w & 0x5F200000 == 0x1E000000 or w & 0x5F20FC00 == 0x1E200000:
            return () if (w >> 16) & 7 in (2, 3, 7) else (w & 31,)
        if w & 0xBFE0EC00 == 0x0E002C00:
            return (w & 31,)
        return ()
    if group == 0b0010:  # SVE: what writes a general register (`cntb`, `incb`, `rdvl`, `lasta`, ...) has it there
        return (w & 31,)
    if group & 0b1110 == 0b1010:  # branches, exceptions, the system
        if w & 0x7C000000 == 0x14000000:  # b, bl
            return _AARCH64_CALL if w >> 31 else ()
        if w & 0xFF000000 == 0x54000000 or w & 0x7E000000 in (0x34000000, 0x36000000):  # b.cond, cbz, tbz
            return ()
        if w & 0xFE000000 == 0xD6000000:  # br, blr, ret
            return _AARCH64_CALL if (w >> 21) & 3 == 1 else ()
        if w & 0xFFC00000 == 0xD5000000:  # the system
            if w & (1 << 21):
                return (w & 31,)  # mrs
            if w & 0xFFFFF01F == 0xD503201F and w != 0xD503201F and w & 0xFFFFFF3F != 0xD503241F:
                return (16, 17, 30)  # a hint other than `nop` and `bti`: pointer authentication
            return ()
    return _AARCH64_ALL


def compare_aarch64(a, sa, b, sb, size, depth=0):
    """Every instruction has to be the same word on both sides, but for a field that depends on addresses and
    leads to the same thing on both sides:
    - the target of `b`, `bl`, the conditional branches (`b.cond`, `cbz`, `tbz` and the like) and `adr`;
    - the literal that a load relative to the instruction reads (the same bytes);
    - the page of `adrp`, with the low 12 bits of every `add` and load or store that completes it;
    - the offset from the thread pointer (`mrs ..., tpidr_el0`) that an `add` (in two parts for a large
      offset), a load or a store adds to it.
    Where the parts are in different instructions, the registers are followed along the paths of the function
    (see `follow_registers`), and nothing is accepted because it could be an address:
    - a field that differs is accepted only where the register holds a page or the thread pointer on every
      path that leads to the instruction, and the field leads to the same place with each of them;
    - an `add`, a load or a store whose bytes are the same on both sides has to lead to the same place as
      well, with every page and with the thread pointer that its register may hold;
    - an `adrp` that no instruction completes to the same place is a difference, and so is a changed upper
      part of an offset from the thread pointer.
    A call leads to the next instruction, unless what it calls is seen never to return on both sides (see
    `never_returns`). A page and the low bits that complete it are taken to belong to one symbol, as compilers
    emit them. The registers of a part that the compiler split off a function are not followed (see
    `entry_points`), nor those of a function with a branch that is not known here (it may lead anywhere):
    there, every `adrp` and every offset from the thread pointer in two parts is a difference."""
    count = size // 4
    da, db = a.read(sa, count * 4), b.read(sb, count * 4)
    stats = Counter()
    notes = []

    def differ(index, reason):
        stats["different"] += 1
        if len(notes) < 8:
            notes.append(f"+{index * 4:#x}: {reason}")

    if da is None or db is None:
        differ(0, "the code is not in the file")
        return stats, notes
    wa = struct.unpack(f"<{count}I", da)
    wb = struct.unpack(f"<{count}I", db)
    fa, fb = (sa, size), (sb, size)
    # The thread pointer is followed by a control block of 16 bytes, then the segment at its alignment.
    tcb_a = (16 + a.tls_align - 1) & ~(a.tls_align - 1)
    tcb_b = (16 + b.tls_align - 1) & ~(b.tls_align - 1)

    pages = {}  # index of an `adrp` -> (the page in a, in b)
    uppers = set()  # indexes of the `add` of an immediate shifted by 12 that differs
    follow = False
    for index, (x, y) in enumerate(zip(wa, wb)):
        if x & 0x9F000000 == 0x90000000 and (x ^ y) & 0x9F00001F == 0:
            imm_x = sign_extend(((x >> 5) & 0x7FFFF) << 2 | (x >> 29) & 3, 21)
            imm_y = sign_extend(((y >> 5) & 0x7FFFF) << 2 | (y >> 29) & 3, 21)
            pages[index] = (((sa + index * 4) & ~0xFFF) + (imm_x << 12), ((sb + index * 4) & ~0xFFF) + (imm_y << 12))
        elif x != y and x & 0xFFC00000 == 0x91400000 and (x ^ y) & ~(0xFFF << 10) == 0:
            uppers.add(index)
        elif x & 0xFFFFFFE0 == 0xD53BD040:
            follow = True
    verified = set()
    odd = []  # the branches that are not known here

    def taken(words, start, side):
        """The instructions of the function whose address it takes (`adr`, or `adrp` and `add`): it may be
        entered there, by its own indirect jumps or by what the address is passed to."""
        places = set()
        own = [page[side] - start for page in pages.values() if start - 0x1000 < page[side] < start + size]
        for index, w in enumerate(words):
            if w & 0x9F000000 == 0x10000000:  # adr
                places.add(index * 4 + sign_extend(((w >> 5) & 0x7FFFF) << 2 | (w >> 29) & 3, 21))
            elif own and w & 0xFFC00000 == 0x91000000:  # add of an immediate: it may complete any of the pages
                places.update(page + ((w >> 10) & 0xFFF) for page in own)
        return {place // 4 for place in places if 0 < place < size and place % 4 == 0}

    def branch(index):
        w = wa[index]
        if w >> 16 == 0 or w & 0xFFE0001F == 0xD4200000:  # udf, brk: nothing runs after a trap
            return (), False, _DIRECT
        if w & 0x1C000000 != 0x14000000:
            return None
        if w & 0x7C000000 == 0x14000000:  # b, bl
            target, falls = index + sign_extend(w & 0x3FFFFFF, 26), False
            if w >> 31:
                if 0 <= target < count:
                    return (target,), True, _CALL  # a call of a place of the function leads there as well
                other = wb[index]
                if other >> 26 == 0b100101 and never_returns(a, sa + target * 4):
                    if never_returns(b, sb + (index + sign_extend(other & 0x3FFFFFF, 26)) * 4):
                        return (), False, _CALL
                return (), True, _CALL
        elif w & 0xFF000000 == 0x54000000 or w & 0x7E000000 == 0x34000000:  # b.cond, cbz, cbnz
            target, falls = index + sign_extend((w >> 5) & 0x7FFFF, 19), True
        elif w & 0x7E000000 == 0x36000000:  # tbz, tbnz
            target, falls = index + sign_extend((w >> 5) & 0x3FFF, 14), True
        elif w & 0xFE000000 == 0xD6000000:  # br, blr, ret
            if (w >> 21) & 3 == 1:
                return (), True, _CALL
            return (), False, _DIRECT if (w >> 21) & 3 == 2 else _INDIRECT
        elif w & 0xFE000000 == 0xD4000000:
            return None  # exceptions and system instructions lead to the next instruction
        else:
            odd.append(index)  # a branch that is not known here may lead anywhere
            return None
        return ((target,) if 0 <= target < count else ()), falls, _DIRECT

    def idle(index):
        return wa[index] == 0xD503201F  # nop

    def leave(index, offset_a, offset_b):
        """A branch relative to itself: its target has to be the same, also where its bytes are the same."""
        reason = same_target(a, sa + (index + offset_a) * 4, b, sb + (index + offset_b) * 4, fa, fb, depth)
        if reason:
            differ(index, f"branch to {reason}")
        elif wa[index] != wb[index]:
            stats["moved branch target"] += 1

    def literal(index):
        """A load of a literal: it has to read the same bytes on both sides."""
        x, y = wa[index], wb[index]
        if x & (1 << 26):
            width = 4 << (x >> 30) if x >> 30 < 3 else 0  # a register of a vector
        else:
            width = (4, 8, 4, 0)[x >> 30]  # (the last one is `prfm`, which reads nothing)
        if not width:
            if x != y:
                differ(index, f"{x:08x} / {y:08x}")
            return
        la = a.read(sa + (index + sign_extend((x >> 5) & 0x7FFFF, 19)) * 4, width)
        lb = b.read(sb + (index + sign_extend((y >> 5) & 0x7FFFF, 19)) * 4, width)
        if la is None or la != lb:
            differ(index, "a load of another literal")
        elif x != y:
            stats["moved literal"] += 1

    def complete(index, values):
        """An `add` of an immediate or a load or store with an unsigned offset, whose base may hold `values`."""
        x, y = wa[index], wb[index]
        parts = values - _UNKNOWN
        if x != y and (not parts or None in values):
            differ(index, f"{x:08x} / {y:08x}")
            return
        scale = 0
        width = None
        if x & 0x3B000000 == 0x39000000:
            scale = x >> 30
            if x & (1 << 26) and x & (1 << 23):  # a vector register of 128 bits
                scale = 4
            width = 1 << scale
        low_a, low_b = ((x >> 10) & 0xFFF) << scale, ((y >> 10) & 0xFFF) << scale
        for value in parts:
            kind, origin = value
            if kind == "page":
                page_a, page_b = pages[origin]
                reason = same_target(a, page_a + low_a, b, page_b + low_b, fa, fb, depth, width=width)
                what = "address"
            else:
                upper_a = upper_b = 0
                if kind == "upper":
                    upper_a, upper_b = ((wa[origin] >> 10) & 0xFFF) << 12, ((wb[origin] >> 10) & 0xFFF) << 12
                reason = same_tls(a, upper_a + low_a - tcb_a, b, upper_b + low_b - tcb_b)
                what = "thread-local"
            if reason is None:
                verified.add(value)
                stats[what] += 1
            else:
                differ(index, f"{what} of {reason}")

    def step(index, state, final=False):
        """Applies the instruction to the state of the registers; with `final`, checks it as well."""
        x, y = wa[index], wb[index]
        top = x >> 26
        result = None  # what this instruction leaves in its destination, if that is followed
        if top in (0b000101, 0b100101) and y >> 26 == top:  # b, bl
            if final:
                leave(index, sign_extend(x & 0x3FFFFFF, 26), sign_extend(y & 0x3FFFFFF, 26))
        elif (x & 0xFF000000 == 0x54000000 or x & 0x7E000000 == 0x34000000) and (x ^ y) & ~(0x7FFFF << 5) == 0:
            if final:  # b.cond, cbz, cbnz
                leave(index, sign_extend((x >> 5) & 0x7FFFF, 19), sign_extend((y >> 5) & 0x7FFFF, 19))
        elif x & 0x7E000000 == 0x36000000 and (x ^ y) & ~(0x3FFF << 5) == 0:
            if final:  # tbz, tbnz
                leave(index, sign_extend((x >> 5) & 0x3FFF, 14), sign_extend((y >> 5) & 0x3FFF, 14))
        elif x & 0x3B000000 == 0x18000000 and (x ^ y) & ~(0x7FFFF << 5) == 0:
            if final:
                literal(index)
        elif x & 0x1F000000 == 0x10000000 and (x ^ y) & 0x9F00001F == 0:  # adr, adrp with the same register
            if x >> 31:
                result = frozenset({("page", index)})
            elif final:
                pa, pb = sa + index * 4, sb + index * 4
                imm_x = sign_extend(((x >> 5) & 0x7FFFF) << 2 | (x >> 29) & 3, 21)
                imm_y = sign_extend(((y >> 5) & 0x7FFFF) << 2 | (y >> 29) & 3, 21)
                reason = same_target(a, pa + imm_x, b, pb + imm_y, fa, fb, depth)
                if reason:
                    differ(index, f"adr of {reason}")
                elif x != y:
                    stats["moved address"] += 1
        elif x == y and x & 0xFFFFFFE0 == 0xD53BD040:  # mrs ..., tpidr_el0
            result = _THREAD_POINTER
        elif x == y and x & 0xFFE0FFE0 == 0xAA0003E0:  # mov of a register
            result = state.get((x >> 16) & 31)
        else:
            is_add = x & 0xFF800000 == 0x91000000  # add of a 12-bit immediate, possibly shifted by 12, to 64 bits
            is_mem = x & 0x3B000000 == 0x39000000  # load/store with an unsigned scaled 12-bit offset
            if (is_add or is_mem) and (x ^ y) & ~(0xFFF << 10) == 0:
                values = state.get((x >> 5) & 31, _UNKNOWN)
                if is_add and x & (1 << 22):
                    # The upper part of an offset from the thread pointer; the lower part follows. Added to
                    # anything else, it is a number.
                    if ("tp", 0) in values:
                        result = frozenset({("upper", index)}) if values == _THREAD_POINTER else frozenset({("upper", index), None})
                    if final and x != y and values != _THREAD_POINTER:
                        differ(index, f"{x:08x} / {y:08x}")
                elif final:
                    # What an `add` leaves is a whole address: what is added to it further is a number.
                    complete(index, values)
            elif final and x != y:
                differ(index, f"{x:08x} / {y:08x}")
        for register in aarch64_written(x):
            state.pop(register, None)
        if result is not None and result != _UNKNOWN and x & 31 != 31:
            state[x & 31] = result

    if pages or follow:
        points_a, points_b = entry_points(a, sa, size), entry_points(b, sb, size)
        if points_a is None or points_b is None:
            order, before = list(range(count)), {}  # not followed: nothing is known anywhere
        else:
            pads = same_landing_pads(a, sa, b, sb, size)
            if pads is not None:
                pads = {pad // 4: [(first // 4, (end + 3) // 4) for first, end in ranges] for pad, ranges in pads.items()}
            entries = {entry // 4 for entry in points_a[0] | points_b[0]} | taken(wa, sa, 0) | taken(wb, sb, 1)
            order, before = follow_registers(count, branch, idle, step, pads, entries, points_a[1] or points_b[1])
            if odd:
                order, before = list(range(count)), {}  # not followed either
    else:
        order, before = [0], {}
    for start, end in zip(order, order[1:] + [count]):
        state = dict(before.get(start, {}))
        for index in range(start, end):
            step(index, state, True)
    for index in pages:
        if ("page", index) in verified:
            stats["adrp"] += 1
        else:
            differ(index, "a page that nothing completes to the same place")
    for index in uppers:
        if ("upper", index) not in verified:
            differ(index, "an offset from the thread pointer that leads nowhere known")
    return stats, notes


# The layout of x86-64 instructions, as far as it is needed to find the fields that hold addresses. An entry of
# the tables below describes an opcode: `_X86_MODRM` when a ModRM byte follows it, plus the kind of its immediate.
# `_X86_BAD` is what is not an instruction of 64-bit code, or one that this decoder does not know.
_X86_MODRM = 1
_X86_CHECK = 0x40  # only some values of the ModRM byte or of the prefixes make an instruction
_X86_BAD = 0x80
# The immediates: one byte; two bytes; "z" is 4 bytes, 2 with the operand-size prefix; "v" is the same, but 8 with
# REX.W; an address of 8 bytes, 4 with the address-size prefix; 3 bytes (`enter`); the 32-bit displacement of a
# relative branch; one byte or "z" when the instruction of the group of F6 or F7 is `test`.
_X86_I8, _X86_I16, _X86_IZ, _X86_IV, _X86_IA, _X86_I24, _X86_REL, _X86_TEST8, _X86_TESTZ = range(2, 20, 2)
# What the decoder tells about the prefixes: the four bits of REX (also taken from VEX and EVEX), and these.
_X86_FS, _X86_OPERAND_SIZE, _X86_ADDRESS_SIZE, _X86_REPEAT, _X86_SEGMENT = 0x10, 0x20, 0x40, 0x80, 0x100
# The kinds of a 32-bit displacement of a memory operand: relative to the end of the instruction, added to a
# base register, without a base register.
_X86_RIP, _X86_BASE, _X86_NO_BASE = 1, 2, 3


def _x86_tables():
    prefix = [0] * 256
    for o in (0x26, 0x2E, 0x36, 0x3E, 0x65):
        prefix[o] = _X86_SEGMENT
    prefix[0x64] = _X86_FS
    prefix[0x66] = _X86_OPERAND_SIZE
    prefix[0x67] = _X86_ADDRESS_SIZE
    for o in (0xF0, 0xF2, 0xF3):
        prefix[o] = _X86_REPEAT

    # The opcodes of one byte. The prefixes, REX, the escape 0F and the first bytes of VEX and EVEX never get
    # here in the right place, so they are bad.
    one = [0] * 256
    for o in range(0x40):
        one[o] = (_X86_MODRM, _X86_MODRM, _X86_MODRM, _X86_MODRM, _X86_I8, _X86_IZ, _X86_BAD, _X86_BAD)[o & 7]
    for o in list(range(0x40, 0x50)) + [0x60, 0x61, 0x62, 0x64, 0x65, 0x66, 0x67, 0x82, 0x9A, 0xC4, 0xC5, 0xCE]:
        one[o] = _X86_BAD
    for o in (0xD4, 0xD5, 0xD6, 0xEA, 0xF0, 0xF1, 0xF2, 0xF3):
        one[o] = _X86_BAD
    for o in [0x63] + list(range(0x84, 0x8F)) + list(range(0xD0, 0xD4)) + list(range(0xD8, 0xE0)):
        one[o] = _X86_MODRM
    for o in [0x6A, 0xA8, 0xCD, 0xEB] + list(range(0x70, 0x80)) + list(range(0xB0, 0xB8)) + list(range(0xE0, 0xE8)):
        one[o] = _X86_I8
    for o in (0x6B, 0x80, 0x83, 0xC0, 0xC1):
        one[o] = _X86_MODRM | _X86_I8
    for o in (0x68, 0xA9):
        one[o] = _X86_IZ
    for o in (0x69, 0x81):
        one[o] = _X86_MODRM | _X86_IZ
    for o in range(0xA0, 0xA4):
        one[o] = _X86_IA
    for o in range(0xB8, 0xC0):
        one[o] = _X86_IV
    one[0xC2] = one[0xCA] = _X86_I16
    one[0xC8] = _X86_I24
    one[0xE8] = one[0xE9] = _X86_REL
    one[0x8F] = one[0xFE] = one[0xFF] = _X86_MODRM | _X86_CHECK
    one[0xC6] = _X86_MODRM | _X86_I8 | _X86_CHECK
    one[0xC7] = _X86_MODRM | _X86_IZ | _X86_CHECK
    one[0xF6] = _X86_MODRM | _X86_TEST8
    one[0xF7] = _X86_MODRM | _X86_TESTZ

    # The opcodes after 0F. Moves to and from the control registers (20..23) are left out: their ModRM byte
    # is not an operand in memory whatever it says, and they are not in the code of a program.
    two = [_X86_MODRM] * 256
    for o in [0x04, 0x0A, 0x0C, 0x36, 0x7A, 0x7B, 0xA6, 0xA7] + list(range(0x20, 0x28)) + list(range(0x38, 0x40)):
        two[o] = _X86_BAD
    for o in [0x05, 0x06, 0x07, 0x08, 0x09, 0x0B, 0x0E, 0x37, 0x77, 0xA0, 0xA1, 0xA2, 0xA8, 0xA9, 0xAA]:
        two[o] = 0
    for o in list(range(0x30, 0x36)) + list(range(0xC8, 0xD0)):
        two[o] = 0
    for o in range(0x80, 0x90):
        two[o] = _X86_REL
    for o in (0x0F, 0x70, 0x71, 0x72, 0x73, 0xA4, 0xAC, 0xBA, 0xC2, 0xC4, 0xC5, 0xC6):
        two[o] = _X86_MODRM | _X86_I8
    two[0x78] = _X86_MODRM | _X86_CHECK

    # The same map under VEX and EVEX: the vector instructions and those of the mask registers only.
    vex = [_X86_BAD] * 256
    for o in list(range(0x10, 0x18)) + list(range(0x28, 0x30)) + list(range(0x41, 0x4C)) + list(range(0x50, 0x80)):
        vex[o] = two[o]
    for o in list(range(0x90, 0x9A)) + [0xAE, 0xC2, 0xC4, 0xC5, 0xC6] + list(range(0xD0, 0x100)):
        vex[o] = two[o]
    vex[0x78] = vex[0x79] = vex[0x7A] = vex[0x7B] = _X86_MODRM
    return tuple(prefix), bytes(one), bytes(two), bytes(vex)


_X86_PREFIX, _X86_ONE, _X86_TWO, _X86_VEX = _x86_tables()


def x86_instruction(d, p):
    """The layout of the x86-64 instruction at `d[p]`: (length, opcode, ModRM byte or -1, SIB byte or -1, offset
    of the 32-bit displacement of the memory operand or 0, kind of that displacement, offset of the immediate,
    size of the immediate, bits of the prefixes). The opcode has the opcode map in the bits from 8 (1 after 0F,
    2 after 0F 38, 3 after 0F 3A), and 0x1000 for VEX, 0x2000 for EVEX. A relative branch has its displacement
    as the immediate. Only the layout is decoded, not the operands or the mnemonics. Returns None for what is
    not an instruction of 64-bit code, or is not known here."""
    try:
        q = p
        c = d[q]
        bits = 0
        flag = _X86_PREFIX[c]
        while flag:
            if flag & (_X86_FS | _X86_SEGMENT):  # of several segment prefixes, the last one counts
                bits &= ~(_X86_FS | _X86_SEGMENT)
            bits |= flag
            q += 1
            c = d[q]
            flag = _X86_PREFIX[c]
        rex = 0
        if c & 0xF0 == 0x40:  # REX: only right before the opcode
            rex = c & 15
            q += 1
            c = d[q]
        if c == 0x0F:
            c = d[q + 1]
            if c == 0x38:
                key, info = 0x200 | d[q + 2], _X86_MODRM
                q += 3
            elif c == 0x3A:
                key, info = 0x300 | d[q + 2], _X86_MODRM | _X86_I8
                q += 3
            else:
                key, info = 0x100 | c, _X86_TWO[c]
                q += 2
        elif c == 0xC5 or c == 0xC4 or c == 0x62:
            # VEX and EVEX: the bits of REX are inside (inverted), and none of these prefixes may precede.
            if rex or bits & (_X86_OPERAND_SIZE | _X86_REPEAT):
                return None
            c1 = d[q + 1]
            if c == 0xC5:
                rex = (~c1 >> 5) & 4
                opcode_map, key = 1, 0x1000
                q += 2
            elif c == 0xC4:
                rex = (~c1 >> 5) & 7 | (d[q + 2] >> 4) & 8
                opcode_map, key = c1 & 0x1F, 0x1000
                q += 3
            else:
                if c1 & 8 or not d[q + 2] & 4:
                    return None  # the extensions of APX
                rex = (~c1 >> 5) & 7 | (d[q + 2] >> 4) & 8
                opcode_map, key = c1 & 7, 0x2000
                q += 4
            c = d[q]
            q += 1
            if opcode_map == 1:
                info = _X86_VEX[c]
                if c == 0x77 and key == 0x2000:
                    return None
            elif opcode_map == 2 or (opcode_map in (5, 6) and key == 0x2000):
                info = _X86_MODRM
            elif opcode_map == 3:
                info = _X86_MODRM | _X86_I8
            else:
                return None
            key |= opcode_map << 8 | c
        else:
            key, info = c, _X86_ONE[c]
            q += 1
        if info & _X86_BAD:
            return None
        modrm = sib = -1
        displacement = kind = 0
        if info & _X86_MODRM:
            modrm = d[q]
            q += 1
            if modrm < 0xC0:
                rm = modrm & 7
                if rm == 4:
                    sib = d[q]
                    q += 1
                    if modrm < 0x40 and sib & 7 == 5:
                        displacement, kind = q - p, _X86_NO_BASE
                        q += 4
                elif rm == 5 and modrm < 0x40:
                    displacement, kind = q - p, _X86_RIP
                    q += 4
                if modrm >= 0x80:
                    displacement, kind = q - p, _X86_BASE
                    q += 4
                elif modrm >= 0x40:
                    q += 1
        size = 0
        if info & 0x5E:
            immediate = info & 0x1E
            short = bits & _X86_OPERAND_SIZE and not rex & 8
            if immediate == _X86_I8:
                size = 1
            elif immediate == _X86_IZ:
                size = 2 if short else 4
            elif immediate == _X86_REL:
                # With the operand-size prefix the processors (and the disassemblers) disagree on the size of the
                # displacement, and no compiler makes it. The one exception is the padded `call` of the
                # general-dynamic TLS model, which has REX.W as well.
                if bits & _X86_OPERAND_SIZE and (key != 0xE8 or not rex & 8):
                    return None
                size = 4
            elif immediate == _X86_IV:
                size = 8 if rex & 8 else 2 if short else 4
            elif immediate == _X86_TEST8:
                size = 1 if modrm & 0x38 < 0x10 else 0
            elif immediate == _X86_TESTZ:
                size = 0 if modrm & 0x38 >= 0x10 else 2 if short else 4
            elif immediate == _X86_I16:
                size = 2
            elif immediate == _X86_IA:
                size = 4 if bits & _X86_ADDRESS_SIZE else 8
            elif immediate == _X86_I24:
                size = 3
            if info & _X86_CHECK:
                operation = modrm & 0x38
                if key == 0x8F:  # `pop`; the rest is the XOP prefix
                    valid = operation == 0
                elif key in (0xC6, 0xC7):  # `mov`, `xabort`, `xbegin`
                    valid = operation == 0 or modrm == 0xF8
                elif key == 0xFE:  # `inc`, `dec`
                    valid = operation <= 0x08
                elif key == 0xFF:
                    valid = operation != 0x38
                else:  # 0F 78 with a prefix has two immediates (SSE4a)
                    valid = not bits & (_X86_OPERAND_SIZE | _X86_REPEAT)
                if not valid:
                    return None
        if q + size > len(d) or q + size - p > 15:
            return None
        return q + size - p, key, modrm, sib, displacement, kind, q - p, size, bits | rex
    except IndexError:
        return None


# The vector instructions of SSE in the map 0F, which have an operand of at most 16 bytes.
_X86_SSE = frozenset((*range(0x110, 0x118), *range(0x128, 0x130), *range(0x151, 0x180), *range(0x1D0, 0x200)))
# How many bytes a vector instruction reads or writes in memory where it is not a whole register, by the opcode
# and the prefix (as VEX and EVEX tell it: 0 for none, 1 for 66, 2 for F3, 3 for F2).
_X86_WIDTH = {
    # One float (F3) or one double (F2): `movss`, `sqrtsd`, `addss`, `cvttsd2si`, `cmpsd` and so on.
    **{(o, prefix): 4 * (prefix - 1) for o in (0x110, 0x111, 0x12C, 0x12D, *range(0x151, 0x154), *range(0x158, 0x15B), *range(0x15C, 0x160), 0x1C2) for prefix in (2, 3)},
    **{(o, prefix): 4 * (prefix + 1) for o in (0x12E, 0x12F) for prefix in (0, 1)},  # `ucomiss`, `comisd`
    **{(o, prefix): 8 for o in (0x112, 0x113, 0x116, 0x117) for prefix in (0, 1)},  # `movlps`, `movhpd`
    (0x17E, 2): 8,  # `movq`
    # Broadcasts: `vbroadcastss`, `vbroadcastsd`, `vbroadcastf128`, and the same for integers.
    **{(0x218, 1): 4, (0x219, 1): 8, (0x21A, 1): 16, (0x258, 1): 4, (0x259, 1): 8, (0x25A, 1): 16, (0x278, 1): 1, (0x279, 1): 2},
    (0x249, 0): 64,  # `ldtilecfg`
    (0x249, 1): 64,  # `sttilecfg`
}


def x86_vector_width(d, p, key, bits):
    """How many bytes the vector instruction at `d[p]` reads or writes at its operand in memory, or more, but never
    less. None when this is not known. `key` and `bits` are the opcode and the prefixes from `x86_instruction`."""
    start = p
    while _X86_PREFIX[d[start]]:
        start += 1
    opcode, element = key & 0xFFF, 8 if bits & 8 else 4
    if key & 0x2000:
        if d[start + 3] & 0x10:
            return element  # broadcast to all elements
        prefix, width = d[start + 2] & 3, 16 << (d[start + 3] >> 5 & 3)
    elif key & 0x1000:
        last = d[start + 1 if d[start] == 0xC5 else start + 2]
        prefix, width = last & 3, 16 << (last >> 2 & 1)
    elif opcode in _X86_SSE:
        prefixes = d[p:start]
        prefix, width = 3 if 0xF2 in prefixes else 2 if 0xF3 in prefixes else 1 if 0x66 in prefixes else 0, 16
    else:
        return None
    if opcode == 0x16E:  # `movd`, `movq`
        return element if prefix == 1 else width
    if (opcode, prefix, width) == (0x112, 3, 16):  # `movddup`, which reads the whole register when it is longer
        return 8
    return _X86_WIDTH.get((opcode, prefix), width)


_X86_ALL = tuple(range(16))
_X86_CALL = (0, 1, 2, 4, 6, 7, 8, 9, 10, 11)  # what a function may change, and the stack pointer


def x86_written(d, p, layout):
    """The general registers (by number) that the x86-64 instruction at `d[p]` with this layout may change:
    never less than it does change, and all of them for an instruction that is not known here."""
    _, key, modrm, _, _, _, _, _, bits = layout
    register = rm = None
    operation = -1
    if modrm >= 0:
        register = modrm >> 3 & 7 | (bits & 4) << 1
        operation = modrm >> 3 & 7
        if modrm >= 0xC0:
            rm = modrm & 7 | (bits & 1) << 3
    embedded = key & 7 | (bits & 1) << 3  # the register in the opcode of `pop`, `mov $imm`, `bswap`, ...

    def full(n):
        return () if n is None else (n,)

    def low(n):  # a register of 8 bits: without REX, 4 to 7 are the second bytes of the registers 0 to 3
        if n is None:
            return ()
        if not 4 <= n < 8 or bits & 15:
            return (n,)
        q = p
        while _X86_PREFIX[d[q]]:
            q += 1
        return (n,) if d[q] & 0xF0 == 0x40 else (n - 4,)

    if key & 0x3000:  # VEX and EVEX
        opcode = key & 0xFFF
        if opcode < 0x200:
            if opcode in (0x12C, 0x12D, 0x150, 0x1C5, 0x1D7, 0x193) or 0x178 <= opcode <= 0x17B:
                return (register,)  # conversions to an integer, masks of vectors, `pextrw`, `kmov`
            return full(rm) if opcode == 0x17E else ()
        if opcode < 0x2F0:
            return (register,) if opcode >= 0x2E0 else ()  # cmpccxadd
        if opcode < 0x300:
            if key & 0x2000:
                return _X86_ALL
            if opcode in (0x2F2, 0x2F5, 0x2F7):
                return (register,)  # andn, bzhi, pdep, pext, bextr, shlx, sarx, shrx
            if opcode in (0x2F3, 0x2F6):
                # `blsr`, `blsmsk`, `blsi` write the register of the VEX prefix; `mulx` writes it as well.
                while _X86_PREFIX[d[p]]:
                    p += 1
                named = ~d[p + (1 if d[p] == 0xC5 else 2)] >> 3 & 15
                return (named,) if opcode == 0x2F3 else (register, named)
            return _X86_ALL
        if opcode < 0x400:
            opcode &= 0xFF
            return full(rm) if 0x14 <= opcode <= 0x17 else (1,) if 0x60 <= opcode <= 0x63 else (register,) if opcode == 0xF0 else ()
        return _X86_ALL
    if key < 0x40:  # add, or, adc, sbb, and, sub, xor, cmp
        form = key & 7
        if key >= 0x38:
            return ()
        return (low(rm), full(rm), low(register), (register,), (0,), (0,))[form]
    if key < 0x100:
        if 0x50 <= key <= 0x57 or key in (0x68, 0x6A):
            return (4,)  # push
        if 0x58 <= key <= 0x5F:
            return (embedded, 4)  # pop
        if 0x70 <= key <= 0x7F or key in (0x84, 0x85, 0xA8, 0xA9, 0xE3, 0xE9, 0xEB, 0xF4, 0xF5, 0xCC) or 0xF8 <= key <= 0xFD:
            return ()  # branches, test, flags
        if 0xB8 <= key <= 0xBF:
            return (embedded,)
        if 0xB0 <= key <= 0xB7:
            return low(embedded)
        if key in (0x63, 0x69, 0x6B, 0x8B, 0x8D):
            return (register,)
        if key in (0x81, 0x83):
            return () if operation == 7 else full(rm)
        if key == 0x80:
            return () if operation == 7 else low(rm)
        if key == 0x86:
            return low(register) + low(rm)
        if key == 0x87:
            return (register,) + full(rm)
        if key in (0x88, 0xC0, 0xD0, 0xD2, 0xFE):
            return low(rm)
        if key in (0x89, 0x8C, 0xC1, 0xD1, 0xD3):
            return full(rm)
        if key == 0x8F:
            return full(rm) + (4,)
        if key == 0x8A:
            return low(register)
        if key == 0x90:
            return (0, 8) if bits & 1 else ()
        if 0x91 <= key <= 0x97:
            return (0, embedded)
        if key in (0x98, 0x9F, 0xA0, 0xA1) or 0xD8 <= key <= 0xDF:
            return (0,)  # cdqe, lahf, mov from an absolute address, `fnstsw %ax`
        if key == 0x99:
            return (2,)
        if key in (0x9C, 0x9D):
            return (4,)  # pushf, popf
        if key in (0x9E, 0xA2, 0xA3):
            return ()
        if 0xA4 <= key <= 0xAF:
            return (0, 1, 6, 7)  # the string instructions
        if key in (0xC2, 0xC3):
            return (4,)
        if key == 0xC6:
            return low(rm) + ((0,) if modrm == 0xF8 else ())
        if key == 0xC7:
            return full(rm) + ((0,) if modrm == 0xF8 else ())
        if key in (0xC8, 0xC9):
            return (4, 5)  # enter, leave
        if 0xE0 <= key <= 0xE2:
            return (1,)  # loop
        if key == 0xE8:
            return _X86_CALL
        if key == 0xF6:
            return () if operation < 2 else low(rm) if operation < 4 else (0,)
        if key == 0xF7:
            return () if operation < 2 else full(rm) if operation < 4 else (0, 2)
        if key == 0xFF:
            return full(rm) if operation < 2 else _X86_CALL if operation < 4 else () if operation < 6 else (4,)
        return _X86_ALL
    if key < 0x200:
        opcode = key & 0xFF
        if opcode == 0x1E and operation == 1:
            return full(rm)  # rdssp
        if opcode in (0x0B, 0x0D, 0x77, 0xA3, 0xC3) or 0x18 <= opcode <= 0x1F or 0x80 <= opcode <= 0x8F:
            return ()  # ud2, prefetch, emms, bt, movnti, nop, jcc
        if 0x40 <= opcode <= 0x4F or opcode in (0x2C, 0x2D, 0x50, 0xAF, 0xB6, 0xB7, 0xB8, 0xBC, 0xBD, 0xBE, 0xBF, 0xC5, 0xD7):
            return (register,)  # cmov, conversions to an integer, masks of vectors, imul, movzx, movsx, bit counts
        if 0x90 <= opcode <= 0x9F:
            return low(rm)  # setcc
        if opcode in (0x7E, 0xA4, 0xA5, 0xAB, 0xAC, 0xAD, 0xB3, 0xBB):
            return full(rm)  # movd to a register, shld, shrd, bts, btr, btc
        if opcode == 0xBA:
            return () if operation == 4 else full(rm)
        if opcode == 0xAE:
            return () if rm is None or operation >= 5 else _X86_ALL  # (`wrfsbase` changes the thread pointer)
        if opcode == 0xB0:
            return (0,) + low(rm)  # cmpxchg
        if opcode == 0xB1:
            return (0,) + full(rm)
        if opcode == 0xC0:
            return low(register) + low(rm)  # xadd
        if opcode == 0xC1:
            return (register,) + full(rm)
        if 0xC8 <= opcode <= 0xCF:
            return (embedded,)  # bswap
        if opcode == 0x31:
            return (0, 2)  # rdtsc
        if opcode == 0xA2:
            return (0, 1, 2, 3)  # cpuid
        if opcode in (0xA0, 0xA8):
            return (4,)  # push of a segment register
        # The rest of what works on vectors: nothing but the registers of vectors, or memory.
        if 0x10 <= opcode <= 0x17 or 0x28 <= opcode <= 0x2B or opcode in (0x2E, 0x2F) or 0x51 <= opcode <= 0x77 or 0x7C <= opcode <= 0x7F:
            return ()
        if opcode in (0xC2, 0xC4, 0xC6) or 0xD0 <= opcode <= 0xFE:
            return ()
        return _X86_ALL
    if key < 0x300:
        if key == 0x28A:
            return low(register)  # movrs
        return (register,) if key >= 0x2F0 or key == 0x28B else ()  # movbe, crc32, adcx, adox; the rest works on vectors
    opcode = key & 0xFF
    return full(rm) if 0x14 <= opcode <= 0x17 else (1,) if 0x60 <= opcode <= 0x63 else ()  # pextr, pcmp?str?


def x86_thread_registers(d, wanted, quiet, pads, entries, anywhere):
    """Follows, through the function with the bytes `d`, the registers that take part in the address of a
    thread-local variable (see `follow_registers`):
    - the thread pointer: loaded with `mov %fs:0, %reg`, moved (`mov %reg, %reg`), or added to something else
      (`add %reg, %reg`, `lea (%reg,%reg), %reg`). The offset of a thread-local variable is the displacement of
      an operand over such a register, or is added to it; what that gives is an address, not followed further;
    - a number loaded with `mov $imm32, %reg` (64 bits). It is the offset of a thread-local variable if the
      register is then used for one: `%fs:0` is added to it (`add %fs:0, %reg`), it is added to the thread
      pointer, or it is the base or the index without a scale of an operand with the `fs` segment that names
      no variable itself.
    `quiet(offset, length)` tells whether the `call` there is of a function that never returns; `pads` is what
    `Elf.landing_pads` gives for the function, `entries` are the offsets where it may be entered and `anywhere`
    tells that it may be at the start of every run (see `follow_registers`).
    Returns ({offset of an instruction: the state before it} for the offsets in `wanted`, the offsets of the
    `mov $imm32, %reg` whose number is used as the offset of a thread-local variable), or None when the function
    cannot be followed: an instruction is not decoded, or a branch leads into the middle of an instruction."""
    instructions = []
    starts = {}
    p = 0
    while p < len(d):
        layout = x86_instruction(d, p)
        if layout is None:
            return None
        starts[p] = len(instructions)
        instructions.append((p, layout))
        p += layout[0]
    broken = []
    states = {}
    used = set()

    def branch(index):
        p, layout = instructions[index]
        length, key, modrm = layout[:3]
        if 0x70 <= key <= 0x7F or 0xE0 <= key <= 0xE3 or key == 0xEB:
            target, falls = p + length + sign_extend(d[p + length - 1], 8), key != 0xEB
        elif key == 0xE9 or 0x180 <= key <= 0x18F:
            target, falls = p + length + struct.unpack_from("<i", d, p + length - 4)[0], key != 0xE9
        elif key in (0xC2, 0xC3, 0xCA, 0xCB, 0xCF, 0x10B):  # ret, iret, ud2
            return (), False, _DIRECT
        elif key == 0xFF and modrm >> 3 & 7 in (4, 5):  # an indirect jump
            return (), False, _INDIRECT
        elif key == 0xE8:
            target = p + length + struct.unpack_from("<i", d, p + length - 4)[0]
            if 0 <= target < len(d):  # a call of a place of the function leads there as well
                if target not in starts:
                    broken.append(p)
                    return (), True, _CALL
                return (starts[target],), True, _CALL
            return (), not quiet(p, length), _CALL
        elif key == 0xFF and modrm >> 3 & 7 in (2, 3):  # an indirect call
            return (), True, _CALL
        elif key in (0xC6, 0xC7) and modrm == 0xF8:  # `xabort`, `xbegin`: where a transaction aborts to
            broken.append(p)
            return None
        else:
            return None
        if not 0 <= target < len(d):
            return (), falls, _DIRECT
        if target not in starts:
            broken.append(p)
            return (), falls, _DIRECT
        return (starts[target],), falls, _DIRECT

    def idle(index):
        layout = instructions[index][1]
        return layout[1] == 0x11F or (layout[1] == 0x90 and not layout[8] & 1)  # nop

    def offsets_used(values):
        used.update(value[1] for value in values if value is not None and value[0] == "offset")

    def added(left, right, final):
        """What the sum of two registers may hold: the thread pointer plus something else is still used as the
        thread pointer; plus the offset of a thread-local variable it is an address."""
        values = set()
        for u in left:
            for v in right:
                kinds = {None if w is None else w[0] for w in (u, v)}
                if kinds == {"tp", None}:
                    values.add(("tp", 0))
                else:
                    values.add(None)
                    if final and kinds == {"tp", "offset"}:
                        offsets_used((u, v))
        return frozenset(values)

    def step(index, state, final=False):
        p, layout = instructions[index]
        _, key, modrm, sib, displacement, kind, _, _, bits = layout
        if final and p in wanted:
            states[p] = dict(state)
        result = None  # (register, what this instruction leaves in it), if that is followed
        if modrm >= 0 and not bits & _X86_ADDRESS_SIZE:
            register = modrm >> 3 & 7 | (bits & 4) << 1
            if modrm >= 0xC0:
                rm = modrm & 7 | (bits & 1) << 3
                if bits & 8:
                    if key == 0x89:  # mov %register, %rm
                        result = (rm, state.get(register, _UNKNOWN))
                    elif key == 0x8B:  # mov %rm, %register
                        result = (register, state.get(rm, _UNKNOWN))
                    elif key == 0x01:  # add %register, %rm
                        result = (rm, added(state.get(register, _UNKNOWN), state.get(rm, _UNKNOWN), final))
                    elif key == 0x03:  # add %rm, %register
                        result = (register, added(state.get(rm, _UNKNOWN), state.get(register, _UNKNOWN), final))
                    elif key == 0xC7 and modrm & 0x38 == 0:  # mov $imm32, %rm
                        result = (rm, frozenset({("offset", p)}))
            elif kind != _X86_RIP:
                parts = []  # the base and the index without a scale: the registers that the operand adds up
                if kind != _X86_NO_BASE:
                    parts.append((modrm if sib < 0 else sib) & 7 | (bits & 1) << 3)
                if 0 <= sib < 0x40 and sib >> 3 & 7 | (bits & 2) << 2 != 4:
                    parts.append(sib >> 3 & 7 | (bits & 2) << 2)
                if final and len(parts) == 2 and not bits & _X86_FS:
                    added(state.get(parts[0], _UNKNOWN), state.get(parts[1], _UNKNOWN), True)  # (tells the offsets that are used)
                if bits & _X86_FS:
                    # (With a negative displacement the operand names a thread-local variable itself, and its
                    # registers count within the variable.)
                    if not kind or struct.unpack_from("<i", d, p + displacement)[0] >= 0:
                        if final:
                            for part in parts:
                                offsets_used(state.get(part, _UNKNOWN))
                        if kind == _X86_NO_BASE and sib & 0x3F == 0x25 and not bits & 2 and bits & 8:
                            if d[p + displacement : p + displacement + 4] == b"\0\0\0\0":
                                if key == 0x8B:  # mov %fs:0, %register
                                    result = (register, _THREAD_POINTER)
                                elif key == 0x03 and final:  # add %fs:0, %register
                                    offsets_used(state.get(register, _UNKNOWN))
                elif key == 0x8D and bits & 8 and not kind and modrm < 0x40 and parts:  # lea without a displacement
                    values = state.get(parts[0], _UNKNOWN)
                    if len(parts) == 2:
                        values = added(values, state.get(parts[1], _UNKNOWN), final)
                    result = (register, values)
        for written in x86_written(d, p, layout):
            state.pop(written, None)
        if result is not None and result[1] != _UNKNOWN:
            state[result[0]] = result[1]

    if pads is not None:
        # In instructions: a call belongs to a range by its last byte (the unwinder looks before where it returns).
        if any(pad not in starts for pad in pads):
            return None
        lasts = [p + layout[0] - 1 for p, layout in instructions]
        pads = {
            starts[pad]: [(bisect.bisect_left(lasts, first), bisect.bisect_left(lasts, end)) for first, end in ranges]
            for pad, ranges in pads.items()
        }
    if any(entry not in starts for entry in entries):
        return None
    order, before = follow_registers(len(instructions), branch, idle, step, pads, {starts[entry] for entry in entries}, anywhere)
    if broken:
        return None
    for start, end in zip(order, order[1:] + [len(instructions)]):
        state = dict(before.get(start, {}))
        for index in range(start, end):
            step(index, state, True)
    return states, used


def compare_x86_64(a, sa, b, sb, size, depth=0, fields=None):
    """The instructions of the function are decoded (their layout only) to know where they start and where
    their fields are. These fields of an instruction depend on addresses, and have to lead to the same thing
    on both sides, also where their bytes are the same:
    - the displacement of `call`, `jmp`, `jcc`, or the 32-bit displacement of a memory operand relative to the
      instruction pointer: the same target, counted from the end of the instruction (the address 0 on both
      sides is an undefined weak symbol);
    - a 32-bit offset from the thread pointer (negative: the TLS segment ends at the thread pointer) that leads
      to the same thread-local variable:
      - the displacement of a memory operand with the `fs` segment, other than `%fs:(%rip)`;
      - the displacement over a register that may hold the thread pointer or a sum with it (as the base, or
        as the index without a scale), or the immediate of `add $imm32, %reg` to such a register;
      - the immediate of `mov $imm32, %reg` to a 64-bit register that is then used as an offset from the
        thread pointer.
      The last two are what the compiler and the linker make of the TLS models other than local-exec, and of
      the address of a thread-local variable; see `x86_thread_registers` for how the registers are followed.
    Where the bytes of an instruction differ, every byte that differs must be in one such field of 32 bits,
    and nothing is accepted because it could be an address: over a register, the field is one only if the
    register holds the thread pointer on every path that leads to the instruction. An instruction other than
    a branch that has the address-size prefix, or a segment prefix other than `fs`, has no such field.
    Anything else that differs is a difference, and so is a function with what is not decoded as an
    instruction, or one that uses the thread pointer in a register and whose registers cannot be followed.

    `fields`, if given, receives (offset of the instruction, offset of the field, its kind, target or TLS
    offset in `a`, in `b`) of every difference that was accepted: it is for the tests."""
    da, db = a.read(sa, size), b.read(sb, size)
    stats = Counter()
    notes = []

    def differ(offset, reason):
        stats["different"] += 1
        if len(notes) < 8:
            notes.append(f"+{offset:#x}: {reason}")

    if da is None or db is None:
        differ(0, "the code is not in the file")
        return stats, notes
    fa, fb = (sa, size), (sb, size)

    def quiet(offset, length):
        """Whether the `call` there is of a function that is seen never to return, on both sides."""
        ta = sa + offset + length + struct.unpack_from("<i", da, offset + length - 4)[0]
        tb = sb + offset + length + struct.unpack_from("<i", db, offset + length - 4)[0]
        return never_returns(a, ta) and never_returns(b, tb)

    instructions = []  # (offset, layout)
    forms = set()  # the offsets of the instructions that may add the offset of a thread-local variable to a register
    follow = False  # whether the registers have to be followed for them
    # The places of the function whose address it takes: it may be entered there, by its own indirect jumps or
    # by what the address is passed to.
    taken = set()
    p = 0
    while p < size:
        layout = x86_instruction(da, p)
        if layout is None or p + layout[0] > size:
            differ(p, f"what is not decoded as an instruction: {da[p : p + 15].hex()}")
            return stats, notes
        instructions.append((p, layout))
        length, key, modrm, sib, displacement, kind, immediate, immediate_size, bits = layout
        if kind == _X86_RIP:
            for code in (da, db):
                taken.add(p + length + struct.unpack_from("<i", code, p + displacement)[0])
        elif key in (0xE8, 0xE9) or 0x180 <= key <= 0x18F or bits & (_X86_ADDRESS_SIZE | _X86_SEGMENT):
            pass
        elif bits & _X86_FS:
            # `%fs:0`, or registers in an operand with the `fs` segment that names no variable itself: the
            # thread pointer gets into a register, or a register is used as an offset from it.
            # (`%fs:0x28`, where the stack protector keeps its value, is neither.)
            value = struct.unpack_from("<i", da, p + displacement)[0] if kind else 0
            registers = kind == _X86_BASE or (0 <= sib < 0x40 and sib >> 3 & 7 | (bits & 2) << 2 != 4)
            follow = follow or value == 0 or (value > 0 and registers)
        elif kind == _X86_BASE or (immediate_size == 4 and bits & 8 and (key == 0x05 or key in (0xC7, 0x81) and modrm & 0xF8 == 0xC0)):
            forms.add(p)
            follow = follow or da[p : p + length] != db[p : p + length]
        p += length
    thread = ()  # what `x86_thread_registers` tells
    if forms and follow:
        points_a, points_b = entry_points(a, sa, size), entry_points(b, sb, size)
        if points_a is not None and points_b is not None:  # (else the registers are not followed)
            pads = same_landing_pads(a, sa, b, sb, size)
            entries = points_a[0] | points_b[0] | (taken & {offset for offset, _ in instructions})
            thread = x86_thread_registers(da, forms, quiet, pads, entries, points_a[1] or points_b[1]) or ()
        if not thread:
            differ(0, "the registers that may hold the thread pointer cannot be followed")
            return stats, notes

    for p, layout in instructions:
        length, key, modrm, sib, displacement, kind, immediate, immediate_size, bits = layout
        q = p + length
        changed = da[p:q] != db[p:q]
        field = what = None
        exact = True  # whether a register that the field is added to holds the thread pointer on every path
        if key in (0xE8, 0xE9) or 0x180 <= key <= 0x18F:
            field, what = immediate, "branch"
        elif 0x70 <= key <= 0x7F or 0xE0 <= key <= 0xE3 or key == 0xEB:
            if not changed:
                target = q + sign_extend(da[q - 1], 8)
                reason = same_target(a, sa + target, b, sb + target, fa, fb, depth)
                if reason:
                    differ(p, f"branch to {reason}")
                continue
        elif bits & (_X86_ADDRESS_SIZE | _X86_SEGMENT) or (kind == _X86_RIP and bits & _X86_FS):
            # Addresses of 32 bits, and segments other than `fs`: not what a compiler makes for 64-bit code.
            if kind == _X86_RIP and not changed:
                differ(p, f"an address in a form that is not known: {da[p:q].hex()}")
                continue
        elif kind == _X86_RIP:
            field, what = displacement, "address"
        elif bits & _X86_FS:
            if kind:  # with the `fs` segment, only the displacement of the operand is such a field
                field, what = displacement, "thread-local, fs"
        elif p in forms and thread:
            state = thread[0][p]
            if kind == _X86_BASE:
                base = (modrm if sib < 0 else sib) & 7 | (bits & 1) << 3
                index = sib >> 3 & 7 | (bits & 2) << 2 if 0 <= sib < 0x40 else 4
                held = [state.get(base, _UNKNOWN)] + ([state.get(index, _UNKNOWN)] if index != 4 else [])
                if any(("tp", 0) in values for values in held):
                    field, what, exact = displacement, "thread-local, base", _THREAD_POINTER in held
            elif key == 0xC7:
                if p in thread[1]:
                    field, what = immediate, "thread-local, mov"
            else:  # add $imm32, %reg
                values = state.get(0 if key == 0x05 else modrm & 7 | (bits & 1) << 3, _UNKNOWN)
                if ("tp", 0) in values:
                    field, what, exact = immediate, "thread-local, add", values == _THREAD_POINTER
        at = p
        if changed:
            first = next(k for k in range(length) if da[p + k] != db[p + k])
            last = next(k for k in range(length - 1, -1, -1) if da[p + k] != db[p + k])
            at = p + first
            if field is None or not exact or not field <= first or not last < field + 4 or x86_instruction(db, p) != layout:
                differ(at, f"{da[p:q].hex()} / {db[p:q].hex()}")
                continue
        elif field is None:
            continue
        va, vb = struct.unpack_from("<i", da, p + field)[0], struct.unpack_from("<i", db, p + field)[0]
        if what.startswith("thread-local"):
            if not changed and va >= 0:
                continue  # the same place after the thread pointer, which is not of a thread-local variable
            # Thread-local variables are addressed by their offset from the end of the TLS segment.
            if not (-a.tls_size <= va < 0 and -b.tls_size <= vb < 0):
                differ(at, f"{da[p:q].hex()} / {db[p:q].hex()}")
                continue
            reason = same_tls(a, a.tls_size + va, b, b.tls_size + vb)
            if reason:
                differ(at, reason)
                continue
            if changed:
                stats["thread-local"] += 1
        else:
            va += sa + q
            vb += sb + q
            width = x86_vector_width(da, p, key, bits) if what == "address" else None
            reason = same_target(a, va, b, vb, fa, fb, depth, width=width)
            if reason:
                differ(at, f"{what} {'to' if what == 'branch' else 'of'} {reason}")
                continue
            if changed:
                stats["moved branch target" if what == "branch" else "moved address"] += 1
        if changed and fields is not None:
            fields.append((p, p + field, what, va, vb))
    return stats, notes


def compare_function(a, fa, b, fb, depth=0):
    """`fa`, `fb` are (start, size). Returns (identical, statistics, notes)."""
    if fa[1] != fb[1]:
        return False, Counter(), [f"size {fa[1]} / {fb[1]}"]
    if a.machine != b.machine:
        raise RuntimeError("the binaries are for different architectures")
    if a.machine == EM_AARCH64:
        stats, notes = compare_aarch64(a, fa[0], b, fb[0], fa[1], depth)
    elif a.machine == EM_X86_64:
        stats, notes = compare_x86_64(a, fa[0], b, fb[0], fa[1], depth)
    else:
        raise RuntimeError(f"unsupported machine {a.machine:#x}")
    return not stats["different"], stats, notes


def shared_name(a, function, b):
    """Whether a name of the function of `a`, given as (start, size, names), is the name of several functions in
    `a` or in `b`. Functions that are local to their files can have one name in several of them, and then the
    name does not tell which function of `b` is the same function; a call does, see `call_target`."""
    for name in function[2]:
        if name.startswith(UNNAMED_AFTER):
            name = name[len(UNNAMED_AFTER) :]  # (code without a symbol is told by the function before it)
        (exact_a, all_a), (exact_b, all_b) = a.starts_named(name), b.starts_named(name)
        if len(exact_a) == 1 and len(exact_b) == 1:
            continue  # one function in each has this very name, with the suffix of a promoted symbol if any
        if len(all_a) > 1 or len(all_b) > 1:
            return True
    return False


def call_target(elf, return_address):
    """The start of what the direct call that returns to `return_address` calls (the function behind a thunk),
    None if no direct call is there. Two functions with identical code call the same function at the same
    place, whatever the names of the functions are."""
    if elf.machine == EM_AARCH64:
        code = elf.read(return_address - 4, 4)
        if code is None or code[3] >> 2 != 0b100101:  # bl
            return None
        target = return_address - 4 + sign_extend(struct.unpack("<I", code)[0] & 0x3FFFFFF, 26) * 4
    else:
        code = elf.read(return_address - 5, 5)
        if code is None or code[0] != 0xE8:  # call rel32
            return None
        target = return_address + struct.unpack_from("<i", code, 1)[0]
    return elf.through_thunk(target)


def match_function(a, function, b):
    """Find in `b` the function of `a` given as (start, size, names). Returns ((start, size) of its counterpart,
    whether the two are identical, statistics, notes); None if `b` has no function with any of the names.
    The names have to tell which function of `b` it is: for a name that several functions have (see
    `shared_name`) the result is (None, False, no statistics, a note), whatever their code is.
    A function with several names (the linker folds functions with identical code) can be several functions
    of `b`: then it is identical only if it is identical to each of them, and the one returned is the first
    that is not."""
    start, size, names = function
    candidates = []
    for name in names:
        for candidate in b.by_name(name):
            if candidate not in candidates:
                candidates.append(candidate)
    if not candidates:
        return None
    if shared_name(a, function, b):
        return None, False, Counter(), ["several functions have this name, which does not tell them apart"]
    best = None
    for candidate in candidates:
        csize = candidate[1]
        if csize == 0:
            other = b.function_at(candidate[0])
            csize = other[1] if other else 0
        identical, stats, notes = compare_function(a, (start, size), b, (candidate[0], csize))
        result = ((candidate[0], csize), identical, stats, notes)
        if best is None or (not identical and (best[1] or (csize == size and best[0][1] != size))):
            best = result
    return best
