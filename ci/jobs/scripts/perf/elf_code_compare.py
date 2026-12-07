"""Read functions out of two ELF executables (aarch64 or x86-64) and tell whether a function has the same
machine code in both, apart from what legitimately depends on where the code and its targets were placed.
Used by `code_placement.py`.

No disassembler and no external tools: the symbol table gives the functions, and every address-dependent field
is checked by resolving its target on both sides to the same symbol and offset. A target that no symbol covers
is never taken on trust: code has to be at the same distance after a function of the same name, writable data
at the same distance after a symbol of the same name, and read-only data has to hold the same bytes.

- aarch64: every instruction word is decoded as far as needed: `b`/`bl`, `adr`, `adrp` followed by the `add` or
  the load/store that consumes the page address.
- x86-64: the layout of every instruction is decoded (prefixes, opcode, ModRM, displacement, immediate; no
  operands or mnemonics). Bytes may differ only inside the 32-bit displacement of a `call`/`jmp`/`jcc` or of an
  operand relative to the instruction pointer, when the target is the same symbol and offset on both sides, or
  inside a 32-bit offset from the thread pointer that leads to the same thread-local variable. Equal bytes need
  no check: a displacement that stayed the same after the function moved while its target is another function
  at exactly the same distance is not a realistic case.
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
                tls.append((st_value, st_size, st_name))
        functions.sort()
        objects.sort()
        self.functions = functions
        self.function_addrs = [f[0] for f in functions]
        self.objects = objects
        self.object_addrs = [o[0] for o in objects]
        tls.sort()
        self.tls = tls
        self.tls_offsets = [t[0] for t in tls]
        self._by_name = None
        self._relocated = None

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
                j = bisect.bisect_left(self.object_addrs, start)
                k = bisect.bisect_right(self.object_addrs, start)
                names = frozenset(self.name(o[2]) for o in self.objects[j:k])
                return ("sym", names, vaddr - start, start, max(o[1] for o in self.objects[j:k]))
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

    def through_thunk(self, vaddr):
        """The destination of an aarch64 range-extension thunk that starts at `vaddr`; `vaddr` itself otherwise."""
        if self.machine != EM_AARCH64:
            return vaddr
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


_same_callee = {}


def same_tls(a, offset_a, b, offset_b):
    """Compare two offsets of the TLS segments. Returns None when they are in the same thread-local variable."""
    ta, tb = a.tls_target(offset_a), b.tls_target(offset_b)
    if ta is None or tb is None:
        return "an unnamed place of the TLS segment"
    return None if ta[1] == tb[1] and ta[0] & tb[0] else f"thread-local {sorted(ta[0])[0]}+{ta[1]:#x} / {sorted(tb[0])[0]}+{tb[1]:#x}"


def same_names(names_a, names_b):
    return bool({normalize(name) for name in names_a} & {normalize(name) for name in names_b})


# The bytes of read-only data without a name that have to be the same when it is not known how many are read.
# It covers every operand of x86-64 but a vector of 512 bits, whose size `compare_x86_64` tells. What is read
# further through an address that the code only takes (`lea`, `adr`) is not compared.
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
        return f"code without a name in {ta[1]}"
    if ta[2] & SHF_WRITE:
        # Writable data without a symbol has no contents to compare by (they change at run time, and
        # `.bss` has none): the same distance after a symbol of the same name.
        sa, sb = a.preceding_symbol(va), b.preceding_symbol(vb)
        if sa is not None and sb is not None and sa[1] == sb[1] and same_names(sa[0], sb[0]):
            return None
        return f"data without a name in {ta[1]}"
    # Read-only data without a symbol (constants, strings): the same bytes, as many as are read, or a
    # window of them when that is not known. Or a table of offsets relative to itself that leads to the
    # same places of the function (a switch on x86-64).
    count = UNNAMED_DATA_WINDOW if width is None else width
    da, db = a.read(va, count), b.read(vb, count)
    if da is not None and da == db:
        return None
    if function_a is not None:
        sa, size = function_a
        sb, _ = function_b
        entries = 0
        for i in range(0, 4096, 4):
            ea, eb = a.read(va + i, 4), b.read(vb + i, 4)
            if ea is None or eb is None:
                break
            pa = va + struct.unpack("<i", ea)[0]
            pb = vb + struct.unpack("<i", eb)[0]
            if not (sa <= pa < sa + size):
                break
            if pa - sa != pb - sb:
                return "a table of offsets with other targets"
            entries += 1
        if entries:
            return None
    return f"other bytes of data without a name in {ta[1]}"


def written_registers(w):
    """General registers that an aarch64 instruction writes, as far as it matters for following an `adrp`."""
    group = (w >> 25) & 0xF
    if w >> 26 == 0b100101 or w & 0xFFFFFC1F == 0xD63F0000:  # bl, blr: the callee may change these
        return list(range(19)) + [30]
    if group in (0b1000, 0b1001, 0b0101, 0b1101):  # data processing
        return [w & 31]
    if group & 0b0101 == 0b0100:  # loads and stores
        if w & (1 << 26):
            return []  # SIMD and floating-point registers
        if w & 0x3B000000 == 0x18000000:  # load of a literal
            return [w & 31]
        written = []
        if w & 0x3A000000 == 0x28000000:  # pair
            if w & (1 << 22):
                written += [w & 31, (w >> 10) & 31]
            if w & (1 << 23) or not w & (1 << 24):
                written.append((w >> 5) & 31)  # writeback of the base
        elif w & 0x3A000000 == 0x38000000:
            if (w >> 22) & 3:
                written.append(w & 31)
            if not w & (1 << 24) and w & (1 << 10):
                written.append((w >> 5) & 31)  # writeback of the base
        return written
    return []


def compare_aarch64(a, sa, b, sb, size, depth=0):
    wa = struct.unpack(f"<{size // 4}I", a.read(sa, size & ~3))
    wb = struct.unpack(f"<{size // 4}I", b.read(sb, size & ~3))
    stats = Counter()
    notes = []
    fa, fb = (sa, size), (sb, size)
    # register -> (kind, value in a, value in b): "mem" is an address of the image (after `adrp`, and after the
    # `add` that completes it), "tls" is an offset in the TLS segment (after `mrs ..., tpidr_el0`).
    known = {}
    pending = {}  # register -> index of an `add` of the upper part of a TLS offset that differs and is not checked yet
    # The thread pointer is followed by a control block of 16 bytes, then the segment at its alignment.
    tcb_a = (16 + a.tls_align - 1) & ~(a.tls_align - 1)
    tcb_b = (16 + b.tls_align - 1) & ~(b.tls_align - 1)

    def differ(index, reason):
        stats["different"] += 1
        if len(notes) < 8:
            notes.append(f"+{index * 4:#x}: {reason}")

    # The pages of all `adrp` of the function, for the uses that are not followed.
    all_pages = set()
    for index, (x, y) in enumerate(zip(wa, wb)):
        if x & 0x9F000000 == 0x90000000 and (x ^ y) & 0x9F00001F == 0:
            imm_x = sign_extend(((x >> 5) & 0x7FFFF) << 2 | (x >> 29) & 3, 21)
            imm_y = sign_extend(((y >> 5) & 0x7FFFF) << 2 | (y >> 29) & 3, 21)
            all_pages.add((((sa + index * 4) & ~0xFFF) + (imm_x << 12), ((sb + index * 4) & ~0xFFF) + (imm_y << 12)))

    def check(kind, va, vb, width=None):
        return same_tls(a, va, b, vb) if kind == "tls" else same_target(a, va, b, vb, fa, fb, depth, width=width)

    def forget(register):
        known.pop(register, None)
        if register in pending:
            differ(pending.pop(register), "an offset from the thread pointer that leads nowhere known")

    for index, (x, y) in enumerate(zip(wa, wb)):
        pa, pb = sa + index * 4, sb + index * 4
        top = x >> 26
        keep = None  # a register that this instruction sets to a known value
        if top in (0b000101, 0b100101) and y >> 26 == top:  # b, bl
            reason = same_target(a, pa + sign_extend(x & 0x3FFFFFF, 26) * 4, b, pb + sign_extend(y & 0x3FFFFFF, 26) * 4, fa, fb, depth)
            if reason:
                differ(index, f"branch to {reason}")
            elif x != y:
                stats["moved branch target"] += 1
        elif x & 0x1F000000 == 0x10000000 and (x ^ y) & 0x9F00001F == 0:  # adr, adrp with the same register
            imm_x = sign_extend(((x >> 5) & 0x7FFFF) << 2 | (x >> 29) & 3, 21)
            imm_y = sign_extend(((y >> 5) & 0x7FFFF) << 2 | (y >> 29) & 3, 21)
            if x >> 31:
                forget(x & 31)
                known[x & 31] = ("mem", (pa & ~0xFFF) + (imm_x << 12), (pb & ~0xFFF) + (imm_y << 12))
                keep = x & 31
                stats["adrp"] += 1
            else:
                reason = same_target(a, pa + imm_x, b, pb + imm_y, fa, fb, depth)
                if reason:
                    differ(index, f"adr of {reason}")
                else:
                    forget(x & 31)
                    known[x & 31] = ("mem", pa + imm_x, pb + imm_y)
                    keep = x & 31
                    if x != y:
                        stats["moved address"] += 1
        elif x & 0xFFFFFFE0 == 0xD53BD040 and x == y:  # mrs ..., tpidr_el0
            forget(x & 31)
            known[x & 31] = ("tls", -tcb_a, -tcb_b)
            keep = x & 31
        else:
            base = (x >> 5) & 31
            is_add = x & 0x7F800000 == 0x11000000  # add with a 12-bit immediate, possibly shifted by 12
            is_mem = x & 0x3B000000 == 0x39000000  # load/store with an unsigned scaled 12-bit offset
            if (is_add or is_mem) and base in known and (x ^ y) & ~(0xFFF << 10) == 0:
                scale = 0
                if is_mem:
                    scale = x >> 30
                    if x & (1 << 26) and x & (1 << 23):  # 128-bit SIMD register
                        scale = 4
                elif x & (1 << 22):
                    scale = 12
                kind, base_a, base_b = known[base]
                va, vb = base_a + (((x >> 10) & 0xFFF) << scale), base_b + (((y >> 10) & 0xFFF) << scale)
                upper = is_add and scale == 12  # the lower part follows
                reason = None if upper else check(kind, va, vb, (1 << scale) if is_mem else None)
                if reason is None:
                    if not upper:
                        stats["thread-local" if kind == "tls" else "address"] += 1
                        pending.pop(base, None)
                    if is_add:
                        destination = x & 31
                        if upper and x != y:
                            pending[destination] = pending.pop(base, index) if destination == base else index
                        elif destination != base:
                            forget(destination)
                        known[destination] = (kind, va, vb)
                        keep = destination
                elif x != y:
                    # The register may hold another page here than the one seen last in address order.
                    la, lb = ((x >> 10) & 0xFFF) << scale, ((y >> 10) & 0xFFF) << scale
                    if not upper and any(same_target(a, page_a + la, b, page_b + lb, fa, fb, depth, strict=True) is None for page_a, page_b in all_pages):
                        stats["address"] += 1
                    else:
                        differ(index, f"{'thread-local' if kind == 'tls' else 'address'} of {reason}")
                # An unchanged instruction that does not lead to the same place is not a use of the known
                # register: the instructions are followed in address order, not in the order of execution.
            elif x == y and x & 0xFFE0FFE0 == 0xAA0003E0 and (x >> 16) & 31 in known:  # mov of a known register
                forget(x & 31)
                known[x & 31] = known[(x >> 16) & 31]
                keep = x & 31
            elif x != y and (is_add or is_mem) and (x ^ y) & ~(0xFFF << 10) == 0 and not (is_add and x & (1 << 22)):
                # The low 12 bits of an address whose page came here in a way that was not followed (through
                # the stack, or from another path): accept them when they complete a page of this function
                # to the same place of a symbol on both sides. A place without a name is not enough here:
                # the field can as well be a number that the change altered.
                scale = 0
                if is_mem:
                    scale = x >> 30
                    if x & (1 << 26) and x & (1 << 23):
                        scale = 4
                la, lb = ((x >> 10) & 0xFFF) << scale, ((y >> 10) & 0xFFF) << scale
                if any(same_target(a, page_a + la, b, page_b + lb, fa, fb, depth, strict=True) is None for page_a, page_b in all_pages):
                    stats["address"] += 1
                else:
                    differ(index, f"{x:08x} / {y:08x}")
            elif x != y:
                differ(index, f"{x:08x} / {y:08x}")
        for register in written_registers(x):
            if register != keep:
                forget(register)
    for index in pending.values():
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


def x86_thread_registers(d):
    """The registers that the function with the bytes `d` may use for the thread pointer, as its instructions
    tell in any order (not along the paths of the execution). Returns two sets of register numbers:
    - those that hold the thread pointer or a sum with it: loaded with `mov %fs:0, %reg`, and what such a
      register is moved to (`mov %reg, %reg`) or added to (`add %reg, %reg`, `lea (%reg,%reg), %reg`). The offset
      of a thread-local variable is the displacement of an operand over such a register, or is added to it;
    - those that hold an offset from the thread pointer: `%fs:0` is added to them (`add %fs:0, %reg`), or they
      are the base or the unscaled index of an operand with the `fs` segment that names no variable itself.
      The offset of a thread-local variable is loaded into such a register."""
    holders, offsets = set(), set()
    moves = []  # (from, to) of the 64-bit instructions that carry the value of a register on into another one
    p = 0
    while p < len(d):
        layout = x86_instruction(d, p)
        if layout is None:
            break
        length, key, modrm, sib, displacement, kind, _, _, bits = layout
        if modrm >= 0 and not bits & _X86_ADDRESS_SIZE:
            register = modrm >> 3 & 7 | (bits & 4) << 1
            if modrm >= 0xC0:
                if bits & 8 and key in (0x89, 0x01):  # mov %register, %rm; add %register, %rm
                    moves.append((register, modrm & 7 | (bits & 1) << 3))
                elif bits & 8 and key in (0x8B, 0x03):  # mov %rm, %register; add %rm, %register
                    moves.append((modrm & 7 | (bits & 1) << 3, register))
            elif kind != _X86_RIP:
                added = []  # the base and the index without a scale: the registers that the operand adds up
                if kind != _X86_NO_BASE:
                    added.append((modrm if sib < 0 else sib) & 7 | (bits & 1) << 3)
                if 0 <= sib < 0x40 and sib >> 3 & 7 | (bits & 2) << 2 != 4:
                    added.append(sib >> 3 & 7 | (bits & 2) << 2)
                if not bits & _X86_FS:
                    if key == 0x8D and bits & 8:  # lea
                        moves += [(source, register) for source in added]
                elif not kind or struct.unpack_from("<i", d, p + displacement)[0] >= 0:
                    # (With a negative displacement the operand names a thread-local variable itself, and its
                    # registers count within the variable.)
                    offsets.update(added)
                    if kind == _X86_NO_BASE and sib & 0x3F == 0x25 and not bits & 2 and bits & 8:
                        if d[p + displacement : p + displacement + 4] == b"\0\0\0\0":
                            if key == 0x8B:  # mov %fs:0, %reg
                                holders.add(register)
                            elif key == 0x03:  # add %fs:0, %reg
                                offsets.add(register)
        p += length
    grown = True
    while grown:
        grown = False
        for source, target in moves:
            if source in holders and target not in holders:
                holders.add(target)
                grown = True
    return holders, offsets


def compare_x86_64(a, sa, b, sb, size, depth=0, fields=None):
    """The instructions of the function are decoded (their layout only) to know where they start and where
    their fields are. Where the bytes differ, every byte that differs must be in one of these fields of an
    instruction, and the field must lead to the same thing on both sides:
    - the 32-bit displacement of `call`, `jmp`, `jcc`, or of a memory operand relative to the instruction
      pointer: the same target, counted from the end of the instruction (the address 0 on both sides is an
      undefined weak symbol);
    - a 32-bit offset from the thread pointer (negative: the TLS segment ends at the thread pointer) that leads
      to the same thread-local variable:
      - the displacement of a memory operand with the `fs` segment, other than `%fs:(%rip)`;
      - the displacement over a register that holds the thread pointer or a sum with it (as the base, or as
        the index without a scale), or the immediate of `add $imm32, %reg` to such a register;
      - the immediate of `mov $imm32, %reg` to a 64-bit register that holds an offset from the thread pointer.
      The last two are what the compiler and the linker make of the TLS models other than local-exec, and of
      the address of a thread-local variable; see `x86_thread_registers` for the registers.
    An instruction other than a branch that has the address-size prefix, or a segment prefix other than `fs`,
    has no such field. Anything else that differs is a difference, and so is everything from an instruction
    that is not decoded on, if the bytes differ there.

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
    if da == db:
        return stats, notes
    fa, fb = (sa, size), (sb, size)
    stop = size  # the end of the last difference
    while da[stop - 1] == db[stop - 1]:
        stop -= 1
    changed = []  # (offset, layout) of the instructions with other bytes
    p = 0
    while p < stop:
        layout = x86_instruction(da, p)
        if layout is None:
            differ(p, f"other bytes in or after what is not decoded as an instruction: {da[p : p + 15].hex()}")
            break
        q = p + layout[0]
        if da[p:q] != db[p:q]:
            changed.append((p, layout))
        p = q
    thread = None  # the registers for the thread pointer, once they are needed
    for p, layout in changed:
        length, key, modrm, sib, displacement, kind, immediate, immediate_size, bits = layout
        q = p + length
        first = next(k for k in range(length) if da[p + k] != db[p + k])
        last = next(k for k in range(length - 1, -1, -1) if da[p + k] != db[p + k])
        in_displacement = kind and displacement <= first and last < displacement + 4
        in_immediate = immediate_size == 4 and immediate <= first
        field = what = None
        if key in (0xE8, 0xE9) or 0x180 <= key <= 0x18F:
            if in_immediate:
                field, what = immediate, "branch"
        elif bits & (_X86_ADDRESS_SIZE | _X86_SEGMENT):
            pass  # addresses of 32 bits, and segments other than `fs`: not what a compiler makes for 64-bit code
        elif kind == _X86_RIP:
            if in_displacement and not bits & _X86_FS:
                field, what = displacement, "address"
        elif in_displacement and bits & _X86_FS:
            field, what = displacement, "thread-local, fs"
        elif bits & _X86_FS:
            pass  # with the `fs` segment, only the displacement of the operand is such a field
        elif in_displacement and kind == _X86_BASE or (
            in_immediate and bits & 8 and (key == 0x05 or key in (0xC7, 0x81) and modrm & 0xF8 == 0xC0)
        ):
            if thread is None:
                thread = x86_thread_registers(da)
            holders, offsets = thread
            if key == 0x05:  # add $imm32, %rax
                if 0 in holders:
                    field, what = immediate, "thread-local, add"
            elif in_immediate:
                register = modrm & 7 | (bits & 1) << 3
                if key == 0xC7 and register in offsets:
                    field, what = immediate, "thread-local, mov"
                elif key == 0x81 and register in holders:
                    field, what = immediate, "thread-local, add"
            else:
                base = (modrm if sib < 0 else sib) & 7 | (bits & 1) << 3
                index = sib >> 3 & 7 | (bits & 2) << 2 if 0 <= sib < 0x40 else 4
                if base in holders or (index != 4 and index in holders):
                    field, what = displacement, "thread-local, base"
        if field is None or x86_instruction(db, p) != layout:
            differ(p + first, f"{da[p:q].hex()} / {db[p:q].hex()}")
            continue
        va, vb = struct.unpack_from("<i", da, p + field)[0], struct.unpack_from("<i", db, p + field)[0]
        if what.startswith("thread-local"):
            # Thread-local variables are addressed by their offset from the end of the TLS segment.
            if not (-a.tls_size <= va < 0 and -b.tls_size <= vb < 0):
                differ(p + first, f"{da[p:q].hex()} / {db[p:q].hex()}")
                continue
            reason = same_tls(a, a.tls_size + va, b, b.tls_size + vb)
            if reason:
                differ(p + first, reason)
                continue
            stats["thread-local"] += 1
        else:
            va += sa + q
            vb += sb + q
            width = None
            if key & 0x2000:
                # An operand of 512 bits that is not broadcast from one element (the bits L'L and b of the
                # third byte of EVEX after 62) reads more than the window of `same_target`.
                evex = next(k for k in range(p, q) if not _X86_PREFIX[da[k]])
                if da[evex + 3] & 0x70 == 0x40:
                    width = 64
            reason = same_target(a, va, b, vb, fa, fb, depth, width=width)
            if reason:
                differ(p + first, f"{what} {'to' if what == 'branch' else 'of'} {reason}")
                continue
            stats["moved branch target" if what == "branch" else "moved address"] += 1
        if fields is not None:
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


def match_function(a, function, b):
    """Find in `b` the function of `a` given as (start, size, names). Returns (start, size) of the best
    candidate, preferring one with identical code, and whether that one is identical. None if `b` has no
    function with any of the names."""
    start, size, names = function
    candidates = []
    for name in names:
        for candidate in b.by_name(name):
            if candidate not in candidates:
                candidates.append(candidate)
    if not candidates:
        return None
    best = None
    for candidate in candidates:
        csize = candidate[1]
        if csize == 0:
            other = b.function_at(candidate[0])
            csize = other[1] if other else 0
        identical, stats, notes = compare_function(a, (start, size), b, (candidate[0], csize))
        result = ((candidate[0], csize), identical, stats, notes)
        if identical:
            return result
        if best is None or (csize == size and best[0][1] != size):
            best = result
    return best
