"""Read functions out of two ELF executables (aarch64 or x86-64) and tell whether a function has the same
machine code in both, apart from what legitimately depends on where the code and its targets were placed.
Used by `code_placement.py`.

No disassembler and no external tools: the symbol table gives the functions, and every address-dependent field
is checked by resolving its target on both sides to the same symbol and offset (or, for unnamed read-only data,
to the same bytes).

- aarch64: every instruction word is decoded as far as needed: `b`/`bl`, `adr`, `adrp` followed by the `add` or
  the load/store that consumes the page address.
- x86-64: bytes are compared; a run of differing bytes must be a 32-bit PC-relative displacement whose target is
  the same symbol and offset on both sides. Equal bytes need no check: a displacement that stayed the same after
  the function moved while its target is another function at exactly the same distance is not a realistic case.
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


def same_target(a, va, b, vb, function_a=None, function_b=None, depth=0, strict=False):
    """Compare what two addresses refer to. Returns None when they are the same thing, else a reason.

    `strict` is for a field that is not known to be a part of an address: then only the same place of the
    function or of a symbol counts, not a place without a name, where there is nothing to tell that the two
    values are addresses of one thing and not two numbers."""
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
            constant = not flags & (SHF_WRITE | SHF_EXECINSTR) and ta[4] == tb[4]
            same_bytes = constant and a.read(ta[3], min(ta[4], 256)) == b.read(tb[3], min(tb[4], 256))
            if {normalize(n) for n in ta[1]} & {normalize(n) for n in tb[1]}:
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
        # relocations are packed (`.relr.dyn`); with zeros there is nothing to compare by.
        pa, pb = a.read(va, 8), b.read(vb, 8)
        if pa is not None and pb is not None and any(pa) and any(pb):
            return same_target(a, struct.unpack("<Q", pa)[0], b, struct.unpack("<Q", pb)[0], depth=1)
        return None
    if ta[2] & SHF_WRITE or ta[2] & SHF_EXECINSTR:
        return None  # an unnamed place of the same writable section (or a thunk): nothing to compare by
    # Unnamed read-only data: the same leading bytes (constants and strings), or a table of offsets
    # relative to itself that leads to the same places of the function (a switch on x86-64).
    da, db = a.read(va, 16), b.read(vb, 16)
    if da is None or db is None:
        return None
    if da == db or da[:8] == db[:8]:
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
    if da[:4] == db[:4]:
        return None
    return "other bytes of unnamed read-only data"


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

    def check(kind, va, vb):
        return same_tls(a, va, b, vb) if kind == "tls" else same_target(a, va, b, vb, fa, fb, depth)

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
                reason = None if upper else check(kind, va, vb)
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


def compare_x86_64(a, sa, b, sb, size, depth=0):
    da, db = a.read(sa, size), b.read(sb, size)
    stats = Counter()
    notes = []
    fa, fb = (sa, size), (sb, size)
    i = 0
    while i < size:
        if da[i] == db[i]:
            i += 1
            continue
        last = i
        for j in range(i + 1, min(i + 4, size)):
            if da[j] != db[j]:
                last = j
        reason = "not a displacement"
        for start in range(i, max(last - 4, -1), -1):
            if start < 0 or start + 4 > size:
                continue
            ta = sa + start + 4 + struct.unpack_from("<i", da, start)[0]
            tb = sb + start + 4 + struct.unpack_from("<i", db, start)[0]
            reason = same_target(a, ta, b, tb, fa, fb, depth)
            if reason is None:
                break
            # Thread-local variables are addressed by their offset from the end of the TLS segment.
            ia, ib = struct.unpack_from("<i", da, start)[0], struct.unpack_from("<i", db, start)[0]
            if ia < 0 and ib < 0 and -ia <= a.tls_size and -ib <= b.tls_size:
                if same_tls(a, a.tls_size + ia, b, b.tls_size + ib) is None:
                    reason = None
                    break
        if reason is None:
            stats["moved target"] += 1
            i = start + 4
        else:
            stats["different"] += 1
            if len(notes) < 8:
                notes.append(f"+{i:#x}: {reason}")
            i = last + 1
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
