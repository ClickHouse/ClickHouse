# Build change that weakens security hardening

Fires when the diff removes, downgrades, or opts code out of a hardening measure: stack protector, `-fstack-clash-protection`, `_FORTIFY_SOURCE`, PIE (`-fPIE`/`-pie`), RELRO/`-z,now`, `-z,noexecstack`, `-mbranch-protection`/`-fcf-protection`, CFI (`-fsanitize=cfi*`), `_LIBCPP_HARDENING_MODE`, and similar. Also fires when the diff maps or changes the protection of executable memory, generates or patches machine code at runtime, or adds function entries outside the global branch protection flags (hand-written assembly, functions in `asm` blocks, a `target` attribute that sets `branch-protection`): see **Hardening the link does not check**.

**Forms of an opt-out**
- **Global flag:** removed, downgraded (`-strong` to plain, `=none`, `=0`), or moved behind a condition that some release build does not meet.
- **Per target, file, or function:** `-fno-*` or `=none` in a contrib's CMake, `__attribute__((no_sanitize(...)))`, `target("branch-protection=none")`, `#pragma` attributes, sanitizer ignorelist entries.
- **Flag allowlist:** a CMake that rebuilds its flags from an allowlist or resets `CMAKE_*_FLAGS` silently drops an inherited hardening flag. Check every new or changed `contrib/*-cmake` for this.
- **Submodule bump:** its commit range can add any of the above. The submodule diff is not in the PR diff, so read the linked upstream PR or commits before judging the bump.

**Justification**
Removing hardening is a last resort. The PR description must state (a) the concrete failure the hardening causes (a `SIGILL` on some CPUs, a link error, a measured cost), (b) its root cause, and (c) why the root cause cannot be fixed instead. Verify each claim. Root causes that usually have a fix: code compiled for a newer ISA than the flag tolerates (lower the target features instead of disabling the flag), mismatched attributes that block inlining (make both sides agree), a hand-written assembly stub (add the protection to the stub).

**Scope**
A justified exclusion must be the narrowest possible (one function or file, not a whole library or build type) and carry a one-line comment saying why.

**Hardening the link does not check**
With BTI (`ENABLE_BTI`), the link fails when an object lacks the BTI property, so the binary as a whole cannot lose it. What remains is decided per page and per entry, and neither the compiler nor the linker sees it:
- **Every executable page is guarded.** `PROT_BTI` is an attribute of each page. Every call that gives pages `PROT_EXEC` must pass `PROT_BTI` too when the kernel supports it, including calls that restore the protection of pages that had it before, and the code placed there must have landing pads. Follow wrappers that end up calling `mmap` or `mprotect` (page arenas, memory managers handed to a code generator, third-party runtimes that map their own code), and the settings of code generators in submodule bumps.
- **Every indirect branch target has a landing pad.** The linker trusts the BTI property without inspecting the code. Each entry that can be reached by `blr` or `br` (a function pointer, a vtable, a callback registered with a library, a tail call, a `longjmp`, an unwinder resuming into it) must begin with the matching landing pad: `bti c` (or `paciasp`/`pacibsp`) for calls, `bti j` for jumps, `bti jc` for both. Entries reached only by `ret` need none. A property note on an assembly file makes the link accept it without looking at the code, so a missing landing pad is no longer reported at link time: it shows up as `SIGILL` when an indirect branch first reaches that entry on a CPU with BTI, which may be only in production.

A missing `PROT_BTI` is not observable by a test: the code runs the same with and without it. Ask for direct evidence: `bt` in the `VmFlags` of the mapping in `/proc/self/smaps` after the path has run.

**Severity**
An unexplained removal or opt-out in a release build is a **Blocker**. An explained one whose root cause has an evident fix, or whose scope is wider than needed, is a **Major**. A missing landing pad on an entry that a query or a background task can reach is a **Blocker**: the server dies with `SIGILL` on CPUs with BTI. Executable pages without `PROT_BTI` in a release build are a **Major**.
