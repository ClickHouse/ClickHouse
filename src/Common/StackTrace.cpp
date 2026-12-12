#include <Common/StackTrace.h>

#include <base/FnTraits.h>
#include <base/constexpr_helpers.h>
#include <base/demangle.h>

#include <base/MemorySanitizer.h>
#include <Common/Dwarf.h>
#include <Common/Elf.h>
#include <Common/SharedMutex.h>
#include <Common/SymbolIndex.h>
#include <Common/scope_guard_safe.h>

#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <IO/Operators.h>

#include <algorithm>
#include <atomic>
#include <cstring>
#include <filesystem>
#include <map>
#include <mutex>
#include <shared_mutex>
#include <unordered_map>
/// WebAssembly cannot walk its own call stack from user code, and there is no libunwind for it.
#if !defined(OS_WASM)
#include <libunwind.h>
#endif
#include <fmt/format.h>

#include <boost/algorithm/string/split.hpp>

#if defined(THREAD_SANITIZER)
#include <absl/debugging/stacktrace.h>
#endif

#if defined(__ELF__) && !defined(OS_FREEBSD)
#include <link.h>
#endif

#if defined(OS_WINDOWS)
#include <Poco/UnWindows.h>
#endif

#if defined(OS_DARWIN)
/// This header contains functions like `backtrace` and `backtrace_symbols`
/// Which will be used for stack unwinding on Mac.
/// Read: https://developer.apple.com/library/archive/documentation/System/Conceptual/ManPages_iPhoneOS/man3/backtrace.3.html
#include <execinfo.h>
#include <mutex>
#include <pthread.h>
#include <mach/mach.h>
#include <mach/mach_vm.h>
#include <mach/thread_act.h>
#include <mach-o/ldsyms.h>
#include <mach-o/loader.h>
#include <pthread/stack_np.h>
#include <cstring>
#endif

#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wdisabled-macro-expansion"

namespace
{
/// Currently this variable is set up once on server startup.
/// But we use atomic just in case, so it is possible to be modified at runtime.
std::atomic<bool> show_addresses = true;

bool shouldShowAddress(const void * addr)
{
    /// Likely inline frame
    if (!addr)
        return false;

    /// If the address is less than 4096, most likely it is a nullptr dereference with offset,
    /// and showing this offset is secure nevertheless.
    /// NOTE: 4096 is the page size on x86 and it can be different on other systems,
    /// but for the purpose of this branch, it does not matter.
    if (reinterpret_cast<uintptr_t>(addr) < 4096)
        return true;

    return show_addresses.load(std::memory_order_relaxed);
}

#if !defined(OS_WINDOWS)
/// A fault address above the first page is shown only as an offset inside a loaded object:
/// the runtime address of the heap, a stack or JIT code must not be published.
/// Only the POSIX signal-context code below reports fault addresses.
std::optional<StackTrace::ResolvedAddress> resolveFaultAddress(const void * addr)
{
    if (!shouldShowAddress(addr))
        return {};

    if (reinterpret_cast<uintptr_t>(addr) < 4096)
        return StackTrace::ResolvedAddress{.address = addr, .object = {}, .kind = StackTrace::AddressKind::Unsupported};

    /// Where the address cannot be resolved into an object (e.g. on FreeBSD),
    /// `tryResolveAddress` returns the runtime address unchanged, so it must not be shown either.
    auto resolved = StackTrace::tryResolveAddress(addr);
    if (!resolved.address || resolved.kind == StackTrace::AddressKind::Unsupported)
        return {};
    return resolved;
}
#endif
}

StackTrace::StackTrace()
{
    tryCapture();
}

void StackTrace::setShowAddresses(bool show)
{
    show_addresses.store(show, std::memory_order_relaxed);
}

bool StackTrace::showAddresses()
{
    return show_addresses.load(std::memory_order_relaxed);
}

#if !defined(OS_WINDOWS)
/// Everything from here to the matching #endif interprets a POSIX signal context.
/// Windows reports faults through Structured Exception Handling and has neither
/// `siginfo_t` nor `ucontext_t`; see the note in StackTrace.h. Capturing the current
/// stack, below, stays available.
static void * getCallerAddress(const ucontext_t & context);

/// Whether the faulting instruction is the trap that Clang emits for a failed CFI check: `llvm.ubsantrap` with the
/// `CFICheckFail` kind (2), which is `ud1l 2(%eax), %eax` on x86-64 (SIGILL) and `brk #0x5502` on AArch64 (SIGTRAP).
/// See `EmitTrapCheck` in clang/lib/CodeGen/CGExpr.cpp, the kinds in clang/lib/CodeGen/SanitizerHandler.h, `UBSAN_UD1` in
/// llvm/lib/Target/X86/X86MCInstLower.cpp and `ubsan_trap_xform` in llvm/lib/Target/AArch64/AArch64InstrInfo.td.
static bool isCFICheckTrap([[maybe_unused]] int sig, [[maybe_unused]] const ucontext_t & context)
{
    [[maybe_unused]] static constexpr uint8_t cfi_check_fail_kind = 2;
    /// Check `sig` before touching `context`: for a signal whose handler returns (`SIGTSTP`) it is already dangling.
#if defined(__x86_64__)
    static constexpr uint8_t trap[] = {0x67, 0x0f, 0xb9, 0x40, cfi_check_fail_kind};
    if (sig != SIGILL)
        return false;
    const auto * pc = static_cast<const uint8_t *>(getCallerAddress(context));
    return pc && memcmp(pc, trap, sizeof(trap)) == 0;
#elif defined(__aarch64__)
    static constexpr uint32_t trap = 0xd4200000 | ((0x5500 | cfi_check_fail_kind) << 5);
    if (sig != SIGTRAP)
        return false;
    const auto * pc = static_cast<const uint8_t *>(getCallerAddress(context));
    if (!pc)
        return false;
    uint32_t instruction = 0;
    memcpy(&instruction, pc, sizeof(instruction));
    return instruction == trap;
#else
    return false;
#endif
}

std::string signalToErrorMessage(int sig, const siginfo_t & info, [[maybe_unused]] const ucontext_t & context)
{
    std::string message = getSignalCodeDescription(sig, info.si_code);

    if (isCFICheckTrap(sig, context))
        return "Failed Clang CFI check: an indirect call, a virtual call or a cast reached a function or object of an "
               "unexpected type. " + message;

    if (sig == SIGSEGV || sig == SIGBUS)
    {
        using namespace std::string_literals;

        std::string address;
        if (info.si_addr == nullptr)
            address = "NULL pointer";
        else if (const auto resolved = resolveFaultAddress(info.si_addr))
            address = resolved->object.empty()
                ? fmt::format("{:#x}", reinterpret_cast<uintptr_t>(resolved->address))
                : fmt::format("{:#x} in {}", reinterpret_cast<uintptr_t>(resolved->address), resolved->object);
        std::string_view access = getFaultMemoryAccessType(sig, info, context);
        if (access.empty())
            access = "<not available>";
        return fmt::format("Address: {}. Access: {}. {}", address, access, message);
    }

    if (sig == SIGTSTP)
        return "This is a signal used for debugging purposes by the user.";

#if defined(si_syscall)
    if (sig == SIGSYS)
        return fmt::format("System call number: {}. {}", info.si_syscall, message);
#endif

    return message;
}

std::optional<UInt64> getFaultAddress(int sig, const siginfo_t & info)
{
    /// Only these signals have meaningful fault addresses
    if (sig != SIGSEGV && sig != SIGBUS && sig != SIGILL && sig != SIGFPE)
        return std::nullopt;

    if (info.si_addr == nullptr)
        return 0;

    /// An offset inside another object cannot be told apart from one inside the executable.
    const auto resolved = resolveFaultAddress(info.si_addr);
    if (!resolved || resolved->kind == StackTrace::AddressKind::OtherObject)
        return std::nullopt;

    return reinterpret_cast<UInt64>(resolved->address);
}

std::string_view getFaultMemoryAccessType(int sig, const siginfo_t & info, [[maybe_unused]] const ucontext_t & context)
{
    /// Only SIGSEGV and SIGBUS have meaningful memory access types
    if (sig != SIGSEGV && sig != SIGBUS)
        return "";

    /// Ignore explicit kill(SIGSEGV)
    if (info.si_code <= 0)
        return "";

#if defined(__x86_64__) && !defined(OS_DARWIN) && !defined(OS_FREEBSD)
    return (context.uc_mcontext.gregs[REG_ERR] & 0x02) ? "write" : "read";
#elif defined(__aarch64__) && defined(OS_LINUX)
    const auto * records = reinterpret_cast<const char *>(context.uc_mcontext.__reserved);
    constexpr size_t records_size = sizeof(context.uc_mcontext.__reserved);
    for (size_t offset = 0; offset + sizeof(_aarch64_ctx) <= records_size;)
    {
        _aarch64_ctx head{};
        memcpy(&head, records + offset, sizeof(head));
        if (head.size < sizeof(head) || head.size > records_size - offset)
            return "";

        if (head.magic == ESR_MAGIC && head.size >= sizeof(esr_context))
        {
            esr_context record{};
            memcpy(&record, records + offset, sizeof(record));
            constexpr UInt64 ESR_ELx_EC_SHIFT = 26;
            constexpr UInt64 ESR_ELx_EC_MASK = 0x3FULL << ESR_ELx_EC_SHIFT;
            constexpr UInt64 ESR_ELx_EC_DABT_LOW = 0x24;
            constexpr UInt64 ESR_ELx_CM = 1ULL << 8;
            constexpr UInt64 ESR_ELx_WNR = 1ULL << 6;
            if ((record.esr & ESR_ELx_EC_MASK) >> ESR_ELx_EC_SHIFT != ESR_ELx_EC_DABT_LOW || (record.esr & ESR_ELx_CM))
                return "";

            return (record.esr & ESR_ELx_WNR) ? "write" : "read";
        }
        offset += head.size;
    }
    return "";
#else
    return "";  // Not available on this platform
#endif
}

#if defined(OS_COSMOPOLITAN)
/// The signal codes are not compile-time constants in Cosmopolitan Libc, so they cannot be the labels of a `switch`:
/// one executable runs on several operating systems, and their codes differ.
std::string getSignalCodeDescription(int, int si_code)
{
    return fmt::format("Signal code: {}.", si_code);
}
#else
std::string getSignalCodeDescription(int sig, int si_code)
{
    /// Signal codes that apply to all signals
    switch (si_code)
    {
        case SI_USER:
            return "Sent by kill, sigsend.";
        case SI_QUEUE:
            return "Sent by sigqueue.";
        case SI_TIMER:
            return "Sent by timer expiration.";
        case SI_MESGQ:
            return "Sent by real time mesq state change.";
        case SI_ASYNCIO:
            return "Sent by AIO completion.";
#if defined(SI_KERNEL)
        case SI_KERNEL:
            return "Sent by the kernel.";
#endif
#if defined(SI_SIGIO)
        case SI_SIGIO:
            return "Sent by queued SIGIO.";
#endif
#if defined(SI_TKILL)
        case SI_TKILL:
            return "Sent by tkill.";
#endif
#if defined(SI_ASYNCNL)
        case SI_ASYNCNL:
            return "Sent by asynch name lookup completion.";
#endif
        default:
            break;
    }

    /// Signal-specific codes
    switch (sig)
    {
        case SIGSEGV:
        {
            switch (si_code)
            {
                case SEGV_ACCERR:
                    return "Attempted access has violated the permissions assigned to the memory area.";
                case SEGV_MAPERR:
                    return "Address not mapped to object.";
#if defined(SEGV_BNDERR)
                case SEGV_BNDERR:
                    return "Failed address bound checks (Intel MPX).";
#endif
#if defined(SEGV_ACCADI)
                case SEGV_ACCADI:
                    return "ADI not enabled for mapped object (SPARC).";
#endif
#if defined(SEGV_ADIDERR)
                case SEGV_ADIDERR:
                    return "Disrupting MCD error (SPARC).";
#endif
#if defined(SEGV_ADIPERR)
                case SEGV_ADIPERR:
                    return "Precise MCD exception (SPARC).";
#endif
#if defined(SEGV_MTEAERR)
                case SEGV_MTEAERR:
                    return "Asynchronous ARM MTE error.";
#endif
#if defined(SEGV_MTESERR)
                case SEGV_MTESERR:
                    return "Synchronous ARM MTE exception.";
#endif
#if defined(SEGV_CPERR)
                case SEGV_CPERR:
                    return "Control protection fault (Intel CET).";
#endif
                default:
                    return fmt::format("Unknown si_code: {}", si_code);
            }
        }
        case SIGBUS:
        {
            switch (si_code)
            {
                case BUS_ADRALN:
                    return "Invalid address alignment.";
                case BUS_ADRERR:
                    return "Non-existent physical address.";
                case BUS_OBJERR:
                    return "Object specific hardware error.";
#if defined(BUS_MCEERR_AR)
                case BUS_MCEERR_AR:
                    return "Hardware memory error consumed on a machine check; action required.";
#endif
#if defined(BUS_MCEERR_AO)
                case BUS_MCEERR_AO:
                    return "Hardware memory error detected in process but not consumed; action optional.";
#endif
                default:
                    return fmt::format("Unknown si_code: {}", si_code);
            }
        }
        case SIGILL:
        {
            switch (si_code)
            {
                case ILL_ILLOPC:
                    return "Illegal opcode.";
                case ILL_ILLOPN:
                    return "Illegal operand.";
                case ILL_ILLADR:
                    return "Illegal addressing mode.";
                case ILL_ILLTRP:
                    return "Illegal trap.";
                case ILL_PRVOPC:
                    return "Privileged opcode.";
                case ILL_PRVREG:
                    return "Privileged register.";
                case ILL_COPROC:
                    return "Coprocessor error.";
                case ILL_BADSTK:
                    return "Internal stack error.";
#if defined(ILL_BADIADDR)
                case ILL_BADIADDR:
                    return "Unimplemented instruction address.";
#endif
                default:
                    return fmt::format("Unknown si_code: {}", si_code);
            }
        }
        case SIGFPE:
        {
            switch (si_code)
            {
                case FPE_INTDIV:
                    return "Integer divide by zero.";
                case FPE_INTOVF:
                    return "Integer overflow.";
                case FPE_FLTDIV:
                    return "Floating point divide by zero.";
                case FPE_FLTOVF:
                    return "Floating point overflow.";
                case FPE_FLTUND:
                    return "Floating point underflow.";
                case FPE_FLTRES:
                    return "Floating point inexact result.";
                case FPE_FLTINV:
                    return "Floating point invalid operation.";
                case FPE_FLTSUB:
                    return "Subscript out of range.";
#if defined(FPE_FLTUNK)
                case FPE_FLTUNK:
                    return "Undiagnosed floating-point exception.";
#endif
#if defined(FPE_CONDTRAP)
                case FPE_CONDTRAP:
                    return "Trap on condition.";
#endif
                default:
                    return fmt::format("Unknown si_code: {}", si_code);
            }
        }
        case SIGSYS:
        {
            switch (si_code)
            {
#if defined(SYS_SECCOMP)
                case SYS_SECCOMP:
                    return "The system call is not allowed by the seccomp policy that the server applied to itself. "
                           "See the `seccomp` server setting.";
#endif
#if defined(SYS_USER_DISPATCH)
                case SYS_USER_DISPATCH:
                    return "The system call was redirected by syscall user dispatch.";
#endif
                default:
                    return fmt::format("Unknown si_code: {}", si_code);
            }
        }
        default:
            return "";
    }
}
#endif

static void * getCallerAddress([[maybe_unused]] const ucontext_t & context)
{
#if defined(__x86_64__)
    /// Get the address at the time the signal was raised from the RIP (x86-64)
#    if defined(OS_FREEBSD)
    return reinterpret_cast<void *>(context.uc_mcontext.mc_rip);
#    elif defined(OS_DARWIN)
    return reinterpret_cast<void *>(context.uc_mcontext->__ss.__rip);
#    else
    return reinterpret_cast<void *>(context.uc_mcontext.gregs[REG_RIP]);
#    endif
#elif defined(OS_DARWIN) && defined(__aarch64__)
    return reinterpret_cast<void *>(context.uc_mcontext->__ss.__pc);
#elif defined(OS_FREEBSD) && defined(__aarch64__)
    return reinterpret_cast<void *>(context.uc_mcontext.mc_gpregs.gp_elr);
#elif defined(__aarch64__)
    return reinterpret_cast<void *>(context.uc_mcontext.pc);
#elif defined(__powerpc64__) && defined(__linux__)
    return reinterpret_cast<void *>(context.uc_mcontext.gp_regs[PT_NIP]);
#elif defined(__powerpc64__) && defined(__FreeBSD__)
    return reinterpret_cast<void *>(context.uc_mcontext.mc_srr0);
#elif defined(__riscv)
    return reinterpret_cast<void *>(context.uc_mcontext.__gregs[REG_PC]);
#elif defined(__s390x__)
    return reinterpret_cast<void *>(context.uc_mcontext.psw.addr);
#elif defined(__loongarch64)
    return reinterpret_cast<void *>(context.uc_mcontext.__pc);
#elif defined(__e2k__)
    return reinterpret_cast<void *>(context.uc_mcontext.cr0_hi);
#else
    return nullptr;
#endif
}
#endif

#if (defined(__ELF__) && !defined(OS_FREEBSD)) || defined(OS_DARWIN)
namespace
{
/// Returns the address relative to the object that contains it plus that object, or 0 and `nullptr`
/// when no loaded object contains it: the runtime address (e.g. of JIT code) must not be published.
std::pair<uintptr_t, const DB::SymbolIndex::Object *>
resolveAddressImpl(const DB::SymbolIndex & symbol_index, const void * virtual_addr)
{
    const auto * object = symbol_index.findObject(virtual_addr);
    if (!object)
        return {0, nullptr};
    return {uintptr_t(virtual_addr) - uintptr_t(object->address_begin), object};
}

/// The load bias and the address range of the main executable, read from its own headers,
/// so that they are known without the symbol index and without taking the loader lock.
struct MainObjectBounds
{
    uintptr_t bias = 0;
    uintptr_t begin = 0;
    uintptr_t end = 0;
};
}
#endif

#if defined(OS_COSMOPOLITAN)
/// Symbols of the linker scripts of Cosmopolitan Libc: the first byte of the image of the executable,
/// and the one after its last byte. The ELF header is not always in the image there.
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wreserved-identifier"
extern "C" unsigned char __executable_start[];
extern "C" unsigned char _end[];
#pragma clang diagnostic pop

namespace
{
/// The executable is linked at a fixed address: its addresses in memory are the ones in its file.
MainObjectBounds getMainObjectBounds()
{
    return {.bias = 0, .begin = reinterpret_cast<uintptr_t>(__executable_start), .end = reinterpret_cast<uintptr_t>(_end)};
}
}
#elif defined(__ELF__) && !defined(OS_FREEBSD)
/// Defined by the linker at the runtime address of the executable's ELF header.
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wreserved-identifier"
extern "C" const ElfW(Ehdr) __ehdr_start; // NOLINT(bugprone-reserved-identifier,cert-dcl37-c,cert-dcl51-cpp)
#pragma clang diagnostic pop

namespace
{
MainObjectBounds getMainObjectBounds()
{
    const auto header = reinterpret_cast<uintptr_t>(&__ehdr_start);
    const auto * program_headers = reinterpret_cast<const ElfW(Phdr) *>(header + __ehdr_start.e_phoff);

    MainObjectBounds bounds{.bias = header, .begin = UINTPTR_MAX, .end = 0};
    for (size_t i = 0; i < __ehdr_start.e_phnum; ++i)
    {
        const auto & segment = program_headers[i];
        if (segment.p_type != PT_LOAD)
            continue;
        if (segment.p_offset == 0)
            bounds.bias = header - segment.p_vaddr;
        bounds.begin = std::min<uintptr_t>(bounds.begin, segment.p_vaddr);
        bounds.end = std::max<uintptr_t>(bounds.end, segment.p_vaddr + segment.p_memsz);
    }
    bounds.begin += bounds.bias;
    bounds.end += bounds.bias;
    return bounds;
}
}
#elif defined(OS_DARWIN)
namespace
{
/// The same range as the main executable's `SymbolIndex::Object`: the file-backed segments, so that
/// offsets are relative to the Mach-O header, which `__TEXT` maps from file offset 0.
MainObjectBounds getMainObjectBounds()
{
    const auto header = reinterpret_cast<uintptr_t>(&_mh_execute_header);
    const auto * command = reinterpret_cast<const uint8_t *>(&_mh_execute_header + 1);

    uintptr_t slide = 0;
    MainObjectBounds bounds{.bias = 0, .begin = UINTPTR_MAX, .end = 0};
    for (uint32_t i = 0; i < _mh_execute_header.ncmds; ++i)
    {
        const auto * load_command = reinterpret_cast<const struct load_command *>(command);
        command += load_command->cmdsize;
        if (load_command->cmd != LC_SEGMENT_64)
            continue;
        const auto * segment = reinterpret_cast<const struct segment_command_64 *>(load_command);
        if (strncmp(segment->segname, SEG_TEXT, sizeof(segment->segname)) == 0)
            slide = header - segment->vmaddr;
        if (segment->filesize == 0 || segment->vmsize == 0)
            continue;
        bounds.begin = std::min<uintptr_t>(bounds.begin, segment->vmaddr);
        bounds.end = std::max<uintptr_t>(bounds.end, segment->vmaddr + segment->vmsize);
    }
    bounds.begin += slide;
    bounds.end += slide;
    bounds.bias = bounds.begin;
    return bounds;
}
}
#endif

#if (defined(__ELF__) && !defined(OS_FREEBSD)) || defined(OS_DARWIN)
namespace
{
StackTrace::ResolvedAddress resolveAddress(const DB::SymbolIndex & symbol_index, const void * virtual_addr)
{
    const auto [address, object] = resolveAddressImpl(symbol_index, virtual_addr);

    if (!object)
        return {nullptr, {}, StackTrace::AddressKind::UnknownMapping};
    if (object == symbol_index.thisObject())
        return {reinterpret_cast<const void *>(address), {}, StackTrace::AddressKind::MainObject};
    return {reinterpret_cast<const void *>(address), object->name, StackTrace::AddressKind::OtherObject};
}
}
#endif

#if defined(OS_WINDOWS)
namespace
{
/// The runtime address range of the executable's PE image, read from its own headers.
struct MainImageBounds
{
    const char * begin = nullptr;
    const char * end = nullptr;
};

MainImageBounds getMainImageBounds()
{
    const auto * image_base = reinterpret_cast<const char *>(GetModuleHandleW(nullptr));
    const auto * dos_header = reinterpret_cast<const IMAGE_DOS_HEADER *>(image_base);
    const auto * nt_headers = reinterpret_cast<const IMAGE_NT_HEADERS *>(image_base + dos_header->e_lfanew);
    return {image_base, image_base + nt_headers->OptionalHeader.SizeOfImage};
}

/// The runtime address of a frame must not be published, because it defeats ASLR. An address inside
/// the executable resolves to its offset in the image, as an ELF one does; an address elsewhere (a DLL,
/// JIT code) is not attributed to any object, so it resolves to nothing.
StackTrace::ResolvedAddress resolveAddress(const MainImageBounds & image, const void * virtual_addr)
{
    const auto * address = static_cast<const char *>(virtual_addr);
    if (address >= image.begin && address < image.end)
        return {reinterpret_cast<const void *>(static_cast<uintptr_t>(address - image.begin)), {}, StackTrace::AddressKind::MainObject};
    return {nullptr, {}, StackTrace::AddressKind::UnknownMapping};
}
}
#endif

StackTrace::ResolvedAddress StackTrace::resolveAddress(const void * virtual_addr)
{
#if (defined(__ELF__) && !defined(OS_FREEBSD)) || defined(OS_DARWIN)
    return ::resolveAddress(DB::SymbolIndex::instance(), virtual_addr);
#elif defined(OS_WINDOWS)
    return ::resolveAddress(getMainImageBounds(), virtual_addr);
#else
    return {virtual_addr, {}, AddressKind::Unsupported};
#endif
}

StackTrace::ResolvedAddress StackTrace::tryResolveAddress(const void * virtual_addr)
{
#if (defined(__ELF__) && !defined(OS_FREEBSD)) || defined(OS_DARWIN)
    if (const DB::SymbolIndex * symbol_index = DB::SymbolIndex::instanceIfInitialized())
        return ::resolveAddress(*symbol_index, virtual_addr);

    const auto main_object = getMainObjectBounds();
    const auto address = reinterpret_cast<uintptr_t>(virtual_addr);
    if (main_object.begin <= address && address < main_object.end)
        return {reinterpret_cast<const void *>(address - main_object.bias), {}, AddressKind::MainObject};
    return {nullptr, {}, AddressKind::UnknownMapping};
#elif defined(OS_WINDOWS)
    return ::resolveAddress(getMainImageBounds(), virtual_addr);
#else
    return {virtual_addr, {}, AddressKind::Unsupported};
#endif
}

UInt64 StackTrace::resolveAddressForStorage(const void * virtual_addr)
{
    const ResolvedAddress resolved = resolveAddress(virtual_addr);
    switch (resolved.kind)
    {
        case AddressKind::MainObject:
        case AddressKind::Unsupported:
            return reinterpret_cast<UInt64>(resolved.address);
        /// A bare offset cannot say which object it belongs to, and the runtime address must not be published.
        case AddressKind::OtherObject:
        case AddressKind::UnknownMapping:
            return 0;
    }
    UNREACHABLE();
}

void StackTrace::forEachFrame(
    const FramePointers & frame_pointers,
    size_t offset,
    size_t size,
    std::function<void(const Frame &)> callback,
    bool fatal)
{
#if defined(__ELF__) && !defined(OS_FREEBSD)
    const DB::SymbolIndex & symbol_index = DB::SymbolIndex::instance();
    std::unordered_map<std::string, DB::Dwarf> dwarfs;

    using enum DB::Dwarf::LocationInfoMode;
    const auto mode = fatal ? FULL_WITH_INLINE : FAST;

    for (size_t i = offset; i < size; ++i)
    {
        StackTrace::Frame current_frame;
        DB::VectorWithMemoryTracking<DB::Dwarf::SymbolizedFrame> inline_frames;
        current_frame.virtual_addr = frame_pointers[i];
        const auto [physical_addr, object] = resolveAddressImpl(symbol_index, current_frame.virtual_addr);
        current_frame.physical_addr = reinterpret_cast<void *>(physical_addr);

        if (object)
        {
            current_frame.object = object->name;
            if (std::error_code ec; std::filesystem::exists(current_frame.object.value(), ec) && !ec)
            {
                auto dwarf_it = dwarfs.try_emplace(object->name, object->elf).first;

                DB::Dwarf::LocationInfo location;
                uintptr_t adjusted_addr = uintptr_t(current_frame.physical_addr);
                if (i > 0)
                {
                    /// For non-innermost stack frames, the address points to the *next* instruction
                    /// after the `call` instruction. But we want the line number and inline function
                    /// information for the `call` instruction. So subtract 1 from the address.
                    /// Caveats:
                    ///  * The `call` instruction can be longer than 1 byte, so addr-1 is in the middle
                    ///    of the instruction. That's ok for debug info lookup: address ranges in debug
                    ///    info cover the whole instruction.
                    ///  * If the stack trace unwound out of a signal handler, the stack frame just
                    ///    outside the signal didn't do a function call. It was interrupted by signal.
                    ///    There's no `call` instruction, and decrementing the address is incorrect.
                    ///    We may get incorrect line number and inlined functions in this case.
                    ///    Unfortunate.
                    ///    Note that libunwind, when producing this stack trace, knows whether this
                    ///    frame is interrupted by signal or not. We could propagate this information
                    ///    from libunwind to here and avoid subtracting 1 in this case, but currently
                    ///    we don't do this.
                    ///    But we don't do the decrement for findSymbol below (because `call` is
                    ///    ~never the last instruction of a function), so the function name should be
                    ///    correct for both pre-signal frames and regular frames.
                    adjusted_addr -= 1;
                }
                if (dwarf_it->second.findAddress(adjusted_addr, location, mode, inline_frames))
                {
                    current_frame.file = location.file.toString();
                    current_frame.line = location.line;
                    current_frame.column = location.column;
                }
            }
        }

        if (const auto * symbol = symbol_index.findSymbolByAddress(current_frame.virtual_addr))
        {
            if (const char * symbol_name = symbol_index.getSymbolNameCString(*symbol); *symbol_name)
                current_frame.symbol = demangle(symbol_name);
        }

        for (const auto & frame : inline_frames)
        {
            StackTrace::Frame current_inline_frame;
            const String file_for_inline_frame = frame.location.file.toString();

            current_inline_frame.file = "inlined from " + file_for_inline_frame;
            current_inline_frame.line = frame.location.line;
            current_inline_frame.column = frame.location.column;
            current_inline_frame.symbol = demangle(frame.name);

            callback(current_inline_frame);
        }

        callback(current_frame);
    }
#elif defined(OS_DARWIN)
    const DB::SymbolIndex & symbol_index = DB::SymbolIndex::instance();
    std::unordered_map<std::string, DB::Dwarf> dwarfs;

    using enum DB::Dwarf::LocationInfoMode;
    const auto mode = fatal ? FULL_WITH_INLINE : FAST;

    for (size_t i = offset; i < size; ++i)
    {
        StackTrace::Frame current_frame;
        DB::VectorWithMemoryTracking<DB::Dwarf::SymbolizedFrame> inline_frames;
        current_frame.virtual_addr = frame_pointers[i];
        const auto [physical_addr, object] = resolveAddressImpl(symbol_index, current_frame.virtual_addr);
        current_frame.physical_addr = reinterpret_cast<void *>(physical_addr);

        if (object)
        {
            current_frame.object = object->name;

            /// If this object has a dSYM, use it for file/line resolution.
            if (object->dsym)
            {
                auto dwarf_it = dwarfs.try_emplace(object->name, object->dsym).first;

                DB::Dwarf::LocationInfo location;
                /// Convert runtime address to linked (pre-ASLR) address for DWARF lookup.
                uintptr_t dwarf_addr = uintptr_t(current_frame.virtual_addr) - object->slide;
                /// The first frame (at index `offset`) is the instruction pointer, not a return address.
                /// Only subtract 1 for subsequent frames to get back into the call instruction.
                if (i > offset)
                    dwarf_addr -= 1;

                if (dwarf_it->second.findAddress(dwarf_addr, location, mode, inline_frames))
                {
                    current_frame.file = location.file.toString();
                    current_frame.line = location.line;
                    current_frame.column = location.column;
                }
            }
        }

        if (const auto * symbol = symbol_index.findSymbolByAddress(current_frame.virtual_addr))
        {
            if (const char * symbol_name = symbol_index.getSymbolNameCString(*symbol); *symbol_name)
                current_frame.symbol = demangle(symbol_name);
        }

        for (const auto & frame : inline_frames)
        {
            StackTrace::Frame current_inline_frame;
            const String file_for_inline_frame = frame.location.file.toString();

            current_inline_frame.file = "inlined from " + file_for_inline_frame;
            current_inline_frame.line = frame.location.line;
            current_inline_frame.column = frame.location.column;
            current_inline_frame.symbol = demangle(frame.name);

            callback(current_inline_frame);
        }

        callback(current_frame);
    }
#else
    UNUSED(fatal);

#if defined(OS_WINDOWS)
    /// A frame inside the executable gets its offset in the image as `physical_addr`, as the ELF branch
    /// above does; a frame elsewhere gets none. See `resolveAddress`.
    const MainImageBounds image = getMainImageBounds();
#endif

    for (size_t i = offset; i < size; ++i)
    {
        StackTrace::Frame current_frame;
        current_frame.virtual_addr = frame_pointers[i];
#if defined(OS_WINDOWS)
        current_frame.physical_addr = reinterpret_cast<void *>(reinterpret_cast<uintptr_t>(::resolveAddress(image, frame_pointers[i]).address));
#endif
        callback(current_frame);
    }
#endif
}

#if !defined(OS_WINDOWS)
/// Everything from here to the matching #endif interprets a POSIX signal context.
/// Windows reports faults through Structured Exception Handling and has neither
/// `siginfo_t` nor `ucontext_t`; see the note in StackTrace.h. Capturing the current
/// stack, below, stays available.
#if defined(OS_COSMOPOLITAN)
/// The unwinder cannot step over what Cosmopolitan Libc puts between the interrupted code and the signal handler: it has
/// no unwind information. But everything is compiled with frame pointers there, the libc included, so the frame records
/// are walked instead, starting from the registers of the interrupted code.
static size_t captureByFramePointers(const ucontext_t & context, FramePointers & frame_pointers)
{
#if defined(__aarch64__)
    uintptr_t frame = context.uc_mcontext.regs[29];
#elif defined(__x86_64__)
    uintptr_t frame = context.uc_mcontext.rbp;
#endif

    size_t size = 0;
    frame_pointers[size++] = getCallerAddress(context);

    while (frame && frame % sizeof(uintptr_t) == 0 && size < frame_pointers.size())
    {
        /// A frame record is the address of the record of the caller and the return address.
        uintptr_t record[2];
        memcpy(record, reinterpret_cast<const void *>(frame), sizeof(record));
        if (!record[1])
            break;
        frame_pointers[size++] = reinterpret_cast<void *>(record[1]);
        /// The stack grows down, so the record of the caller is above.
        if (record[0] <= frame)
            break;
        frame = record[0];
    }
    return size;
}
#endif

StackTrace::StackTrace(const ucontext_t & signal_context)
{
    /// This variable from signal handler is not instrumented by Memory Sanitizer.
    __msan_unpoison(&signal_context, sizeof(signal_context));

    /// Capture via libunwind directly, NOT via `tryCapture()`. Under TSan
    /// `tryCapture()` would route through abseil's frame-pointer walker,
    /// and the rbp chain inside a crash signal handler cannot cross glibc's
    /// `__restore_rt` signal trampoline. As observed under TSan:
    ///
    ///   Stack trace: 0x... 0x... 0x... 0x... 0x...   <-- abseil, 5 frames total
    ///   0. src/Common/StackTrace.cpp: StackTrace::StackTrace(ucontext_t const&)
    ///   1. src/Common/SignalHandlers.cpp: signalHandler(int, siginfo_t*, void*)
    ///   2. __tsan::CallUserSignalHandler(...)
    ///   3. sighandler(int, __sanitizer::__sanitizer_siginfo*, void*)
    ///   4. ? @ 0x42520                                <-- __restore_rt, FP walk dies here
    ///
    /// Address `0x42520` in glibc 2.35 (Ubuntu) disassembles to exactly two
    /// instructions:
    ///   mov $0xf, %rax        ; syscall 15 = rt_sigreturn
    ///   syscall
    /// — i.e. `__restore_rt`, the signal trampoline the kernel installs as
    /// the handler's "return address". It is a hand-written asm stub with no
    /// frame-pointer prologue, so abseil's `[rbp]`/`[rbp+8]` walk reaches it
    /// (the kernel preserves `rbp` across signal delivery, and TSan's
    /// `sighandler`/`CallUserSignalHandler` were compiled with frame
    /// pointers) but cannot continue past it. `executeQuery` and everything
    /// below it are missing entirely — exactly the part of the stack the
    /// `arrayExists(x -> x LIKE '%executeQuery%', trace_full)` predicate in
    /// `test_crash_log_extra_fields` is asserting against.
    ///
    /// Libunwind walks `.eh_frame` CFI rather than the rbp chain, and glibc
    /// ships a CFI entry for `__restore_rt` that says "the previous frame's
    /// register state lives in the saved `ucontext_t` on the stack at this
    /// known offset". With that, libunwind crosses the trampoline and
    /// continues unwinding from the interrupted PC back through the user
    /// frames (`raise` → `abort` → `terminate_handler` → throw site →
    /// `DB::executeQueryImpl` → ... → TCPHandler), giving the full trace
    /// the crash log is supposed to capture.
    ///
    /// Why this doesn't matter for SIGUSR1/SIGUSR2 in `tryCapture()`: the profiler
    /// timer interrupts user code (ClickHouse, built with
    /// `-fno-omit-frame-pointer`), so the saved `rbp` at signal time points
    /// into a frame whose chain abseil can follow without ever needing to
    /// cross the trampoline. SIGABRT delivered from `abort()` interrupts
    /// libc's `tgkill` syscall stub — built without frame pointers — so the
    /// FP chain on the interrupted-code side is already broken by the time
    /// the handler runs.
    ///
    /// And the async-unwinder safety concern that motivated using abseil in
    /// `tryCapture()` (a SIGUSR1/SIGUSR2 storm fighting TSan over libunwind's
    /// internal `dl_iterate_phdr` lock) does not apply here: crash signals
    /// fire synchronously, exactly once, on the thread that crashed.
    /// Recover from a fault while unwinding an *interrupted* thread's stack instead of crashing the
    /// server: the frame chain can be malformed (a torn-down or corrupt stack can fault the walker; on
    /// macOS backtrace() walks frame pointers, and fibers are made safe by the make_fcontext terminator
    /// fix, issue #111579). The fault raises SIGSEGV/SIGBUS and SignalHandlers.cpp siglongjmps back here
    /// (guarded by `asynchronous_stack_unwinding`).
    /// Centralized here so every ucontext capture (query profiler, system.stack_trace, and the crash
    /// handler) is protected without each caller setting this up by hand.
    asynchronous_stack_unwinding = true;
    if (0 == sigsetjmp(asynchronous_stack_unwinding_signal_jump_buffer, 1))
    {
#if defined(OS_WASM)
        size = 0;
#elif defined(OS_DARWIN)
        size = backtrace(frame_pointers.data(), FRAMEPOINTER_CAPACITY);
#elif defined(OS_COSMOPOLITAN)
        size = captureByFramePointers(signal_context, frame_pointers);
#else
        size = unw_backtrace(frame_pointers.data(), FRAMEPOINTER_CAPACITY);
#endif
        __msan_unpoison(frame_pointers.data(), size * sizeof(frame_pointers[0]));

        void * caller_address = getCallerAddress(signal_context);

        if (size == 0 && caller_address)
        {
            frame_pointers[0] = caller_address;
            size = 1;
        }
        else
        {
            /// Skip excessive stack frames that we have created while finding stack trace.
            for (size_t i = 0; i < size; ++i)
            {
                if (frame_pointers[i] == caller_address ||
                    /// This compensates for a hack in libunwind, see the "+ 1" in
                    /// UnwindCursor<A, R>::stepThroughSigReturn.
                    frame_pointers[i] == reinterpret_cast<void *>(reinterpret_cast<char *>(caller_address) + 1))
                {
                    offset = i;
                    break;
                }
            }
        }
    }
    else
    {
        /// Faulted mid-unwind; drop the capture.
        size = 0;
    }
    asynchronous_stack_unwinding = false;
}
#endif

StackTrace::StackTrace(FramePointers frame_pointers_, size_t size_, size_t offset_)
    : size(size_)
    , offset(offset_)
    , frame_pointers(std::move(frame_pointers_))
{}

#if defined(OS_DARWIN)
namespace
{

/// A stopped thread that is exiting unmaps its own stack in a syscall that suspension does not
/// interrupt, so its frames are copied by the kernel, which reports a fault instead of taking it.
/// PLCrashReporter reads foreign stacks the same way (`plcrash_async_task_memcpy`).
bool readFrameRecord(uintptr_t fp, uintptr_t (&record)[2])
{
    mach_vm_size_t size = 0;
    return mach_vm_read_overwrite(mach_task_self(), fp, sizeof(record), reinterpret_cast<mach_vm_address_t>(record), &size)
            == KERN_SUCCESS
        && size == sizeof(record);
}

/// Frame-pointer walk of a stopped thread inside [lo, hi), so a torn or foreign chain ends the walk.
/// A fiber's chain ends at the null frame pointer that make_fcontext plants (issue #111579).
size_t walkFramePointers(uintptr_t pc, uintptr_t fp, uintptr_t lo, uintptr_t hi, FramePointers & frames)
{
    size_t size = 0;
    frames[size++] = reinterpret_cast<void *>(pc);
    while (size < FRAMEPOINTER_CAPACITY)
    {
        if (fp < lo || fp >= hi || fp % alignof(uintptr_t) != 0 || hi - fp < 2 * sizeof(uintptr_t))
            break;
        uintptr_t record[2];
        if (!readFrameRecord(fp, record))
            break;
        /// Apple's frame record decoder, which strips pointer authentication from arm64e frames.
        uintptr_t return_address = 0;
        uintptr_t next_fp = pthread_stack_frame_decode_np(reinterpret_cast<uintptr_t>(record), &return_address);
        if (return_address == 0)
            break;
        frames[size++] = reinterpret_cast<void *>(return_address);
        /// Frames only grow towards higher addresses; anything else is a terminator or garbage.
        if (next_fp <= fp)
            break;
        fp = next_fp;
    }
    return size;
}

/// The readable mapping containing `address`, for a frame pointer that is off the thread's own stack
/// (a boost::context fiber stack).
bool findReadableRegion(uintptr_t address, uintptr_t & lo, uintptr_t & hi)
{
    mach_vm_address_t region_address = address;
    mach_vm_size_t region_size = 0;
    vm_region_basic_info_data_64_t info{};
    mach_msg_type_number_t count = VM_REGION_BASIC_INFO_COUNT_64;
    mach_port_t object_name = MACH_PORT_NULL;
    if (mach_vm_region(mach_task_self(), &region_address, &region_size, VM_REGION_BASIC_INFO_64,
            reinterpret_cast<vm_region_info_t>(&info), &count, &object_name) != KERN_SUCCESS)
        return false;
    if (object_name != MACH_PORT_NULL)
        mach_port_deallocate(mach_task_self(), object_name);
    /// mach_vm_region returns the first region at or above the address: it may start past it.
    if (region_address > address || !(info.protection & VM_PROT_READ))
        return false;
    lo = region_address;
    hi = region_address + region_size;
    return true;
}

/// x86_64 Darwin binds imports lazily, in dyld under a lock that a stopped thread may hold, so every
/// external call made while a thread is stopped is bound by calling it once beforehand, as Chromium's
/// sampling profiler does (`SuspendableThreadDelegateMac`).
void bindSuspensionCalls()
{
    thread_resume(MACH_PORT_NULL);
#if defined(__aarch64__)
    arm_thread_state64_t state{};
    mach_msg_type_number_t count = ARM_THREAD_STATE64_COUNT;
    thread_get_state(MACH_PORT_NULL, ARM_THREAD_STATE64, reinterpret_cast<thread_state_t>(&state), &count);
#elif defined(__x86_64__)
    x86_thread_state64_t state{};
    mach_msg_type_number_t count = x86_THREAD_STATE64_COUNT;
    thread_get_state(MACH_PORT_NULL, x86_THREAD_STATE64, reinterpret_cast<thread_state_t>(&state), &count);
#endif
    uintptr_t record[2] = {};
    readFrameRecord(reinterpret_cast<uintptr_t>(&state), record);
    pthread_stack_frame_decode_np(reinterpret_cast<uintptr_t>(record), nullptr);
    uintptr_t lo = 0;
    uintptr_t hi = 0;
    findReadableRegion(reinterpret_cast<uintptr_t>(&state), lo, hi);
    mach_port_deallocate(mach_task_self(), MACH_PORT_NULL);
}

/// One suspension at a time in the process: two threads stopping each other at once (the profiler
/// sampler and a `system.stack_trace` reader) would never resume.
std::mutex suspension_mutex;

}

StackTrace::ThreadHandle StackTrace::ThreadHandle::current()
{
    pthread_t thread = pthread_self();
    ThreadHandle handle;
    handle.mach_thread = pthread_mach_thread_np(thread);
    handle.thread = thread;
    handle.stack_hi = reinterpret_cast<uintptr_t>(pthread_get_stackaddr_np(thread));
    handle.stack_lo = handle.stack_hi - pthread_get_stacksize_np(thread);
    return handle;
}

std::optional<StackTrace::ThreadHandle> StackTrace::ThreadHandle::fromMachThread(mach_port_t mach_thread)
{
    pthread_t thread = pthread_from_mach_thread_np(mach_thread);
    if (!thread)
        return {};
    ThreadHandle handle;
    handle.mach_thread = mach_thread;
    handle.thread = thread;
    /// Racy with the thread exiting right here; harmless, as `thread_suspend` then fails and nothing
    /// below is read.
    handle.stack_hi = reinterpret_cast<uintptr_t>(pthread_get_stackaddr_np(thread));
    handle.stack_lo = handle.stack_hi - pthread_get_stacksize_np(thread);
    return handle;
}

StackTrace::SuspendedThread::SuspendedThread(const ThreadHandle & handle_)
    : handle(handle_)
{
    if (handle.thread == pthread_self())
        return;
    [[maybe_unused]] static const bool bound = (bindSuspensionCalls(), true);
    suspension_mutex.lock();
    suspended = thread_suspend(handle.mach_thread) == KERN_SUCCESS;
    if (!suspended)
        suspension_mutex.unlock();
}

StackTrace::SuspendedThread::~SuspendedThread()
{
    if (suspended)
    {
        thread_resume(handle.mach_thread);
        suspension_mutex.unlock();
    }
}

StackTrace StackTrace::SuspendedThread::captureStackTrace() const
{
    if (!suspended)
        return StackTrace(NoCapture{});

    uintptr_t pc = 0;
    uintptr_t fp = 0;
#if defined(__aarch64__)
    arm_thread_state64_t state{};
    mach_msg_type_number_t count = ARM_THREAD_STATE64_COUNT;
    if (thread_get_state(handle.mach_thread, ARM_THREAD_STATE64, reinterpret_cast<thread_state_t>(&state), &count) != KERN_SUCCESS)
        return StackTrace(NoCapture{});
    pc = arm_thread_state64_get_pc(state);
    fp = arm_thread_state64_get_fp(state);
#elif defined(__x86_64__)
    x86_thread_state64_t state{};
    mach_msg_type_number_t count = x86_THREAD_STATE64_COUNT;
    if (thread_get_state(handle.mach_thread, x86_THREAD_STATE64, reinterpret_cast<thread_state_t>(&state), &count) != KERN_SUCCESS)
        return StackTrace(NoCapture{});
    pc = state.__rip;
    fp = state.__rbp;
#endif
    if (!pc)
        return StackTrace(NoCapture{});

    uintptr_t lo = handle.stack_lo;
    uintptr_t hi = handle.stack_hi;

    FramePointers frames;
    size_t num_frames = 0;
    if ((fp >= lo && fp < hi) || findReadableRegion(fp, lo, hi))
        num_frames = walkFramePointers(pc, fp, lo, hi, frames);
    else
    {
        frames[0] = reinterpret_cast<void *>(pc);
        num_frames = 1;
    }
    return StackTrace(frames, num_frames);
}
#endif

void StackTrace::tryCapture()
{
#if defined(OS_WASM)
    /// No way to walk the stack; every trace is empty.
    size = 0;
#elif defined(OS_DARWIN)
    /// backtrace()/__thread_stack_pcs walks the frame-pointer chain. Safe across boost::context fibers
    /// thanks to the make_fcontext null frame-pointer terminator (issue #111579); malloc-free, so it is
    /// also usable from allocator hooks (e.g. jemalloc sample tracking) that run under DENY_ALLOCATIONS.
    size = backtrace(frame_pointers.data(), FRAMEPOINTER_CAPACITY);
#elif defined(THREAD_SANITIZER)
    /// Under TSan, use abseil's frame-pointer-based unwinding instead of libunwind.
    /// libunwind's async stack unwinding races with TSan's own concurrent
    /// frame-pointer walking. ASan/MSan/UBSan don't have this problem and use
    /// libunwind like a non-sanitizer build.
    int captured = absl::GetStackTrace(frame_pointers.data(), static_cast<int>(FRAMEPOINTER_CAPACITY), /* skip_count= */ 0);
    size = captured > 0 ? static_cast<size_t>(captured) : 0;
#else
    size = unw_backtrace(frame_pointers.data(), FRAMEPOINTER_CAPACITY);
#endif
    __msan_unpoison(frame_pointers.data(), size * sizeof(frame_pointers[0]));
}

/// ClickHouse uses bundled libc++ so type names will be the same on every system thus it's safe to hardcode them
constexpr std::pair<std::string_view, std::string_view> replacements[]
    = {{"::__1", ""}, {"std::basic_string<char, std::char_traits<char>, std::allocator<char>>", "String"}};

/// The type-erasing wrappers of `std::function`, spelled as they appear after @c replacements dropped
/// the `::__1` ABI namespace. These are the frames whose demangled names are pure noise: they spell out
/// the whole captured type and say nothing that the surrounding frames do not already say. Everything
/// else keeps its name, including a `std::` symbol that merely happens to live in a `__functional`
/// header (`std::hash`, `std::less`, ...) - such a frame is where the code really is, so its name is
/// the only useful part of it. In particular, the generic invocation helpers (`std::invoke`,
/// `std::__invoke`, `std::mem_fn`) are deliberately not here: they are not `std::function`-specific,
/// and a frame's name can name the callable they dispatch to - a single-frame prefix match cannot tell
/// a `std::function` trampoline from a direct use, so they keep their names.
constexpr std::string_view std_function_plumbing[] = {
    "std::__function::",  /// `__func`, `__value_func`, `__alloc_func`, `__policy_func`, `__policy_invoker`
};

/// The members of `std::function` itself that carry the noise: the type-erasing call operator, and the
/// constructors, the assignment operators and the destructor, which copy, move and destroy the captured
/// callable. Every other member (`swap`, `target`, `target_type`, `operator bool`, ...) does work of its
/// own and is a normal frame, so it keeps its name. The constructor is spelled both as
/// `function(std::function<` (the copy and move constructors - spelled with the argument so that the
/// default constructor `function()` and `function(std::nullptr_t)`, which merely create an empty object
/// and have short, informative names, are not caught) and as `function<` (the constructor taking a
/// callable, which is a function template, so its own template arguments follow the name:
/// `function<MyCallable, void>(MyCallable&&)`); the assignment operator likewise as
/// `operator=(std::function<` (the copy and move assignment; `operator=(std::nullptr_t)` just resets the
/// object and stays visible) and as `operator=<` (the callable-taking overload:
/// `operator=<MyCallable, void>(MyCallable&&)`).
constexpr std::string_view std_function_noisy_members[]
    = {"operator()", "function(std::function<", "function<", "~function(", "operator=(std::function<", "operator=<"};

static bool isStdFunctionPlumbing(const String & symbol_name)
{
    if (std::ranges::any_of(std_function_plumbing, [&](std::string_view prefix) { return symbol_name.starts_with(prefix); }))
        return true;

    constexpr std::string_view std_function = "std::function<";
    if (!symbol_name.starts_with(std_function))
        return false;

    /// Skip the template argument list to reach the member name: the signature of the callable can nest
    /// its own `<` and `>`, so the closing bracket is the one that brings the depth back to zero.
    size_t depth = 1;
    size_t pos = std_function.size();
    for (; pos < symbol_name.size() && depth != 0; ++pos)
    {
        if (symbol_name[pos] == '<')
            ++depth;
        else if (symbol_name[pos] == '>')
            --depth;
    }
    if (depth != 0)
        return false;

    std::string_view member{symbol_name};
    member.remove_prefix(pos);
    if (!member.starts_with("::"))
        return false;
    member.remove_prefix(2);

    return std::ranges::any_of(std_function_noisy_members, [&](std::string_view noisy) { return member.starts_with(noisy); });
}

// Hide the name of `std::function` plumbing frames (the `__func`/`__value_func`/`__policy_func`
// trampolines from libc++'s `__functional` headers): their demangled names are huge - they spell out
// the whole captured lambda type - and they say nothing that the surrounding frames don't already say.
// Replace parts from @c replacements with shorter aliases
String StackTrace::collapseDemangledNames(std::optional<std::string_view> file, String symbol_name)
{
    if (symbol_name.empty())
        return "?";

    // TODO myrrc surely there is a written version already for better in place search&replace
    for (auto [needle, to] : replacements)
    {
        size_t pos = 0;
        while ((pos = symbol_name.find(needle, pos)) != std::string::npos)
        {
            symbol_name.replace(pos, needle.length(), to);
            pos += to.length();
        }
    }

    /// The file of a frame is the source line the *instruction* maps to, which is not necessarily
    /// where the enclosing function is defined: a compiler-generated or inlined `std::function`
    /// operation puts a line-table entry pointing into `__functional` in the middle of an ordinary
    /// function. Requiring the symbol to name the plumbing as well keeps the frame of such a function
    /// named - it is the only useful part of the frame, and dropping it left `trace_full` in
    /// `system.crash_log` with a bare `?` for the frame that actually crashed. This is much more
    /// likely in a ThinLTO build, where `std::function` calls are inlined across translation units.
    if (file.has_value() && isStdFunctionPlumbing(symbol_name))
    {
        std::string_view file_copy = file.value();
        if (auto trim_pos = file_copy.find_last_of('/'); trim_pos != std::string_view::npos)
            file_copy.remove_suffix(file_copy.size() - trim_pos);
        if (file_copy.ends_with("functional"))
            return "?";
    }

    return symbol_name;
}

struct StackTraceRefTriple
{
    const FramePointers & pointers;
    size_t offset;
    size_t size;
};

struct StackTraceTriple
{
    FramePointers pointers;
    size_t offset;
    size_t size;
};

template <class T>
concept MaybeRef = std::is_same_v<T, StackTraceTriple> || std::is_same_v<T, StackTraceRefTriple>;

static constexpr bool operator<(const MaybeRef auto & left, const MaybeRef auto & right)
{
    return std::tuple{left.pointers, left.size, left.offset} < std::tuple{right.pointers, right.size, right.offset};
}

static void
toStringEveryLineImpl([[maybe_unused]] bool fatal, const StackTraceRefTriple & stack_trace, Fn<void(std::string_view)> auto && callback)
{
    if (stack_trace.size == 0)
        return callback("<Empty trace>");

    size_t frame_index = stack_trace.offset;
#if (defined(__ELF__) && !defined(OS_FREEBSD)) || defined(OS_DARWIN)
    size_t inline_frame_index = 0;
    auto callback_wrapper = [&](const StackTrace::Frame & frame)
    {
        DB::WriteBufferFromOwnString out;

        /// Inline frame
        if (!frame.virtual_addr)
        {
            out << frame_index << "." << inline_frame_index++ << ". ";
        }
        else
        {
            out << frame_index++ << ". ";
            inline_frame_index = 0;
        }

        if (frame.file.has_value() && frame.line.has_value())
        {
            out << *frame.file << ':' << *frame.line;
            if (frame.column.has_value() && *frame.column > 0)
                out << ':' << *frame.column;
            out << ": ";
        }

        if (frame.symbol.has_value())
            out << StackTrace::collapseDemangledNames(frame.file, frame.symbol.value());
        else
            out << "?";

        if (frame.object && shouldShowAddress(frame.physical_addr))
        {
            out << " @ ";
            DB::writePointerHex(frame.physical_addr, out);
        }

        callback(out.str());
    };
#elif defined(OS_WINDOWS)
    auto callback_wrapper = [&](const StackTrace::Frame & frame)
    {
        /// Only the offset of a frame inside the executable is shown, never its runtime address:
        /// see `forEachFrame`.
        if (frame.physical_addr && shouldShowAddress(frame.physical_addr))
            callback(fmt::format("{}. ? @ {:#x}", frame_index++, reinterpret_cast<uintptr_t>(frame.physical_addr)));
        else if (frame.virtual_addr)
            callback(fmt::format("{}. ?", frame_index++));
    };
#else
    auto callback_wrapper = [&](const StackTrace::Frame & frame)
    {
        if (frame.virtual_addr && shouldShowAddress(frame.virtual_addr))
            callback(fmt::format("{}. {:#x}", frame_index++, reinterpret_cast<uintptr_t>(frame.virtual_addr)));
    };
#endif

    StackTrace::forEachFrame(stack_trace.pointers, stack_trace.offset, stack_trace.size, callback_wrapper, fatal);
}

void StackTrace::toStringEveryLine(std::function<void(std::string_view)> callback) const
{
    toStringEveryLineImpl(true, {frame_pointers, offset, size}, std::move(callback));
}

void StackTrace::toStringEveryLine(const FramePointers & frame_pointers, std::function<void(std::string_view)> callback)
{
    toStringEveryLineImpl(true, {frame_pointers, 0, static_cast<size_t>(std::ranges::find(frame_pointers, nullptr) - frame_pointers.begin())}, std::move(callback));
}

void StackTrace::toStringEveryLine(void ** frame_pointers_raw, size_t offset, size_t size, std::function<void(std::string_view)> callback)
{
    __msan_unpoison(frame_pointers_raw, size * sizeof(*frame_pointers_raw));

    FramePointers frame_pointers{};
    std::copy_n(frame_pointers_raw, size, frame_pointers.begin());

    toStringEveryLineImpl(true, {frame_pointers, offset, size}, std::move(callback));
}

struct CacheEntry
{
    std::mutex mutex;
    std::optional<String> stacktrace_string;
};

using CacheEntryPtr = std::shared_ptr<CacheEntry>;

static constinit bool can_use_cache = false;

using StackTraceCacheBase = std::map<StackTraceTriple, CacheEntryPtr, std::less<>>;

struct StackTraceCache : public StackTraceCacheBase
{
    StackTraceCache()
        : StackTraceCacheBase()
    {
        can_use_cache = true;
    }

    ~StackTraceCache()
    {
        can_use_cache = false;
    }
};

static StackTraceCache cache;

static DB::SharedMutex stacktrace_cache_mutex;

static String toStringCached(const FramePointers & pointers, size_t offset, size_t size)
{
    const StackTraceRefTriple key{pointers, offset, size};

    if (!can_use_cache)
    {
        DB::WriteBufferFromOwnString out;
        toStringEveryLineImpl(false, key, [&](std::string_view str) { out << str << '\n'; });
        return out.str();
    }

    /// Calculation of stack trace text is extremely slow.
    /// We use cache because otherwise the server could be overloaded by trash queries.
    /// Note that this cache can grow unconditionally, but practically it should be small.
    CacheEntryPtr cache_entry;

    // Optimistic try for cache hit to avoid any contention whatsoever, should be the main hot code route
    {
        std::shared_lock read_lock{stacktrace_cache_mutex};
        if (auto it = cache.find(key); it != cache.end())
            cache_entry = it->second;
    }

    // Create a new entry in case of a cache miss
    if (!cache_entry)
    {
        std::unique_lock write_lock{stacktrace_cache_mutex};

        // We should recheck because `shared_lock` was released before we acquired `write_lock`
        if (auto it = cache.find(key); it != cache.end())
            cache_entry = it->second; // Another thread managed to created this entry before us
        else
            cache_entry = cache.emplace(StackTraceTriple{pointers, offset, size}, std::make_shared<CacheEntry>()).first->second;
    }

    // Do not hold `stacktrace_cache_mutex` while running possibly slow calculation of stack trace text
    std::scoped_lock lock(cache_entry->mutex);
    if (!cache_entry->stacktrace_string.has_value())
    {
        DB::WriteBufferFromOwnString out;
        toStringEveryLineImpl(false, key, [&](std::string_view str) { out << str << '\n'; });
        cache_entry->stacktrace_string = out.str();
    }

    return *cache_entry->stacktrace_string;
}

std::string StackTrace::toString() const
{
    return toStringCached(frame_pointers, offset, size);
}

std::string StackTrace::toString(void * const * frame_pointers_raw, size_t offset, size_t size)
{
    __msan_unpoison(frame_pointers_raw, size * sizeof(*frame_pointers_raw));

    FramePointers frame_pointers{};
    std::copy_n(frame_pointers_raw, size, frame_pointers.begin());

    return toStringCached(frame_pointers, offset, size);
}

void StackTrace::dropCache()
{
    std::lock_guard lock{stacktrace_cache_mutex};
    cache.clear();
}


#if !defined(OS_WINDOWS)
thread_local bool asynchronous_stack_unwinding = false;
thread_local sigjmp_buf asynchronous_stack_unwinding_signal_jump_buffer;
#endif

#pragma clang diagnostic pop
