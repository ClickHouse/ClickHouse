#include <Interpreters/JIT/CHJIT.h>

#if USE_EMBEDDED_COMPILER

#include <sys/mman.h>
#include <cstring>
#if defined(OS_DARWIN)
#include <strings.h>
#endif
#if defined(OS_LINUX)
#include <sys/auxv.h>
#endif
#include <boost/noncopyable.hpp>

#include <llvm/Analysis/CGSCCPassManager.h>
#include <llvm/Analysis/LoopAnalysisManager.h>
#include <llvm/Passes/PassBuilder.h>
#include <llvm/IR/IRBuilder.h>
#include <llvm/IR/Mangler.h>
#include <llvm/IR/Type.h>
#include <llvm/IR/LegacyPassManager.h>
#include <llvm/ExecutionEngine/JITSymbol.h>
#include <llvm/ExecutionEngine/SectionMemoryManager.h>
#include <llvm/TargetParser/SubtargetFeature.h>
#include <llvm/MC/TargetRegistry.h>
#include <llvm/Support/DynamicLibrary.h>
#include <llvm/TargetParser/Host.h>
#include <llvm/Support/TargetSelect.h>
#include <llvm/Support/SmallVectorMemoryBuffer.h>

#include <base/getPageSize.h>
#include <base/memcmpSmall.h>
#include <Common/Exception.h>
#include <Common/ErrnoException.h>
#include <Common/Jemalloc.h>
#include <Common/JemallocJITArena.h>
#include <Common/ServerOwnedMemory.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/formatReadable.h>
#include <Core/Types.h>
#include <Interpreters/JIT/JITCompilationSlots.h>


#if USE_GPU
extern "C" void LLVMInitializeNVPTXTargetInfo();
extern "C" void LLVMInitializeNVPTXTarget();
extern "C" void LLVMInitializeNVPTXTargetMC();
extern "C" void LLVMInitializeNVPTXAsmPrinter();
#endif

namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_COMPILE_CODE;
    extern const int LOGICAL_ERROR;
    extern const int CANNOT_ALLOCATE_MEMORY;
    extern const int CANNOT_MPROTECT;
}

namespace
{

/// Convenience: scope guard that pins the calling thread's allocations to the dedicated JIT arena.
/// Use within any block that calls into LLVM, so heap allocations made by LLVM (which uses global
/// `operator new`) don't pollute the default arena. Frees auto-route via jemalloc's per-extent
/// metadata, so only allocation-side blocks need scoping.
/// The binary is built with branch protection (`-mbranch-protection`, see `ENABLE_BTI`): generate the JIT code the same
/// way, and guard its pages with BTI, as `ld.so` does for the binary.
void setBranchProtectionAttributes(llvm::Module & module)
{
#if defined(__aarch64__) && (defined(__ARM_FEATURE_BTI_DEFAULT) || defined(__ARM_FEATURE_PAC_DEFAULT))
    for (auto & function : module)
    {
        if (function.isDeclaration())
            continue;
#    if defined(__ARM_FEATURE_BTI_DEFAULT)
        function.addFnAttr("branch-target-enforcement");
#    endif
#    if defined(__ARM_FEATURE_PAC_DEFAULT)
#        if __ARM_FEATURE_PAC_DEFAULT & 4
        function.addFnAttr("sign-return-address", "all");
#        else
        function.addFnAttr("sign-return-address", "non-leaf");
#        endif
#        if __ARM_FEATURE_PAC_DEFAULT & 2
        function.addFnAttr("sign-return-address-key", "b_key");
#        else
        function.addFnAttr("sign-return-address-key", "a_key");
#        endif
#    endif
    }
#else
    UNUSED(module);
#endif
}

int getExecutableCodeProtection()
{
#if defined(__aarch64__) && defined(__ARM_FEATURE_BTI_DEFAULT) && defined(OS_LINUX)
    /// `HWCAP2_BTI` and `PROT_BTI`, missing in the headers of the sysroot. Without kernel support `mprotect` rejects `PROT_BTI`.
    static const int bti = (getauxval(AT_HWCAP2) & (1UL << 17)) ? 0x10 : 0;
    return PROT_READ | PROT_EXEC | bti;
#else
    return PROT_READ | PROT_EXEC;
#endif
}

class JITAllocationScope : private DB::ScopedJemallocThreadArena
{
public:
    JITAllocationScope() : DB::ScopedJemallocThreadArena(DB::JemallocJITArena::getArenaIndex()) {}

    /// Run a callable inside a `JITAllocationScope` and return its result.
    template <typename F>
    static auto run(F && fn)
    {
        JITAllocationScope scope;
        return std::forward<F>(fn)();
    }
};

/// For what the instance keeps after a compilation (compiled code, symbols): it is the server's, not the query's that
/// compiled it, and is freed in a `ServerOwnedMemoryScope` too, see `Common/ServerOwnedMemory.h`.
class ServerOwnedJITAllocationScope : private ServerOwnedMemoryScope, private JITAllocationScope
{
};

/// Makes the machine create the subtarget of the code compiled here, which has no target attributes. A machine creates
/// its subtargets on first use and keeps them: most of its memory (~0.6 of ~0.7 MiB on x86-64).
void createSubtarget(const llvm::TargetMachine & machine)
{
    llvm::LLVMContext context;
    llvm::Module module("subtarget", context);
    module.setDataLayout(machine.createDataLayout());
    module.setTargetTriple(machine.getTargetTriple());
    auto * function_type = llvm::FunctionType::get(llvm::Type::getVoidTy(context), /* isVarArg = */ false);
    auto * function = llvm::Function::Create(function_type, llvm::Function::ExternalLinkage, "subtarget", module);
    machine.getSubtargetImpl(*function);
}

/// Harden the JIT code like the rest of the binary (`-fstack-protector-strong` and `-fstack-clash-protection` in
/// `CMakeLists.txt`): compiler flags reach only the code generated by Clang, not the IR built here.
void setStackProtectionAttributes([[maybe_unused]] llvm::Module & module)
{
    for ([[maybe_unused]] auto & function : module)
    {
        if (function.isDeclaration())
            continue;
#if defined(__SSP_STRONG__)
        function.addFnAttr(llvm::Attribute::StackProtectStrong);
#endif
#if !defined(OS_DARWIN) && !defined(OS_SUNOS) && (defined(__x86_64__) || defined(__aarch64__) || defined(__powerpc64__) || defined(__s390x__))
        function.addFnAttr("probe-stack", "inline-asm");
#endif
    }
}

}


/// These functions will be provided to the linker of JIT code,
/// so it can call them to work with big integers on platforms without native support.
///
/// IMPORTANT: every libcall is registered as a signed/unsigned pair. LLVM picks the
/// signed or unsigned variant based on whether the IR uses `fptosi`/`sitofp`/`sdiv`/`srem`
/// or `fptoui`/`uitofp`/`udiv`/`urem`. Forgetting the unsigned half compiles fine but
/// fails the JIT link at run time with `Could not find symbol __fixunsdfti` (or similar).
/// Keep the lists below symmetric.
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wbit-int-extension"
#pragma clang diagnostic ignored "-Wreserved-identifier"

using BitInt128 = signed _BitInt(128);
using BitUInt128 = unsigned _BitInt(128);

/// NOLINTBEGIN
extern "C" BitInt128 __divti3(BitInt128, BitInt128);
extern "C" BitInt128 __modti3(BitInt128, BitInt128);
extern "C" BitUInt128 __udivti3(BitUInt128, BitUInt128);
extern "C" BitUInt128 __umodti3(BitUInt128, BitUInt128);

extern "C" BitInt128 __fixsfti(float);
extern "C" BitInt128 __fixdfti(double);
extern "C" BitUInt128 __fixunssfti(float);
extern "C" BitUInt128 __fixunsdfti(double);

extern "C" float __floattisf(BitInt128);
extern "C" float __floatuntisf(BitUInt128);
extern "C" double __floattidf(BitInt128);
extern "C" double __floatuntidf(BitUInt128);

#if defined(__SSP_STRONG__)
/// Called by the stack protector of the JIT code on a smashed canary.
extern "C" void __stack_chk_fail();
/// The canary on the targets that keep it in a global rather than in TLS (AArch64, RISC-V); null elsewhere.
extern "C" __attribute__((weak)) uintptr_t __stack_chk_guard;
#endif
/// NOLINTEND

#pragma clang diagnostic pop


/** Simple module to object file compiler.
  * Result object cannot be used as machine code directly, it should be passed to linker.
  */
class JITCompiler
{
public:

    explicit JITCompiler(llvm::TargetMachine &target_machine_)
    : target_machine(target_machine_)
    {
    }

    std::unique_ptr<llvm::MemoryBuffer> compile(llvm::Module & module)
    {
        auto materialize_error = module.materializeAll();
        if (materialize_error)
        {
            std::string error_message;
            handleAllErrors(std::move(materialize_error),
                [&](const llvm::ErrorInfoBase & error_info) { error_message = error_info.message(); });

            throw Exception(ErrorCodes::CANNOT_COMPILE_CODE, "Cannot materialize module: {}", error_message);
        }

        llvm::SmallVector<char, 4096> object_buffer;

        llvm::raw_svector_ostream object_stream(object_buffer);
        llvm::legacy::PassManager pass_manager;
        llvm::MCContext * machine_code_context = nullptr;

        if (target_machine.addPassesToEmitMC(pass_manager, machine_code_context, object_stream))
            throw Exception(ErrorCodes::CANNOT_COMPILE_CODE, "MachineCode is not supported for the platform");

        pass_manager.run(module);

        std::unique_ptr<llvm::MemoryBuffer> compiled_object_buffer = std::make_unique<llvm::SmallVectorMemoryBuffer>(
            std::move(object_buffer), "<in memory object compiled from " + module.getModuleIdentifier() + ">");

        return compiled_object_buffer;
    }

    ~JITCompiler() = default;

private:
    llvm::TargetMachine & target_machine;
};

/** Arena that allocate all memory with system page_size.
  * All allocated pages can be protected with protection_flags using protect method.
  * During destruction all allocated pages protection_flags will be reset.
  */
class PageArena : private boost::noncopyable
{
public:
    PageArena() : page_size(::getPageSize()) {}

    char * allocate(size_t size, size_t alignment)
    {
        /** First check if in some allocated page blocks there are enough free memory to make allocation.
          * If there is no such block create it and then allocate from it.
          */

        for (size_t i = 0; i < page_blocks.size(); ++i)
        {
            char * result = tryAllocateFromPageBlockWithIndex(size, alignment, i);
            if (result)
                return result;
        }

        allocateNextPageBlock(size);
        size_t allocated_page_index = page_blocks.size() - 1;
        char * result = tryAllocateFromPageBlockWithIndex(size, alignment, allocated_page_index);
        chassert(result);

        return result;
    }

    [[nodiscard]] size_t getAllocatedSize() const { return allocated_size; }

    [[nodiscard]] size_t getPageSize() const { return page_size; }

    ~PageArena()
    {
        protect(PROT_READ | PROT_WRITE);

        for (auto & page_block : page_blocks)
            free(page_block.base());
    }

    void protect(int protection_flags)
    {
        /** The code is partially based on the LLVM codebase
              * The LLVM Project is under the Apache License v2.0 with LLVM Exceptions.
              */

#    if defined(__NetBSD__) && defined(PROT_MPROTECT)
        protection_flags |= PROT_MPROTECT(PROT_READ | PROT_WRITE | PROT_EXEC);
#    endif

        bool invalidate_cache = (protection_flags & PROT_EXEC);

        for (const auto & block : page_blocks)
        {
#    if defined(__arm__) || defined(__aarch64__)
            /// Certain ARM implementations treat icache clear instruction as a memory read,
            /// and CPU segfaults on trying to clear cache on !PROT_READ page.
            /// Therefore we need to temporarily add PROT_READ for the sake of flushing the instruction caches.
            if (invalidate_cache && !(protection_flags & PROT_READ))
            {
                int res = mprotect(block.base(), block.blockSize(), protection_flags | PROT_READ);
                if (res != 0)
                    throw ErrnoException(ErrorCodes::CANNOT_MPROTECT, "Cannot mprotect memory region");

                llvm::sys::Memory::InvalidateInstructionCache(block.base(), block.blockSize());
                invalidate_cache = false;
            }
#    endif
            int res = mprotect(block.base(), block.blockSize(), protection_flags);
            if (res != 0)
                throw ErrnoException(ErrorCodes::CANNOT_MPROTECT, "Cannot mprotect memory region");

            if (invalidate_cache)
                llvm::sys::Memory::InvalidateInstructionCache(block.base(), block.blockSize());
        }
    }

private:
    struct PageBlock
    {
    public:
        PageBlock(void * pages_base_, size_t pages_size_, size_t page_size_)
            : pages_base(pages_base_), pages_size(pages_size_), page_size(page_size_)
        {
        }

        [[nodiscard]] void * base() const { return pages_base; }
        [[nodiscard]] size_t pagesSize() const { return pages_size; }
        [[nodiscard]] size_t pageSize() const { return page_size; }
        [[nodiscard]] size_t blockSize() const { return pages_size * page_size; }

    private:
        void * pages_base;
        size_t pages_size;
        size_t page_size;
    };

    std::vector<PageBlock> page_blocks;

    std::vector<size_t> page_blocks_allocated_size;

    size_t page_size = 0;

    size_t allocated_size = 0;

    char * tryAllocateFromPageBlockWithIndex(size_t size, size_t alignment, size_t page_block_index)
    {
        chassert(page_block_index < page_blocks.size());
        auto & pages_block = page_blocks[page_block_index];

        size_t block_size = pages_block.blockSize();
        size_t & block_allocated_size = page_blocks_allocated_size[page_block_index];
        size_t block_free_size = block_size - block_allocated_size;

        uint8_t * pages_start = static_cast<uint8_t *>(pages_block.base());
        void * pages_offset = pages_start + block_allocated_size;

        auto * result = std::align(alignment, size, pages_offset, block_free_size);

        if (result)
        {
            block_allocated_size = reinterpret_cast<uint8_t *>(result) - pages_start;
            block_allocated_size += size;

            return static_cast<char *>(result);
        }

        return nullptr;
    }

    void allocateNextPageBlock(size_t size)
    {
        size_t pages_to_allocate_size = ((size / page_size) + 1) * 2;
        size_t allocate_size = page_size * pages_to_allocate_size;

        void * buf = nullptr;
        int res = posix_memalign(&buf, page_size, allocate_size);

        if (res != 0)
            ErrnoException::throwWithErrno(
                ErrorCodes::CANNOT_ALLOCATE_MEMORY,
                res,
                "Cannot allocate memory (posix_memalign) alignment {} size {}",
                page_size,
                ReadableSize(allocate_size));

        page_blocks.emplace_back(buf, pages_to_allocate_size, page_size);
        page_blocks_allocated_size.emplace_back(0);

        allocated_size += allocate_size;
    }
};

#ifdef PRINT_ASSEMBLY

/// Needs a build with `-DLLVM_TRIM_FOR_JIT=0`: by default LLVM is built without the assembly printer
/// (see `contrib/llvm-project-cmake/CMakeLists.txt`).
class AssemblyPrinter
{
public:
    explicit AssemblyPrinter(llvm::TargetMachine &target_machine_)
        : target_machine(target_machine_)
    {
    }

    void print(llvm::Module & module)
    {
        llvm::legacy::PassManager pass_manager;
        target_machine.Options.MCOptions.AsmVerbose = true;
        if (target_machine.addPassesToEmitFile(pass_manager, llvm::errs(), nullptr, llvm::CodeGenFileType::AssemblyFile))
            throw Exception(ErrorCodes::CANNOT_COMPILE_CODE, "MachineCode cannot be printed");

        pass_manager.run(module);
    }
private:
    llvm::TargetMachine & target_machine;
};

#endif

/** MemoryManager for module.
  * Keep total allocated size during RuntimeDyld linker execution.
  */
class JITModuleMemoryManager : public llvm::RTDyldMemoryManager
{
public:
    uint8_t * allocateCodeSection(uintptr_t size, unsigned alignment, unsigned, llvm::StringRef) override
    {
        return reinterpret_cast<uint8_t *>(ex_page_arena.allocate(size, alignment));
    }

    uint8_t * allocateDataSection(uintptr_t size, unsigned alignment, unsigned, llvm::StringRef, bool is_read_only) override
    {
        if (is_read_only)
            return reinterpret_cast<uint8_t *>(ro_page_arena.allocate(size, alignment));
        return reinterpret_cast<uint8_t *>(rw_page_arena.allocate(size, alignment));
    }

    bool finalizeMemory(std::string *) override
    {
        ro_page_arena.protect(PROT_READ);
        ex_page_arena.protect(getExecutableCodeProtection());
        return true;
    }

    [[nodiscard]] size_t allocatedSize() const
    {
        size_t data_size = rw_page_arena.getAllocatedSize() + ro_page_arena.getAllocatedSize();
        size_t code_size = ex_page_arena.getAllocatedSize();

        return data_size + code_size;
    }

private:
    PageArena rw_page_arena;
    PageArena ro_page_arena;
    PageArena ex_page_arena;
};

class JITSymbolResolver : public llvm::LegacyJITSymbolResolver
{
public:
    explicit JITSymbolResolver(const llvm::DataLayout & layout_) : layout(layout_) {}

    llvm::JITSymbol findSymbolInLogicalDylib(const std::string &) override { return nullptr; }

    llvm::JITSymbol findSymbol(const std::string & Name) override
    {
        auto address_it = symbol_name_to_symbol_address.find(Name);
        if (address_it == symbol_name_to_symbol_address.end())
            throw Exception(ErrorCodes::CANNOT_COMPILE_CODE, "Could not find symbol {}", Name);

        uint64_t symbol_address = reinterpret_cast<uint64_t>(address_it->second);
        auto jit_symbol = llvm::JITSymbol(symbol_address, llvm::JITSymbolFlags::None);

        return jit_symbol;
    }

    /// Store symbols under their target-mangled names so findSymbol, which receives
    /// names already mangled by LLVM, can look them up directly. On macOS the mangler
    /// prepends '_' to C symbol names; on ELF targets the mangled form is identical
    /// to the input. Canonicalizing here means lookup never needs a fallback path.
    void registerSymbol(const std::string & symbol_name, void * symbol)
    {
        std::string mangled_name;
        llvm::raw_string_ostream mangled_name_stream(mangled_name);
        llvm::Mangler::getNameWithPrefix(mangled_name_stream, symbol_name, layout);
        mangled_name_stream.flush();
        symbol_name_to_symbol_address[mangled_name] = symbol;
    }

    ~JITSymbolResolver() override = default;

private:
    const llvm::DataLayout & layout;
    std::unordered_map<std::string, void *> symbol_name_to_symbol_address;
};

CHJIT::CHJIT()
{
    /// Run by `makeServerOwned`, so all of it is the server's.
    JITAllocationScope scope;

    kept_target_machine = createServerOwnedTargetMachine();
    /// Every machine comes from `createTargetMachine`, so all of them have this layout.
    layout = kept_target_machine->createDataLayout();
    symbol_resolver = std::make_unique<JITSymbolResolver>(layout);

    /// Define common symbols that can be generated during compilation
    /// Necessary for valid linker symbol resolution
    symbol_resolver->registerSymbol("memset", reinterpret_cast<void *>(&memset));
    symbol_resolver->registerSymbol("memcpy", reinterpret_cast<void *>(&memcpy));
    symbol_resolver->registerSymbol("memcmp", reinterpret_cast<void *>(&memcmp));
    symbol_resolver->registerSymbol("memcmpSmallCharsAllowOverflow15", reinterpret_cast<void *>(&memcmpSmallCharsAllowOverflow15));

#if defined(OS_DARWIN)
    /// On Apple targets LLVM lowers constant-pattern memsets and zeroing to these libc helpers,
    /// so the JIT must be able to resolve them.
    symbol_resolver->registerSymbol("memset_pattern4", reinterpret_cast<void *>(&memset_pattern4));
    symbol_resolver->registerSymbol("memset_pattern8", reinterpret_cast<void *>(&memset_pattern8));
    symbol_resolver->registerSymbol("memset_pattern16", reinterpret_cast<void *>(&memset_pattern16));
    symbol_resolver->registerSymbol("bzero", reinterpret_cast<void *>(&bzero));
#endif

    /// Initialization (not a cast) picks the right overload where libc++ declares an
    /// overload set for fmod, and stays tidy-clean where musl declares a single C function.
    double (*fmod_double)(double, double) = &fmod;
    symbol_resolver->registerSymbol("fmod", reinterpret_cast<void *>(fmod_double));
    /// Signed and unsigned variants must be kept together: see the comment above the extern declarations.
    symbol_resolver->registerSymbol("__divti3", reinterpret_cast<void *>(&__divti3));
    symbol_resolver->registerSymbol("__modti3", reinterpret_cast<void *>(&__modti3));
    symbol_resolver->registerSymbol("__udivti3", reinterpret_cast<void *>(&__udivti3));
    symbol_resolver->registerSymbol("__umodti3", reinterpret_cast<void *>(&__umodti3));

#if defined(__SSP_STRONG__)
    symbol_resolver->registerSymbol("__stack_chk_fail", reinterpret_cast<void *>(&__stack_chk_fail));
    if (&__stack_chk_guard)
        symbol_resolver->registerSymbol("__stack_chk_guard", reinterpret_cast<void *>(&__stack_chk_guard));
#endif

    symbol_resolver->registerSymbol("__fixsfti", reinterpret_cast<void *>(&__fixsfti));
    symbol_resolver->registerSymbol("__fixdfti", reinterpret_cast<void *>(&__fixdfti));
    symbol_resolver->registerSymbol("__fixunssfti", reinterpret_cast<void *>(&__fixunssfti));
    symbol_resolver->registerSymbol("__fixunsdfti", reinterpret_cast<void *>(&__fixunsdfti));

    symbol_resolver->registerSymbol("__floattisf", reinterpret_cast<void *>(&__floattisf));
    symbol_resolver->registerSymbol("__floatuntisf", reinterpret_cast<void *>(&__floatuntisf));
    symbol_resolver->registerSymbol("__floattidf", reinterpret_cast<void *>(&__floattidf));
    symbol_resolver->registerSymbol("__floatuntidf", reinterpret_cast<void *>(&__floatuntidf));
}

CHJIT::~CHJIT() = default;

CHJIT::CompiledModule CHJIT::compileModule(std::function<void (llvm::Module &)> compile_function, bool slp_vectorization)
{
    /// Waits while `max_concurrent_jit_compilations` compilations run. Taken before the machine and given back after it, so
    /// the limit also bounds the number of machines.
    auto slot = JITCompilationSlots::instance().acquireForCurrentQuery();

    /// The machine that the instance keeps, unless another compilation uses it. Nobody waits for this lock.
    if (kept_target_machine_lock.try_lock())
    {
        std::lock_guard lock(kept_target_machine_lock, std::adopt_lock);
        /// Null after a compilation on it threw.
        if (!kept_target_machine)
            kept_target_machine = createServerOwnedTargetMachine();

        try
        {
            return compileModuleWithMachine(compile_function, *kept_target_machine, slp_vectorization);
        }
        catch (...)
        {
            /// LLVM is not exception safe, so the machine is not used again: the next compilation that gets the lock
            /// creates another.
            kept_target_machine.reset();
            throw;
        }
    }

    /// The kept machine is in use: this compilation creates a machine of its own, which is the query's like its module and
    /// is destroyed when the compilation ends.
    auto machine = createTargetMachine();
    return compileModuleWithMachine(compile_function, *machine, slp_vectorization);
}

CHJIT::CompiledModule CHJIT::compileModuleWithMachine(
    const std::function<void (llvm::Module &)> & compile_function, llvm::TargetMachine & machine, bool slp_vectorization)
{
    /// Building, optimizing and generating the code of the module take no lock that another compilation waits for: they
    /// touch only the module, its context and this machine.
    const uint64_t module_key = next_module_key.fetch_add(1, std::memory_order_relaxed);

    /// A fresh context per compile: `LLVMContext` never frees the constants it interns, and the optimizer
    /// creates new ones for every distinct literal, so a long-lived context grows without bound.
    /// Declared before `module`, which must be destroyed first.
    auto context = JITAllocationScope::run([] { return std::make_unique<llvm::LLVMContext>(); });

    /// LLVM-touching work is wrapped in `JITAllocationScope` so its allocations land in the JIT
    /// arena. Caller-side ClickHouse code that runs between LLVM calls (error handling further
    /// down, symbol-name strings, result-map population) is intentionally left outside the scopes
    /// so it stays in the default arena.
    ///
    /// Module creation and IR building (`compile_function`, which uses `llvm::IRBuilder` and friends)
    /// are fused into a single scope: the IR objects they allocate are owned by the module, so they
    /// belong in the JIT arena alongside the module itself.
    auto module = JITAllocationScope::run([&]
    {
        auto new_module = createModuleForCompilation(*context, machine, module_key);
        compile_function(*new_module);
        return new_module;
    });

    return compileModule(std::move(module), machine, module_key, slp_vectorization);
}

std::unique_ptr<llvm::Module> CHJIT::createModuleForCompilation(llvm::LLVMContext & context, const llvm::TargetMachine & machine, uint64_t module_key) const
{
    std::unique_ptr<llvm::Module> module = std::make_unique<llvm::Module>("jit" + std::to_string(module_key), context);
    module->setDataLayout(layout);
    module->setTargetTriple(machine.getTargetTriple());

    return module;
}

CHJIT::CompiledModule CHJIT::compileModule(std::unique_ptr<llvm::Module> module, llvm::TargetMachine & machine, uint64_t module_key, bool slp_vectorization)
{
    /// Single scope around the back-to-back pure-LLVM calls (optimization passes → assembly print
    /// → codegen → object parsing). `buffer` is declared at function scope because the parsed
    /// `ObjectFile` keeps a non-owning reference into it, so the buffer must outlive the linker
    /// step further down.
    std::unique_ptr<llvm::MemoryBuffer> buffer;
    auto object = JITAllocationScope::run([&]
    {
        runOptimizationPassesOnModule(*module, machine, slp_vectorization);
        setStackProtectionAttributes(*module);
        setBranchProtectionAttributes(*module);

#ifdef PRINT_ASSEMBLY
        AssemblyPrinter assembly_printer(machine);
        assembly_printer.print(*module);
#endif

        JITCompiler compiler(machine);
        buffer = compiler.compile(*module);
        return llvm::object::ObjectFile::createObjectFile(*buffer);
    });

    if (!object)
    {
        std::string error_message;
        handleAllErrors(object.takeError(), [&](const llvm::ErrorInfoBase & error_info) { error_message = error_info.message(); });

        throw Exception(ErrorCodes::CANNOT_COMPILE_CODE, "Cannot create object file from compiled buffer: {}", error_message);
    }

    /// The result is the caller's, so it is made outside the scope of the linker below.
    VectorWithMemoryTracking<std::string> function_names;
    for (const auto & function : *module)
        if (!function.isDeclaration())
            function_names.emplace_back(function.getName());
    VectorWithMemoryTracking<void *> function_addresses(function_names.size());

    CompiledModule compiled_module;
    /// The exception is the caller's, like the result, so it is thrown after the scope of the linker below.
    std::optional<size_t> missing_symbol_index;
    {
        /// The linker reads `symbol_resolver`, which `registerExternalSymbol` changes, and the module goes into the map.
        std::lock_guard lock(jit_lock);
        /// The compiled code stays in the instance until `deleteCompiledModule`, which can run for another query.
        ServerOwnedJITAllocationScope scope;

        /// `JITModuleMemoryManager`'s constructor itself does no allocations beyond its embedded
        /// `PageArena` members (which are empty until `loadObject` triggers `allocate*Section`).
        /// Those PageArenas use `posix_memalign`, which is intercepted into `je_posix_memalign`
        /// (`Common/malloc.cpp`), so in this scope the reserved executable/data pages also land in the
        /// dedicated JIT arena. They are therefore counted inside `jemalloc.jit_arena.active_bytes`
        /// (overlap, not in addition to it).
        auto module_memory_manager = std::make_unique<JITModuleMemoryManager>();
        llvm::RuntimeDyld dynamic_linker = {*module_memory_manager, *symbol_resolver};
        std::unique_ptr<llvm::RuntimeDyld::LoadedObjectInfo> linked_object = dynamic_linker.loadObject(*object.get());

        dynamic_linker.resolveRelocations();
        module_memory_manager->finalizeMemory(nullptr);

        for (size_t i = 0; i < function_names.size(); ++i)
        {
            auto jit_symbol = dynamic_linker.getSymbol(getMangledName(function_names[i]));

            if (!jit_symbol)
            {
                missing_symbol_index = i;
                break;
            }

            function_addresses[i] = reinterpret_cast<void *>(jit_symbol.getAddress());
        }

        /// Otherwise the compiled code is freed here, in the scope it was allocated in.
        if (!missing_symbol_index)
        {
            compiled_module.size = module_memory_manager->allocatedSize();
            compiled_module.identifier = module_key;

            module_identifier_to_memory_manager[module_key] = std::move(module_memory_manager);
        }
    }

    if (missing_symbol_index)
        throw Exception(
            ErrorCodes::CANNOT_COMPILE_CODE, "DynamicLinker could not find symbol {} after compilation", function_names[*missing_symbol_index]);

    for (size_t i = 0; i < function_names.size(); ++i)
        compiled_module.function_name_to_symbol.emplace(std::move(function_names[i]), function_addresses[i]);

    compiled_code_size.fetch_add(compiled_module.size, std::memory_order_relaxed);

    return compiled_module;
}

void CHJIT::deleteCompiledModule(const CHJIT::CompiledModule & module)
{
    std::lock_guard lock(jit_lock);

    auto module_it = module_identifier_to_memory_manager.find(module.identifier);
    if (module_it == module_identifier_to_memory_manager.end())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "There is no compiled module with identifier {}", module.identifier);

    /// The compiled code is the server's, see `compileModule`.
    /// `~JITModuleMemoryManager` runs LLVM symbol cleanup, which may briefly allocate transient state.
    /// Frees auto-route to the right arena via jemalloc's chunk metadata, so only the brief allocs need the JIT arena.
    {
        ServerOwnedJITAllocationScope scope;
        module_identifier_to_memory_manager.erase(module_it);
    }
    compiled_code_size.fetch_sub(module.size, std::memory_order_relaxed);
}

void CHJIT::registerExternalSymbol(const std::string & symbol_name, void * address)
{
    std::lock_guard lock(jit_lock);
    ServerOwnedJITAllocationScope scope;
    symbol_resolver->registerSymbol(symbol_name, address);
}

std::string CHJIT::getMangledName(const std::string & name_to_mangle) const
{
    std::string mangled_name;
    llvm::raw_string_ostream mangled_name_stream(mangled_name);
    llvm::Mangler::getNameWithPrefix(mangled_name_stream, name_to_mangle, layout);
    mangled_name_stream.flush();

    return mangled_name;
}

void CHJIT::runOptimizationPassesOnModule(llvm::Module & module, llvm::TargetMachine & machine, bool slp_vectorization)
{
    llvm::LoopAnalysisManager lam;
    llvm::FunctionAnalysisManager fam;
    llvm::CGSCCAnalysisManager cgam;
    llvm::ModuleAnalysisManager mam;

    llvm::PipelineTuningOptions pto;
    pto.SLPVectorization = slp_vectorization;

    /// Pass the actual TargetMachine so that all optimization passes
    /// (including target-specific ones) have proper target information.
    llvm::PassBuilder pb(&machine, pto);

    pb.registerModuleAnalyses(mam);
    pb.registerCGSCCAnalyses(cgam);
    pb.registerFunctionAnalyses(fam);
    pb.registerLoopAnalyses(lam);
    pb.crossRegisterProxies(lam, fam, cgam, mam);

    llvm::ModulePassManager mpm = pb.buildPerModuleDefaultPipeline(llvm::OptimizationLevel::O3);
    mpm.run(module, mam);
}

/// Not in the header: `llvm/IR/Constants.h` clashes with the `CR1` macro of `termios.h` on ppc64le.
void setJITFunctionTag(llvm::Function & function, UInt32 tag)
{
    function.setPrefixData(llvm::ConstantInt::get(llvm::Type::getInt32Ty(function.getContext()), tag));
}

void initializeLLVMTargets()
{
    static std::once_flag llvm_targets_initialized;
    std::call_once(llvm_targets_initialized, []()
    {
        llvm::InitializeNativeTarget();
        llvm::InitializeNativeTargetAsmPrinter();
        llvm::sys::DynamicLibrary::LoadLibraryPermanently(nullptr);
#if USE_GPU
        LLVMInitializeNVPTXTargetInfo();
        LLVMInitializeNVPTXTarget();
        LLVMInitializeNVPTXTargetMC();
        LLVMInitializeNVPTXAsmPrinter();
#endif
    });
}

std::unique_ptr<llvm::TargetMachine> CHJIT::createTargetMachine()
{
    JITAllocationScope scope;

    initializeLLVMTargets();

    std::string error;
    auto cpu = llvm::sys::getHostCPUName();
    auto triple = llvm::Triple(llvm::sys::getProcessTriple());
    const auto * target = llvm::TargetRegistry::lookupTarget(triple, error);
    if (!target)
        throw Exception(ErrorCodes::CANNOT_COMPILE_CODE, "Cannot find target triple {} error: {}", triple.str(), error);

    llvm::SubtargetFeatures features;
    for (const auto & f : llvm::sys::getHostCPUFeatures())
        features.AddFeature(f.first(), f.second);

    llvm::TargetOptions options;

    bool jit = true;
    auto * target_machine = target->createTargetMachine(triple,
        cpu,
        features.getString(),
        options,
        std::nullopt,
        std::nullopt,
        llvm::CodeGenOptLevel::Aggressive,
        jit);

    if (!target_machine)
        throw Exception(ErrorCodes::CANNOT_COMPILE_CODE, "Cannot create target machine");

    std::unique_ptr<llvm::TargetMachine> machine(target_machine);
    /// In this scope rather than in the first compilation.
    createSubtarget(*machine);
    return machine;
}

CHJIT::ServerOwnedTargetMachinePtr CHJIT::createServerOwnedTargetMachine()
{
    ServerOwnedMemoryScope scope;
    return ServerOwnedTargetMachinePtr(createTargetMachine().release());
}

void CHJIT::ServerOwnedTargetMachineDeleter::operator()(llvm::TargetMachine * machine) const noexcept
{
    ServerOwnedMemoryScope scope;
    delete machine;
}

}

#endif
