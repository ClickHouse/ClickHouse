#pragma once

#include "config.h"

#if USE_EMBEDDED_COMPILER

#include <unordered_map>
#include <atomic>
#include <memory>
#include <mutex>

#include <base/defines.h>
#include <Interpreters/JIT/callJITFunction.h>

#include <llvm/IR/LLVMContext.h>
#include <llvm/IR/Module.h>
#include <llvm/Target/TargetMachine.h>

namespace DB
{

class JITModuleMemoryManager;
class JITSymbolResolver;

/** Custom JIT implementation.
  * Main use cases:
  * 1. Compiled functions in module.
  * 2. Release memory for compiled functions.
  *
  * In LLVM library there are 2 main JIT stacks MCJIT and ORCv2.
  *
  * Main reasons for custom implementation vs MCJIT.
  * MCJIT keeps llvm::Module and compiled object code before linking process after module was compiled.
  * llvm::Module can be removed, but compiled object code cannot be removed. Memory for compiled code
  * will be release only during MCJIT instance destruction. It is too expensive to create MCJIT
  * instance for each compiled module.
  * Also important reason is that if some error occurred during compilation steps, MCJIT can just terminate
  * our program.
  *
  * Main reasons for custom implementation vs ORCv2.
  * ORC is on request compiler, we do not need support for asynchronous compilation.
  * It was possible to remove compiled code with ORCv1 but it was deprecated.
  * In ORCv2 this probably can be done only with custom layer and materialization unit.
  * But it is inconvenient, discard is only called for materialization units by JITDylib that are not yet materialized.
  *
  * CHJIT interface is thread safe, that means all functions can be called from multiple threads and state of CHJIT instance
  * will not be broken.
  * Compilations run in parallel: each one optimizes and generates code with a `TargetMachine` of its own, and only
  * linking and the bookkeeping of compiled modules are serialized. The server setting `max_concurrent_jit_compilations`
  * limits how many run at once, in all instances together, see `JITCompilationSlots`.
  * It is client responsibility to be sure and do not use compiled code after it was released.
  *
  * An instance is shared by all queries, and what it keeps (compiled code, symbols, a machine) is the server's, see
  * `Common/ServerOwnedMemory.h`: create it with `makeServerOwned`. A compilation's own memory (its context, module and
  * passes) is freed before `compileModule` returns, so it stays the query's.
  */
class CHJIT
{
public:
    CHJIT();

    ~CHJIT();

    struct CompiledModule
    {
        /// Size of compiled module code in bytes
        size_t size{};

        /// Module identifier. Should not be changed by client
        uint64_t identifier{};

        /// Vector of compiled functions. Should not be changed by client.
        /// It is client responsibility to cast result function to right signature.
        /// After call to deleteCompiledModule compiled functions from module become invalid.
        std::unordered_map<std::string, void *> function_name_to_symbol;

    };

    /** Compile module. In compile function client responsibility is to fill module with necessary
      * IR code, then it will be compiled by CHJIT instance.
      * Return compiled module.
      * The SLP vectorizer takes time superlinear in the size of a basic block: code that has its vectors already can skip it.
      */
    CompiledModule compileModule(std::function<void (llvm::Module &)> compile_function, bool slp_vectorization = true);

    /** Delete compiled module. Pointers to functions from module become invalid after this call.
      * It is client responsibility to be sure that there are no pointers to compiled module code.
      */
    void deleteCompiledModule(const CompiledModule & module_info);

    /** Register external symbol for CHJIT instance to use, during linking.
      * It can be function, or global constant.
      * It is client responsibility to be sure that address of symbol is valid during CHJIT instance lifetime.
      */
    void registerExternalSymbol(const std::string & symbol_name, void * address);

    /** Total compiled code size for module that are currently valid.
      */
    size_t getCompiledCodeSize() const { return compiled_code_size.load(std::memory_order_relaxed); }

private:

    /// Builds the module with `compile_function`, then compiles and links it with `machine`.
    CompiledModule compileModuleWithMachine(
        const std::function<void (llvm::Module &)> & compile_function, llvm::TargetMachine & machine, bool slp_vectorization);

    std::unique_ptr<llvm::Module> createModuleForCompilation(llvm::LLVMContext & context, const llvm::TargetMachine & machine, uint64_t module_key) const;

    CompiledModule compileModule(std::unique_ptr<llvm::Module> module, llvm::TargetMachine & machine, uint64_t module_key, bool slp_vectorization);

    std::string getMangledName(const std::string & name_to_mangle) const;

    static void runOptimizationPassesOnModule(llvm::Module & module, llvm::TargetMachine & machine, bool slp_vectorization);

    /// A machine with the subtarget that the compiled code uses, in the JIT arena.
    static std::unique_ptr<llvm::TargetMachine> createTargetMachine();

    /// Frees a machine of the server in a `ServerOwnedMemoryScope`, on whichever thread drops it.
    struct ServerOwnedTargetMachineDeleter
    {
        void operator()(llvm::TargetMachine * machine) const noexcept;
    };
    using ServerOwnedTargetMachinePtr = std::unique_ptr<llvm::TargetMachine, ServerOwnedTargetMachineDeleter>;

    /// `createTargetMachine` in a `ServerOwnedMemoryScope`.
    static ServerOwnedTargetMachinePtr createServerOwnedTargetMachine();

    llvm::DataLayout layout;

    /// Held for linking and for the map of compiled modules, never for the optimization and code generation of a module.
    mutable std::mutex jit_lock;
    std::unique_ptr<JITSymbolResolver> symbol_resolver TSA_PT_GUARDED_BY(jit_lock);
    std::unordered_map<uint64_t, std::unique_ptr<JITModuleMemoryManager>> module_identifier_to_memory_manager TSA_GUARDED_BY(jit_lock);

    /// A `TargetMachine` must not be used by two compilations at once: on the first use for a set of function attributes it
    /// creates a subtarget and caches it in a map without a lock (see `X86TargetMachine::getSubtargetImpl`; ORC's
    /// `ConcurrentIRCompiler` creates a machine per compilation for this reason). A compilation uses the machine that the
    /// instance keeps if it gets this lock, which it only tries, or creates one of its own, so it never waits for another
    /// compilation.
    std::mutex kept_target_machine_lock;
    /// Null after a compilation on it threw, until the next compilation that gets the lock creates another.
    ServerOwnedTargetMachinePtr kept_target_machine TSA_GUARDED_BY(kept_target_machine_lock);

    std::atomic<uint64_t> next_module_key = 0;
    std::atomic<size_t> compiled_code_size = 0;

};

/// Drop the static CHJIT instances used for compiled expressions and compiled aggregate functions.
/// On the next compile request, fresh instances are constructed (paying the one-time
/// `TargetMachine`/`Subtarget` initialization cost again, ~few MiB).
///
/// Concurrency: each in-flight compile and each cache holder retains its own `shared_ptr<CHJIT>`,
/// so the actual instance survives a reset until every user has released its handle. The reset
/// only swaps the static slot — no in-flight compile is interrupted, no cache entry can
/// dangle, and the dropped instance's compiled code stays mapped until its last reference goes away.
/// The intended trigger is `SYSTEM DROP COMPILED EXPRESSION CACHE`, which clears the cache first
/// (so every holder's `~deleteCompiledModule` runs against its captured instance) and then resets,
/// at which point any in-flight compile that completes goes into a fresh instance.
void resetExpressionJITInstance();
void resetAggregatorJITInstance();
void resetSortDescriptionJITInstance();

/// Registers the targets of LLVM that the server compiles for, the host's and, with the GPU engine, NVPTX, once: the
/// registry of LLVM is not synchronized, so a target is registered by no other means, and is looked up after this.
void initializeLLVMTargets();

void setJITFunctionTag(llvm::Function & function, UInt32 tag);

/// Lets `callJITFunction` call `function` through a pointer of type `F`.
template <typename F>
void setJITFunctionType(llvm::Function & function)
{
    setJITFunctionTag(function, jitFunctionTag<F>());
}

}

#else

namespace DB
{

inline void resetExpressionJITInstance() {}
inline void resetAggregatorJITInstance() {}
inline void resetSortDescriptionJITInstance() {}

}

#endif
