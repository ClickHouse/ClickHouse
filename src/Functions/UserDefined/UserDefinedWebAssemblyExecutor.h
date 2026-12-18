#pragma once

#include <Columns/IColumn_fwd.h>
#include <Core/Block.h>
#include <Interpreters/Context_fwd.h>
#include <Interpreters/WebAssembly/WasmEngine.h>
#include <Common/StopToken.h>

#include <functional>
#include <memory>
#include <optional>

namespace DB
{

struct Settings;
class UserDefinedWebAssemblyFunction;
class WasmCompartmentPool;

/// Runs the guest functions of one function object.
/// It owns the instances of the module and divides the input of a function into guest calls.
/// It reads the limits from the query settings one time, when the function object is created.
class UserDefinedWebAssemblyExecutor
{
public:
    /// Returns the input block for the rows `[start, start + length)` of the caller.
    /// The block can have fewer rows than `length`: an aggregate function puts the rows of one group into one row.
    /// The executor also calls it to measure a range that it does not run. The last block before a `ConsumeResult` is the one that ran.
    using BuildBlock = std::function<Block(size_t start, size_t length)>;
    /// Gets the result of the guest call for the block of the rows `[start, start + length)`.
    using ConsumeResult = std::function<void(size_t start, size_t length, MutableColumnPtr result)>;

    UserDefinedWebAssemblyExecutor(std::shared_ptr<WebAssembly::WasmModule> wasm_module, WebAssembly::FuelMode fuel_mode, const Settings & settings);
    ~UserDefinedWebAssemblyExecutor();

    /// Calls `function` for `num_rows` rows, in one or more guest calls on one instance.
    /// The calls are in order, and `consume_result` gets the result of a call before the next `build_block`.
    /// A stop request on `stop_token` interrupts the guest.
    void execute(
        const UserDefinedWebAssemblyFunction & function,
        const ContextPtr & context,
        size_t num_rows,
        const BuildBlock & build_block,
        const ConsumeResult & consume_result,
        const StopToken & stop_token) const;

private:
    std::optional<size_t> getInputBudget(const UserDefinedWebAssemblyFunction & function, WebAssembly::WasmCompartment * compartment) const;

    static size_t measureBatchBytes(
        const UserDefinedWebAssemblyFunction & function, const ContextPtr & context, const BuildBlock & build_block, size_t start_idx, size_t length);

    static size_t chooseBatchRows(const std::function<size_t(size_t)> & measure, size_t remaining, size_t budget);

    void executeInCompartment(
        WebAssembly::WasmCompartment * compartment,
        const UserDefinedWebAssemblyFunction & function,
        const ContextPtr & context,
        size_t num_rows,
        const BuildBlock & build_block,
        const ConsumeResult & consume_result,
        const StopToken & stop_token) const;

    const size_t max_input_block_size;
    const Float64 input_split_memory_ratio;

    /// Configured `webassembly_udf_max_memory` in bytes, empty when the host caps nothing.
    std::optional<size_t> module_memory_limit;

    std::unique_ptr<WasmCompartmentPool> compartment_pool;
};

}
