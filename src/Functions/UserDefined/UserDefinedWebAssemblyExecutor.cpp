#include <Functions/UserDefined/UserDefinedWebAssemblyExecutor.h>

#include <Functions/UserDefined/UserDefinedWebAssembly.h>

#include <Columns/IColumn.h>
#include <Core/Settings.h>
#include <IO/NullWriteBuffer.h>
#include <Interpreters/Context.h>
#include <Processors/Formats/IOutputFormat.h>
#include <Common/PoolBase.h>
#include <Common/logger_useful.h>
#include <base/scope_guard.h>
#include <base/arithmeticOverflow.h>


namespace DB
{

namespace Setting
{
extern const SettingsUInt64 webassembly_udf_max_fuel;
extern const SettingsUInt64 webassembly_udf_max_memory;
extern const SettingsUInt64 webassembly_udf_max_input_block_size;
extern const SettingsUInt64 webassembly_udf_max_instances;
extern const SettingsFloat webassembly_udf_input_split_memory_ratio;
}

namespace ErrorCodes
{
extern const int BAD_ARGUMENTS;
extern const int WASM_ERROR;
}

class WasmCompartmentPool final : private PoolBase<WebAssembly::WasmCompartment>
{
public:
    using Base = PoolBase<WebAssembly::WasmCompartment>;
    using Object = Base::Object;
    using ObjectPtr = Base::ObjectPtr;

    explicit WasmCompartmentPool(
        unsigned limit,
        std::shared_ptr<WebAssembly::WasmModule> wasm_module_,
        WebAssembly::WasmModule::Config module_cfg_)
        : Base(limit, getLogger("WasmCompartmentPool"), /* pool_outlives_query_ = */ false)
        , wasm_module(std::move(wasm_module_))
        , module_cfg(std::move(module_cfg_))
    {
        LOG_DEBUG(log, "WasmCompartmentPool created with limit: {}", limit);
    }

    /// A stop request on `stop_token` interrupts the instantiation of a new compartment.
    Entry acquire(const StopToken & stop_token)
    {
        /// `allocObject` runs inside `get`, on this thread.
        instantiation_stop_token = &stop_token;
        SCOPE_EXIT({ instantiation_stop_token = nullptr; });
        return get(-1);
    }

protected:
    ObjectPtr allocObject() override
    {
        LOG_DEBUG(log, "Allocating new WasmCompartment");
        return wasm_module->instantiate(module_cfg, instantiation_stop_token ? *instantiation_stop_token : StopToken());
    }

private:
    std::shared_ptr<WebAssembly::WasmModule> wasm_module;
    WebAssembly::WasmModule::Config module_cfg;

    static thread_local const StopToken * instantiation_stop_token;
};

thread_local const StopToken * WasmCompartmentPool::instantiation_stop_token = nullptr;


static WebAssembly::WasmModule::Config getWasmModuleConfig(const Settings & settings, WebAssembly::FuelMode fuel_mode)
{
    WebAssembly::WasmModule::Config cfg(fuel_mode);

    UInt64 max_fuel = settings[Setting::webassembly_udf_max_fuel];
    if (common::mulOverflow(max_fuel, 1024, cfg.fuel_limit))
        cfg.fuel_limit = std::numeric_limits<UInt64>::max();

    cfg.memory_limit = settings[Setting::webassembly_udf_max_memory];

    return cfg;
}

UserDefinedWebAssemblyExecutor::UserDefinedWebAssemblyExecutor(
    std::shared_ptr<WebAssembly::WasmModule> wasm_module, WebAssembly::FuelMode fuel_mode, const Settings & settings)
    : max_input_block_size(settings[Setting::webassembly_udf_max_input_block_size])
    , input_split_memory_ratio(static_cast<Float64>(settings[Setting::webassembly_udf_input_split_memory_ratio].value))
    , compartment_pool(std::make_unique<WasmCompartmentPool>(
          static_cast<UInt32>(settings[Setting::webassembly_udf_max_instances]),
          std::move(wasm_module),
          getWasmModuleConfig(settings, fuel_mode)))
{
    const size_t configured_memory_limit = settings[Setting::webassembly_udf_max_memory];
    if (configured_memory_limit != 0)
        module_memory_limit = configured_memory_limit;
}

UserDefinedWebAssemblyExecutor::~UserDefinedWebAssemblyExecutor() = default;

/// The size one call's serialized input is grown up to, empty when the input is not split by
/// its size. A batch is never taken below a single row: splitting only decides how many rows
/// share a call, so a row too large for the guest's memory fails inside its allocator, and no
/// budget can rescue it.
std::optional<size_t> UserDefinedWebAssemblyExecutor::getInputBudget(
    const UserDefinedWebAssemblyFunction & function, WebAssembly::WasmCompartment * compartment) const
{
    /// Read before the range is checked, because a value out of range is only rejected where
    /// a batch size is actually decided, but a zero has to be honoured everywhere.
    const Float64 memory_ratio = input_split_memory_ratio;

    /// A zero budget is the opt-out: with no part of the memory set aside for a call's input
    /// there is nothing to size a batch against, so a zero `webassembly_udf_max_input_block_size`
    /// keeps its original meaning of one call per pipeline block.
    if (memory_ratio == 0.0)
        return {};

    /// An ABI that ships no serialized input block into guest memory has no size for the
    /// memory to bound and nothing to measure - neither one passing its arguments as
    /// WebAssembly values, whose compartment may well hold nothing at all because a module
    /// declaring `memory 0 0` stays callable this way, nor `ASSEMBLYSCRIPT`, which builds one
    /// object per row and would otherwise be bounded by a `serialization_format` it ignores.
    if (!function.serializesInputBlockToGuestMemory())
        return {};

    /// An explicit block size caps the rows per call instead of splitting by size.
    if (max_input_block_size > 0)
        return {};

    /// The ratio only sizes a batch past this point, so an out-of-range value is only rejected
    /// past this point: a query that pins the rows per call never uses it and must not be
    /// failed by it.
    if (!(memory_ratio > 0.0 && memory_ratio <= 1.0))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Setting `webassembly_udf_input_split_memory_ratio` must be at least 0 and at most 1, got {}", memory_ratio);

    /// Budget a batch against a fraction of the memory the module starts with, leaving the
    /// rest for its own working set beside the input buffer. The declared initial size is
    /// what the basis must be: the current size moves with `memory.grow` and never shrinks,
    /// and compartments are pooled, so a basis taken from it would depend on which instance a
    /// worker picked up and on what earlier blocks made it grow. Identical blocks would then
    /// reach the guest in different batches, which it observes through the row count.
    ///
    /// The ceiling is no basis either, even though it is stable: a guest allocator usually
    /// serves the input out of a heap far smaller than the maximum the memory may reach, so
    /// budgeting against the ceiling proposes batches the guest cannot allocate.
    ///
    /// A module declared as `memory 0 N` starts with no pages, so the initial size alone
    /// would be zero and would disable splitting; such a memory falls back to the ceiling,
    /// which the guest can still grow into and which is equally the same for every instance.
    const std::optional<size_t> initial_memory = compartment->getInitialLinearMemorySize();
    const std::optional<size_t> budget_basis = initial_memory.value_or(0) > 0 ? initial_memory : compartment->getMaxLinearMemorySize();
    if (!budget_basis)
        return {};
    return static_cast<size_t>(static_cast<Float64>(*budget_basis) * memory_ratio);
}

/// The exact number of bytes one call carrying `[start_idx, start_idx + length)` puts on
/// the wire.
///
/// The batch is measured whole rather than assembled out of per-row measurements. A row has
/// no cost of its own under a block-scoped wire: `BuffersWriter` runs `NativeWriter::writeData`
/// once per block, which emits a fresh `LowCardinality` dictionary and the `Dynamic` /
/// `Variant` structure prefixes for whatever rows the block holds. Summing one-row probes
/// charges every row a whole dictionary and a whole set of prefixes, which over-prices such a
/// batch by more than an order of magnitude, and no fixed per-write subtraction can remove
/// state whose size depends on which rows the batch carries.
///
/// What comes back here is the stream the guest is really handed - framing, wrapping and
/// shared state included - so the budget below is compared against the actual size rather
/// than against a bound on it.
size_t UserDefinedWebAssemblyExecutor::measureBatchBytes(
    const UserDefinedWebAssemblyFunction & function, const ContextPtr & context, const BuildBlock & build_block, size_t start_idx, size_t length)
{
    auto block = build_block(start_idx, length);
    NullWriteBuffer measure_buf;
    const String serialization_format = function.getSettings().getValue("serialization_format").safeGet<String>();
    auto measure_out = context->getOutputFormat(serialization_format, measure_buf, block.cloneEmpty());
    measure_out->write(block);
    measure_out->finalize();
    return measure_buf.count();
}

/// How many rows the next call should carry, out of `remaining`. `measure` returns the serialized size of a candidate.
///
/// The cost of a batch is monotone in its row count - adding a row can only grow the payload,
/// and can only grow a per-batch dictionary - so "the rows that fit the budget" is a prefix and
/// can be bracketed. Each probe measures a candidate exactly, keeps the largest candidate known
/// to fit and the smallest known to overflow, and picks the next candidate inside that bracket,
/// so the bracket shrinks on every step and the walk ends on the real boundary rather than on
/// the first prefix that looked full enough.
///
/// The next candidate follows the marginal cost of a row, taken as the slope between the last
/// two measurements, not the average bytes per row of the candidate. The average carries the
/// batch-wide part of the payload - framing, a `LowCardinality` dictionary, `Dynamic` and
/// `Variant` structure prefixes, and any single wide row already in the prefix - which is paid
/// once and does not grow with the rows added next. Dividing by it prices every further row at
/// the cost of the whole prefix, so a block whose first row is far wider than the rest would be
/// handed to the guest one row per call while hundreds of its rows still fit.
///
/// Every candidate is bounded by rows already measured: the walk starts at one row and grows by
/// a bounded factor per probe. Nothing is carried over from a previous batch or block, because a
/// row count only means something for rows of a known width - a count fitted by narrow rows
/// would have the next batch materialize that many wide rows before any measurement justified
/// it, recreating the oversized call the split exists to avoid.
size_t UserDefinedWebAssemblyExecutor::chooseBatchRows(const std::function<size_t(size_t)> & measure, size_t remaining, size_t budget)
{
    static constexpr size_t max_probes = 24;
    /// A probe may only ask for this many times the rows the previous probe measured. The
    /// extrapolated count is read off a prefix, and a prefix of narrow rows says nothing about
    /// wider rows later in the block, so growth is paid for by rows already materialized.
    /// Reaching any batch size still costs a logarithmic number of probes.
    static constexpr size_t max_growth_per_probe = 4;

    /// Probe upwards from a single row, rather than downwards from the whole block. A probe
    /// serializes the candidate, and a `ColumnConst` argument is materialized to do it, so a
    /// first probe of the whole block would expand exactly the input the splitting exists to
    /// rescue.
    size_t candidate = 1;
    size_t largest_fitting = 0;
    size_t smallest_overflowing = remaining + 1;

    /// The previous measurement, so the next candidate can be read off a slope. There is no
    /// previous measurement while `previous_rows` is zero.
    size_t previous_rows = 0;
    size_t previous_bytes = 0;

    for (size_t probe = 0; probe < max_probes; ++probe)
    {
        const size_t measured = measure(candidate);
        if (measured <= budget)
        {
            largest_fitting = candidate;
            if (candidate == remaining)
                break;
        }
        else
        {
            smallest_overflowing = candidate;
            /// A single row past the budget is still passed on its own: the split stops at one
            /// row per call, and whether the guest can hold that row is for its allocator to say.
            if (candidate == 1)
                break;
        }

        /// The boundary is known exactly once the bracket has nothing left between its ends.
        if (largest_fitting + 1 >= smallest_overflowing)
            break;

        /// An empty payload gives no slope to follow, so nothing bounds the batch but the block.
        if (measured == 0)
        {
            candidate = remaining;
            continue;
        }

        /// The marginal bytes a row adds. With one measurement in hand the average is all there
        /// is; it over-states the marginal cost, so the step it proposes is an undershoot, and
        /// the clamp below still moves the walk on by a row, which buys the second measurement
        /// the slope needs.
        Float64 bytes_per_row = static_cast<Float64>(measured) / static_cast<Float64>(candidate);
        if (previous_rows != 0 && candidate != previous_rows)
        {
            const Float64 slope = (static_cast<Float64>(measured) - static_cast<Float64>(previous_bytes))
                / (static_cast<Float64>(candidate) - static_cast<Float64>(previous_rows));
            if (slope > 0.0)
                bytes_per_row = slope;
        }
        previous_rows = candidate;
        previous_bytes = measured;

        const Float64 target = static_cast<Float64>(candidate)
            + (static_cast<Float64>(budget) - static_cast<Float64>(measured)) / bytes_per_row;

        size_t next = 1;
        if (target >= static_cast<Float64>(remaining))
            next = remaining;
        else if (target > 1.0)
            next = static_cast<size_t>(target);

        if (next > candidate)
            next = std::min(next, candidate * max_growth_per_probe);
        /// The bracket both keeps the candidate meaningful and guarantees progress: a candidate
        /// that fits raises the lower end past itself, one that overflows lowers the upper end
        /// below itself, and the check above leaves at least one row between the ends.
        next = std::clamp(next, largest_fitting + 1, smallest_overflowing - 1);

        /// A slope is only as good as the rows it was measured across. Two measurements that
        /// straddle one very wide row describe that row rather than the rows around it, and the
        /// step they propose lands next to the end of the bracket the walk came from, so the
        /// bracket shrinks by a row per probe and the batch stops far short of what the budget
        /// allows. Once both ends of the bracket are known, a proposal that falls in an outer
        /// quarter is replaced by the midpoint, which halves the bracket however wrong the
        /// slope was. A wire whose cost is close to affine is unaffected: its proposals land on
        /// the boundary itself, which is in the middle of the bracket by the time it is known.
        if (largest_fitting > 0 && smallest_overflowing <= remaining)
        {
            const size_t width = smallest_overflowing - largest_fitting;
            if (width > 3 && (next < largest_fitting + width / 4 || next > smallest_overflowing - width / 4))
                next = largest_fitting + width / 2;
        }

        candidate = next;
    }

    return std::max<size_t>(largest_fitting, 1);
}

void UserDefinedWebAssemblyExecutor::execute(
    const UserDefinedWebAssemblyFunction & function,
    const ContextPtr & context,
    size_t num_rows,
    const BuildBlock & build_block,
    const ConsumeResult & consume_result,
    const StopToken & stop_token) const
{
    /// Memory grows in whole pages and the limiter refuses a growth crossing the cap, so a
    /// `webassembly_udf_max_memory` below one page leaves the guest unable to hold anything.
    /// Checked here rather than at instantiation, which does not know the ABI and would also
    /// reject a function that never touches the memory.
    /// An empty block allocates nothing in the guest, so a memory it could never use does not
    /// make the call impossible.
    if (num_rows > 0 && module_memory_limit && *module_memory_limit < WebAssembly::WASM_PAGE_SIZE
        && function.requiresGuestLinearMemory())
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "WebAssembly memory limit is {} bytes, which is less than a single {} byte page",
            *module_memory_limit,
            WebAssembly::WASM_PAGE_SIZE);

    auto compartment_entry = compartment_pool->acquire(stop_token);
    auto * compartment = &(*compartment_entry);
    try
    {
        executeInCompartment(compartment, function, context, num_rows, build_block, consume_result, stop_token);
    }
    catch (...)
    {
        /// A trapped/faulted compartment may have leftovers, half-allocated buffers,
        /// or otherwise inconsistent guest state. Drop it so the pool recreates it.
        compartment_entry.expire();
        throw;
    }
}

void UserDefinedWebAssemblyExecutor::executeInCompartment(
    WebAssembly::WasmCompartment * compartment,
    const UserDefinedWebAssemblyFunction & function,
    const ContextPtr & context,
    size_t num_rows,
    const BuildBlock & build_block,
    const ConsumeResult & consume_result,
    const StopToken & stop_token) const
{
    /// A module whose linear memory is bounded at zero bytes can hold no input at all, whatever
    /// the batching is. This is reported before any measurement, because a function without
    /// arguments has no row to attribute the failure to and would otherwise fail inside the
    /// guest allocator.
    if (num_rows > 0 && function.requiresGuestLinearMemory() && compartment->getMaxLinearMemorySize() == 0)
        throw Exception(ErrorCodes::WASM_ERROR,
            "The maximum linear memory of the module is 0 bytes, so it cannot hold the input of the function");

    const std::optional<size_t> budget = getInputBudget(function, compartment);

    size_t batch_start = 0;
    auto flush_batch = [&](size_t end_idx)
    {
        if (end_idx <= batch_start)
            return;
        const size_t batch_size = end_idx - batch_start;
        auto block = build_block(batch_start, batch_size);
        /// A function without arguments has an empty block. An aggregate function puts the rows of a group into one row.
        const size_t block_rows = block.columns() == 0 ? batch_size : block.rows();
        consume_result(batch_start, batch_size, function.executeOnBlock(compartment, block, context, block_rows, stop_token));
        batch_start = end_idx;
    };

    /// A function without arguments is handed no input buffer, so no size bounds its calls.
    if (budget && !function.getArguments().empty())
    {
        /// Take the rows a call can hold, measure the call, and start the next one where
        /// it ended. A stride derived from an average row size cannot bound a skewed block:
        /// one huge row among many tiny ones would still share a call with its neighbours.
        while (batch_start < num_rows)
        {
            auto measure = [&](size_t length) { return measureBatchBytes(function, context, build_block, batch_start, length); };
            flush_batch(batch_start + chooseBatchRows(measure, num_rows - batch_start, *budget));
        }
    }
    else if (max_input_block_size > 0)
    {
        for (size_t row = max_input_block_size; row < num_rows; row += max_input_block_size)
            flush_batch(row);
    }

    flush_batch(num_rows);
}

}
