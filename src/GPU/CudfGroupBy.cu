#include <GPU/CudfGroupBy.cuh>

#include <GPU/Cudf.cuh>
#include <GPU/TensorKernels.cuh>

#include <cudf/binaryop.hpp>
#include <cudf/column/column.hpp>
#include <cudf/column/column_factories.hpp>
#include <cudf/column/column_view.hpp>
#include <cudf/concatenate.hpp>
#include <cudf/copying.hpp>
#include <cudf/groupby.hpp>
#include <cudf/partitioning.hpp>
#include <cudf/stream_compaction.hpp>
#include <cudf/table/table.hpp>
#include <cudf/table/table_view.hpp>
#include <cudf/unary.hpp>

#include <rmm/device_buffer.hpp>
#include <rmm/device_uvector.hpp>
#include <rmm/exec_policy.hpp>

#include <thrust/sequence.h>
#include <thrust/tabulate.h>

#include <algorithm>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <unordered_map>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

/// A batch is aggregated into a table of partial results: the keys, then a column per partial. The partial tables are
/// split by a hash of the keys into parts, and the tables of a part are merged as they pile up. A merger takes one part
/// of every lane, and merges and finishes it: an `avg`, a `sum` and a `count` until then, is divided at the end, and so is
/// a variance, which is a sum of squares too.
///
/// The first batch chooses how the batches are aggregated:
///     SortedRuns  the batch is sorted by the keys, runs of equal keys are aggregated by a sort-based groupby
///     Streaming   few groups: into one `streaming_groupby`
///     HashTable   otherwise, a hash groupby per batch

namespace DB::GPU
{

namespace
{

constexpr double max_runs_per_row_for_sorted_runs = 0.5;
constexpr double min_groups_per_run_for_sorted_runs = 0.25;

constexpr size_t max_groups_to_stream = 1UL << 16;

/// `streaming_groupby` keeps its capacity plus a row index, and counts, in a `cudf::size_type`.
constexpr size_t max_streaming_rows = std::numeric_limits<cudf::size_type>::max();

/// Below this share, the rows a filter leaves out become null keys, which the groupbys exclude, rather than compacted.
constexpr double min_left_out_share_to_compact = 0.25;

/// With 4 GiB, TPC-H Q1 took 10 GiB of the device.
constexpr size_t min_bytes_to_merge = 256UL << 20;
constexpr size_t max_rows_to_merge = 1UL << 30;

static_assert(std::is_same_v<cudf::bitmask_type, uint32_t>);

__host__ cudf::column_view withNullMask(const cudf::column_view & column, DeviceBitmask kept, cudf::size_type null_count)
{
    std::vector<cudf::column_view> children(column.child_begin(), column.child_end());
    return cudf::column_view(column.type(), column.size(), column.head(), kept.words, null_count, column.offset(), children);
}

/// Widened offsets go into `offsets`, which must outlive the view.
__host__ DeviceColumnView viewOf(
    const cudf::table * table, size_t index, GPUElementType type, std::unique_ptr<cudf::column> & offsets, cuda::stream_ref stream)
{
    const bool fixed = columnKindOf(type) == GPUColumnKind::Fixed;
    if (!table)
        return fixed ? DeviceColumnView{DeviceFixedColumn{.element_type = type}} : DeviceColumnView{DeviceVariableColumn{}};

    const cudf::column_view column = table->view().column(static_cast<cudf::size_type>(index));
    if (fixed)
        return deviceViewByBits(column, type);
    DeviceVariableColumnOfCudf of_cudf = deviceViewOfVariable(column, stream);
    offsets = std::move(of_cudf.widened_offsets);
    return of_cudf.view;
}

__host__ void appendColumns(
    std::vector<cudf::column_view> & columns, const GPUSpan<DeviceColumnView> & batch, const std::vector<GPUElementType> & types, size_t rows)
{
    for (size_t i = 0; i < batch.size(); ++i)
    {
        if (batch[i].rows() != rows)
            throwGPUError(("a column of " + std::to_string(batch[i].rows()) + " rows in a batch of " + std::to_string(rows)).c_str());
        columns.push_back(columnViewOf(batch[i], types[i]));
    }
}

__host__ std::unique_ptr<cudf::groupby_aggregation> cudfAggregationOf(GPUAggregationKind aggregation)
{
    switch (aggregation)
    {
        case GPUAggregationKind::Sum: return cudf::make_sum_aggregation<cudf::groupby_aggregation>();
        case GPUAggregationKind::Min: return cudf::make_min_aggregation<cudf::groupby_aggregation>();
        case GPUAggregationKind::Max: return cudf::make_max_aggregation<cudf::groupby_aggregation>();
        case GPUAggregationKind::Count: return cudf::make_count_aggregation<cudf::groupby_aggregation>(cudf::null_policy::INCLUDE);
        case GPUAggregationKind::SumSquares: return cudf::make_sum_of_squares_aggregation<cudf::groupby_aggregation>();
        case GPUAggregationKind::Mean:
        case GPUAggregationKind::VarPop:
        case GPUAggregationKind::VarSamp:
        case GPUAggregationKind::StddevPop:
        case GPUAggregationKind::StddevSamp: break;
    }
    throwGPUError(("no partial aggregation " + std::to_string(static_cast<int>(aggregation))).c_str());
}

__host__ GPUAggregationKind mergingAggregationOf(GPUAggregationKind aggregation)
{
    switch (aggregation)
    {
        case GPUAggregationKind::Sum:
        case GPUAggregationKind::SumSquares:
        case GPUAggregationKind::Count: return GPUAggregationKind::Sum;
        case GPUAggregationKind::Min: return GPUAggregationKind::Min;
        case GPUAggregationKind::Max: return GPUAggregationKind::Max;
        case GPUAggregationKind::Mean:
        case GPUAggregationKind::VarPop:
        case GPUAggregationKind::VarSamp:
        case GPUAggregationKind::StddevPop:
        case GPUAggregationKind::StddevSamp: break;
    }
    throwGPUError(("no merge of partial aggregation " + std::to_string(static_cast<int>(aggregation))).c_str());
}

template <typename Result>
struct FinishVariance
{
    const double * sums;
    const double * sums_of_squares;
    const int64_t * counts;
    bool sample;
    bool deviation;

    __device__ Result operator()(cudf::size_type group) const
    {
        const double count = static_cast<double>(counts[group]);
        const double divisor = sample ? count - 1 : count;
        if (divisor <= 0)
            return cuda::std::numeric_limits<Result>::quiet_NaN();
        const double variance = (sums_of_squares[group] - sums[group] * sums[group] / count) / divisor;
        const double trimmed = variance < 0 ? 0 : variance;
        return static_cast<Result>(deviation ? sqrt(trimmed) : trimmed);
    }
};

__host__ std::unique_ptr<cudf::column> varianceOf(
    const GPUGroupByAggregate & aggregate,
    const cudf::column_view & sums,
    const cudf::column_view & sums_of_squares,
    const cudf::column_view & counts,
    cuda::stream_ref stream)
{
    if (sums.type().id() != cudf::type_id::FLOAT64 || sums_of_squares.type().id() != cudf::type_id::FLOAT64
        || counts.type().id() != cudf::type_id::INT64)
        throwGPUError("a variance of partial results other than sums of `Float64` and counts of `Int64`");

    const auto finish = [&]<typename Result>(cudf::type_id type)
    {
        auto result = cudf::make_numeric_column(cudf::data_type{type}, sums.size(), cudf::mask_state::UNALLOCATED, stream);
        Result * values = result->mutable_view().template data<Result>();
        thrust::tabulate(
            rmm::exec_policy_nosync(stream),
            values,
            values + sums.size(),
            FinishVariance<Result>{
                .sums = sums.data<double>(),
                .sums_of_squares = sums_of_squares.data<double>(),
                .counts = counts.data<int64_t>(),
                .sample = aggregate.aggregation == GPUAggregationKind::VarSamp || aggregate.aggregation == GPUAggregationKind::StddevSamp,
                .deviation = aggregate.aggregation == GPUAggregationKind::StddevPop || aggregate.aggregation == GPUAggregationKind::StddevSamp});
        return result;
    };
    switch (aggregate.result_type)
    {
        case GPUElementType::Float32:
            return finish.template operator()<float>(cudf::type_id::FLOAT32);
        case GPUElementType::Float64:
            return finish.template operator()<double>(cudf::type_id::FLOAT64);
        default:
            throwGPUError(("a variance of result type " + std::to_string(static_cast<int>(aggregate.result_type))).c_str());
    }
}

}

/// Not anonymous: the classes are members of `GroupBy`, which is not.
namespace cudf_group_by
{

/// The partials that cuDF computes for the aggregates, and the tables of partial results.
class Partials
{
public:
    __host__ Partials(GPUSpan<GPUGroupByAggregate> aggregates_, GPUSpan<GPUElementType> values_, size_t num_keys_, cuda::stream_ref stream_)
        : aggregates(aggregates_.begin(), aggregates_.end()), values(values_.begin(), values_.end()), num_keys(num_keys_), stream(stream_)
    {
        for (size_t i = 0; i < num_keys; ++i)
            key_indices.push_back(static_cast<cudf::size_type>(i));

        for (const auto & aggregate : aggregates)
        {
            if (aggregate.aggregation == GPUAggregationKind::Mean)
                sources.push_back({
                    .partial = add(GPUAggregationKind::Sum, summed(aggregate.column)),
                    .count = add(GPUAggregationKind::Count, GPUGroupByAggregate::no_column)});
            else if (aggregate.aggregation == GPUAggregationKind::Sum)
                sources.push_back({.partial = add(GPUAggregationKind::Sum, summed(aggregate.column))});
            else if (isVariance(aggregate.aggregation))
                sources.push_back({
                    .partial = add(GPUAggregationKind::Sum, asFloat64(aggregate.column)),
                    .count = add(GPUAggregationKind::Count, GPUGroupByAggregate::no_column),
                    .sum_squares = add(GPUAggregationKind::SumSquares, asFloat64(aggregate.column))});
            else
                sources.push_back({.partial = add(aggregate.aggregation, aggregate.column)});
        }
    }

    __host__ bool operator==(const Partials & other) const { return num_keys == other.num_keys && partials == other.partials; }

    __host__ const std::vector<cudf::size_type> & keyIndices() const { return key_indices; }

    /// Appends to the `columns` of a batch, the keys then the values, a `Float64` copy of each value that
    /// `asFloat64` widens, which the partials take in place of the value. The copies must live until the batch is aggregated.
    __host__ std::vector<std::unique_ptr<cudf::column>> appendWidened(std::vector<cudf::column_view> & columns) const
    {
        if (columns.size() != num_keys + values.size())
            throwGPUError(
                ("a batch of " + std::to_string(columns.size()) + " columns, expected " + std::to_string(num_keys + values.size()))
                    .c_str());

        std::vector<std::unique_ptr<cudf::column>> widened;
        widened.reserve(widened_values.size());
        for (const uint32_t value : widened_values)
        {
            widened.push_back(guarded("widening a value to a `Float64`", [&]
            {
                return cudf::cast(columns[num_keys + value], cudf::data_type{cudf::type_id::FLOAT64}, stream);
            }));
            columns.push_back(widened.back()->view());
        }
        return widened;
    }

    /// cuDF does not stream `min` or `max` of variable-width values.
    __host__ bool streamable() const
    {
        return std::none_of(partials.begin(), partials.end(), [&](const Partial & partial)
        {
            return (partial.aggregation == GPUAggregationKind::Min || partial.aggregation == GPUAggregationKind::Max)
                && columnKindOf(values[partial.column]) == GPUColumnKind::Variable;
        });
    }

    __host__ std::vector<cudf::groupby::streaming_aggregation_request> streamingRequests() const
    {
        std::vector<cudf::groupby::streaming_aggregation_request> requests;
        for (const auto & partial : partials)
            requests.push_back({.column_index = columnOf(partial), .aggregation = cudfAggregationOf(partial.aggregation)});
        return requests;
    }

    /// The columns of a batch, the keys then the values, into a table of partial results. Rows of null keys are excluded.
    __host__ std::unique_ptr<cudf::table> aggregate(const std::vector<cudf::column_view> & columns, cudf::sorted sorted) const
    {
        std::vector<cudf::groupby::aggregation_request> requests(partials.size());
        std::vector<std::unique_ptr<cudf::column>> squares;
        for (size_t i = 0; i < partials.size(); ++i)
        {
            requests[i].values = columns[static_cast<size_t>(columnOf(partials[i]))];
            GPUAggregationKind aggregation = partials[i].aggregation;
            /// The groupby of cuDF of sorted rows has no sum of squares.
            if (aggregation == GPUAggregationKind::SumSquares && sorted == cudf::sorted::YES)
            {
                const cudf::column_view & x = requests[i].values;
                squares.push_back(guarded("squaring the values of a sorted batch", [&]
                {
                    return cudf::binary_operation(x, x, cudf::binary_operator::MUL, cudf::data_type{cudf::type_id::FLOAT64}, stream);
                }));
                requests[i].values = squares.back()->view();
                aggregation = GPUAggregationKind::Sum;
            }
            requests[i].aggregations.push_back(cudfAggregationOf(aggregation));
        }

        const cudf::table_view keys(std::vector<cudf::column_view>(columns.begin(), columns.begin() + num_keys));
        cudf::groupby::groupby by_keys(keys, cudf::null_policy::EXCLUDE, sorted);
        auto [group_keys, results] = guarded("aggregating a batch", [&] { return by_keys.aggregate(requests, stream); });
        return tableOf(std::move(group_keys), std::move(results));
    }

    /// Tables of partial results into one, of a row per group.
    __host__ std::unique_ptr<cudf::table> merge(const std::vector<cudf::table_view> & tables) const
    {
        std::unique_ptr<cudf::table> concatenated;
        if (tables.size() > 1)
            concatenated = guarded("concatenating partial results", [&] { return cudf::concatenate(tables, stream); });
        const cudf::table_view all = concatenated ? concatenated->view() : tables.front();

        std::vector<cudf::groupby::aggregation_request> requests(partials.size());
        for (size_t i = 0; i < partials.size(); ++i)
        {
            const GPUAggregationKind kind = partials[i].aggregation;
            requests[i].values = all.column(static_cast<cudf::size_type>(num_keys + i));
            requests[i].aggregations.push_back(cudfAggregationOf(mergingAggregationOf(kind)));
        }

        cudf::groupby::groupby by_keys(all.select(key_indices), cudf::null_policy::EXCLUDE);
        auto [group_keys, results] = guarded("merging partial results", [&] { return by_keys.aggregate(requests, stream); });
        return tableOf(std::move(group_keys), std::move(results));
    }

    __host__ std::unique_ptr<cudf::table>
    tableOf(std::unique_ptr<cudf::table> group_keys, std::vector<cudf::groupby::aggregation_result> results) const
    {
        std::vector<std::unique_ptr<cudf::column>> columns = group_keys->release();
        for (size_t i = 0; i < partials.size(); ++i)
        {
            std::unique_ptr<cudf::column> & result = results[i].results.front();
            /// As wide as the sums of counts, so that the tables concatenate.
            if (partials[i].aggregation == GPUAggregationKind::Count && result->type().id() != cudf::type_id::INT64)
                result = guarded("widening a count", [&] { return cudf::cast(result->view(), cudf::data_type{cudf::type_id::INT64}, stream); });
            columns.push_back(std::move(result));
        }
        return std::make_unique<cudf::table>(std::move(columns));
    }

    /// A merged table of partial results into the keys, without the first `dropped_keys`, and the result of each aggregate.
    __host__ std::unique_ptr<cudf::table> finish(std::unique_ptr<cudf::table> merged, size_t dropped_keys) const
    {
        std::vector<std::unique_ptr<cudf::column>> columns = merged->release();
        const auto partial = [&](size_t index) -> std::unique_ptr<cudf::column> & { return columns[num_keys + index]; };

        /// The `avg`s and the variances first: the other aggregates take the partials, the last one of each without a copy.
        std::vector<std::unique_ptr<cudf::column>> results(aggregates.size());
        std::vector<size_t> last_taker(partials.size(), aggregates.size());
        for (size_t i = 0; i < aggregates.size(); ++i)
        {
            if (!sources[i].count)
            {
                last_taker[sources[i].partial] = i;
                continue;
            }
            /// cuDF sums unsigned integers into an `Int64`, ClickHouse into a `UInt64` of the same bits.
            cudf::column_view sums = partial(sources[i].partial)->view();
            if (isUnsigned(values[aggregates[i].column]) && sums.type().id() == cudf::type_id::INT64)
                sums = cudf::bit_cast(sums, cudf::data_type{cudf::type_id::UINT64});
            const cudf::column_view counts = partial(*sources[i].count)->view();
            if (sources[i].sum_squares)
            {
                results[i] = guarded("finishing a variance", [&]
                {
                    return varianceOf(aggregates[i], sums, partial(*sources[i].sum_squares)->view(), counts, stream);
                });
                continue;
            }
            results[i] = guarded("dividing the sums of an `avg` by its counts", [&]
            {
                return cudf::binary_operation(sums, counts, cudf::binary_operator::TRUE_DIV, cudf::data_type{cudf::type_id::FLOAT64}, stream);
            });
        }
        for (size_t i = 0; i < aggregates.size(); ++i)
        {
            if (sources[i].count)
                continue;
            std::unique_ptr<cudf::column> & taken = partial(sources[i].partial);
            results[i] = last_taker[sources[i].partial] == i ? std::move(taken) : std::make_unique<cudf::column>(taken->view(), stream);
        }

        std::vector<std::unique_ptr<cudf::column>> groups;
        for (size_t i = dropped_keys; i < num_keys; ++i)
            groups.push_back(std::move(columns[i]));
        for (auto & result : results)
            groups.push_back(std::move(result));
        return std::make_unique<cudf::table>(std::move(groups));
    }

private:
    struct Partial
    {
        GPUAggregationKind aggregation;
        uint32_t column;

        bool operator==(const Partial &) const = default;
    };

    /// Of an aggregate: its partial, or of an `avg`, its `sum` and its `count`, and of a variance, the sum of squares too.
    struct Sources
    {
        size_t partial;
        std::optional<size_t> count = std::nullopt;
        std::optional<size_t> sum_squares = std::nullopt;
    };

    /// The column that a `sum` of the value `column` takes: cuDF sums a `Float32` into a `Float32`, where ClickHouse sums it into
    /// a `Float64`, so of a `Float32`, its `Float64` copy.
    __host__ uint32_t summed(uint32_t column)
    {
        if (column >= values.size())
            throwGPUError(("a sum of value " + std::to_string(column) + " of " + std::to_string(values.size())).c_str());
        return values[column] == GPUElementType::Float32 ? asFloat64(column) : column;
    }

    /// The value `column` as `Float64`: itself, or its copy after the values, see `appendWidened`. A variance takes it of any
    /// number: cuDF sums the squares of integers into an `Int64`, which overflows.
    __host__ uint32_t asFloat64(uint32_t column)
    {
        if (column >= values.size())
            throwGPUError(("value " + std::to_string(column) + " of " + std::to_string(values.size()) + " as `Float64`").c_str());
        if (values[column] == GPUElementType::Float64)
            return column;
        const auto it = std::find(widened_values.begin(), widened_values.end(), column);
        const size_t position = it - widened_values.begin();
        if (it == widened_values.end())
            widened_values.push_back(column);
        return static_cast<uint32_t>(values.size() + position);
    }

    __host__ size_t add(GPUAggregationKind aggregation, uint32_t column)
    {
        const Partial partial{.aggregation = aggregation, .column = column};
        const auto it = std::find(partials.begin(), partials.end(), partial);
        if (it != partials.end())
            return static_cast<size_t>(it - partials.begin());
        partials.push_back(partial);
        return partials.size() - 1;
    }

    /// A `count` counts the first key, which has nulls only where a filter left rows out.
    __host__ cudf::size_type columnOf(const Partial & partial) const
    {
        return partial.column == GPUGroupByAggregate::no_column ? 0 : static_cast<cudf::size_type>(num_keys + partial.column);
    }

    const std::vector<GPUGroupByAggregate> aggregates;
    const std::vector<GPUElementType> values;
    const size_t num_keys;
    const cuda::stream_ref stream;
    std::vector<cudf::size_type> key_indices;
    std::vector<Partial> partials;
    std::vector<Sources> sources;
    /// The values of which a batch has `Float64` copies after its values, see `asFloat64`.
    std::vector<uint32_t> widened_values;
};

/// Tables of partial results, split into parts by a hash of the keys.
class PartitionedPartials
{
public:
    __host__ PartitionedPartials(const Partials & partials_, size_t num_parts, cuda::stream_ref stream_)
        : partials(partials_), parts(num_parts), stream(stream_)
    {
    }

    __host__ size_t size() const { return parts.size(); }

    __host__ void add(std::unique_ptr<cudf::table> table)
    {
        if (table->num_rows() == 0)
            return;
        if (parts.size() == 1)
        {
            addToPart(parts.front(), std::move(table));
            return;
        }

        auto [pieces, offsets] = guarded("splitting partial results into parts", [&]
        {
            return cudf::hash_partition(
                table->view(), partials.keyIndices(), static_cast<int>(parts.size()), cudf::hash_id::HASH_MURMUR3, cudf::DEFAULT_HASH_SEED, stream);
        });
        offsets.push_back(pieces->num_rows());
        for (size_t i = 0; i < parts.size(); ++i)
        {
            if (offsets[i] == offsets[i + 1])
                continue;
            const cudf::table_view piece = cudf::slice(pieces->view(), {offsets[i], offsets[i + 1]}).front();
            addToPart(parts[i], guarded("copying a part of partial results", [&] { return std::make_unique<cudf::table>(piece, stream); }));
        }
    }

    __host__ std::vector<std::unique_ptr<cudf::table>> copiesOf(size_t part, cuda::stream_ref to_stream) const
    {
        std::vector<std::unique_ptr<cudf::table>> copies;
        for (const auto & table : parts[part].tables)
            copies.push_back(guarded("copying a part of partial results", [&] { return std::make_unique<cudf::table>(table->view(), to_stream); }));
        return copies;
    }

    /// All the parts merged into one table, or nothing without rows.
    __host__ std::unique_ptr<cudf::table> mergeAll()
    {
        std::vector<cudf::table_view> views;
        for (const auto & part : parts)
            for (const auto & table : part.tables)
                views.push_back(table->view());
        if (views.empty())
            return nullptr;

        auto merged = partials.merge(views);
        /// Freed in the order of the stream, after the merge has read them.
        for (auto & part : parts)
            part = {};
        return merged;
    }

private:
    struct Part
    {
        std::vector<std::unique_ptr<cudf::table>> tables;
        size_t rows = 0;
        size_t bytes = 0;
        size_t merged_bytes = 0;
    };

    /// Merging at twice the size after the last merge keeps the memory within about twice that of the groups.
    __host__ void addToPart(Part & part, std::unique_ptr<cudf::table> table)
    {
        part.rows += static_cast<size_t>(table->num_rows());
        part.bytes += table->alloc_size();
        part.tables.push_back(std::move(table));

        const size_t min_bytes = min_bytes_to_merge / parts.size();
        if (part.tables.size() < 2 || (part.bytes <= std::max(min_bytes, 2 * part.merged_bytes) && part.rows < max_rows_to_merge))
            return;

        std::vector<cudf::table_view> views;
        for (const auto & t : part.tables)
            views.push_back(t->view());
        auto merged = partials.merge(views);
        part.tables.clear();
        part.rows = static_cast<size_t>(merged->num_rows());
        part.bytes = part.merged_bytes = merged->alloc_size();
        part.tables.push_back(std::move(merged));
    }

    const Partials & partials;
    std::vector<Part> parts;
    const cuda::stream_ref stream;
};

/// One `streaming_groupby`, which never grows: flushed into the parts before it could overflow, and made again.
class StreamingPartials
{
public:
    __host__ StreamingPartials(const Partials & partials_, PartitionedPartials & parts_, cuda::stream_ref stream_)
        : partials(partials_), parts(parts_), stream(stream_)
    {
    }

    __host__ void add(const cudf::table_view & batch)
    {
        const size_t rows = static_cast<size_t>(batch.num_rows());
        if (grouping && !fits(rows))
            flush();
        if (!grouping)
            start(rows);

        guarded("aggregating a batch into a `streaming_groupby`", [&] { grouping->aggregate(batch, stream); return 0; });
        max_groups += rows;
        rows_grouped += rows;
    }

    __host__ void flush()
    {
        if (!grouping)
            return;

        auto [group_keys, results] = guarded("flushing a `streaming_groupby`", [&] { return std::move(*grouping).finalize_and_release(stream); });
        grouping.reset();
        parts.add(partials.tableOf(std::move(group_keys), std::move(results)));
    }

private:
    __host__ void start(size_t rows)
    {
        capacity = rows + rows / 4 + max_groups_to_stream;
        if (capacity + rows > max_streaming_rows)
            throwGPUError(("a batch of " + std::to_string(rows) + " rows for a `streaming_groupby`").c_str());
        grouping.emplace(guarded("making a `streaming_groupby`", [&]
        {
            return cudf::groupby::streaming_groupby(
                partials.keyIndices(), partials.streamingRequests(), static_cast<cudf::size_type>(capacity), cudf::null_policy::EXCLUDE);
        }));
        max_groups = 0;
        rows_grouped = 0;
    }

    /// `max_groups` bounds the groups by the rows since the device was last asked for them, which waits for it.
    __host__ bool fits(size_t rows)
    {
        if (rows_grouped + rows > max_streaming_rows)
            return false;
        if (max_groups + rows > capacity)
            max_groups = static_cast<size_t>(grouping->distinct_keys());
        return max_groups + rows <= capacity;
    }

    const Partials & partials;
    PartitionedPartials & parts;
    const cuda::stream_ref stream;

    std::optional<cudf::groupby::streaming_groupby> grouping;
    size_t capacity = 0;
    size_t max_groups = 0;
    size_t rows_grouped = 0;
};

class GroupBy
{
public:
    __host__ GroupBy(
        GPUSpan<GPUElementType> keys_,
        const std::vector<GPUElementType> & values_,
        GPUSpan<GPUGroupByAggregate> aggregates_,
        size_t num_parts,
        cuda::stream_ref stream_)
        : keys(keys_.begin(), keys_.end())
        , values(values_)
        , aggregates(aggregates_.begin(), aggregates_.end())
        , stream(stream_)
        , keyless(keys_.empty())
        , keyless_key(0, stream_)
        , all_true(0, stream_)
        , partials(aggregates_, values, keys.size() + (keyless ? 1 : 0), stream_)
        , parts(partials, num_parts, stream_)
        , streaming(partials, parts, stream_)
        , widened_offsets(keys_.size() + aggregates_.size())
    {
    }

    __host__ cuda::stream_ref getStream() const { return stream; }

    __host__ void addBatch(GPUSpan<DeviceColumnView> batch_keys, GPUSpan<DeviceColumnView> batch_values, DeviceBitmask kept)
    {
        if (finalized)
            throwGPUError("a batch after the groups were finalized");

        if (batch_keys.size() != keys.size() || batch_values.size() != values.size())
            throwGPUError(
                ("a batch of " + std::to_string(batch_keys.size()) + " keys and " + std::to_string(batch_values.size()) + " values, expected "
                 + std::to_string(keys.size()) + " and " + std::to_string(values.size())).c_str());

        const size_t rows = batch_keys.empty() ? batch_values[0].rows() : batch_keys[0].rows();
        if (rows == 0)
            return;

        std::vector<cudf::column_view> columns;
        if (keyless)
            columns.push_back(keylessKey(rows));
        appendColumns(columns, batch_keys, keys, rows);
        appendColumns(columns, batch_values, values, rows);

        /// Must live until the batch is aggregated.
        std::unique_ptr<cudf::table> compacted;
        if (!kept.keepsAll() && !applyFilter(columns, kept, compacted))
            return;
        const std::vector<std::unique_ptr<cudf::column>> widened = partials.appendWidened(columns);

        if (strategy == Strategy::Undecided)
            chooseStrategy(columns);
        else
            aggregate(columns);
    }

    __host__ void absorbPart(const GroupBy & other, size_t part)
    {
        if (finalized || parts.size() != 1 || !(partials == other.partials))
            throwGPUError("a part of the groups of another `GROUP BY` absorbed into one that cannot take it");

        {
            std::lock_guard lock(other.flushing);
            other.streaming.flush();
        }

        /// The originals are freed in the order of `other`'s stream, which waits for the copies, on an exception too.
        stream.wait(other.stream);
        std::vector<std::unique_ptr<cudf::table>> copies;
        try
        {
            copies = other.parts.copiesOf(part, stream);
        }
        catch (...)
        {
            other.stream.wait(stream);
            throw;
        }
        other.stream.wait(stream);

        for (auto & copy : copies)
            parts.add(std::move(copy));
    }

    __host__ size_t finalize()
    {
        if (finalized)
            throwGPUError("the groups were finalized twice");
        streaming.flush();
        if (auto merged = parts.mergeAll())
            groups = partials.finish(std::move(merged), keyless ? 1 : 0);
        finalized = true;
        return numGroups();
    }

    __host__ DeviceColumnView key(size_t index) const
    {
        return viewOf(groups.get(), index, keys[index], widened_offsets[index], stream);
    }

    __host__ DeviceColumnView value(size_t index) const
    {
        const size_t column = keys.size() + index;
        return viewOf(groups.get(), column, aggregates[index].result_type, widened_offsets[column], stream);
    }

private:
    enum class Strategy
    {
        Undecided,
        SortedRuns,
        HashTable,
        Streaming,
    };

    __host__ size_t numGroups() const { return groups ? static_cast<size_t>(groups->num_rows()) : 0; }

    __host__ cudf::column_view keylessKey(size_t rows)
    {
        if (keyless_key.size() < rows)
        {
            keyless_key.resize(rows, stream);
            checkCuda(cudaMemsetAsync(keyless_key.data(), 0, rows, stream.get()), "Cannot fill the key of a `GROUP BY` without keys");
        }
        return cudf::column_view(cudf::data_type{cudf::type_id::INT8}, static_cast<cudf::size_type>(rows), keyless_key.data(), nullptr, 0);
    }

    /// Leaves out the rows that `kept` does not keep, by compacting the columns into `compacted` or by nulls in the first key.
    /// Sorted runs are always compacted, as cuDF sorts keys with nulls whatever it is told. Returns whether any row is kept.
    __host__ bool applyFilter(std::vector<cudf::column_view> & columns, DeviceBitmask kept, std::unique_ptr<cudf::table> & compacted)
    {
        const cudf::size_type rows = columns[0].size();
        const cudf::size_type left_out = leftOutOf(kept, static_cast<size_t>(rows), stream);
        if (left_out == rows)
            return false;
        if (left_out == 0)
            return true;

        const bool sorted_runs = strategy == Strategy::Undecided || strategy == Strategy::SortedRuns;
        if (sorted_runs || static_cast<double>(left_out) >= min_left_out_share_to_compact * static_cast<double>(rows))
            compactColumns(columns, kept, left_out, all_true, compacted, stream);
        else
            columns[0] = withNullMask(columns[0], kept, left_out);
        return true;
    }

    /// Aggregates the first batch as sorted runs, and chooses by their numbers of runs and groups.
    __host__ void chooseStrategy(const std::vector<cudf::column_view> & columns)
    {
        const auto rows = static_cast<double>(columns[0].size());
        const auto runs = partials.aggregate(columns, cudf::sorted::YES);
        const auto num_runs = static_cast<double>(runs->num_rows());
        auto groups_of_batch = partials.merge({runs->view()});
        const auto num_groups = static_cast<size_t>(groups_of_batch->num_rows());

        if (num_runs <= max_runs_per_row_for_sorted_runs * rows && static_cast<double>(num_groups) > min_groups_per_run_for_sorted_runs * num_runs)
            strategy = Strategy::SortedRuns;
        else if (num_groups <= max_groups_to_stream && partials.streamable())
            strategy = Strategy::Streaming;
        else
            strategy = Strategy::HashTable;
        parts.add(std::move(groups_of_batch));
    }

    __host__ void aggregate(const std::vector<cudf::column_view> & columns)
    {
        switch (strategy)
        {
            case Strategy::SortedRuns:
                parts.add(partials.aggregate(columns, cudf::sorted::YES));
                return;
            case Strategy::HashTable:
                parts.add(partials.aggregate(columns, cudf::sorted::NO));
                return;
            case Strategy::Streaming:
                streaming.add(cudf::table_view(columns));
                return;
            case Strategy::Undecided:
                break;
        }
        throwGPUError("a batch of a `GROUP BY` that did not choose how to aggregate it");
    }

    const std::vector<GPUElementType> keys;
    const std::vector<GPUElementType> values;
    const std::vector<GPUGroupByAggregate> aggregates;
    const cuda::stream_ref stream;
    const bool keyless;
    rmm::device_buffer keyless_key;
    rmm::device_buffer all_true;

    Partials partials;
    Strategy strategy = Strategy::Undecided;
    PartitionedPartials parts;
    mutable StreamingPartials streaming;
    /// Taken by the first merger, which flushes `streaming` into the parts.
    mutable std::mutex flushing;

    std::unique_ptr<cudf::table> groups;
    /// Of the columns of varying width of `groups`, see `viewOf`.
    mutable std::vector<std::unique_ptr<cudf::column>> widened_offsets;
    bool finalized = false;
};


}

/// The groups of each lane, made at its first batch, on its stream, and the merged groups of each bucket.
class CudfGroupBy::Impl
{
public:
    __host__ Impl(
        GPUSpan<GPUElementType> keys_,
        GPUSpan<GPUElementType> values_,
        GPUSpan<GPUGroupByAggregate> aggregates_,
        size_t num_lanes,
        size_t num_buckets_)
        : keys(keys_.begin(), keys_.end())
        , values(values_.begin(), values_.end())
        , aggregates(aggregates_.begin(), aggregates_.end())
        , num_buckets(num_buckets_)
        , lanes(num_lanes)
        , buckets(num_buckets_)
    {
    }

    /// Of one thread at a time for each lane, which has a `GroupBy` of its own: of no lock.
    __host__ void addBatch(
        size_t lane, GPUSpan<DeviceColumnView> batch_keys, GPUSpan<DeviceColumnView> batch_values, DeviceBitmask kept, cuda::stream_ref stream)
    {
        checkLane(lane, lanes.size());
        auto & groups = lanes[lane];
        if (!groups)
        {
            if (isDefaultStream(stream))
                throwGPUError("a `GROUP BY` through cuDF on the device's default stream, where cuco cannot copy its counts back");
            groups = std::make_unique<cudf_group_by::GroupBy>(keys, values, aggregates, num_buckets, stream);
        }
        else if (groups->getStream() != stream)
            throwGPUError(("lane " + std::to_string(lane) + " of a `GROUP BY` on another stream than its first batch").c_str());
        groups->addBatch(batch_keys, batch_values, kept);
    }

    /// Of several buckets at once, once every lane is finished: none takes batches any more.
    __host__ size_t finalizeBucket(size_t bucket, cuda::stream_ref stream)
    {
        if (bucket >= num_buckets)
            throwGPUError(("bucket " + std::to_string(bucket) + " of a `GROUP BY` of " + std::to_string(num_buckets)).c_str());
        auto merged = std::make_unique<cudf_group_by::GroupBy>(keys, values, aggregates, 1, stream);
        for (const auto & groups : lanes)
            if (groups)
                merged->absorbPart(*groups, bucket);
        const size_t num_groups = merged->finalize();
        buckets[bucket] = std::move(merged);
        return num_groups;
    }

    __host__ size_t numBuckets() const { return num_buckets; }

    __host__ DeviceColumnView key(size_t bucket, size_t index) const { return buckets.at(bucket)->key(index); }
    __host__ DeviceColumnView value(size_t bucket, size_t index) const { return buckets.at(bucket)->value(index); }

private:
    const std::vector<GPUElementType> keys;
    const std::vector<GPUElementType> values;
    const std::vector<GPUGroupByAggregate> aggregates;
    const size_t num_buckets;

    std::vector<std::unique_ptr<cudf_group_by::GroupBy>> lanes;
    /// Go first, each on the stream of its bucket.
    std::vector<std::unique_ptr<cudf_group_by::GroupBy>> buckets;
};

/// Finished groups on the device, which own their columns: of a batch of `CudfSortedGroupBy`, or the open groups of all of
/// them, merged.
class FinishedGroups final : public IFinishedGroups
{
public:
    __host__ FinishedGroups(
        std::unique_ptr<cudf::table> groups_, std::vector<GPUElementType> types_, size_t num_keys_, cuda::stream_ref stream_)
        : groups(std::move(groups_)), types(std::move(types_)), num_keys(num_keys_), stream(stream_), widened_offsets(types.size())
    {
    }

    __host__ size_t rows() const override { return groups ? static_cast<size_t>(groups->num_rows()) : 0; }

    __host__ DeviceColumnView key(size_t index) const override
    {
        return guarded("viewing a key of finished groups", [&] { return column(index); });
    }

    __host__ DeviceColumnView value(size_t index) const override
    {
        return guarded("viewing an aggregate of finished groups", [&] { return column(num_keys + index); });
    }

    __host__ DeviceColumnView column(size_t index) const
    {
        if (index >= types.size())
            throwGPUError(("column " + std::to_string(index) + " of " + std::to_string(types.size()) + " of groups").c_str());
        return viewOf(groups.get(), index, types[index], widened_offsets[index], stream);
    }

private:
    const std::unique_ptr<cudf::table> groups;
    /// The keys, then the results of the aggregates.
    const std::vector<GPUElementType> types;
    const size_t num_keys;
    const cuda::stream_ref stream;
    mutable std::vector<std::unique_ptr<cudf::column>> widened_offsets;
};

class CudfSortedGroupBy::Impl
{
public:
    __host__ Impl(
        GPUSpan<GPUElementType> keys_, GPUSpan<GPUElementType> values_, GPUSpan<GPUGroupByAggregate> aggregates_, size_t num_lanes)
        : keys(keys_.begin(), keys_.end())
        , values(values_.begin(), values_.end())
        , aggregates(aggregates_.begin(), aggregates_.end())
        , lanes(num_lanes)
    {
        for (const auto key : keys)
            if (columnKindOf(key) != GPUColumnKind::Fixed)
                throwGPUError("a `GROUP BY` of sorted batches of a key of varying width");
        group_types = keys;
        for (const auto & aggregate : aggregates)
            group_types.push_back(aggregate.result_type);
    }

    /// Of several threads at once, each of its own lane.
    __host__ void addBatch(
        size_t lane_index, GPUSpan<DeviceColumnView> batch_keys, GPUSpan<DeviceColumnView> batch_values, DeviceBitmask kept, cuda::stream_ref stream)
    {
        Lane & lane = laneAt(lane_index);
        if (lane.finished)
            throwGPUError("a sorted batch of a lane whose finished groups were not taken");
        if (lane.stream && *lane.stream != stream)
            throwGPUError("a sorted batch on another stream than the batches of its lane before");
        if (batch_keys.size() != keys.size() || batch_values.size() != values.size())
            throwGPUError(
                ("a batch of " + std::to_string(batch_keys.size()) + " keys and " + std::to_string(batch_values.size()) + " values, expected "
                 + std::to_string(keys.size()) + " and " + std::to_string(values.size())).c_str());
        if (isDefaultStream(stream))
            throwGPUError("a `GROUP BY` of sorted batches on the device's default stream");
        lane.stream = stream;

        const size_t rows = batch_keys[0].rows();
        if (rows == 0)
            return;
        std::vector<cudf::column_view> columns;
        appendColumns(columns, batch_keys, keys, rows);
        appendColumns(columns, batch_values, values, rows);

        /// Compacted, as cuDF takes the runs of sorted keys with nulls among them as their own: alive until the runs are.
        std::unique_ptr<cudf::table> compacted;
        rmm::device_buffer all_true(0, stream);
        if (!kept.keepsAll())
        {
            const cudf::size_type left_out = leftOutOf(kept, rows, stream);
            if (static_cast<size_t>(left_out) == rows)
                return;
            if (left_out != 0)
                compactColumns(columns, kept, left_out, all_true, compacted, stream);
        }

        const cudf_group_by::Partials partials(aggregates, values, keys.size(), stream);
        const std::vector<std::unique_ptr<cudf::column>> widened = partials.appendWidened(columns);
        std::unique_ptr<cudf::table> runs = partials.aggregate(columns, cudf::sorted::YES);
        const cudf::size_type num_runs = runs->num_rows();

        /// The first and the last run, which may go on in another batch, as partial results.
        std::vector<cudf::table_view> open_runs{cudf::slice(runs->view(), {0, 1}).front()};
        if (num_runs > 1)
            open_runs.push_back(cudf::slice(runs->view(), {num_runs - 1, num_runs}).front());
        lane.open_groups.push_back(
            guarded("copying the open groups of a sorted batch", [&] { return cudf::concatenate(open_runs, stream); }));

        if (num_runs <= 2)
            return;
        const cudf::table_view inner = cudf::slice(runs->view(), {1, num_runs - 1}).front();
        auto inner_runs = guarded("copying the inner groups of a sorted batch", [&] { return std::make_unique<cudf::table>(inner, stream); });
        runs.reset();
        lane.finished = std::make_unique<FinishedGroups>(partials.finish(std::move(inner_runs), 0), group_types, keys.size(), stream);
    }

    /// Of the thread of the lane.
    __host__ std::unique_ptr<FinishedGroups> takeFinishedGroups(size_t lane_index)
    {
        std::unique_ptr<FinishedGroups> finished = std::move(laneAt(lane_index).finished);
        if (finished && finished->rows() == 0)
            finished.reset();
        return finished;
    }

    /// Of the groups of `finalize`.
    __host__ DeviceColumnView column(size_t index) const
    {
        if (!final_groups)
            throwGPUError("the open groups of sorted batches viewed before they are merged");
        return final_groups->column(index);
    }

    __host__ size_t numKeys() const { return keys.size(); }

    /// Of one thread, once every lane is finished, which the caller orders after the batches of every lane: the open groups
    /// of the batches, merged and finished, on `stream`.
    __host__ size_t finalize(cuda::stream_ref stream)
    {
        if (finalized)
            throwGPUError("the groups of a `GROUP BY` of sorted batches were finalized twice");
        finalized = true;

        std::vector<cuda::stream_ref> streams;
        std::vector<cudf::table_view> views;
        for (const auto & lane : lanes)
        {
            if (lane.open_groups.empty())
                continue;
            if (std::find(streams.begin(), streams.end(), *lane.stream) == streams.end())
                streams.push_back(*lane.stream);
            for (const auto & open : lane.open_groups)
                views.push_back(open->view());
        }
        if (views.empty())
            return 0;

        for (const auto & of_lanes : streams)
            stream.wait(of_lanes);
        std::unique_ptr<cudf::table> merged;
        try
        {
            const cudf_group_by::Partials partials(aggregates, values, keys.size(), stream);
            merged = partials.finish(partials.merge(views), 0);
        }
        catch (...)
        {
            /// The open groups are freed in the order of the streams of their lanes, after what the merge queued.
            for (const auto & of_lanes : streams)
                of_lanes.wait(stream);
            throw;
        }
        for (const auto & of_lanes : streams)
            of_lanes.wait(stream);
        for (auto & lane : lanes)
            lane.open_groups.clear();
        final_groups = std::make_unique<FinishedGroups>(std::move(merged), group_types, keys.size(), stream);
        return final_groups->rows();
    }

private:
    /// Of the thread of the lane alone, until every lane is finished.
    struct Lane
    {
        /// The groups its last batch finished, until they are taken.
        std::unique_ptr<FinishedGroups> finished;
        /// Of each of its batches, the partial results of its first and its last group, which may go on in another batch:
        /// freed in the order of `stream`.
        std::vector<std::unique_ptr<cudf::table>> open_groups;
        /// The one stream of its batches.
        std::optional<cuda::stream_ref> stream;
    };

    __host__ Lane & laneAt(size_t index)
    {
        checkLane(index, lanes.size());
        return lanes[index];
    }

    const std::vector<GPUElementType> keys;
    const std::vector<GPUElementType> values;
    const std::vector<GPUGroupByAggregate> aggregates;
    std::vector<GPUElementType> group_types;

    std::vector<Lane> lanes;
    bool finalized = false;
    std::unique_ptr<FinishedGroups> final_groups;
};

class CudfRowFilter::Impl
{
    struct WideColumn
    {
        rmm::device_buffer values;
        size_t width;
    };

    __host__ static bool isWide(const DeviceColumnView & column) { return column.kind == GPUColumnKind::Fixed && column.fixed.width != 1; }

public:
    __host__ Impl(GPUSpan<GPUElementType> values_, cuda::stream_ref stream_)
        : values(values_.begin(), values_.end())
        , stream(stream_)
        , all_true(0, stream_)
        , widened_offsets(values.size())
        , wide(values.size())
    {
    }

    __host__ size_t filter(GPUSpan<DeviceColumnView> batch_values, DeviceBitmask mask)
    {
        if (batch_values.size() != values.size())
            throwGPUError(("a batch of " + std::to_string(batch_values.size()) + " columns to filter, expected " + std::to_string(values.size())).c_str());

        kept.reset();
        for (auto & column : wide)
            column.reset();
        whole.clear();
        for (const DeviceColumnView & column : batch_values)
            whole.push_back(column);
        const size_t rows = batch_values[0].rows();
        if (rows == 0)
            return 0;
        if (mask.keepsAll())
            return rows;
        const cudf::size_type left_out = leftOutOf(mask, rows, stream);
        if (left_out == 0)
            return rows;

        whole.clear();
        if (static_cast<size_t>(left_out) == rows)
            return 0;

        /// cuDF has no columns of more than one element in a row: it compacts the positions of the rows in their place, and
        /// their rows are copied by the positions it keeps.
        std::vector<cudf::column_view> columns;
        std::optional<rmm::device_uvector<cudf::size_type>> positions;
        for (size_t i = 0; i < values.size(); ++i)
        {
            const DeviceColumnView & column = batch_values[i];
            if (column.rows() != rows)
                throwGPUError(("a column of " + std::to_string(column.rows()) + " rows in a batch of " + std::to_string(rows)).c_str());
            if (!isWide(column))
            {
                columns.push_back(columnViewOf(column, values[i]));
                continue;
            }
            if (column.null_mask || column.fixed.element_type != values[i])
                throwGPUError("a column to filter of more than one element in a row arrived with a null mask or of another type");
            if (!positions)
            {
                positions.emplace(rows, stream);
                thrust::sequence(rmm::exec_policy_nosync(stream), positions->begin(), positions->end());
            }
            columns.emplace_back(cudf::data_type{cudf::type_id::INT32}, static_cast<cudf::size_type>(rows), positions->data(), nullptr, 0);
        }
        kept = keptRows(cudf::table_view(columns), mask, left_out, all_true, stream);

        const auto kept_rows = static_cast<size_t>(kept->num_rows());
        for (size_t i = 0; i < values.size(); ++i)
        {
            if (!isWide(batch_values[i]))
                continue;
            const size_t width = batch_values[i].fixed.width;
            wide[i].emplace(WideColumn{.values = rmm::device_buffer(kept_rows * width * sizeOf(values[i]), stream), .width = width});
            copyRowsAt(
                batch_values[i].fixed.data,
                values[i],
                width,
                kept->view().column(static_cast<cudf::size_type>(i)).head<int32_t>(),
                kept_rows,
                static_cast<char *>(wide[i]->values.data()),
                stream);
        }
        return kept_rows;
    }

    __host__ DeviceColumnView value(size_t index) const
    {
        if (index >= values.size())
            throwGPUError(("column " + std::to_string(index) + " of " + std::to_string(values.size()) + " filtered").c_str());
        if (!whole.empty())
            return whole[index];
        if (wide[index])
            return DeviceFixedColumn{
                .element_type = values[index],
                .data = static_cast<const char *>(wide[index]->values.data()),
                .rows = static_cast<size_t>(kept->num_rows()),
                .width = wide[index]->width};
        return viewOf(kept.get(), index, values[index], widened_offsets[index], stream);
    }

private:
    const std::vector<GPUElementType> values;
    const cuda::stream_ref stream;
    rmm::device_buffer all_true;
    /// The columns of the batch, where the filter keeps all of its rows; else the rows it keeps.
    std::vector<DeviceColumnView> whole;
    std::unique_ptr<cudf::table> kept;
    mutable std::vector<std::unique_ptr<cudf::column>> widened_offsets;
    /// Of the columns of more than one element in a row, the rows it keeps: `kept` has their positions in the batch.
    std::vector<std::optional<WideColumn>> wide;
};

namespace
{

/// That every aggregate is a `count` of no column, or another aggregate of one of the `num_values` values.
__host__ void checkAggregates(GPUSpan<GPUGroupByAggregate> aggregates, size_t num_values)
{
    for (const auto & aggregate : aggregates)
    {
        if ((aggregate.aggregation == GPUAggregationKind::Count) != (aggregate.column == GPUGroupByAggregate::no_column))
            throwGPUError("a `count` of a column, or another aggregate of none");
        if (aggregate.column != GPUGroupByAggregate::no_column && aggregate.column >= num_values)
            throwGPUError(("an aggregate of value " + std::to_string(aggregate.column) + " of " + std::to_string(num_values)).c_str());
    }
}

}

__host__ CudfGroupBy::CudfGroupBy(
    GPUSpan<GPUElementType> keys,
    GPUSpan<GPUElementType> values,
    GPUSpan<GPUGroupByAggregate> aggregates,
    size_t num_lanes,
    size_t num_buckets)
{
    if (values.empty() || aggregates.empty())
        throwGPUError("a `GROUP BY` without values or aggregates");
    if (num_buckets == 0 || num_buckets > static_cast<size_t>(std::numeric_limits<int>::max()))
        throwGPUError(("a `GROUP BY` split into " + std::to_string(num_buckets) + " buckets").c_str());

    checkAggregates(aggregates, values.size());
    impl = guarded(
        "making a `GROUP BY`", [&] { return std::make_unique<Impl>(keys, values, aggregates, num_lanes, num_buckets); });
}

__host__ CudfGroupBy::~CudfGroupBy() = default;

/// What cuDF, rmm and libstdc++ throw does not leave the island, see `guarded`.

__host__ void CudfGroupBy::addBatch(
    size_t lane, GPUSpan<DeviceColumnView> keys, GPUSpan<DeviceColumnView> values, DeviceBitmask kept, cuda::stream_ref stream)
{
    guarded("adding a batch to a `GROUP BY`", [&] { impl->addBatch(lane, keys, values, kept, stream); });
}

__host__ size_t CudfGroupBy::finalize()
{
    return impl->numBuckets();
}

__host__ size_t CudfGroupBy::finalizePart(size_t part, cuda::stream_ref stream)
{
    return guarded("merging a bucket of the groups of a `GROUP BY`", [&] { return impl->finalizeBucket(part, stream); });
}

__host__ DeviceColumnView CudfGroupBy::key(size_t part, size_t index) const
{
    return guarded("viewing a key of a `GROUP BY`", [&] { return impl->key(part, index); });
}

__host__ DeviceColumnView CudfGroupBy::value(size_t part, size_t index) const
{
    return guarded("viewing an aggregate of a `GROUP BY`", [&] { return impl->value(part, index); });
}

__host__ CudfSortedGroupBy::CudfSortedGroupBy(
    GPUSpan<GPUElementType> keys, GPUSpan<GPUElementType> values, GPUSpan<GPUGroupByAggregate> aggregates, size_t num_lanes)
{
    if (keys.empty() || values.empty() || aggregates.empty())
        throwGPUError("a `GROUP BY` of sorted batches without keys, values or aggregates");
    checkAggregates(aggregates, values.size());
    impl = guarded("making a `GROUP BY` of sorted batches", [&] { return std::make_unique<Impl>(keys, values, aggregates, num_lanes); });
}

__host__ CudfSortedGroupBy::~CudfSortedGroupBy() = default;

__host__ void CudfSortedGroupBy::addBatch(
    size_t lane, GPUSpan<DeviceColumnView> keys, GPUSpan<DeviceColumnView> values, DeviceBitmask kept, cuda::stream_ref stream)
{
    guarded("adding a sorted batch to a `GROUP BY`", [&] { impl->addBatch(lane, keys, values, kept, stream); });
}

__host__ IFinishedGroups * CudfSortedGroupBy::takeFinishedGroups(size_t lane)
{
    return guarded("taking the finished groups of a sorted batch", [&] { return impl->takeFinishedGroups(lane).release(); });
}

__host__ size_t CudfSortedGroupBy::finalize()
{
    return 1;
}

__host__ size_t CudfSortedGroupBy::finalizePart(size_t part, cuda::stream_ref stream)
{
    if (part != 0)
        throwGPUError(("part " + std::to_string(part) + " of the open groups of sorted batches, of one").c_str());
    return guarded("merging the open groups of sorted batches", [&] { return impl->finalize(stream); });
}

__host__ DeviceColumnView CudfSortedGroupBy::key(size_t part, size_t index) const
{
    if (part != 0)
        throwGPUError(("part " + std::to_string(part) + " of the open groups of sorted batches, of one").c_str());
    return guarded("viewing a key of a `GROUP BY` of sorted batches", [&] { return impl->column(index); });
}

__host__ DeviceColumnView CudfSortedGroupBy::value(size_t part, size_t index) const
{
    if (part != 0)
        throwGPUError(("part " + std::to_string(part) + " of the open groups of sorted batches, of one").c_str());
    return guarded("viewing an aggregate of a `GROUP BY` of sorted batches", [&] { return impl->column(impl->numKeys() + index); });
}

__host__ CudfRowFilter::CudfRowFilter(GPUSpan<GPUElementType> values, cuda::stream_ref stream)
{
    if (isDefaultStream(stream))
        throwGPUError("a filter of rows on the device's default stream");
    if (values.empty())
        throwGPUError("a filter of rows of no columns");
    impl = guarded("making a filter of rows", [&] { return std::make_unique<Impl>(values, stream); });
}

__host__ CudfRowFilter::~CudfRowFilter() = default;

__host__ size_t CudfRowFilter::filter(GPUSpan<DeviceColumnView> values, DeviceBitmask kept)
{
    return guarded("filtering the rows of a batch", [&] { return impl->filter(values, kept); });
}

__host__ DeviceColumnView CudfRowFilter::value(size_t index) const
{
    return guarded("viewing a column of the filtered rows", [&] { return impl->value(index); });
}

}
