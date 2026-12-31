#include <Processors/Transforms/RadixUniqExactGroupTransform.h>

#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsNumber.h>
#include <Common/CurrentThread.h>
#include <Core/Block.h>
#include <DataTypes/IDataType.h>
#include <Processors/RowsBeforeStepCounter.h>
#include <base/unaligned.h>

#include <algorithm>
#include <cmath>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

/// The number of groups above which the ordinary aggregation is used. It grows with the rows that are already routed, because they
/// have to be aggregated again, for the sake of fewer remaining rows. The radix partitioning is a little slower with this
/// many groups, and much slower with many millions of them, so there is a bound, which the bitmap can still tell.
constexpr size_t MIN_GROUPS_TO_FALL_BACK = 1ULL << 16;
constexpr size_t MAX_GROUPS_TO_FALL_BACK = 1ULL << 20;
constexpr size_t ROWS_SEEN_PER_GROUP = 128;
/// The groups of all the first rows of a stream are looked at, to decide early, and then those of a part of the rows, which costs less.
constexpr size_t NUM_ROWS_SAMPLED_FULLY = 1ULL << 16;
constexpr size_t SAMPLE_STEP = 8;
constexpr size_t MIN_ROWS_TO_DECIDE = 4096;

/// The number of rows in the chunks of the pairs that are passed on.
constexpr size_t PASSED_CHUNK_ROWS = 1ULL << 16;

SharedHeader emptyHeader()
{
    return std::make_shared<const Block>();
}

}

RadixUniqExactGroupState::RadixUniqExactGroupState(
    RadixUniqExactStatePtr radix_, const RadixUniqExactPairLayout & layout_, size_t group_position_, size_t argument_position_, size_t num_builders_)
    : radix(std::move(radix_))
    , layout(layout_)
    , group_position(group_position_)
    , argument_position(argument_position_)
    , num_builders(num_builders_)
{
}

void RadixUniqExactGroupState::fallBack()
{
    std::lock_guard lock(mutex);
    fell_back.store(true, std::memory_order_release);
}

bool RadixUniqExactGroupState::tryFinishStream(size_t stream)
{
    std::lock_guard lock(mutex);
    if (fell_back.load(std::memory_order_relaxed))
        return false;
    finished_streams.push_back(stream);
    return true;
}

std::optional<size_t> RadixUniqExactGroupState::claimFinishedStream()
{
    std::lock_guard lock(mutex);
    if (finished_streams.empty())
        return {};
    const size_t stream = finished_streams.back();
    finished_streams.pop_back();
    return stream;
}

void RadixUniqExactGroupState::finishBuild(RadixUniqExactGroupCounts && counts, size_t num_pairs)
{
    std::lock_guard lock(mutex);
    built_counts.push_back(std::move(counts));
    num_pairs_total += num_pairs;
    if (built_counts.size() == num_builders)
        radix->recordStatistics(num_pairs_total);
}


template <typename T>
size_t RadixUniqExactGroupLimiter::addRows(const char * data, size_t num_rows, size_t step)
{
    size_t num_new_bits = 0;
    std::optional<UInt64> previous;
    for (size_t row = 0; row < num_rows; row += step)
    {
        const UInt64 group = unalignedLoad<T>(data + row * sizeof(T));
        if (group == previous)
            continue;
        previous = group;

        const size_t bit = intHash64(group) % NUM_BITS;
        const UInt64 mask = 1ULL << (bit % BITS_IN_WORD);
        auto & word = bitmap[bit / BITS_IN_WORD];
        /// Most groups are not new, and a load does not take the cache line from the other threads.
        if (!(word.load(std::memory_order_relaxed) & mask) && !(word.fetch_or(mask, std::memory_order_relaxed) & mask))
            ++num_new_bits;
    }
    return num_new_bits;
}

bool RadixUniqExactGroupLimiter::add(const IColumn & group_column, size_t group_size, size_t step)
{
    const char * data = group_column.getRawData().data(); /// NOLINT(bugprone-suspicious-stringview-data-usage)
    const size_t num_rows = group_column.size();
    size_t num_new_bits = 0;
    switch (group_size)
    {
        case 1: return false;
        case 2: return false;
        case 4: num_new_bits = addRows<UInt32>(data, num_rows, step); break;
        case 8: num_new_bits = addRows<UInt64>(data, num_rows, step); break;
        default: throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected size of a GROUP BY key for the radix partitioned uniqExact: {}", group_size);
    }

    /// The rows are added first, so that the other streams see at least the rows of the bits that they see.
    const size_t num_new_rows = (num_rows + step - 1) / step;
    const double rows = static_cast<double>(num_rows_sampled.fetch_add(num_new_rows) + num_new_rows);
    const double bits_set = static_cast<double>(num_bits_set.fetch_add(num_new_bits) + num_new_bits);
    const size_t rows_seen = num_rows_seen.fetch_add(num_rows) + num_rows;
    if (rows < MIN_ROWS_TO_DECIDE)
        return false;

    /// `n` rows of `m` equally frequent groups have about `m * (1 - exp(-n / m))` of the groups, so more of them mean more than
    /// `m` groups. It tells millions of groups from the first rows, and tends to `m` with more rows. The margin is
    /// several standard deviations of that number, which is small both with few rows and when nearly all the groups are seen.
    const double limit = static_cast<double>(std::clamp(rows_seen / ROWS_SEEN_PER_GROUP, MIN_GROUPS_TO_FALL_BACK, MAX_GROUPS_TO_FALL_BACK));
    const double expected_groups = limit * -std::expm1(-rows / limit);
    const double max_groups = expected_groups + 4 * std::sqrt(std::min(rows, limit) - expected_groups);
    /// Some groups share a bit.
    const double max_bits_set = static_cast<double>(NUM_BITS) * -std::expm1(-max_groups / static_cast<double>(NUM_BITS));
    return bits_set > max_bits_set;
}


RadixUniqExactGroupRouteTransform::RadixUniqExactGroupRouteTransform(SharedHeader header, RadixUniqExactGroupStatePtr state_, size_t stream_)
    : IProcessor(InputPorts{header}, OutputPorts{header, emptyHeader()})
    , state(std::move(state_))
    , stream(stream_)
{
}

IProcessor::Status RadixUniqExactGroupRouteTransform::prepare()
{
    auto & input = inputs.front();
    auto & rows_output = outputs.front();
    auto & finish_output = outputs.back();

    if (rows_output.isFinished())
    {
        input.close();
        finish_output.finish();
        return Status::Finished;
    }

    if (!chunks_to_pass.empty())
    {
        if (!rows_output.canPush())
            return Status::PortFull;
        rows_output.push(std::move(chunks_to_pass.back()));
        chunks_to_pass.pop_back();
        return Status::PortFull;
    }

    if (current_chunk || (!passes_rows_on && !stream_finished && state->fellBack()))
        return Status::Ready;

    if (input.isFinished())
    {
        if (!stream_finished)
            return Status::Ready;

        rows_output.finish();
        finish_output.finish();
        return Status::Finished;
    }

    if (passes_rows_on && !rows_output.canPush())
        return Status::PortFull;

    input.setNeeded();
    if (!input.hasData())
        return Status::NeedData;

    if (passes_rows_on)
    {
        rows_output.push(input.pull());
        return Status::PortFull;
    }

    current_chunk = input.pull();
    return current_chunk ? Status::Ready : Status::NeedData;
}

void RadixUniqExactGroupRouteTransform::work()
{
    if (current_chunk && !state->fellBack())
        route();

    if (state->fellBack() && !passes_rows_on)
    {
        /// The chunk that is not routed is passed on last.
        passes_rows_on = true;
        if (current_chunk)
            chunks_to_pass.push_back(std::move(current_chunk));
        current_chunk.clear();
        num_rows_routed = 0;
        passPairsOn(stream);
        while (auto finished_stream = state->claimFinishedStream())
            passPairsOn(*finished_stream);
        return;
    }

    if (current_chunk || !inputs.front().isFinished() || stream_finished)
        return;

    if (!passes_rows_on)
    {
        {
            RADIX_UNIQ_EXACT_TRACK_MEMORY(state->radix);
            state->radix->finishStream(stream);
        }
        /// The next call passes the pairs on.
        if (!state->tryFinishStream(stream))
            return;
        if (rows_before_aggregation)
            rows_before_aggregation->add(num_rows_routed);
    }
    stream_finished = true;
}

void RadixUniqExactGroupRouteTransform::route()
{
    const auto full_column = [&](size_t position)
    {
        return current_chunk.getColumns()[position]->convertToFullColumnIfConst()->convertToFullIfWrapped();
    };
    const ColumnPtr group_column = full_column(state->group_position);
    const size_t step = num_rows_seen < NUM_ROWS_SAMPLED_FULLY ? 1 : SAMPLE_STEP;
    num_rows_seen += group_column->size();
    if (state->limiter.add(*group_column, state->layout.group_size, step))
    {
        state->fallBack();
        return;
    }

    const ColumnPtr pairs = ColumnTuple::create(Columns{group_column, full_column(state->argument_position)});
    {
        RADIX_UNIQ_EXACT_TRACK_MEMORY(state->radix);
        state->radix->route(stream, *pairs, nullptr);
    }
    num_rows_routed += current_chunk.getNumRows();
    current_chunk.clear();
}

void RadixUniqExactGroupRouteTransform::passPairsOn(size_t from_stream)
{
    const Block & header = inputs.front().getHeader();
    auto group_column = header.getByPosition(state->group_position).type->createColumn();
    auto argument_column = header.getByPosition(state->argument_position).type->createColumn();
    state->radix->drainPairs(from_stream, state->layout, *group_column, *argument_column);

    const size_t num_pairs = group_column->size();
    for (size_t begin = 0; begin < num_pairs; begin += PASSED_CHUNK_ROWS)
    {
        const size_t num_rows = std::min(PASSED_CHUNK_ROWS, num_pairs - begin);
        Columns columns;
        for (size_t position = 0; position < header.columns(); ++position)
        {
            if (position == state->group_position)
                columns.push_back(group_column->cut(begin, num_rows));
            else if (position == state->argument_position)
                columns.push_back(argument_column->cut(begin, num_rows));
            else
                columns.push_back(header.getByPosition(position).type->createColumn()->cloneResized(num_rows));
        }
        chunks_to_pass.emplace_back(std::move(columns), num_rows);
    }
}

std::span<ISpillable * const> RadixUniqExactGroupRouteTransform::getSpillables()
{
    if (!state->radix->canSpillOnRequest())
        return {};
    return {&spillable_ptr, 1};
}

size_t RadixUniqExactGroupRouteTransform::spill(size_t /*at_least_bytes*/)
{
    return state->radix->spillStream(stream);
}


RadixUniqExactGroupBuildTransform::RadixUniqExactGroupBuildTransform(RadixUniqExactGroupStatePtr state_)
    : IProcessor(InputPorts{emptyHeader()}, OutputPorts{emptyHeader()})
    , state(std::move(state_))
{
}

IProcessor::Status RadixUniqExactGroupBuildTransform::prepare()
{
    auto & input = inputs.front();
    auto & output = outputs.front();

    if (output.isFinished())
    {
        input.close();
        return Status::Finished;
    }

    /// The input finishes once all the streams are routed.
    if (!input.isFinished())
    {
        input.setNeeded();
        return Status::NeedData;
    }

    if (!built && !state->fellBack())
        return Status::Ready;

    output.finish();
    return Status::Finished;
}

void RadixUniqExactGroupBuildTransform::work()
{
    built = true;

    RADIX_UNIQ_EXACT_TRACK_MEMORY(state->radix);
    RadixUniqExactGroupCounts counts;
    const auto num_pairs = state->radix->buildRemainingBuckets(
        *this, [&](size_t bucket) { return state->radix->buildBucketGroups(bucket, state->layout, counts); });
    if (num_pairs)
        state->finishBuild(std::move(counts), *num_pairs);
}


RadixUniqExactGroupRelayTransform::RadixUniqExactGroupRelayTransform(SharedHeader header)
    : IProcessor(InputPorts{header, emptyHeader()}, OutputPorts{header})
{
}

IProcessor::Status RadixUniqExactGroupRelayTransform::prepare()
{
    auto & rows_input = inputs.front();
    auto & build_input = inputs.back();
    auto & output = outputs.front();

    if (output.isFinished())
    {
        rows_input.close();
        build_input.close();
        return Status::Finished;
    }

    if (!output.canPush())
        return Status::PortFull;

    if (!rows_input.isFinished())
    {
        rows_input.setNeeded();
        if (!rows_input.hasData())
            return Status::NeedData;
        output.push(rows_input.pull());
        return Status::PortFull;
    }

    if (!build_input.isFinished())
    {
        build_input.setNeeded();
        return Status::NeedData;
    }

    output.finish();
    return Status::Finished;
}


RadixUniqExactGroupMergeTransform::RadixUniqExactGroupMergeTransform(SharedHeader header, RadixUniqExactGroupStatePtr state_)
    : IProcessor(InputPorts{header}, OutputPorts{header})
    , state(std::move(state_))
{
}

IProcessor::Status RadixUniqExactGroupMergeTransform::prepare()
{
    auto & input = inputs.front();
    auto & output = outputs.front();

    if (output.isFinished())
    {
        input.close();
        return Status::Finished;
    }

    if (!output.canPush())
        return Status::PortFull;

    if (result)
    {
        output.push(std::move(result));
        return Status::PortFull;
    }

    if (!input.isFinished())
    {
        input.setNeeded();
        if (!input.hasData())
            return Status::NeedData;
        output.push(input.pull());
        return Status::PortFull;
    }

    if (!all_merged && !state->fellBack())
        return Status::Ready;

    output.finish();
    return Status::Finished;
}

void RadixUniqExactGroupMergeTransform::work()
{
    const size_t partition = state->next_partition.fetch_add(1, std::memory_order_relaxed);
    if (partition >= RadixUniqExactGroupCounts::NUM_PARTITIONS || state->built_counts.empty())
    {
        all_merged = true;
        return;
    }

    RADIX_UNIQ_EXACT_TRACK_MEMORY(state->radix);
    auto & counts = state->built_counts;
    auto & sum = counts.front().partitions[partition];
    for (size_t i = 1; i < counts.size(); ++i)
    {
        for (const auto & cell : counts[i].partitions[partition])
            sum[cell.getKey()] += cell.getMapped();
        counts[i].partitions[partition] = {};
    }
    memory_tracker_switcher.reset();
    if (sum.empty())
        return;

    auto group_column = outputs.front().getHeader().getByPosition(0).type->createColumn();
    auto count_column = ColumnUInt64::create();
    group_column->reserve(sum.size());
    count_column->reserve(sum.size());
    for (const auto & cell : sum)
    {
        const UInt64 group = cell.getKey();
        group_column->insertData(reinterpret_cast<const char *>(&group), state->layout.group_size);
        count_column->insertValue(cell.getMapped());
    }
    const size_t num_rows = count_column->size();
    result = Chunk(Columns{std::move(group_column), std::move(count_column)}, num_rows);
}

}
