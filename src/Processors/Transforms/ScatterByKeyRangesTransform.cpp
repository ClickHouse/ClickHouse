#include <Processors/Transforms/ScatterByKeyRangesTransform.h>

#include <Columns/IColumn.h>
#include <Processors/Port.h>
#include <Common/PODArray.h>
#include <Common/VectorWithMemoryTracking.h>

#include <algorithm>

namespace DB
{

namespace
{

/// A lookup pays a fixed price to plan its read and reads at least a granule. Fewer distinct keys are likely
/// to be in the same granules, which every lookup would read again, so they are not worth a lookup of their own.
constexpr size_t min_keys_per_part = 256;

/// Sets in `selector` the part of every row, and returns the number of parts: 1 if the chunk is not worth a split.
size_t splitByKeyRanges(const IColumn & key, size_t max_parts, IColumn::Selector & selector)
{
    const size_t rows = key.size();
    if (max_parts == 1 || rows < 2 * min_keys_per_part)
        return 1;

    IColumn::Permutation permutation;
    key.getPermutation(IColumn::PermutationSortDirection::Ascending, IColumn::PermutationSortStability::Unstable, 0, 1, permutation);

    /// The rank of the key of every row among the distinct keys.
    selector.resize(rows);
    size_t num_keys = 1;
    selector[permutation[0]] = 0;
    for (size_t i = 1; i < rows; ++i)
    {
        if (key.compareAt(permutation[i - 1], permutation[i], key, 1) != 0)
            ++num_keys;
        selector[permutation[i]] = num_keys - 1;
    }

    const size_t num_parts = std::min(num_keys / min_keys_per_part, max_parts);
    if (num_parts <= 1)
        return 1;

    /// Equal keys are in one part, so that no two lookups read the rows of a key.
    for (auto & part : selector)
        part = part * num_parts / num_keys;
    return num_parts;
}

}

ScatterByKeyRangesTransform::ScatterByKeyRangesTransform(SharedHeader header, size_t num_outputs, size_t key_position_)
    : IProcessor(InputPorts{header}, OutputPorts(num_outputs, header))
    , key_position(key_position_)
{
}

IProcessor::Status ScatterByKeyRangesTransform::prepare()
{
    auto & input = inputs.front();

    if (std::ranges::all_of(outputs, [](const auto & output) { return output.isFinished(); }))
    {
        input.close();
        return Status::Finished;
    }

    /// `work` runs without the lock of the executor's graph, so the ports are only touched here.
    if (!pushParts())
    {
        input.setNotNeeded();
        return Status::PortFull;
    }

    if (input.isFinished())
    {
        for (auto & output : outputs)
            output.finish();
        return Status::Finished;
    }

    input.setNeeded();
    if (!input.hasData())
        return Status::NeedData;

    chunk = input.pull();
    return Status::Ready;
}

bool ScatterByKeyRangesTransform::pushParts()
{
    for (auto & output : outputs)
    {
        if (parts.empty())
            break;

        if (output.isFinished() || !output.canPush())
            continue;

        output.push(std::move(parts.back()));
        parts.pop_back();
    }

    return parts.empty();
}

void ScatterByKeyRangesTransform::work()
{
    IColumn::Selector selector;
    const size_t num_parts = splitByKeyRanges(*chunk.getColumns()[key_position], outputs.size(), selector);

    /// A chunk that is not split passes as it is, with its `ChunkInfo`.
    if (num_parts == 1)
    {
        parts.push_back(std::move(chunk));
        chunk.clear();
        return;
    }

    VectorWithMemoryTracking<MutableColumns> part_columns(num_parts);
    for (const auto & column : chunk.getColumns())
    {
        auto scattered = column->scatter(num_parts, selector);
        for (size_t part = 0; part < num_parts; ++part)
            part_columns[part].push_back(std::move(scattered[part]));
    }
    chunk.clear();

    for (auto & columns : part_columns)
    {
        const size_t part_rows = columns.front()->size();
        parts.emplace_back(std::move(columns), part_rows);
    }
}

}
