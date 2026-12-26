#include <Storages/MergeTree/ProductQuantizationCodebooks.h>

#include <Compression/CompressedReadBufferFromFile.h>
#include <Core/Block.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/Serializations/SerializationQuantizedVector.h>
#include <Interpreters/Context.h>
#include <Processors/Executors/PullingPipelineExecutor.h>
#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/QueryPipeline.h>
#include <Storages/MergeTree/AlterConversions.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeIndexGranularity.h>
#include <Storages/MergeTree/MergeTreeSequentialSource.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/RangesInDataPart.h>
#include <Common/Exception.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/typeid_cast.h>

#include <algorithm>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool share_nested_offsets;
}

namespace
{

const SerializationQuantizedVector * getProductQuantizationSerialization(const DataTypePtr & type)
{
    const auto * serialization = typeid_cast<const SerializationQuantizedVector *>(type->getCustomSerialization());
    return serialization && serialization->isProductQuantization() ? serialization : nullptr;
}

/// A source part with rows whose column `physical_name` holds the vectors of the column being written.
struct LivePart
{
    MergeTreeDataPartPtr part;
    size_t index; /// in the source parts
    String physical_name;
};

/// The codebook stream of `physical_name` in `part` if it holds a codebook of the shape `serialization` encodes with: the
/// size of the vectors stream fixes the dimensions, the size of the codebook stream `nbits`, the size of the codes stream `m`.
std::optional<String> getInheritableCodebookStream(
    const IMergeTreeDataPart & part, const String & physical_name, const SerializationQuantizedVector & serialization)
{
    ISerialization::SubstreamPath codebook_path;
    ISerialization::SubstreamPath codes_path;
    ISerialization::SubstreamPath elements_path;
    static_cast<const ISerialization &>(serialization).enumerateStreams([&](const ISerialization::SubstreamPath & path)
    {
        if (ISerialization::isSingleValuePerPartStream(path))
            codebook_path = path;
        else if (!path.empty() && path.back().type == ISerialization::Substream::QuantizedCodes)
            codes_path = path;
        else if (!path.empty() && path.back().type == ISerialization::Substream::Regular)
            elements_path = path;
    });
    if (codebook_path.empty() || codes_path.empty() || elements_path.empty())
        return {};

    const auto source_column = part.getColumnsDescription().tryGetPhysical(physical_name);
    const auto * source_array = source_column ? typeid_cast<const DataTypeArray *>(source_column->type.get()) : nullptr;
    if (!source_array || !source_array->getNestedType()->isValueUnambiguouslyRepresentedInFixedSizeContiguousMemoryRegion())
        return {};
    const size_t element_bytes = source_array->getNestedType()->getSizeOfValueInMemory();

    const auto storage_settings = part.storage.getSettings();
    auto get_stream_of_size = [&](const ISerialization::SubstreamPath & path, size_t uncompressed_size) -> std::optional<String>
    {
        auto stream_name = IMergeTreeDataPart::getStreamNameForColumn(
            physical_name, path, IMergeTreeDataPart::DATA_FILE_EXTENSION, part.checksums, storage_settings);
        if (!stream_name)
            return {};
        auto it = part.checksums.files.find(*stream_name + IMergeTreeDataPart::DATA_FILE_EXTENSION);
        if (it == part.checksums.files.end() || !it->second.is_compressed || it->second.uncompressed_size != uncompressed_size)
            return {};
        return stream_name;
    };

    if (!get_stream_of_size(elements_path, part.rows_count * serialization.getDimensions() * element_bytes)
        || !get_stream_of_size(codes_path, part.rows_count * serialization.getBytesPerVector()))
        return {};
    return get_stream_of_size(codebook_path, serialization.getCodebookBytes());
}

/// The codebook is the one value of its stream.
VectorWithMemoryTracking<float> readCodebook(const IMergeTreeDataPart & part, const String & stream_name, const SerializationQuantizedVector & serialization)
{
    CompressedReadBufferFromFile in(
        part.getDataPartStorage().readFile(
            stream_name + IMergeTreeDataPart::DATA_FILE_EXTENSION, part.storage.getContext()->getReadSettings(), std::nullopt),
        /*allow_different_codecs=*/ true);

    VectorWithMemoryTracking<float> codebook(serialization.getCodebookBytes() / sizeof(float));
    in.readStrict(reinterpret_cast<char *>(codebook.data()), serialization.getCodebookBytes());
    return codebook;
}

/// Train on up to `getTrainingSampleSize` vectors, taken evenly from about `getMaxTrainingVectors` rows of granules spread
/// evenly over the rows of all live parts (and at least one granule of each). Nothing if one of them does not have the
/// codec's dimensions.
std::optional<VectorWithMemoryTracking<float>> trainOnSample(
    const MergeTreeData & data,
    const StorageSnapshotPtr & storage_snapshot,
    const VectorWithMemoryTracking<LivePart> & live_parts,
    const std::vector<AlterConversionsPtr> & alter_conversions,
    const String & column_name,
    const SerializationQuantizedVector & serialization,
    MergeTreeSequentialSourceType source_type,
    const std::function<void()> & check_cancelled)
{
    const size_t max_rows_to_read = serialization.getMaxTrainingVectors();

    size_t total_rows = 0;
    size_t total_marks = 0;
    for (const auto & live : live_parts)
    {
        total_rows += live.part->rows_count;
        total_marks += live.part->index_granularity->getMarksCountWithoutFinal();
    }

    VectorWithMemoryTracking<VectorWithMemoryTracking<size_t>> marks(live_parts.size());
    if (total_rows <= max_rows_to_read)
    {
        for (size_t i = 0; i < live_parts.size(); ++i)
            for (size_t mark = 0; mark < live_parts[i].part->index_granularity->getMarksCountWithoutFinal(); ++mark)
                marks[i].push_back(mark);
    }
    else
    {
        const size_t num_positions = std::min(total_marks, (max_rows_to_read * total_marks + total_rows - 1) / total_rows);

        VectorWithMemoryTracking<size_t> part_ends;
        part_ends.reserve(live_parts.size());
        for (const auto & live : live_parts)
            part_ends.push_back((part_ends.empty() ? 0 : part_ends.back()) + live.part->rows_count);

        /// Position `k` reads the row at (k + 1/2) / num_positions of the order of one part, picked by a golden-ratio step
        /// over the rows of all parts: parts are read in proportion to their rows, and equal parts at different offsets.
        const size_t step = static_cast<size_t>(static_cast<double>(total_rows) * 0.6180339887498949);
        size_t concatenated_row = 0;
        for (size_t k = 0; k < num_positions; ++k)
        {
            const auto part_end = std::upper_bound(part_ends.begin(), part_ends.end(), concatenated_row);
            const size_t i = static_cast<size_t>(part_end - part_ends.begin());
            const size_t row = (2 * k + 1) * live_parts[i].part->rows_count / (2 * num_positions);
            const size_t mark = live_parts[i].part->index_granularity->getMarkRangeForRowOffset(row).begin;
            if (marks[i].empty() || marks[i].back() != mark)
                marks[i].push_back(mark);

            concatenated_row = (concatenated_row + step) % total_rows;
        }

        for (size_t j = 0; j < live_parts.size(); ++j)
            if (marks[j].empty())
                marks[j].push_back(live_parts[j].part->index_granularity->getMarkRangeForRowOffset(live_parts[j].part->rows_count / 2).begin);
    }

    VectorWithMemoryTracking<MarkRanges> ranges(live_parts.size());
    size_t rows_to_read = 0;
    for (size_t i = 0; i < live_parts.size(); ++i)
    {
        for (size_t mark : marks[i])
        {
            if (!ranges[i].empty() && ranges[i].back().end == mark)
                ranges[i].back().end = mark + 1;
            else
                ranges[i].emplace_back(mark, mark + 1);
            rows_to_read += live_parts[i].part->index_granularity->getMarkRows(mark);
        }
    }

    const size_t sample_size = std::min(serialization.getTrainingSampleSize(), rows_to_read);
    VectorWithMemoryTracking<float> vectors;
    vectors.reserve(sample_size * serialization.getDimensions());
    size_t rows_read = 0;
    size_t next_sample = 0;
    for (size_t i = 0; i < live_parts.size(); ++i)
    {
        auto pipe = createMergeTreeSequentialSource(
            source_type,
            data,
            storage_snapshot,
            RangesInDataPart(live_parts[i].part, nullptr, live_parts[i].index),
            alter_conversions[live_parts[i].index],
            /*merged_part_offsets=*/ nullptr,
            Names{column_name},
            std::move(ranges[i]),
            /*filtered_rows_count=*/ nullptr,
            /*apply_deleted_mask=*/ false,
            /*read_with_direct_io=*/ false,
            /*allow_remote_fs_prefetch=*/ false);

        QueryPipeline pipeline(std::move(pipe));
        PullingPipelineExecutor executor(pipeline);
        Block block;
        while (executor.pull(block))
        {
            check_cancelled();
            const auto & column = *block.getByPosition(0).column;
            for (; next_sample < sample_size; ++next_sample)
            {
                const size_t row = next_sample * rows_to_read / sample_size;
                if (row >= rows_read + column.size())
                    break;
                if (serialization.appendTrainingVector(column, row - rows_read, vectors) != serialization.getDimensions())
                    return {};
            }
            rows_read += column.size();
        }
    }

    if (rows_read != rows_to_read || next_sample != sample_size)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Read {} rows of column {} for training a PQ codebook, expected {}",
            rows_read, column_name, rows_to_read);

    check_cancelled();
    return serialization.trainCodebook(vectors.data(), sample_size, check_cancelled);
}

}

ProductQuantizationCodebooksPtr getProductQuantizationCodebooksForMerge(
    const MergeTreeData & data,
    const StorageSnapshotPtr & storage_snapshot,
    const std::vector<MergeTreeDataPartPtr> & parts,
    const std::vector<AlterConversionsPtr> & alter_conversions,
    const NamesAndTypesList & columns,
    const std::function<void()> & check_cancelled)
{
    if (alter_conversions.size() != parts.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Got {} alter conversions for {} parts", alter_conversions.size(), parts.size());

    std::shared_ptr<ProductQuantizationCodebooks> codebooks;
    const bool share_nested_offsets = (*data.getSettings())[MergeTreeSetting::share_nested_offsets];
    for (const auto & column : columns)
    {
        const auto * serialization = getProductQuantizationSerialization(column.type);
        if (!serialization)
            continue;

        /// As a reader of the part resolves the column (see `injectRequiredColumnsRecursively`).
        VectorWithMemoryTracking<LivePart> live_parts;
        for (size_t i = 0; i < parts.size(); ++i)
        {
            const auto & conversions = alter_conversions[i];
            String physical_name = conversions && conversions->isColumnRenamed(column.name) ? conversions->getColumnOldName(column.name) : column.name;
            if (parts[i]->rows_count == 0 || !parts[i]->getColumnsDescription().tryGetPhysical(physical_name)
                || (conversions && conversions->isColumnDropped(physical_name, share_nested_offsets)))
                continue;
            live_parts.push_back({parts[i], i, std::move(physical_name)});
        }
        if (live_parts.empty())
            continue;

        /// The first of the largest parts, so that every replica chooses the same one.
        const LivePart * largest = &live_parts.front();
        size_t merged_rows = 0;
        for (const auto & live : live_parts)
        {
            if (live.part->rows_count > largest->part->rows_count)
                largest = &live;
            merged_rows += live.part->rows_count;
        }

        /// A codebook is kept only while its part holds at least half of the rows that use it.
        std::optional<String> codebook_stream;
        const size_t largest_rows = largest->part->rows_count;
        if (largest_rows >= serialization->getTrainingSampleSize() && 2 * largest_rows >= merged_rows)
            codebook_stream = getInheritableCodebookStream(*largest->part, largest->physical_name, *serialization);

        auto codebook = codebook_stream
            ? readCodebook(*largest->part, *codebook_stream, *serialization)
            : trainOnSample(
                data, storage_snapshot, live_parts, alter_conversions, column.name, *serialization,
                MergeTreeSequentialSourceType::Merge, check_cancelled);
        if (!codebook)
            continue;

        if (!codebooks)
            codebooks = std::make_shared<ProductQuantizationCodebooks>();
        codebooks->emplace(column.name, std::move(*codebook));
    }
    return codebooks;
}

ProductQuantizationCodebooksPtr getProductQuantizationCodebooksForMutation(
    const MergeTreeData & data,
    const StorageSnapshotPtr & storage_snapshot,
    const MergeTreeDataPartPtr & part,
    const AlterConversionsPtr & alter_conversions,
    const NamesAndTypesList & columns,
    const NameToNameMap & live_source_names,
    const std::function<void()> & check_cancelled)
{
    if (part->rows_count == 0)
        return nullptr;

    std::shared_ptr<ProductQuantizationCodebooks> codebooks;
    for (const auto & column : columns)
    {
        const auto * serialization = getProductQuantizationSerialization(column.type);
        if (!serialization)
            continue;

        auto source = live_source_names.find(column.name);
        if (source == live_source_names.end())
            continue;

        auto codebook_stream = getInheritableCodebookStream(*part, source->second, *serialization);
        std::optional<VectorWithMemoryTracking<float>> codebook;
        if (codebook_stream)
            codebook = readCodebook(*part, *codebook_stream, *serialization);
        else
            codebook = trainOnSample(
                data, storage_snapshot, {LivePart{part, 0, source->second}}, {alter_conversions}, column.name, *serialization,
                MergeTreeSequentialSourceType::Mutation, check_cancelled);
        if (!codebook)
            continue;

        if (!codebooks)
            codebooks = std::make_shared<ProductQuantizationCodebooks>();
        codebooks->emplace(column.name, std::move(*codebook));
    }
    return codebooks;
}

}
