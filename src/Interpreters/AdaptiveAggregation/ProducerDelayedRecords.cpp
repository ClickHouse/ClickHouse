#include <algorithm>
#include <cstring>
#include <type_traits>
#include <vector>

#include <AggregateFunctions/IAggregateFunction.h>
#include <Columns/ColumnIndex.h>
#include <Columns/ColumnSparse.h>
#include <Columns/ColumnString.h>
#include <Common/Arena.h>
#include <Common/HashTable/HashTableKeyHolder.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/assert_cast.h>
#include <Common/typeid_cast.h>
#include <Interpreters/AdaptiveAggregation/AdaptiveAggregationImpl.h>
#include <Interpreters/AdaptiveAggregation/Combining/AdaptiveMissCombiner.h>
#include <Interpreters/AdaptiveAggregation/Combining/AdaptiveRowSelection.h>
#include <Interpreters/Aggregator.h>
#include <Interpreters/PreparedAggregateInputs.h>


namespace DB
{

namespace
{
    /// Copies a string-like key of the block into a staged record. A state that exposes its padded column buffers is
    /// read directly, with `copyPaddedKeyBytes`. Another state's key holder may own the bytes in an exact-size
    /// allocation or roll its scratch-arena allocation back on discard, so its bytes are copied exactly, while the
    /// holder is alive.
    template <typename State>
    void ALWAYS_INLINE copyStagedKeyBytes(State & state, size_t row, size_t size, DB::Arena & scratch, char * staged)
    {
        if (!size)
            return;
        if constexpr (requires { state.getKeyBytes(row); })
        {
            const char * data = state.getKeyBytes(row).data();
            copyPaddedKeyBytes(data, size, staged);
        }
        else
        {
            auto && key_holder = state.getKeyHolder(row, scratch);
            const auto key = static_cast<std::string_view>(keyHolderGetKey(key_holder));
            chassert(key.size() == size);
            memcpy(staged, key.data(), size);
            keyHolderDiscardKey(key_holder);
        }
    }

    /// Where the staging reads an aggregate argument of a batch of misses: `rows[i]` is the row of `column` that record
    /// `i` reads.
    struct ArgumentSource
    {
        const IColumn * column;
        const UInt32 * rows;
    };

    /// Prepare each field of a delayed record once, independently of the key and record format.
    /// Keep the row mappings alive while the serializer reads the fixed and variable fields.
    struct StagedArguments
    {
        StagedArguments(
            const AdaptiveArgumentLayout & layout,
            std::span<const PreparedAggregateArgument> inputs,
            const PaddedPODArray<UInt32> & source_rows)
        {
            fixed.reserve(layout.fixed_fields.size());
            for (const auto & field : layout.fixed_fields)
                fixed.push_back(resolve(inputs[field.position], source_rows));

            variable.reserve(layout.variable_fields.size());
            for (const auto & field : layout.variable_fields)
                variable.push_back(resolve(inputs[field.position], source_rows));
        }

        VectorWithMemoryTracking<ArgumentSource> fixed;
        VectorWithMemoryTracking<ArgumentSource> variable;

    private:
        struct Mapping
        {
            const IColumn * indexes = nullptr;
            PaddedPODArray<UInt32> rows;
        };
        VectorWithMemoryTracking<Mapping> mappings;

        ArgumentSource resolve(const PreparedAggregateArgument & input, const PaddedPODArray<UInt32> & source_rows)
        {
            if (input.indexes)
            {
                /// Misses at rows `[3, 0]` with indexes `[1, 0, 1, 2]` read positions
                /// `[2, 1]` for every field with that mapping. The next batch can
                /// have different misses, so share the translation only within this batch.
                const auto * indexes = input.indexes->getIndexes().get();
                auto it = std::ranges::find(mappings, indexes, &Mapping::indexes);
                if (it != mappings.end())
                    return {input.column, it->rows.data()};

                auto & mapping = mappings.emplace_back();
                mapping.indexes = indexes;
                mapping.rows.resize(source_rows.size());
                const ColumnIndexView value_of(*input.indexes);
                for (size_t i = 0; i < source_rows.size(); ++i)
                    mapping.rows[i] = static_cast<UInt32>(value_of[source_rows[i]]);
                return {input.column, mapping.rows.data()};
            }

            const auto * sparse = typeid_cast<const ColumnSparse *>(input.column);
            if (!sparse)
                return {input.column, source_rows.data()};

            /// Ordered misses need one pass over the sparse offsets. A row selection
            /// can move a miss to a later row (see `AdaptiveMissBatch::setSourceRow`),
            /// in which case each miss needs its own lookup.
            auto & rows = mappings.emplace_back().rows;
            rows.resize(source_rows.size());
            if (std::ranges::is_sorted(source_rows))
            {
                auto iterator = sparse->getIterator(source_rows[0]);
                for (size_t i = 0; i < source_rows.size(); ++i)
                {
                    iterator.advanceToRow(source_rows[i]);
                    rows[i] = static_cast<UInt32>(iterator.getValueIndex());
                }
            }
            else
            {
                for (size_t i = 0; i < source_rows.size(); ++i)
                    rows[i] = static_cast<UInt32>(sparse->getValueIndex(source_rows[i]));
            }
            return {&sparse->getValuesColumn(), rows.data()};
        }
    };
}

template <typename Method, typename State>
AdaptiveStagedBytes NO_INLINE Aggregator::appendDelayedRecords(
    const PreparedAggregateInputs & inputs,
    AdaptiveAggregationProducer & adaptive,
    State & local_find_state,
    Arena & scratch_pool) const
{
    using RecordKey = AdaptiveRecordKey<Method>;

    const auto & misses = adaptive.misses;
    const size_t total = misses.size();
    if (!total)
        return {};

    auto & partitions = *adaptive.partitions;
    const AdaptivePartitionLayout layout = adaptive.session->layout;
    const auto * hashes = misses.getHashes().data();
    const auto * source_rows = misses.getSourceRows().data();
    const auto * staged_key_sizes = misses.getKeySizes().data();
    const char * staged_keys = misses.getKeys().data();
    const bool keys_are_const = misses.keysAreConst();

    /// A constant key is read from the key columns' single row, while the arguments of each record stay its own
    /// source row.
    const auto key_row_of = [source_rows, keys_are_const](size_t record) -> size_t
    {
        return keys_are_const ? 0 : source_rows[record];
    };
    /// The size of a byte-staged key, or 0 for a fixed-width key, whose formats know its stored width.
    const auto key_size_of = [&](size_t record) -> size_t
    {
        if constexpr (adaptive_key_stages_bytes<RecordKey>)
            return staged_key_sizes[record];
        else
            return 0;
    };

    /// The tails of an aggregation whose records combine learn where the records of their descriptors went
    /// (see `AdaptivePartitionTails::recordsWritten`), while they are open: closed tails take no positions
    /// (see `AdaptivePartitionTails::startBatch`). The loops below are compiled with and without the
    /// positions: the appends wait on memory, so every instruction that a record does not need shortens how
    /// many records' cache misses overlap.
    auto * tails = adaptive.tails ? &assert_cast<AdaptivePartitionTails<RecordKey> &>(*adaptive.tails) : nullptr;
    char ** const record_positions = tails ? tails->startBatch(hashes, total) : nullptr;

    /// The appends go to random partitions, so the loops below prefetch the append position of
    /// the record `adaptive_append_prefetch_distance` ahead.
    const auto prefetch_append = [&partitions, layout, hashes, total](size_t record) ALWAYS_INLINE
    {
        if (record + adaptive_append_prefetch_distance < total)
            partitions.prefetchAppend(layout.partitionOf(hashes[record + adaptive_append_prefetch_distance]));
    };

    /// The records are written in staging order, so they take the key bytes that the batch kept in their order, and the
    /// records of a constant key all take its one copy. A fixed-width key is copied whole, though its record may store
    /// fewer of its bytes (see `StagedFixedKey`): the bytes past the stored ones land where the record's later fields,
    /// the next record or the chunk's padding go, as the overflow of `copyPaddedKeyBytes` does.
    const auto batch_keeps_key_bytes = adaptiveMissesKeepKeyBytes<RecordKey>(local_find_state);
    const char * kept_key_bytes = staged_keys;
    const auto write_key = [&](size_t record, [[maybe_unused]] size_t key_size, char * to, [[maybe_unused]] const auto & format) ALWAYS_INLINE
    {
        if constexpr (is_keys_and_packed_string<RecordKey>)
        {
            /// The state reads the packed values and the string in place, and the format writes them (see
            /// `StagedKeysAndPackedStringKey::writeKey`).
            const auto [keys, str] = local_find_state.getKeyParts(key_row_of(record));
            chassert(sizeof(keys) + str.size() == key_size);
            format.writeKey(to, keys, str);
        }
        else if constexpr (adaptive_key_stages_bytes<RecordKey>)
        {
            if (batch_keeps_key_bytes)
            {
                copyPaddedKeyBytes(kept_key_bytes, key_size, to);
                if (!keys_are_const)
                    kept_key_bytes += key_size;
            }
            else
                copyStagedKeyBytes(local_find_state, key_row_of(record), key_size, scratch_pool, to);
        }
        else
            memcpy(to, staged_keys + record * sizeof(RecordKey), sizeof(RecordKey));
    };

    /// The merge reads back the routing hash of a byte-staged key and the whole value of a fixed-width key from the
    /// bytes that the record stores.
    const auto check_record = [&](const auto & format, const char * record, [[maybe_unused]] size_t i, UInt64 hash)
    {
        if constexpr (adaptive_key_stages_bytes<RecordKey>)
            chassert(format.routingHash(record) == hash);
        else
            chassert(format.readKey(record, hash) == unalignedLoad<RecordKey>(staged_keys + i * sizeof(RecordKey)));
    };

    size_t key_bytes = 0;
    size_t record_bytes = 0;

    const auto append_key_records = [&]<typename Record, bool with_positions>(const Record & format, std::bool_constant<with_positions>) ALWAYS_INLINE
    {
        for (size_t i = 0; i < total; ++i)
        {
            prefetch_append(i);
            const UInt64 hash = hashes[i];
            const size_t partition = layout.partitionOf(hash);
            const size_t key_size = key_size_of(i);
            UInt32 rest = 0;
            UInt32 count = 0;
            if constexpr (Record::with_count)
            {
                rest = misses.getMultiplicities()[i];
                count = std::min(rest, Record::max_count);
            }
            const size_t bytes = format.bytesForKey(key_size, count);
            char * record = partitions.append(partition, bytes);
            char * const stored_key = format.writeHeader(record, hash, key_size, count);
            write_key(i, key_size, stored_key, format);
            const size_t stored_key_size = format.keyBytes(key_size);
            check_record(format, record, i, hash);
            key_bytes += stored_key_size;
            record_bytes += bytes;

            /// A count past the format's `max_count`, the largest that one record holds, continues in further
            /// records of the key. The last of them is the partition's last record, which the tail of the key
            /// may grow.
            if constexpr (Record::with_count)
            {
                for (rest -= count; rest; rest -= count)
                {
                    count = std::min(rest, Record::max_count);
                    const size_t extra_bytes = format.bytesForKey(key_size, count);
                    char * extra = partitions.append(partition, extra_bytes);
                    memcpy(format.writeHeader(extra, hash, key_size, count), stored_key, stored_key_size);
                    key_bytes += stored_key_size;
                    record_bytes += extra_bytes;
                    if constexpr (with_positions)
                        record = extra;
                }
            }
            if constexpr (with_positions)
                record_positions[i] = record;
        }
    };

    const auto append_argument_records = [&]<typename Record, bool with_positions>(const Record & format, std::bool_constant<with_positions>) ALWAYS_INLINE
    {
        const auto & argument_layout = *adaptive_argument_layout;
        /// The multiplicities of the batch, or null when every record of the batch stands for one row (see
        /// `AdaptiveMissBatch::hasMultiplicities`). A local of the loop, which it keeps in a register: what
        /// it reads through a reference it loads again after every store into a record.
        chassert(!misses.hasMultiplicities() || misses.getMultiplicities().size() == total);
        [[maybe_unused]] const UInt32 * const batch_multiplicities = misses.hasMultiplicities() ? misses.getMultiplicities().data() : nullptr;

        chassert(misses.getSourceRows().size() == total);
        const StagedArguments arguments(argument_layout, inputs.stagingArguments(), misses.getSourceRows());
        const auto & variable_sources = arguments.variable;

        /// A value whose serialized size cannot be computed in advance is serialized into a scratch arena first and
        /// copied from there. The values of one row form one contiguous range, which is rolled back once the record is
        /// written, so the scratch copies do not accumulate until the spill check. The arena is separate from
        /// `scratch_pool`, where the key holders of `write_key` may allocate and roll back in between.
        const IColumn::SerializationSettings serialization_settings;
        std::vector<std::optional<size_t>> serialized_in_scratch(variable_sources.size());
        std::optional<Arena> argument_scratch;

        /// A `String` argument, the common variable-size case, is staged by `writeStagedString` (see `isStagedString`). The
        /// other variable-size arguments take their column's own serialization.
        std::vector<const ColumnString *> string_sources(variable_sources.size(), nullptr);
        for (size_t j = 0; j < variable_sources.size(); ++j)
        {
            if (isStagedString(argument_layout.variable_fields[j]))
                string_sources[j] = &assert_cast<const ColumnString &>(*variable_sources[j].column);
        }

        std::array<char *, adaptive_argument_staging_batch_rows> argument_rows{};
        for (size_t batch_begin = 0; batch_begin < total; batch_begin += argument_rows.size())
        {
            const size_t batch_end = std::min(total, batch_begin + argument_rows.size());
            for (size_t i = batch_begin; i < batch_end; ++i)
            {
                prefetch_append(i);
                const UInt64 hash = hashes[i];
                const size_t partition = layout.partitionOf(hash);
                const size_t key_size = key_size_of(i);

                size_t variable_bytes = 0;
                const char * scratch_begin = nullptr;
                size_t scratch_bytes = 0;
                if constexpr (Record::with_variable_arguments)
                {
                    for (size_t j = 0; j < variable_sources.size(); ++j)
                    {
                        const auto & [column, rows] = variable_sources[j];
                        if (const auto * string = string_sources[j])
                        {
                            serialized_in_scratch[j].reset();
                            variable_bytes += stagedStringBytes(string->getDataAt(rows[i]));
                        }
                        else if (const auto size = column->getSerializedValueSize(rows[i], &serialization_settings))
                        {
                            serialized_in_scratch[j].reset();
                            variable_bytes += *size;
                        }
                        else
                        {
                            /// Continuing the range may move it, so only the sizes are kept, and the values are read
                            /// from `scratch_begin` afterwards.
                            if (!argument_scratch)
                                argument_scratch.emplace();
                            const size_t size_of_value
                                = column->serializeValueIntoArena(rows[i], *argument_scratch, scratch_begin, &serialization_settings).size();
                            serialized_in_scratch[j] = size_of_value;
                            variable_bytes += size_of_value;
                            scratch_bytes += size_of_value;
                        }
                    }
                }

                const size_t bytes = format.bytesFor(key_size, variable_bytes);
                char * record = partitions.append(partition, bytes);
                argument_rows[i - batch_begin] = record;
                if constexpr (with_positions)
                    record_positions[i] = record;

                /// The multiplicity goes into the record here, with the key, for which the loop waits on the
                /// record's memory anyway: a pass of its own over the records would wait on it once more.
                if constexpr (Record::with_multiplicity)
                    format.writeMultiplicity(record, batch_multiplicities ? batch_multiplicities[i] : 1);

                /// The key goes before the variable-size arguments, which overwrite whatever its copy scribbled past
                /// it.
                char * key = format.writeHeader(record, hash, key_size, bytes);
                write_key(i, key_size, key, format);
                const size_t stored_key_size = format.keyBytes(key_size);

                if constexpr (Record::with_variable_arguments)
                {
                    char * variable = key + stored_key_size;
                    const char * scratch = scratch_begin;
                    for (size_t j = 0; j < variable_sources.size(); ++j)
                    {
                        const auto & [column, rows] = variable_sources[j];
                        if (const auto * string = string_sources[j])
                            variable = writeStagedString(variable, string->getDataAt(rows[i]));
                        else if (const auto & serialized_size = serialized_in_scratch[j])
                        {
                            /// The loop above serialized the value into the scratch range of the row.
                            chassert(scratch);
                            memcpy(variable, scratch, *serialized_size); // NOLINT(clang-analyzer-unix.cstring.NullArg)
                            variable += *serialized_size;
                            scratch += *serialized_size;
                        }
                        else
                            variable = column->serializeValueIntoMemory(rows[i], variable, &serialization_settings);
                    }
                    chassert(variable == record + bytes);
                    if (scratch_bytes)
                        argument_scratch->rollback(scratch_bytes);
                }
                check_record(format, record, i, hash);

                key_bytes += stored_key_size;
                record_bytes += bytes;
            }

            const size_t batch_rows = batch_end - batch_begin;
            for (size_t j = 0; j < argument_layout.fixed_fields.size(); ++j)
            {
                const auto & field = argument_layout.fixed_fields[j];
                const auto & [column, rows] = arguments.fixed[j];
                column->gatherSelectedIntoRows(
                    {rows + batch_begin, batch_rows},
                    {argument_rows.data(), batch_rows},
                    field.offset,
                    /*null_map=*/ nullptr);
            }
        }
    };

    visitStagedRecordFormat<Method>(
        adaptive_argument_layout.get(),
        is_simple_count,
        adaptive_packed_key_bytes,
        [&]<typename Record>(const Record & format) ALWAYS_INLINE
        {
            const auto append = [&]<bool with_positions>(std::bool_constant<with_positions> positions) ALWAYS_INLINE
            {
                if constexpr (Record::with_arguments)
                    append_argument_records(format, positions);
                else
                    append_key_records(format, positions);
            };
            if (record_positions)
            {
                append(std::true_type{});
                tails->recordsWritten(format);
            }
            else
                append(std::false_type{});
        });
    /// The kernel and the writer decide on keeping the key bytes from the same state, and every kept byte belongs to
    /// exactly one record, or to all the records of a constant key.
    chassert(!batch_keeps_key_bytes
        || misses.getKeys().size() == (keys_are_const ? key_size_of(0) : static_cast<size_t>(kept_key_bytes - staged_keys)));

    return {.key_bytes = key_bytes, .record_bytes = record_bytes};
}

#define M(NAME) \
    template AdaptiveStagedBytes Aggregator::appendDelayedRecords< \
        std::decay_t<decltype(*std::declval<AggregatedDataVariants &>().NAME##_two_level)>, \
        typename std::decay_t<decltype(*std::declval<AggregatedDataVariants &>().NAME)>::StateNoCache>( \
        const PreparedAggregateInputs &, \
        AdaptiveAggregationProducer &, \
        typename std::decay_t<decltype(*std::declval<AggregatedDataVariants &>().NAME)>::StateNoCache &, \
        Arena &) const;

APPLY_FOR_VARIANTS_CONVERTIBLE_TO_TWO_LEVEL(M)
#undef M

/// Dispatch indexed keys through the same methods as the frozen probe.
/// `LowCardinality` has a separate dictionary-aware state.
#define M(NAME) \
    template AdaptiveStagedBytes Aggregator::appendDelayedRecords< \
        std::decay_t<decltype(*std::declval<AggregatedDataVariants &>().NAME##_two_level)>, \
        IndexedKeyStateOf<std::decay_t<decltype(*std::declval<AggregatedDataVariants &>().NAME)>>>( \
        const PreparedAggregateInputs &, \
        AdaptiveAggregationProducer &, \
        IndexedKeyStateOf<std::decay_t<decltype(*std::declval<AggregatedDataVariants &>().NAME)>> &, \
        Arena &) const;

APPLY_FOR_VARIANTS_CONVERTIBLE_TO_TWO_LEVEL_WITHOUT_LOW_CARDINALITY(M)
#undef M

}
