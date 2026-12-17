#include <cstring>
#include <type_traits>
#include <vector>

#include <AggregateFunctions/IAggregateFunction.h>
#include <Columns/ColumnSparse.h>
#include <Columns/ColumnString.h>
#include <Common/Arena.h>
#include <Common/HashTable/HashTableKeyHolder.h>
#include <Common/assert_cast.h>
#include <Common/typeid_cast.h>
#include <Interpreters/AdaptiveAggregation/AdaptiveAggregationImpl.h>
#include <Interpreters/AdaptiveAggregation/Combining/AdaptiveMissCombiner.h>
#include <Interpreters/AdaptiveAggregation/Combining/AdaptiveRowSelection.h>
#include <Interpreters/Aggregator.h>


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
}

template <typename Method, typename State>
AdaptiveStagedBytes NO_INLINE Aggregator::appendDelayedRecords(
    const AggregateFunctionInstruction * aggregate_instructions,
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
        if constexpr (std::is_same_v<Record, StagedFixedKeyRecord<RecordKey, Record::with_count>>)
        {
            /// A count or key-only record of a fixed-width key has one size for the query. The loop reads its inputs
            /// through copies that it keeps in registers (see `PartitionedRecordBuffer::appendFixed`), instead of the
            /// variables that the lambdas above capture by reference, which it would load again after every record.
            /// A count past `max_count` continues in further records of the key, as in the loop below.
            const size_t bytes = format.bytesForKey(0, 0);
            const UInt64 * const record_hashes = hashes;
            const char * const record_keys = staged_keys;
            const AdaptivePartitionLayout record_layout = layout;
            char ** const positions = record_positions;
            const UInt32 * const counts = Record::with_count ? misses.getMultiplicities().data() : nullptr;
            size_t extra_records = 0;
            partitions.appendFixed(
                total,
                bytes,
                adaptive_append_prefetch_distance,
                [record_hashes, record_layout](size_t i) ALWAYS_INLINE { return record_layout.partitionOf(record_hashes[i]); },
                [=](size_t i, char * record) ALWAYS_INLINE
                {
                    UInt32 count = 0;
                    if constexpr (Record::with_count)
                        count = counts[i];
                    else
                        (void)counts;
                    memcpy(Record::writeHeader(record, 0, 0, count), record_keys + i * sizeof(RecordKey), sizeof(RecordKey));
                    chassert(format.readKey(record, 0) == unalignedLoad<RecordKey>(record_keys + i * sizeof(RecordKey)));
                    chassert(format.bytes(record) == bytes);
                    if constexpr (with_positions)
                        positions[i] = record;
                    else
                        (void)positions;
                },
                [counts](size_t i) ALWAYS_INLINE
                {
                    if constexpr (Record::with_count)
                        return counts[i] > Record::max_count;
                    else
                        return (void)counts, (void)i, false;
                },
                [&](size_t i, size_t partition)
                {
                    if constexpr (Record::with_count)
                    {
                        char * record = nullptr;
                        for (UInt32 rest = counts[i]; rest;)
                        {
                            const UInt32 count = std::min(rest, Record::max_count);
                            record = partitions.append(partition, bytes);
                            memcpy(Record::writeHeader(record, 0, 0, count), record_keys + i * sizeof(RecordKey), sizeof(RecordKey));
                            chassert(format.readKey(record, 0) == unalignedLoad<RecordKey>(record_keys + i * sizeof(RecordKey)));
                            chassert(format.bytes(record) == bytes);
                            rest -= count;
                            if (rest)
                                ++extra_records;
                        }
                        if constexpr (with_positions)
                            positions[i] = record;
                    }
                });
            key_bytes += (total + extra_records) * format.keyBytes(0);
            record_bytes += (total + extra_records) * bytes;
            return;
        }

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

        /// The arguments are staged in the form the drain rebuilds and the instructions consume (see
        /// `AdaptiveArgumentLayout::build`): the instructions' `arguments`, which `prepareAggregateInstructions` built
        /// for the whole block with constant, replicated and `LowCardinality` columns materialized. They hold whole
        /// rows, unlike the `batch_arguments` that an `-Array` combinator unnests: the drain rebuilds the instructions
        /// from the staged rows and unnests them again. Building them again from the block's own columns would copy
        /// each such column once more, however few rows miss. Of a column that several aggregates read, a dense form
        /// that one of them prepared is preferred to a sparse one, which takes a pass over its offsets (below).
        std::vector<ArgumentSource> arguments(argument_layout.num_positions, {nullptr, source_rows});
        for (size_t i = 0; i < params.aggregates_size; ++i)
        {
            for (size_t j = 0; j < aggregates_positions[i].size(); ++j)
            {
                const IColumn *& argument = arguments[aggregates_positions[i][j]].column;
                if (!argument || argument->isSparse())
                    argument = aggregate_instructions[i].arguments[j];
            }
        }

        /// A sparse column, which an aggregate of one argument consumes as it is, is read through its values.
        /// A dense copy of the column would also copy the values of the rows that hit the local table. While
        /// the source rows of the records ascend, one pass of an iterator along its offsets finds the value
        /// of every record. A row selection may have moved a record to a later row (see
        /// `AdaptiveMissBatch::setSourceRow`), and then each row is looked up in the offsets.
        std::vector<PaddedPODArray<UInt32>> value_rows(argument_layout.num_positions);
        const auto read_through_values = [&](size_t position)
        {
            ArgumentSource & argument = arguments[position];
            const auto * sparse = typeid_cast<const ColumnSparse *>(argument.column);
            if (!sparse)
                return;
            auto & rows = value_rows[position];
            rows.resize(total);
            if (std::is_sorted(source_rows, source_rows + total))
            {
                auto iterator = sparse->getIterator(source_rows[0]);
                for (size_t i = 0; i < total; ++i)
                {
                    iterator.advanceToRow(source_rows[i]);
                    rows[i] = static_cast<UInt32>(iterator.getValueIndex());
                }
            }
            else
            {
                for (size_t i = 0; i < total; ++i)
                    rows[i] = static_cast<UInt32>(sparse->getValueIndex(source_rows[i]));
            }
            argument = {&sparse->getValuesColumn(), rows.data()};
        };

        for (const auto & field : argument_layout.fixed_fields)
            read_through_values(field.position);

        std::vector<ArgumentSource> variable_sources;
        variable_sources.reserve(argument_layout.variable_fields.size());
        for (const auto & field : argument_layout.variable_fields)
        {
            read_through_values(field.position);
            variable_sources.push_back(arguments[field.position]);
        }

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
            for (const auto & field : argument_layout.fixed_fields)
            {
                const auto & [column, rows] = arguments[field.position];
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
        const AggregateFunctionInstruction *, \
        AdaptiveAggregationProducer &, \
        typename std::decay_t<decltype(*std::declval<AggregatedDataVariants &>().NAME)>::StateNoCache &, \
        Arena &) const;

APPLY_FOR_VARIANTS_CONVERTIBLE_TO_TWO_LEVEL(M)
#undef M

}
