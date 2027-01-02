#include <array>
#include <cstring>
#include <span>
#include <type_traits>

#include <Common/Arena.h>
#include <Common/HashTable/HashTableKeyHolder.h>
#include <Interpreters/AdaptiveAggregation/AdaptiveAggregationImpl.h>
#include <Interpreters/AdaptiveAggregation/StagedArgumentSources.h>
#include <Interpreters/Aggregator.h>


namespace DB
{

namespace
{
    using Sharing = AdaptiveSharedCombiner::Result;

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

    /// Writes the fixed-size slot fields of the diverged records of a batch, the records that carry slot fields
    /// (see `AdaptiveArgumentLayout`). Those of each sharing slot go to the records whose divergence byte names
    /// the slot, after the fixed-size slot fields of the slots before it. `diverged_records` are the indexes of
    /// those records among the misses, `fixed_fields` where their fixed-size slot fields start (see
    /// `StagedRecordSlots::fixedFields`), and `masks` the divergence byte of every miss. `arguments` are the
    /// sources of the staged positions (see `StagedArgumentSources::byPosition`). The caller guarantees that
    /// the batch holds at most `adaptive_argument_staging_batch_rows` records. A function of its own, because
    /// it does not depend on the record format, so it compiles once instead of once per format.
    void gatherFixedSlotFields(
        const AdaptiveArgumentLayout & layout,
        const StagedRecordSlots & slots,
        std::span<const StagedArgumentSource> arguments,
        const StagedSlotMask * masks,
        std::span<const UInt32> diverged_records,
        std::span<char * const> fixed_fields)
    {
        std::array<UInt32, adaptive_argument_staging_batch_rows> slot_records{};
        std::array<char *, adaptive_argument_staging_batch_rows> slot_fields{};
        std::array<UInt32, adaptive_argument_staging_batch_rows> slot_rows{};
        for (size_t k = 0; k < layout.sharing_slots.size(); ++k)
        {
            size_t records = 0;
            for (size_t d = 0; d < diverged_records.size(); ++d)
            {
                const StagedSlotMask record_mask = masks[diverged_records[d]];
                if (!((record_mask >> k) & 1U))
                    continue;
                slot_records[records] = diverged_records[d];
                slot_fields[records] = fixed_fields[d] + slots.fixedFieldsOffset(record_mask, k);
                ++records;
            }
            for (const auto & field : layout.sharing_slots[k].fixed_fields)
            {
                const auto & [column, rows] = arguments[field.staged_position];
                for (size_t r = 0; r < records; ++r)
                    slot_rows[r] = rows[slot_records[r]];
                column->gatherSelectedIntoRows(
                    {slot_rows.data(), records}, {slot_fields.data(), records}, field.offset, /*null_map=*/ nullptr);
            }
        }
    }

    /// Open partition tails and shared counts use the same array of record addresses in
    /// different batches. Argument records always need addresses for the gather. Key-only and
    /// count records can skip the store, so dispatch those loops once per batch.
    template <typename RecordKey, typename Record, typename Append>
    ALWAYS_INLINE void appendRecords(
        AdaptiveAggregationProducer & producer, const Record & format, Sharing sharing, const Append & append)
    {
        auto * tails = producer.tryGetTails<RecordKey>();
        const bool track_tails = sharing == Sharing::Skipped && tails && tails->tracksRecords();
        const bool publish_counts = sharing == Sharing::PublishCounts;
        const auto positions = track_tails || publish_counts ? producer.misses.prepareRecordPositions() : std::span<char *>{};

        if constexpr (Record::with_arguments)
            append(format, positions.data());
        else if (positions.empty())
            append(format, std::false_type{}, nullptr);
        else
            append(format, std::true_type{}, positions.data());

        if (track_tails)
            tails->recordsWritten(format, positions);
        else if (publish_counts)
        {
            if constexpr (requires { format.multiplicityOffset(); })
                producer.session->combiner.publish(producer, positions, format.multiplicityOffset());
            else
                UNREACHABLE();
        }
    }
}

/// A count or key-only record of a fixed-width key has one size for the query. Read the inputs
/// through copies that the loop keeps in registers (see `PartitionedRecordBuffer::appendFixed`).
/// A count past `max_count` continues in further records of the key. Only the last can grow.
template <typename RecordKey, bool with_count>
AdaptiveStagedBytes AdaptiveAggregationProducer::appendFixedKeyRecords(
    const StagedFixedKeyRecord<RecordKey, with_count> & format, Sharing sharing)
{
    using Record = StagedFixedKeyRecord<RecordKey, with_count>;
    const size_t total = misses.size();
    const size_t bytes = format.bytesForKey(0, 0);
    const UInt64 * const record_hashes = misses.getHashes().data();
    const char * const record_keys = misses.getKeys().data();
    const AdaptivePartitionLayout record_layout = session->layout;
    const UInt32 * const counts = with_count ? misses.getMultiplicities().data() : nullptr;
    const auto write = [=](size_t i, char * record, UInt32 count) ALWAYS_INLINE
    {
        const char * key = record_keys + i * sizeof(RecordKey);
        memcpy(Record::writeHeader(record, 0, 0, count), key, sizeof(RecordKey));
        chassert(format.readKey(record, 0) == unalignedLoad<RecordKey>(key));
        chassert(format.bytes(record) == bytes);
    };

    size_t extra_records = 0;
    const auto append = [&]<bool with_positions>(const Record &, std::bool_constant<with_positions>, char ** positions)
    {
        partitions->appendFixed(
            total,
            bytes,
            adaptive_append_prefetch_distance,
            [record_hashes, record_layout](size_t i) ALWAYS_INLINE { return record_layout.partitionOf(record_hashes[i]); },
            [=](size_t i, char * record) ALWAYS_INLINE
            {
                write(i, record, with_count ? counts[i] : 0);
                if constexpr (with_positions)
                    positions[i] = record;
            },
            [counts](size_t i) ALWAYS_INLINE { return with_count && counts[i] > Record::max_count; },
            [&](size_t i, size_t partition)
            {
                if constexpr (with_count)
                {
                    char * record = nullptr;
                    for (UInt32 rest = counts[i]; rest;)
                    {
                        const UInt32 count = std::min(rest, Record::max_count);
                        record = partitions->append(partition, bytes);
                        write(i, record, count);
                        rest -= count;
                        if (rest)
                            ++extra_records;
                    }
                    if constexpr (with_positions)
                        positions[i] = record;
                }
            });
    };
    appendRecords<RecordKey>(*this, format, sharing, append);

    return {.key_bytes = (total + extra_records) * format.keyBytes(0), .record_bytes = (total + extra_records) * bytes};
}

/// Direct probes of a numeric column call the writer from `Producer.cpp`.
template AdaptiveStagedBytes AdaptiveAggregationProducer::appendFixedKeyRecords(const StagedFixedKeyRecord<UInt32, false> &, Sharing);
template AdaptiveStagedBytes AdaptiveAggregationProducer::appendFixedKeyRecords(const StagedFixedKeyRecord<UInt32, true> &, Sharing);
template AdaptiveStagedBytes AdaptiveAggregationProducer::appendFixedKeyRecords(const StagedFixedKeyRecord<UInt64, false> &, Sharing);
template AdaptiveStagedBytes AdaptiveAggregationProducer::appendFixedKeyRecords(const StagedFixedKeyRecord<UInt64, true> &, Sharing);

template <typename Method, typename State>
AdaptiveStagedBytes NO_INLINE Aggregator::appendDelayedRecords(
    const AggregateFunctionInstruction * aggregate_instructions,
    AdaptiveAggregationProducer & adaptive,
    State & local_find_state,
    Arena & scratch_pool) const
{
    using RecordKey = AdaptiveRecordKey<Method>;

    /// The writer reads the row of every slot of every record.
    adaptive.misses.fillSlotRows();
    const auto & misses = adaptive.misses;
    if (misses.empty())
        return {};

    auto sharing = Sharing::Skipped;
    if (auto * tails = adaptive.tryGetTails<RecordKey>())
    {
        tails->watchClosedBatch(misses);
        if constexpr (!adaptive_key_stages_bytes<RecordKey>)
        {
            sharing = adaptive.session->combiner.combine(adaptive, sizeof(RecordKey), adaptive_row_selection.get(), is_simple_count);
            if (sharing != Sharing::Skipped)
                tails->releaseRecords();
        }
    }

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

    /// The merge reads back the routing hash of a byte-staged key and the whole value of a fixed-width key from
    /// the bytes that the record stores. Every walk over the records, the rollback of a tail and the read-back
    /// of a spill step from a record to the next by the size that the format reads from the record.
    const auto check_record
        = [&](const auto & format, const char * record, [[maybe_unused]] size_t i, UInt64 hash, size_t bytes)
    {
        if constexpr (adaptive_key_stages_bytes<RecordKey>)
            chassert(format.routingHash(record, Method::Data::getBucketFromHash(hash)) == hash);
        else
            chassert(format.readKey(record, hash) == unalignedLoad<RecordKey>(staged_keys + i * sizeof(RecordKey)));
        chassert(format.bytes(record) == bytes);
    };

    size_t key_bytes = 0;
    size_t record_bytes = 0;

    const auto append_key_records = [&]<typename Record, bool with_positions>(
        const Record & format, std::bool_constant<with_positions>, char ** record_positions) ALWAYS_INLINE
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
            check_record(format, record, i, hash, bytes);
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

    const auto append_argument_records = [&]<typename Record>(const Record & format, char ** record_positions) ALWAYS_INLINE
    {
        const auto & argument_layout = *adaptive_argument_layout;
        /// The multiplicities of the batch, or null when every record of the batch stands for one row (see
        /// `AdaptiveMissBatch::hasMultiplicities`). A local of the loop, which it keeps in a register: what
        /// it reads through a reference it loads again after every store into a record.
        chassert(!misses.hasMultiplicities() || misses.getMultiplicities().size() == total);
        [[maybe_unused]] const UInt32 * const batch_multiplicities = misses.hasMultiplicities() ? misses.getMultiplicities().data() : nullptr;

        /// The arguments are staged in the form the drain rebuilds and the instructions consume (see
        /// `AdaptiveArgumentLayout::build`): the instructions' `arguments` (see `argumentColumnsByPosition`).
        /// They hold whole rows, unlike the `batch_arguments` that an `-Array` combinator unnests: the drain
        /// rebuilds the instructions from the staged rows and unnests them again. Building them again from the
        /// block's own columns would copy each such column once more, however few rows miss.
        const auto columns = argumentColumnsByPosition(aggregates_positions, aggregate_instructions);
        const StagedArgumentSources sources(argument_layout, misses, columns);
        const std::span<const StagedArgumentSource> arguments = sources.byPosition();
        StagedVariableArgumentsWriter variable_arguments(argument_layout, arguments);
        /// The divergence byte of each record, which names the sharing slots whose slot fields the record
        /// carries (see `AdaptiveArgumentLayout`), or null when no record carries any.
        const StagedSlotMask * const masks = sources.divergenceMasks();

        /// Where the fixed-size slot fields of the batch's diverged records start, and the indexes of those
        /// records.
        std::array<char *, adaptive_argument_staging_batch_rows> slot_field_rows{};
        std::array<UInt32, adaptive_argument_staging_batch_rows> diverged_records{};

        /// The gather reuses the record addresses when available. Otherwise it needs only one batch.
        std::array<char *, adaptive_argument_staging_batch_rows> batch_positions{};
        for (size_t batch_begin = 0; batch_begin < total; batch_begin += batch_positions.size())
        {
            char ** const positions = record_positions ? record_positions + batch_begin : batch_positions.data();
            const size_t batch_end = std::min(total, batch_begin + batch_positions.size());
            size_t batch_diverged = 0;
            for (size_t i = batch_begin; i < batch_end; ++i)
            {
                prefetch_append(i);
                const UInt64 hash = hashes[i];
                const size_t partition = layout.partitionOf(hash);
                const size_t key_size = key_size_of(i);
                StagedSlotMask record_mask = 0;
                if constexpr (Record::may_diverge)
                    record_mask = masks ? masks[i] : 0;

                StagedVariableArgumentsWriter::Measured variable_values;
                if constexpr (Record::with_variable_arguments)
                    variable_values = variable_arguments.measure(i, record_mask);

                const size_t fixed_slot_bytes = format.slots.fixedFieldBytes(record_mask);
                const size_t bytes = format.bytesFor(key_size, variable_values.bytes()) + fixed_slot_bytes;
                char * record = partitions.append(partition, bytes);
                positions[i - batch_begin] = record;
                format.slots.writeMask(record, record_mask);
                if (record_mask)
                {
                    slot_field_rows[batch_diverged] = format.slots.fixedFields(record, bytes, record_mask);
                    diverged_records[batch_diverged] = static_cast<UInt32>(i);
                    ++batch_diverged;
                }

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
                    [[maybe_unused]] const char * variable_values_end = variable_arguments.write(variable_values, key + stored_key_size);
                    /// The gather below writes the fixed-size slot fields.
                    chassert(variable_values_end + fixed_slot_bytes == record + bytes);
                }
                check_record(format, record, i, hash, bytes);

                key_bytes += stored_key_size;
                record_bytes += bytes;
            }

            const size_t batch_rows = batch_end - batch_begin;
            for (const auto & field : argument_layout.fixed_fields)
            {
                const auto & [column, rows] = arguments[field.position];
                column->gatherSelectedIntoRows(
                    {rows + batch_begin, batch_rows},
                    {positions, batch_rows},
                    field.offset,
                    /*null_map=*/ nullptr);
            }
            if constexpr (Record::may_diverge)
            {
                if (batch_diverged)
                    gatherFixedSlotFields(
                        argument_layout,
                        format.slots,
                        arguments,
                        masks,
                        {diverged_records.data(), batch_diverged},
                        {slot_field_rows.data(), batch_diverged});
            }
        }
    };

    const auto written = visitStagedRecordFormat<Method>(
        adaptive_argument_layout.get(),
        is_simple_count,
        adaptive_packed_key_bytes,
        has_nullable_keys,
        [&]<typename Record>(const Record & format) ALWAYS_INLINE -> AdaptiveStagedBytes
        {
            if constexpr (std::is_same_v<Record, StagedFixedKeyRecord<RecordKey, Record::with_count>>)
                return adaptive.appendFixedKeyRecords(format, sharing);
            else if constexpr (Record::with_arguments)
                appendRecords<RecordKey>(adaptive, format, sharing, append_argument_records);
            else
                appendRecords<RecordKey>(adaptive, format, sharing, append_key_records);

            return {.key_bytes = key_bytes, .record_bytes = record_bytes};
        });

    /// The kernel and the writer decide on keeping the key bytes from the same state, and every kept byte belongs to
    /// exactly one record, or to all the records of a constant key.
    chassert(!batch_keeps_key_bytes
        || misses.getKeys().size() == (keys_are_const ? key_size_of(0) : static_cast<size_t>(kept_key_bytes - staged_keys)));

    return written;
}

#define M(NAME) \
    template AdaptiveStagedBytes Aggregator::appendDelayedRecords< \
        std::decay_t<decltype(*std::declval<AggregatedDataVariants &>().NAME##_two_level)>, \
        typename std::decay_t<decltype(*std::declval<AggregatedDataVariants &>().NAME)>::StateNoCache>( \
        const AggregateFunctionInstruction *, \
        AdaptiveAggregationProducer &, \
        typename std::decay_t<decltype(*std::declval<AggregatedDataVariants &>().NAME)>::StateNoCache &, \
        Arena &) const;

APPLY_FOR_ADAPTIVE_VARIANTS(M)
#undef M

/// `executeFrozen` also instantiates the variants whose `ChunkedState` differs from `StateNoCache`.
#define M(NAME) \
    template AdaptiveStagedBytes Aggregator::appendDelayedRecords< \
        std::decay_t<decltype(*std::declval<AggregatedDataVariants &>().NAME##_two_level)>, \
        ColumnsHashing::ChunkedState<typename std::decay_t<decltype(*std::declval<AggregatedDataVariants &>().NAME)>::StateNoCache>>( \
        const AggregateFunctionInstruction *, \
        AdaptiveAggregationProducer &, \
        ColumnsHashing::ChunkedState<typename std::decay_t<decltype(*std::declval<AggregatedDataVariants &>().NAME)>::StateNoCache> &, \
        Arena &) const;

M(keys128)
M(keys128_void)
M(nullable_keys128)
M(nullable_keys128_void)
#undef M

}
