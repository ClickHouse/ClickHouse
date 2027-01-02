#pragma once

#include <bit>
#include <cstring>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include <base/PackedStringRef.h>
#include <base/defines.h>
#include <base/types.h>
#include <base/unaligned.h>
#include <Columns/ColumnString.h>
#include <Columns/IColumn.h>
#include <Common/Arena.h>
#include <Common/Exception.h>
#include <Common/HashTable/Hash.h>
#include <Common/HashTable/HashTableKeyHolder.h>
#include <Common/HashTable/KeysAndPackedString.h>
#include <Common/HashTable/NullableFixedKey.h>
#include <Common/memcpySmall.h>
#include <Core/Block_fwd.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/ColumnNumbers.h>
#include <DataTypes/IDataType.h>
#include <IO/ReadBufferFromMemory.h>
#include <Interpreters/AdaptiveAggregation/AdaptiveAggregation.h>
#include <Interpreters/AggregatedDataVariants.h>
#include <Interpreters/AggregationCommon.h>

/// The representation of the records the adaptive aggregation stages for its merge: their formats, the layout of
/// the aggregate arguments they carry, and the reconstruction of their keys. Producers write the records and the
/// merge reads them, so both sides follow the definitions here.

namespace DB
{

namespace ErrorCodes
{
    extern const int CORRUPTED_DATA;
}

/// The divergence byte of a record, which tells whose slot fields the record carries (see
/// `AdaptiveArgumentLayout::divergence_offset`): bit `k` stands for `AdaptiveArgumentLayout::sharing_slots[k]`.
/// It is unsigned, because it indexes the tables of the layout.
using StagedSlotMask = UInt8;

/// The most sharing slots of a layout, one per bit of the divergence byte.
inline constexpr size_t staged_max_sharing_slots = std::numeric_limits<StagedSlotMask>::digits;

/// The record layout of the aggregate arguments that general payloads stage, fixed for the query by the header.
/// Fixed-size arguments open the record at their offsets and use the `RowDataStore` representation: a
/// `Nullable` field is a null byte followed by the value. The drain rebuilds each of these arguments with
/// one `IColumn::gatherFromRows` over the records. Variable-size arguments follow the key, serialized one
/// after another in their layout order (see `StagedVariableArgumentsWriter`). A column read by several
/// aggregates is staged once. A single non-float numeric key that the records store as a fixed-width value shares
/// its key bytes with its argument.
///
/// A record of a row selection with several ordering groups keeps a row per group, its slots (see
/// `AdaptiveRowSelection`). The arguments of an aggregate come from one row of the record, so the slots whose
/// aggregates read a common column form a set with the columns that they read (see `ArgumentSets` in the
/// .cpp). The fields of a set's columns hold the row of its lowest slot, its base, and its other slots are
/// sharing slots. A column that no slot reads holds the record's source row, which the aggregates that read
/// it accept as any other. A record in which a sharing slot holds another row than its base also carries the
/// values of that slot's row in the columns the slot reads, its slot fields: a byte at `divergence_offset`
/// has a bit for each sharing slot whose slot fields the record carries (see `StagedRecordSlots`). The
/// variable-size slot fields follow the record's variable-size arguments, so that a reader walks all its
/// variable-size values in one pass, and the fixed-size ones end the record, both in the order of the
/// sharing slots. So the fields of every record give each aggregate one row of the record. The drain feeds
/// the slot aggregates, the aggregates of the sharing slots that read slot fields, the rows of their slots
/// from the slot fields of the records that carry them, before the fields (see
/// `Aggregator::executeStagedSlotArguments`). A slot aggregate selects the best row of its group, and the
/// row of the fields is no better and, on a tie, a later row, so it changes nothing. A column that every row
/// of a record repeats, the single non-float numeric key's or a compared aggregate's, joins no set and has no
/// slot fields.
///
/// For example, under `min(t), max(t), min(w), max(w)` slots 0 and 1 form a set with `t`, and slots 2 and 3
/// one with `w`. The field of `t` holds slot 0's row and the field of `w` slot 2's. A record carries the slot
/// field of `t` for slot 1 when its rows with the smallest and the largest `t` differ, and the slot field of
/// `w` for slot 3 only when its rows with the smallest and the largest `w` differ.
struct AdaptiveArgumentLayout
{
    /// The producers stage the normalized argument values (`LowCardinality` removed, constant, sparse and
    /// replicated columns read as full ones), so the layout follows the types without `LowCardinality`.
    /// `with_multiplicity` tells that a record may stand for several rows (see `multiplicity_offset`).
    /// `key_is_fixed_width` tells that the records store the key as a fixed-width value, not as its bytes.
    /// `aggregate_slots` gives the slot of each aggregate of an ordering group and `compared_aggregates` the
    /// aggregates whose arguments every row of a record repeats, both empty without a row selection. The
    /// caller guarantees that every aggregate of a slot selects the best row of its group, and that the slots
    /// are at most one more than `staged_max_sharing_slots`.
    static std::unique_ptr<const AdaptiveArgumentLayout> build(
        const Block & header,
        const ColumnNumbers & keys_positions,
        const ColumnNumbersList & aggregates_positions,
        bool with_multiplicity,
        bool key_is_fixed_width,
        std::span<const std::optional<size_t>> aggregate_slots,
        std::span<const size_t> compared_aggregates);

    struct FixedField
    {
        size_t position;
        DataTypePtr type;
        size_t offset;
        size_t size;
        /// The slot whose row the field holds.
        size_t slot = 0;
    };

    struct Field
    {
        size_t position;
        DataTypePtr type;
        /// The slot whose row the field holds.
        size_t slot = 0;
    };

    /// The value of the column at `position` in the row of a sharing slot, which the drain rebuilds as the
    /// argument at `staged_position` of the records that carry the slot's fields. A fixed-size one is at
    /// `offset` from the start of its slot's fixed-size slot fields, with the `size` and the representation of
    /// the column's fixed field.
    struct SlotField
    {
        size_t position;
        size_t staged_position;
        DataTypePtr type;
        size_t offset = 0;
        size_t size = 0;
    };

    /// An aggregate of a sharing slot that reads a column which the rows of a record do not all repeat (see
    /// above), and the positions of its arguments among the arguments that the drain rebuilds for the records
    /// that carry the slot's fields: the staged positions of its slot fields, and the header's positions of
    /// the columns that every row of a record repeats.
    struct SlotAggregate
    {
        size_t aggregate;
        ColumnNumbers positions;
    };

    /// A sharing slot, of a set whose base is `base`: its slot fields, one per column that an aggregate of the
    /// slot reads and that the rows of a record do not all repeat, of which the fixed-size ones take
    /// `fixed_bytes` bytes, and its slot aggregates. An aggregate of the slot that reads only repeated columns
    /// is no slot aggregate: it reads the row of its slot from the fields.
    struct SharingSlot
    {
        size_t slot;
        size_t base;
        VectorWithMemoryTracking<SlotField> fixed_fields{};
        VectorWithMemoryTracking<SlotField> variable_fields{};
        size_t fixed_bytes = 0;
        VectorWithMemoryTracking<SlotAggregate> aggregates{};
    };

    std::vector<FixedField> fixed_fields;
    std::vector<Field> variable_fields;
    /// The sharing slots in slot order, at most `staged_max_sharing_slots`: bit `k` of the divergence byte
    /// stands for `sharing_slots[k]`.
    VectorWithMemoryTracking<SharingSlot> sharing_slots;

    /// Each divergence mask gives the total size of the fixed-size slot fields at the end of the record
    /// and the number of variable-size slot fields. Without sharing slots, the only mask and both totals
    /// are zero. Keep the full byte count so `PartitionedRecordBuffer` can reject an oversized record.
    VectorWithMemoryTracking<size_t> fixed_slot_bytes_of_mask;
    VectorWithMemoryTracking<size_t> variable_slot_values_of_mask;

    /// When a record may stand for several rows, as the record of a row selection with a `count` among the
    /// selecting aggregates (see `AdaptiveRowSelection`): where it keeps that number, as a staged
    /// multiplicity (see `staged_multiplicity_max`) after the fixed-size arguments, which open the record.
    /// The argument formats read and write it (see `StagedRecordMultiplicity`).
    std::optional<size_t> multiplicity_offset;
    /// When the layout has slot fields: where a record keeps the byte that tells whose slot fields it carries,
    /// after the multiplicity (see `StagedRecordSlots`).
    std::optional<size_t> divergence_offset;
    /// Whether every variable-size argument and slot field, if any, is staged as a `String` (see
    /// `isStagedString`), so that a record's size follows from the lengths in it (see
    /// `StagedFixedKeyStringArgumentRecord` and `StagedByteKeyStringArgumentRecord`).
    bool variable_fields_are_strings = false;
    /// A single non-float numeric grouping key that the records store as a fixed-width value, used as an argument,
    /// is read from the key's bytes in the record.
    std::optional<Field> key_field;
    size_t fixed_bytes = 0;
    /// One past the highest argument position, a slot field's included, the size of the column vectors the
    /// positions index.
    size_t num_positions = 0;
};

/// String-like keys stage their bytes: a packed reference copied as a plain value would
/// carry a pointer into the source block, which is released once the block is consumed. The
/// staged form of both string kinds is the raw characters, and the drain rebuilds the table's
/// key from them, pointing into the record. A key of fixed-width values and a string stages the
/// packed values, in the bytes that the key columns fill, followed by the characters of the string.
template <typename Key>
constexpr bool adaptive_key_stages_bytes
    = std::is_same_v<Key, std::string_view> || std::is_same_v<Key, PackedStringRef> || is_keys_and_packed_string<Key>;

/// Whether `State` reads the bytes of its keys in place, from padded buffers that hold them while the
/// state lives (the block's columns, or a copy that the state owns): the bytes of a string key by
/// `getKeyBytes`, and the packed values and the string of a key of fixed-width values and a string by
/// `getKeyParts`.
template <typename State>
constexpr bool adaptive_state_reads_key_bytes_in_place = requires(const State & state) { state.getKeyBytes(size_t{}); }
    || requires(const State & state) { state.getKeyParts(size_t{}); };

/// Whether the kernel of `State` may keep the bytes of its missed string-like keys in the batch (see
/// `AdaptiveMissBatch`): a state that reads them in place never keeps them. The probe loop checks the
/// bound on the kept bytes only under this (see `FrozenTableProbe`): the check may stage the batch, a
/// call that the loops of the other states would carry for nothing.
template <typename RecordKey, typename State>
constexpr bool adaptive_misses_may_keep_key_bytes
    = adaptive_key_stages_bytes<RecordKey> && !adaptive_state_reads_key_bytes_in_place<State>;

/// Whether the kernel of `state` keeps the bytes of its missed string-like keys in the batch. A state whose key
/// views are block-stable, which the batch serialization of the serialized methods guarantees, returns the bytes
/// that the probe read. Any other state builds a key again for every read, which for the serialized methods means
/// serializing it a second time, so it keeps them. The states that never keep the bytes get `std::false_type`,
/// which stays a constant in the lambdas that capture it, so their probe loops and writer compile without the kept
/// bytes.
template <typename RecordKey, typename State>
auto ALWAYS_INLINE adaptiveMissesKeepKeyBytes(const State & state)
{
    if constexpr (adaptive_misses_may_keep_key_bytes<RecordKey, State>)
        return !state.keyViewsAreBlockStable();
    else
        return std::false_type{};
}

/// Records retain the key holder's width. A numeric table may widen a key for its cell layout,
/// but staging and rehashing need only the original value.
template <typename Method>
using AdaptiveKeyHolder = decltype(
    std::declval<typename Method::StateNoCache &>().getKeyHolder(0, std::declval<DB::Arena &>()));

template <typename Method>
using AdaptiveRecordKey = std::remove_cvref_t<decltype(keyHolderGetKey(std::declval<AdaptiveKeyHolder<Method> &>()))>;

/// Several aggregation methods share a record format. Its readers need only the key it returns.
template <typename Format>
using StagedRecordKey = decltype(std::declval<const Format &>().readKey(nullptr, 0));

/// Restores the routing hash for byte-staged keys. Fixed-width keys are cheap to hash again.
template <typename Format, typename Table>
UInt64 ALWAYS_INLINE stagedRecordHash(const Format & format, const Table & table, const char * record, size_t bucket)
{
    if constexpr (adaptive_key_stages_bytes<StagedRecordKey<Format>>)
        return format.routingHash(record, bucket);
    else
        return table.hash(format.readKey(record, 0));
}

/// The two-level bucket table of `Method`, into which the merge emplaces the staged keys. The staging and the merge
/// both take from it the form in which the records store the hash (see `AdaptiveStagedHash`), so they agree on it.
template <typename Method>
using AdaptiveBucketTable = typename Method::Data::Impl;

/// Reads a string key (`std::string_view` or `PackedStringRef`) back from its record. The key is rebuilt pointing into
/// the record, so a table holding it
/// needs the record until the table is converted or written: the merge frees a partition's records only after that,
/// and copies the keys of the records it reads back from a spill, whose blocks go before.
template <typename Key>
Key ALWAYS_INLINE readStagedKey(const char * key_pos, size_t key_size, size_t routing_hash)
{
    if constexpr (std::is_same_v<Key, std::string_view>)
    {
        return std::string_view(key_pos, key_size);
    }
    else
    {
        static_assert(std::is_same_v<Key, PackedStringRef>);
        /// The staged routing hash IS the packed key's cached content hash
        /// (`DefaultHash<PackedStringRef>` returns it), so the rebuild reuses it instead of
        /// re-hashing the key bytes; `build` consults the functor only for lengths that
        /// store a hash, which is exactly the range the staged hash was derived from.
        return PackedStringRef::build(key_pos, key_size, [routing_hash](const char *, size_t) { return static_cast<UInt32>(routing_hash); });
    }
}

/// A staged `UInt` is a number in a record that is nearly always small: the size of a byte-staged key or of a `String`
/// argument, or the count of a byte-staged key's count record. One byte holds a number below `staged_uint_escape`; a
/// larger one is that byte followed by the number as a `UInt32`. The `UInt32` holds every size, because the buffer
/// rejects a record whose chunk does not fit 32 bits (see `PartitionedRecordBuffer::append`), and every count, which
/// the staging keeps as a `UInt32`. A `VarUInt` takes a second byte from 128 on, which keys such as URLs often reach,
/// and its read needs a bound and a check of it for every byte; a staged `UInt` takes one comparison.
inline constexpr UInt8 staged_uint_escape = 255;

inline size_t ALWAYS_INLINE stagedUIntBytes(size_t value)
{
    return value < staged_uint_escape ? 1 : 1 + sizeof(UInt32);
}

/// Writes `value` at `to` and returns the position after it.
inline char * ALWAYS_INLINE writeStagedUInt(char * to, size_t value)
{
    chassert(value <= std::numeric_limits<UInt32>::max());
    if (value < staged_uint_escape)
    {
        *to = static_cast<char>(value);
        return to + 1;
    }
    *to = static_cast<char>(staged_uint_escape);
    unalignedStore<UInt32>(to + 1, static_cast<UInt32>(value));
    return to + 1 + sizeof(UInt32);
}

/// The spill reader supplies the end of the block. In-memory records and validated blocks need no checks.
inline void ALWAYS_INLINE checkStagedBytes(const char * pos, const char * end, size_t bytes)
{
    if (end && bytes > static_cast<size_t>(end - pos)) [[unlikely]]
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Truncated record in an adaptive aggregation spill block");
}

/// Reads the staged `UInt` at `from` and moves `from` past it.
inline size_t ALWAYS_INLINE readStagedUInt(const char *& from, const char * end = nullptr)
{
    checkStagedBytes(from, end, 1);
    const auto first = static_cast<UInt8>(*from);
    ++from;
    if (first < staged_uint_escape) [[likely]]
        return first;

    checkStagedBytes(from, end, sizeof(UInt32));
    const size_t value = unalignedLoad<UInt32>(from);
    from += sizeof(UInt32);
    return value;
}

/// Adds `delta` to the staged `UInt` at `pos` when the sum keeps the stored width: below `staged_uint_escape`
/// in one byte, at most the `UInt32` maximum after the escape. Returns whether it did. A written record
/// cannot widen a field, because its other fields follow it. For example, a count of 250 in one byte takes 4
/// more rows but not 5.
inline bool ALWAYS_INLINE addToStagedUInt(char * pos, size_t delta)
{
    const auto first = static_cast<UInt8>(*pos);
    if (first < staged_uint_escape)
    {
        if (delta >= staged_uint_escape - first)
            return false;
        *pos = static_cast<char>(first + delta);
        return true;
    }
    const size_t value = unalignedLoad<UInt32>(pos + 1);
    if (delta > std::numeric_limits<UInt32>::max() - value)
        return false;
    unalignedStore<UInt32>(pos + 1, static_cast<UInt32>(value + delta));
    return true;
}

/// A staged multiplicity is the number of rows that an argument record stands for, when the records of the
/// aggregation carry one (see `AdaptiveArgumentLayout::multiplicity_offset`). It takes one byte, because
/// every record of the query carries it, also when no rows combine. So a record stands for at most this many
/// rows, and further rows of its key take further records, as with the count of a fixed-width key's count
/// record (see `StagedFixedKeyRecord`).
inline constexpr UInt32 staged_multiplicity_max = std::numeric_limits<UInt8>::max();

/// Whether a record that stands for `multiplicity` rows takes `rows` more. The caller guarantees that `rows`
/// is at most `staged_multiplicity_max`.
inline bool ALWAYS_INLINE stagedMultiplicityTakes(UInt32 multiplicity, UInt32 rows)
{
    return multiplicity <= staged_multiplicity_max - rows;
}

inline UInt32 ALWAYS_INLINE readStagedMultiplicity(const char * pos)
{
    return static_cast<UInt8>(*pos);
}

inline void ALWAYS_INLINE writeStagedMultiplicity(char * pos, UInt32 rows)
{
    chassert(rows <= staged_multiplicity_max);
    *pos = static_cast<char>(rows);
}

/// Adds `rows` to the staged multiplicity at `pos` while the record takes them, and returns whether it did.
inline bool ALWAYS_INLINE addToStagedMultiplicity(char * pos, UInt32 rows)
{
    const UInt32 multiplicity = readStagedMultiplicity(pos);
    if (!stagedMultiplicityTakes(multiplicity, rows))
        return false;
    writeStagedMultiplicity(pos, multiplicity + rows);
    return true;
}

/// A staged `String` argument: its length as a staged `UInt` and the bytes, copied straight from and to the column
/// without its serialization's virtual calls.
inline size_t ALWAYS_INLINE stagedStringBytes(std::string_view value)
{
    return stagedUIntBytes(value.size()) + value.size();
}

/// Writes a staged `String` at `to` and returns the position after it.
inline char * ALWAYS_INLINE writeStagedString(char * to, std::string_view value)
{
    char * bytes = writeStagedUInt(to, value.size());
    memcpy(bytes, value.data(), value.size());
    return bytes + value.size();
}

/// Reads the staged `String` at `from` and moves `from` past it.
inline std::string_view ALWAYS_INLINE readStagedString(const char *& from, const char * end = nullptr)
{
    const size_t size = readStagedUInt(from, end);
    checkStagedBytes(from, end, size);
    const std::string_view value(from, size);
    from += size;
    return value;
}

/// Copies the bytes of a string-like key into a staged record from a buffer that keeps padding past them: the
/// block's key column, or the bytes that the batch of misses kept. The overflow-tolerant small copy reads and
/// writes up to 15 bytes past the end. The records are appended in increasing byte order with every chunk
/// ending in unused padding, so the scribble lands in space that the next append overwrites or that no record
/// uses.
inline void ALWAYS_INLINE copyPaddedKeyBytes(const char * data, size_t size, char * staged)
{
    if (size <= 64)
        memcpySmallAllowReadWriteOverflow15(staged, data, size);
    else
        memcpy(staged, data, size);
}

/// Whether a variable-size argument of type `type` is staged by `writeStagedString` rather than in its
/// column's serialization. The writer, the drain and the choice of the record format all decide by it, so
/// they agree on the encoding of every field.
inline bool isStagedString(const DataTypePtr & type)
{
    return isString(type);
}

/// The merge reuses the routing hash of a byte-staged key to avoid hashing the key bytes again.
/// Every record in a partition has the same bits 24..31 of the hash, the bucket number (see
/// `AdaptivePartitionLayout`). The record stores the other three bytes of a 32-bit hash or seven
/// bytes of a 64-bit hash. Rotating by 32 bits puts the bucket byte last in little-endian order
/// for both widths. It leaves a 32-bit hash unchanged and swaps the halves of a 64-bit hash.
///
/// The caller writes at least one byte after the hash, even for an empty key. That field overwrites
/// the bucket byte of the full-width store. The reader replaces it with the partition's bucket.
template <typename T>
struct StagedHash
{
    static_assert(ADAPTIVE_AGGREGATION_NUM_BUCKETS == 256);
    static constexpr size_t bytes = sizeof(T) - 1;

    static void write(char * pos, UInt64 hash)
    {
        unalignedStoreLittleEndian<T>(pos, std::rotl(static_cast<T>(hash), 32));
    }

    static T read(const char * pos, size_t bucket)
    {
        constexpr size_t shift = bytes * 8;
        constexpr T mask = (T{1} << shift) - 1;
        const T stored = unalignedLoadLittleEndian<T>(pos) & mask;
        return std::rotr(stored | (static_cast<T>(bucket) << shift), 32);
    }

    static UInt64 restore(T hash, std::string_view) { return hash; }
};

/// `CRC32Hash`: the CRC repeats in the high half for a key of at least 8 bytes.
struct StagedCRC32Hash : StagedHash<UInt32>
{
    static UInt64 restore(UInt32 stored, std::string_view key)
    {
        return key.size() >= 8 ? (UInt64{stored} << 32) | stored : stored;
    }
};

/// `StringHashTableHash`, the hash of `StringHashTable`: a key of up to 24 bytes that does not end with a zero byte
/// takes the 32-bit CRC of its fixed-size form, and the other keys take `CRC32Hash` (see
/// `StringHashTable::dispatchOnKeyClass`).
struct StagedStringHashTableHash : StagedHash<UInt32>
{
    static UInt64 restore(UInt32 stored, std::string_view key)
    {
        const size_t size = key.size();
        const bool repeated = size >= 8 && (size > 24 || key[size - 1] == 0);
        return repeated ? (UInt64{stored} << 32) | stored : stored;
    }
};

namespace staged_records_detail
{
    template <typename Key, typename Table>
    auto stagedHashOf()
    {
        /// A packed string has a 32-bit content hash. On platforms with a CRC instruction, `StringViewHash`
        /// uses `CRC32Hash`, whose upper half follows from the key. Other hashes need all 64 bits.
        constexpr bool crc = std::is_base_of_v<CRC32Hash, StringViewHash>;
        if constexpr (std::is_same_v<Key, PackedStringRef> && std::is_base_of_v<DefaultHash<PackedStringRef>, Table>)
            return StagedHash<UInt32>{};
        else if constexpr (std::is_same_v<Key, std::string_view> && crc && requires(Table & table) { table.emptyStringSlot(); })
            return StagedStringHashTableHash{};
        else if constexpr (std::is_same_v<Key, std::string_view> && crc && std::is_base_of_v<CRC32Hash, Table>)
            return StagedCRC32Hash{};
        else
            return StagedHash<UInt64>{};
    }
}

/// The form in which the records of `Method`'s byte-staged keys store their hash.
template <typename Method>
using AdaptiveStagedHash = decltype(staged_records_detail::stagedHashOf<AdaptiveRecordKey<Method>, AdaptiveBucketTable<Method>>());

/// The bytes of a fixed-width key that its records store. A key packed from several columns fills only its first
/// `bytes`, its columns' values and the null flags of nullable ones, and leaves the rest zero in either byte order (see
/// `packFixed`), so the records keep those bytes and the reader zeroes the rest again. Any other fixed-width key stores
/// all its bytes.
template <typename Key>
struct StagedFixedKey
{
    explicit StagedFixedKey(size_t bytes_)
        : bytes(bytes_)
    {
        chassert(bytes > 0 && bytes <= sizeof(Key));
        memset(&mask, 0, sizeof(mask));
        memset(&mask, 0xFF, bytes);
    }

    /// Reads the key at `pos`, loading `sizeof(Key)` bytes: past the stored ones it reads what follows them, which ends
    /// in padding both in a chunk and in a block of records read back from a spill (a `PaddedPODArray`).
    Key ALWAYS_INLINE read(const char * pos) const { return static_cast<Key>(unalignedLoad<Key>(pos) & mask); }

    size_t bytes;
    Key mask;
};

/// Records store the narrow form of a `NullableFixedKey` and, in the byte after it, `has_null`.
template <typename Narrow>
struct StagedFixedKey<NullableFixedKey<Narrow>>
{
    explicit StagedFixedKey(size_t bytes_)
        : bytes(bytes_)
    {
        chassert(bytes == sizeof(Narrow) + 1);
    }

    NullableFixedKey<Narrow> ALWAYS_INLINE read(const char * pos) const
    {
        return {unalignedLoad<Narrow>(pos), static_cast<UInt8>(pos[sizeof(Narrow)])};
    }

    size_t bytes;
};

/// The stored width of `Method`'s fixed-width keys (see `StagedFixedKey`), where `packed_key_bytes` is the
/// sum of the sizes of the key columns and `has_nullable_keys` tells whether one of them is nullable.
/// `AggregationMethodKeysFixed` packs its keys, and the method is chosen only where they fit in its key
/// together with their null flags. The methods of fixed-width keys and one `String` key pack the fixed-width
/// part of their keys, followed by a byte of null flags when a key is nullable (see `KeysAndPackedString`),
/// and the size of the string key counts as 0 in the sum.
template <typename Method>
size_t stagedFixedKeyBytes(size_t packed_key_bytes, bool has_nullable_keys)
{
    using Key = AdaptiveRecordKey<Method>;
    if constexpr (is_nullable_fixed_key<Key>)
        return sizeof(Key::narrow) + 1;
    else if constexpr (requires { Method::has_nullable_keys; })
        return packed_key_bytes + (Method::has_nullable_keys ? std::tuple_size_v<KeysNullMap<Key>> : 0);
    else if constexpr (is_keys_and_packed_string<Key>)
        return packed_key_bytes + (has_nullable_keys ? keys_and_packed_string_null_flags_bytes : 0);
    else
        return sizeof(Key);
}

/// The staged record formats. A record never straddles two chunks, and nothing in it points outside the record, so a
/// chunk can go to disk and come back byte for byte. Fields are read and written unaligned, and records follow each
/// other without padding. The fixed-size aggregate arguments open an argument record at the offsets of
/// `AdaptiveArgumentLayout`, so each lies at one offset in all the records of the query, from which the drain rebuilds
/// it with one `IColumn::gatherFromRows`.
///
/// A record of a fixed-width key stores no hash: the merge rehashes the key in a few instructions, which costs less
/// than the bytes of a hash in a record of a dozen or two, written by the staging, read by the merge, and written to
/// disk and read back by a spill. A record of a byte-staged key stores the hash in the form of its `Hash` (see
/// `AdaptiveStagedHash`) and the size of the key as a staged `UInt`. A record of a key of fixed-width values and a
/// string stores a hash only for a non-empty string, and the size of the string instead of that of the key.
///
/// Every format offers the readers the same interface: `bytes(record)`, the size of the record;
/// `key(record)`, the position and the size of its stored key; `readKey(record, hash)`, the key as the table
/// takes it. A byte-staged key also has `routingHash(record, bucket)`, which restores the key's hash.
/// A count format also has `count(record)`; `max_count`, the largest count of one record; and
/// `addToCount(record, rows)`, which grows the count of a written record while the count keeps its stored
/// width (see `AdaptivePartitionTails`), and returns whether it did. An argument format tells with
/// `with_multiplicity` whether it reads the number of rows that its records stand for (see
/// `StagedRecordMultiplicity`). The writer reserves the size that `bytesForKey(key_size, count)`
/// (key formats) or `bytesFor` (argument formats) gives and fills the record from `writeHeader(record, hash,
/// key_size, ...)`, whose last argument is the count of a count record or the size of an argument record. It
/// returns the position where the writer stores the `keyBytes(key_size)` bytes of the key. The formats of a
/// fixed-width key ignore `key_size`: they know the stored width. The formats of a key of fixed-width values
/// and a string take as `key_size` the size that the producer counts, `sizeof(Keys)` plus the size of the
/// string. They write the key themselves, with `writeKey(to, keys, str)`, because they keep only the filled
/// bytes of the packed values, and tell the prefetch of the merge the sub-table of a key with
/// `hasString(record)` (see `StagedKeysAndPackedStringKey`). An argument format with
/// `with_variable_arguments` may hold variable-size arguments after the key; the others hold none, so the
/// writer compiles their loop without the code for them. An argument format with `fixed_width_key` stores the
/// key's `fixed_key.bytes` at `key_offset` in every record, from which the drain rebuilds a key that is also
/// an argument (see `AdaptiveArgumentLayout::key_field`). An argument format tells with its `slots` whether a
/// record carries slot fields: the writer adds the sizes of the variable-size ones to the variable-size bytes
/// that `bytesFor` takes, reserves the fixed-size ones past the size it gives, and `bytes` counts them all
/// (see `StagedRecordSlots`).

/// Count and key-only records of a byte-staged key: {hash, [count,] key size, key}. The count is the rows of
/// one producer that combined into the record (see `AdaptivePartitionTails`), stored as a staged `UInt`, so
/// the misses of a key that combine before the record is written take one record whatever their count:
/// splitting a large count into several records would copy a key of any length into each of them.
template <typename Key, typename Hash, bool with_count_>
struct StagedByteKeyRecord
{
    static constexpr bool with_count = with_count_;
    static constexpr bool with_arguments = false;
    static constexpr UInt32 max_count = std::numeric_limits<UInt32>::max();
    static constexpr size_t count_offset = Hash::bytes;

    static size_t bytesForKey(size_t key_size, UInt32 count)
    {
        return count_offset + (with_count ? stagedUIntBytes(count) : 0) + stagedUIntBytes(key_size) + key_size;
    }

    static size_t keyBytes(size_t key_size) { return key_size; }

    static char * writeHeader(char * record, UInt64 routing_hash, size_t key_size, UInt32 count)
    {
        Hash::write(record, routing_hash);
        char * pos = record + count_offset;
        if constexpr (with_count)
            pos = writeStagedUInt(pos, count);
        return writeStagedUInt(pos, key_size);
    }

    static std::pair<const char *, size_t> key(const char * record, const char * end = nullptr)
    {
        checkStagedBytes(record, end, count_offset);
        const char * pos = record + count_offset;

        /// The count precedes the size of the key.
        if constexpr (with_count)
            readStagedUInt(pos, end);
        const size_t size = readStagedUInt(pos, end);
        checkStagedBytes(pos, end, size);
        return {pos, size};
    }

    static size_t ALWAYS_INLINE bytes(const char * record, const char * end = nullptr)
    {
        const auto [pos, size] = key(record, end);
        return static_cast<size_t>(pos + size - record);
    }

    static UInt64 routingHash(const char * record, size_t bucket)
    {
        const auto [pos, size] = key(record);
        return Hash::restore(Hash::read(record, bucket), std::string_view(pos, size));
    }

    static Key readKey(const char * record, UInt64 routing_hash)
    {
        const auto [pos, size] = key(record);
        return readStagedKey<Key>(pos, size, routing_hash);
    }

    static UInt32 count(const char * record) requires with_count
    {
        const char * pos = record + count_offset;
        return static_cast<UInt32>(readStagedUInt(pos));
    }

    static bool addToCount(char * record, UInt32 rows) requires with_count
    {
        return addToStagedUInt(record + count_offset, rows);
    }
};

/// The staged form of a key of fixed-width values and a string (`KeysAndPackedString`, the key of `Table`),
/// at the record's `offset`: {lead, [hash,] [string size,] packed values, string}. The lead is a staged
/// `UInt`. In a count record it holds the count, as in `StagedByteKeyRecord`, above a low bit that tells
/// whether the string is non-empty, and the size of a non-empty string follows the hash as a staged `UInt`.
/// In any other record the lead is the size of the string. Only a non-empty string stores a hash (see
/// `StagedHash`). A key with an empty string, the common form of a missing value, is hashed by its packed
/// values alone (see `KeysAndPackedStringHashTable::hash`), which the readers hash again in a few
/// instructions. The packed values take the bytes that the key columns fill (see `StagedFixedKey`), followed
/// by the string. So a count record with an empty string and a count below 128 takes one byte more than its
/// key columns. The writer passes `key_size`, the size of the key as the producer counts it: `sizeof(Keys)`
/// plus the size of the string.
template <typename Table, bool with_count>
struct StagedKeysAndPackedStringKey
{
    using Key = typename Table::Key;
    using Keys = decltype(Key::keys);

    StagedKeysAndPackedStringKey(size_t offset_, size_t key_bytes)
        : offset(offset_)
        , fixed_key(key_bytes)
    {
    }

    /// The fields of a record that the key reads.
    struct Fields
    {
        /// The packed values, followed by the string.
        const char * key = nullptr;
        size_t string_size = 0;

        /// Only a non-empty string has a stored hash.
        const char * hash = nullptr;

        /// The count of a count record.
        UInt32 count = 0;
    };

    /// The bytes of a record from its start to the end of its key, with `count` rows for a count record and 0 for
    /// the others.
    [[nodiscard]] size_t bytesUpToKeyEnd(size_t key_size, UInt32 count) const
    {
        const size_t string_size = stringSize(key_size);
        size_t bytes = offset + stagedUIntBytes(lead(count, string_size)) + fixed_key.bytes + string_size;
        if (string_size)
            bytes += StagedHash<UInt32>::bytes + (with_count ? stagedUIntBytes(string_size) : 0);
        return bytes;
    }

    [[nodiscard]] size_t keyBytes(size_t key_size) const { return fixed_key.bytes + stringSize(key_size); }

    /// Writes the fields before the stored key and returns where the key goes.
    char * writeHeader(char * record, UInt64 routing_hash, size_t key_size, UInt32 count) const
    {
        const size_t string_size = stringSize(key_size);
        char * pos = writeStagedUInt(record + offset, lead(count, string_size));
        if (!string_size)
            return pos;
        chassert(routing_hash <= std::numeric_limits<UInt32>::max());
        StagedHash<UInt32>::write(pos, routing_hash);
        pos += StagedHash<UInt32>::bytes;
        if constexpr (with_count)
            pos = writeStagedUInt(pos, string_size);
        return pos;
    }

    /// Writes the key at `to`, where `writeHeader` returned: the packed values in their stored width,
    /// followed by the string. The store writes all `sizeof(Keys)` bytes of the packed values, which are zero
    /// past the stored width, and the string overwrites them. Those past the key land where the record's later
    /// fields, the next record or the padding of the chunk go, as the overflow of `copyPaddedKeyBytes` does.
    /// The caller writes the later fields of the record after the key, and guarantees that `str` keeps padding
    /// past its bytes, as the buffers of a column do.
    void ALWAYS_INLINE writeKey(char * to, Keys keys, std::string_view str) const
    {
        unalignedStore<Keys>(to, keys);
        copyPaddedKeyBytes(str.data(), str.size(), to + fixed_key.bytes);
    }

    Fields ALWAYS_INLINE read(const char * record, const char * end = nullptr) const
    {
        Fields fields;
        checkStagedBytes(record, end, offset);
        const char * pos = record + offset;
        const size_t lead_value = readStagedUInt(pos, end);
        if constexpr (with_count)
            fields.count = static_cast<UInt32>(lead_value >> 1);
        else
            fields.string_size = lead_value;
        if (leadHasString(lead_value))
        {
            checkStagedBytes(pos, end, StagedHash<UInt32>::bytes);
            fields.hash = pos;
            pos += StagedHash<UInt32>::bytes;
            if constexpr (with_count)
                fields.string_size = readStagedUInt(pos, end);
        }
        fields.key = pos;
        return fields;
    }

    std::pair<const char *, size_t> key(const char * record, const char * end = nullptr) const
    {
        const Fields fields = read(record, end);
        const size_t size = fixed_key.bytes + fields.string_size;
        checkStagedBytes(fields.key, end, size);
        return {fields.key, size};
    }

    UInt64 routingHash(const char * record, size_t bucket) const
    {
        const Fields fields = read(record);
        if (fields.string_size)
            return StagedHash<UInt32>::read(fields.hash, bucket);
        return Table::hash(Key::withEmptyString(fixed_key.read(fields.key)));
    }

    /// Rebuilds the key pointing into the record. `build` calls the functor only for the keys whose hash it
    /// stores (see `KeysAndPackedString`), which is then the routing hash.
    Key readKey(const char * record, UInt64 routing_hash) const
    {
        const Fields fields = read(record);
        return Key::build(
            fixed_key.read(fields.key),
            fields.key + fixed_key.bytes,
            fields.string_size,
            [routing_hash](const char *, size_t) { return static_cast<UInt32>(routing_hash); });
    }

    bool hasString(const char * record) const
    {
        const char * pos = record + offset;
        return leadHasString(readStagedUInt(pos));
    }

    /// Adds `rows` to the count of a written count record whose lead is at `lead_pos`, while the lead keeps
    /// its stored width (see `addToStagedUInt`), and returns whether it did. The count lies above the flag of
    /// the string, which the sum leaves as it is.
    static bool addToCount(char * lead_pos, UInt32 rows) requires with_count
    {
        return addToStagedUInt(lead_pos, size_t{rows} << 1);
    }

private:
    /// The size of the string of a key that the producer counts as `key_size` bytes: `sizeof(Keys)` plus the string.
    static size_t stringSize(size_t key_size)
    {
        chassert(key_size >= sizeof(Keys));
        return key_size - sizeof(Keys);
    }

    static size_t lead(UInt32 count, size_t string_size)
    {
        if constexpr (with_count)
            return (size_t{count} << 1) | (string_size != 0);
        else
            return string_size;
    }

    /// Whether the string is non-empty, from the lead that `lead` made.
    static bool leadHasString(size_t lead_value)
    {
        if constexpr (with_count)
            return lead_value & 1;
        else
            return lead_value != 0;
    }

    const size_t offset;
    const StagedFixedKey<Keys> fixed_key;
};

/// Count and key-only records of a key of fixed-width values and a string, whose bucket table is `Table`: the
/// key alone, as `StagedKeysAndPackedStringKey` stores it.
template <typename Table, bool with_count_>
struct StagedKeysAndPackedStringRecord
{
    using Key = typename Table::Key;
    using Keys = decltype(Key::keys);

    static constexpr bool with_count = with_count_;
    static constexpr bool with_arguments = false;
    /// The count takes the bits of the lead above the flag.
    static constexpr UInt32 max_count = std::numeric_limits<UInt32>::max() >> 1;

    explicit StagedKeysAndPackedStringRecord(size_t key_bytes)
        : key_layout(0, key_bytes)
    {
    }

    [[nodiscard]] size_t bytesForKey(size_t key_size, UInt32 count) const { return key_layout.bytesUpToKeyEnd(key_size, count); }

    [[nodiscard]] size_t keyBytes(size_t key_size) const { return key_layout.keyBytes(key_size); }

    char * writeHeader(char * record, UInt64 routing_hash, size_t key_size, UInt32 count) const
    {
        chassert(count <= max_count);
        return key_layout.writeHeader(record, routing_hash, key_size, count);
    }

    void writeKey(char * to, Keys keys, std::string_view str) const { key_layout.writeKey(to, keys, str); }

    std::pair<const char *, size_t> key(const char * record, const char * end = nullptr) const { return key_layout.key(record, end); }

    size_t ALWAYS_INLINE bytes(const char * record, const char * end = nullptr) const
    {
        const auto [pos, size] = key(record, end);
        return static_cast<size_t>(pos + size - record);
    }

    UInt64 routingHash(const char * record, size_t bucket) const { return key_layout.routingHash(record, bucket); }

    Key readKey(const char * record, UInt64 routing_hash) const { return key_layout.readKey(record, routing_hash); }

    bool hasString(const char * record) const { return key_layout.hasString(record); }

    UInt32 count(const char * record) const requires with_count { return key_layout.read(record).count; }

    /// The key opens the record, so the lead of the key is the record's first field.
    static bool addToCount(char * record, UInt32 rows) requires with_count
    {
        return StagedKeysAndPackedStringKey<Table, with_count>::addToCount(record, rows);
    }

    const StagedKeysAndPackedStringKey<Table, with_count> key_layout;
};

/// How an argument format holds the multiplicity of its records, the number of rows that a record of a row
/// selection stands for (see `AdaptiveArgumentLayout::multiplicity_offset`): in no record, in every record,
/// or as the layout says, which every read then checks (see `visitStagedRecordFormat`).
enum class StagedMultiplicity
{
    none,
    every_record,
    from_layout,
};

/// The multiplicity of the records of an argument format, which every argument format derives from: whether
/// the format reads the multiplicity of a record (`with_multiplicity`), and when it does, its reading and,
/// for a format whose every record carries one, its writing, as a staged multiplicity at
/// `AdaptiveArgumentLayout::multiplicity_offset`. The offset is one for all the records of the query, because
/// the fixed-size arguments before it have one size.
template <StagedMultiplicity>
struct StagedRecordMultiplicity;

template <>
struct StagedRecordMultiplicity<StagedMultiplicity::none>
{
    static constexpr bool with_multiplicity = false;

    explicit StagedRecordMultiplicity(const AdaptiveArgumentLayout &) { }
};

template <>
struct StagedRecordMultiplicity<StagedMultiplicity::every_record>
{
    static constexpr bool with_multiplicity = true;

    explicit StagedRecordMultiplicity(const AdaptiveArgumentLayout & layout)
        : multiplicity_offset(*layout.multiplicity_offset)
    {
    }

    /// Where the record keeps its multiplicity: the tail of a partition grows a written record there (see
    /// `AdaptivePartitionTails`).
    [[nodiscard]] char * multiplicityPosition(char * record) const { return record + multiplicity_offset; }
    [[nodiscard]] UInt32 multiplicity(const char * record) const { return readStagedMultiplicity(record + multiplicity_offset); }
    void writeMultiplicity(char * record, UInt32 rows) const { writeStagedMultiplicity(record + multiplicity_offset, rows); }

    const size_t multiplicity_offset;
};

/// The multiplicity as the layout has it, which every read checks: the record of a layout without one stands
/// for one row.
template <>
struct StagedRecordMultiplicity<StagedMultiplicity::from_layout>
{
    static constexpr bool with_multiplicity = true;

    explicit StagedRecordMultiplicity(const AdaptiveArgumentLayout & layout)
        : multiplicity_offset(layout.multiplicity_offset)
    {
    }

    [[nodiscard]] UInt32 multiplicity(const char * record) const
    {
        return multiplicity_offset ? readStagedMultiplicity(record + *multiplicity_offset) : 1;
    }

    const std::optional<size_t> multiplicity_offset;
};

/// The slot fields of the records of an argument format (see `AdaptiveArgumentLayout::sharing_slots`), which
/// a record carries for the sharing slots whose row differs from their base's: which slots, and where their
/// fields lie. A layout without sharing slots takes `NoStagedRecordSlots` instead, so the loops over its
/// records test nothing for them (see `visitStagedRecordFormat`).
struct StagedRecordSlots
{
    static constexpr bool may_diverge = true;

    explicit StagedRecordSlots(const AdaptiveArgumentLayout & layout)
        : divergence_offset(layout.divergence_offset)
        , masks(layout.fixed_slot_bytes_of_mask.size())
        , fixed_bytes_of_mask(layout.fixed_slot_bytes_of_mask.data())
        , variable_values_of_mask(layout.variable_slot_values_of_mask.data())
    {
    }

    /// The divergence byte of the record, 0 when it carries no slot fields.
    [[nodiscard]] StagedSlotMask ALWAYS_INLINE mask(const char * record, const char * block_end = nullptr) const
    {
        const StagedSlotMask record_mask = divergence_offset ? static_cast<StagedSlotMask>(record[*divergence_offset]) : 0;
        if (block_end && record_mask >= masks) [[unlikely]]
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Invalid divergence byte in an adaptive aggregation spill block");
        return record_mask;
    }

    void ALWAYS_INLINE writeMask(char * record, StagedSlotMask record_mask) const
    {
        if (divergence_offset)
            record[*divergence_offset] = static_cast<char>(record_mask);
    }

    /// The bytes of the fixed-size slot fields of a record whose divergence byte is `record_mask`.
    [[nodiscard]] size_t ALWAYS_INLINE fixedFieldBytes(StagedSlotMask record_mask) const { return fixed_bytes_of_mask[record_mask]; }

    /// The fixed-size slot fields of `record`, a record of `record_bytes` bytes whose divergence byte is
    /// `record_mask`. They end the record.
    [[nodiscard]] char * ALWAYS_INLINE fixedFields(char * record, size_t record_bytes, StagedSlotMask record_mask) const
    {
        return record + record_bytes - fixedFieldBytes(record_mask);
    }

    [[nodiscard]] const char * ALWAYS_INLINE fixedFields(const char * record, size_t record_bytes, StagedSlotMask record_mask) const
    {
        return record + record_bytes - fixedFieldBytes(record_mask);
    }

    /// Where the fixed-size slot fields of sharing slot `k` start among the fixed-size slot fields of a record
    /// whose divergence byte `record_mask` names the slot. They follow those of the slots before `k`, because
    /// the fixed-size slot fields of a record are in the order of the sharing slots.
    [[nodiscard]] size_t ALWAYS_INLINE fixedFieldsOffset(StagedSlotMask record_mask, size_t k) const
    {
        return fixed_bytes_of_mask[record_mask & ((1U << k) - 1)];
    }

    /// The end of the record whose other parts end at `end`: past the slot fields that it carries, the
    /// variable-size ones, which `StagedVariableArgumentsWriter` writes after the record's own, and then the
    /// fixed-size ones. The caller guarantees that the variable-size slot fields are `String`s, as in a
    /// format without a stored record size.
    [[nodiscard]] const char * ALWAYS_INLINE end(const char * record, const char * end, const char * block_end = nullptr) const
    {
        const StagedSlotMask record_mask = mask(record, block_end);
        if (!record_mask)
            return end;
        for (size_t i = 0; i < variable_values_of_mask[record_mask]; ++i)
            readStagedString(end, block_end);
        checkStagedBytes(end, block_end, fixed_bytes_of_mask[record_mask]);
        return end + fixed_bytes_of_mask[record_mask];
    }

    const std::optional<size_t> divergence_offset;
    /// The number of entries of each table.
    const size_t masks;
    /// The tables of the layout (see `AdaptiveArgumentLayout::fixed_slot_bytes_of_mask`), which outlives
    /// the format.
    const size_t * const fixed_bytes_of_mask;
    const size_t * const variable_values_of_mask;
};

/// The slots of a layout without sharing slots (see `StagedRecordSlots`): no record carries slot fields, and
/// the loops over the records know it at compile time, so they test nothing per record.
struct NoStagedRecordSlots
{
    static constexpr bool may_diverge = false;

    explicit NoStagedRecordSlots(const AdaptiveArgumentLayout & layout) { chassert(!layout.divergence_offset); }

    [[nodiscard]] static constexpr StagedSlotMask mask(const char *, const char * = nullptr) { return 0; }
    static void writeMask(char *, StagedSlotMask) { }
    [[nodiscard]] static constexpr size_t fixedFieldBytes(StagedSlotMask) { return 0; }
    [[nodiscard]] static char * fixedFields(char * record, size_t record_bytes, StagedSlotMask) { return record + record_bytes; }
    [[nodiscard]] static const char * fixedFields(const char * record, size_t record_bytes, StagedSlotMask)
    {
        return record + record_bytes;
    }
    [[nodiscard]] static constexpr size_t fixedFieldsOffset(StagedSlotMask, size_t) { return 0; }
    [[nodiscard]] static const char * end(const char *, const char * end, const char * = nullptr) { return end; }
};

template <typename Format>
size_t ALWAYS_INLINE readStagedRecordSize(const Format & format, const char * record, size_t size_offset, const char * end)
{
    const auto [key, bytes] = format.key(record, end);
    const size_t size = unalignedLoad<UInt32>(record + size_offset);
    checkStagedBytes(record, end, size);
    if (end && size < static_cast<size_t>(key + bytes - record) + format.slots.fixedFieldBytes(format.slots.mask(record, end))) [[unlikely]]
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Invalid record size in an adaptive aggregation spill block");
    return size;
}

/// Where the staging reads an aggregate argument of a batch of misses: `rows[i]` is the row of `column` that
/// record `i` reads.
struct StagedArgumentSource
{
    const IColumn * column;
    const UInt32 * rows;
};

/// Writes the variable-size argument values of argument records. A record holds the values of its arguments,
/// in the order of `AdaptiveArgumentLayout::variable_fields`, and then those of the variable-size slot fields
/// of the sharing slots whose slot fields it carries, in the order of the sharing slots and of their
/// `variable_fields`. A `String` value, the common case, is staged by
/// `writeStagedString` (see `isStagedString`), and any other value in its column's own serialization.
/// `measure` gives the size of the values of a record, for which the caller reserves the record, and `write`
/// writes them. A value whose serialized size cannot be computed in advance is serialized into a scratch
/// arena by `measure` and copied from there by `write`. The values of one record form one contiguous range of
/// the arena, which `write` rolls back, so the scratch copies do not accumulate. The arena is the writer's
/// own, so that whatever the caller allocates and rolls back in its own arenas between the two calls stays
/// apart.
class StagedVariableArgumentsWriter
{
public:
    /// The values of one record, which `measure` sized for `write`.
    class Measured
    {
    public:
        /// The size of the values.
        [[nodiscard]] size_t bytes() const { return total_bytes; }

    private:
        friend class StagedVariableArgumentsWriter;

        size_t total_bytes = 0;
        size_t record = 0;
        StagedSlotMask mask = 0;
        /// The range of the scratch arena that holds the values that `measure` serialized there.
        const char * scratch_begin = nullptr;
        size_t scratch_bytes = 0;
    };

    /// `arguments[position]` is where the records read the argument at `position` of `layout`, and the slot
    /// field at that staged position (see `AdaptiveArgumentLayout::SlotField::staged_position`). The caller
    /// guarantees that the column of a value staged as a `String` is a `ColumnString`.
    StagedVariableArgumentsWriter(const AdaptiveArgumentLayout & layout, std::span<const StagedArgumentSource> arguments);

    /// Sizes the values of record `record`, with those of the variable-size slot fields of the sharing slots
    /// that `record_mask` names (see `StagedRecordSlots::mask`). The caller writes them with `write` before it
    /// measures another record.
    [[nodiscard]] Measured ALWAYS_INLINE measure(size_t record, StagedSlotMask record_mask)
    {
        Measured measured;
        measured.record = record;
        measured.mask = record_mask;
        forEachValue(record_mask, [&](size_t j) ALWAYS_INLINE
        {
            const auto & [column, rows] = sources[j];
            if (const auto * string = string_columns[j])
            {
                serialized_in_scratch[j].reset();
                measured.total_bytes += stagedStringBytes(string->getDataAt(rows[record]));
            }
            else if (const auto size = column->getSerializedValueSize(rows[record], &serialization_settings))
            {
                serialized_in_scratch[j].reset();
                measured.total_bytes += *size;
            }
            else
            {
                /// Continuing the range may move it, so only the sizes are kept, and `write` reads the values
                /// from `scratch_begin`.
                if (!scratch)
                    scratch.emplace();
                const size_t size_of_value
                    = column->serializeValueIntoArena(rows[record], *scratch, measured.scratch_begin, &serialization_settings).size();
                serialized_in_scratch[j] = size_of_value;
                measured.total_bytes += size_of_value;
                measured.scratch_bytes += size_of_value;
            }
        });
        return measured;
    }

    /// Writes the values that `measured` sized at `to`, and returns the position after them.
    char * ALWAYS_INLINE write(const Measured & measured, char * to)
    {
        const char * scratch_value = measured.scratch_begin;
        forEachValue(measured.mask, [&](size_t j) ALWAYS_INLINE
        {
            const auto & [column, rows] = sources[j];
            if (const auto * string = string_columns[j])
                to = writeStagedString(to, string->getDataAt(rows[measured.record]));
            else if (const auto & serialized_size = serialized_in_scratch[j])
            {
                chassert(scratch_value);
                memcpy(to, scratch_value, *serialized_size); // NOLINT(clang-analyzer-unix.cstring.NullArg)
                to += *serialized_size;
                scratch_value += *serialized_size;
            }
            else
                to = column->serializeValueIntoMemory(rows[measured.record], to, &serialization_settings);
        });
        if (measured.scratch_bytes)
            scratch->rollback(measured.scratch_bytes);
        return to;
    }

private:
    void addSource(const StagedArgumentSource & source, bool staged_string);

    /// Calls `f` with the index of each value of a record whose divergence byte is `record_mask`: those of
    /// the variable fields, and then those of the variable slot fields of the sharing slots that it names.
    template <typename F>
    void ALWAYS_INLINE forEachValue(StagedSlotMask record_mask, F && f) const
    {
        for (size_t j = 0; j < argument_values; ++j)
            f(j);
        for (UInt32 slots = record_mask; slots; slots &= slots - 1)
        {
            const auto [begin, end] = slot_values[static_cast<size_t>(std::countr_zero(slots))];
            for (size_t j = begin; j < end; ++j)
                f(j);
        }
    }

    /// Where the records read each value: those of the layout's variable fields, and then those of the
    /// variable slot fields of each sharing slot.
    VectorWithMemoryTracking<StagedArgumentSource> sources;
    /// The number of values of the variable fields, which every record holds, and the range of the values of
    /// each sharing slot's variable slot fields.
    const size_t argument_values;
    VectorWithMemoryTracking<std::pair<size_t, size_t>> slot_values;
    /// The `ColumnString` of each value staged as a `String`, null for the others.
    VectorWithMemoryTracking<const ColumnString *> string_columns;
    /// The size of each value of the record being written that `measure` serialized into the scratch arena.
    VectorWithMemoryTracking<std::optional<size_t>> serialized_in_scratch;
    std::optional<Arena> scratch;
    const IColumn::SerializationSettings serialization_settings;
};

/// Reads back the variable-size argument values that `StagedVariableArgumentsWriter` wrote, into one column
/// per variable field of the layout, with a value of every record, and one per variable slot field, with the
/// values of the records that carry the fields of its slot only.
class StagedVariableArgumentsReader
{
public:
    /// `records` is the number of records that `read` takes.
    StagedVariableArgumentsReader(const AdaptiveArgumentLayout & layout, size_t records);

    /// Reads the values of `record`, a record of `format`, which follow its key. A `String` value is appended
    /// without a read buffer or a virtual call.
    template <typename Format>
    void ALWAYS_INLINE read(const Format & format, const char * record)
    {
        const auto [key_pos, key_size] = format.key(record);
        const char * value = key_pos + key_size;
        /// The check of a block does not see the length of a `String` in a record that stores its size.
        const char * const record_end = Format::stores_record_size ? record + format.bytes(record) : nullptr;
        const auto read_column = [&](size_t j) ALWAYS_INLINE
        {
            if (auto * string = string_columns[j])
            {
                const std::string_view staged = readStagedString(value, record_end);
                string->insertData(staged.data(), staged.size());
            }
            else
            {
                ReadBufferFromMemory in(value, record + format.bytes(record) - value);
                columns[j]->deserializeAndInsertFromArena(in, &serialization_settings);
                value = in.position();
            }
        };
        for (size_t j = 0; j < argument_columns; ++j)
            read_column(j);
        for (UInt32 slots = format.slots.mask(record); slots; slots &= slots - 1)
        {
            const auto [begin, end] = slot_columns[static_cast<size_t>(std::countr_zero(slots))];
            for (size_t j = begin; j < end; ++j)
                read_column(j);
        }
    }

    /// Moves the columns into `arguments`: the column of a variable field to the field's position, and that
    /// of a variable slot field to its staged position (see `AdaptiveArgumentLayout::SlotField`). The reader
    /// reads no more records afterwards.
    void releaseInto(Columns & arguments);

private:
    void addColumn(size_t position, const DataTypePtr & type, bool staged_string, size_t rows);

    /// The number of columns of the variable fields, which every record fills, and the range of the columns
    /// of each sharing slot's variable slot fields.
    const size_t argument_columns;
    VectorWithMemoryTracking<std::pair<size_t, size_t>> slot_columns;
    MutableColumns columns;
    /// The position of each column among the arguments.
    VectorWithMemoryTracking<size_t> positions;
    /// Each column of values staged as a `String`, null for the others.
    VectorWithMemoryTracking<ColumnString *> string_columns;
    const IColumn::SerializationSettings serialization_settings;
};

/// Argument records of a key of fixed-width values and a string, whose bucket table is `Table`: {fixed-size
/// arguments, [UInt32 record size,] key, variable-size arguments, [slot fields]}, the key as
/// `StagedKeysAndPackedStringKey` stores it. A record whose variable-size arguments are all `String`s, or
/// that has none, needs no stored size: the reader skips the strings to find its end, as in
/// `StagedByteKeyStringArgumentRecord`. Another record stores its size, as in
/// `StagedByteKeyGeneralArgumentRecord`.
template <typename Table, bool stores_record_size_, StagedMultiplicity multiplicity_, typename Slots = StagedRecordSlots>
struct StagedKeysAndPackedStringArgumentRecord : StagedRecordMultiplicity<multiplicity_>
{
    using Key = typename Table::Key;
    using Keys = decltype(Key::keys);

    static constexpr bool with_count = false;
    static constexpr bool with_arguments = true;
    static constexpr bool with_variable_arguments = true;
    static constexpr bool stores_record_size = stores_record_size_;
    static constexpr bool may_diverge = Slots::may_diverge;
    static constexpr bool fixed_width_key = false;

    StagedKeysAndPackedStringArgumentRecord(const AdaptiveArgumentLayout & layout, size_t key_bytes)
        : StagedRecordMultiplicity<multiplicity_>(layout)
        , slots(layout)
        , record_size_offset(layout.fixed_bytes)
        , key_layout(layout.fixed_bytes + (stores_record_size ? sizeof(UInt32) : 0), key_bytes)
        , strings(layout.variable_fields.size())
    {
    }

    [[nodiscard]] size_t bytesFor(size_t key_size, size_t variable_bytes) const
    {
        return key_layout.bytesUpToKeyEnd(key_size, 0) + variable_bytes;
    }

    [[nodiscard]] size_t keyBytes(size_t key_size) const { return key_layout.keyBytes(key_size); }

    char * writeHeader(char * record, UInt64 routing_hash, size_t key_size, size_t record_bytes) const
    {
        if constexpr (stores_record_size)
            unalignedStore<UInt32>(record + record_size_offset, static_cast<UInt32>(record_bytes));
        return key_layout.writeHeader(record, routing_hash, key_size, 0);
    }

    void writeKey(char * to, Keys keys, std::string_view str) const { key_layout.writeKey(to, keys, str); }

    std::pair<const char *, size_t> key(const char * record, const char * end = nullptr) const { return key_layout.key(record, end); }

    size_t ALWAYS_INLINE bytes(const char * record, const char * end = nullptr) const
    {
        if constexpr (stores_record_size)
            return readStagedRecordSize(*this, record, record_size_offset, end);
        else
        {
            const auto [pos, size] = key(record, end);
            const char * value = pos + size;
            for (size_t i = 0; i < strings; ++i)
                readStagedString(value, end);
            return static_cast<size_t>(slots.end(record, value, end) - record);
        }
    }

    UInt64 routingHash(const char * record, size_t bucket) const { return key_layout.routingHash(record, bucket); }

    Key readKey(const char * record, UInt64 routing_hash) const { return key_layout.readKey(record, routing_hash); }

    bool hasString(const char * record) const { return key_layout.hasString(record); }

    [[no_unique_address]] const Slots slots;
    /// The stored size follows the fixed-size arguments, whose area has one size for the query.
    const size_t record_size_offset;
    const StagedKeysAndPackedStringKey<Table, /*with_count=*/false> key_layout;
    /// The number of `String` arguments of a record without a stored size, which follow the key.
    const size_t strings;
};

/// Count and key-only records of a fixed-width key: {[UInt8 count,] key}, of one size for the query. The
/// count is the rows of one producer that combined into the record (see `AdaptivePartitionTails`); the
/// staging splits a count above `max_count` into several records, which the merge adds up. A further record
/// repeats the key, which is a few bytes wide.
template <typename Key, bool with_count_>
struct StagedFixedKeyRecord
{
    static constexpr bool with_count = with_count_;
    static constexpr bool with_arguments = false;
    static constexpr UInt32 max_count = std::numeric_limits<UInt8>::max();
    static constexpr size_t key_offset = with_count ? 1 : 0;

    explicit StagedFixedKeyRecord(size_t key_bytes)
        : fixed_key(key_bytes)
        , stride(key_offset + key_bytes)
    {
    }

    [[nodiscard]] size_t bytesForKey(size_t, UInt32) const { return stride; }

    [[nodiscard]] size_t keyBytes(size_t) const { return fixed_key.bytes; }

    static char * writeHeader(char * record, UInt64, size_t, UInt32 count)
    {
        if constexpr (with_count)
        {
            chassert(count <= max_count);
            record[0] = static_cast<char>(count);
        }
        return record + key_offset;
    }

    std::pair<const char *, size_t> key(const char * record, const char * end = nullptr) const
    {
        checkStagedBytes(record, end, stride);
        return {record + key_offset, fixed_key.bytes};
    }

    size_t ALWAYS_INLINE bytes(const char * record, const char * end = nullptr) const
    {
        checkStagedBytes(record, end, stride);
        return stride;
    }

    Key readKey(const char * record, UInt64) const { return fixed_key.read(record + key_offset); }

    static UInt32 count(const char * record) requires with_count { return static_cast<UInt8>(record[0]); }

    static bool addToCount(char * record, UInt32 rows) requires with_count
    {
        const UInt32 stored = count(record);
        if (rows > max_count - stored)
            return false;
        record[0] = static_cast<char>(stored + rows);
        return true;
    }

    const StagedFixedKey<Key> fixed_key;
    /// The size of every record of the query.
    const size_t stride;
};

/// Argument records of a fixed-width key with only fixed-size arguments: {fixed-size arguments, key,
/// [slot fields]}, of one size for the query apart from the slot fields of a diverged record (see
/// `StagedRecordSlots`).
template <typename Key, StagedMultiplicity multiplicity_, typename Slots = StagedRecordSlots>
struct StagedFixedKeyFixedArgumentRecord : StagedRecordMultiplicity<multiplicity_>
{
    static constexpr bool with_count = false;
    static constexpr bool with_arguments = true;
    static constexpr bool with_variable_arguments = false;
    static constexpr bool stores_record_size = false;
    static constexpr bool may_diverge = Slots::may_diverge;
    static constexpr bool fixed_width_key = true;

    StagedFixedKeyFixedArgumentRecord(const AdaptiveArgumentLayout & layout, size_t key_bytes)
        : StagedRecordMultiplicity<multiplicity_>(layout)
        , slots(layout)
        , key_offset(layout.fixed_bytes)
        , fixed_key(key_bytes)
        , stride(key_offset + key_bytes)
    {
    }

    [[nodiscard]] size_t bytesFor(size_t, size_t) const { return stride; }

    [[nodiscard]] size_t keyBytes(size_t) const { return fixed_key.bytes; }

    char * writeHeader(char * record, UInt64, size_t, size_t) const { return record + key_offset; }

    std::pair<const char *, size_t> key(const char * record) const { return {record + key_offset, fixed_key.bytes}; }

    size_t ALWAYS_INLINE bytes(const char * record, const char * end = nullptr) const
    {
        checkStagedBytes(record, end, stride);
        return static_cast<size_t>(slots.end(record, record + stride, end) - record);
    }

    Key readKey(const char * record, UInt64) const { return fixed_key.read(record + key_offset); }

    [[no_unique_address]] const Slots slots;
    /// The key follows the fixed-size arguments, whose area has one size for the query.
    const size_t key_offset;
    const StagedFixedKey<Key> fixed_key;
    /// The size of every record of the query that carries no slot fields.
    const size_t stride;
};

/// Argument records of a fixed-width key whose variable-size arguments are all `String`s: {fixed-size
/// arguments, key, each `String` argument as `writeStagedString` stages it, [slot fields]}. A record's size
/// follows from the lengths.
template <typename Key, StagedMultiplicity multiplicity_, typename Slots = StagedRecordSlots>
struct StagedFixedKeyStringArgumentRecord : StagedRecordMultiplicity<multiplicity_>
{
    static constexpr bool with_count = false;
    static constexpr bool with_arguments = true;
    static constexpr bool with_variable_arguments = true;
    static constexpr bool stores_record_size = false;
    static constexpr bool may_diverge = Slots::may_diverge;
    static constexpr bool fixed_width_key = true;

    StagedFixedKeyStringArgumentRecord(const AdaptiveArgumentLayout & layout, size_t key_bytes)
        : StagedRecordMultiplicity<multiplicity_>(layout)
        , slots(layout)
        , key_offset(layout.fixed_bytes)
        , fixed_key(key_bytes)
        , strings(layout.variable_fields.size())
    {
    }

    [[nodiscard]] size_t bytesFor(size_t, size_t variable_bytes) const { return key_offset + fixed_key.bytes + variable_bytes; }

    [[nodiscard]] size_t keyBytes(size_t) const { return fixed_key.bytes; }

    char * writeHeader(char * record, UInt64, size_t, size_t) const { return record + key_offset; }

    std::pair<const char *, size_t> key(const char * record) const { return {record + key_offset, fixed_key.bytes}; }

    size_t ALWAYS_INLINE bytes(const char * record, const char * end = nullptr) const
    {
        checkStagedBytes(record, end, key_offset + fixed_key.bytes);
        const char * value = record + key_offset + fixed_key.bytes;
        for (size_t i = 0; i < strings; ++i)
            readStagedString(value, end);
        return static_cast<size_t>(slots.end(record, value, end) - record);
    }

    Key readKey(const char * record, UInt64) const { return fixed_key.read(record + key_offset); }

    [[no_unique_address]] const Slots slots;
    const size_t key_offset;
    const StagedFixedKey<Key> fixed_key;
    /// The number of `String` arguments, which follow the key.
    const size_t strings;
};

/// Argument records of a fixed-width key with another variable-size argument: {fixed-size arguments, UInt32 record
/// size, key, variable-size arguments, [slot fields]}. The serialization of such an argument keeps its length
/// to itself, so the record stores its own size.
template <typename Key, StagedMultiplicity multiplicity_, typename Slots = StagedRecordSlots>
struct StagedFixedKeyGeneralArgumentRecord : StagedRecordMultiplicity<multiplicity_>
{
    static constexpr bool with_count = false;
    static constexpr bool with_arguments = true;
    static constexpr bool with_variable_arguments = true;
    static constexpr bool stores_record_size = true;
    static constexpr bool may_diverge = Slots::may_diverge;
    static constexpr bool fixed_width_key = true;

    StagedFixedKeyGeneralArgumentRecord(const AdaptiveArgumentLayout & layout, size_t key_bytes)
        : StagedRecordMultiplicity<multiplicity_>(layout)
        , slots(layout)
        , size_offset(layout.fixed_bytes)
        , key_offset(size_offset + sizeof(UInt32))
        , fixed_key(key_bytes)
    {
    }

    [[nodiscard]] size_t bytesFor(size_t, size_t variable_bytes) const { return key_offset + fixed_key.bytes + variable_bytes; }

    [[nodiscard]] size_t keyBytes(size_t) const { return fixed_key.bytes; }

    char * writeHeader(char * record, UInt64, size_t, size_t record_bytes) const
    {
        unalignedStore<UInt32>(record + size_offset, static_cast<UInt32>(record_bytes));
        return record + key_offset;
    }

    std::pair<const char *, size_t> ALWAYS_INLINE key(const char * record, const char * end = nullptr) const
    {
        checkStagedBytes(record, end, key_offset + fixed_key.bytes);
        return {record + key_offset, fixed_key.bytes};
    }

    size_t ALWAYS_INLINE bytes(const char * record, const char * end = nullptr) const
    {
        return readStagedRecordSize(*this, record, size_offset, end);
    }

    Key readKey(const char * record, UInt64) const { return fixed_key.read(record + key_offset); }

    [[no_unique_address]] const Slots slots;
    const size_t size_offset;
    const size_t key_offset;
    const StagedFixedKey<Key> fixed_key;
};

/// Argument records of a byte-staged key whose variable-size arguments, if any, are all `String`s: {fixed-size
/// arguments, hash, key size, key, each `String` argument as `writeStagedString` stages it, [slot fields]}.
template <typename Key, typename Hash, StagedMultiplicity multiplicity_, typename Slots = StagedRecordSlots>
struct StagedByteKeyStringArgumentRecord : StagedRecordMultiplicity<multiplicity_>
{
    static constexpr bool with_count = false;
    static constexpr bool with_arguments = true;
    static constexpr bool with_variable_arguments = true;
    static constexpr bool stores_record_size = false;
    static constexpr bool may_diverge = Slots::may_diverge;
    static constexpr bool fixed_width_key = false;

    explicit StagedByteKeyStringArgumentRecord(const AdaptiveArgumentLayout & layout)
        : StagedRecordMultiplicity<multiplicity_>(layout)
        , slots(layout)
        , hash_offset(layout.fixed_bytes)
        , size_offset(hash_offset + Hash::bytes)
        , strings(layout.variable_fields.size())
    {
    }

    [[nodiscard]] size_t bytesFor(size_t key_size, size_t variable_bytes) const
    {
        return size_offset + stagedUIntBytes(key_size) + key_size + variable_bytes;
    }

    static size_t keyBytes(size_t key_size) { return key_size; }

    char * writeHeader(char * record, UInt64 routing_hash, size_t key_size, size_t) const
    {
        Hash::write(record + hash_offset, routing_hash);
        return writeStagedUInt(record + size_offset, key_size);
    }

    std::pair<const char *, size_t> ALWAYS_INLINE key(const char * record, const char * end = nullptr) const
    {
        checkStagedBytes(record, end, size_offset);
        const char * pos = record + size_offset;
        const size_t size = readStagedUInt(pos, end);
        checkStagedBytes(pos, end, size);
        return {pos, size};
    }

    size_t ALWAYS_INLINE bytes(const char * record, const char * end = nullptr) const
    {
        const auto [pos, size] = key(record, end);
        const char * value = pos + size;
        for (size_t i = 0; i < strings; ++i)
            readStagedString(value, end);
        return static_cast<size_t>(slots.end(record, value, end) - record);
    }

    UInt64 routingHash(const char * record, size_t bucket) const
    {
        const auto [pos, size] = key(record);
        return Hash::restore(Hash::read(record + hash_offset, bucket), std::string_view(pos, size));
    }

    Key readKey(const char * record, UInt64 routing_hash) const
    {
        const auto [pos, size] = key(record);
        return readStagedKey<Key>(pos, size, routing_hash);
    }

    [[no_unique_address]] const Slots slots;
    /// The hash follows the fixed-size arguments, whose area has one size for the query.
    const size_t hash_offset;
    const size_t size_offset;
    /// The number of `String` arguments, which follow the key.
    const size_t strings;
};

/// Argument records of a byte-staged key with another variable-size argument: {fixed-size arguments, hash, UInt32
/// record size, key size, key, variable-size arguments, [slot fields]}. The record stores its own size, as in
/// `StagedFixedKeyGeneralArgumentRecord`.
template <typename Key, typename Hash, StagedMultiplicity multiplicity_, typename Slots = StagedRecordSlots>
struct StagedByteKeyGeneralArgumentRecord : StagedRecordMultiplicity<multiplicity_>
{
    static constexpr bool with_count = false;
    static constexpr bool with_arguments = true;
    static constexpr bool with_variable_arguments = true;
    static constexpr bool stores_record_size = true;
    static constexpr bool may_diverge = Slots::may_diverge;
    static constexpr bool fixed_width_key = false;

    explicit StagedByteKeyGeneralArgumentRecord(const AdaptiveArgumentLayout & layout)
        : StagedRecordMultiplicity<multiplicity_>(layout)
        , slots(layout)
        , hash_offset(layout.fixed_bytes)
        , record_size_offset(hash_offset + Hash::bytes)
        , size_offset(record_size_offset + sizeof(UInt32))
    {
    }

    [[nodiscard]] size_t bytesFor(size_t key_size, size_t variable_bytes) const
    {
        return size_offset + stagedUIntBytes(key_size) + key_size + variable_bytes;
    }

    static size_t keyBytes(size_t key_size) { return key_size; }

    char * writeHeader(char * record, UInt64 routing_hash, size_t key_size, size_t record_bytes) const
    {
        Hash::write(record + hash_offset, routing_hash);
        unalignedStore<UInt32>(record + record_size_offset, static_cast<UInt32>(record_bytes));
        return writeStagedUInt(record + size_offset, key_size);
    }

    std::pair<const char *, size_t> ALWAYS_INLINE key(const char * record, const char * end = nullptr) const
    {
        checkStagedBytes(record, end, size_offset);
        const char * pos = record + size_offset;
        const size_t size = readStagedUInt(pos, end);
        checkStagedBytes(pos, end, size);
        return {pos, size};
    }

    size_t ALWAYS_INLINE bytes(const char * record, const char * end = nullptr) const
    {
        return readStagedRecordSize(*this, record, record_size_offset, end);
    }

    UInt64 routingHash(const char * record, size_t bucket) const
    {
        const auto [pos, size] = key(record);
        return Hash::restore(Hash::read(record + hash_offset, bucket), std::string_view(pos, size));
    }

    Key readKey(const char * record, UInt64 routing_hash) const
    {
        const auto [pos, size] = key(record);
        return readStagedKey<Key>(pos, size, routing_hash);
    }

    [[no_unique_address]] const Slots slots;
    const size_t hash_offset;
    const size_t record_size_offset;
    const size_t size_offset;
};

/// The format of the records of `Method`'s keys that hold no arguments: count records or key-only ones. A key
/// of fixed-width values and a string stores the packed values and any null flags in the width given
/// by `stagedFixedKeyBytes`. Only a non-empty string needs a stored hash.
template <typename Method, bool with_count>
ALWAYS_INLINE auto stagedKeyRecordFormat(size_t packed_key_bytes, bool has_nullable_keys)
{
    using Key = AdaptiveRecordKey<Method>;
    if constexpr (is_keys_and_packed_string<Key>)
        return StagedKeysAndPackedStringRecord<AdaptiveBucketTable<Method>, with_count>(
            stagedFixedKeyBytes<Method>(packed_key_bytes, has_nullable_keys));
    else if constexpr (adaptive_key_stages_bytes<Key>)
        return StagedByteKeyRecord<Key, AdaptiveStagedHash<Method>, with_count>{};
    else
        return StagedFixedKeyRecord<Key, with_count>(stagedFixedKeyBytes<Method>(packed_key_bytes, has_nullable_keys));
}

/// The argument formats of `visitStagedRecordFormat` with the slots `Slots`, which hold the multiplicity of
/// their records as `multiplicity` says.
template <typename Method, StagedMultiplicity multiplicity, typename Slots, typename F>
ALWAYS_INLINE decltype(auto) visitStagedArgumentRecordFormatWithSlots(
    const AdaptiveArgumentLayout & layout, size_t packed_key_bytes, bool has_nullable_keys, F && f)
{
    using Key = AdaptiveRecordKey<Method>;
    if constexpr (is_keys_and_packed_string<Key>)
    {
        using Table = AdaptiveBucketTable<Method>;
        const size_t key_bytes = stagedFixedKeyBytes<Method>(packed_key_bytes, has_nullable_keys);
        if (layout.variable_fields_are_strings)
            return f(StagedKeysAndPackedStringArgumentRecord<Table, /*stores_record_size=*/false, multiplicity, Slots>(layout, key_bytes));
        return f(StagedKeysAndPackedStringArgumentRecord<Table, /*stores_record_size=*/true, multiplicity, Slots>(layout, key_bytes));
    }
    else if constexpr (adaptive_key_stages_bytes<Key>)
    {
        using Hash = AdaptiveStagedHash<Method>;
        if (layout.variable_fields_are_strings)
            return f(StagedByteKeyStringArgumentRecord<Key, Hash, multiplicity, Slots>(layout));
        return f(StagedByteKeyGeneralArgumentRecord<Key, Hash, multiplicity, Slots>(layout));
    }
    else
    {
        const size_t key_bytes = stagedFixedKeyBytes<Method>(packed_key_bytes, has_nullable_keys);
        if (layout.variable_fields.empty())
            return f(StagedFixedKeyFixedArgumentRecord<Key, multiplicity, Slots>(layout, key_bytes));
        if (layout.variable_fields_are_strings)
            return f(StagedFixedKeyStringArgumentRecord<Key, multiplicity, Slots>(layout, key_bytes));
        return f(StagedFixedKeyGeneralArgumentRecord<Key, multiplicity, Slots>(layout, key_bytes));
    }
}

/// The argument formats of `visitStagedRecordFormat`: with `StagedRecordSlots` for a layout with sharing
/// slots, and with `NoStagedRecordSlots` otherwise.
template <typename Method, StagedMultiplicity multiplicity, typename F>
ALWAYS_INLINE decltype(auto) visitStagedArgumentRecordFormat(
    const AdaptiveArgumentLayout & layout, size_t packed_key_bytes, bool has_nullable_keys, F && f)
{
    if (layout.divergence_offset)
        return visitStagedArgumentRecordFormatWithSlots<Method, multiplicity, StagedRecordSlots>(
            layout, packed_key_bytes, has_nullable_keys, f);
    return visitStagedArgumentRecordFormatWithSlots<Method, multiplicity, NoStagedRecordSlots>(
        layout, packed_key_bytes, has_nullable_keys, f);
}

/// Calls `f` with the format of the records of `Method`'s keys: count records for an aggregation by a lone
/// `count`, key-only records for one without aggregate functions, which has no layout, and argument records
/// otherwise. The argument records of a fixed-width key have one size when every argument has a fixed size,
/// and those of any key need no stored record size when the variable-size arguments are all `String`s. The
/// argument records carry a multiplicity when the layout has one (see `StagedRecordMultiplicity`). `f` gets
/// one of two argument formats, which know at compile time whether every record carries one, so a loop over
/// the records holds no test for it. With `multiplicity_from_layout`, it gets one format, which checks the
/// layout at every read, so `f` is compiled once: the writer's lean loop takes the two formats, and the
/// merge's walks, whose hash table insert per record outweighs the test, take the one. Every caller gets the
/// argument formats of a layout without sharing slots with `NoStagedRecordSlots`, which know at compile time
/// that no record carries slot fields: the writer tests no divergence byte, and a walk finds the end of a
/// record without reading it. `packed_key_bytes` and `has_nullable_keys` describe the keys (see
/// `stagedFixedKeyBytes`). The count-first pass uses `visitStagedArgumentRecordFormat` directly because
/// every staged row it reads has arguments. Inlining this visitor and `f` lets the caller keep its
/// loop state in registers.
template <typename Method, bool multiplicity_from_layout = false, typename F>
ALWAYS_INLINE decltype(auto) visitStagedRecordFormat(
    const AdaptiveArgumentLayout * layout, bool is_simple_count, size_t packed_key_bytes, bool has_nullable_keys, F && f)
{
    /// A set stores only keys. A map with a key-only twin always has aggregates because
    /// `Aggregator` selects the twin when there are none.
    if constexpr (SetAggregationMethod<Method>)
        return f(stagedKeyRecordFormat<Method, /*with_count=*/false>(packed_key_bytes, has_nullable_keys));
    else
    {
        if (is_simple_count)
            return f(stagedKeyRecordFormat<Method, /*with_count=*/true>(packed_key_bytes, has_nullable_keys));
        if constexpr (!AggregationMethodWithKeyOnlyTwin<Method>)
            if (!layout)
                return f(stagedKeyRecordFormat<Method, /*with_count=*/false>(packed_key_bytes, has_nullable_keys));

        if constexpr (multiplicity_from_layout)
            return visitStagedArgumentRecordFormat<Method, StagedMultiplicity::from_layout>(*layout, packed_key_bytes, has_nullable_keys, f);
        else
        {
            if (layout->multiplicity_offset)
                return visitStagedArgumentRecordFormat<Method, StagedMultiplicity::every_record>(*layout, packed_key_bytes, has_nullable_keys, f);
            return visitStagedArgumentRecordFormat<Method, StagedMultiplicity::none>(*layout, packed_key_bytes, has_nullable_keys, f);
        }
    }
}

/// Checks the key of a record read back from a spill, whose bytes lie inside the block: `has_null` selects a sub-table.
template <typename Format>
void ALWAYS_INLINE checkStagedKey(const Format & format, const char * record)
{
    if constexpr (is_nullable_fixed_key<StagedRecordKey<Format>>)
        if (format.readKey(record, 0).has_null > 1) [[unlikely]]
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Invalid key in an adaptive aggregation spill block");
}

/// Checks a block read back from a spill, whose records the readers can then trust.
template <typename Format>
void checkStagedRecords(const Format & format, std::string_view block)
{
    const char * const end = block.data() + block.size();
    for (const char * record = block.data(); record != end;)
    {
        const size_t bytes = format.bytes(record, end);
        checkStagedKey(format, record);
        record += bytes;
    }
}

}
