#pragma once

#include <Columns/ColumnsNumber.h>
#include <Columns/IColumn.h>
#include <Common/HashTable/Hash.h>
#include <Core/Block_fwd.h>
#include <Core/Joins.h>
#include <Interpreters/IJoin.h>

#include <optional>

namespace DB
{

struct ColumnWithTypeAndName;
struct JoinParameters;
class IColumn;
struct JoinSettings;

using ColumnPtrMap = std::unordered_map<String, ColumnPtr>;
using ColumnRawPtrMap = std::unordered_map<String, const IColumn *>;
using UInt8ColumnDataPtr = const ColumnUInt8::Container *;

namespace JoinCommon
{

/// Whether one of the algorithms the `join_algorithm` setting enables can execute this kind and
/// strictness. The sort-merge algorithms implement only a part of them - neither `SEMI` nor `ANTI`,
/// and `partial_merge` does not do `ANY` beyond `INNER`/`LEFT` - so a plan rewrite that produces such
/// a join under `join_algorithm = 'full_sorting_merge'` or `'partial_merge'` would turn a query that
/// runs into `NOT_IMPLEMENTED`. `grace_hash` counts only where `JoinSettings::canRunGraceHash` says
/// the join pickers would not pass it over on any node.
bool canBeExecutedByEnabledAlgorithm(const JoinSettings & join_settings, JoinKind kind, JoinStrictness strictness);

/// Helper interface to work with mask from JOIN ON section
class JoinMask
{
public:
    enum class Kind
    {
        AllTrue,
        AllFalse,
        Unknown,
    };

    explicit JoinMask()
        : column(nullptr)
        , size(0)
        , kind(Kind::Unknown)
    {}

    JoinMask(bool value, size_t size_)
        : column(nullptr)
        , size(size_)
        , kind(value ? Kind::AllTrue : Kind::AllFalse)
    {}

    explicit JoinMask(ColumnPtr col)
        : column(col)
        , size(col ? col->size() : 0)
        , kind(Kind::Unknown)
    {}

    [[nodiscard]] size_t getSize() const { return size; }

    [[nodiscard]] bool isRowFiltered(size_t row) const
    {
        chassert(!column || row < size);
        return (kind == Kind::AllFalse) || (kind == Kind::Unknown && !assert_cast<const ColumnUInt8 &>(*column).getData()[row]);
    }

    /// The raw mask bytes when the mask is a real column (kind `Unknown`), nullptr otherwise.
    /// Lets hot loops hoist the pointer into a local instead of re-reading it through the object.
    /// The bytes are boolean-like: 0 = row filtered, any non-zero value = row passes.
    [[nodiscard]] const UInt8 * getRawDataOrNull() const
    {
        chassert(kind != Kind::Unknown || column);
        return kind == Kind::Unknown ? assert_cast<const ColumnUInt8 &>(*column).getData().data() : nullptr;
    }

    [[nodiscard]] const ColumnPtr & getColumn() const { return column; }
    [[nodiscard]] Kind getKind() const { return kind; }

private:
    ColumnPtr column;
    size_t size;
    Kind kind;
};


/** JOIN does not need a type that is able to represent all the values of both keys (the least supertype).
  * It is enough to have a type that is able to represent the values that both of the key types have in common
  * (the most subtype). A value that cannot be represented in this type is not equal to any value from the other
  * side, so it does not match anything, and `accurateCastOrNull` converts it to NULL.
  *
  * For example, for `UInt64` and `Int64` the least supertype does not exist, but the values that both of them
  * can hold are `[0, 9223372036854775807]`, and all of them fit into `UInt64`.
  *
  * The result is never Nullable or LowCardinality. Returns nullptr if there is no such type.
  *
  * `force_support_conversion` keeps a Tuple element that is Nullable on one side only, so that a whole
  * key column can be converted to the result, which is what the merged `USING` column needs. A key
  * conversion target must have no Nullable element at all, see `removeNullableInsideTuple`.
  */
DataTypePtr tryGetCommonSubtypeForJoinKeys(
    const DataTypePtr & left_type, const DataTypePtr & right_type, bool force_support_conversion = false);

/** Removes the `Nullable` wrappers of the elements of a Tuple, recursively. Returns other types unchanged.
  *
  * The target of a JOIN key conversion must not have Nullable elements: `accurateCastOrNull` reports an
  * inexact conversion of a Nullable element by a NULL in place of it, while a non-Nullable element is
  * reported by a NULL of the whole Tuple. The merge algorithms compare the nested Tuples, where a NULL
  * element is equal to a NULL element, and they cannot do otherwise: their inputs are sorted by the key,
  * and a key that is NULL only in a nested element is not ordered to the edge of a block the way a
  * top-level NULL is.
  */
DataTypePtr removeNullableInsideTuple(const DataTypePtr & type);

/// Whether a JOIN key of this type can match a pair for which `equals` is not true: a NaN, a NULL nested
/// in a Tuple, or a NULL Variant or Dynamic.
bool keyMatchesValuesEqualsRejects(const DataTypePtr & type);

bool canBecomeNullable(const DataTypePtr & type);
DataTypePtr convertTypeToNullable(const DataTypePtr & type);
void convertColumnToNullable(ColumnWithTypeAndName & column);
void removeColumnNullability(ColumnWithTypeAndName & column);
void changeColumnRepresentation(const ColumnPtr & src_column, ColumnPtr & dst_column);
ColumnPtr emptyNotNullableClone(const ColumnPtr & column);
/// The key column that the join hash tables read, the same on the build and the probe side: full, without special
/// representations or `LowCardinality` (with `keep_low_cardinality` only `LowCardinality(Nullable(T))` is expanded),
/// and with `-0.` replaced by `0.`.
ColumnPtr prepareJoinKey(const ColumnPtr & column, bool keep_low_cardinality);

/// The key columns without their `Nullable` and sparse wrappers. The pointers are valid while `columns` hold the columns.
ColumnRawPtrs extractKeysForJoin(const Columns & columns, const VectorWithMemoryTracking<size_t> & key_positions);

Int64 getCurrentQueryMemoryUsage();

/// Replaces the columns by the copies that `copy` makes. Aliases of one column stay one column, and a copy is used
/// only when it is smaller, so `columns` never take more memory than before.
void shrinkColumnsToFit(
    Columns & columns,
    ColumnPtr (*copy)(const IColumn &) = [](const IColumn & column) -> ColumnPtr { return column.cloneResized(column.size()); });

/// Gives the columns of a right chunk the representation that a join stores for the columns of `sample_block`.
/// `columns` has the columns of `right_header`, which has the layout of `sample_block`.
Columns materializeRightColumns(Columns columns, const Block & right_header, const Block & sample_block);
/// The same for some of the columns: `positions[i]` is the position in `columns` of column `i` of `sample_block`.
void materializeRightColumns(
    Columns & columns, const Block & right_header, const Block & sample_block, const VectorWithMemoryTracking<size_t> & positions);

/// The type that the algorithms compare a key by: two keys match when they differ only in `Nullable` and `LowCardinality`.
DataTypePtr getComparisonTypeOfKey(const DataTypePtr & type);

void createMissedColumns(Block & block);
/// Returns one row with the columns of `result_header`. `sources[i]` is the column of the left or of the right totals
/// that column `i` holds. The totals have the columns of the headers of the join specification. An input without
/// totals has no columns, and its columns of the result get default values.
Columns joinTotals(
    const Columns & left_totals,
    const Columns & right_totals,
    const JoinParameters & parameters,
    const VectorWithMemoryTracking<JoinColumnSource> & sources,
    const Block & result_header);

/// The single row of a totals column: `arrayJoin` in the totals expression can leave more or fewer rows than one.
/// An empty column that is not constant gets the default of `type` where it differs from the column zero (an `Enum`'s smallest value).
ColumnPtr totalsColumnToSingleRow(const ColumnPtr & column, const DataTypePtr & type);

void addDefaultValues(IColumn & column, const DataTypePtr & type, size_t count);


/** Whether a JOIN on keys of these two types behaves like a plain equality of the key values.
  *
  * The JOIN casts both keys to their common type and compares the results. For most type pairs this is what `=`
  * does too, so `a = b` can be treated as an ordinary equality: it is transitive, and `CAST(a)` is the value `b`
  * holds in the matched row. `FixedString` vs `String` is different: `=` ignores trailing zero bytes, so
  * `toFixedString('a', 3)` is equal to both `'a'` and `'a\0\0'`, while `'a' = 'a\0\0'` is false.
  *
  * Allowed: equal types (up to `Nullable` and `LowCardinality`), two numbers (the JOIN refuses a lossy mix such as
  * `Int64` vs `Float64`), two date or time types, two `FixedString`. Any other pair is declined, so new types are
  * safe by default.
  */
bool isExactJoinKeyEquality(const DataTypePtr & left_type, const DataTypePtr & right_type);

/// Return mask array of type ColumnUInt8 for specified column. Source should have type UInt8 or Nullable(UInt8).
JoinMask getColumnAsMask(const ColumnPtr & column);

/// Split the columns of `sample_block` into the keys and the others. Each `*_positions` gets the positions in `sample_block`
/// of its columns.
void splitAdditionalColumns(
    const VectorWithMemoryTracking<size_t> & key_positions, const Block & sample_block,
    Block & block_keys, VectorWithMemoryTracking<size_t> & block_keys_positions,
    VectorWithMemoryTracking<size_t> & others_positions);

/// The bucket among `std::bit_floor(max_buckets)` that every row of `chunk` hashes to, if all rows agree. `chunk` has rows.
std::optional<size_t> singleScatterBucket(const VectorWithMemoryTracking<size_t> & key_positions, const Chunk & chunk, size_t max_buckets);

/// `singleScatterBucket` of the rows that `scatterChunkByHash` puts in shard `shard`, if it has rows.
struct ShardDestination
{
    size_t shard = 0;
    size_t max_buckets = 0;
    std::optional<size_t> bucket;
};

/// Splits the rows of `chunk` by the hash of the keys into `num_shards` chunks, a power of two. Releases each column once
/// scattered if `chunk` held the last reference. With `destination`, also sets its `bucket`.
Chunks scatterChunkByHash(
    const VectorWithMemoryTracking<size_t> & key_positions, Chunk chunk, size_t num_shards, ShardDestination * destination = nullptr);

constexpr bool hasNonJoinedBlocks(JoinKind kind, JoinStrictness strictness)
{
    return isRightOrFull(kind) && strictness != JoinStrictness::Asof && strictness != JoinStrictness::Semi;
}

/// Whether joining each part of a split left input with the whole right input gives the join of the whole input.
/// Not for RIGHT and FULL (unmatched right rows), INNER ANY and RIGHT SEMI (each right row used at most once), which
/// depend on the whole left input, nor for PASTE, which pairs rows by position.
constexpr bool canSplitLeftInput(JoinKind kind, JoinStrictness strictness)
{
    if (isLeft(kind) || isCrossOrComma(kind))
        return true;
    return isInner(kind) && strictness != JoinStrictness::Any;
}


/// Insert default values for rows marked in filter; the defaults of `default_type` if it is set.
ColumnPtr filterWithBlanks(
    ColumnPtr src_column, IColumn::FilterView filter, bool inverse_filter = false, const DataTypePtr & default_type = nullptr);

}

/// Creates result from right table data in RIGHT and FULL JOIN when keys are not present in left table.
class NotJoinedBlocks final : public IChunksStream
{
public:
    /// Returns non joined columns from right part of join
    class RightColumnsFiller
    {
    public:
        /// The header of the columns that `fillColumns` fills.
        virtual Block getEmptyBlock() = 0;
        /// Fill columns from right part of join with not joined rows
        virtual size_t fillColumns(MutableColumns & columns_right) = 0;

        virtual ~RightColumnsFiller() = default;
    };

    /// `right_positions[i]` is the position in the block of the filler of column `left_columns_count_ + i` of the result.
    NotJoinedBlocks(std::unique_ptr<RightColumnsFiller> filler_,
              const Block & result_sample_block_,
              size_t left_columns_count_,
              const VectorWithMemoryTracking<size_t> & right_positions);

    std::optional<Chunk> nextImpl() override;

private:
    void extractColumnChanges(size_t right_pos, size_t result_pos);
    void correctLowcardAndNullability(Columns & columns) const;
    void addLeftColumns(Columns & columns, size_t rows_added) const;
    void addRightColumns(Columns & columns, MutableColumns & columns_right) const;
    void copySameKeys(Columns & columns) const;

    std::unique_ptr<RightColumnsFiller> filler;

    /// Right block saved in Join
    Block saved_block_sample;

    /// Output of join
    Block result_sample_block;

    /// The first columns of `result_sample_block` are the left columns. They get default values.
    size_t left_columns_count;
    /// Indices of columns that come from the right-side table: right_pos -> result_pos
    std::unordered_map<size_t, size_t> column_indices_right;

    std::unordered_map<size_t, size_t> same_result_keys;

    /// Which right columns (saved in parent) need Nullability/LowCardinality change
    ///  before placing them in result block
    std::vector<std::pair<size_t, bool>> right_nullability_changes;
    std::vector<std::pair<size_t, bool>> right_lowcard_changes;

    void setRightIndex(size_t right_pos, size_t result_position);
};

}
