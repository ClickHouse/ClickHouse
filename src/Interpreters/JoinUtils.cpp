#include <Interpreters/JoinUtils.h>
#include <Interpreters/FullSortingMergeJoin.h>
#include <Interpreters/JoinOperator.h>
#include <Interpreters/MergeJoin.h>

#include <Columns/ColumnConst.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnReplicated.h>
#include <Columns/ColumnSparse.h>
#include <Columns/ColumnsCommon.h>
#include <Columns/replaceNegativeZeros.h>
#include <Columns/ColumnNullable.h>
#include <Columns/FilterDescription.h>

#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/NullableUtils.h>
#include <DataTypes/getMostSubtype.h>

#include <Functions/ComparisonOrderDomain.h>

#include <Interpreters/ActionsDAG.h>
#include <Interpreters/JoinParameters.h>

#include <IO/WriteHelpers.h>

#include <Common/CurrentThread.h>
#include <Common/HashTable/Hash.h>
#include <Common/MemoryTracker.h>
#include <Common/typeid_cast.h>

#include <base/FnTraits.h>
#include <algorithm>
#include <bit>
#include <ranges>
#include <unordered_map>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

void insertFromNullableOrDefault(MutableColumnPtr & dst, const ColumnNullable * nullable_col)
{
    const auto & nested = nullable_col->getNestedColumn();
    const UInt8 * nullmap = nullable_col->getNullMapRawDataOrZeros();
    if (auto * lc = typeid_cast<ColumnLowCardinality *>(dst.get()); lc && !nested.lowCardinality())
    {
        for (size_t i = 0; i < nullable_col->size(); ++i)
        {
            if (nullmap[i])
                lc->insertDefault();
            else
                lc->insertRangeFromFullColumn(nested, i, 1);
        }
    }
    else
    {
        for (size_t i = 0; i < nullable_col->size(); ++i)
        {
            if (nullmap[i])
                dst->insertDefault();
            else
                dst->insertFrom(nested, i);
        }
    }
}

ColumnPtr changeLowCardinality(const ColumnPtr & column, const ColumnPtr & dst_sample)
{
    if (dst_sample->lowCardinality())
    {
        MutableColumnPtr lc = dst_sample->cloneEmpty();
        if (const auto * nullable_col = typeid_cast<const ColumnNullable *>(column.get()))
            insertFromNullableOrDefault(lc, nullable_col);
        else
            typeid_cast<ColumnLowCardinality &>(*lc).insertRangeFromFullColumn(*column, 0, column->size());
        return lc;
    }

    return column->convertToFullColumnIfLowCardinality();
}

struct LowcardAndNull
{
    bool is_lowcard;
    bool is_nullable;
};

LowcardAndNull getLowcardAndNullability(const ColumnPtr & col)
{
    if (col->lowCardinality())
    {
        /// Currently only `LowCardinality(Nullable(T))` is possible, but not `Nullable(LowCardinality(T))`
        chassert(!col->canBeInsideNullable());
        const auto * col_as_lc = assert_cast<const ColumnLowCardinality *>(col.get());
        return {true, col_as_lc->nestedIsNullable()};
    }
    return {false, col->isNullable()};
}

}

namespace JoinCommon
{

bool canBeExecutedByEnabledAlgorithm(const JoinSettings & join_settings, JoinKind kind, JoinStrictness strictness)
{
    const auto & join_algorithms = join_settings.join_algorithms;
    for (auto algorithm : join_algorithms)
    {
        switch (algorithm)
        {
            case JoinAlgorithm::FULL_SORTING_MERGE:
            case JoinAlgorithm::PARALLEL_FULL_SORTING_MERGE:
                if (FullSortingMergeJoin::isMergeAlgorithmStrictnessAndKindSupported(kind, strictness))
                    return true;
                break;
            case JoinAlgorithm::PARTIAL_MERGE:
                if (MergeJoin::isSupported(kind, strictness))
                    return true;
                break;
            case JoinAlgorithm::DIRECT:
                /// Only over a key-value right table, and only for the strictness it already has.
                break;
            case JoinAlgorithm::INEQUALITY:
                /// Only for an inequality `ON` condition, which no rewrite introduces.
                break;
            case JoinAlgorithm::DEFAULT:
            case JoinAlgorithm::AUTO:
            case JoinAlgorithm::HASH:
                /// The hash-based algorithms implement every kind and strictness.
                return true;
            case JoinAlgorithm::GRACE_HASH:
                /// So does `grace_hash`, but without a spill threshold `tryCreateJoin` passes it over for
                /// the next algorithm of the list, so there it cannot execute anything.
                if (join_settings.canRunGraceHash())
                    return true;
                break;
            case JoinAlgorithm::PREFER_PARTIAL_MERGE:
                /// `prefer_partial_merge` means `partial_merge` with a hash fallback for everything
                /// `MergeJoin` cannot execute, so it can execute every kind and strictness as well.
                return true;
        }
    }

    return false;
}

Int64 getCurrentQueryMemoryUsage()
{
    /// Use query-level memory tracker.
    if (auto * memory_tracker_child = CurrentThread::getMemoryTracker())
        if (auto * memory_tracker = memory_tracker_child->getParent())
            return memory_tracker->get();
    return 0;
}

/// Gives `column` the representation that the join stores for `sample_column`.
static ColumnPtr materializeRightColumn(ColumnWithTypeAndName column, const ColumnWithTypeAndName & sample_column)
{
    /// There's no optimization for right side const columns. Remove constness if any.
    column.column = column.column->convertToFullColumnIfConst();
    auto actual_column = column.column;

    /// We support replicated columns on the right side.
    const auto * replicated_column = typeid_cast<const ColumnReplicated *>(actual_column.get());
    /// Keep an owning reference: `column.column` is reassigned below, which can drop the last
    /// reference to this `ColumnReplicated` and free the indexes it owns.
    ColumnPtr replicated_indexes;
    if (replicated_column)
    {
        replicated_indexes = replicated_column->getIndexesColumn();
        actual_column = replicated_column->getNestedColumn();
    }

    /// Sparse columns are not supported on the right side.
    actual_column = recursiveRemoveSparse(actual_column);

    if (actual_column->lowCardinality() && !sample_column.column->lowCardinality())
    {
        actual_column = actual_column->convertToFullColumnIfLowCardinality();
        column.type = removeLowCardinality(column.type);
    }

    column.column = actual_column;

    if (sample_column.column->isNullable())
        JoinCommon::convertColumnToNullable(column);

    if (!column.type->equals(*sample_column.type))
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "The right column {} of a join has type {}, but the join stores type {}",
            column.name, column.type->getName(), sample_column.type->getName());

    if (replicated_indexes)
        return ColumnReplicated::create(column.column, replicated_indexes);
    return column.column;
}

Columns materializeRightColumns(Columns columns, const Block & right_header, const Block & sample_block)
{
    if (columns.size() != sample_block.columns())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "A right chunk of a join has {} columns for the stored columns [{}]", columns.size(), sample_block.dumpNames());

    VectorWithMemoryTracking<size_t> positions(columns.size());
    iota(positions.data(), positions.size(), size_t(0));
    materializeRightColumns(columns, right_header, sample_block, positions);

    assertBlocksHaveEqualStructureAllowReplicated(sample_block, sample_block.cloneWithColumns(columns), "joined block");
    return columns;
}

void materializeRightColumns(
    Columns & columns, const Block & right_header, const Block & sample_block, const VectorWithMemoryTracking<size_t> & positions)
{
    if (columns.size() != right_header.columns())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "A right chunk of a join has {} columns for the header [{}]", columns.size(), right_header.dumpNames());

    for (size_t i = 0; i < sample_block.columns(); ++i)
    {
        auto & column = columns[positions[i]];
        const auto & header_column = right_header.getByPosition(positions[i]);
        column = materializeRightColumn({column, header_column.type, header_column.name}, sample_block.getByPosition(i));
    }
}

/// Mirrors `validateNestedTypesForAccurateCastOrNull` in CastOverloadResolver.cpp: `accurateCastOrNull`
/// reports an inexact conversion of a Tuple element by a NULL in place of that element, so every element
/// of the outermost Tuple has to be able to hold it. `Tuple(Array(UInt64))` is an example of a type that cannot.
static bool isSupportedByAccurateCastOrNull(const DataTypePtr & type, bool is_nested_tuple = false)
{
    /// `getMostSubtype` reports the absence of a common subtype for a Tuple element by `Nothing` in its place.
    if (isNothing(type))
        return false;
    if (const auto * tuple_type = typeid_cast<const DataTypeTuple *>(type.get()))
    {
        /// The join null-key map only extracts nullable elements of the outermost Tuple.
        /// A NULL in a nested Tuple would otherwise remain a regular hash key and match another NULL.
        if (is_nested_tuple)
            return false;

        const auto & elements = tuple_type->getElements();
        return std::ranges::all_of(elements, [](const auto & element) { return isSupportedByAccurateCastOrNull(element, true); });
    }
    if (type->isNullable())
        return isSupportedByAccurateCastOrNull(removeNullable(type), is_nested_tuple);
    return type->canBeInsideNullable() || canContainNull(*type);
}

static bool hasOnlyIntegerLeaves(const DataTypePtr & type)
{
    if (const auto * tuple_type = typeid_cast<const DataTypeTuple *>(type.get()))
    {
        return std::ranges::all_of(tuple_type->getElements(), hasOnlyIntegerLeaves);
    }

    return isInteger(removeNullable(type));
}

DataTypePtr tryGetCommonSubtypeForJoinKeys(
    const DataTypePtr & left_type, const DataTypePtr & right_type, bool force_support_conversion)
{
    DataTypes types{
        removeNullable(recursiveRemoveLowCardinality(left_type)),
        removeNullable(recursiveRemoveLowCardinality(right_type))};

    /// Only integer keys need this fallback: a floating-point common subtype can change equality semantics.
    if (!std::ranges::all_of(types, hasOnlyIntegerLeaves))
        return nullptr;

    auto subtype = getMostSubtype(types, /* throw_if_result_is_nothing= */ false, force_support_conversion);
    /// `accurateCastOrNull` reports an inexact conversion by returning NULL, so the type has to be
    /// allowed inside Nullable, and the same holds for the elements of a Tuple, recursively.
    if (isNothing(subtype) || !subtype->canBeInsideNullable() || !isSupportedByAccurateCastOrNull(subtype))
        return nullptr;

    return subtype;
}

DataTypePtr removeNullableInsideTuple(const DataTypePtr & type)
{
    const auto * tuple_type = typeid_cast<const DataTypeTuple *>(type.get());
    if (!tuple_type)
        return type;

    DataTypes elements;
    elements.reserve(tuple_type->getElements().size());
    for (const auto & element : tuple_type->getElements())
        elements.push_back(removeNullableInsideTuple(removeNullable(element)));

    /// `accurateCastOrNull` matches the elements of two named Tuples by name and the elements of
    /// unnamed ones by position, so the names have to be carried over.
    if (tuple_type->hasExplicitNames())
        return make_intrusive<DataTypeTuple>(elements, tuple_type->getElementNames());
    return make_intrusive<DataTypeTuple>(elements);
}

bool keyMatchesValuesEqualsRejects(const DataTypePtr & type)
{
    /// A top-level NULL of Nullable and LowCardinality(Nullable) never matches.
    auto key_type = removeLowCardinalityAndNullable(type);
    /// A JOIN key can match a NaN to a NaN, while `nan = nan` is false.
    if (canContainNull(*key_type) || isFloat(key_type))
        return true;

    const auto * tuple_type = typeid_cast<const DataTypeTuple *>(key_type.get());
    return tuple_type && std::ranges::any_of(tuple_type->getElements(), [](const DataTypePtr & element)
        { return canContainNull(*element) || keyMatchesValuesEqualsRejects(element); });
}

bool canBecomeNullable(const DataTypePtr & type)
{
    bool can_be_inside = type->canBeInsideNullable();
    if (const auto * low_cardinality_type = typeid_cast<const DataTypeLowCardinality *>(type.get()))
        can_be_inside |= low_cardinality_type->getDictionaryType()->canBeInsideNullable();
    return can_be_inside;
}

/// Add nullability to type.
/// Note: LowCardinality(T) transformed to LowCardinality(Nullable(T))
DataTypePtr convertTypeToNullable(const DataTypePtr & type)
{
    if (isNullableOrLowCardinalityNullable(type))
        return type;

    if (const auto * low_cardinality_type = typeid_cast<const DataTypeLowCardinality *>(type.get()))
    {
        const auto & dict_type = low_cardinality_type->getDictionaryType();
        if (dict_type->canBeInsideNullable())
            return make_intrusive<DataTypeLowCardinality>(makeNullable(dict_type));
    }

    if (type->canBeInsideNullable())
        return makeNullable(type);

    return type;
}

/// Convert column to nullable. If column LowCardinality or Const, convert nested column.
/// Returns nullptr if conversion cannot be performed.
static ColumnPtr tryConvertColumnToNullable(ColumnPtr col)
{
    col = removeSpecialRepresentations(col);

    if (isColumnNullable(*col) || col->canBeInsideNullable())
        return makeNullable(col);

    if (col->lowCardinality())
    {
        const ColumnLowCardinality & col_lc = assert_cast<const ColumnLowCardinality &>(*col);
        if (col_lc.nestedIsNullable())
        {
            return col;
        }
        if (col_lc.nestedCanBeInsideNullable())
        {
            return col_lc.cloneNullable();
        }
    }
    else if (const ColumnConst * col_const = checkAndGetColumn<ColumnConst>(&*col))
    {
        const auto & nested = col_const->getDataColumnPtr();
        if (nested->isNullable() || nested->canBeInsideNullable())
        {
            return makeNullable(col);
        }
        if (nested->lowCardinality())
        {
            ColumnPtr nested_nullable = tryConvertColumnToNullable(nested);
            if (nested_nullable)
                return ColumnConst::create(nested_nullable, col_const->size());
        }
    }
    return nullptr;
}

void convertColumnToNullable(ColumnWithTypeAndName & column)
{
    if (!column.column)
    {
        column.type = convertTypeToNullable(column.type);
        return;
    }

    ColumnPtr nullable_column = tryConvertColumnToNullable(column.column);
    if (nullable_column)
    {
        column.type = convertTypeToNullable(column.type);
        column.column = std::move(nullable_column);
    }
}

/// @warning It assumes that every NULL has default value in nested column (or it does not matter)
void removeColumnNullability(ColumnWithTypeAndName & column)
{
    if (column.type->lowCardinality())
    {
        /// LowCardinality(Nullable(T)) case
        const auto & dict_type = typeid_cast<const DataTypeLowCardinality *>(column.type.get())->getDictionaryType();
        column.type = make_intrusive<DataTypeLowCardinality>(removeNullable(dict_type));

        if (column.column && column.column->lowCardinality())
        {
            column.column = assert_cast<const ColumnLowCardinality *>(column.column.get())->cloneWithDefaultOnNull();
        }
    }
    else
    {
        column.type = removeNullable(column.type);

        if (column.column && column.column->isNullable())
        {
            column.column = column.column->convertToFullIfWrapped()->convertToFullColumnIfLowCardinality();
            const auto * nullable_col = checkAndGetColumn<ColumnNullable>(column.column.get());
            if (!nullable_col)
            {
                throw DB::Exception(ErrorCodes::LOGICAL_ERROR, "Column '{}' is expected to be nullable", column.dumpStructure());
            }

            MutableColumnPtr mutable_column = nullable_col->getNestedColumn().cloneEmpty();
            insertFromNullableOrDefault(mutable_column, nullable_col);
            column.column = std::move(mutable_column);
        }
    }
}

/// Change both column nullability and low cardinality
void changeColumnRepresentation(const ColumnPtr & src_column, ColumnPtr & dst_column)
{
    bool nullable_src = src_column->isNullable();
    bool nullable_dst = dst_column->isNullable();

    ColumnPtr dst_not_null = JoinCommon::emptyNotNullableClone(dst_column);
    bool lowcard_src = JoinCommon::emptyNotNullableClone(src_column)->lowCardinality();
    bool lowcard_dst = dst_not_null->lowCardinality();
    bool change_lowcard = lowcard_src != lowcard_dst;

    if (nullable_src && !nullable_dst)
    {
        const auto & nullable = checkAndGetColumn<ColumnNullable>(*src_column);
        if (change_lowcard)
            dst_column = changeLowCardinality(nullable.getNestedColumnPtr(), dst_column);
        else
            dst_column = nullable.getNestedColumnPtr();
    }
    else if (!nullable_src && nullable_dst)
    {
        if (change_lowcard)
            dst_column = makeNullable(changeLowCardinality(src_column, dst_not_null));
        else
            dst_column = makeNullable(src_column);
    }
    else /// same nullability
    {
        if (change_lowcard)
        {
            if (const auto * nullable = checkAndGetColumn<ColumnNullable>(&*src_column))
            {
                dst_column = makeNullable(changeLowCardinality(nullable->getNestedColumnPtr(), dst_not_null));
                assert_cast<ColumnNullable &>(*dst_column->assumeMutable()).applyNullMap(*nullable);
            }
            else
                dst_column = changeLowCardinality(src_column, dst_not_null);
        }
        else
            dst_column = src_column;
    }
}

ColumnPtr emptyNotNullableClone(const ColumnPtr & column)
{
    if (column->isNullable())
        return checkAndGetColumn<ColumnNullable>(*column).getNestedColumnPtr()->cloneEmpty();
    return column->cloneEmpty();
}

static ColumnPtr materializeColumn(const ColumnPtr & column)
{
    return recursiveRemoveLowCardinality(removeSpecialRepresentations(column->convertToFullColumnIfConst()));
}

Columns materializeColumns(const Columns & columns, const VectorWithMemoryTracking<size_t> & positions)
{
    Columns materialized;
    materialized.reserve(positions.size());

    for (size_t position : positions)
        materialized.emplace_back(materializeColumn(columns[position]));

    return materialized;
}

Columns materializeColumnsKeepLowCardinality(const Columns & columns, const VectorWithMemoryTracking<size_t> & positions)
{
    Columns materialized;
    materialized.reserve(positions.size());

    for (size_t position : positions)
    {
        const auto & column = columns[position];
        ColumnPtr prepared = removeSpecialRepresentations(column->convertToFullColumnIfConst());


        /// Keep the dictionary only for non-nullable LowCardinality. A LowCardinality(Nullable(T))
        /// key must be materialized so the join extracts its null map and skips NULL keys:
        /// extractNestedColumnsAndNullMap does not look inside LowCardinality, and the
        /// dictionary-aware key getter has no null-key path (a NULL must never join).
        if (const auto * low_cardinality = typeid_cast<const ColumnLowCardinality *>(prepared.get());
            low_cardinality && low_cardinality->nestedIsNullable())
            prepared = prepared->convertToFullColumnIfLowCardinality();

        materialized.emplace_back(std::move(prepared));
    }

    return materialized;
}

ColumnRawPtrs getRawPointers(const Columns & columns)
{
    ColumnRawPtrs ptrs;
    ptrs.reserve(columns.size());

    for (const auto & column : columns)
        ptrs.push_back(column.get());

    return ptrs;
}

ColumnRawPtrs extractKeysForJoin(const Columns & columns, const VectorWithMemoryTracking<size_t> & key_positions)
{
    size_t keys_size = key_positions.size();
    ColumnRawPtrs key_columns(keys_size);

    for (size_t i = 0; i < keys_size; ++i)
    {
        key_columns[i] = columns[key_positions[i]].get();

        /// We will join only keys, where all components are not NULL.
        if (const auto * nullable = checkAndGetColumn<ColumnNullable>(&*key_columns[i]))
            key_columns[i] = &nullable->getNestedColumn();

        if (const auto * sparse = checkAndGetColumn<ColumnSparse>(&*key_columns[i]))
            key_columns[i] = &sparse->getValuesColumn();
    }

    return key_columns;
}

DataTypePtr getComparisonTypeOfKey(const DataTypePtr & type)
{
    return removeNullable(recursiveRemoveLowCardinality(type));
}

void createMissedColumns(Block & block)
{
    for (size_t i = 0; i < block.columns(); ++i)
    {
        auto & column = block.getByPosition(i);
        if (!column.column)
            column.column = column.type->createColumn();
    }
}

Columns joinTotals(
    const Columns & left_totals,
    const Columns & right_totals,
    const JoinParameters & parameters,
    const VectorWithMemoryTracking<JoinColumnSource> & sources,
    const Block & result_header)
{
    if (sources.size() != result_header.columns())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "The totals of a join have {} sources for the columns [{}]", sources.size(), result_header.dumpNames());

    const auto check_totals = [&](const Columns & totals, JoinTableSide side)
    {
        const auto & header = parameters.spec->getHeader(side);
        if (!totals.empty() && totals.size() != header.columns())
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "The totals of a join input have {} columns for the header [{}]", totals.size(), header.dumpNames());
    };
    check_totals(left_totals, JoinTableSide::Left);
    check_totals(right_totals, JoinTableSide::Right);

    Columns result;
    result.reserve(sources.size());
    for (size_t i = 0; i < sources.size(); ++i)
    {
        const auto & source = sources[i];
        const bool is_left = source.side == JoinTableSide::Left;
        const auto & totals = is_left ? left_totals : right_totals;

        if (totals.empty())
        {
            const auto & type = result_header.getByPosition(i).type;
            result.push_back(type->createColumnConstWithDefaultValue(1)->convertToFullColumnIfConst());
            continue;
        }

        ColumnWithTypeAndName column = parameters.spec->getHeader(source.side).getByPosition(source.position);
        column.column = totals[source.position];
        if (is_left ? parameters.forceNullableLeft() : parameters.forceNullableRight())
            convertColumnToNullable(column);

        result.push_back(totalsColumnToSingleRow(column.column, column.type));
    }
    return result;
}

ColumnPtr totalsColumnToSingleRow(const ColumnPtr & column, const DataTypePtr & type)
{
    if (column->empty() && !isColumnConst(*column) && !type->isDefaultInsertTrivial())
        return type->createColumnConstWithDefaultValue(1)->convertToFullColumnIfConst();
    if (column->size() != 1)
        return column->cloneResized(1);
    return column;
}

void addDefaultValues(IColumn & column, const DataTypePtr & type, size_t count)
{
    type->insertManyDefaultsInto(column, count);
}

bool isExactJoinKeyEquality(const DataTypePtr & left_type, const DataTypePtr & right_type)
{
    auto left = removeLowCardinalityAndNullable(left_type);
    auto right = removeLowCardinalityAndNullable(right_type);
    if (left->equals(*right))
        return true;
    if (isNumber(left) && isNumber(right))
        return true;
    if (isDateOrDate32OrDateTimeOrDateTime64(left) && isDateOrDate32OrDateTimeOrDateTime64(right))
        return true;
    return isFixedString(left) && isFixedString(right);
}

bool isTransitiveJoinKeyEquality(const DataTypePtr & left_type, const DataTypePtr & right_type)
{
    auto left = removeLowCardinalityAndNullable(left_type);
    auto right = removeLowCardinalityAndNullable(right_type);
    auto left_domain = ComparisonOrderDomain::fromType(left);
    if (!left_domain.isValid() || left_domain != ComparisonOrderDomain::fromType(right))
        return false;

    /// `ComparisonOrderDomain::Kind::Number` groups integers, floats, and enums because `=`
    /// compares them accurately without casting. A JOIN casts both keys to a common type, so
    /// cross-family pairs (e.g. `Int64` vs `Float64`, `Enum8` vs `UInt64`) can throw `NO_COMMON_TYPE`.
    if (left_domain.kind == ComparisonOrderDomain::Kind::Number)
        return (isInteger(left) && isInteger(right))
            || (isFloat(left) && isFloat(right))
            || left->equals(*right);

    return true;
}

static ColumnPtr castToBoolColumn(ColumnPtr column)
{
    if (!typeid_cast<const ColumnUInt8 *>(column.get()))
    {
        auto casted_column = ColumnUInt8::create(column->size());
        if (!tryConvertAnyColumnToBool(*column, casted_column->getData()))
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Illegal type {} of column for JOIN filter. Must be Number or Nullable(Number).", column->getName());
        return casted_column;
    }
    return column;
}

JoinMask getColumnAsMask(const ColumnPtr & column)
{
    const size_t num_rows = column->size();

    if (column->getDataType() == TypeIndex::Nothing)
        return JoinMask(false, num_rows);

    if (const auto * const_cond = checkAndGetColumn<ColumnConst>(&*column))
    {
        return JoinMask(const_cond->getBool(0), num_rows);
    }

    ColumnPtr join_condition_col = materializeColumn(column);
    if (const auto * nullable_col = typeid_cast<const ColumnNullable *>(join_condition_col.get()))
    {
        if (nullable_col->getNestedColumn().getDataType() == TypeIndex::Nothing)
            return JoinMask(false, num_rows);

        auto nested_column = castToBoolColumn(nullable_col->getNestedColumnPtr());

        /// A column without a null map has no NULLs.
        if (!nullable_col->hasNullMap())
            return JoinMask(std::move(nested_column));

        /// Return nested column with NULL set to false
        const auto & nest_col = assert_cast<const ColumnUInt8 &>(*nested_column);
        const auto & null_map = *nullable_col->tryGetNullMapColumn();

        auto res = ColumnUInt8::create(nullable_col->size(), static_cast<UInt8>(0));
        for (size_t i = 0, sz = nullable_col->size(); i < sz; ++i)
            res->getData()[i] = !null_map.getData()[i] && nest_col.getData()[i];
        return JoinMask(std::move(res));
    }

    return JoinMask(castToBoolColumn(join_condition_col));
}


void splitAdditionalColumns(
    const VectorWithMemoryTracking<size_t> & key_positions, const Block & sample_block,
    Block & block_keys, VectorWithMemoryTracking<size_t> & block_keys_positions,
    VectorWithMemoryTracking<size_t> & others_positions)
{
    const Block materialized = materializeBlock(sample_block);
    VectorWithMemoryTracking<bool> is_key(materialized.columns(), false);

    /// A key that a clause uses twice is in `block_keys` once.
    for (size_t position : key_positions)
    {
        if (is_key[position])
            continue;
        is_key[position] = true;
        block_keys.insert(materialized.getByPosition(position));
        block_keys_positions.push_back(position);
    }

    for (size_t position = 0; position < materialized.columns(); ++position)
        if (!is_key[position])
            others_positions.push_back(position);
}

static PaddedPODArray<UInt32> hashKeysForScatter(const VectorWithMemoryTracking<size_t> & key_positions, const Chunk & chunk)
{
    const size_t num_rows = chunk.getNumRows();
    PaddedPODArray<UInt32> hash(num_rows, WEAK_HASH32_INITIAL_VALUE);
    for (size_t key_position : key_positions)
    {
        /// `-0.` and `0.` are equal keys, so they have to land in the same bucket.
        ColumnPtr key_col = replaceNegativeZeros(materializeColumn(chunk.getColumns()[key_position]));
        key_col->computeHashInto(0, num_rows, hash.data(), false);
    }
    return hash;
}

std::optional<size_t> singleScatterBucket(const VectorWithMemoryTracking<size_t> & key_positions, const Chunk & chunk, size_t max_buckets)
{
    chassert(chunk.hasRows());
    const auto hash = hashKeysForScatter(key_positions, chunk);
    const auto bucket_of = [mask = std::bit_floor(max_buckets) - 1](UInt32 value) { return intHashCRC32(value) & mask; };
    const size_t bucket = bucket_of(hash[0]);
    if (std::ranges::all_of(hash, [&](UInt32 value) { return bucket_of(value) == bucket; }))
        return bucket;
    return {};
}

template <Fn<size_t(size_t)> Sharder>
static Chunks scatterChunkByHashImpl(
    const VectorWithMemoryTracking<size_t> & key_positions, const Chunk & chunk, size_t num_shards, Sharder sharder)
{
    const auto & columns = chunk.getColumns();
    const auto selector = hashToSelector(hashKeysForScatter(key_positions, chunk), sharder);

    Chunks result;
    result.reserve(num_shards);
    if (columns.empty())
    {
        for (size_t rows : countColumnsSizeInSelector(num_shards, selector))
            result.emplace_back(Columns{}, rows);
        return result;
    }

    VectorWithMemoryTracking<Columns> shard_columns(num_shards);
    for (auto & shard : shard_columns)
        shard.reserve(columns.size());

    for (const auto & column : columns)
    {
        auto scattered = column->scatter(num_shards, selector);
        chassert(scattered.size() == num_shards);
        for (size_t shard = 0; shard < num_shards; ++shard)
            shard_columns[shard].push_back(std::move(scattered[shard]));
    }

    for (auto & shard : shard_columns)
    {
        const size_t rows = shard.front()->size();
        result.emplace_back(std::move(shard), rows);
    }
    return result;
}

Chunks scatterChunkByHash(const VectorWithMemoryTracking<size_t> & key_positions, const Chunk & chunk, size_t num_shards)
{
    if (num_shards == 0)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Number of shards must be positive");
    if (likely(isPowerOf2(num_shards)))
        return scatterChunkByHashImpl(key_positions, chunk, num_shards, [mask = num_shards - 1](size_t hash) { return hash & mask; });
    /// Use the "fastrange" method from Daniel Lemire:
    return scatterChunkByHashImpl(key_positions, chunk, num_shards,
        [num_shards](size_t hash) { return ((hash & 0xFFFFFFFF) * num_shards) >> 32; });
}

ColumnPtr filterWithBlanks(ColumnPtr src_column, IColumn::FilterView filter, bool inverse_filter, const DataTypePtr & default_type)
{
    ColumnPtr column = src_column->convertToFullColumnIfConst();
    MutableColumnPtr mut_column = column->cloneEmpty();
    mut_column->reserve(column->size());

    MutableColumnPtr default_row;
    if (default_type && !default_type->isDefaultInsertTrivial())
    {
        /// `mut_column` keeps the wrapper of `column` (e.g. `ColumnReplicated`), so the type default is built unwrapped.
        default_row = default_type->createColumn();
        default_type->insertDefaultInto(*default_row);
    }
    else
    {
        default_row = column->cloneEmpty();
        default_row->insertDefault();
    }

    if (inverse_filter)
        mut_column->insertFromEither(*default_row, true, *column, false, filter);
    else
        mut_column->insertFromEither(*column, false, *default_row, true, filter);

    return mut_column;
}

}

NotJoinedBlocks::NotJoinedBlocks(std::unique_ptr<RightColumnsFiller> filler_,
                     const Block & result_sample_block_,
                     size_t left_columns_count_,
                     const VectorWithMemoryTracking<size_t> & right_positions)
    : filler(std::move(filler_))
    , saved_block_sample(filler->getEmptyBlock())
    , result_sample_block(materializeBlock(result_sample_block_))
    , left_columns_count(left_columns_count_)
{
    /// Several columns of the result can read one column of the filler. The first gets it, the others get a copy.
    for (size_t i = 0; i < right_positions.size(); ++i)
        setRightIndex(right_positions[i], left_columns_count + i);

    if (left_columns_count + column_indices_right.size() + same_result_keys.size() != result_sample_block.columns())
    {
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Error in columns mapping in JOIN: assertion failed {} + {} + {} != {}; "
            "left_columns_count = {}, result_sample_block.columns = [{}], saved_block_sample.columns = [{}]",
            left_columns_count, column_indices_right.size(), same_result_keys.size(), result_sample_block.columns(),
            left_columns_count, result_sample_block.dumpNames(), saved_block_sample.dumpNames());
    }
}

void NotJoinedBlocks::setRightIndex(size_t right_pos, size_t result_position)
{
    if (!column_indices_right.contains(right_pos))
    {
        column_indices_right[right_pos] = result_position;
        extractColumnChanges(right_pos, result_position);
    }
    else
        same_result_keys[result_position] = column_indices_right[right_pos];
}

void NotJoinedBlocks::extractColumnChanges(size_t right_pos, size_t result_pos)
{
    auto src_props = getLowcardAndNullability(saved_block_sample.getByPosition(right_pos).column);
    auto dst_props = getLowcardAndNullability(result_sample_block.getByPosition(result_pos).column);

    if (src_props.is_nullable != dst_props.is_nullable)
        right_nullability_changes.push_back({result_pos, dst_props.is_nullable});

    if (src_props.is_lowcard != dst_props.is_lowcard)
        right_lowcard_changes.push_back({result_pos, dst_props.is_lowcard});
}

void NotJoinedBlocks::correctLowcardAndNullability(Columns & columns) const
{
    /// First correct LowCardinality, then Nullability,
    /// because LowCardinality(Nullable(T)) is possible, but not Nullable(LowCardinality(T))
    for (const auto & [pos, added] : right_lowcard_changes)
    {
        auto & column = columns[pos];
        if (added)
        {
            column = changeLowCardinality(column, result_sample_block.getByPosition(pos).type->createColumn());
        }
        else
        {
            column = recursiveRemoveLowCardinality(column);
        }
    }

    for (const auto & [pos, added] : right_nullability_changes)
    {
        const auto & sample = result_sample_block.getByPosition(pos);
        ColumnWithTypeAndName column(columns[pos], sample.type, sample.name);
        if (added)
            JoinCommon::convertColumnToNullable(column);
        else
            JoinCommon::removeColumnNullability(column);
        columns[pos] = std::move(column.column);
    }
}

void NotJoinedBlocks::addLeftColumns(Columns & columns, size_t rows_added) const
{
    for (size_t pos = 0; pos < left_columns_count; ++pos)
    {
        const auto & sample = result_sample_block.getByPosition(pos);
        auto column = sample.column->cloneEmpty();
        JoinCommon::addDefaultValues(*column, sample.type, rows_added);
        columns[pos] = std::move(column);
    }
}

void NotJoinedBlocks::addRightColumns(Columns & columns, MutableColumns & columns_right) const
{
    for (const auto & [right_pos, result_pos] : column_indices_right)
        columns[result_pos] = std::move(columns_right[right_pos]);
}

void NotJoinedBlocks::copySameKeys(Columns & columns) const
{
    for (const auto & [dst_pos, src_pos] : same_result_keys)
    {
        columns[dst_pos] = result_sample_block.getByPosition(dst_pos).column;
        JoinCommon::changeColumnRepresentation(columns[src_pos], columns[dst_pos]);
    }
}

std::optional<Chunk> NotJoinedBlocks::nextImpl()
{
    MutableColumns columns_right = saved_block_sample.cloneEmptyColumns();
    const size_t rows_added = filler->fillColumns(columns_right);
    if (rows_added == 0)
        return {};

    Columns columns(result_sample_block.columns());
    addLeftColumns(columns, rows_added);
    addRightColumns(columns, columns_right);
    copySameKeys(columns);
    correctLowcardAndNullability(columns);

#ifndef NDEBUG
    assertBlocksHaveEqualStructure(result_sample_block.cloneWithColumns(columns), result_sample_block, "NotJoinedBlocks");
#endif
    return Chunk(std::move(columns), rows_added);
}

}
