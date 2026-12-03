#include <Interpreters/JoinUtils.h>
#include <Interpreters/FullSortingMergeJoin.h>
#include <Interpreters/JoinOperator.h>
#include <Interpreters/MergeJoin.h>

#include <Columns/ColumnConst.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnReplicated.h>
#include <Columns/ColumnSparse.h>
#include <Columns/replaceNegativeZeros.h>
#include <Columns/ColumnNullable.h>
#include <Columns/FilterDescription.h>

#include <DataTypes/DataTypeCustomSimpleAggregateFunction.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/NullableUtils.h>
#include <DataTypes/getMostSubtype.h>
#include <DataTypes/transformTypesRecursively.h>

#include <Interpreters/ActionsDAG.h>
#include <Interpreters/TableJoin.h>

#include <IO/WriteHelpers.h>

#include <Common/CurrentThread.h>
#include <Common/HashTable/Hash.h>
#include <Common/MemoryTracker.h>
#include <Common/typeid_cast.h>

#include <Core/BlockNameMap.h>

#include <base/FnTraits.h>
#include <algorithm>
#include <ranges>
#include <unordered_map>

namespace DB
{

namespace ErrorCodes
{
    extern const int INVALID_JOIN_ON_EXPRESSION;
    extern const int LOGICAL_ERROR;
    extern const int TYPE_MISMATCH;
}

namespace
{

void insertFromNullableOrDefault(MutableColumnPtr & dst, const ColumnNullable * nullable_col)
{
    const auto & nested = nullable_col->getNestedColumn();
    const auto & nullmap = nullable_col->getNullMapColumn().getData();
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

Block materializeColumnsFromRightBlock(Block block, const Block & sample_block)
{
    std::unordered_map<std::string_view, std::vector<ColumnWithTypeAndName *>> block_index;
    for (auto & column : block)
        block_index[column.name].push_back(&column);

    for (const auto & sample_column : sample_block.getColumnsWithTypeAndName())
    {
        for (auto * column_ptr : block_index[sample_column.name])
        {
            auto & column = *column_ptr;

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

            if (replicated_indexes)
                column.column = ColumnReplicated::create(column.column, replicated_indexes);
        }
    }

    return block;
}

void changeLowCardinalityInplace(ColumnWithTypeAndName & column)
{
    if (column.type->lowCardinality())
    {
        column.type = recursiveRemoveLowCardinality(column.type);
        column.column = column.column->convertToFullColumnIfLowCardinality();
    }
    else
    {
        column.type = std::make_shared<DataTypeLowCardinality>(column.type);
        MutableColumnPtr lc = column.type->createColumn();
        typeid_cast<ColumnLowCardinality &>(*lc).insertRangeFromFullColumn(*column.column, 0, column.column->size());
        column.column = std::move(lc);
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

DataTypePtr compareBoolKeysAsUInt8(DataTypePtr type, const DataTypePtr & left_type, const DataTypePtr & right_type)
{
    auto is_bool = [](const DataTypePtr & t) { return isBool(t) || isSimpleAggregateFunctionOfBool(*t); };
    for (const auto & key_type : {left_type, right_type})
    {
        bool replaced = false;
        auto result = replaceNestedTypesInPair(type, key_type,
            [&](const DataTypePtr & leaf, const DataTypePtr & key_leaf) -> DataTypePtr
            {
                if (is_bool(leaf) && !is_bool(key_leaf) && leaf->equals(*key_leaf))
                {
                    replaced = true;
                    return std::make_shared<DataTypeUInt8>();
                }
                return leaf;
            },
            /*left_is_common_type=*/ true);
        if (replaced && result)
            type = std::move(result);
    }
    return type;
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
        return std::make_shared<DataTypeTuple>(elements, tuple_type->getElementNames());
    return std::make_shared<DataTypeTuple>(elements);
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
            return std::make_shared<DataTypeLowCardinality>(makeNullable(dict_type));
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

void convertColumnsToNullable(Block & block, size_t starting_pos)
{
    for (size_t i = starting_pos; i < block.columns(); ++i)
        convertColumnToNullable(block.getByPosition(i));
}

void convertColumnsToNullable(MutableColumns & mutable_columns, size_t starting_pos)
{
    for (size_t i = starting_pos; i < mutable_columns.size(); ++i)
    {
        ColumnPtr column = std::move(mutable_columns[i]);
        column = makeNullable(column);
        mutable_columns[i] = IColumn::mutate(std::move(column));
    }
}

/// @warning It assumes that every NULL has default value in nested column (or it does not matter)
void removeColumnNullability(ColumnWithTypeAndName & column)
{
    if (column.type->lowCardinality())
    {
        /// LowCardinality(Nullable(T)) case
        const auto & dict_type = typeid_cast<const DataTypeLowCardinality *>(column.type.get())->getDictionaryType();
        column.type = std::make_shared<DataTypeLowCardinality>(removeNullable(dict_type));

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
                assert_cast<ColumnNullable &>(*dst_column->assumeMutable()).applyNullMap(nullable->getNullMapColumn());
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

ColumnRawPtrs materializeColumnsInplace(Block & block, const Names & names)
{
    ColumnRawPtrs ptrs;
    ptrs.reserve(names.size());

    for (const auto & column_name : names)
    {
        auto & column = block.getByName(column_name).column;
        column = materializeColumn(column);
        ptrs.push_back(column.get());
    }

    return ptrs;
}

ColumnPtr materializeColumn(const Block & block, const String & column_name)
{
    const auto & src_column = block.getByName(column_name).column;
    return materializeColumn(src_column);
}

Columns materializeColumns(const Block & block, const Names & names)
{
    Columns materialized;
    materialized.reserve(names.size());

    for (const auto & column_name : names)
    {
        materialized.emplace_back(materializeColumn(block, column_name));
    }

    return materialized;
}

Columns materializeColumnsKeepLowCardinality(const Block & block, const Names & names)
{
    Columns materialized;
    materialized.reserve(names.size());

    for (const auto & column_name : names)
    {
        const auto & column = block.getByName(column_name).column;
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

void restoreLowCardinalityInplace(Block & block, const Names & lowcard_keys)
{
    for (const auto & column_name : lowcard_keys)
    {
        if (!block.has(column_name))
            continue;
        if (auto & col = block.getByName(column_name); !col.type->lowCardinality())
            JoinCommon::changeLowCardinalityInplace(col);
    }

    for (size_t i = 0; i < block.columns(); ++i)
    {
        auto & col = block.getByPosition(i);
        if (col.type->lowCardinality() && col.column && !col.column->lowCardinality())
            col.column = changeLowCardinality(col.column, col.type->createColumn());
    }
}

ColumnRawPtrs extractKeysForJoin(const Block & block_keys, const Names & key_names)
{
    size_t keys_size = key_names.size();
    ColumnRawPtrs key_columns(keys_size);

    for (size_t i = 0; i < keys_size; ++i)
    {
        const String & column_name = key_names[i];
        key_columns[i] = block_keys.getByName(column_name).column.get();

        /// We will join only keys, where all components are not NULL.
        if (const auto * nullable = checkAndGetColumn<ColumnNullable>(&*key_columns[i]))
            key_columns[i] = &nullable->getNestedColumn();

        if (const auto * sparse = checkAndGetColumn<ColumnSparse>(&*key_columns[i]))
            key_columns[i] = &sparse->getValuesColumn();
    }

    return key_columns;
}

void checkTypesOfKeys(const Block & block_left, const Names & key_names_left,
                      const Block & block_right, const Names & key_names_right)
{
    size_t keys_size = key_names_left.size();

    for (size_t i = 0; i < keys_size; ++i)
    {
        DataTypePtr left_type = removeNullable(recursiveRemoveLowCardinality(block_left.getByName(key_names_left[i]).type));
        DataTypePtr right_type = removeNullable(recursiveRemoveLowCardinality(block_right.getByName(key_names_right[i]).type));

        if (!left_type->equals(*right_type))
        {
            throw DB::Exception(
                ErrorCodes::TYPE_MISMATCH,
                "Type mismatch of columns to JOIN by: {} :: {} at left, {} :: {} at right",
                key_names_left[i], left_type->getName(),
                key_names_right[i], right_type->getName());
        }
    }
}

void checkTypesOfKeys(const Block & block_left, const Names & key_names_left, const String & condition_name_left,
                      const Block & block_right, const Names & key_names_right, const String & condition_name_right)
{
    checkTypesOfKeys(block_left, key_names_left, block_right, key_names_right);
    checkTypesOfMasks(block_left, condition_name_left, block_right, condition_name_right);
}

void checkTypesOfMasks(const Block & block_left, const String & condition_name_left,
                       const Block & block_right, const String & condition_name_right)
{
    auto check_cond_column_type = [](const Block & block, const String & col_name)
    {
        if (col_name.empty())
            return;

        DataTypePtr dtype = block.getByName(col_name).type;

        if (!dtype->canBeUsedInBooleanContext())
            throw Exception(ErrorCodes::INVALID_JOIN_ON_EXPRESSION,
                            "Expected logical expression in JOIN ON section, got unexpected column '{}' of type '{}'",
                            col_name, dtype->getName());
    };
    check_cond_column_type(block_left, condition_name_left);
    check_cond_column_type(block_right, condition_name_right);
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

/// Append totals from right to left block, correct types if needed
void joinTotals(Block left_totals, Block right_totals, const TableJoin & table_join, Block & out_block)
{
    if (table_join.forceNullableLeft())
        JoinCommon::convertColumnsToNullable(left_totals);

    if (table_join.forceNullableRight())
        JoinCommon::convertColumnsToNullable(right_totals);

    for (auto & col : out_block)
    {
        if (const auto * left_col = left_totals.findByName(col.name))
            col = *left_col;
        else if (const auto * right_col = right_totals.findByName(col.name))
            col = *right_col;
        else
            col.column = col.type->createColumnConstWithDefaultValue(1)->convertToFullColumnIfConst();

        col.column = totalsColumnToSingleRow(col.column, col.type);
    }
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

bool typesEqualUpToNullability(DataTypePtr left_type, DataTypePtr right_type)
{
    DataTypePtr left_type_strict = removeNullable(removeLowCardinality(left_type));
    DataTypePtr right_type_strict = removeNullable(removeLowCardinality(right_type));
    return left_type_strict->equals(*right_type_strict);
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

JoinMask getColumnAsMask(const Block & block, const String & column_name)
{
    if (column_name.empty())
        return JoinMask(true, block.rows());

    const auto & src_col = block.getByName(column_name);

    DataTypePtr col_type = recursiveRemoveLowCardinality(src_col.type);
    if (isNothing(col_type))
        return JoinMask(false, block.rows());

    if (const auto * const_cond = checkAndGetColumn<ColumnConst>(&*src_col.column))
    {
        return JoinMask(const_cond->getBool(0), block.rows());
    }

    ColumnPtr join_condition_col = materializeColumn(src_col.column);
    if (const auto * nullable_col = typeid_cast<const ColumnNullable *>(join_condition_col.get()))
    {
        if (isNothing(assert_cast<const DataTypeNullable &>(*col_type).getNestedType()))
            return JoinMask(false, block.rows());

        auto nested_column = castToBoolColumn(nullable_col->getNestedColumnPtr());
        /// Return nested column with NULL set to false
        const auto & nest_col = assert_cast<const ColumnUInt8 &>(*nested_column);
        const auto & null_map = nullable_col->getNullMapColumn();

        auto res = ColumnUInt8::create(nullable_col->size(), static_cast<UInt8>(0));
        for (size_t i = 0, sz = nullable_col->size(); i < sz; ++i)
            res->getData()[i] = !null_map.getData()[i] && nest_col.getData()[i];
        return JoinMask(std::move(res));
    }

    return JoinMask(castToBoolColumn(join_condition_col));
}


void splitAdditionalColumns(const Names & key_names, const Block & sample_block, Block & block_keys, Block & block_others)
{
    block_others = materializeBlock(sample_block);

    for (const String & column_name : key_names)
    {
        /// Extract right keys with correct keys order. There could be the same key names.
        if (!block_keys.has(column_name))
        {
            auto & col = block_others.getByName(column_name);
            block_keys.insert(col);
            block_others.erase(column_name);
        }
    }
}

static PaddedPODArray<UInt32> hashKeysForScatter(const Strings & key_columns_names, const Block & block)
{
    PaddedPODArray<UInt32> hash(block.rows(), WEAK_HASH32_INITIAL_VALUE);
    for (const auto & key_name : key_columns_names)
    {
        /// `-0.` and `0.` are equal keys, so they have to land in the same bucket.
        ColumnPtr key_col = replaceNegativeZeros(materializeColumn(block, key_name));
        key_col->computeHashInto(0, block.rows(), hash.data(), false);
    }
    return hash;
}

static std::optional<UInt32> sharedHash(const PaddedPODArray<UInt32> & hash)
{
    if (hash.empty())
        return std::nullopt;

    /// Branch-free within a chunk, so that the loop vectorizes. A row with another hash stops the scan at the end of its chunk.
    static constexpr size_t chunk = 64;
    const UInt32 first_hash = hash[0];
    UInt32 diff = 0;
    for (size_t begin = 0; begin < hash.size() && !diff; begin += chunk)
    {
        const size_t end = std::min(begin + chunk, hash.size());
        for (size_t row = begin; row < end; ++row)
            diff |= hash[row] ^ first_hash;
    }
    if (diff)
        return std::nullopt;
    return first_hash;
}

std::optional<UInt32> oneScatterHash(const Strings & key_columns_names, const Block & block)
{
    const size_t num_rows = block.rows();
    if (num_rows == 0)
        return std::nullopt;

    static constexpr size_t prefix_rows = 64;
    if (num_rows > prefix_rows && !key_columns_names.empty())
    {
        Block prefix;
        for (const auto & key_name : key_columns_names)
        {
            if (prefix.has(key_name))
                continue;
            ColumnWithTypeAndName col = block.getByName(key_name);
            col.column = col.column->cut(0, prefix_rows);
            prefix.insert(std::move(col));
        }
        if (!sharedHash(hashKeysForScatter(key_columns_names, prefix)))
            return std::nullopt;
    }

    return sharedHash(hashKeysForScatter(key_columns_names, block));
}

template <bool owned, Fn<size_t(size_t)> Sharder>
static Blocks scatterBlockByHashImpl(
    const Strings & key_columns_names, std::conditional_t<owned, Block &, const Block &> block, size_t num_shards, Sharder sharder)
{
    size_t num_cols = block.columns();

    const auto hash = hashKeysForScatter(key_columns_names, block);
    IColumn::Selector selector = hashToSelector(hash, sharder);

    Blocks result;
    result.reserve(num_shards);
    for (size_t i = 0; i < num_shards; ++i)
    {
        result.emplace_back(block.cloneEmpty());
    }

    for (size_t i = 0; i < num_cols; ++i)
    {
        auto & column = block.getByPosition(i).column;
        auto dispatched_columns = column->scatter(num_shards, selector);
        if constexpr (owned)
            column.reset();
        chassert(result.size() == dispatched_columns.size());
        for (size_t block_index = 0; block_index < num_shards; ++block_index)
        {
            result[block_index].getByPosition(i).column = std::move(dispatched_columns[block_index]);
        }
    }
    return result;
}

template <bool owned>
static Blocks
scatterBlockByHashDispatch(const Strings & key_columns_names, std::conditional_t<owned, Block &, const Block &> block, size_t num_shards)
{
    if (num_shards == 0)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Number of shards must be positive");
    if (likely(isPowerOf2(num_shards)))
    {
        size_t mask = num_shards - 1;
        return scatterBlockByHashImpl<owned>(key_columns_names, block, num_shards, [mask](size_t hash) { return hash & mask; });
    }
    /// Use the "fastrange" method from Daniel Lemire:
    return scatterBlockByHashImpl<owned>(
        key_columns_names, block, num_shards, [num_shards](size_t hash) { return ((hash & 0xFFFFFFFF) * num_shards) >> 32; });
}

Blocks scatterBlockByHash(const Strings & key_columns_names, const Block & block, size_t num_shards)
{
    return scatterBlockByHashDispatch<false>(key_columns_names, block, num_shards);
}

Blocks scatterBlockByHash(const Strings & key_columns_names, Block && block, size_t num_shards)
{
    if (num_shards == 1)
    {
        Blocks result;
        result.emplace_back(std::move(block));
        return result;
    }
    return scatterBlockByHashDispatch<true>(key_columns_names, block, num_shards);
}

template<typename T>
static Blocks scatterBlockByHashForList(const Strings & key_columns_names, const T & blocks, size_t num_shards)
{
    std::vector<Blocks> scattered_blocks(num_shards);
    for (const auto & block : blocks)
    {
        if (block.rows() == 0)
            continue;
        auto scattered = scatterBlockByHash(key_columns_names, block, num_shards);
        for (size_t i = 0; i < num_shards; ++i)
            scattered_blocks[i].emplace_back(std::move(scattered[i]));
    }

    Blocks result;
    result.reserve(num_shards);
    for (size_t i = 0; i < num_shards; ++i)
    {
        result.emplace_back(concatenateBlocks(scattered_blocks[i]));
    }
    return result;
}

Blocks scatterBlockByHash(const Strings & key_columns_names, const Blocks & blocks, size_t num_shards)
{
    return scatterBlockByHashForList(key_columns_names, blocks, num_shards);
}

Blocks scatterBlockByHash(const Strings & key_columns_names, const BlocksList & blocks, size_t num_shards)
{
    return scatterBlockByHashForList(key_columns_names, blocks, num_shards);
}

bool hasNonJoinedBlocks(const TableJoin & table_join)
{
    return hasNonJoinedBlocks(table_join.kind(), table_join.strictness());
}

ColumnPtr filterWithBlanks(ColumnPtr src_column, const IColumn::Filter & filter, bool inverse_filter, const DataTypePtr & default_type)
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
                     size_t left_columns_count,
                     const TableJoin & table_join)
    : filler(std::move(filler_))
    , saved_block_sample(filler->getEmptyBlock())
    , result_sample_block(materializeBlock(result_sample_block_))
{
    const auto & left_to_right_key_remap = table_join.leftToRightKeyRemap();
    for (size_t left_pos = 0; left_pos < left_columns_count; ++left_pos)
    {
        /// We need right 'x' for 'RIGHT JOIN ... USING(x)'
        auto left_name = result_sample_block.getByPosition(left_pos).name;
        const auto & right_key = left_to_right_key_remap.find(left_name);
        if (right_key != left_to_right_key_remap.end())
        {
            size_t right_key_pos = saved_block_sample.getPositionByName(right_key->second);
            setRightIndex(right_key_pos, left_pos);
        }
        else
            column_indices_left.emplace_back(left_pos);
    }

    /// `saved_block_sample` may contains non unique column names, get any of them
    /// (e.g. in case of `... JOIN (SELECT a, a, b FROM table) as t2`)
    for (const auto & [right_name, right_pos] : getNamesToIndexesMap(saved_block_sample))
    {
        String column_name(right_name);
        if (table_join.getStorageJoin())
        {
            /// StorageJoin operates with original non qualified column names, so apply renaming here
            column_name = table_join.renamedRightColumnName(column_name);
        }

        /// Start from left_columns_count to don't remap left keys twice. We need only qualified right keys here
        /// `result_sample_block` may contains non unique column names, need to set index for all of them
        for (size_t result_pos = left_columns_count; result_pos < result_sample_block.columns(); ++result_pos)
        {
            const auto & result_name = result_sample_block.getByPosition(result_pos).name;
            if (result_name == column_name)
                setRightIndex(right_pos, result_pos);
        }
    }

    if (column_indices_left.size() + column_indices_right.size() + same_result_keys.size() != result_sample_block.columns())
    {
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Error in columns mapping in JOIN: assertion failed {} + {} + {} != {}; "
            "left_columns_count = {}, result_sample_block.columns = [{}], saved_block_sample.columns = [{}]",
            column_indices_left.size(), column_indices_right.size(), same_result_keys.size(), result_sample_block.columns(),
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

void NotJoinedBlocks::correctLowcardAndNullability(Block & block)
{
    /// First correct LowCardinality, then Nullability,
    /// because LowCardinality(Nullable(T)) is possible, but not Nullable(LowCardinality(T))
    for (auto & [pos, added] : right_lowcard_changes)
    {
        auto & col = block.getByPosition(pos);
        if (added)
        {
            if (!col.type->lowCardinality())
                col.type = std::make_shared<DataTypeLowCardinality>(col.type);
            col.column = changeLowCardinality(col.column, col.type->createColumn());
        }
        else
        {
            col.column = recursiveRemoveLowCardinality(col.column);
            col.type = recursiveRemoveLowCardinality(col.type);
        }
    }

    for (auto & [pos, added] : right_nullability_changes)
    {
        auto & col = block.getByPosition(pos);
        if (added)
            JoinCommon::convertColumnToNullable(col);
        else
            JoinCommon::removeColumnNullability(col);
    }
}

void NotJoinedBlocks::addLeftColumns(Block & block, size_t rows_added) const
{
    for (size_t pos : column_indices_left)
    {
        auto & col = block.getByPosition(pos);

        auto mut_col = col.column->cloneEmpty();
        JoinCommon::addDefaultValues(*mut_col, col.type, rows_added);
        col.column = std::move(mut_col);
    }
}

void NotJoinedBlocks::addRightColumns(Block & block, MutableColumns & columns_right) const
{
    for (const auto & pr : column_indices_right)
    {
        auto & right_column = columns_right[pr.first];
        auto & result_column = block.getByPosition(pr.second).column;
        result_column = std::move(right_column);
    }
}

void NotJoinedBlocks::copySameKeys(Block & block) const
{
    for (const auto & pr : same_result_keys)
    {
        auto & src_column = block.getByPosition(pr.second).column;
        auto & dst_column = block.getByPosition(pr.first).column;
        JoinCommon::changeColumnRepresentation(src_column, dst_column);
    }
}

Block NotJoinedBlocks::nextImpl()
{
    Block result_block = result_sample_block.cloneEmpty();
    {
        Block right_block = filler->getEmptyBlock();
        MutableColumns columns_right = right_block.cloneEmptyColumns();
        size_t rows_added = filler->fillColumns(columns_right);
        if (rows_added == 0)
            return {};

        addLeftColumns(result_block, rows_added);
        addRightColumns(result_block, columns_right);
    }
    copySameKeys(result_block);
    correctLowcardAndNullability(result_block);

#ifndef NDEBUG
    assertBlocksHaveEqualStructure(result_block, result_sample_block, "NotJoinedBlocks");
#endif
    return result_block;
}

}
