#include <Storages/MergeTree/SparsityFilter.h>

#include <Analyzer/ColumnNode.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/TableNode.h>
#include <Storages/StorageSnapshot.h>
#include <Columns/ColumnNullable.h>
#include <Core/Field.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/getLeastSupertype.h>
#include <Interpreters/convertFieldToType.h>


namespace DB
{

namespace
{

/// Mirrors how the analyzer compares two values of related but not identical
/// types (e.g. `DateTime` column vs `DateTime64` constant): promote both sides
/// to their least common supertype and compare there. `strict = true` rejects
/// lossy conversions, e.g. `toDecimal32('0.001', 3)` truncated to `0.00` under
/// a `Decimal(9, 2)` column. The Nullable wrapper is kept on purpose: for a
/// Nullable column the per-column `num_defaults` counts NULLs, so a literal
/// like `0` does not match the Nullable default (`NULL`) and the predicate
/// falls through here.
bool constantEqualsTypeDefault(const Field & value, const DataTypePtr & value_type, const DataTypePtr & column_type)
{
    /// A comparison of an integer column with a constant string reads the string as a value of
    /// the type of the column (`FunctionComparison::executeWithConstString`), so `n = '0'` is
    /// `n = 0`. There is no supertype to compare in, so the string is read here the same way.
    /// A string that is not such a value is left to the comparison, which rejects it or answers
    /// by its own rules for a value outside of the range of the type.
    if (const WhichDataType which_column(*column_type); isString(value_type) && (which_column.isInt() || which_column.isUInt()))
    {
        Field converted = tryConvertFieldToType(value, *column_type, value_type.get());
        return !converted.isNull() && converted == column_type->getDefault();
    }

    auto common_type = tryGetLeastSupertype(DataTypes{value_type, column_type});
    if (!common_type)
        return false;
    Field lhs = tryConvertFieldToType(value, *common_type, value_type.get(), {}, /*strict=*/true);
    if (lhs.isNull())
        return false;
    Field rhs = tryConvertFieldToType(column_type->getDefault(), *common_type, column_type.get(), {}, /*strict=*/true);
    if (rhs.isNull())
        return false;
    return lhs == rhs;
}

/// Range predicates on unsigned integers like `col > 0` match all non default rows.
/// For Nullable(UInt) the predicate evaluates to NULL on NULL rows, which `WHERE`
/// treats as false, so the meaning is "non NULL and > 0" rather than "non default".
/// Reject Nullable to avoid the mismatch.
bool isUnsignedInteger(const DataTypePtr & type)
{
    return !type->isNullable() && WhichDataType(*type).isUInt();
}

/// Same reasoning as `isUnsignedInteger`: `empty(col)` and `notEmpty(col)` on a
/// Nullable String return NULL for NULL rows, which is not the same as "row is
/// default" for the per column stat.
bool isStringLike(const DataTypePtr & type)
{
    if (type->isNullable())
        return false;
    WhichDataType w(*type);
    return w.isString() || w.isFixedString();
}

/// `num_defaults` is produced by `IColumn::isDefaultAt`, which is bitwise: row is
/// counted iff its underlying storage equals zero. For these types SQL equality to
/// `default(type)` matches the same row set. Excluded: Enum and Date32 (type default is not bitwise 0:
/// a named value, 1900-01-01), Float (treats -0.0 and +0.0 separately, handled at the
/// caller), Nullable / LowCardinality / composite (Tuple, Array, Map, ...) where the
/// "default" partition does not coincide with SQL equality to the type default.
bool typeMatchesDefaultnessStat(const DataTypePtr & type)
{
    if (type->isNullable())
        return false;
    WhichDataType w(*type);
    return w.isInt()
        || w.isUInt()
        || w.isString()
        || w.isFixedString()
        || w.isDate()
        || w.isDateTime()
        || w.isDateTime64()
        || w.isDecimal()
        || w.isUUID()
        || w.isIPv4()
        || w.isIPv6()
        || w.isMacAddress();
}

struct ColumnRef
{
    String name;
    DataTypePtr type;
};

std::optional<ColumnRef>
tryAsColumnRef(const QueryTreeNodePtr & node, const QueryTreeNodePtr & expected_table_expression)
{
    const auto * col = node->as<ColumnNode>();
    if (!col)
        return std::nullopt;
    auto source = col->getColumnSourceOrNull();
    if (!source || source.get() != expected_table_expression.get())
        return std::nullopt;

    /// Use the storage type, not `col->getColumnType()`. With `join_use_nulls = 1`
    /// the analyzer wraps the column as `Nullable(...)` in the JOIN view even when
    /// the source column is not Nullable in storage; classifying `IS NULL` on the
    /// wrapped view would then look up a `num_defaults` counter that never reflects
    /// the post-join NULLs and incorrectly prune the source table.
    const auto * table_node = expected_table_expression->as<TableNode>();
    if (!table_node)
        return std::nullopt;
    const auto & snapshot = *table_node->getStorageSnapshot();
    auto storage_column = snapshot.tryGetColumn(GetColumnsOptions(GetColumnsOptions::AllPhysical), col->getColumnName());
    if (!storage_column)
        return std::nullopt;
    return ColumnRef{col->getColumnName(), storage_column->type};
}

/// Matches a bare `<base>.null` UInt8 `ColumnNode`, the subcolumn holding the stored
/// null map of `<base>` (any non-zero byte means NULL). That is what a user writes
/// directly, what `isNotNull` arrives wrapped in one `not`, and what `isNull` arrives
/// compared against 0. The rewrite uses the simple `NameAndTypePair(name, type)`
/// constructor and does not set `subcolumn_delimiter_position`, so `isSubcolumn()` is
/// false here. Match by name suffix and type, confirm the base column is Nullable in
/// storage, and bail out when a literal top level column named `<base>.null` exists
/// (in that case the analyzer leaves `isNull` alone and any `WHERE n.null` we see
/// refers to the literal column).
std::optional<String>
tryAsNullSubcolumnOf(const QueryTreeNodePtr & node, const QueryTreeNodePtr & expected_table_expression)
{
    static constexpr std::string_view kNullSuffix = ".null";
    const auto * col = node->as<ColumnNode>();
    if (!col)
        return std::nullopt;
    auto source = col->getColumnSourceOrNull();
    if (!source || source.get() != expected_table_expression.get())
        return std::nullopt;
    const auto & nt = col->getColumn();
    if (!WhichDataType(nt.type).isUInt8() || !nt.name.ends_with(kNullSuffix))
        return std::nullopt;
    String base = nt.name.substr(0, nt.name.size() - kNullSuffix.size());
    const auto * table_node = expected_table_expression->as<TableNode>();
    if (!table_node)
        return std::nullopt;
    const auto & snapshot = *table_node->getStorageSnapshot();
    auto base_in_storage = snapshot.tryGetColumn(GetColumnsOptions(GetColumnsOptions::AllPhysical), base);
    if (!base_in_storage || !base_in_storage->type->isNullable())
        return std::nullopt;
    /// A real top level column named exactly `<base>.null` takes precedence over the
    /// synthesised subcolumn.
    if (snapshot.tryGetColumn(GetColumnsOptions(GetColumnsOptions::All), nt.name).has_value())
        return std::nullopt;
    return base;
}

const ConstantNode * tryAsConstantNode(const QueryTreeNodePtr & node)
{
    return node->as<ConstantNode>();
}

/// Non-Nullable Int / UInt (which covers Bool as UInt8). Nullable is excluded because
/// the truthy test also filters NULLs, stricter than MatchesNonDefault.
std::optional<String>
tryAsTruthyIntegerColumn(const QueryTreeNodePtr & node, const QueryTreeNodePtr & expected_table_expression)
{
    auto col = tryAsColumnRef(node, expected_table_expression);
    if (!col)
        return std::nullopt;
    if (col->type->isNullable())
        return std::nullopt;
    WhichDataType which(*col->type);
    if (!(which.isInt() || which.isUInt()))
        return std::nullopt;
    return col->name;
}

bool isZero(const Field & value)
{
    if (value.isNull())
        return false;
    if (value.getType() == Field::Types::UInt64) return value.safeGet<UInt64>() == 0;
    if (value.getType() == Field::Types::Int64)  return value.safeGet<Int64>()  == 0;
    if (value.getType() == Field::Types::Float64)return value.safeGet<Float64>()== 0.0;
    return false;
}

bool isOne(const Field & value)
{
    if (value.isNull())
        return false;
    if (value.getType() == Field::Types::UInt64) return value.safeGet<UInt64>() == 1;
    if (value.getType() == Field::Types::Int64)  return value.safeGet<Int64>()  == 1;
    if (value.getType() == Field::Types::Float64)return value.safeGet<Float64>()== 1.0;
    return false;
}

}

std::optional<RecognisedSparsityPredicate>
classifySparsityPredicate(const QueryTreeNodePtr & predicate, const QueryTreeNodePtr & table_expression_node)
{
    if (!predicate)
        return std::nullopt;

    /// A directly written `WHERE n.null` stays a bare UInt8 ColumnNode with no enclosing
    /// function, so recognise that form before requiring a function node.
    if (auto base = tryAsNullSubcolumnOf(predicate, table_expression_node))
        return RecognisedSparsityPredicate{*base, SparsityPredicateClass::MatchesDefault};

    if (auto name = tryAsTruthyIntegerColumn(predicate, table_expression_node))
        return RecognisedSparsityPredicate{*name, SparsityPredicateClass::MatchesNonDefault};

    const auto * func = predicate->as<FunctionNode>();
    if (!func)
        return std::nullopt;

    const auto & name = func->getFunctionName();
    const auto & args = func->getArguments().getNodes();

    if (args.size() == 1)
    {
        /// `n IS NOT NULL` becomes `not(n.null)` after the analyzer rewrites
        /// `isNotNull`. Recognise it before the generic single argument column ref
        /// path.
        if (name == "not")
        {
            if (auto base = tryAsNullSubcolumnOf(args[0], table_expression_node))
                return RecognisedSparsityPredicate{*base, SparsityPredicateClass::MatchesNonDefault};
            if (auto name_ref = tryAsTruthyIntegerColumn(args[0], table_expression_node))
                return RecognisedSparsityPredicate{*name_ref, SparsityPredicateClass::MatchesDefault};
            return std::nullopt;
        }

        auto col = tryAsColumnRef(args[0], table_expression_node);
        if (!col)
            return std::nullopt;

        if (name == "isNull")
        {
            if (!col->type->isNullable())
                return std::nullopt;
            return RecognisedSparsityPredicate{col->name, SparsityPredicateClass::MatchesDefault};
        }
        if (name == "isNotNull")
        {
            if (!col->type->isNullable())
                return std::nullopt;
            return RecognisedSparsityPredicate{col->name, SparsityPredicateClass::MatchesNonDefault};
        }
        if (name == "empty")
        {
            if (!isStringLike(col->type))
                return std::nullopt;
            return RecognisedSparsityPredicate{col->name, SparsityPredicateClass::MatchesDefault};
        }
        if (name == "notEmpty")
        {
            if (!isStringLike(col->type))
                return std::nullopt;
            return RecognisedSparsityPredicate{col->name, SparsityPredicateClass::MatchesNonDefault};
        }
        return std::nullopt;
    }

    if (args.size() != 2)
        return std::nullopt;

    /// `n.null != 0` is what the analyzer leaves behind for `n IS NULL`: a truthiness test of the
    /// stored null map, so it selects exactly the NULL rows that `num_defaults` counts, and `= 0`
    /// selects the complement. Only 0 qualifies, because a map byte only has to be non-zero to mean
    /// NULL. `tryAsColumnRef` below rejects a subcolumn, so this has to come first.
    if (name == "equals" || name == "notEquals")
    {
        for (size_t i = 0; i < 2; ++i)
        {
            const auto * zero = tryAsConstantNode(args[1 - i]);
            if (!zero || !isZero(zero->getValue()))
                continue;
            if (auto base = tryAsNullSubcolumnOf(args[i], table_expression_node))
                return RecognisedSparsityPredicate{*base,
                    name == "notEquals" ? SparsityPredicateClass::MatchesDefault : SparsityPredicateClass::MatchesNonDefault};
        }
    }

    /// For symmetric operators we also try the (const, col) ordering.
    auto col_opt = tryAsColumnRef(args[0], table_expression_node);
    const auto * const_node = col_opt ? tryAsConstantNode(args[1]) : nullptr;
    bool symmetric = (name == "equals" || name == "notEquals");
    if (!col_opt || !const_node)
    {
        if (!symmetric)
            return std::nullopt;
        col_opt = tryAsColumnRef(args[1], table_expression_node);
        const_node = col_opt ? tryAsConstantNode(args[0]) : nullptr;
        if (!col_opt || !const_node)
            return std::nullopt;
    }
    const auto & col = *col_opt;
    const auto & value = const_node->getValue();

    if (value.isNull())
        return std::nullopt;

    /// `Bool` has a two-element value space, so `= true` / `!= true` partition the
    /// column cleanly even though `true` is not the type default.
    bool col_is_bool = isBool(col.type);

    if (name == "equals" || name == "notEquals")
    {
        if (!typeMatchesDefaultnessStat(col.type))
            return std::nullopt;

        const bool eq_default = constantEqualsTypeDefault(value, const_node->getResultType(), col.type);
        const bool is_eq = (name == "equals");
        if (eq_default)
            return RecognisedSparsityPredicate{col.name,
                is_eq ? SparsityPredicateClass::MatchesDefault : SparsityPredicateClass::MatchesNonDefault};
        if (col_is_bool && isOne(value))
            return RecognisedSparsityPredicate{col.name,
                is_eq ? SparsityPredicateClass::MatchesNonDefault : SparsityPredicateClass::MatchesDefault};
        return std::nullopt;
    }

    /// Asymmetric ops require unsigned integers so that `0` is the only non-positive
    /// value and the column-on-left, constant-on-right ordering is fixed.
    if (!isUnsignedInteger(col.type))
        return std::nullopt;

    auto orig_col = tryAsColumnRef(args[0], table_expression_node);
    const auto * orig_const = orig_col ? tryAsConstantNode(args[1]) : nullptr;
    if (!orig_col || !orig_const)
        return std::nullopt;

    if (name == "greater")
    {
        if (isZero(orig_const->getValue()))
            return RecognisedSparsityPredicate{col.name, SparsityPredicateClass::MatchesNonDefault};
        return std::nullopt;
    }
    if (name == "greaterOrEquals")
    {
        if (isOne(orig_const->getValue()))
            return RecognisedSparsityPredicate{col.name, SparsityPredicateClass::MatchesNonDefault};
        return std::nullopt;
    }
    if (name == "less")
    {
        if (isOne(orig_const->getValue()))
            return RecognisedSparsityPredicate{col.name, SparsityPredicateClass::MatchesDefault};
        return std::nullopt;
    }
    if (name == "lessOrEquals")
    {
        if (isZero(orig_const->getValue()))
            return RecognisedSparsityPredicate{col.name, SparsityPredicateClass::MatchesDefault};
        return std::nullopt;
    }

    return std::nullopt;
}

}
