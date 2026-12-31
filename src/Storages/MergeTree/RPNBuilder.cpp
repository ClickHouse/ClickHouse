#include <Storages/MergeTree/RPNBuilder.h>

#include <Storages/MergeTree/KeyCondition.h>

#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeNothing.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/FieldToDataType.h>
#include <DataTypes/getLeastSupertype.h>
#include <DataTypes/TypeTree.h>

#include <Common/DateLUTImpl.h>
#include <Common/NaNUtils.h>
#include <Common/quoteString.h>

#include <Common/SipHash.h>
#include <Common/UnorderedMapWithMemoryTracking.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnFunction.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnDynamic.h>
#include <Columns/ColumnObject.h>
#include <Columns/ColumnVariant.h>
#include <Columns/ColumnVector.h>
#include <Columns/ColumnSet.h>

#include <Functions/indexHint.h>
#include <Functions/IFunction.h>
#include <Functions/IFunctionAdaptors.h>
#include <Functions/FunctionsMiscellaneous.h>

#include <Interpreters/Context.h>

#include <functional>

#include <IO/WriteHelpers.h>

#include <Storages/MergeTree/MergeTreeIndexBloomFilter.h>
#include <Storages/MergeTree/MergeTreeIndexBloomFilterText.h>
#include <Storages/MergeTree/MergeTreeIndexConditionText.h>
#include <Storages/Statistics/ConditionSelectivityEstimator.h>

namespace DB
{
namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

/// The type of a literal spelled like the value in `row` of `column` (@sa `FieldToDataType`), or nullptr if no literal is
/// spelled like it. A literal is `NULL`, a number of the smallest native integer type that holds it (unsigned unless it is
/// negative), a `Float64` (always spelled with a decimal point), a `String`, or an array or tuple of literals. Other types
/// are spelled like one of these with another type: `toUInt128(1)` like `'1'`, `toDate('2020-01-01')` like `18262`.
static DataTypePtr getTypeOfLiteral(const IColumn & column, size_t row, const DataTypePtr & type)
{
    WhichDataType which(type);

    if (which.isNullable())
    {
        if (column.isNullAt(row))
            return make_intrusive<DataTypeNullable>(make_intrusive<DataTypeNothing>());
        return getTypeOfLiteral(
            assert_cast<const ColumnNullable &>(column).getNestedColumn(), row, assert_cast<const DataTypeNullable &>(*type).getNestedType());
    }

    /// `true` is spelled `1`.
    if (isBool(type))
        return nullptr;

    if (which.isNativeUInt())
        return FieldToDataType()(column.getUInt(row));

    if (which.isNativeInt())
    {
        Int64 value = column.getInt(row);
        /// A literal without a minus is unsigned.
        if (value >= 0)
            return FieldToDataType()(static_cast<UInt64>(value));
        return FieldToDataType()(value);
    }

    /// The plain type, not `type`: a type with a custom name, e.g. `SimpleAggregateFunction(any, Float64)`, is not a literal type.
    if (which.isFloat64())
        return make_intrusive<DataTypeFloat64>();
    if (which.isString())
        return make_intrusive<DataTypeString>();

    if (which.isArray())
    {
        const auto & column_array = assert_cast<const ColumnArray &>(column);
        const auto & nested_type = assert_cast<const DataTypeArray &>(*type).getNestedType();
        const auto & offsets = column_array.getOffsets();
        size_t offset = offsets[static_cast<ssize_t>(row) - 1];
        size_t size = offsets[row] - offset;

        DataTypes element_types;
        element_types.reserve(size);
        for (size_t i = 0; i < size; ++i)
        {
            auto element_type = getTypeOfLiteral(column_array.getData(), offset + i, nested_type);
            if (!element_type)
                return nullptr;
            element_types.push_back(std::move(element_type));
        }

        auto element_supertype = tryGetLeastSupertype(element_types);
        if (!element_supertype)
            return nullptr;
        return make_intrusive<DataTypeArray>(std::move(element_supertype));
    }

    if (which.isTuple())
    {
        const auto & column_tuple = assert_cast<const ColumnTuple &>(column);
        const auto & tuple_type = assert_cast<const DataTypeTuple &>(*type);
        /// A tuple literal has no element names.
        if (tuple_type.hasExplicitNames())
            return nullptr;

        const auto & element_types = tuple_type.getElements();
        DataTypes literal_element_types;
        literal_element_types.reserve(element_types.size());
        for (size_t i = 0; i < element_types.size(); ++i)
        {
            auto element_type = getTypeOfLiteral(column_tuple.getColumn(i), row, element_types[i]);
            if (!element_type)
                return nullptr;
            literal_element_types.push_back(std::move(element_type));
        }
        return make_intrusive<DataTypeTuple>(std::move(literal_element_types));
    }

    return nullptr;
}

/// Appends the time zones of the `DateTime` and `DateTime64` types in `type` without an explicit time zone, as `, '<time zone>'` each.
/// The name of such a type does not tell its time zone, but functions such as `toString` write the value in it. A type gets the time
/// zone in effect (`session_timezone` or the server's) when it is created, e.g. when the key is analyzed.
static void appendImplicitTimeZones(const IDataType & type, String & result)
{
    forEachInTypeTree(type, [&](const IDataType & element)
    {
        const TimezoneMixin * time_zone = nullptr;
        if (const auto * date_time = typeid_cast<const DataTypeDateTime *>(&element))
            time_zone = date_time;
        else if (const auto * date_time64 = typeid_cast<const DataTypeDateTime64 *>(&element))
            time_zone = date_time64;

        if (time_zone && !time_zone->hasExplicitTimeZone())
        {
            result += ", ";
            result += quoteString(time_zone->getTimeZone().getTimeZone());
        }
    });
}

/// The implicit time zones of the values of `column` of `type`, see `appendImplicitTimeZones`. The types of the values in a `Dynamic`
/// and in the dynamic paths of a `JSON` are in the column, not in `type`. A value in the shared variant of a `Dynamic` or in the shared
/// data of a `JSON` keeps only the name of its type, and gets the time zone in effect when it is read: for a key, the one of the `INSERT`,
/// which is not known. So such a key constant is named in a way that no predicate constant is (`for_key`).
static String getImplicitTimeZones(const IColumn & column, const IDataType & type, bool for_key)
{
    String result;
    appendImplicitTimeZones(type, result);

    bool has_value_with_unknown_time_zone = false;
    auto visit = [&](const IColumn & subcolumn)
    {
        if (const auto * column_dynamic = typeid_cast<const ColumnDynamic *>(&subcolumn))
        {
            appendImplicitTimeZones(*column_dynamic->getVariantInfo().variant_type, result);
            has_value_with_unknown_time_zone |= !column_dynamic->getSharedVariant().empty();
        }
        else if (const auto * column_object = typeid_cast<const ColumnObject *>(&subcolumn))
        {
            has_value_with_unknown_time_zone |= !column_object->getSharedDataNestedColumn().getData().empty();
        }
    };
    visit(column);
    column.forEachSubcolumnRecursively(visit);

    if (has_value_with_unknown_time_zone)
        result += for_key ? ", '__time_zone_of_insert'" : ", '__time_zone_of_query'";
    return result;
}

/// Whether the value in `row` of `column` of `type` may contain a NaN. The spelling `nan` loses the sign and the payload of a NaN,
/// but functions such as `cityHash64` read its bits. It is fail-closed: a column that this function does not look into, e.g.
/// a `Dynamic`, may contain one if its type may hold a float.
static bool mayContainNaN(const IColumn & column, size_t row, const IDataType & type)
{
    const bool may_hold_float = anyInTypeTree(type, [](const IDataType & element)
    {
        WhichDataType which(element);
        return which.isFloat() || which.isDynamic() || which.isVariant() || which.isObject();
    });
    if (!may_hold_float)
        return false;

    if (const auto * column_float32 = typeid_cast<const ColumnFloat32 *>(&column))
        return isNaN(column_float32->getData()[row]);
    if (const auto * column_float64 = typeid_cast<const ColumnFloat64 *>(&column))
        return isNaN(column_float64->getData()[row]);
    if (const auto * column_bfloat16 = typeid_cast<const ColumnBFloat16 *>(&column))
        return isNaN(column_bfloat16->getData()[row]);
    if (const auto * column_nullable = typeid_cast<const ColumnNullable *>(&column))
        return !column_nullable->isNullAt(row)
            && mayContainNaN(column_nullable->getNestedColumn(), row, *assert_cast<const DataTypeNullable &>(type).getNestedType());
    /// The dictionary of `LowCardinality(Nullable(T))` is a `Nullable(T)` column.
    if (const auto * column_low_cardinality = typeid_cast<const ColumnLowCardinality *>(&column))
        return mayContainNaN(
            *column_low_cardinality->getDictionary().getNestedColumn(),
            column_low_cardinality->getIndexAt(row),
            *assert_cast<const DataTypeLowCardinality &>(type).getDictionaryType());
    if (const auto * column_map = typeid_cast<const ColumnMap *>(&column))
        return mayContainNaN(column_map->getNestedColumn(), row, *assert_cast<const DataTypeMap &>(type).getNestedType());
    if (const auto * column_array = typeid_cast<const ColumnArray *>(&column))
    {
        const auto & nested_type = *assert_cast<const DataTypeArray &>(type).getNestedType();
        const auto & offsets = column_array->getOffsets();
        for (size_t i = offsets[static_cast<ssize_t>(row) - 1]; i < offsets[row]; ++i)
            if (mayContainNaN(column_array->getData(), i, nested_type))
                return true;
        return false;
    }
    if (const auto * column_tuple = typeid_cast<const ColumnTuple *>(&column))
    {
        const auto & element_types = assert_cast<const DataTypeTuple &>(type).getElements();
        for (size_t i = 0; i < element_types.size(); ++i)
            if (mayContainNaN(column_tuple->getColumn(i), row, *element_types[i]))
                return true;
        return false;
    }
    return true;
}

/// The prefix of the name of a predicate node that depends on the names of its arguments (see `appendColumnNameWithoutAlias`).
static constexpr std::string_view depends_on_argument_names_prefix = "__depends_on_argument_names_";

NameSet getNamesDependingOnArgumentNames(const ActionsDAG & dag)
{
    NameSet names;
    UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, bool> depends;
    std::function<bool(const ActionsDAG::Node &)> visit = [&](const ActionsDAG::Node & node)
    {
        if (auto it = depends.find(&node); it != depends.end())
            return it->second;

        /// A key column can have the name of a predicate node that depends on the names of its arguments, e.g. a column
        /// `__depends_on_argument_names_formatRowNoNewline('JSONEachRow', x)`. Such a column and the nodes that read it are excluded too,
        /// because the predicate node would match them by name.
        bool result = node.result_name.contains(depends_on_argument_names_prefix);

        /// A lambda with only constant captures is folded into a `ColumnConst` of a `ColumnFunction`, which holds its body.
        if (node.type == ActionsDAG::ActionType::FUNCTION)
            result |= node.function_base->dependsOnArgumentNames();
        else if (node.type == ActionsDAG::ActionType::COLUMN && node.column)
        {
            const IColumn * column = node.column.get();
            if (const auto * column_const = typeid_cast<const ColumnConst *>(column))
                column = &column_const->getDataColumn();
            if (const auto * column_function = typeid_cast<const ColumnFunction *>(column))
                result |= column_function->getFunction()->dependsOnArgumentNames();
        }

        for (const auto * child : node.children)
            result |= visit(*child);

        depends.emplace(&node, result);
        if (result)
            names.insert(node.result_name);
        return result;
    };

    for (const auto & node : dag.getNodes())
        visit(node);
    return names;
}

String getConstantNameForIndexAnalysis(const IColumn & constant_column, const DataTypePtr & constant_type, bool remove_nullable_and_low_cardinality, bool for_key)
{
    ColumnPtr value = constant_column.getPtr();
    DataTypePtr type = constant_type;
    if (const auto * column_const = typeid_cast<const ColumnConst *>(value.get()))
        value = column_const->getDataColumnPtr();
    if (remove_nullable_and_low_cardinality)
    {
        if (const auto * column_low_cardinality = typeid_cast<const ColumnLowCardinality *>(value.get()))
        {
            value = column_low_cardinality->convertToFullColumn();
            type = removeLowCardinality(type);
        }
        if (const auto * column_nullable = typeid_cast<const ColumnNullable *>(value.get()); column_nullable && !column_nullable->isNullAt(0))
        {
            value = column_nullable->getNestedColumnPtr();
            type = removeNullable(type);
        }
    }
    const IColumn & constant = *value;

    WhichDataType which(type);

    /// `ColumnNothing` cannot spell its value, and all values of `Nothing` are the same.
    if (which.isNothing())
        return "_CAST(NULL, 'Nothing')";

    /// Spelling a large array or tuple is expensive, and the name is built again for each parent expression, so name it by the hash
    /// of its column, which includes the types of e.g. `Dynamic` values. It does not match the key `cityHash64(x, [0, ..., 100])`,
    /// which has the `ASTLiteral` name `__array_<low>_<high>`. A map is spelled like an array of tuples, so it is never spelled
    /// like a literal, and only the uniqueness of its name matters. A NaN is spelled `nan` for every sign and payload, so a value
    /// with a NaN is also named by the hash, which includes its bits.
    static constexpr size_t max_spelled_elements = 100;
    if ((which.isArray() && assert_cast<const ColumnArray &>(constant).getOffsets()[0] > max_spelled_elements)
        || (which.isTuple() && assert_cast<const DataTypeTuple &>(*type).getElements().size() > max_spelled_elements)
        || which.isMap()
        || mayContainNaN(constant, 0, *type))
    {
        SipHash hash;
        constant.updateHashWithValue(0, hash);
        auto [high, low] = getSipHash128AsPair(hash);
        return fmt::format("_CAST(__hash_{}_{}, {}{})", high, low, quoteString(type->getName()), getImplicitTimeZones(constant, *type, for_key));
    }

    /// The equal types can have other names, and the custom name changes the value, e.g. `SimpleAggregateFunction(any, Bool)` is equal
    /// to `UInt8`, but `toString` spells it `true`. So the names must be equal too.
    auto literal_type = getTypeOfLiteral(constant, 0, type);
    const bool is_literal = literal_type && literal_type->equals(*type) && literal_type->getName() == type->getName();

    String spelling = constant.getValueName(0, {});
    if (is_literal)
        return spelling;

    /// A literal type has no time zone.
    return fmt::format("_CAST({}, {}{})", spelling, quoteString(type->getName()), getImplicitTimeZones(constant, *type, for_key));
}

namespace
{

/// With `constants_by_value`, a constant is named by its value and type with `getConstantNameForIndexAnalysis`. It is for the DAG of a key,
/// whose constants have the names of the analyzer, e.g. `1_UInt8`. The predicate clone already has such names (see `cloneDAGWithInversionPushDown`).
void appendColumnNameWithoutAlias(
    const ActionsDAG::Node & node, WriteBuffer & out, const ContextPtr & context, bool legacy = false,
    bool remove_nullable_and_low_cardinality = true, bool constants_by_value = false);

/// Produces the lambda's column name in the AST format `lambda(tuple(args), body)`.
/// Used both for live FUNCTION nodes wrapping `ExecutableFunctionCapture`/`FunctionCapture` and for
/// constant-folded COLUMN nodes that hold a `ColumnConst<ColumnFunction>` (e.g. when all captured
/// arguments are constants and `removeUnusedActions` collapsed the FUNCTION into a COLUMN).
void appendLambdaColumnName(
    const LambdaCapture & capture,
    ActionsDAG capture_dag,
    WriteBuffer & out,
    const ContextPtr & context,
    bool legacy,
    bool constants_by_value)
{
    writeString("lambda(tuple(", out);
    bool first = true;
    for (const auto & arg : capture.lambda_arguments)
    {
        if (!first)
            writeCString(", ", out);
        first = false;

        writeString(arg.name, out);
    }
    writeString("), ", out);

    /// The lambda body is a value expression whose reconstructed name must match the original
    /// expression exactly, so truthiness-only rewrites must not apply.
    ActionsDAGWithInversionPushDown inverted_capture_dag(capture_dag.getOutputs().at(0), context, /* boolean_context */ false);
    /// The body of a key lambda is named as a key too: its constants must get the names of a key (`for_key`).
    appendColumnNameWithoutAlias(
        *inverted_capture_dag.predicate, out, context, legacy, /*remove_nullable_and_low_cardinality=*/ false, constants_by_value);
    writeChar(')', out);
}

/// For a constant-folded lambda (`ColumnConst` wrapping `ColumnFunction`), reconstruct the lambda
/// AST-format name. Returns true on success and writes the name to `out`.
bool tryAppendConstantFunctionColumnName(
    const ActionsDAG::Node & node,
    WriteBuffer & out,
    const ContextPtr & context,
    bool legacy,
    bool constants_by_value)
{
    const auto * column_const = node.column.get();
    if (!column_const)
        return false;

    const auto * column_function = typeid_cast<const ColumnFunction *>(&column_const->getDataColumn());
    if (!column_function)
        return false;

    const auto * function_expression = typeid_cast<const FunctionExpression *>(column_function->getFunction().get());
    if (!function_expression)
        return false;

    const auto & capture = function_expression->getCapture();
    auto capture_dag = function_expression->getAcionsDAG().clone();

    /// Stitch the captured constant columns into the body DAG so the body's input nodes
    /// are resolved to actual constants. After `ActionsDAGWithInversionPushDown` rewrites
    /// the constant column names to their AST form, the resulting name will match the one
    /// produced for the index sample block (which was built via the old analyzer).
    const auto & captured_columns = column_function->getCapturedColumns();
    if (!captured_columns.empty())
    {
        if (captured_columns.size() != capture.captured_names.size())
            return false;

        ActionsDAG captured_columns_dag;
        auto & outputs = captured_columns_dag.getOutputs();
        outputs.reserve(captured_columns.size());
        for (size_t i = 0; i < captured_columns.size(); ++i)
        {
            const auto & captured = captured_columns[i];
            auto captured_column_const = assert_cast<const ColumnConst &>(*captured.column).getPtr();
            const auto & captured_node = captured_columns_dag.addColumn(std::move(captured_column_const), captured.type, captured.name);
            const auto & alias_node = captured_columns_dag.addAlias(captured_node, capture.captured_names[i]);
            outputs.push_back(&alias_node);
        }

        capture_dag = ActionsDAG::merge(std::move(captured_columns_dag), std::move(capture_dag));
    }

    appendLambdaColumnName(capture, std::move(capture_dag), out, context, legacy, constants_by_value);
    return true;
}

/// `remove_nullable_and_low_cardinality` tells if the value of `node` stays the same when its `Nullable` constants that are not NULL,
/// and its `LowCardinality` constants, are replaced with the plain constants. It is true for the node that index analysis matches,
/// and for the arguments of a function that is transparent for them (see `IExecutableFunction::isResultIndependentOfNullability`), e.g. `t % toNullable(19)`
/// gives the same values as `t % 19`. It is false below other functions: `byteSize(t % toNullable(19))` gives other values than
/// `byteSize(t % 19)`. The constants are then named with their types, the same as in the key, so they do not match.
void appendColumnNameWithoutAlias(
    const ActionsDAG::Node & node, WriteBuffer & out, const ContextPtr & context, bool legacy,
    bool remove_nullable_and_low_cardinality, bool constants_by_value)
{
    switch (node.type)
    {
        case ActionsDAG::ActionType::INPUT:
            writeString(node.result_name, out);
            break;
        case ActionsDAG::ActionType::COLUMN:
        {
            /// A constant-folded lambda is a `ColumnConst` of a `ColumnFunction`. Recover the
            /// `lambda(tuple(args), body)` AST form so the name aligns with what the index sample
            /// block produced for the same expression (the index goes through the old analyzer).
            if (tryAppendConstantFunctionColumnName(node, out, context, legacy, constants_by_value))
                break;

            /// A set or a lambda has no value to spell: keep its name. A set is found by its column, not by its name.
            const bool is_value = node.column && isColumnConst(*node.column)
                && node.column->getDataType() != TypeIndex::Function && node.column->getDataType() != TypeIndex::Set;

            /// The predicate clone names a constant with its type (see `cloneDAGWithInversionPushDown`).
            if (is_value && (constants_by_value
                || (remove_nullable_and_low_cardinality && (node.result_type->isNullable() || node.result_type->lowCardinality()))))
            {
                writeString(getConstantNameForIndexAnalysis(
                    *node.column, node.result_type, remove_nullable_and_low_cardinality, /*for_key=*/ constants_by_value), out);
                break;
            }

            writeString(node.result_name, out);
            break;
        }
        case ActionsDAG::ActionType::ALIAS:
            appendColumnNameWithoutAlias(*node.children.front(), out, context, legacy, remove_nullable_and_low_cardinality, constants_by_value);
            break;
        case ActionsDAG::ActionType::ARRAY_JOIN:
            writeCString("arrayJoin(", out);
            appendColumnNameWithoutAlias(*node.children.front(), out, context, legacy, /*remove_nullable_and_low_cardinality=*/ false, constants_by_value);
            writeChar(')', out);
            break;
        case ActionsDAG::ActionType::FUNCTION:
        {
            if (const auto * func_capture = typeid_cast<const ExecutableFunctionCapture *>(node.function.get()))
            {
                const auto & capture = func_capture->getCapture();
                auto capture_dag = func_capture->getActions()->getActionsDAG().clone();
                if (!node.children.empty())
                {
                    auto captured_columns_dag = ActionsDAG::cloneSubDAG(node.children, false);
                    auto & outputs = captured_columns_dag.getOutputs();
                    for (size_t i = 0; i < capture->captured_names.size(); ++i)
                        outputs[i] = &captured_columns_dag.addAlias(*outputs[i], capture->captured_names[i]);

                    capture_dag = ActionsDAG::merge(std::move(captured_columns_dag), std::move(capture_dag));
                }

                appendLambdaColumnName(*capture, std::move(capture_dag), out, context, legacy, constants_by_value);
                break;
            }
            else
            {
                /// No key or index expression has this name, so such a function is never matched by name. The key side excludes
                /// such expressions too, and the columns with this prefix in the name (see `getNamesDependingOnArgumentNames`),
                /// but the property can differ between the key and the query, e.g. for `tuple` with
                /// `enable_named_columns_in_function_tuple`.
                if (node.function_base->dependsOnArgumentNames())
                    writeString(depends_on_argument_names_prefix, out);

                auto name = node.function_base->getName();
                if (legacy && name == "modulo")
                    writeCString("moduloLegacy", out);
                else
                    writeString(name, out);

                writeChar('(', out);
            }

            const bool remove_in_arguments
                = remove_nullable_and_low_cardinality && node.function
                && node.function->isResultIndependentOfNullability(node.function_base->getArgumentTypes(), node.result_type);

            bool first = true;
            for (const auto * arg : node.children)
            {
                if (!first)
                    writeCString(", ", out);
                first = false;

                appendColumnNameWithoutAlias(*arg, out, context, legacy, remove_in_arguments, constants_by_value);
            }
            writeChar(')', out);
            break;
        }
        case ActionsDAG::ActionType::PLACEHOLDER:
            writeString(node.result_name, out);
            break;
    }
}

/// Whether `modulo(dividend, divisor)` returns the same value as `moduloLegacy(dividend, divisor)` for every
/// dividend, judging by the argument types (and the divisor, if it is a constant).
///
/// `moduloLegacy` applies the C++ `%` to its arguments and casts the result to the signed type of the divisor's
/// width if either argument is signed. `modulo` returns the mathematical remainder, whose sign follows the dividend.
/// With both arguments signed or both unsigned the two agree: `|result| < |divisor|` always fits.
/// With mixed signs they agree for an unsigned dividend and a positive signed constant divisor: the conversion to unsigned keeps
/// the divisor, and the remainder is non-negative and below it. Otherwise they agree only if:
///  * the usual arithmetic conversions of `%` end in a signed type, i.e. the signed operand is wider than the
///    unsigned one, or both are narrower than `int` (`Int32 % UInt32` converts a negative dividend to unsigned);
///  * and the remainder fits the signed type of the divisor's width. A non-negative remainder (unsigned dividend)
///    always does. One of a signed dividend does when the dividend is not wider than the divisor, and
///    otherwise only when the constant divisor is small enough: `Int32 % 16` is fine, `Int32 % 200` is not
///    (`-199` does not fit `Int8`), and neither is `Int32 % 129` (`128` does not).
bool isModuloSameAsModuloLegacy(const ActionsDAG::Node & modulo_node)
{
    if (modulo_node.children.size() != 2)
        return false;

    const auto & divisor_node = *modulo_node.children[1];
    const auto dividend_type = removeNullable(removeLowCardinality(modulo_node.children[0]->result_type));
    const auto divisor_type = removeNullable(removeLowCardinality(divisor_node.result_type));
    const WhichDataType dividend(dividend_type);
    const WhichDataType divisor(divisor_type);

    auto is_integer = [](const WhichDataType & type) { return type.isInt() || type.isUInt(); };
    if (!is_integer(dividend) || !is_integer(divisor))
        return false;

    if (dividend.isInt() == divisor.isInt())
        return true;

    const ActionsDAG::Node * constant = &divisor_node;
    while (constant->type == ActionsDAG::ActionType::ALIAS)
        constant = constant->children.front();

    std::optional<Field> divisor_value;
    if (constant->type == ActionsDAG::ActionType::COLUMN && constant->column && isColumnConst(*constant->column))
        divisor_value = (*constant->column)[0];

    if (dividend.isUInt() && divisor_value && divisor_value->getType() == Field::Types::Int64 && divisor_value->safeGet<Int64>() > 0)
        return true;

    const size_t dividend_size = dividend_type->getSizeOfValueInMemory();
    const size_t divisor_size = divisor_type->getSizeOfValueInMemory();
    const size_t signed_size = dividend.isInt() ? dividend_size : divisor_size;
    const size_t unsigned_size = dividend.isInt() ? divisor_size : dividend_size;

    if (!(signed_size > unsigned_size || (signed_size < 4 && unsigned_size < 4)))
        return false;

    if (!dividend.isInt())
        return true;

    if (dividend_size <= divisor_size)
        return true;

    /// The remainder reaches `divisor - 1` in magnitude, which has to fit the signed type of the divisor's width.
    if (divisor_size > sizeof(UInt64))
        return false;

    if (!divisor_value || divisor_value->getType() != Field::Types::UInt64 || divisor_value->safeGet<UInt64>() == 0)
        return false;

    return divisor_value->safeGet<UInt64>() - 1 <= (UInt64(1) << (8 * divisor_size - 1)) - 1;
}

/// Whether `modulo` has the result type of `moduloLegacy`: the signed or unsigned integer of the divisor's width.
/// Expects the arguments that `isModuloSameAsModuloLegacy` accepted.
bool hasModuloLegacyResultType(const ActionsDAG::Node & modulo_node)
{
    const auto dividend_type = removeNullable(removeLowCardinality(modulo_node.children[0]->result_type));
    const auto divisor_type = removeNullable(removeLowCardinality(modulo_node.children[1]->result_type));
    const auto result_type = removeNullable(removeLowCardinality(modulo_node.result_type));

    const bool is_signed = WhichDataType(dividend_type).isInt() || WhichDataType(divisor_type).isInt();
    return WhichDataType(result_type).isInt() == is_signed
        && result_type->getSizeOfValueInMemory() == divisor_type->getSizeOfValueInMemory();
}

/// Whether every `modulo` in the expression can be replaced with `moduloLegacy` without changing the value.
/// A `modulo` that is an argument of a function has to keep its type too: the function may tell `Int8` from `Int16`,
/// as `hex` does. The names of lambdas are not inspected, so an expression with one is declined.
bool isModuloReplaceableWithModuloLegacy(const ActionsDAG::Node & node, bool is_argument)
{
    switch (node.type)
    {
        case ActionsDAG::ActionType::INPUT:
        case ActionsDAG::ActionType::PLACEHOLDER:
            return true;
        case ActionsDAG::ActionType::COLUMN:
            return !node.column || !typeid_cast<const ColumnFunction *>(&node.column->getDataColumn());
        case ActionsDAG::ActionType::ALIAS:
            return isModuloReplaceableWithModuloLegacy(*node.children.front(), is_argument);
        case ActionsDAG::ActionType::ARRAY_JOIN:
            return isModuloReplaceableWithModuloLegacy(*node.children.front(), true);
        case ActionsDAG::ActionType::FUNCTION:
        {
            if (typeid_cast<const ExecutableFunctionCapture *>(node.function.get()))
                return false;

            if (node.function_base->getName() == "modulo"
                && (!isModuloSameAsModuloLegacy(node) || (is_argument && !hasModuloLegacyResultType(node))))
                return false;

            return std::ranges::all_of(node.children, [](const auto * child) { return isModuloReplaceableWithModuloLegacy(*child, true); });
        }
    }
}

String getColumnNameWithoutAlias(const ActionsDAG::Node & node, const ContextPtr & context, bool legacy = false)
{
    WriteBufferFromOwnString out;
    appendColumnNameWithoutAlias(node, out, context, legacy);

    return std::move(out.str());
}

}

String getKeyNodeNameForIndexAnalysis(const ActionsDAG::Node & node, const ContextPtr & context)
{
    WriteBufferFromOwnString out;
    appendColumnNameWithoutAlias(node, out, context, /*legacy=*/ false, /*remove_nullable_and_low_cardinality=*/ false, /*constants_by_value=*/ true);
    return std::move(out.str());
}

RPNBuilderTreeNode::RPNBuilderTreeNode(const ActionsDAG::Node * dag_node_, const ContextPtr & query_context_)
    : WithContext(query_context_)
    , dag_node(dag_node_)
{
    chassert(dag_node);
}

std::string RPNBuilderTreeNode::getColumnName() const
{
    return getColumnNameWithoutAlias(*dag_node, getContext());
}

std::string RPNBuilderTreeNode::getColumnNameWithModuloLegacy() const
{
    return getColumnNameWithoutAlias(*dag_node, getContext(), true /*legacy*/);
}

bool RPNBuilderTreeNode::isEveryModuloSameAsModuloLegacy() const
{
    return isModuloReplaceableWithModuloLegacy(*dag_node, false);
}

bool RPNBuilderTreeNode::isFunction() const
{
    const auto * node_without_alias = dag_node->getWithoutAlias();
    return node_without_alias->type == ActionsDAG::ActionType::FUNCTION;
}

bool RPNBuilderTreeNode::isConstant() const
{
    const auto * node_without_alias = dag_node->getWithoutAlias();
    return node_without_alias->column != nullptr;
}

bool RPNBuilderTreeNode::isNullable() const
{
    const auto * node_without_alias = dag_node->getWithoutAlias();
    return node_without_alias->result_type && node_without_alias->result_type->isNullable();
}

bool RPNBuilderTreeNode::isSubqueryOrSet() const
{
    const auto * node_without_alias = dag_node->getWithoutAlias();
    return node_without_alias->result_type->getTypeId() == TypeIndex::Set;
}

ColumnWithTypeAndName RPNBuilderTreeNode::getConstantColumn() const
{
    if (!isConstant())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "RPNBuilderTree node is not a constant");

    const auto * node_without_alias = dag_node->getWithoutAlias();

    ColumnWithTypeAndName result;
    result.type = node_without_alias->result_type;
    result.column = node_without_alias->column;

    return result;
}

/// A `Field` is the plain value of a constant: `LowCardinality` is only an encoding of the column,
/// and a value that is not NULL has no `Nullable` type.
static DataTypePtr getTypeOfConstantValue(const Field & value, const DataTypePtr & type)
{
    auto value_type = removeLowCardinality(type);
    if (!value.isNull())
        value_type = removeNullable(value_type);
    return value_type;
}

bool RPNBuilderTreeNode::tryGetConstant(Field & output_value, DataTypePtr & output_type) const
{
    const auto * node_without_alias = dag_node->getWithoutAlias();
    if (!node_without_alias->column)
        return false;

    output_value = node_without_alias->column->getField();
    output_type = getTypeOfConstantValue(output_value, node_without_alias->result_type);
    return true;
}

namespace
{

FutureSetPtr tryGetSetFromDAGNode(const ActionsDAG::Node * dag_node)
{
    if (!dag_node->column)
        return {};

    if (const auto * column_set = typeid_cast<const ColumnSet *>(&dag_node->column->getDataColumn()))
        return column_set->getData();

    return {};
}

}

FutureSetPtr RPNBuilderTreeNode::tryGetPreparedSet() const
{
    const auto * node_without_alias = dag_node->getWithoutAlias();
    return tryGetSetFromDAGNode(node_without_alias);
}

RPNBuilderFunctionTreeNode RPNBuilderTreeNode::toFunctionNode() const
{
    if (!isFunction())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "RPNBuilderTree node is not a function");

    return RPNBuilderFunctionTreeNode(dag_node->getWithoutAlias(), getContext());
}

std::optional<RPNBuilderFunctionTreeNode> RPNBuilderTreeNode::toFunctionNodeOrNull() const
{
    if (!isFunction())
        return {};

    return RPNBuilderFunctionTreeNode(dag_node->getWithoutAlias(), getContext());
}

std::optional<RPNBuilderTreeNode> RPNBuilderTreeNode::getArrayJoinArgument() const
{
    const auto * node_without_alias = dag_node->getWithoutAlias();
    if (node_without_alias->type == ActionsDAG::ActionType::ARRAY_JOIN && node_without_alias->children.size() == 1)
        return RPNBuilderTreeNode(node_without_alias->children[0], getContext());

    return {};
}

std::string RPNBuilderFunctionTreeNode::getFunctionName() const
{
    return dag_node->function_base->getName();
}

FunctionBasePtr RPNBuilderFunctionTreeNode::getFunctionBase() const
{
    return dag_node->function_base;
}

size_t RPNBuilderFunctionTreeNode::getArgumentsSize() const
{
    // indexHint arguments are stored inside of `FunctionIndexHint` class,
    // because they are used only for index analysis.
    if (dag_node->function_base->getName() == "indexHint")
    {
        const auto * adaptor = typeid_cast<const FunctionToFunctionBaseAdaptor *>(dag_node->function_base.get());
        const auto * index_hint = typeid_cast<const FunctionIndexHint *>(adaptor->getFunction().get());
        return index_hint->getActions().getOutputs().size();
    }

    return dag_node->children.size();
}

RPNBuilderTreeNode RPNBuilderFunctionTreeNode::getArgumentAt(size_t index) const
{
    const size_t total_arguments = getArgumentsSize();
    if (index >= total_arguments)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
                "RPNBuilderFunctionTreeNode has {} arguments, attempted to get argument at index {}",
                total_arguments, index);

    // indexHint arguments are stored inside of `FunctionIndexHint` class,
    // because they are used only for index analysis.
    if (dag_node->function_base->getName() == "indexHint")
    {
        const auto & adaptor = typeid_cast<const FunctionToFunctionBaseAdaptor &>(*dag_node->function_base);
        const auto & index_hint = typeid_cast<const FunctionIndexHint &>(*adaptor.getFunction());
        return RPNBuilderTreeNode(index_hint.getActions().getOutputs()[index], getContext());
    }

    return RPNBuilderTreeNode(dag_node->children[index], getContext());
}

namespace
{

/// Whether converting a value of type `from` to type `to` never changes a non-NULL value.
/// Dropping `Nullable` throws on NULL. Such a query may not throw if the index skips the granules
/// with NULL, which is accepted.
bool isLosslessConversion(const DataTypePtr & from, const DataTypePtr & to, bool allow_drop_nullable)
{
    auto from_type = removeLowCardinality(from);
    auto to_type = removeLowCardinality(to);

    if (!allow_drop_nullable && from_type->isNullable() && !to_type->isNullable())
        return false;

    from_type = removeNullable(from_type);
    to_type = removeNullable(to_type);

    /// Not `equals`: it ignores the time zone of `DateTime`, which changes how a literal is parsed,
    /// and the custom name of `Bool`, to which `CAST` converts a `UInt8` 2 as 1.
    if (from_type->getName() == to_type->getName())
        return true;

    const auto * from_array = typeid_cast<const DataTypeArray *>(from_type.get());
    const auto * to_array = typeid_cast<const DataTypeArray *>(to_type.get());
    return from_array && to_array && isLosslessConversion(from_array->getNestedType(), to_array->getNestedType(), allow_drop_nullable);
}

bool isCast(const ActionsDAG::Node & node)
{
    if (node.type != ActionsDAG::ActionType::FUNCTION || !node.function_base || node.children.size() != 2)
        return false;

    const auto function_name = node.function_base->getName();
    return function_name == "CAST" || function_name == "_CAST";
}

/// The `x` of `CAST(CAST(x, 'Dynamic'), T)` if the pair never changes a value of `x`. `Dynamic` stores
/// the value as its own type and casts it to `T` with an ordinary `CAST`, except that it parses a
/// top-level `String` under `cast_string_to_dynamic_use_inference` and turns a NULL into the default
/// of a non-`Nullable` `T` instead of throwing.
const ActionsDAG::Node * getDynamicRoundTripSource(const ActionsDAG::Node & node)
{
    if (!isCast(node))
        return nullptr;

    const auto * dynamic_node = node.children.front()->getWithoutAlias();
    if (!isCast(*dynamic_node) || !isDynamic(dynamic_node->result_type))
        return nullptr;

    const auto * source = dynamic_node->children.front();
    if (isStringOrFixedString(removeNullable(removeLowCardinality(source->result_type))))
        return nullptr;

    if (!isLosslessConversion(source->result_type, node.result_type, /*allow_drop_nullable=*/ false))
        return nullptr;

    return source;
}

}

bool isLosslessConversionFunction(const ActionsDAG::Node & node, bool allow_drop_nullable)
{
    if (node.type != ActionsDAG::ActionType::FUNCTION || !node.function_base)
        return false;

    const auto function_name = node.function_base->getName();
    const size_t arguments_size = node.children.size();

    const bool is_cast = (function_name == "CAST" || function_name == "_CAST") && arguments_size == 2;
    const bool is_wrapper = (function_name == "toNullable" || function_name == "toLowCardinality") && arguments_size == 1;

    if (!is_cast && !is_wrapper)
        return false;

    return isLosslessConversion(node.children.front()->result_type, node.result_type, allow_drop_nullable);
}

RPNBuilderTreeNode unwrapLosslessConversion(const RPNBuilderTreeNode & node, bool allow_drop_nullable)
{
    if (!node.isFunction())
        return node;

    const auto function = node.toFunctionNode();
    if (const auto * source = getDynamicRoundTripSource(*function.getDAGNode()))
        return unwrapLosslessConversion(RPNBuilderTreeNode(source, node.getContext()), allow_drop_nullable);

    if (!isLosslessConversionFunction(*function.getDAGNode(), allow_drop_nullable))
        return node;

    return unwrapLosslessConversion(function.getArgumentAt(0), allow_drop_nullable);
}

const ActionsDAG::Node * unwrapLosslessConversion(const ActionsDAG::Node * node, bool allow_drop_nullable)
{
    const auto * node_without_alias = node->getWithoutAlias();

    if (const auto * source = getDynamicRoundTripSource(*node_without_alias))
        return unwrapLosslessConversion(source, allow_drop_nullable);

    if (!isLosslessConversionFunction(*node_without_alias, allow_drop_nullable))
        return node;

    return unwrapLosslessConversion(node_without_alias->children.front(), allow_drop_nullable);
}

template <typename RPNElement>
RPNBuilder<RPNElement>::RPNBuilder(
    const ActionsDAG::Node * filter_actions_dag_node,
    ContextPtr query_context_,
    const ExtractAtomFromTreeFunction & extract_atom_from_tree_function_)
    : extract_atom_from_tree_function(extract_atom_from_tree_function_)
{
    traverseTree(RPNBuilderTreeNode(filter_actions_dag_node, query_context_));
}

template <typename RPNElement>
RPNBuilder<RPNElement>::RPNBuilder(const RPNBuilderTreeNode & node, const ExtractAtomFromTreeFunction & extract_atom_from_tree_function_)
    : extract_atom_from_tree_function(extract_atom_from_tree_function_)
{
    traverseTree(node);
}

template <typename RPNElement>
RPNBuilder<RPNElement>::RPNElements && RPNBuilder<RPNElement>::extractRPN() &&
{
    return std::move(rpn_elements);
}

template <typename RPNElement>
void RPNBuilder<RPNElement>::traverseTree(const RPNBuilderTreeNode & node)
{
    RPNElement element;

    if (node.isFunction())
    {
        auto function_node = node.toFunctionNode();

        if constexpr (!RPNBuilderTraits<RPNElement>::expand_index_hint)
        {
            if (function_node.getFunctionName() == "indexHint")
            {
                element.function = RPNElement::ALWAYS_TRUE;
                rpn_elements.emplace_back(std::move(element));
                return;
            }
        }

        if (extractLogicalOperatorFromTree(function_node, element))
        {
            size_t arguments_size = function_node.getArgumentsSize();

            for (size_t argument_index = 0; argument_index < arguments_size; ++argument_index)
            {
                auto function_node_argument = function_node.getArgumentAt(argument_index);
                traverseTree(function_node_argument);

                /** The first part of the condition is for the correct support of `and` and `or` functions of arbitrary arity
                      * - in this case `n - 1` elements are added (where `n` is the number of arguments).
                      */
                if (argument_index != 0 || element.function == RPNElement::FUNCTION_NOT)
                    rpn_elements.emplace_back(std::move(element)); /// NOLINT(bugprone-use-after-move,hicpp-invalid-access-moved)
            }

            if (arguments_size == 0 && function_node.getFunctionName() == "indexHint")
            {
                element.function = RPNElement::ALWAYS_TRUE;
                rpn_elements.emplace_back(std::move(element));
            }

            return;
        }
    }

    if (!extract_atom_from_tree_function(node, element))
        element.function = RPNElement::FUNCTION_UNKNOWN;

    rpn_elements.emplace_back(std::move(element));
}

template <typename RPNElement>
bool RPNBuilder<RPNElement>::extractLogicalOperatorFromTree(const RPNBuilderFunctionTreeNode & function_node, RPNElement & out)
{
    /** Functions AND, OR, NOT.
          * Also a special function `indexHint` - works as if instead of calling a function there are just parentheses
          * (or, the same thing - calling the function `and` from one argument).
          */

    auto function_name = function_node.getFunctionName();
    if (function_name == "not")
    {
        if (function_node.getArgumentsSize() != 1)
            return false;

        out.function = RPNElement::FUNCTION_NOT;
    }
    else
    {
        if (function_name == "and" || function_name == "indexHint")
            out.function = RPNElement::FUNCTION_AND;
        else if (function_name == "or")
            out.function = RPNElement::FUNCTION_OR;
        else
            return false;
    }

    return true;
}

/// Estimating selectivity is the one use that must not descend into `indexHint`.
template <>
struct RPNBuilderTraits<ConditionSelectivityEstimator::RPNElement>
{
    static constexpr bool expand_index_hint = false;
};

template class RPNBuilder<KeyCondition::RPNElement>;
template class RPNBuilder<ConditionSelectivityEstimator::RPNElement>;
template class RPNBuilder<MergeTreeConditionBloomFilterText::RPNElement>;
template class RPNBuilder<MergeTreeIndexConditionBloomFilter::RPNElement>;
template class RPNBuilder<MergeTreeIndexConditionText::RPNElement>;
}
