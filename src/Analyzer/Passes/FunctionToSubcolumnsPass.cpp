#include <Analyzer/Passes/FunctionToSubcolumnsPass.h>
#include <DataTypes/IDataType.h>

#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeFixedString.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeVariant.h>
#include <DataTypes/hasNullable.h>
#include <DataTypes/DataTypeQBit.h>
#include <DataTypes/DataTypeObject.h>
#include <DataTypes/DataTypeFunction.h>
#include <DataTypes/NestedUtils.h>
#include <DataTypes/Serializations/SerializationArray.h>
#include <DataTypes/Serializations/SerializationMap.h>
#include <DataTypes/Serializations/SerializationNullable.h>
#include <DataTypes/Serializations/SerializationObjectCombinedPath.h>
#include <DataTypes/Serializations/SerializationObjectDistinctPaths.h>
#include <DataTypes/Serializations/SerializationString.h>
#include <DataTypes/Serializations/SerializationTuple.h>
#include <DataTypes/Serializations/SerializationVariant.h>

#include <Storages/IStorage.h>

#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>

#include <Functions/FunctionFactory.h>

#include <Interpreters/Context.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/convertFieldToType.h>

#include <Analyzer/AggregationUtils.h>
#include <Analyzer/ColumnNode.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/InDepthQueryTreeVisitor.h>
#include <Analyzer/LambdaNode.h>
#include <Analyzer/JoinNode.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/TableFunctionNode.h>
#include <Analyzer/TableNode.h>
#include <Analyzer/UnionNode.h>
#include <Analyzer/Utils.h>

#include <Planner/PlannerJoinTree.h>

#include <Common/NaNUtils.h>
#include <Common/SipHash.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/Settings.h>
#include <Formats/FormatSettings.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>

#include <boost/algorithm/string/predicate.hpp>

#include <algorithm>
#include <functional>
#include <span>
#include <stack>
#include <string_view>


namespace DB
{

namespace Setting
{
    extern const SettingsMap additional_table_filters;
    extern const SettingsBool group_by_use_nulls;
    extern const SettingsBool json_type_escape_dots_in_keys;
    extern const SettingsBool join_use_nulls;
    extern const SettingsBool optimize_functions_to_subcolumns;
    extern const SettingsBool optimize_use_projections;
}

namespace
{

/// Wrapper storages answer these predicates by walking what they wrap, so they are memoized per visitor.
struct SubcolumnSupportAnswers
{
    bool all_transformers;
    std::optional<bool> tuple_element_only;
    std::optional<bool> map_keys_and_values;
    std::optional<bool> bucketed_map_serialization;
    std::optional<bool> normalized_map_keys;
};

using SubcolumnSupportCache = std::unordered_map<const IStorage *, SubcolumnSupportAnswers>;

SubcolumnSupportAnswers & getSubcolumnSupportAnswers(const IStorage & storage, SubcolumnSupportCache & cache)
{
    auto it = cache.find(&storage);
    if (it == cache.end())
        it = cache.emplace(
            &storage,
            SubcolumnSupportAnswers{storage.supportsOptimizationToSubcolumns(), std::nullopt, std::nullopt, std::nullopt, std::nullopt}).first;
    return it->second;
}

bool getStorageBucketedMapSerialization(const IStorage & storage, SubcolumnSupportCache & cache)
{
    auto & answers = getSubcolumnSupportAnswers(storage, cache);
    if (!answers.bucketed_map_serialization)
        answers.bucketed_map_serialization = storage.hasBucketedMapSerialization();
    return *answers.bucketed_map_serialization;
}

bool getStorageNormalizedMapKeys(const IStorage & storage, SubcolumnSupportCache & cache)
{
    auto & answers = getSubcolumnSupportAnswers(storage, cache);
    if (!answers.normalized_map_keys)
        answers.normalized_map_keys = storage.hasNormalizedMapKeys();
    return *answers.normalized_map_keys;
}

bool typeContainsAnyMap(const IDataType & type)
{
    if (isMap(type))
        return true;
    for (size_t i = 0; i < type.getNumberOfChildren(); ++i)
    {
        if (typeContainsAnyMap(*type.getChild(i)))
            return true;
    }
    return false;
}

bool columnsContainAnyMap(const ColumnsDescription & columns)
{
    for (const auto & column : columns)
    {
        if (typeContainsAnyMap(*column.type))
            return true;
    }
    return false;
}

struct ColumnContext
{
    NameAndTypePair column;
    TableExpressionNodePtr column_source;
    ContextPtr context;
    SubcolumnSupportCache & subcolumn_support_cache;
    bool in_correlated_subquery = false;
};

/// A column source is either a TableNode (`FROM t`) or a TableFunctionNode (`FROM file(...)`).
/// Returns nullptr for anything else, and for an unresolved table function, which carries no storage.
StoragePtr getStorageForColumnSource(const QueryTreeNodePtr & column_source)
{
    if (const auto * table_node = column_source->as<TableNode>())
        return table_node->getStorage();
    if (const auto * table_function_node = column_source->as<TableFunctionNode>(); table_function_node && table_function_node->isResolved())
        return table_function_node->getStorage();
    return nullptr;
}

/// TableFunctionNode::getStorageSnapshot throws when the function is unresolved, so the
/// isResolved check is required, not defensive.
StorageSnapshotPtr getStorageSnapshotForColumnSource(const QueryTreeNodePtr & column_source)
{
    if (const auto * table_node = column_source->as<TableNode>())
        return table_node->getStorageSnapshot();
    if (const auto * table_function_node = column_source->as<TableFunctionNode>(); table_function_node && table_function_node->isResolved())
        return table_function_node->getStorageSnapshot();
    return nullptr;
}

bool columnSourceHasFinal(const QueryTreeNodePtr & column_source)
{
    if (const auto * table_node = column_source->as<TableNode>())
        return table_node->hasTableExpressionModifiers() && table_node->getTableExpressionModifiers()->hasFinal();
    if (const auto * table_function_node = column_source->as<TableFunctionNode>())
        return table_function_node->hasTableExpressionModifiers() && table_function_node->getTableExpressionModifiers()->hasFinal();
    return false;
}

/// FINAL blocks the rewrite unless the engine reports it safe (see supportsSubcolumnOptimizationWithFinal);
/// an unknown storage is treated as unsafe.
bool columnSourceFinalBlocksOptimization(const QueryTreeNodePtr & column_source)
{
    if (!columnSourceHasFinal(column_source))
        return false;
    auto storage = getStorageForColumnSource(column_source);
    return !storage || !storage->supportsSubcolumnOptimizationWithFinal();
}

/// Keyed on the source NODE, not the StorageID: every `file()`/`s3()`/`url()` resolves to
/// `_table_function.<name>`, so two such sources in one query would otherwise share a key.
struct ColumnInSource
{
    const IQueryTreeNode * source = nullptr;
    String column_name;

    bool operator==(const ColumnInSource & rhs) const = default;
};

struct ColumnInSourceHash
{
    size_t operator()(const ColumnInSource & key) const
    {
        SipHash hash;
        hash.update(reinterpret_cast<uintptr_t>(key.source));
        hash.update(key.column_name);
        return hash.get64();
    }
};

template <typename Value>
using ColumnInSourceMap = std::unordered_map<ColumnInSource, Value, ColumnInSourceHash>;
using ColumnInSourceSet = std::unordered_set<ColumnInSource, ColumnInSourceHash>;

ColumnInSource makeColumnInSource(const QueryTreeNodePtr & column_source, const String & column_name)
{
    return ColumnInSource{static_cast<const IQueryTreeNode *>(column_source.get()), column_name};
}

struct IdentifiersToOptimize
{
    /// Identifiers where ALL uses are optimizable (count matches).
    /// Rewritten unconditionally in every clause.
    ColumnInSourceSet everywhere;

    /// Identifiers that also have plain column references, but have at least one
    /// filter-only transformer use in WHERE/PREWHERE. The permission is scoped
    /// to the identifier: another otherwise eligible direct transformer for it
    /// can be rewritten inside WHERE/PREWHERE.
    ColumnInSourceSet filter_only;

    /// Map or enclosing Tuple paths materialized as whole values (via plain `ColumnNode`
    /// or `tupleElement` producing a `Map`/enclosing `Tuple`), for which non-filter
    /// `.key_*`/`.exists_*` rewrites must be suppressed to preserve `GROUP BY` matching
    /// and avoid double-reading the full `Map` alongside its subcolumns.
    ColumnInSourceSet blocked_normalized_map_paths;

    /// `Map` `.key_*` / `.exists_*` subcolumns that appear directly in primary, partition,
    /// sorting, sampling, or skip-index expressions. Rewriting `m['k']` -> `m.key_<k>` in
    /// `WHERE`/`PREWHERE` lets those indexes prune granules even on `basic` parts.
    ColumnInSourceSet indexed_map_subcolumns;

    [[nodiscard]] bool empty() const { return everywhere.empty() && filter_only.empty(); }
};

/// The correlated columns of every subquery on the way down, one entry per query or union level.
/// A column of an outer query that a subquery lists among its correlated columns must never be
/// replaced by a subcolumn inside that subquery: the list would keep naming the whole column,
/// and decorrelation would then look for the subcolumn in a join that carries only the whole
/// column - the query fails with `NOT_FOUND_COLUMN_IN_BLOCK`. Both passes consult this stack,
/// because the second pass can rewrite an identifier that the first pass put into `filter_only`
/// on account of a non-correlated use of the same column elsewhere in the query.
class CorrelatedColumnsStack
{
public:
    void enter(const ListNode & correlated_columns)
    {
        ColumnInSourceSet columns;
        for (const auto & correlated_column : correlated_columns.getNodes())
        {
            const auto * column_node = correlated_column->as<ColumnNode>();
            if (!column_node)
                continue;

            columns.insert(makeColumnInSource(column_node->getColumnSource(), column_node->getColumnName()));
        }

        stack.push_back(std::move(columns));
    }

    void leave() { stack.pop_back(); }

    [[nodiscard]] bool innermostIsCorrelated() const { return !stack.empty() && !stack.back().empty(); }

    [[nodiscard]] bool contains(const ColumnInSource & column_in_source) const
    {
        for (const auto & columns : stack)
            if (columns.contains(column_in_source))
                return true;

        return false;
    }

private:
    std::vector<ColumnInSourceSet> stack;
};

using NodeToSubcolumnTransformer = std::function<void(QueryTreeNodePtr &, FunctionNode &, ColumnContext &)>;

using ChainedNodeToSubcolumnTransformer = std::function<void(
    QueryTreeNodePtr &, FunctionNode &, ColumnContext &,
    std::vector<FunctionNode *> & intermediate_functions)>;

/// Before columns to substream optimization, we need to make sure, that column with such name as substream does not exists, otherwise the optimize will use it instead of substream.
bool sourceHasColumn(const QueryTreeNodePtr & column_source, const String & column_name)
{
    auto storage_snapshot = getStorageSnapshotForColumnSource(column_source);
    if (!storage_snapshot)
        return {};

    return storage_snapshot->tryGetColumn(GetColumnsOptions::All, column_name).has_value();
}

/// True when the source declares a top-level column whose name matches `column_name` up to case.
/// A reader with case-insensitive column matching (e.g. `input_format_orc_case_insensitive_column_matching`)
/// binds a flattened subcolumn name like `a.b` to such a column instead of the tuple element,
/// so the rewrite must not fire.
bool sourceHasColumnCaseInsensitive(const QueryTreeNodePtr & column_source, const String & column_name)
{
    auto snapshot = getStorageSnapshotForColumnSource(column_source);
    if (!snapshot)
        return false;
    return std::ranges::any_of(snapshot->getColumns(GetColumnsOptions::All), [&](const auto & column)
    {
        return boost::iequals(column.name, column_name);
    });
}

using SubcolumnPredicate = std::function<bool(const ISerialization::SubstreamPath &)>;

/// A rewrite means one specific subcolumn of the column - its array sizes, its null map, its Map
/// keys, one Tuple element. Three independent things can make `<column>.<name>` not be it:
///
///  * subcolumn names are flat, so a Tuple element or a JSON path can claim the name with the same
///    type: ``Tuple(`a.size` UInt64, `a` String)`` resolves `c.a.size` to the element, and
///    declaration order decides the winner. Only the substreams path tells them apart.
///  * an enclosing Nullable wraps the subcolumn without changing which substream it is:
///    `Nullable(JSON(`a` Array(Int64)))` resolves `c.a.size0` to `Nullable(UInt64)`, while `length`
///    must give 0 for a NULL row, not NULL. Reachable because `Array` and `Map` cannot be inside
///    `Nullable`, so `c.a` is exposed as a bare `Array` while its own subcolumns are wrapped.
///  * the same flat name can be served by a different column, or by another element of the same one:
///    a `JSON j` with a path `m` answers `j.m.key_k` while a physical `` `j.m` Map `` answers `j.m`,
///    because resolution takes the shortest prefix that can answer it.
///
/// `expected_type` is the type the rewritten expression is declared to produce: a subcolumn that
/// storage resolves to some other type is not the one the expression means.
bool canOptimizeToExpectedSubcolumn(
    const ColumnContext & ctx,
    const String & subcolumn_name,
    const SubcolumnPredicate & is_expected_subcolumn,
    const DataTypePtr & expected_type)
{
    auto storage_snapshot = getStorageSnapshotForColumnSource(ctx.column_source);
    if (!storage_snapshot)
        return false;

    const auto path = tryGetPathOfSubcolumnOfColumn(storage_snapshot, ctx.column.name, subcolumn_name, expected_type);
    return path && is_expected_subcolumn(*path);
}

/// The type of the `size` subcolumn of a String or Nullable(String) column.
/// For Nullable(String) it is Nullable(UInt64) with NULL in the rows where the column is NULL,
/// which is the same as the result of `length`, `empty` and `notEmpty` for these rows.
DataTypePtr getStringSizesSubcolumnType(const ColumnContext & ctx)
{
    DataTypePtr type = make_intrusive<DataTypeUInt64>();
    if (ctx.column.type->isNullable())
        return makeNullable(type);
    return type;
}

void optimizeFunctionStringLength(QueryTreeNodePtr & node, FunctionNode &, ColumnContext & ctx)
{
    /// Replace `length(argument)` with `argument.size`.
    /// `argument` is String or Nullable(String).

    NameAndTypePair column{ctx.column.name + ".size", getStringSizesSubcolumnType(ctx)};
    if (sourceHasColumn(ctx.column_source, column.name)
        || !canOptimizeToExpectedSubcolumn(ctx, column.name, SerializationString::isStringSizesSubcolumn, column.type))
        return;
    node = std::make_shared<ColumnNode>(column, ctx.column_source);
}

template <bool positive>
void optimizeFunctionStringEmpty(QueryTreeNodePtr &, FunctionNode & function_node, ColumnContext & ctx)
{
    /// Replace `empty(argument)` with `equals(argument.size, 0)` if positive.
    /// Replace `notEmpty(argument)` with `notEquals(argument.size, 0)` if not positive.
    /// `argument` is String or Nullable(String).

    NameAndTypePair column{ctx.column.name + ".size", getStringSizesSubcolumnType(ctx)};
    if (sourceHasColumn(ctx.column_source, column.name)
        || !canOptimizeToExpectedSubcolumn(ctx, column.name, SerializationString::isStringSizesSubcolumn, column.type))
        return;
    auto & function_arguments_nodes = function_node.getArguments().getNodes();

    function_arguments_nodes.clear();
    function_arguments_nodes.push_back(std::make_shared<ColumnNode>(column, ctx.column_source));
    function_arguments_nodes.push_back(std::make_shared<ConstantNode>(static_cast<UInt64>(0)));

    const auto * function_name = positive ? "equals" : "notEquals";
    resolveOrdinaryFunctionNodeByName(function_node, function_name, ctx.context);
}

void optimizeFunctionLength(QueryTreeNodePtr & node, FunctionNode &, ColumnContext & ctx)
{
    /// Replace `length(argument)` with `argument.size0`.
    /// `argument` may be Array or Map.

    NameAndTypePair column{ctx.column.name + ".size0", make_intrusive<DataTypeUInt64>()};
    if (sourceHasColumn(ctx.column_source, column.name)
        || !canOptimizeToExpectedSubcolumn(ctx, column.name, SerializationArray::isArraySizesSubcolumn, column.type))
        return;

    node = std::make_shared<ColumnNode>(column, ctx.column_source);
}

template <bool positive>
void optimizeFunctionEmpty(QueryTreeNodePtr &, FunctionNode & function_node, ColumnContext & ctx)
{
    /// Replace `empty(argument)` with `equals(argument.size0, 0)` if positive.
    /// Replace `notEmpty(argument)` with `notEquals(argument.size0, 0)` if not positive.
    /// `argument` may be Array or Map.

    NameAndTypePair column{ctx.column.name + ".size0", make_intrusive<DataTypeUInt64>()};
    if (sourceHasColumn(ctx.column_source, column.name)
        || !canOptimizeToExpectedSubcolumn(ctx, column.name, SerializationArray::isArraySizesSubcolumn, column.type))
        return;

    auto & function_arguments_nodes = function_node.getArguments().getNodes();

    function_arguments_nodes.clear();
    function_arguments_nodes.push_back(std::make_shared<ColumnNode>(column, ctx.column_source));
    function_arguments_nodes.push_back(std::make_shared<ConstantNode>(static_cast<UInt64>(0)));

    const auto * function_name = positive ? "equals" : "notEquals";
    function_node.markAsOperator();
    resolveOrdinaryFunctionNodeByName(function_node, function_name, ctx.context);
}

void optimizeFunctionArrayElementForMap(QueryTreeNodePtr & node, FunctionNode & function_node, ColumnContext & ctx)
{
    /// On `map_normalize_keys` tables, normalizable `Map` lookups go exclusively through
    /// `tryResolveNormalizedMapRead` (which verifies physical leaves and regular-subcolumn shadowing).
    /// Non-normalizable Maps (e.g. `Map(Dynamic, V)`) or non-Tuple nested Maps (e.g. `JSON` typed paths)
    /// may still use the bucketed rewrite if `with_buckets` is enabled.
    if (const auto storage = getStorageForColumnSource(ctx.column_source);
        storage && getStorageNormalizedMapKeys(*storage, ctx.subcolumn_support_cache)
        && (DataTypeMap::hasNormalizableMaps(*ctx.column.type)
            || !getStorageBucketedMapSerialization(*storage, ctx.subcolumn_support_cache)))
        return;

    /// Replace `m['key']` (which is internally `arrayElement(m, 'key')`) with the subcolumn `m.key_<serialized_key>`.
    auto & function_arguments_nodes = function_node.getArguments().getNodes();
    if (function_arguments_nodes.size() != 2)
        return;

    /// The key must be a compile-time constant — dynamic key lookups cannot be rewritten to a fixed subcolumn.
    const auto * second_argument_constant_node = function_arguments_nodes[1]->as<ConstantNode>();
    if (!second_argument_constant_node || second_argument_constant_node->isMasked())
        return;

    const auto & data_type_map = assert_cast<const DataTypeMap &>(*ctx.column.type);
    const auto & key_type = data_type_map.getKeyType();

    Field key_value = second_argument_constant_node->getValue();
    if (isEnum(key_type))
    {
        /// A map with Enum keys can be indexed either by the name of the enum value or by its numeric value.
        /// Convert both forms to the numeric value of the enum. This also rejects a value that is not in
        /// the Enum at all, which has no name and hence no key subcolumn, while `arrayElement` returns
        /// the default value for it.
        key_value = tryConvertFieldToType(key_value, *key_type);
        if (key_value.isNull())
            return;
    }

    auto tmp_key_column = key_type->createColumn();
    /// Verify that the constant value is compatible with the map's key type.
    if (!tmp_key_column->tryInsert(key_value))
        return;

    /// Serialize the key to its text representation to construct the subcolumn name,
    /// e.g. the string key "foo" becomes the subcolumn suffix "key_foo".
    WriteBufferFromOwnString buf;
    key_type->getDefaultSerialization()->serializeText(*tmp_key_column, 0, buf, getDefaultFormatSettings());
    String subcolumn_name = String(DataTypeMap::KEY_SUBCOLUMN_PREFIX) + buf.str();

    /// The resulting subcolumn has the map's value type, e.g. `m.key_foo : V` for `Map(K, V)`.
    NameAndTypePair column{ctx.column.name + "." + subcolumn_name, data_type_map.getValueType()};
    if (sourceHasColumn(ctx.column_source, column.name)
        || !canOptimizeToExpectedSubcolumn(ctx, column.name, SerializationMap::isKeyValueSubcolumn, column.type))
        return;

    node = std::make_shared<ColumnNode>(column, ctx.column_source);
}

/// Forward declaration: the chained transformer also handles the single-key case.
void optimizeJSONArrayElementChain(
    QueryTreeNodePtr & node, FunctionNode & function_node, ColumnContext & ctx,
    std::vector<FunctionNode *> & intermediate_functions);

/// Thin wrapper for the single-level registration in node_transformers.
/// Delegates to the chained transformer with empty intermediates.
void optimizeFunctionArrayElementForJSON(QueryTreeNodePtr & node, FunctionNode & function_node, ColumnContext & ctx)
{
    std::vector<FunctionNode *> empty;
    optimizeJSONArrayElementChain(node, function_node, ctx, empty);
}

std::optional<String> getElementSubcolumnName(const Field & value, const DataTypeTuple & data_type_tuple)
{
    const auto & names = data_type_tuple.getElementNames();

    if (value.getType() == Field::Types::String)
    {
        const auto & name = value.safeGet<String>();
        auto pos = data_type_tuple.tryGetPositionByName(name);

        if (!pos)
            return {};

        return name;
    }

    if (value.getType() == Field::Types::UInt64)
    {
        size_t index = value.safeGet<UInt64>();

        if (index == 0 || index > names.size())
            return {};

        return names[index - 1];
    }

    /// Signed indices can address elements from the end of the tuple.
    if (value.getType() == Field::Types::Int64)
    {
        ssize_t index = value.safeGet<Int64>();
        ssize_t size = names.size();

        if (index == 0 || index < -size || index > size)
            return {};

        if (index > 0)
            return names[index - 1];
        else
            return names[size + index];
    }

    return {};
}

std::optional<String> getElementSubcolumnName(const Field & value, const DataTypeVariant & data_type_variant)
{
    if (value.getType() != Field::Types::String)
        return {};

    const auto & name = value.safeGet<String>();
    auto discr = data_type_variant.tryGetVariantDiscriminator(name);

    if (!discr)
        return {};

    return name;
}

std::optional<String> getElementSubcolumnName(const Field & value, const DataTypeQBit & data_type_qbit)
{
    size_t index = 0;

    if (value.getType() == Field::Types::UInt64)
        index = value.safeGet<UInt64>();
    else
        return {};

    if (index == 0 || index > data_type_qbit.getElementSize() * data_type_qbit.getNumStrides())
        return {};

    return toString(index);
}

/// True when `element_name` and some nested path of `tuple` flatten to the same dotted name, so
/// `<column>.<element_name>` no longer identifies one element: an exact element-name lookup binds
/// the dotted element while a prefix walk over a file schema binds the nested one.
bool tupleElementNameIsAmbiguousWhenFlattened(const DataTypeTuple & tuple, const String & element_name)
{
    std::string_view name = element_name;
    for (size_t dot = name.find('.'); dot != std::string_view::npos; dot = name.find('.', dot + 1))
    {
        auto head = name.substr(0, dot);
        auto tail = name.substr(dot + 1);
        /// Case-insensitively, because a reader may match field names that way.
        if (!head.empty() && !tail.empty()
            && (tuple.tryGetPositionByName(head) || tuple.tryGetPositionByName(head, /*case_insensitive=*/true)))
            return true;
    }
    return false;
}

/// True when the element name is a bare ordinal that is not guaranteed to occur in the file schema:
/// an unnamed tuple names its elements "1", "2", ... while a source reading them from a file matches
/// the flattened `<column>.<element>` by string. A source serving subcolumns from its own metadata does have it.
bool tupleElementNameIsOrdinalOnly(const QueryTreeNodePtr & column_source, const DataTypeTuple & tuple, SubcolumnSupportCache & cache)
{
    if (tuple.hasExplicitNames())
        return false;

    auto storage = getStorageForColumnSource(column_source);
    if (!storage)
        return false;

    return !getSubcolumnSupportAnswers(*storage, cache).all_transformers;
}

std::string_view normalizedMapSubcolumnPrefix(const String & function_name)
{
    if (function_name == "arrayElement")
        return DataTypeMap::KEY_SUBCOLUMN_PREFIX;
    /// Lookup returns the value's default for a missing key; only `exists_<key>` distinguishes absence.
    if (function_name == "mapContainsKey")
        return DataTypeMap::EXISTS_SUBCOLUMN_PREFIX;
    return {};
}

bool canFlattenNormalizedMapTupleElement(
    const DataTypeTuple & tuple, const String & element, const StorageSnapshot & snapshot, const String & path)
{
    auto has_dotted_prefix = [](std::string_view value, std::string_view prefix)
    {
        return value.size() > prefix.size() && value[prefix.size()] == '.'
            && boost::iequals(value.substr(0, prefix.size()), prefix);
    };
    /// A top-level column can shadow this path, and dotted siblings can change which Tuple
    /// element owns a longer path (e.g. `a` vs. `a.key_foo`). Neither is safe to flatten.
    return !snapshot.tryGetColumn(GetColumnsOptions::All, path) && std::ranges::none_of(tuple.getElementNames(), [&](const String & sibling)
    {
        return sibling != element && (has_dotted_prefix(sibling, element) || has_dotted_prefix(element, sibling));
    });
}

/// Resolve explicit `tupleElement` calls in expression order, using the same name/ordinal rules
/// as the ordinary Tuple rewrite. A directly referenced Map needs no peeling.
template <typename FunctionNodePtr>
std::optional<NameAndTypePair> peelNormalizedMapTupleElements(
    NameAndTypePair column, std::span<FunctionNodePtr const> intermediates, const IStorage & storage)
{
    for (auto it = intermediates.rbegin(); it != intermediates.rend(); ++it)
    {
        const auto & function = **it;
        const auto & args = function.getArguments().getNodes();
        const auto * tuple = typeid_cast<const DataTypeTuple *>(column.type.get());
        if (!tuple || tuple->getCustomSerialization() || function.getFunctionName() != "tupleElement" || args.size() != 2)
            return {};

        const auto * constant = args[1]->template as<ConstantNode>();
        if (!constant || constant->isMasked() || (!tuple->hasExplicitNames() && !storage.supportsOptimizationToSubcolumns()))
            return {};
        auto element_name = getElementSubcolumnName(constant->getValue(), *tuple);
        if (!element_name)
            return {};
        auto pos = tuple->tryGetPositionByName(*element_name);
        if (!pos)
            return {};

        column.name.push_back('.');
        column.name += *element_name;
        column.type = tuple->getElement(*pos);
    }
    return column;
}

bool canOptimizeMapReadInFilterOnly(
    const IStorage * storage, const String & function_name, bool subcolumn_is_indexed, SubcolumnSupportCache & cache)
{
    if (!storage)
        return false;
    /// `exists_<k>` skips `values` I/O even on `basic` parts, so filter-only PREWHERE is always a win.
    if (function_name == "mapContainsKey")
        return true;
    /// On `basic` parts, `key_<k>` reads the entire `Map`; rewriting it in `filter_only` alongside a
    /// full `Map` read in `SELECT` would read the full `Map` twice across `PREWHERE` and `main`,
    /// unless an explicit index exists on `key_<k>` itself (where granule pruning dominates).
    /// On `with_buckets` parts, `key_<k>` reads only a single bucket, so `filter_only` is beneficial.
    if (function_name == "arrayElement")
        return subcolumn_is_indexed || getStorageBucketedMapSerialization(*storage, cache);
    return false;
}

/// True iff `column_name` resolves to a physical `Map` `key_<k>` or `exists_<k>` leaf subcolumn
/// (at top level or inside plain `Tuple` columns). Indexes and projections defined directly on
/// `m.key_<k>` / `m.exists_<k>` benefit from rewriting `m['k']` -> `m.key_<k>` and
/// `mapContains(m, 'k')` -> `m.exists_<k>`, so they must not block optimization of ancestor `m`.
bool isMapKeyOrExistsSubcolumn(const ColumnsDescription & columns, const String & column_name)
{
    const auto resolved = columns.tryGetColumnOrSubcolumn(GetColumnsOptions::AllPhysical, column_name);
    if (!resolved || !resolved->isSubcolumn())
        return false;

    const String subcolumn_name = resolved->getSubcolumnName();
    std::string_view remaining = subcolumn_name;
    const IDataType * type = resolved->getTypeInStorage().get();
    while (!remaining.empty())
    {
        if (isMap(*type))
            return remaining.starts_with(DataTypeMap::KEY_SUBCOLUMN_PREFIX)
                || remaining.starts_with(DataTypeMap::EXISTS_SUBCOLUMN_PREFIX);

        const auto * tuple = typeid_cast<const DataTypeTuple *>(type);
        if (!tuple || tuple->getCustomSerialization())
            return false;

        const auto & names = tuple->getElementNames();
        const auto element = std::ranges::find_if(names, [&](const String & name)
        {
            return remaining.starts_with(name) && (remaining.size() == name.size() || remaining[name.size()] == '.');
        });
        if (element == names.end())
            return false;

        type = tuple->getElement(element - names.begin()).get();
        remaining.remove_prefix(std::min(remaining.size(), element->size() + 1));
    }
    return false;
}

bool fieldContainsNaN(const Field & field)
{
    switch (field.getType())
    {
        case Field::Types::Float64:
            return isNaN(field.safeGet<Float64>());
        case Field::Types::Tuple:
            return std::ranges::any_of(field.safeGet<Tuple>(), fieldContainsNaN);
        case Field::Types::Array:
            return std::ranges::any_of(field.safeGet<Array>(), fieldContainsNaN);
        case Field::Types::Map:
            return std::ranges::any_of(field.safeGet<Map>(), fieldContainsNaN);
        default:
            return false;
    }
}

std::optional<String> tryEncodeMapKeySubcolumnSuffix(
    const DataTypePtr & map_key_type, const ConstantNode & key_node, const String & function_name)
{
    const Field & raw_value = key_node.getValue();
    if (raw_value.isNull() || fieldContainsNaN(raw_value))
        return {};

    const DataTypePtr raw_type = removeNullable(removeLowCardinality(key_node.getResultType()));
    const DataTypePtr base_key_type = removeLowCardinality(map_key_type);

    /// Fast path for plain `String` keys: the raw bytes are the exact subcolumn suffix
    /// (matching `DataTypeMap::getDynamicSubcolumnData`, including dots, NULs, and empty keys).
    /// Do not rewrite `mapContainsKey` when a `FixedString` needle meets a `String` key: depending
    /// on `Nullable`/`LowCardinality` wrappers, `has` may cast `FixedString` to `String` (stripping
    /// trailing zero padding) rather than comparing raw padded bytes.
    if (isString(map_key_type))
    {
        if (raw_value.getType() != Field::Types::String)
            return {};
        if (isString(raw_type) || (function_name == "arrayElement" && isFixedString(raw_type)))
            return raw_value.safeGet<String>();
        return {};
    }

    if (!DataTypeMap::isKeyComparable(*map_key_type))
        return {};

    /// `ConstantNode::getValue` strips runtime type discriminators (`Variant` / `Dynamic` / `Object`),
    /// so reconstructing the `Field` via `tryInsert` could pick the wrong alternative (e.g. `Bool`
    /// instead of `UInt8` in `Variant(Bool, UInt8)`). Never rewrite when the key type tree contains
    /// any runtime-typed leaf.
    if (hasRuntimeTypedType(map_key_type))
        return {};

    /// `arrayElement(Map(K, V), k)` only supports string/FixedString, integer, UUID, IPv4/IPv6,
    /// Date/Date32/DateTime, and Enum keys (`executeMap` throws `ILLEGAL_TYPE_OF_ARGUMENT` on
    /// Float/Decimal/Tuple/Array/etc.). Never rewrite a call that would throw at runtime.
    if (function_name == "arrayElement")
    {
        const bool supported_by_array_element = isStringOrFixedString(base_key_type)
            || isInteger(base_key_type) || isUUID(base_key_type) || isIPv4(base_key_type) || isIPv6(base_key_type)
            || isDate(base_key_type) || isDate32(base_key_type) || isDateTime(base_key_type) || isEnum(base_key_type);
        if (!supported_by_array_element)
            return {};
    }

    /// Convert the constant to `map_key_type` only under the exact coercions accepted by
    /// `arrayElement` / `mapContainsKey` (`has`): never parse an arbitrary `String` literal
    /// into a numeric/date/UUID key (except `Enum` name lookup).
    /// Only permit lossless element-wise conversion for composite (`Tuple` / `Array`) keys when
    /// every leaf element conversion preserves exact ClickHouse common-type semantics (skipping
    /// cross-type `Tuple`/`Array` conversions because `tryConvertFieldToType` drops `from_type_hint`
    /// on recursive children, which could misinterpret `DateTime` timestamps as `Date32` day numbers
    /// or `Enum` numbers as strings).
    Field key_field;
    if (raw_type->equals(*base_key_type))
    {
        key_field = raw_value;
    }
    else if (function_name == "arrayElement" && isString(base_key_type) && isFixedString(raw_type))
    {
        /// `arrayElement` compares `String` / `LowCardinality(String)` keys against `FixedString`
        /// needles by raw padded bytes. `mapContainsKey` (`has`) casts `FixedString` to `String`
        /// (stripping trailing zero padding) on `LowCardinality(String)` and `Nullable(FixedString)`
        /// paths, so cross-type `FixedString` presence checks must not be rewritten.
        key_field = raw_value;
    }
    else if (function_name == "arrayElement" && isFixedString(base_key_type) && isString(raw_type))
    {
        /// `arrayElement` compares `FixedString(N)` against `String` by exact byte length without
        /// zero-padding. `mapContainsKey` (`has`) strips trailing zero padding on `FixedString` keys
        /// or zero-pads on `LowCardinality(FixedString)`, so do not rewrite it here.
        const auto & str = raw_value.safeGet<String>();
        if (str.size() != assert_cast<const DataTypeFixedString &>(*base_key_type).getN())
            return {};
        key_field = raw_value;
    }
    else if ((isInteger(base_key_type) && isInteger(raw_type))
        || (isEnum(base_key_type)
            && (isString(raw_type) || (function_name == "arrayElement" && isFixedString(raw_type))))
        || (function_name == "mapContainsKey"
            && ((isNumber(base_key_type) && isNumber(raw_type))
                || (isDecimal(base_key_type) && (isNumber(raw_type) || isDecimal(raw_type))))))
    {
        key_field = tryConvertFieldToType(raw_value, *base_key_type, raw_type.get(), {}, /*strict=*/true);
        if (key_field.isNull())
            return {};
    }
    else if (function_name == "mapContainsKey"
        && ((isTuple(base_key_type) && isTuple(raw_type)) || (isArray(base_key_type) && isArray(raw_type))))
    {
        /// Convert composite keys element-by-element while forwarding each element's exact source type
        /// (allowing only exact matches or safe numeric/integer/Decimal coercions without dropping type hints).
        auto convert_element = [](const auto & self, const Field & src, const DataTypePtr & src_t, const DataTypePtr & dst_t) -> Field
        {
            const auto src_base = removeNullable(removeLowCardinality(src_t));
            const auto dst_base = removeNullable(removeLowCardinality(dst_t));
            if (src.isNull())
                return canContainNull(*dst_t) ? Field(Null()) : Field{};
            if (src_base->equals(*dst_base))
                return src;
            if ((isNumber(dst_base) && isNumber(src_base))
                || (isDecimal(dst_base) && (isNumber(src_base) || isDecimal(src_base))))
                return tryConvertFieldToType(src, *dst_base, src_base.get(), {}, /*strict=*/true);
            if (isTuple(dst_base) && isTuple(src_base))
            {
                const auto & src_elems = assert_cast<const DataTypeTuple &>(*src_base).getElements();
                const auto & dst_elems = assert_cast<const DataTypeTuple &>(*dst_base).getElements();
                const auto & src_tup = src.safeGet<Tuple>();
                if (src_elems.size() != dst_elems.size() || src_tup.size() != dst_elems.size())
                    return {};
                Tuple out(dst_elems.size());
                for (size_t i = 0; i < dst_elems.size(); ++i)
                {
                    out[i] = self(self, src_tup[i], src_elems[i], dst_elems[i]);
                    if (out[i].isNull() && !src_tup[i].isNull())
                        return {};
                }
                return Field(std::move(out));
            }
            if (isArray(dst_base) && isArray(src_base))
            {
                const auto & src_elem = assert_cast<const DataTypeArray &>(*src_base).getNestedType();
                const auto & dst_elem = assert_cast<const DataTypeArray &>(*dst_base).getNestedType();
                const auto & src_arr = src.safeGet<Array>();
                Array out(src_arr.size());
                for (size_t i = 0; i < src_arr.size(); ++i)
                {
                    out[i] = self(self, src_arr[i], src_elem, dst_elem);
                    if (out[i].isNull() && !src_arr[i].isNull())
                        return {};
                }
                return Field(std::move(out));
            }
            return {};
        };
        key_field = convert_element(convert_element, raw_value, raw_type, base_key_type);
        if (key_field.isNull())
            return {};
    }
    else
    {
        return {};
    }

    auto expected_key_col = map_key_type->createColumn();
    if (!expected_key_col->tryInsert(key_field))
        return {};

    WriteBufferFromOwnString write_buf;
    const auto key_ser = map_key_type->getDefaultSerialization();
    key_ser->serializeText(*expected_key_col, 0, write_buf, FormatSettings{});
    String suffix = write_buf.str();

    /// Verify lossless round-trip through `DataTypeMap::getDynamicSubcolumnData`'s text parser.
    auto parsed_key_col = map_key_type->createColumn();
    ReadBufferFromString read_buf(suffix);
    if (!key_ser->tryDeserializeWholeText(*parsed_key_col, read_buf, FormatSettings{}) || !read_buf.eof())
        return {};
    if (expected_key_col->compareAt(0, 0, *parsed_key_col, 1) != 0)
        return {};

    return suffix;
}

/// Check the storage path even after peeling: the base `ColumnNode` can itself name a subcolumn.
/// Only plain Tuple elements can lead to a nested `map_normalize_keys` / `with_buckets` leaf,
/// not subcolumns of other types.
std::optional<NameAndTypePair> resolveNormalizedMapTarget(
    const StorageSnapshot & snapshot, const NameAndTypePair & column, const String * required_storage_root)
{
    if (!isMap(column.type) || !DataTypeMap::hasNormalizableMaps(*column.type))
        return {};
    /// Use the snapshot's storage name and type, not a split at the first dot: even a root can contain dots.
    auto target = snapshot.tryGetColumn(GetColumnsOptions(GetColumnsOptions::AllPhysical).withRegularSubcolumns(), column.name);
    if (!target || !target->type->equals(*column.type))
        return {};
    if (required_storage_root && (!target->isSubcolumn() || target->getNameInStorage() != *required_storage_root))
        return {};
    if (!target->isSubcolumn())
        return target;

    String path = target->getNameInStorage();
    const auto subcolumn_name = target->getSubcolumnName();
    std::string_view remaining = subcolumn_name;
    const auto * type = target->getTypeInStorage().get();
    while (!remaining.empty())
    {
        const auto * tuple = typeid_cast<const DataTypeTuple *>(type);
        if (!tuple || tuple->getCustomSerialization())
            return {};
        const auto & names = tuple->getElementNames();
        /// Match a whole element name: a literal dotted name is allowed when unambiguous.
        const auto element = std::ranges::find_if(names, [&](const String & name)
        {
            return remaining.starts_with(name) && (remaining.size() == name.size() || remaining[name.size()] == '.');
        });
        if (element == names.end())
            return {};
        path.push_back('.');
        path += *element;
        if (!canFlattenNormalizedMapTupleElement(*tuple, *element, snapshot, path))
            return {};
        type = tuple->getElement(element - names.begin()).get();
        remaining.remove_prefix(std::min(remaining.size(), element->size() + 1));
    }
    return type->equals(*column.type) ? target : std::nullopt;
}

struct NormalizedMapRead
{
    NameAndTypePair subcolumn;
    String map_name;
};

/// Shared by Analyzer and shard Planner: replace a literal lookup or presence check on a physical
/// comparable-key `Map` (possibly inside a plain `Tuple`) on `map_normalize_keys` or `with_buckets`
/// tables only if the generated subcolumn name resolves to the same storage root and result type.
std::optional<NormalizedMapRead> tryResolveNormalizedMapRead(
    const FunctionNode & function, const ColumnNode & base_column, const TableExpressionNodePtr & source,
    std::span<FunctionNode * const> intermediates = {},
    SubcolumnSupportCache * subcolumn_support_cache = nullptr)
{
    const auto prefix = normalizedMapSubcolumnPrefix(function.getFunctionName());
    const auto & args = function.getArguments().getNodes();
    /// Keep expressions on `ALIAS` columns so the logical column's access check remains in place.
    if (prefix.empty() || args.size() != 2 || base_column.hasExpression())
        return {};
    const auto & base_type = base_column.getColumnType();
    if (intermediates.empty() ? !isMap(base_type) : !isTuple(base_type))
        return {};
    /// Dynamic keys have no fixed subcolumn. Masked constants must not become visible identifiers.
    const auto * key = args[1]->as<ConstantNode>();
    if (!key || key->isMasked())
        return {};
    const auto storage = getStorageForColumnSource(source);
    if (!storage)
        return {};
    const bool has_normalized = subcolumn_support_cache
        ? getStorageNormalizedMapKeys(*storage, *subcolumn_support_cache)
        : storage->hasNormalizedMapKeys();
    const bool has_bucketed = has_normalized || (subcolumn_support_cache
        ? getStorageBucketedMapSerialization(*storage, *subcolumn_support_cache)
        : storage->hasBucketedMapSerialization());
    if (!has_normalized && !has_bucketed)
        return {};
    const auto snapshot = getStorageSnapshotForColumnSource(source);
    if (!snapshot)
        return {};

    std::optional<String> required_storage_root;
    if (!intermediates.empty())
    {
        auto base_target = snapshot->tryGetColumn(
            GetColumnsOptions(GetColumnsOptions::AllPhysical).withRegularSubcolumns(), base_column.getColumnName());
        if (!base_target)
            return {};
        required_storage_root = base_target->getNameInStorage();
    }

    auto leaf = peelNormalizedMapTupleElements(base_column.getColumn(), intermediates, *storage);
    if (!leaf)
        return {};
    auto target = resolveNormalizedMapTarget(*snapshot, *leaf, required_storage_root ? &*required_storage_root : nullptr);
    if (!target)
        return {};

    const auto & map_type = assert_cast<const DataTypeMap &>(*leaf->type);
    const auto key_suffix = tryEncodeMapKeySubcolumnSuffix(map_type.getKeyType(), *key, function.getFunctionName());
    if (!key_suffix)
        return {};

    String name;
    name.reserve(leaf->name.size() + 1 + prefix.size() + key_suffix->size());
    name += leaf->name;
    name.push_back('.');
    name += prefix;
    name += *key_suffix;
    /// Declared columns and regular subcolumns take precedence over generated key names.
    if (snapshot->tryGetColumn(GetColumnsOptions(GetColumnsOptions::All).withRegularSubcolumns(), name))
        return {};
    auto read = snapshot->tryGetColumn(GetColumnsOptions(GetColumnsOptions::All).withSubcolumns(), name);
    if (!read || !read->isSubcolumn() || read->getNameInStorage() != target->getNameInStorage())
        return {};
    const auto & result_type = function.getResultType();
    if (!read->type->equals(*result_type))
    {
        if (prefix != DataTypeMap::KEY_SUBCOLUMN_PREFIX)
            return {};
        /// `arrayElement` strips `LowCardinality` and propagates nullability from its key.
        auto expected_type = recursiveRemoveLowCardinality(read->type);
        if (isNullableOrLowCardinalityNullable(args[1]->getResultType()) && expected_type->canBeInsideNullable())
            expected_type = makeNullable(expected_type);
        if (!expected_type->equals(*result_type))
            return {};
    }
    return NormalizedMapRead{std::move(*read), std::move(leaf->name)};
}

template <typename DataType>
void optimizeElementToSubcolumn(QueryTreeNodePtr & node, FunctionNode & function_node, ColumnContext & ctx)
{
    /// Replace `tupleElement` and `variantElement` with reads of their element subcolumns.

    auto & function_arguments_nodes = function_node.getArguments().getNodes();
    if (function_arguments_nodes.size() != 2)
        return;

    const auto * second_argument_constant_node = function_arguments_nodes[1]->as<ConstantNode>();
    if (!second_argument_constant_node)
        return;

    const auto & result_type = function_node.getResultType();
    /// `tupleElement` fills defaults for outer NULLs when the element cannot represent NULL,
    /// whereas the corresponding storage subcolumn retains the values beneath the parent null map.
    if (ctx.column.type->isNullable() && !canContainNull(*result_type))
        return;

    const auto & data_type_concrete = assert_cast<const DataType &>(*removeNullable(ctx.column.type));
    auto subcolumn_name = getElementSubcolumnName(second_argument_constant_node->getValue(), data_type_concrete);

    if (!subcolumn_name)
        return;

    NameAndTypePair column{ctx.column.name + "." + *subcolumn_name, result_type};

    if constexpr (std::is_same_v<DataType, DataTypeTuple>)
        if (tupleElementNameIsAmbiguousWhenFlattened(data_type_concrete, *subcolumn_name)
            || sourceHasColumnCaseInsensitive(ctx.column_source, column.name)
            || tupleElementNameIsOrdinalOnly(ctx.column_source, data_type_concrete, ctx.subcolumn_support_cache))
            return;

    /// ``Tuple(`t.a` UInt64, t Tuple(a UInt64))`` resolves `c.t.a` to the sibling, not to `t`.`a`.
    SubcolumnPredicate is_expected_subcolumn;
    if constexpr (std::is_same_v<DataType, DataTypeVariant>)
        is_expected_subcolumn = [&](const auto & path) { return SerializationVariant::isElementSubcolumn(path, *subcolumn_name); };
    else
        is_expected_subcolumn = [&](const auto & path) { return SerializationTuple::isElementSubcolumn(path, *subcolumn_name); };

    if (sourceHasColumn(ctx.column_source, column.name)
        || !canOptimizeToExpectedSubcolumn(ctx, column.name, is_expected_subcolumn, column.type))
        return;
    node = std::make_shared<ColumnNode>(column, ctx.column_source);
}

/// Replace `tupleElement(arr, 'a')` over `Array(Tuple(...))` with a read of the array of the element `arr.a`.
void optimizeArrayTupleElementToSubcolumn(QueryTreeNodePtr & node, FunctionNode & function_node, ColumnContext & ctx)
{
    auto & function_arguments_nodes = function_node.getArguments().getNodes();
    if (function_arguments_nodes.size() != 2)
        return;

    const auto * second_argument_constant_node = function_arguments_nodes[1]->as<ConstantNode>();
    if (!second_argument_constant_node)
        return;

    /// `ctx.column` is the column behind a trivial `ALIAS` (`z ALIAS arr`). A grant on `z` is enough to read `z`,
    /// while `arr.a` needs a grant on `arr`, so `tupleElement(z, 'a')` is left as it is.
    const auto * first_argument_column_node = function_arguments_nodes[0]->as<ColumnNode>();
    if (!first_argument_column_node || first_argument_column_node->hasExpression())
        return;

    const auto * tuple_type = typeid_cast<const DataTypeTuple *>(assert_cast<const DataTypeArray &>(*ctx.column.type).getNestedType().get());
    if (!tuple_type)
        return;

    auto element_name = getElementSubcolumnName(second_argument_constant_node->getValue(), *tuple_type);
    if (!element_name
        || tupleElementNameIsAmbiguousWhenFlattened(*tuple_type, *element_name)
        || tupleElementNameIsOrdinalOnly(ctx.column_source, *tuple_type, ctx.subcolumn_support_cache))
        return;

    NameAndTypePair column{ctx.column.name + "." + *element_name, function_node.getResultType()};
    if (sourceHasColumn(ctx.column_source, column.name) || sourceHasColumnCaseInsensitive(ctx.column_source, column.name))
        return;

    auto is_expected_subcolumn = [&](const ISerialization::SubstreamPath & path)
    {
        return path.size() == 2 && path[0].type == ISerialization::Substream::ArrayElements && SerializationTuple::isElementSubcolumn(path, *element_name);
    };

    if (!canOptimizeToExpectedSubcolumn(ctx, column.name, is_expected_subcolumn, column.type))
        return;
    node = std::make_shared<ColumnNode>(column, ctx.column_source);
}

void optimizeDistinctJSONPaths(QueryTreeNodePtr & node, FunctionNode &, ColumnContext & ctx)
{
    /// Replace distinctJSONPaths(json) to arraySort(groupUniqArrayArray(json.__special_subcolumn_name_for_distinct_paths_calculation))
    NameAndTypePair column{ctx.column.name + "." + DataTypeObject::SPECIAL_SUBCOLUMN_NAME_FOR_DISTINCT_PATHS_CALCULATION, make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>())};

    if (sourceHasColumn(ctx.column_source, column.name)
        || !canOptimizeToExpectedSubcolumn(ctx, column.name, SerializationObjectDistinctPaths::isDistinctPathsSubcolumn, column.type))
        return;

    auto new_column_node = std::make_shared<ColumnNode>(column, ctx.column_source);
    auto function_group_uniq_array_node = std::make_shared<FunctionNode>("groupUniqArrayArray");
    function_group_uniq_array_node->getArguments().getNodes().push_back(std::move(new_column_node));
    resolveAggregateFunctionNodeByName(*function_group_uniq_array_node, "groupUniqArrayArray");

    auto function_array_sort_node = std::make_shared<FunctionNode>("arraySort");
    function_array_sort_node->getArguments().getNodes().push_back(std::move(function_group_uniq_array_node));
    resolveOrdinaryFunctionNodeByName(*function_array_sort_node, "arraySort", ctx.context);

    node = std::move(function_array_sort_node);
}

bool optimizeMapFunctionToKeys(FunctionNode & function_node, ColumnContext & ctx)
{
    const auto & data_type_map = assert_cast<const DataTypeMap &>(*ctx.column.type);

    /// No case-insensitive check here: a format reader that binds names up to case is asked for the whole map `m` and `m.keys` is
    /// extracted from it (see filterTupleColumnsToRead), so a top-level `M.keys` cannot shadow it. Other storages are case-sensitive.
    NameAndTypePair column{ctx.column.name + ".keys", make_intrusive<DataTypeArray>(data_type_map.getKeyType())};
    if (sourceHasColumn(ctx.column_source, column.name)
        || !canOptimizeToExpectedSubcolumn(ctx, column.name, SerializationMap::isKeysSubcolumn, column.type))
        return false;

    auto & function_arguments_nodes = function_node.getArguments().getNodes();
    if (function_arguments_nodes.size() != 2)
        return false;

    function_arguments_nodes[0] = std::make_shared<ColumnNode>(column, ctx.column_source);
    return true;
}

void optimizeFunctionMapContainsKey(QueryTreeNodePtr &, FunctionNode & function_node, ColumnContext & ctx)
{
    /// Replace `mapContainsKey(map_argument, argument)` with `has(map_argument.keys, argument)`.
    if (optimizeMapFunctionToKeys(function_node, ctx))
        resolveOrdinaryFunctionNodeByName(function_node, "has", ctx.context);
}

void optimizeFunctionHasForMap(QueryTreeNodePtr &, FunctionNode & function_node, ColumnContext & ctx)
{
    /// Replace `has(map_argument, argument)` and `notHas(map_argument, argument)` with the same
    /// function over `map_argument.keys`.
    const auto & data_type_map = assert_cast<const DataTypeMap &>(*ctx.column.type);

    /// The Map implementation removes LowCardinality before comparing keys. Rewriting to the
    /// keys subcolumn would use the Array(LowCardinality) path and can change comparisons for
    /// values such as a FixedString needle wider than the Map key type.
    if (WhichDataType(data_type_map.getKeyType()).isLowCardinality())
        return;

    if (optimizeMapFunctionToKeys(function_node, ctx))
    {
        const auto function_name = function_node.getFunctionName();
        resolveOrdinaryFunctionNodeByName(function_node, function_name, ctx.context);
    }
}

template <size_t map_element>
void optimizeFunctionMapContainsLike(QueryTreeNodePtr & node, FunctionNode & function_node, ColumnContext & ctx)
{
    static_assert(map_element <= 1);

    const auto & function_arguments_nodes = function_node.getArguments().getNodes();
    if (function_arguments_nodes.size() != 2)
        return;

    /// The Map LIKE adapter evaluates the pattern once per input row before traversing the Map.
    /// Keep arbitrary expressions out of the synthesized lambda, where they would be evaluated
    /// once per Map element (or not at all for an empty Map). Only physical columns and constants
    /// preserve the original evaluation scope. An expression-backed ColumnNode, such as an ALIAS
    /// column, has the same evaluation-scope problem as any other expression.
    const auto & pattern_node = function_arguments_nodes[1];
    if (const auto * pattern_column_node = pattern_node->as<ColumnNode>())
    {
        if (pattern_column_node->hasExpression())
            return;

        const auto pattern_source = pattern_column_node->getColumnSource();
        if (!pattern_source->as<TableNode>() && !pattern_source->as<TableFunctionNode>())
            return;
    }
    else if (!pattern_node->as<ConstantNode>())
        return;

    const auto & data_type_map = assert_cast<const DataTypeMap &>(*ctx.column.type);
    auto map_element_type = map_element == 0 ? data_type_map.getKeyType() : data_type_map.getValueType();
    /// The Map LIKE adapter removes LowCardinality before calling LIKE. Keep the
    /// original path when the searched Map element or pattern is LowCardinality;
    /// the unused Map element is not passed to LIKE.
    /// It also propagates a NULL pattern, while arrayExists treats a NULL lambda result as false.
    const auto & pattern_type = function_arguments_nodes[1]->getResultType();
    if (WhichDataType(map_element_type).isLowCardinality()
        || WhichDataType(pattern_type).isLowCardinality()
        || WhichDataType(pattern_type).isNullable())
        return;

    auto subcolumn_type = make_intrusive<DataTypeArray>(map_element_type);

    NameAndTypePair subcolumn{ctx.column.name + (map_element == 0 ? ".keys" : ".values"), subcolumn_type};
    /// Case-sensitive check only, for the same reason as in optimizeMapFunctionToKeys.
    if (sourceHasColumn(ctx.column_source, subcolumn.name)
        || !canOptimizeToExpectedSubcolumn(
            ctx,
            subcolumn.name,
            map_element == 0 ? SerializationMap::isKeysSubcolumn : SerializationMap::isValuesSubcolumn,
            subcolumn.type))
        return;

    auto lambda_arguments = std::make_shared<LambdaArgumentsNode>(Names{"x"});
    lambda_arguments->resolve(DataTypes{map_element_type});

    auto lambda_element = std::make_shared<ColumnNode>(NameAndTypePair{"x", map_element_type}, lambda_arguments);

    auto like_function = std::make_shared<FunctionNode>("like");
    like_function->markAsOperator();
    /// The resolved Map LIKE node may be shared by multiple alias references. Keep its pattern
    /// argument intact while attaching the same node to the synthesized lambda.
    like_function->getArguments().getNodes() = {std::move(lambda_element), function_arguments_nodes[1]};
    resolveOrdinaryFunctionNodeByName(*like_function, "like", ctx.context);

    auto lambda_type = make_intrusive<DataTypeFunction>(DataTypes{map_element_type}, like_function->getResultType());
    auto lambda = std::make_shared<LambdaNode>(std::move(lambda_arguments), std::move(like_function), true, std::move(lambda_type));

    auto array_exists = std::make_shared<FunctionNode>("arrayExists");
    array_exists->getArguments().getNodes() = {std::move(lambda), std::make_shared<ColumnNode>(subcolumn, ctx.column_source)};
    resolveOrdinaryFunctionNodeByName(*array_exists, "arrayExists", ctx.context);

    node = std::move(array_exists);
}

[[clang::no_destroy]] std::map<std::pair<TypeIndex, String>, NodeToSubcolumnTransformer> node_transformers =
{
    {
        {TypeIndex::String, "length"}, optimizeFunctionStringLength,
    },
    {
        {TypeIndex::String, "empty"}, optimizeFunctionStringEmpty<true>,
    },
    {
        {TypeIndex::String, "notEmpty"}, optimizeFunctionStringEmpty<false>,
    },
    {
        {TypeIndex::Array, "length"}, optimizeFunctionLength,
    },
    {
        {TypeIndex::Array, "empty"}, optimizeFunctionEmpty<true>,
    },
    {
        {TypeIndex::Array, "notEmpty"}, optimizeFunctionEmpty<false>,
    },
    {
        {TypeIndex::Map, "length"}, optimizeFunctionLength,
    },
    {
        {TypeIndex::Map, "empty"}, optimizeFunctionEmpty<true>,
    },
    {
        {TypeIndex::Map, "notEmpty"}, optimizeFunctionEmpty<false>,
    },
    {
        {TypeIndex::Map, "mapKeys"},
        [](QueryTreeNodePtr & node, FunctionNode &, ColumnContext & ctx)
        {
            /// Replace `mapKeys(map_argument)` with `map_argument.keys`
            const auto & data_type_map = assert_cast<const DataTypeMap &>(*ctx.column.type);
            auto key_type = make_intrusive<DataTypeArray>(data_type_map.getKeyType());

            NameAndTypePair column{ctx.column.name + ".keys", key_type};
            if (sourceHasColumn(ctx.column_source, column.name)
                || !canOptimizeToExpectedSubcolumn(ctx, column.name, SerializationMap::isKeysSubcolumn, column.type))
                return;
            node = std::make_shared<ColumnNode>(column, ctx.column_source);
        },
    },
    {
        {TypeIndex::Map, "mapValues"},
        [](QueryTreeNodePtr & node, FunctionNode &, ColumnContext & ctx)
        {
            /// Replace `mapValues(map_argument)` with `map_argument.values`
            const auto & data_type_map = assert_cast<const DataTypeMap &>(*ctx.column.type);
            auto value_type = make_intrusive<DataTypeArray>(data_type_map.getValueType());

            NameAndTypePair column{ctx.column.name + ".values", value_type};
            if (sourceHasColumn(ctx.column_source, column.name)
                || !canOptimizeToExpectedSubcolumn(ctx, column.name, SerializationMap::isValuesSubcolumn, column.type))
                return;
            node = std::make_shared<ColumnNode>(column, ctx.column_source);
        },
    },
    {
        {TypeIndex::Map, "mapContainsKey"}, optimizeFunctionMapContainsKey,
    },
    {
        {TypeIndex::Map, "has"}, optimizeFunctionHasForMap,
    },
    {
        {TypeIndex::Map, "notHas"}, optimizeFunctionHasForMap,
    },
    {
        {TypeIndex::Map, "mapContainsValue"},
        [](QueryTreeNodePtr &, FunctionNode & function_node, ColumnContext & ctx)
        {
            /// Replace `mapContainsValue(map_argument, argument)` with `has(map_argument.values, argument)`
            const auto & data_type_map = assert_cast<const DataTypeMap &>(*ctx.column.type);

            /// Case-sensitive check only, for the same reason as in optimizeMapFunctionToKeys.
            NameAndTypePair column{ctx.column.name + ".values", make_intrusive<DataTypeArray>(data_type_map.getValueType())};
            if (sourceHasColumn(ctx.column_source, column.name)
                || !canOptimizeToExpectedSubcolumn(ctx, column.name, SerializationMap::isValuesSubcolumn, column.type))
                return;
            auto & function_arguments_nodes = function_node.getArguments().getNodes();

            auto has_function_argument = std::make_shared<ColumnNode>(column, ctx.column_source);
            function_arguments_nodes[0] = std::move(has_function_argument);

            resolveOrdinaryFunctionNodeByName(function_node, "has", ctx.context);
        },
    },
    {
        {TypeIndex::Map, "mapContainsKeyLike"}, optimizeFunctionMapContainsLike<0>,
    },
    {
        {TypeIndex::Map, "mapContainsValueLike"}, optimizeFunctionMapContainsLike<1>,
    },
    {
        {TypeIndex::Nullable, "count"},
        [](QueryTreeNodePtr &, FunctionNode & function_node, ColumnContext & ctx)
        {
            /// Replace `count(nullable_argument)` with `sum(not(nullable_argument.null))`, or with `countIf` in a correlated
            /// subquery: the planner restores an empty correlated group of a count to 0, but keeps a sum NULL.
            NameAndTypePair column{ctx.column.name + ".null", make_intrusive<DataTypeUInt8>()};
            if (sourceHasColumn(ctx.column_source, column.name)
                || !canOptimizeToExpectedSubcolumn(ctx, column.name, SerializationNullable::isNullMapSubcolumn, column.type))
                return;

            auto & function_arguments_nodes = function_node.getArguments().getNodes();

            auto new_column_node = std::make_shared<ColumnNode>(column, ctx.column_source);
            auto function_node_not = std::make_shared<FunctionNode>("not");
            function_node_not->markAsOperator();

            function_node_not->getArguments().getNodes().push_back(std::move(new_column_node));
            resolveOrdinaryFunctionNodeByName(*function_node_not, "not", ctx.context);

            function_arguments_nodes = {std::move(function_node_not)};
            resolveAggregateFunctionNodeByName(function_node, ctx.in_correlated_subquery ? "countIf" : "sum");
        },
    },
    {
        {TypeIndex::Nullable, "isNull"},
        [](QueryTreeNodePtr &, FunctionNode & function_node, ColumnContext & ctx)
        {
            /// Replace `isNull(nullable_argument)` with `nullable_argument.null != 0`. The subcolumn
            /// cannot stand in for the function on its own, because a null map byte only has to be
            /// non-zero to mean NULL while `isNull` returns 0 or 1.
            NameAndTypePair column{ctx.column.name + ".null", make_intrusive<DataTypeUInt8>()};
            if (sourceHasColumn(ctx.column_source, column.name)
                || !canOptimizeToExpectedSubcolumn(ctx, column.name, SerializationNullable::isNullMapSubcolumn, column.type))
                return;

            auto & function_arguments_nodes = function_node.getArguments().getNodes();

            function_arguments_nodes = {
                std::make_shared<ColumnNode>(column, ctx.column_source),
                std::make_shared<ConstantNode>(static_cast<UInt64>(0))};
            resolveOrdinaryFunctionNodeByName(function_node, "notEquals", ctx.context);
        },
    },
    {
        {TypeIndex::Nullable, "isNotNull"},
        [](QueryTreeNodePtr &, FunctionNode & function_node, ColumnContext & ctx)
        {
            /// Replace `isNotNull(nullable_argument)` with `not(nullable_argument.null)`
            NameAndTypePair column{ctx.column.name + ".null", make_intrusive<DataTypeUInt8>()};
            if (sourceHasColumn(ctx.column_source, column.name)
                || !canOptimizeToExpectedSubcolumn(ctx, column.name, SerializationNullable::isNullMapSubcolumn, column.type))
                return;

            auto & function_arguments_nodes = function_node.getArguments().getNodes();

            function_arguments_nodes = {std::make_shared<ColumnNode>(column, ctx.column_source)};
            resolveOrdinaryFunctionNodeByName(function_node, "not", ctx.context);
        },
    },
    {
        {TypeIndex::Tuple, "tupleElement"}, optimizeElementToSubcolumn<DataTypeTuple>,
    },
    {
        {TypeIndex::Array, "tupleElement"}, optimizeArrayTupleElementToSubcolumn,
    },
    {
        {TypeIndex::Nullable, "tupleElement"}, [](QueryTreeNodePtr & node, FunctionNode & function_node, ColumnContext & ctx)
        {
            if (isTuple(removeNullable(ctx.column.type)))
                optimizeElementToSubcolumn<DataTypeTuple>(node, function_node, ctx);
        },
    },
    {
        {TypeIndex::Nullable, "length"}, [](QueryTreeNodePtr & node, FunctionNode & function_node, ColumnContext & ctx)
        {
            if (isString(removeNullable(ctx.column.type)))
                optimizeFunctionStringLength(node, function_node, ctx);
        },
    },
    {
        {TypeIndex::Nullable, "empty"}, [](QueryTreeNodePtr & node, FunctionNode & function_node, ColumnContext & ctx)
        {
            if (isString(removeNullable(ctx.column.type)))
                optimizeFunctionStringEmpty<true>(node, function_node, ctx);
        },
    },
    {
        {TypeIndex::Nullable, "notEmpty"}, [](QueryTreeNodePtr & node, FunctionNode & function_node, ColumnContext & ctx)
        {
            if (isString(removeNullable(ctx.column.type)))
                optimizeFunctionStringEmpty<false>(node, function_node, ctx);
        },
    },
    {
        {TypeIndex::Variant, "variantElement"}, optimizeElementToSubcolumn<DataTypeVariant>,
    },
    {
        {TypeIndex::QBit, "tupleElement"}, optimizeElementToSubcolumn<DataTypeQBit>, /// QBit uses tupleElement for subcolumns
    },
    {
        {TypeIndex::Object, "distinctJSONPaths"}, optimizeDistinctJSONPaths,
    },
    {
        {TypeIndex::Map, "arrayElement"}, optimizeFunctionArrayElementForMap,
    },
    {
        {TypeIndex::Object, "arrayElement"}, optimizeFunctionArrayElementForJSON,
    },
};

/// Transformers that can be safely applied even when the column is used in
/// primary key, partition key, or secondary index expressions. The rewritten
/// subcolumn form will be handled by index analysis (or the index simply
/// won't be used, which is safe — just potentially slower).
[[clang::no_destroy]] std::set<std::pair<TypeIndex, String>> transformers_safe_with_indexes =
{
    {TypeIndex::Map, "arrayElement"},
    {TypeIndex::Object, "arrayElement"},
};

/// Transformers that should mark their identifier for filter-only optimization
/// even when the full column is also read elsewhere in the query (e.g., in
/// SELECT alongside WHERE m['key'] = val).
/// Normally the optimizer skips a column if it's used both in a transformable
/// function and as a plain column reference, because introducing a new
/// subcolumn identifier complicates analysis. But for Map subcolumn filters,
/// Tuple element access, Variant element access and QBit element access, the
/// transformation is beneficial when the occurrence is in WHERE/PREWHERE: only
/// the relevant subcolumn is read for the filter (letting a
/// skip index on that subcolumn prune granules), while the full column is still
/// read for matching rows in SELECT. The reads are independent and semantically
/// correct.
/// The second pass applies this permission at identifier granularity, so another
/// eligible direct transformer on the same identifier may also be rewritten in
/// the filter. Keep this set limited to transformers that make that behavior safe.
/// Note: this exception does NOT apply to HAVING or other clauses where the
/// subcolumn would need to appear in GROUP BY.
[[clang::no_destroy]] std::set<std::pair<TypeIndex, String>> transformers_optimize_in_filter_with_full_column =
{
    {TypeIndex::Map, "arrayElement"},
    {TypeIndex::Map, "mapContainsKey"},
    {TypeIndex::Map, "mapContainsValue"},
    {TypeIndex::Map, "has"},
    {TypeIndex::Map, "notHas"},
    {TypeIndex::Map, "mapKeys"},
    {TypeIndex::Map, "mapValues"},
    /// Map LIKE rewrites only read the searched subcolumn, so they remain safe
    /// when the full Map is read separately, for example by SELECT.
    {TypeIndex::Map, "mapContainsKeyLike"},
    {TypeIndex::Map, "mapContainsValueLike"},
    {TypeIndex::Tuple, "tupleElement"},
    {TypeIndex::Nullable, "tupleElement"},
    {TypeIndex::Variant, "variantElement"},
    {TypeIndex::QBit, "tupleElement"},
    {TypeIndex::Object, "arrayElement"},
};

/// Some filter-only rewrites are beneficial only in PREWHERE when the full
/// column is selected. Plain WHERE still reads the full column before filtering,
/// so introducing a subcolumn there would add a second read.
[[clang::no_destroy]] std::set<std::pair<TypeIndex, String>> transformers_optimize_only_in_prewhere_with_full_column =
{
    {TypeIndex::Map, "mapContainsValue"},
};

/// The constant path element `tupleElement` (a `String` only) or `arrayElement` (also a `Nullable` or `LowCardinality` one)
/// accepts over `JSON`. Over `Dynamic` the call checks it only per stored type at execution.
std::optional<String> tryGetJSONPathElement(const QueryTreeNodePtr & node, bool allow_nullable_or_low_cardinality)
{
    const auto * constant = node->as<ConstantNode>();
    if (!constant || constant->getValue().getType() != Field::Types::String)
        return {};

    auto type = constant->getResultType();
    if (allow_nullable_or_low_cardinality)
        type = removeLowCardinalityAndNullable(type);

    if (!isString(type))
        return {};

    return constant->getValue().safeGet<String>();
}

/// Optimizes:
///   tupleElement(... tupleElement(arrayElement(ColumnNode(Dynamic), N), 'f1') ..., 'fK')
/// to:
///   arrayElement(ColumnNode("col.:`Array(JSON)`.f1...fK", type), N)
///
/// intermediate_functions contains the chain from outermost to innermost,
/// e.g. [inner_tupleElement_1, ..., inner_tupleElement_M, arrayElement].
void optimizeJSONArrayElement(
    QueryTreeNodePtr &, FunctionNode & function_node, ColumnContext & ctx,
    std::vector<FunctionNode *> & intermediate_functions)
{
    if (intermediate_functions.empty())
        return;

    /// The last intermediate must be arrayElement with 2 args (col, index).
    auto * array_element_func = intermediate_functions.back();
    if (array_element_func->getFunctionName() != "arrayElement")
        return;

    auto & array_element_args = array_element_func->getArguments().getNodes();
    if (array_element_args.size() != 2)
        return;

    auto array_index_node = array_element_args[1];

    /// Collect field names from the tupleElement chain (outer to inner).
    std::vector<String> field_names;

    /// The outermost tupleElement is function_node itself.
    {
        auto & args = function_node.getArguments().getNodes();
        if (args.size() != 2)
            return;
        auto field_name = tryGetJSONPathElement(args[1], /*allow_nullable_or_low_cardinality=*/ false);
        if (!field_name)
            return;
        field_names.push_back(std::move(*field_name));
    }

    /// All intermediates except the last (arrayElement) must be tupleElement with constant string second arg.
    for (size_t i = 0; i + 1 < intermediate_functions.size(); ++i)
    {
        auto * inner_func = intermediate_functions[i];
        if (inner_func->getFunctionName() != "tupleElement")
            return;
        auto & args = inner_func->getArguments().getNodes();
        if (args.size() != 2)
            return;
        auto field_name = tryGetJSONPathElement(args[1], /*allow_nullable_or_low_cardinality=*/ false);
        if (!field_name)
            return;
        field_names.push_back(std::move(*field_name));
    }

    /// Reverse to get inner-to-outer order (the path under Array(JSON)).
    std::reverse(field_names.begin(), field_names.end());

    /// Verify the Dynamic column is a subcolumn of a JSON column.
    /// Use getAllColumnAndSubcolumnPairs to handle nested cases like Tuple(json JSON).
    auto column_source = ctx.column_source;
    auto storage_snapshot = getStorageSnapshotForColumnSource(column_source);
    if (!storage_snapshot)
        return;

    bool found_json_ancestor = false;
    auto pairs = Nested::getAllColumnAndSubcolumnPairs(ctx.column.name);
    for (auto it = pairs.rbegin(); it != pairs.rend(); ++it)
    {
        auto prefix_col = storage_snapshot->tryGetColumn(
            GetColumnsOptions(GetColumnsOptions::All).withSubcolumns(),
            String(it->first));
        if (prefix_col && prefix_col->type->getTypeId() == TypeIndex::Object)
        {
            found_json_ancestor = true;
            break;
        }
    }

    if (!found_json_ancestor)
        return;

    /// Build the new subcolumn name: "col.:`Array(JSON)`.f1.f2...fK".
    String new_col_name = ctx.column.name + ".:`Array(JSON)`";
    for (const auto & field : field_names)
        new_col_name += "." + field;

    /// Verify the subcolumn exists in storage.
    auto new_column = storage_snapshot->tryGetColumn(
        GetColumnsOptions(GetColumnsOptions::All).withSubcolumns(), new_col_name);
    if (!new_column)
        return;

    auto new_column_info = new_column->getTypeInStorage()->tryGetSubcolumnInfo(new_column->getSubcolumnName());
    if (!new_column_info
        || !subcolumnDescendsFromColumn(storage_snapshot, ctx.column.name, *new_column, new_column_info->substreams_path))
        return;

    auto original_result_type = function_node.getResultType();

    auto array_element_node = std::make_shared<FunctionNode>("arrayElement");
    array_element_node->markAsOperator(function_node.isOperator());
    array_element_node->getArguments().getNodes() = {std::make_shared<ColumnNode>(*new_column, column_source), std::move(array_index_node)};
    resolveOrdinaryFunctionNodeByName(*array_element_node, "arrayElement", ctx.context);

    /// Cast back to the original type if it changed, e.g. Dynamic(max_types=16) -> Dynamic. The node can be shared by
    /// several references, so it is replaced in place, the cast included.
    QueryTreeNodePtr rewritten_node = array_element_node;
    if (!original_result_type->equals(*array_element_node->getResultType()))
        rewritten_node = buildCastFunction(array_element_node, original_result_type, ctx.context);

    auto & rewritten_function = rewritten_node->as<FunctionNode &>();
    function_node.getArguments().getNodes() = std::move(rewritten_function.getArguments().getNodes());
    function_node.markAsOperator(rewritten_function.isOperator());
    function_node.resolveAsFunction(rewritten_function.getFunctionOrThrow());
}

/// Optimizes:
///   arrayElement(... arrayElement(arrayElement(ColumnNode(Object), 'key1'), 'key2') ..., 'keyN')
/// to:
///   ColumnNode("col.@`key1`.key2...keyN", Dynamic)
///
/// intermediate_functions contains the chain from outermost to innermost,
/// e.g. [arrayElement_inner_1, ..., arrayElement_innermost].
void optimizeJSONArrayElementChain(
    QueryTreeNodePtr & node, FunctionNode & function_node, ColumnContext & ctx,
    std::vector<FunctionNode *> & intermediate_functions)
{
    /// Handles both single json['key'] and chained json['key1']['key2']['key3'].
    /// When called from the single-level wrapper, intermediate_functions is empty.

    /// Collect keys: outermost first.
    std::vector<String> keys;

    /// Outermost function: function_node itself.
    {
        auto & args = function_node.getArguments().getNodes();
        if (args.size() != 2)
            return;
        auto key = tryGetJSONPathElement(args[1], /*allow_nullable_or_low_cardinality=*/ true);
        if (!key)
            return;
        keys.push_back(std::move(*key));
    }

    /// All intermediates must be arrayElement with constant string 2nd arg.
    for (auto * inner_func : intermediate_functions)
    {
        if (inner_func->getFunctionName() != "arrayElement")
            return;
        auto & args = inner_func->getArguments().getNodes();
        if (args.size() != 2)
            return;
        auto key = tryGetJSONPathElement(args[1], /*allow_nullable_or_low_cardinality=*/ true);
        if (!key)
            return;
        keys.push_back(std::move(*key));
    }

    /// Reverse to get inner-to-outer order (the JSON path).
    std::reverse(keys.begin(), keys.end());

    /// When json_type_escape_dots_in_keys is enabled, dots in individual path
    /// elements are stored escaped as %2E. Apply the same escaping to each key.
    bool escape_dots = ctx.context && ctx.context->getSettingsRef()[Setting::json_type_escape_dots_in_keys];
    if (escape_dots)
    {
        for (auto & key : keys)
            key = escapeDotInJSONKey(key);
    }

    /// Build subcolumn name: @`key1`.key2.key3...
    /// First element is back-quoted (required by tryGetPrefixedSubcolumn);
    /// subsequent elements are plain dot-separated path components.
    const auto & data_type_object = assert_cast<const DataTypeObject &>(*ctx.column.type);
    const auto & typed_paths = data_type_object.getTypedPaths();

    /// Don't flatten across typed subcolumn boundaries (e.g. JSON(a JSON) or JSON(a Map)).
    if (!typed_paths.empty())
    {
        String prefix;
        for (size_t i = 0; i + 1 < keys.size(); ++i)
        {
            if (i > 0)
                prefix += ".";
            prefix += keys[i];
            if (typed_paths.contains(prefix))
                return;
        }
    }

    String subcolumn_name = DataTypeObject::getCombinedSubcolumnName(keys[0]);
    for (size_t i = 1; i < keys.size(); ++i)
        subcolumn_name += "." + keys[i];

    String full_name = ctx.column.name + "." + subcolumn_name;

    /// Use the actual subcolumn type: a typed path (also one reached by a chain, e.g. `c.d` for
    /// `json['c']['d']`) is not `Dynamic`, and the node must declare the type storage really produces.
    /// The result is cast back to the type of the original expression below.
    DataTypePtr subcolumn_type = data_type_object.tryGetSubcolumnType(subcolumn_name);
    if (!subcolumn_type)
        return;

    /// The rewrite means the JSON combined (`@`) subcolumn for this path. A Tuple element or a
    /// typed path can claim the same flat name, so check the substreams path and the resolved type,
    /// not just existence.
    if (sourceHasColumn(ctx.column_source, full_name)
        || !canOptimizeToExpectedSubcolumn(ctx, full_name, SerializationObjectCombinedPath::isCombinedPathSubcolumn, subcolumn_type))
        return;

    auto original_result_type = function_node.getResultType();
    NameAndTypePair column{full_name, subcolumn_type};
    node = std::make_shared<ColumnNode>(column, ctx.column_source);

    /// Cast back to the original type if it changed.
    if (!original_result_type->equals(*node->getResultType()))
        node = buildCastFunction(node, original_result_type, ctx.context);
}

[[clang::no_destroy]] std::map<std::pair<TypeIndex, String>, ChainedNodeToSubcolumnTransformer> chained_node_transformers =
{
    {
        {TypeIndex::Dynamic, "tupleElement"}, optimizeJSONArrayElement,
    },
    {
        {TypeIndex::Object, "arrayElement"}, optimizeJSONArrayElementChain,
    },
};

/// The special subcolumn holds all paths of a read in its first row, so the rewrite is valid only
/// when one aggregate sees every row of one table, unfiltered and with its stored values.
bool canOptimizeDistinctJSONPaths(
    const QueryTreeNodePtr & query_node,
    const FunctionNode & function_node,
    const QueryTreeNodePtr & column_source,
    const ContextPtr & context)
{
    if (!function_node.isAggregationCall())
        return false;

    const auto & query = query_node->as<const QueryNode &>();
    if (query.hasWhere() || query.hasPrewhere() || query.hasGroupBy() || query.getJoinTreeNode().get() != column_source.get())
        return false;

    for (const auto & aggregate_function_node : collectAggregateFunctionNodes(query_node))
        if (hasFunctionNode(aggregate_function_node, "arrayJoin"))
            return false;

    return !context->canUseOffsetParallelReplicas()
        && canAnswerWholeTableAggregateFromMetadata(column_source, context, /*needs_stored_values=*/ true);
}

/// Follow a chain of trivial ALIAS columns (an ALIAS column whose body is itself a ColumnNode
/// from the same table) down to the underlying storage column. Used to let the function-to-subcolumn
/// rewrite see through `c ALIAS some_storage_column` (possibly chained) and rewrite as if the query
/// had referenced the storage column directly.
///
/// Returns nullptr if any step is not a same-table ColumnNode. In particular this guards against
/// ColumnNodes whose expression is not really a "rename":
///   * non-trivial ALIAS bodies (function calls, casts), where the value differs from the source column.
///   * ARRAY JOIN columns (source is ArrayJoinNode), where the column is an unrolled element.
///   * JOIN USING columns (source is JoinNode, expression is a ListNode), where the value comes from the join.
///   * subquery columns (source is QueryNode or UnionNode), which are not storage columns.
ColumnNode * resolveTrivialAliasChain(ColumnNode * column_node)
{
    auto initial_source = column_node->getColumnSource();
    if (!initial_source->as<TableNode>() && !initial_source->as<TableFunctionNode>())
        return nullptr;

    while (column_node->hasExpression())
    {
        auto * inner = column_node->getExpression()->as<ColumnNode>();
        if (!inner)
            return nullptr;
        /// Every step must come from the same TableNode as the outer column. This rejects
        /// ARRAY JOIN, JOIN USING, and subquery-resolved aliases whose expression happens to be
        /// a ColumnNode of an unrelated source. Substituting those would change query semantics.
        if (inner->getColumnSource().get() != initial_source.get())
            return nullptr;
        column_node = inner;
    }
    return column_node;
}

const std::unordered_set<std::string_view> map_keys_or_values_transformers =
{
    "mapKeys", "mapValues", "mapContainsKey", "has", "notHas", "mapContainsValue", "mapContainsKeyLike", "mapContainsValueLike",
};

/// A storage may permit only tuple element rewrites (see IStorage::supportsOptimizationToTupleElementSubcolumns) and the `Map`
/// keys/values rewrites (see IStorage::supportsOptimizationToMapKeysAndValuesSubcolumns) while still refusing every other
/// transformer. Applied by both passes through getTypedNodesForOptimization, so their decisions cannot diverge.
bool storageAllowsTransformer(
    const IStorage & storage, const IDataType & type, const String & function_name, SubcolumnSupportCache & cache)
{
    auto & answers = getSubcolumnSupportAnswers(storage, cache);

    /// With neither buckets nor `map_normalize_keys`, `m.key_<key>` reads the whole Map, so `m['key']` is not rewritten to it.
    if (function_name == "arrayElement" && isMap(type))
    {
        if (!getStorageBucketedMapSerialization(storage, cache) && !getStorageNormalizedMapKeys(storage, cache))
            return false;
    }

    if (answers.all_transformers)
        return true;
    if (isMap(type) && map_keys_or_values_transformers.contains(function_name))
    {
        if (!answers.map_keys_and_values)
            answers.map_keys_and_values = storage.supportsOptimizationToMapKeysAndValuesSubcolumns();
        return *answers.map_keys_and_values;
    }
    if (!answers.tuple_element_only)
        answers.tuple_element_only = storage.supportsOptimizationToTupleElementSubcolumns();
    /// A `Nullable(Tuple(...))` element is a tuple element as well; `QBit` is not.
    return *answers.tuple_element_only && function_name == "tupleElement" && isTuple(removeNullable(type.getPtr()));
}

bool storageRejectsMapSubcolumnsInPrewhere(const QueryTreeNodePtr & column_source, SubcolumnSupportCache & cache)
{
    auto storage = getStorageForColumnSource(column_source);
    return storage && !getSubcolumnSupportAnswers(*storage, cache).all_transformers
        && !storage->supportedPrewhereColumnsIncludeSubcolumns() && storage->supportedPrewhereColumns().has_value();
}

/// Collect first-argument functions outermost to innermost and find their base column.
ColumnNode * findBaseColumn(IQueryTreeNode * current, std::vector<FunctionNode *> & intermediates)
{
    while (current)
    {
        auto * inner = current->as<FunctionNode>();
        if (!inner)
            return current->as<ColumnNode>();
        const auto & arguments = inner->getArguments().getNodes();
        if (arguments.empty())
            return nullptr;
        intermediates.push_back(inner);
        current = arguments.front().get();
    }
    return nullptr;
}

/// Direct and chained matches must pass the same storage and type checks.
std::tuple<FunctionNode *, ColumnNode *, TableExpressionNodePtr, std::vector<FunctionNode *>>
getTypedNodesForOptimization(const QueryTreeNodePtr & node, const ContextPtr & context, SubcolumnSupportCache & subcolumn_support_cache)
{
    auto * function_node = node->as<FunctionNode>();
    if (!function_node)
        return {};

    const auto & arguments = function_node->getArguments().getNodes();
    if (arguments.empty() || arguments.size() > 2)
        return {};

    std::vector<FunctionNode *> intermediates;
    auto * first_argument_column_node = findBaseColumn(arguments.front().get(), intermediates);
    if (!first_argument_column_node || first_argument_column_node->getColumnName() == "__grouping_set")
        return {};

    if (first_argument_column_node->hasExpression())
    {
        /// Never follow a trivial `ALIAS` through a chain: the query must retain the alias grant.
        if (!intermediates.empty())
            return {};
        /// Shard lookups retain the logical column for access checks. Keep aliases on potential
        /// `map_normalize_keys` leaves intact here too, including a Tuple that wraps such a Map.
        if (DataTypeMap::hasNormalizableMaps(*first_argument_column_node->getColumnType()))
        {
            const auto storage = getStorageForColumnSource(first_argument_column_node->getColumnSource());
            if (storage && getStorageNormalizedMapKeys(*storage, subcolumn_support_cache))
                return {};
        }
        first_argument_column_node = resolveTrivialAliasChain(first_argument_column_node);
        if (!first_argument_column_node)
            return {};
    }

    auto column_source = first_argument_column_node->getColumnSource();
    auto storage = getStorageForColumnSource(column_source);
    auto storage_snapshot = getStorageSnapshotForColumnSource(column_source);
    if (!storage || !storage_snapshot)
        return {};

    const auto & column = first_argument_column_node->getColumn();

    /// If view source is set we cannot optimize because it doesn't support moving functions to subcolumns.
    /// The storage is replaced to the view source but it happens only after building a query tree and applying passes.
    auto view_source = context->getViewSource();
    if (view_source && view_source->getStorageID().getFullNameNotQuoted() == storage->getStorageID().getFullNameNotQuoted())
        return {};

    if (!storageAllowsTransformer(*storage, *column.type, function_node->getFunctionName(), subcolumn_support_cache)
        || storage_snapshot->metadata->isVirtualColumn(column.name))
        return {};

    auto column_in_table = storage_snapshot->tryGetColumn(GetColumnsOptions(GetColumnsOptions::All).withSubcolumns(), column.name);
    if (!column_in_table || !column_in_table->type->equals(*column.type))
        return {};

    return {function_node, first_argument_column_node, std::move(column_source), std::move(intermediates)};
}

/// First pass collects info about identifiers to determine which identifiers are allowed to optimize.
class FunctionToSubcolumnsVisitorFirstPass : public InDepthQueryTreeVisitorWithContext<FunctionToSubcolumnsVisitorFirstPass>
{
public:
    using Base = InDepthQueryTreeVisitorWithContext<FunctionToSubcolumnsVisitorFirstPass>;
    using Base::Base;

    void enterImpl(const QueryTreeNodePtr & node)
    {
        /// Push a placeholder for every query level, also one that disables the optimization;
        /// needChildVisit will update it to true when we descend into WHERE or PREWHERE.
        if (node->as<QueryNode>())
        {
            in_where_prewhere_stack.push_back(false);
            in_prewhere_stack.push_back(false);
            query_nodes.push_back(node);
        }

        if (!getSettings()[Setting::optimize_functions_to_subcolumns])
            return;

        if (node->as<TableNode>() || node->as<TableFunctionNode>())
        {
            if (!getSettings()[Setting::additional_table_filters].value.empty())
                sources_with_additional_table_filters.insert(node.get());
            enterColumnSource(node);
            return;
        }

        if (auto * column_node = node->as<ColumnNode>())
        {
            enterImpl(*column_node);
            return;
        }

        /// Skip nodes that are inner parts of an already-matched chained pattern.
        /// An enclosing chained match counts this use already, but its ColumnNode still needs visiting.
        if (auto it = chained_pattern_inner_skip_count.find(node.get()); it != chained_pattern_inner_skip_count.end())
        {
            if (--it->second == 0)
                chained_pattern_inner_skip_count.erase(it);
            return;
        }

        if (const auto * fn = node->as<FunctionNode>(); fn && fn->isAggregationCall())
            has_aggregation = true;

        auto [function, column, source, intermediates]
            = getTypedNodesForOptimization(node, getContext(), subcolumn_support_cache);
        if (function)
        {
            enterImpl(*function, *column, source, intermediates);
            return;
        }

        if (const auto * /*join_node*/ _ = node->as<JoinNode>())
        {
            can_wrap_result_columns_with_nullable |= getContext()->getSettingsRef()[Setting::join_use_nulls];
            return;
        }

        if (const auto * /*cross_join_node*/ _ = node->as<CrossJoinNode>())
        {
            can_wrap_result_columns_with_nullable |= getContext()->getSettingsRef()[Setting::join_use_nulls];
            return;
        }

        if (const auto * query_node = node->as<QueryNode>())
        {
            if (query_node->isGroupByWithCube() || query_node->isGroupByWithRollup() || query_node->isGroupByWithGroupingSets())
                can_wrap_result_columns_with_nullable |= getContext()->getSettingsRef()[Setting::group_by_use_nulls];
            has_aggregation |= query_node->hasGroupBy();
            correlated_columns.enter(query_node->getCorrelatedColumns());
            return;
        }

        if (const auto * union_node = node->as<UnionNode>())
        {
            correlated_columns.enter(union_node->getCorrelatedColumns());
            return;
        }
    }

    void leaveImpl(const QueryTreeNodePtr & node)
    {
        if (node->as<QueryNode>())
        {
            in_where_prewhere_stack.pop_back();
            in_prewhere_stack.pop_back();
            query_nodes.pop_back();
        }

        if (!getSettings()[Setting::optimize_functions_to_subcolumns])
            return;

        if (node->as<QueryNode>())
        {
            correlated_columns.leave();
        }
        else if (node->as<UnionNode>())
        {
            correlated_columns.leave();
        }
    }

    bool needChildVisit(const QueryTreeNodePtr & parent, const QueryTreeNodePtr & child)
    {
        if (const auto * query_node = parent->as<QueryNode>())
        {
            if (!in_where_prewhere_stack.empty())
            {
                bool is_where = query_node->hasWhere() && child.get() == query_node->getWhere().get();
                bool is_prewhere = query_node->hasPrewhere() && child.get() == query_node->getPrewhere().get();
                in_where_prewhere_stack.back() = is_where || is_prewhere;
                in_prewhere_stack.back() = is_prewhere;
            }
        }
        return true;
    }

    [[nodiscard]] IdentifiersToOptimize getIdentifiersToOptimize() const
    {
        if (can_wrap_result_columns_with_nullable)
        {
            /// Do not optimize if we have JOIN with setting join_use_null.
            /// Do not optimize if we have GROUP BY WITH ROLLUP/CUBE/GROUPING SETS with setting group_by_use_nulls.
            /// It may change the behaviour if subcolumn can be converted
            /// to Nullable while the original column cannot (e.g. for Array type).
            return {};
        }

        /// Do not optimize if full column is requested in other context.
        /// It doesn't make sense because it doesn't reduce amount of read data
        /// and optimized functions are not computation heavy. But introducing
        /// new identifier complicates query analysis and may break it.
        ///
        /// E.g. query:
        ///     SELECT n FROM table GROUP BY n HAVING isNotNull(n)
        /// may be optimized to incorrect query:
        ///     SELECT n FROM table GROUP BY n HAVING not(n.null)
        /// Will produce: `n.null` is not under aggregate function and not in GROUP BY keys)
        ///
        /// When all uses of an identifier are optimizable (count matches), the
        /// identifier goes into `everywhere` — it is rewritten in every clause.
        ///
        /// When there are also plain column references but a transformable use
        /// exists in WHERE/PREWHERE (recorded in `identifiers_with_filter_optimization`),
        /// the identifier goes into `filter_only` — it is rewritten only inside
        /// WHERE/PREWHERE by the second pass. This is beneficial for Map
        /// subcolumn filters: only the relevant subcolumn is read for the filter,
        /// while the full Map is still read for matching rows in SELECT.
        ///
        /// Do not optimize index columns (primary, min-max, secondary),
        /// because otherwise analysis of indexes may be broken.
        /// Exception: transformers listed in `transformers_safe_with_indexes` are allowed
        /// even for indexed columns, provided ALL optimizable uses of the column are safe.
        /// TODO: handle all subcolumns in index analysis.

        auto has_unoptimized_ancestor = [&](const ColumnInSource & identifier)
        {
            const auto & name = identifier.column_name;
            for (const auto & [root, _] : Nested::getAllColumnAndSubcolumnPairs(name))
            {
                ColumnInSource parent{identifier.source, String(root)};
                auto parent_it = identifiers_count.find(parent);
                if (parent_it == identifiers_count.end())
                    continue;
                auto parent_opt = optimized_identifiers_count.find(parent);
                if (parent_opt == optimized_identifiers_count.end() || parent_opt->second != parent_it->second)
                    return true;
            }
            return false;
        };

        auto is_key_column = [&](const ColumnInSource & identifier)
        {
            if (all_key_columns.contains(identifier))
                return true;
            if (!normalized_map_sources.contains(identifier.source))
                return false;
            for (const auto & [root, _] : Nested::getAllColumnAndSubcolumnPairs(identifier.column_name))
                if (all_key_columns.contains(ColumnInSource{identifier.source, String(root)}))
                    return true;
            return false;
        };

        auto is_projection_column = [&](const ColumnInSource & identifier)
        {
            auto check_set = [&](const ColumnInSourceSet & set)
            {
                if (set.contains(identifier))
                    return true;
                for (const auto & [root, _] : Nested::getAllColumnAndSubcolumnPairs(identifier.column_name))
                    if (set.contains(ColumnInSource{identifier.source, String(root)}))
                        return true;
                return false;
            };
            if (check_set(all_normal_projection_columns))
                return true;
            if (has_aggregation && check_set(all_aggregate_projection_columns))
                return true;
            return false;
        };

        IdentifiersToOptimize result;
        result.blocked_normalized_map_paths = materialized_tuple_map_paths;
        result.indexed_map_subcolumns = indexed_map_subcolumns;
        for (const auto & [identifier, total_count] : identifiers_count)
        {
            auto opt_it = optimized_identifiers_count.find(identifier);
            if (opt_it == optimized_identifiers_count.end() || opt_it->second != total_count)
                result.blocked_normalized_map_paths.insert(identifier);
        }

        for (const auto & [identifier, count] : optimized_identifiers_count)
        {
            if (is_projection_column(identifier))
                continue;

            if (is_key_column(identifier))
            {
                auto safe_it = optimized_identifiers_index_safe_count.find(identifier);
                if (safe_it == optimized_identifiers_index_safe_count.end() || safe_it->second != count)
                    continue;
            }

            auto it = identifiers_count.find(identifier);
            if (it == identifiers_count.end())
                continue;

            if (maps_on_storages_rejecting_subcolumns_in_prewhere.contains(identifier) && mustReadWholeMap(identifier))
                continue;

            if (it->second == count && !has_unoptimized_ancestor(identifier))
                result.everywhere.insert(identifier);
            else if (identifiers_with_filter_optimization.contains(identifier))
                result.filter_only.insert(identifier);
        }

        return result;
    }

private:
    /// On a storage whose `PREWHERE` takes only top-level columns, a `Map` is read whole if `PREWHERE` reads it or its parent
    /// tuple, or if the query reads another column of its table (a filter on that column can reach `PREWHERE` from the query plan).
    [[nodiscard]] bool mustReadWholeMap(const ColumnInSource & map) const
    {
        if (sources_with_additional_table_filters.contains(map.source))
            return true;
        if (columns_in_prewhere.contains(map))
            return true;
        for (size_t dot = map.column_name.find('.'); dot != String::npos; dot = map.column_name.find('.', dot + 1))
            if (columns_in_prewhere.contains(ColumnInSource{map.source, map.column_name.substr(0, dot)}))
                return true;

        for (const auto & [identifier, _] : identifiers_count)
            if (identifier.source == map.source && identifier.column_name != map.column_name)
                return true;
        return false;
    }

    ColumnInSourceSet columns_in_prewhere;
    ColumnInSourceSet maps_on_storages_rejecting_subcolumns_in_prewhere;
    std::unordered_set<const IQueryTreeNode *> sources_with_additional_table_filters;
    std::vector<bool> in_prewhere_stack;

    ColumnInSourceSet all_key_columns;
    ColumnInSourceMap<std::unordered_set<String>> key_subscript_keys;
    ColumnInSourceSet all_normal_projection_columns;
    ColumnInSourceSet all_aggregate_projection_columns;
    ColumnInSourceSet indexed_map_subcolumns;
    ColumnInSourceMap<UInt64> identifiers_count;
    ColumnInSourceMap<UInt64> optimized_identifiers_count;
    /// Counts only uses of transformers from `transformers_safe_with_indexes`.
    ColumnInSourceMap<UInt64> optimized_identifiers_index_safe_count;
    /// Identifiers that have at least one use of a transformer from
    /// `transformers_optimize_in_filter_with_full_column` inside WHERE or PREWHERE.
    /// These are optimized even when the column is also read as a full column elsewhere.
    ColumnInSourceSet identifiers_with_filter_optimization;
    /// Target paths materialized by standalone `tupleElement` calls whose type contains an eligible `Map`.
    ColumnInSourceSet materialized_tuple_map_paths;

    /// Stack tracking whether the current node is inside a WHERE or PREWHERE clause.
    /// One entry per QueryNode depth; true means we are inside WHERE/PREWHERE.
    std::vector<bool> in_where_prewhere_stack;
    std::vector<QueryTreeNodePtr> query_nodes;

    CorrelatedColumnsStack correlated_columns;

    std::unordered_set<const IQueryTreeNode *> processed_sources;
    SubcolumnSupportCache subcolumn_support_cache;
    std::unordered_set<const IQueryTreeNode *> normalized_map_sources;
    bool can_wrap_result_columns_with_nullable = false;
    bool has_aggregation = false;

    /// Skip one visit per consumed occurrence, not per pointer: a shared intermediate can also
    /// occur outside the matched chain and must still count in that context.
    std::unordered_map<const IQueryTreeNode *, size_t> chained_pattern_inner_skip_count;

    static void collectKeySubscriptKeys(
        const IAST * ast,
        ColumnInSourceMap<std::unordered_set<String>> & subscript_keys,
        const QueryTreeNodePtr & column_source)
    {
        if (!ast)
            return;

        if (const auto * func = ast->as<ASTFunction>())
        {
            if (func->name == "arrayElement" && func->arguments && func->arguments->children.size() == 2)
            {
                const auto & args = func->arguments->children;
                if (const auto * ident = args[0]->as<ASTIdentifier>())
                {
                    if (const auto * lit = args[1]->as<ASTLiteral>())
                    {
                        if (lit->value.getType() == Field::Types::String)
                            subscript_keys[makeColumnInSource(column_source, ident->name())].insert(lit->value.safeGet<String>());
                    }
                }
            }
        }

        for (const auto & child : ast->children)
            collectKeySubscriptKeys(child.get(), subscript_keys, column_source);
    }

    void enterColumnSource(const QueryTreeNodePtr & column_source)
    {
        auto storage_snapshot = getStorageSnapshotForColumnSource(column_source);
        if (!storage_snapshot)
            return;

        /// If the same node is visited several times, process only once because we collect
        /// only static properties of the source, which are the same for each occurrence.
        if (!processed_sources.emplace(column_source.get()).second)
            return;

        const auto & metadata_snapshot = storage_snapshot->metadata;
        const auto & table_columns = metadata_snapshot->getColumns();
        const auto storage = getStorageForColumnSource(column_source);
        const bool has_any_map_column = storage && columnsContainAnyMap(table_columns);
        const bool normalized_map_storage = has_any_map_column && getStorageNormalizedMapKeys(*storage, subcolumn_support_cache);
        const bool bucketed_map_storage = has_any_map_column && getStorageBucketedMapSerialization(*storage, subcolumn_support_cache);
        if (normalized_map_storage)
            normalized_map_sources.insert(column_source.get());
        auto add_key_columns = [&](const auto & key_columns)
        {
            for (const auto & column_name : key_columns)
            {
                const auto col_in_src = makeColumnInSource(column_source, column_name);
                all_key_columns.insert(col_in_src);
                if ((normalized_map_storage || bucketed_map_storage) && isMapKeyOrExistsSubcolumn(table_columns, column_name))
                {
                    /// Do not add ancestor `Map`/`Tuple` roots for `.key_*`/`.exists_*` index columns:
                    /// rewriting `m['k']` -> `m.key_<k>` / `mapContains(m, 'k')` -> `m.exists_<k>` is
                    /// what allows logical queries to match the subcolumn index.
                    indexed_map_subcolumns.insert(col_in_src);
                    continue;
                }
                if (normalized_map_storage)
                {
                    for (const auto & [root, _] : Nested::getAllColumnAndSubcolumnPairs(column_name))
                        all_key_columns.insert(makeColumnInSource(column_source, String(root)));
                }
            }
        };

        add_key_columns(metadata_snapshot->getColumnsRequiredForPrimaryKey());
        add_key_columns(metadata_snapshot->getColumnsRequiredForPartitionKey());
        if (normalized_map_storage)
        {
            add_key_columns(metadata_snapshot->getColumnsRequiredForSortingKey());
            add_key_columns(metadata_snapshot->getColumnsRequiredForSampling());
        }

        for (const auto & index : metadata_snapshot->getSecondaryIndices())
            add_key_columns(index.expression->getRequiredColumns());

        collectKeySubscriptKeys(metadata_snapshot->getPrimaryKeyAST().get(), key_subscript_keys, column_source);
        collectKeySubscriptKeys(metadata_snapshot->getSortingKeyAST().get(), key_subscript_keys, column_source);
        collectKeySubscriptKeys(metadata_snapshot->getPartitionKeyAST().get(), key_subscript_keys, column_source);
        collectKeySubscriptKeys(metadata_snapshot->getPrimaryKey().expression_list_ast.get(), key_subscript_keys, column_source);
        collectKeySubscriptKeys(metadata_snapshot->getSortingKey().expression_list_ast.get(), key_subscript_keys, column_source);
        collectKeySubscriptKeys(metadata_snapshot->getPartitionKey().expression_list_ast.get(), key_subscript_keys, column_source);

        for (const auto & index : metadata_snapshot->getSecondaryIndices())
        {
            collectKeySubscriptKeys(index.definition_ast.get(), key_subscript_keys, column_source);
            collectKeySubscriptKeys(index.expression_list_ast.get(), key_subscript_keys, column_source);
        }

        /// Projections that compute expressions over `m` (e.g. `SELECT id, m['k']` or
        /// `GROUP BY m['k']`) without storing `m` itself do not match rewritten `m.key_<k>` /
        /// `m.exists_<k>`. Keep `m` logical when projection optimization can apply (aggregate
        /// projections only apply to aggregate queries, so non-aggregate queries still optimize `m`).
        if ((normalized_map_storage || bucketed_map_storage) && getSettings()[Setting::optimize_use_projections])
        {
            for (const auto & projection : metadata_snapshot->getProjections())
            {
                auto & target_set = projection.type == ProjectionDescription::Type::Aggregate
                    ? all_aggregate_projection_columns
                    : all_normal_projection_columns;
                for (const auto & column_name : projection.getRequiredColumns())
                {
                    if (projection.sample_block.has(column_name) || isMapKeyOrExistsSubcolumn(table_columns, column_name))
                        continue;
                    target_set.insert(makeColumnInSource(column_source, column_name));
                    for (const auto & [root, _] : Nested::getAllColumnAndSubcolumnPairs(column_name))
                        target_set.insert(makeColumnInSource(column_source, String(root)));
                }
            }
        }
    }

    void enterImpl(const ColumnNode & column_node)
    {
        if (column_node.getColumnName() == "__grouping_set")
            return;

        auto column_source = column_node.getColumnSource();
        if (!column_source->as<TableNode>() && !column_source->as<TableFunctionNode>())
            return;

        auto qualified_name = makeColumnInSource(column_source, column_node.getColumnName());
        ++identifiers_count[qualified_name];

        if (!in_prewhere_stack.empty() && in_prewhere_stack.back())
            columns_in_prewhere.insert(qualified_name);
    }

    void enterImpl(
        const FunctionNode & function_node, const ColumnNode & first_argument_column_node,
        const TableExpressionNodePtr & column_source, std::span<FunctionNode * const> intermediates)
    {
        /// For queries with FINAL converting function to subcolumn may alter
        /// special merging algorithms and produce wrong result of query.
        if (columnSourceFinalBlocksOptimization(column_source))
            return;

        const auto & column = first_argument_column_node.getColumn();
        const auto qualified_name = makeColumnInSource(column_source, column.name);

        if (intermediates.empty() && function_node.getFunctionName() == "distinctJSONPaths"
            && (query_nodes.empty() || !canOptimizeDistinctJSONPaths(query_nodes.back(), function_node, column_source, getContext())))
            return;

        /// The column belongs to an outer query, and the subquery reading it lists it among its
        /// correlated columns. Replacing the function with a subcolumn of that column would leave
        /// that list naming a column the subquery no longer reads, and decorrelation would then look
        /// for the subcolumn in a join that carries the whole column - the query fails with
        /// `NOT_FOUND_COLUMN_IN_BLOCK`. Leave every use of such a column alone.
        if (correlated_columns.contains(qualified_name))
            return;

        const auto transformer_key = std::make_pair(column.type->getTypeId(), function_node.getFunctionName());
        const bool in_where_prewhere = !in_where_prewhere_stack.empty() && in_where_prewhere_stack.back();
        const auto storage = getStorageForColumnSource(column_source);

        if (intermediates.empty())
        {
            if (!node_transformers.contains(transformer_key))
                return;

            const bool has_map_in_type = (transformer_key.first == TypeIndex::Map || transformer_key.first == TypeIndex::Tuple)
                && typeContainsAnyMap(*column.type);
            const bool normalized_map_storage = has_map_in_type && storage && getStorageNormalizedMapKeys(*storage, subcolumn_support_cache);
            const bool bucketed_map_storage = has_map_in_type && storage && getStorageBucketedMapSerialization(*storage, subcolumn_support_cache);

            /// On `map_normalize_keys` tables, `arrayElement(m, k)` is only rewritable when `k` is a
            /// round-trip-safe literal on an eligible physical `Map` leaf. Dynamic keys or ineligible
            /// `Map` columns must not inflate `optimized_identifiers_count` or `filter_only`.
            const bool is_map_array_element = transformer_key.first == TypeIndex::Map && transformer_key.second == "arrayElement";
            const bool is_map_contains_key = transformer_key.first == TypeIndex::Map && transformer_key.second == "mapContainsKey";
            std::optional<NormalizedMapRead> normalized_read;
            if ((is_map_array_element || is_map_contains_key) && (normalized_map_storage || bucketed_map_storage))
                normalized_read = tryResolveNormalizedMapRead(function_node, first_argument_column_node, column_source, {}, &subcolumn_support_cache);
            if (is_map_array_element && normalized_map_storage
                && (DataTypeMap::hasNormalizableMaps(*column.type) || !bucketed_map_storage)
                && !normalized_read)
                return;

            /// Record standalone `tupleElement` calls that materialize an eligible `Map` (or enclosing `Tuple`)
            /// so sibling `.key_*`/`.exists_*` lookups do not diverge from `GROUP BY` or double-read the Map.
            if ((normalized_map_storage || bucketed_map_storage)
                && transformer_key.first == TypeIndex::Tuple && transformer_key.second == "tupleElement")
            {
                const FunctionNode * fn_ptr = &function_node;
                if (auto elem = peelNormalizedMapTupleElements(column, std::span<const FunctionNode * const>{&fn_ptr, 1}, *storage);
                    elem && DataTypeMap::hasNormalizableMaps(*elem->type))
                    materialized_tuple_map_paths.insert(makeColumnInSource(column_source, elem->name));
            }

            if (isMap(column.type) && !maps_on_storages_rejecting_subcolumns_in_prewhere.contains(qualified_name)
                && storageRejectsMapSubcolumnsInPrewhere(column_source, subcolumn_support_cache))
                maps_on_storages_rejecting_subcolumns_in_prewhere.insert(qualified_name);

            ++optimized_identifiers_count[qualified_name];
            /// On `map_normalize_keys` tables, `m[k]` may appear in primary/partition/sorting/sampling keys
            /// and minmax/set skip indexes, which do not recognize `m.key_<k>`. Do not bypass `all_key_columns`.
            if (transformers_safe_with_indexes.contains(transformer_key) && !(normalized_map_storage && is_map_array_element))
            {
                bool is_index_safe = true;
                if (column.type->getTypeId() == TypeIndex::Object && function_node.getFunctionName() == "arrayElement")
                {
                    auto it = key_subscript_keys.find(qualified_name);
                    if (it != key_subscript_keys.end())
                    {
                        const auto & args = function_node.getArguments().getNodes();
                        if (args.size() == 2)
                        {
                            if (auto key = tryGetJSONPathElement(args[1], /*allow_nullable_or_low_cardinality=*/ true))
                            {
                                if (it->second.contains(*key))
                                    is_index_safe = false;
                            }
                        }
                    }
                }

                if (is_index_safe)
                    ++optimized_identifiers_index_safe_count[qualified_name];
            }
            /// Unlike `has(m.keys, key)`, `m.exists_<key>` skips `values` I/O (and reads one bucket on `with_buckets`).
            /// Conversely, `m.key_<key>` reads the whole `Map` on `basic` parts, so disallow `filter_only` for
            /// `arrayElement` unless the storage is bucketed or an explicit index exists on `m.key_<key>`.
            const bool subcolumn_is_indexed = normalized_read
                && indexed_map_subcolumns.contains(makeColumnInSource(column_source, normalized_read->subcolumn.name));
            const bool allow_filter_only =
                (transformers_optimize_in_filter_with_full_column.contains(transformer_key)
                    && !(is_map_array_element && !bucketed_map_storage && !subcolumn_is_indexed)
                    && (!transformers_optimize_only_in_prewhere_with_full_column.contains(transformer_key)
                        || (!in_prewhere_stack.empty() && in_prewhere_stack.back())))
                || (is_map_contains_key && normalized_read.has_value());
            if (in_where_prewhere && allow_filter_only)
                identifiers_with_filter_optimization.insert(qualified_name);
            return;
        }

        const auto normalized_map = tryResolveNormalizedMapRead(function_node, first_argument_column_node, column_source, intermediates, &subcolumn_support_cache);
        if (!normalized_map && !chained_node_transformers.contains(transformer_key))
            return;

        ++optimized_identifiers_count[qualified_name];
        const bool subcolumn_is_indexed = normalized_map
            && indexed_map_subcolumns.contains(makeColumnInSource(column_source, normalized_map->subcolumn.name));
        if (normalized_map && in_where_prewhere
            && canOptimizeMapReadInFilterOnly(storage.get(), function_node.getFunctionName(), subcolumn_is_indexed, subcolumn_support_cache))
            identifiers_with_filter_optimization.insert(qualified_name);
        for (const auto * func : intermediates)
            ++chained_pattern_inner_skip_count[func];
    }
};

/// Whether computing the call again can give another value: a stateful function or one not deterministic within the query, such as
/// `arrayJoin` or `rand`, also when it is called in a lambda argument (a lambda is as deterministic as its body).
bool canDifferWhenComputedAgain(const FunctionNode & function_node)
{
    auto differs = [](const IQueryTreeNode * node)
    {
        const auto * call = node->as<FunctionNode>();
        const auto function = call ? call->getFunction() : nullptr;
        return function && (function->isStateful() || !function->isDeterministicInScopeOfQuery());
    };
    if (differs(&function_node))
        return true;

    UnorderedSetWithMemoryTracking<const IQueryTreeNode *> visited;
    VectorWithMemoryTracking<const IQueryTreeNode *> nodes_to_process;
    for (const auto & argument : function_node.getArguments().getNodes())
        if (argument && argument->getNodeType() == QueryTreeNodeType::LAMBDA)
            nodes_to_process.push_back(argument.get());

    while (!nodes_to_process.empty())
    {
        const auto * node = nodes_to_process.back();
        nodes_to_process.pop_back();
        if (!visited.insert(node).second)
            continue;
        if (differs(node))
            return true;
        if (!isQueryOrUnionNode(node))
            for (const auto & child : node->getChildren())
                if (child)
                    nodes_to_process.push_back(child.get());
    }
    return false;
}

/// Copies WHERE or PREWHERE that shares a node with another clause (alias references share one node, some rewrites are in place).
/// Returns the filter nodes under a call that canDifferWhenComputedAgain: other clauses reuse WHERE's value of the same expression.
UnorderedSetWithMemoryTracking<const IQueryTreeNode *> collectFilterNodesNotToRewrite(QueryNode & query_node)
{
    /// Both passes identify a column by its table node, so the copy must keep the subqueries.
    copyFiltersSharingNodes(query_node, /*keep_subqueries=*/ true);

    VectorWithMemoryTracking<std::pair<const IQueryTreeNode *, bool>> filter_nodes_to_process;
    for (const auto & filter : {query_node.getWhere(), query_node.getPrewhere()})
        if (filter)
            filter_nodes_to_process.emplace_back(filter.get(), false);

    UnorderedSetWithMemoryTracking<const IQueryTreeNode *> result;
    UnorderedSetWithMemoryTracking<const IQueryTreeNode *> visited_safe;
    while (!filter_nodes_to_process.empty())
    {
        auto [node, unsafe] = filter_nodes_to_process.back();
        filter_nodes_to_process.pop_back();
        if (!(unsafe ? result : visited_safe).insert(node).second)
            continue;
        if (isQueryOrUnionNode(node))
            continue;

        const auto * function_node = node->as<FunctionNode>();
        bool children_unsafe = unsafe || (function_node && canDifferWhenComputedAgain(*function_node));
        for (const auto & child : node->getChildren())
            if (child)
                filter_nodes_to_process.emplace_back(child.get(), children_unsafe);
    }

    return result;
}

/// Second pass optimizes functions to subcolumns for allowed identifiers.
/// For identifiers in `filter_only`, the rewrite is restricted to WHERE/PREWHERE
/// clauses only, because in post-aggregation clauses (HAVING, ORDER BY, etc.)
/// the subcolumn would not be present in the block after GROUP BY.
/// A use whose rewrite can change another clause is not rewritten, see collectFilterNodesNotToRewrite.
class FunctionToSubcolumnsVisitorSecondPass : public InDepthQueryTreeVisitorWithContext<FunctionToSubcolumnsVisitorSecondPass>
{
private:
    IdentifiersToOptimize identifiers_to_optimize;
    std::unordered_set<const IQueryTreeNode *> outer_joined_tables;

    /// Stack tracking whether the current node is inside a WHERE or PREWHERE clause.
    /// One entry per QueryNode depth; true means we are inside WHERE/PREWHERE.
    std::vector<bool> in_where_prewhere_stack;
    /// Same query-depth tracking, true only while visiting PREWHERE.
    std::vector<bool> in_prewhere_stack;
    /// One entry per QueryNode depth, see collectFilterNodesNotToRewrite.
    VectorWithMemoryTracking<UnorderedSetWithMemoryTracking<const IQueryTreeNode *>> filter_nodes_not_to_rewrite;

    CorrelatedColumnsStack correlated_columns;
    SubcolumnSupportCache subcolumn_support_cache;

public:
    using Base = InDepthQueryTreeVisitorWithContext<FunctionToSubcolumnsVisitorSecondPass>;
    using Base::Base;

    FunctionToSubcolumnsVisitorSecondPass(ContextPtr context_,
        IdentifiersToOptimize identifiers_to_optimize_,
        std::unordered_set<const IQueryTreeNode *> outer_joined_tables_)
        : Base(std::move(context_))
        , identifiers_to_optimize(std::move(identifiers_to_optimize_))
        , outer_joined_tables(std::move(outer_joined_tables_))
    {
    }

    bool needChildVisit(const QueryTreeNodePtr & parent, const QueryTreeNodePtr & child)
    {
        if (const auto * query_node = parent->as<QueryNode>())
        {
            if (!in_where_prewhere_stack.empty())
            {
                bool is_where = query_node->hasWhere() && child.get() == query_node->getWhere().get();
                bool is_prewhere = query_node->hasPrewhere() && child.get() == query_node->getPrewhere().get();
                in_where_prewhere_stack.back() = is_where || is_prewhere;
                in_prewhere_stack.back() = is_prewhere;
            }
        }
        return true;
    }

    void enterImpl(QueryTreeNodePtr & node)
    {
        if (!getSettings()[Setting::optimize_functions_to_subcolumns])
            return;

        if (auto * query_node = node->as<QueryNode>())
        {
            in_where_prewhere_stack.push_back(false);
            in_prewhere_stack.push_back(false);
            filter_nodes_not_to_rewrite.push_back(
                !identifiers_to_optimize.filter_only.empty() && (query_node->hasWhere() || query_node->hasPrewhere())
                    ? collectFilterNodesNotToRewrite(*query_node) : UnorderedSetWithMemoryTracking<const IQueryTreeNode *>{});
            correlated_columns.enter(query_node->getCorrelatedColumns());
            return;
        }

        if (const auto * union_node = node->as<UnionNode>())
        {
            correlated_columns.enter(union_node->getCorrelatedColumns());
            return;
        }

        auto [function, column, source, intermediates]
            = getTypedNodesForOptimization(node, getContext(), subcolumn_support_cache);
        if (function)
            rewrite(node, *function, *column, source, intermediates);
    }

    void leaveImpl(const QueryTreeNodePtr & node)
    {
        if (!getSettings()[Setting::optimize_functions_to_subcolumns])
            return;

        if (node->as<QueryNode>())
        {
            in_where_prewhere_stack.pop_back();
            in_prewhere_stack.pop_back();
            filter_nodes_not_to_rewrite.pop_back();
            correlated_columns.leave();
        }
        else if (node->as<UnionNode>())
        {
            correlated_columns.leave();
        }
    }

private:
    void rewrite(
        QueryTreeNodePtr & node, FunctionNode & function, const ColumnNode & base_column, const TableExpressionNodePtr & source,
        std::vector<FunctionNode *> & intermediates)
    {
        const auto qualified_name = makeColumnInSource(source, base_column.getColumnName());

        /// The first pass never counts a correlated use, but the identifier can still be in
        /// `filter_only` because of a use of the same column in the outer query's WHERE.
        if (correlated_columns.contains(qualified_name))
            return;

        const bool everywhere = identifiers_to_optimize.everywhere.contains(qualified_name);
        const bool in_where_prewhere = !in_where_prewhere_stack.empty() && in_where_prewhere_stack.back();
        if (!everywhere
            && (!in_where_prewhere
                || !identifiers_to_optimize.filter_only.contains(qualified_name)
                || filter_nodes_not_to_rewrite.back().contains(node.get())))
            return;

        if (auto read = tryResolveNormalizedMapRead(function, base_column, source, intermediates, &subcolumn_support_cache))
        {
            const bool subcolumn_is_indexed = identifiers_to_optimize.indexed_map_subcolumns.contains(
                makeColumnInSource(source, read->subcolumn.name));
            if (!everywhere
                && !canOptimizeMapReadInFilterOnly(
                    getStorageForColumnSource(source).get(), function.getFunctionName(), subcolumn_is_indexed, subcolumn_support_cache))
                return;
            if (!in_where_prewhere)
            {
                bool blocked = identifiers_to_optimize.blocked_normalized_map_paths.contains(makeColumnInSource(source, read->map_name));
                if (!blocked)
                {
                    for (const auto & [root, _] : Nested::getAllColumnAndSubcolumnPairs(read->map_name))
                        if (identifiers_to_optimize.blocked_normalized_map_paths.contains(makeColumnInSource(source, String(root))))
                        {
                            blocked = true;
                            break;
                        }
                }
                if (blocked)
                    return;
            }
            auto result_type = function.getResultType();
            node = std::make_shared<ColumnNode>(std::move(read->subcolumn), source);
            if (!result_type->equals(*node->getResultType()))
                node = buildCastFunction(node, result_type, getContext());
            return;
        }

        auto column = base_column.getColumn();
        const auto type = column.type->getTypeId();
        const auto transformer_key = std::make_pair(type, function.getFunctionName());

        /// For `filter_only` identifiers:
        ///  * other chained optimizations have no filter-only form;
        ///  * transformers requiring PREWHERE must only rewrite in PREWHERE;
        ///  * `basic` Map `arrayElement` must not run in `filter_only` (would double-read the full Map).
        if (!everywhere
            && (!intermediates.empty()
                || (transformers_optimize_only_in_prewhere_with_full_column.contains(transformer_key)
                    && (in_prewhere_stack.empty() || !in_prewhere_stack.back()))
                || (type == TypeIndex::Map && function.getFunctionName() == "arrayElement"
                    && !canOptimizeMapReadInFilterOnly(
                        getStorageForColumnSource(source).get(), function.getFunctionName(), /*subcolumn_is_indexed=*/false, subcolumn_support_cache))))
            return;

        if (type == TypeIndex::Nullable && outer_joined_tables.contains(source.get()))
            return;

        auto result_type = function.getResultType();
        ColumnContext ctx{std::move(column), source, getContext(), subcolumn_support_cache, correlated_columns.innermostIsCorrelated()};
        if (intermediates.empty())
        {
            auto it = node_transformers.find(transformer_key);
            if (it == node_transformers.end())
                return;
            it->second(node, function, ctx);
        }
        else
        {
            auto it = chained_node_transformers.find(transformer_key);
            if (it == chained_node_transformers.end())
                return;
            it->second(node, function, ctx, intermediates);
        }
        if (!result_type->equals(*node->getResultType()))
            node = buildCastFunction(node, result_type, getContext());
    }
};

class GetOuterJoinedTablesVisitor : public InDepthQueryTreeVisitorWithContext<GetOuterJoinedTablesVisitor>
{
public:
    using Base = InDepthQueryTreeVisitorWithContext<GetOuterJoinedTablesVisitor>;
    using Base::Base;

    void enterImpl(const QueryTreeNodePtr & node)
    {
        /// If we are inside the subtree of a JOIN.
        if (!join_nodes_stack.empty())
        {
            const auto * current_join_node = join_nodes_stack.top();

            /// If we are in the left (right) subtree of a LEFT (RIGHT) JOIN, skip this subtree
            /// and mark all tables as outer-joined tables.
            if (isLeftOrFull(current_join_node->getKind()) && current_join_node->getRightTableExpressionNode().get() == node.get())
                need_skip_subtree = true;
            if (isRightOrFull(current_join_node->getKind()) && current_join_node->getLeftTableExpressionNode().get() == node.get())
                need_skip_subtree = true;
        }

        /// Once a JOIN node is entered, keep it on the stack until it is left.
        if (const auto * join_node = node->as<JoinNode>(); join_node && !need_skip_subtree)
        {
            join_nodes_stack.push(join_node);
            return;
        }

        if (node->as<TableNode>() || node->as<TableFunctionNode>())
        {
            if (need_skip_subtree)
                outer_joined_tables.insert(node.get());
            return;
        }
    }

    void leaveImpl(const QueryTreeNodePtr & node)
    {
        if (join_nodes_stack.empty())
            return;

        const auto * current_join_node = join_nodes_stack.top();

        /// Leaving the left (or right) subtree of a LEFT (or RIGHT) JOIN.
        if (node.get() == current_join_node->getRightTableExpressionNode().get()
         || node.get() == current_join_node->getLeftTableExpressionNode().get())
            need_skip_subtree = false;

        /// Leaving a JOIN node.
        if (node.get() == current_join_node)
            join_nodes_stack.pop();
    }

    bool need_skip_subtree = false;
    std::stack<const JoinNode *> join_nodes_stack;
    std::unordered_set<const IQueryTreeNode *> outer_joined_tables;
};

}

bool isShardNormalizedMapReadEligible(const TableNode & table)
{
    const auto & storage = table.getStorage();
    return storage && storage->supportsPlannerSubcolumnRewrite()
        && (storage->hasNormalizedMapKeys() || storage->hasBucketedMapSerialization());
}

NameSet getShardNormalizedMapEligibleColumns(
    const StorageInMemoryMetadata & metadata, bool optimize_use_projections, bool has_aggregation)
{
    NameSet result;
    for (const auto & column : metadata.getColumns().getAllPhysical())
        if (DataTypeMap::hasNormalizableMaps(*column.type))
            result.insert(column.name);

    if (result.empty())
        return result;

    /// Keep expressions used by keys, indexes, and applicable projections logical on shards.
    /// A dependency on a Tuple subcolumn also rules out replacing lookups under its storage root,
    /// whereas direct `.key_*` / `.exists_*` subcolumn dependencies benefit from the rewrite.
    const auto & table_columns = metadata.getColumns();
    const auto exclude = [&](const auto & names)
    {
        for (const auto & name : names)
        {
            if (isMapKeyOrExistsSubcolumn(table_columns, name))
                continue;
            for (const auto & [root, _] : Nested::getAllColumnAndSubcolumnPairs(name))
                result.erase(String(root));
            result.erase(name);
        }
    };
    exclude(metadata.getColumnsRequiredForPrimaryKey());
    exclude(metadata.getColumnsRequiredForSortingKey());
    exclude(metadata.getColumnsRequiredForPartitionKey());
    exclude(metadata.getColumnsRequiredForSampling());
    for (const auto & index : metadata.getSecondaryIndices())
        exclude(index.expression->getRequiredColumns());
    if (optimize_use_projections)
    {
        for (const auto & projection : metadata.getProjections())
        {
            if (projection.type == ProjectionDescription::Type::Aggregate && !has_aggregation)
                continue;
            for (const auto & name : projection.getRequiredColumns())
            {
                if (projection.sample_block.has(name) || isMapKeyOrExistsSubcolumn(table_columns, name))
                    continue;
                for (const auto & [root, _] : Nested::getAllColumnAndSubcolumnPairs(name))
                    result.erase(String(root));
                result.erase(name);
            }
        }
    }
    return result;
}

std::optional<ShardMapKeyRewrite> tryBuildShardMapKeyExpression(
    const FunctionNode & function, const TableExpressionNodePtr & table, const NameSet & eligible_columns)
{
    const auto & arguments = function.getArguments().getNodes();
    /// Avoid walking argument chains for unrelated functions in the Planner's DAG traversal.
    if (arguments.size() != 2 || normalizedMapSubcolumnPrefix(function.getFunctionName()).empty())
        return {};
    std::vector<FunctionNode *> intermediates;
    const auto * column = findBaseColumn(arguments.front().get(), intermediates);
    if (!column || column->getColumnSourceOrNull().get() != table.get())
        return {};
    auto read = tryResolveNormalizedMapRead(function, *column, table, intermediates);
    if (!read)
        return {};
    auto root = read->subcolumn.getNameInStorage();
    if (!eligible_columns.contains(root))
        return {};
    return ShardMapKeyRewrite{std::make_shared<ColumnNode>(std::move(read->subcolumn), table), column, std::move(root), std::move(read->map_name)};
}

void FunctionToSubcolumnsPass::run(QueryTreeNodePtr & query_tree_node, ContextPtr context)
{
    FunctionToSubcolumnsVisitorFirstPass first_visitor(context);
    first_visitor.visit(query_tree_node);
    auto identifiers_to_optimize = first_visitor.getIdentifiersToOptimize();

    if (identifiers_to_optimize.empty())
        return;

    /// Tables appearing in LEFT or RIGHT JOIN may produce default values for missing rows.
    /// Inserting a default into a null-mask (of type UInt8) gives a different result than inserting NULL into a Nullable column.
    /// Therefore, functions on Nullable columns from outer-joined tables cannot be optimized.
    GetOuterJoinedTablesVisitor outer_join_visitor(context);
    outer_join_visitor.visit(query_tree_node);
    FunctionToSubcolumnsVisitorSecondPass second_visitor(std::move(context), std::move(identifiers_to_optimize), std::move(outer_join_visitor.outer_joined_tables));
    second_visitor.visit(query_tree_node);
}

}
