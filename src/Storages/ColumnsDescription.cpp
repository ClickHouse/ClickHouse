#include <Storages/ColumnsDescription.h>

#include <memory>
#include <mutex>
#include <shared_mutex>
#include <Compression/CompressionFactory.h>
#include <algorithm>
#include <functional>
#include <tuple>
#include <unordered_map>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnFunction.h>
#include <Core/Defines.h>
#include <Core/Settings.h>
#include <Core/Names.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeCustom.h>
#include <DataTypes/DataTypeCustomSimpleAggregateFunction.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeFunction.h>
#include <DataTypes/DataTypeNested.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/NestedUtils.h>
#include <DataTypes/Serializations/SerializationQuantizedVector.h>
#include <DataTypes/subcolumnResolution.h>
#include <Functions/FunctionsMiscellaneous.h>
#include <Functions/IFunction.h>
#include <Compression/CompressionCodecQuantized.h>
#include <IO/ReadBuffer.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBuffer.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Access/AccessRights.h>
#include <Access/ContextAccess.h>
#include <Interpreters/Context.h>
#include <Parsers/StorageID.h>
#include <Interpreters/ActionsDAGTraversal.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/ExpressionAnalyzer.h>
#include <Interpreters/FunctionNameNormalizer.h>
#include <Interpreters/TreeRewriter.h>
#include <Interpreters/addTypeConversionToAST.h>
#include <Parsers/ASTCodecDeclaration.h>
#include <Parsers/ASTColumnDeclaration.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/ASTSubquery.h>
#include <Parsers/ExpressionElementParsers.h>
#include <Parsers/ExpressionListParsers.h>
#include <Parsers/ParserCreateQuery.h>
#include <Parsers/parseQuery.h>
#include <Storages/IStorage.h>
#include <Storages/StorageDummy.h>
#include <Common/Exception.h>
#include <Common/StringUtils.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/checkStackSize.h>
#include <Common/quoteString.h>
#include <Common/randomSeed.h>
#include <Common/typeid_cast.h>
#include <Analyzer/AggregationUtils.h>
#include <Analyzer/ColumnNode.h>
#include <Analyzer/ListNode.h>
#include <Analyzer/MatcherNode.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/QueryTreeBuilder.h>
#include <Analyzer/Resolve/QueryAnalyzer.h>
#include <Analyzer/TableNode.h>
#include <Planner/PlannerActionsVisitor.h>
#include <Planner/PlannerContext.h>
#include <Planner/Utils.h>
#include <Planner/CollectSets.h>
#include <Planner/CollectTableExpressionData.h>
#include <Processors/QueryPlan/Optimizations/actionsDAGUtils.h>


namespace DB
{

namespace Setting
{
    extern const SettingsBool enable_case_insensitive_syntax;
}

namespace ErrorCodes
{
    extern const int NO_SUCH_COLUMN_IN_TABLE;
    extern const int NOT_FOUND_COLUMN_IN_BLOCK;
    extern const int ILLEGAL_COLUMN;
    extern const int CANNOT_PARSE_TEXT;
    extern const int THERE_IS_NO_DEFAULT_VALUE;
    extern const int LOGICAL_ERROR;
    extern const int UNKNOWN_IDENTIFIER;
    extern const int CYCLIC_ALIASES;
}

ColumnDescription::ColumnDescription(String name_, DataTypePtr type_)
    : name(std::move(name_)), type(std::move(type_))
{
}

ColumnDescription::ColumnDescription(String name_, DataTypePtr type_, String comment_)
    : name(std::move(name_)), type(std::move(type_)), comment(std::move(comment_))
{
}

ColumnDescription::ColumnDescription(String name_, DataTypePtr type_, ASTPtr codec_, String comment_)
    : name(std::move(name_)), type(std::move(type_)), comment(std::move(comment_)), codec(codec_)
{
}

ColumnDescription & ColumnDescription::operator=(const ColumnDescription & other)
{
    if (this == &other)
        return *this;

    name = other.name;
    type = other.type;
    default_desc = other.default_desc;
    comment = other.comment;
    codec = other.codec ? other.codec->clone() : nullptr;
    subcolumn_codecs = other.subcolumn_codecs;
    settings = other.settings;
    ttl = other.ttl ? other.ttl->clone() : nullptr;
    statistics = other.statistics;

    return *this;
}

ColumnDescription & ColumnDescription::operator=(ColumnDescription && other) /// NOLINT(hicpp-noexcept-move,performance-noexcept-move-constructor)
{
    if (this == &other)
        return *this;

    name = std::move(other.name);
    type = std::move(other.type);
    default_desc = std::move(other.default_desc);
    comment = std::move(other.comment);

    codec = other.codec ? other.codec->clone() : nullptr;
    other.codec.reset();

    subcolumn_codecs = std::move(other.subcolumn_codecs);

    settings = std::move(other.settings);

    ttl = other.ttl ? other.ttl->clone() : nullptr;
    other.ttl.reset();

    statistics = std::move(other.statistics);

    return *this;
}

bool ColumnDescription::operator==(const ColumnDescription & other) const
{
    auto ast_to_str = [](const ASTPtr & ast) { return ast ? ast->formatWithSecretsOneLine() : String{}; };

    return name == other.name
        && type->equals(*other.type)
        && default_desc == other.default_desc
        && statistics == other.statistics
        && ast_to_str(codec) == ast_to_str(other.codec)
        && subcolumn_codecs == other.subcolumn_codecs
        && settings == other.settings
        && ast_to_str(ttl) == ast_to_str(other.ttl);
}

/// This is how a column is serialized into ZooKeeper, and `ColumnsDescription::operator==` compares
/// two sets of columns through it, so the text must not depend on the redundant parentheses the user
/// has written around a `DEFAULT`, `CODEC` or `TTL` expression.
static String formatASTStateAware(IAST & ast, IAST::FormatState & state)
{
    WriteBufferFromOwnString buf;
    IAST::FormatSettings settings(true);
    settings.ignore_redundant_parentheses = true;
    ast.format(buf, settings, state, IAST::FormatStateStacked());
    return buf.str();
}

void ColumnDescription::writeText(WriteBuffer & buf, IAST::FormatState & state, bool include_comment, bool include_codec) const
{
    /// NOTE: Serialization format is insane.

    writeBackQuotedString(name, buf);
    writeChar(' ', buf);
    writeEscapedString(type->getName(), buf);

    if (default_desc.expression)
    {
        writeChar('\t', buf);
        DB::writeText(DB::toString(default_desc.kind), buf);
        writeChar('\t', buf);
        writeEscapedString(formatASTStateAware(*default_desc.expression, state), buf);
    }

    if (!comment.empty() && include_comment)
    {
        writeChar('\t', buf);
        DB::writeText("COMMENT ", buf);
        auto ast = ASTLiteral(Field(comment));
        writeEscapedString(formatASTStateAware(ast, state), buf);
    }

    if (codec && include_codec)
    {
        writeChar('\t', buf);
        writeEscapedString(formatASTStateAware(*codec, state), buf);
    }

    if (statistics.hasExplicitStatistics())
    {
        writeChar('\t', buf);
        writeEscapedString(formatASTStateAware(*statistics.getAST(), state), buf);
    }

    if (ttl)
    {
        writeChar('\t', buf);
        DB::writeText("TTL ", buf);
        writeEscapedString(formatASTStateAware(*ttl, state), buf);
    }

    if (!settings.empty())
    {
        writeChar('\t', buf);
        DB::writeText("SETTINGS ", buf);
        DB::writeText("(", buf);
        ASTSetQuery ast;
        ast.is_standalone = false;
        ast.changes = settings;
        writeEscapedString(formatASTStateAware(ast, state), buf);
        DB::writeText(")", buf);
    }

    writeChar('\n', buf);
}

void ColumnDescription::readText(ReadBuffer & buf)
{
    readBackQuotedString(name, buf);
    assertChar(' ', buf);

    String type_string;
    readEscapedString(type_string, buf);
    type = getStoredDataType(type_string);

    if (checkChar('\t', buf))
    {
        String modifiers;
        readEscapedStringUntilEOL(modifiers, buf);

        ParserColumnDeclaration column_parser(/* require type */ true);
        ASTPtr ast = parseQuery(column_parser, "x T " + modifiers, "column parser", 0, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);

        if (auto * col_ast = ast->as<ASTColumnDeclaration>())
        {
            if (auto col_default_expression = col_ast->getDefaultExpression())
            {
                default_desc.kind = toColumnDefaultKind(col_ast->default_specifier);
                default_desc.expression = std::move(col_default_expression);
                default_desc.ephemeral_default = col_ast->ephemeral_default;
            }

            if (auto col_comment = col_ast->getComment())
                comment = col_comment->as<ASTLiteral &>().value.safeGet<String>();

            if (auto col_codec = col_ast->getCodec())
                codec = CompressionCodecFactory::instance().validateCodecAndGetPreprocessedAST(col_codec, type, CodecValidationSettings::trusted());

            if (auto col_ttl = col_ast->getTTL())
                ttl = col_ttl;

            if (auto col_settings = col_ast->getSettings())
                settings = col_settings->as<ASTSetQuery &>().changes;

            if (auto col_statistics_desc = col_ast->getStatisticsDesc())
                statistics = ColumnStatisticsDescription::fromStatisticsDescriptionAST(col_statistics_desc, name, type);
        }
        else
            throw Exception(ErrorCodes::CANNOT_PARSE_TEXT, "Cannot parse column description");
    }
}

ColumnsDescription & ColumnsDescription::operator=(const ColumnsDescription & other)
{
    if (this != &other)
    {
        columns = other.columns;
        subcolumns = other.subcolumns;
        invalidateGetCache();
    }
    return *this;
}

ColumnsDescription & ColumnsDescription::operator=(ColumnsDescription && other) noexcept
{
    if (this != &other)
    {
        columns = std::move(other.columns);
        subcolumns = std::move(other.subcolumns);
        /// Steal the cache from `other`: it is consistent with the columns we just moved.
        /// Lock `*this` only; `other` is moved-from and has no concurrent users by contract.
        std::lock_guard lock(get_cache_mutex);
        get_cache = std::move(other.get_cache);
    }
    return *this;
}

ColumnsDescription::GetCacheKey ColumnsDescription::makeGetCacheKey(const GetColumnsOptions & options)
{
    return GetCacheKey{
        static_cast<UInt8>(options.kind),
        static_cast<UInt8>(options.virtuals_kind),
        static_cast<UInt8>(options.virtuals_place),
        static_cast<UInt8>((options.with_subcolumns ? 1 : 0) | (options.with_dynamic_subcolumns ? 2 : 0))};
}

void ColumnsDescription::invalidateGetCache() const
{
    std::lock_guard lock(get_cache_mutex);
    get_cache.clear();
}

ColumnsDescription::ColumnsDescription(std::initializer_list<ColumnDescription> ordinary)
{
    for (auto && elem : ordinary)
        add(elem);
}

ColumnsDescription ColumnsDescription::fromNamesAndTypes(NamesAndTypes ordinary)
{
    ColumnsDescription result;
    for (auto & elem : ordinary)
        result.add(ColumnDescription(std::move(elem.name), std::move(elem.type)));
    return result;
}

ColumnsDescription::ColumnsDescription(NamesAndTypesList ordinary, bool with_subcolumns)
{
    for (auto & elem : ordinary)
        add(ColumnDescription(std::move(elem.name), std::move(elem.type)), String(), false, with_subcolumns);
}

ColumnsDescription::ColumnsDescription(NamesAndTypesList ordinary, NamesAndAliases aliases)
{
    for (auto & elem : ordinary)
        add(ColumnDescription(std::move(elem.name), std::move(elem.type)));

    setAliases(std::move(aliases));
}

void ColumnsDescription::setAliases(NamesAndAliases aliases)
{
    for (auto & alias : aliases)
    {
        ColumnDescription description(std::move(alias.name), std::move(alias.type), std::move(alias.comment));
        description.default_desc.kind = ColumnDefaultKind::Alias;

        const char * alias_expression_pos = alias.expression.data();
        const char * alias_expression_end = alias_expression_pos + alias.expression.size();
        ParserExpression expression_parser;
        description.default_desc.expression = parseQuery(expression_parser, alias_expression_pos, alias_expression_end, "expression", 0, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);

        add(std::move(description));
    }
}


/// We are trying to find first column from end with name `column_name` or with a name beginning with `column_name` and ".".
/// For example "fruits.bananas"
/// names are considered the same if they completely match or `name_without_dot` matches the part of the name to the point
static auto getNameRange(const ColumnsDescription::ColumnsContainer & columns, const String & name_without_dot)
{
    /// First we need to check if we have column with name name_without_dot
    /// and if not - check if we have names that start with name_with_dot
    const auto & columns_by_name = columns.get<1>();
    if (auto it = columns_by_name.find(name_without_dot); it != columns_by_name.end())
    {
        auto sequenced_it = columns.project<0>(it);
        return std::make_pair(sequenced_it, std::next(sequenced_it));
    }

    String name_with_dot = name_without_dot + ".";
    auto begin = std::find_if(columns.begin(), columns.end(), [&](const auto & column){ return startsWith(column.name, name_with_dot); });

    if (begin == columns.end())
        return std::make_pair(begin, begin);

    auto end = std::next(begin);
    for (; end != columns.end(); ++end)
    {
        if (!startsWith(end->name, name_with_dot))
            break;
    }

    return std::make_pair(begin, end);
}

void attachQuantizeSerializationIfNeeded(ColumnDescription & column)
{
    auto params = tryExtractQuantizedCodecParams(column.codec);
    if (!params)
        return;

    /// Idempotent: do not wrap twice if the column is re-added (e.g. when copying a ColumnsDescription).
    const auto * existing = column.type->getCustomSerialization();
    if (existing && typeidEquals(typeid(*existing), typeid(SerializationQuantizedVector)))
        return;

    const auto * array_type = typeid_cast<const DataTypeArray *>(column.type.get());
    WhichDataType nested = array_type ? WhichDataType(array_type->getNestedType()) : WhichDataType(column.type);
    const bool is_byte_vector = nested.isInt8() || (nested.isUInt8() && array_type && !isBool(array_type->getNestedType()));
    if (!array_type || !(nested.isFloat32() || nested.isFloat64() || nested.isBFloat16() || is_byte_vector))
        throw Exception(ErrorCodes::ILLEGAL_COLUMN,
            "Column {} has a Quantized codec, which is only supported for Array(Float32), Array(Float64), "
            "Array(BFloat16), Array(Int8) or Array(UInt8) columns, but its type is {}", column.name, column.type->getName());

    /// Quantizing one-byte elements to one-byte `Int8` codes saves nothing.
    if (is_byte_vector && (params->method == "int8" || params->method == "prefix_int8"))
        throw Exception(ErrorCodes::ILLEGAL_COLUMN,
            "Column {} of type {} has a Quantized codec with method '{}', which is not supported for Array(Int8) and "
            "Array(UInt8) columns", column.name, column.type->getName(),
            params->method == "int8" ? "int8" : "prefix' with format 'int8");

    auto custom_serialization = std::make_shared<SerializationQuantizedVector>(column.type->getDefaultSerialization(), *params);
    column.type->setCustomization(std::make_unique<DataTypeCustomDesc>(nullptr, std::move(custom_serialization)));
}

void attachQuantizeSerializations(NamesAndTypesList & columns, const ColumnsDescription & metadata)
{
    for (auto & column : columns)
    {
        /// Same type only: a dropped and re-added column would throw in the helper.
        const auto * column_in_metadata = metadata.tryGet(column.name);
        if (!column_in_metadata || !column_in_metadata->codec || !column_in_metadata->type->equals(*column.type))
            continue;

        /// The customization lands on the shared type instance, i.e. on column.type itself.
        ColumnDescription column_with_codec(column.name, column.type, column_in_metadata->codec, {});
        attachQuantizeSerializationIfNeeded(column_with_codec);
    }
}

void ColumnsDescription::add(ColumnDescription column, const String & after_column, bool first, bool add_subcolumns)
{
    if (has(column.name))
        throw Exception(ErrorCodes::ILLEGAL_COLUMN,
                        "Cannot add column {}: column with this name already exists", column.name);

    attachQuantizeSerializationIfNeeded(column);

    /// Normalize ASTs to be compatible with InterpreterCreateQuery.
    if (column.default_desc.expression)
        FunctionNameNormalizer::visit(column.default_desc.expression.get());
    if (column.ttl)
        FunctionNameNormalizer::visit(column.ttl.get());

    auto insert_it = columns.cend();

    if (first)
        insert_it = columns.cbegin();
    else if (!after_column.empty())
    {
        auto range = getNameRange(columns, after_column);
        if (range.first == range.second)
            throw Exception(ErrorCodes::NO_SUCH_COLUMN_IN_TABLE, "Wrong column name. Cannot find column {} to insert after", after_column);

        insert_it = range.second;
    }

    /// Aliases don't have real subcolumns, they should be extracted
    /// using getSubcolumn after expression evaluation.
    const bool register_subcolumns = add_subcolumns && column.default_desc.kind != ColumnDefaultKind::Alias;
    auto inserted_it = columns.get<0>().insert(insert_it, std::move(column)).first;
    if (register_subcolumns)
        addSubcolumns(inserted_it->name, inserted_it->type);
    invalidateGetCache();
}

void ColumnsDescription::addIfNotExists(ColumnDescription column)
{
    if (!has(column.name))
        add(std::move(column));
}

void ColumnsDescription::remove(const String & column_name)
{
    auto range = getNameRange(columns, column_name);
    if (range.first == range.second)
    {
        throw Exception(ErrorCodes::NO_SUCH_COLUMN_IN_TABLE, "There is no column {} in table{}", column_name, getHintsMessage(column_name));
    }

    for (auto list_it = range.first; list_it != range.second;)
    {
        removeSubcolumns(list_it->name);
        list_it = columns.get<0>().erase(list_it);
    }
    invalidateGetCache();
}

void ColumnsDescription::rename(const String & column_from, const String & column_to)
{
    auto it = columns.get<1>().find(column_from);
    if (it == columns.get<1>().end())
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot find column {} in ColumnsDescription{}",
                        column_from, getHintsMessage(column_from));
    }

    /// Before `modify_key`: `column_from` may refer to the name of the renamed column itself.
    /// A column whose claims all belong to other columns may own some under the new name.
    const bool register_subcolumns = it->default_desc.kind != ColumnDefaultKind::Alias
        && (subcolumns.get<1>().find(column_from) != subcolumns.get<1>().end() || !subcolumns.empty());
    removeSubcolumns(column_from);

    bool renamed = columns.get<1>().modify_key(it, [&column_to] (String & old_name)
    {
        old_name = column_to;
    });

    if (renamed && register_subcolumns)
        addSubcolumns(column_to, it->type);
    invalidateGetCache();
}

void ColumnsDescription::modifyColumnOrder(const String & column_name, const String & after_column, bool first)
{
    const auto & reorder_column = [&](auto get_new_pos)
    {
        auto column_range = getNameRange(columns, column_name);

        if (column_range.first == column_range.second)
            throw Exception(ErrorCodes::NO_SUCH_COLUMN_IN_TABLE, "There is no column {} in table.", column_name);

        std::vector<ColumnDescription> moving_columns;
        for (auto list_it = column_range.first; list_it != column_range.second;)
        {
            moving_columns.emplace_back(*list_it);
            list_it = columns.get<0>().erase(list_it);
        }

        columns.get<0>().insert(get_new_pos(), moving_columns.begin(), moving_columns.end());

        /// The declaration order decides between two claims of a subcolumn name with the same priority.
        for (const auto & column : moving_columns)
        {
            if (column.default_desc.kind == ColumnDefaultKind::Alias)
                continue;
            removeSubcolumns(column.name);
            addSubcolumns(column.name, column.type);
        }
    };

    if (first)
    {
        reorder_column([&]() { return columns.cbegin(); });
        invalidateGetCache();
    }
    else if (!after_column.empty() && column_name != after_column)
    {
        /// Checked first
        auto range = getNameRange(columns, after_column);
        if (range.first == range.second)
            throw Exception(ErrorCodes::NO_SUCH_COLUMN_IN_TABLE, "Wrong column name. Cannot find column {} to insert after", after_column);

        reorder_column([&]() { return getNameRange(columns, after_column).second; });
        invalidateGetCache();
    }
}

void ColumnsDescription::flattenNested()
{
    for (auto it = columns.begin(); it != columns.end();)
    {
        if (!isNested(it->type))
        {
            ++it;
            continue;
        }

        const auto * type_arr = typeid_cast<const DataTypeArray *>(it->type.get());
        if (!type_arr)
        {
            ++it;
            continue;
        }

        const auto * type_tuple = typeid_cast<const DataTypeTuple *>(type_arr->getNestedType().get());
        if (!type_tuple)
        {
            ++it;
            continue;
        }

        if (!type_tuple->hasExplicitNames())
        {
            ++it;
            continue;
        }

        ColumnDescription column = *it;
        removeSubcolumns(column.name);
        it = columns.get<0>().erase(it);

        const DataTypes & elements = type_tuple->getElements();
        const Strings & names = type_tuple->getElementNames();
        size_t tuple_size = elements.size();

        for (size_t i = 0; i < tuple_size; ++i)
        {
            auto nested_column = column;
            /// TODO: what to do with default expressions?
            nested_column.name = Nested::concatenateName(column.name, names[i]);
            nested_column.type = make_intrusive<DataTypeArray>(elements[i]);
            /// The declared statistics were built from the unflattened `Nested(...)` type, while the
            /// physical subcolumn is an `Array(...)` of one element. Retarget them at the type they
            /// will actually be built for, otherwise `checkColumnTypeMatchesStatistics` reports a
            /// type mismatch as a logical error the first time the statistics are materialized.
            /// Statistics types unsupported for the flattened type are rejected afterwards, by the
            /// storage validation in `MergeTreeStatisticsFactory::validate`.
            if (!nested_column.statistics.empty())
                nested_column.statistics.data_type = nested_column.type;

            auto inserted_it = columns.get<0>().insert(it, std::move(nested_column)).first;
            addSubcolumns(inserted_it->name, inserted_it->type);
        }
    }
    invalidateGetCache();
}


NamesAndTypesList ColumnsDescription::getOrdinary() const
{
    NamesAndTypesList ret;
    for (const auto & col : columns)
        if (col.default_desc.kind == ColumnDefaultKind::Default)
            ret.emplace_back(col.name, col.type);
    return ret;
}

NamesAndTypesList ColumnsDescription::getInsertable() const
{
    NamesAndTypesList ret;
    for (const auto & col : columns)
        if (col.default_desc.kind == ColumnDefaultKind::Default || col.default_desc.kind == ColumnDefaultKind::Ephemeral)
            ret.emplace_back(col.name, col.type);
    return ret;
}

NamesAndTypesList ColumnsDescription::getMaterialized() const
{
    NamesAndTypesList ret;
    for (const auto & col : columns)
        if (col.default_desc.kind == ColumnDefaultKind::Materialized)
            ret.emplace_back(col.name, col.type);
    return ret;
}

NamesAndTypesList ColumnsDescription::getAliases() const
{
    NamesAndTypesList ret;
    for (const auto & col : columns)
        if (col.default_desc.kind == ColumnDefaultKind::Alias)
            ret.emplace_back(col.name, col.type);
    return ret;
}

NamesAndTypesList ColumnsDescription::getEphemeral() const
{
    NamesAndTypesList ret;
        for (const auto & col : columns)
            if (col.default_desc.kind == ColumnDefaultKind::Ephemeral)
                ret.emplace_back(col.name, col.type);
    return ret;
}

ColumnsDescription ColumnsDescription::withEphemeralColumnsAsOrdinary() const
{
    ColumnsDescription res = *this;
    for (const auto & column : getEphemeral())
        res.modify(column.name, [](ColumnDescription & description) { description.default_desc = {}; });
    return res;
}

NamesAndTypesList ColumnsDescription::getAll() const
{
    NamesAndTypesList ret;
    for (const auto & col : columns)
        ret.emplace_back(col.name, col.type);
    return ret;
}

NamesAndTypesList ColumnsDescription::getSubcolumns(const String & name_in_storage) const
{
    auto range = subcolumns.get<1>().equal_range(name_in_storage);
    return NamesAndTypesList(range.first, range.second);
}

NamesAndTypesList ColumnsDescription::getNested(const String & column_name) const
{
    auto range = getNameRange(columns, column_name);
    NamesAndTypesList nested;
    for (auto & it = range.first; it != range.second; ++it)
        nested.emplace_back(it->name, it->type);
    return nested;
}

static GetColumnsOptions::Kind defaultKindToGetKind(ColumnDefaultKind kind)
{
    switch (kind)
    {
        case ColumnDefaultKind::Default:
            return GetColumnsOptions::Ordinary;
        case ColumnDefaultKind::Materialized:
            return GetColumnsOptions::Materialized;
        case ColumnDefaultKind::Alias:
            return GetColumnsOptions::Aliases;
        case ColumnDefaultKind::Ephemeral:
            return GetColumnsOptions::Ephemeral;
    }

    return GetColumnsOptions::None;
}

void ColumnsDescription::addSubcolumnsToList(NamesAndTypesList & source_list, const GetColumnsOptions & options) const
{
    NamesAndTypesList subcolumns_list;
    for (const auto & col : source_list)
    {
        /// Skip subcolumns of EPHEMERAL columns: they have no physical data
        /// and no expression to compute them during SELECT.
        auto it = columns.get<1>().find(col.name);
        if (it != columns.get<1>().end() && it->default_desc.kind == ColumnDefaultKind::Ephemeral)
            continue;

        auto range = subcolumns.get<1>().equal_range(col.name);
        for (auto subcolumn_it = range.first; subcolumn_it != range.second; ++subcolumn_it)
        {
            /// A column may be named like a subcolumn of another column (see the note in
            /// `addSubcolumns`). `tryGetColumn` answers such a name with the column, so the shadowed
            /// subcolumn is unreachable and must not be listed next to the column: a block that holds
            /// both under one name is rejected as soon as their types differ, which made every read of
            /// the table fail after an `ALTER TABLE ... MODIFY COLUMN` of the shadowing column.
            auto shadowing_column = columns.get<1>().find(subcolumn_it->name);
            if (shadowing_column != columns.get<1>().end()
                && (defaultKindToGetKind(shadowing_column->default_desc.kind) & options.kind))
                continue;

            subcolumns_list.push_back(*subcolumn_it);
        }
    }

    source_list.splice(source_list.end(), std::move(subcolumns_list));
}

NamesAndTypesList ColumnsDescription::get(const GetColumnsOptions & options) const
{
    /// `get(const GetColumnsOptions &)` is hot: analyzer + planner together call it 2-3 times per query
    /// with the same options, and rebuilding the list iterates the columns multi-index
    /// and runs `addSubcolumnsToList` (linear hash lookups per row). Memoize on
    /// `ColumnsDescription` so the result is shared across queries on the same metadata
    /// version. The cache is invalidated by every method that touches `columns` or
    /// `subcolumns`.
    auto key = makeGetCacheKey(options);
    {
        std::shared_lock lock(get_cache_mutex);
        for (const auto & entry : get_cache)
        {
            if (entry.first == key)
                return *entry.second;
        }
    }

    NamesAndTypesList res;
    switch (options.kind)
    {
        case GetColumnsOptions::None:
        {
            break;
        }
        case GetColumnsOptions::All:
        {
            res = getAll();
            break;
        }
        case GetColumnsOptions::AllPhysicalAndAliases:
        {
            res = getAllPhysical();
            auto aliases = getAliases();
            res.insert(res.end(), aliases.begin(), aliases.end());
            break;
        }
        case GetColumnsOptions::AllPhysical:
        {
            res = getAllPhysical();
            break;
        }
        case GetColumnsOptions::AllPhysicalAndEphemeral:
        {
            res = getAllPhysical();
            auto ephemeral = getEphemeral();
            res.insert(res.end(), ephemeral.begin(), ephemeral.end());
            break;
        }
        case GetColumnsOptions::OrdinaryAndAliases:
        {
            res = getOrdinary();
            auto aliases = getAliases();
            res.insert(res.end(), aliases.begin(), aliases.end());
            break;
        }
        case GetColumnsOptions::Ordinary:
        {
            res = getOrdinary();
            break;
        }
        case GetColumnsOptions::Materialized:
        {
            res = getMaterialized();
            break;
        }
        case GetColumnsOptions::Aliases:
        {
            res = getAliases();
            break;
        }
        case GetColumnsOptions::Ephemeral:
        {
            res = getEphemeral();
            break;
        }
    }

    if (options.with_subcolumns)
        addSubcolumnsToList(res, options);

    auto cached = std::make_shared<const NamesAndTypesList>(std::move(res));
    {
        std::lock_guard lock(get_cache_mutex);
        /// Re-check under the lock: another thread may have populated the same key.
        for (const auto & entry : get_cache)
        {
            if (entry.first == key)
                return *entry.second;
        }
        get_cache.emplace_back(key, cached);
    }
    return *cached;
}

bool ColumnsDescription::has(const String & column_name) const
{
    return columns.get<1>().find(column_name) != columns.get<1>().end();
}

bool ColumnsDescription::hasNested(const String & column_name) const
{
    auto range = getNameRange(columns, column_name);
    return range.first != range.second && range.first->name.length() > column_name.length();
}

bool ColumnsDescription::hasSubcolumn(GetColumnsOptions::Kind kind, const String & column_name) const
{
    auto jt = subcolumns.get<0>().find(column_name);
    if (jt != subcolumns.get<0>().end() && (defaultKindToGetKind(columns.get<1>().find(jt->getNameInStorage())->default_desc.kind) & kind))
        return true;

    /// Check for dynamic subcolumns
    if (tryGetDynamicSubcolumn(column_name, kind))
        return true;

    return false;
}

const ColumnDescription & ColumnsDescription::get(const String & column_name) const
{
    auto it = columns.get<1>().find(column_name);
    if (it == columns.get<1>().end())
        throw Exception(ErrorCodes::NO_SUCH_COLUMN_IN_TABLE, "There is no column {} in table.", column_name);

    return *it;
}

const ColumnDescription * ColumnsDescription::tryGet(const String & column_name) const
{
    auto it = columns.get<1>().find(column_name);
    return it == columns.get<1>().end() ? nullptr : &(*it);
}

NamesAndTypesList ColumnsDescription::getByNames(const GetColumnsOptions & options, const Names & names) const
{
    NamesAndTypesList res;
    for (const auto & name : names)
        res.push_back(getColumn(options, name));
    return res;
}


NamesAndTypesList ColumnsDescription::getAllPhysical() const
{
    NamesAndTypesList ret;
    for (const auto & col : columns)
        if (col.default_desc.kind != ColumnDefaultKind::Alias && col.default_desc.kind != ColumnDefaultKind::Ephemeral)
            ret.emplace_back(col.name, col.type);
    return ret;
}

Names ColumnsDescription::getNamesOfPhysical() const
{
    Names ret;
    for (const auto & col : columns)
        if (col.default_desc.kind != ColumnDefaultKind::Alias && col.default_desc.kind != ColumnDefaultKind::Ephemeral)
            ret.emplace_back(col.name);
    return ret;
}

Names ColumnsDescription::getColumnNamesForSelectAccessCheck(
    const Names & column_names, const ContextPtr & context, const StorageID & table_id) const
{
    Names result;
    result.reserve(column_names.size());
    NameSet seen;
    std::shared_ptr<const AccessRights> access_rights;
    String database;
    String table;
    auto init_access_rights = [&]
    {
        if (access_rights)
            return;
        access_rights = context->getAccess()->getAccessRightsWithImplicit();
        database = table_id.hasDatabase() ? table_id.getDatabaseName() : context->getCurrentDatabase();
        table = table_id.getTableName();
    };
    for (const auto & name : column_names)
    {
        /// Map `name` to the storage column that identifier resolution actually reads from, so the
        /// access check authorizes that column and nothing else. `tryGetColumnOrSubcolumn` enables
        /// dynamic subcolumns (via `GetColumnsOptions::withSubcolumns`), so besides regular
        /// subcolumns it also resolves `Dynamic` / `JSON` / dynamic `Map` paths (e.g. `json.a.b` or
        /// `d.\`Tuple(a UInt64)\`.a`): they are resolved by the same rules between columns as
        /// `ColumnsDescription::tryGetDynamicSubcolumn` and the analyzer's
        /// `TableExpressionData::tryGetSubcolumnInfo`, and `getNameInStorage` returns their parent
        /// column. A real column (including one whose name legitimately contains a dot) resolves to
        /// itself.
        ///
        /// We must NOT fall back to the longest *existing* dotted prefix here: it is not type-aware
        /// and can disagree with identifier resolution. When a shorter dynamic column and a longer
        /// dotted real column coexist (e.g. `json JSON` and `\`json.a\` Tuple(c UInt64)`), `json.a.b` resolves
        /// through `json`, so authorizing `json.a` instead would let a grant on `json.a` alone read
        /// `json`. Names that resolve to nothing (virtual or unknown columns) are left unchanged,
        /// which fails closed for the access check.
        /// `EPHEMERAL` columns are not readable, so a name of one means the subcolumn of the same name, if any.
        String name_to_check = name;
        if (auto column = tryGetColumnOrSubcolumn(GetColumnsOptions::AllPhysicalAndAliases, name); column && column->isSubcolumn())
        {
            /// A subcolumn inherits the grants of its column, like a column inherits the grants of its table. A grant or
            /// revoke that names the subcolumn itself (e.g. ``GRANT SELECT(`json.a`)`` or ``REVOKE SELECT(`t.a`)``) takes
            /// precedence, so the subcolumn name is checked as is when such an entry changes what the name inherits.
            init_access_rights();
            const bool has_explicit_entry = access_rights->isGranted(AccessType::SELECT, database, table, name)
                != access_rights->isGrantedInherited(AccessType::SELECT, database, table, name);
            if (!has_explicit_entry)
                name_to_check = column->getNameInStorage();
        }

        /// A `REVOKE` on the name of a flattened `Nested` structure applies to its columns that have no grant or revoke of their own.
        if (auto nested_names = getFlattenedNestedNames(name_to_check); !nested_names.empty())
        {
            init_access_rights();
            if (access_rights->isGranted(AccessType::SELECT, database, table, name_to_check)
                && access_rights->isGrantedInherited(AccessType::SELECT, database, table, name_to_check))
            {
                auto denied = std::ranges::find_if(
                    nested_names,
                    [&](const String & nested_name) { return !access_rights->isGranted(AccessType::SELECT, database, table, nested_name); });
                if (denied != nested_names.end())
                    name_to_check = std::move(*denied);
            }
        }

        if (seen.insert(name_to_check).second)
            result.push_back(std::move(name_to_check));
    }

    return result;
}

Names ColumnsDescription::getFlattenedNestedNames(const String & column_name) const
{
    Names result;
    if (auto column = tryGetColumn(GetColumnsOptions(GetColumnsOptions::All), column_name); column && !isArray(column->type))
        return result;
    for (auto [nested_name, _] : Nested::getAllColumnAndSubcolumnPairs(column_name))
        if (String name(nested_name); !tryGetColumn(GetColumnsOptions(GetColumnsOptions::All), name))
            result.push_back(std::move(name));
    return result;
}

Names ColumnsDescription::getSubcolumnsWithExplicitGrant(
    const AccessRights & access_rights,
    const AccessFlags & flags,
    const String & database,
    const String & table,
    const String & column_name) const
{
    Names result;
    for (auto & name : access_rights.getColumnsWithExplicitGrantAndPrefix(flags, database, table, column_name + '.'))
    {
        auto subcolumn = tryGetColumnOrSubcolumn(GetColumnsOptions::All, name);
        if (subcolumn && subcolumn->isSubcolumn() && subcolumn->getNameInStorage() == column_name)
            result.push_back(std::move(name));
    }
    return result;
}

std::optional<NameAndTypePair> ColumnsDescription::tryGetColumn(const GetColumnsOptions & options, const String & column_name) const
{
    auto it = columns.get<1>().find(column_name);
    if (it != columns.get<1>().end() && (defaultKindToGetKind(it->default_desc.kind) & options.kind))
        return NameAndTypePair(it->name, it->type);

    if (options.with_subcolumns)
    {
        auto jt = subcolumns.get<0>().find(column_name);
        if (jt != subcolumns.get<0>().end() && (defaultKindToGetKind(columns.get<1>().find(jt->getNameInStorage())->default_desc.kind) & options.kind))
            return *jt;

        if (options.with_dynamic_subcolumns)
        {
            /// Check for dynamic subcolumns.
            if (auto dynamic_subcolumn = tryGetDynamicSubcolumn(column_name, options))
                return dynamic_subcolumn;
        }
    }

    return {};
}

NameAndTypePair ColumnsDescription::getColumn(const GetColumnsOptions & options, const String & column_name) const
{
    auto column = tryGetColumn(options, column_name);
    if (!column)
        throw Exception(ErrorCodes::NO_SUCH_COLUMN_IN_TABLE,
            "There is no column {} in table.", column_name);

    return *column;
}

std::optional<NameAndTypePair> ColumnsDescription::tryGetColumnOrSubcolumn(GetColumnsOptions::Kind kind, const String & column_name) const
{
    return tryGetColumn(GetColumnsOptions(kind).withSubcolumns(), column_name);
}

ColumnWithTypeAndName ColumnsDescription::getSubcolumnFromBlock(const Block & block, const String & subcolumn_name) const
{
    auto column_in_table = tryGetColumnOrSubcolumn(GetColumnsOptions::AllPhysical, subcolumn_name);
    if (!column_in_table || !column_in_table->isSubcolumn())
        return block.getSubcolumnByName(subcolumn_name);

    const auto & column = block.getByName(column_in_table->getNameInStorage());
    auto subcolumn_type = column.type->tryGetSubcolumnType(column_in_table->getSubcolumnName());
    auto subcolumn = column.type->tryGetSubcolumn(column_in_table->getSubcolumnName(), column.column);
    if (!subcolumn_type || !subcolumn)
        throw Exception(ErrorCodes::NOT_FOUND_COLUMN_IN_BLOCK,
            "Not found subcolumn {} of column {} in block. There are only columns: {}",
            column_in_table->getSubcolumnName(), column_in_table->getNameInStorage(), block.dumpNames());

    return ColumnWithTypeAndName(subcolumn, subcolumn_type, subcolumn_name);
}

std::optional<const ColumnDescription> ColumnsDescription::tryGetColumnDescription(const GetColumnsOptions & options, const String & column_name) const
{
    auto it = columns.get<1>().find(column_name);
    if (it != columns.get<1>().end() && (defaultKindToGetKind(it->default_desc.kind) & options.kind))
        return *it;

    if (options.with_subcolumns)
    {
        auto jt = subcolumns.get<0>().find(column_name);
        if (jt != subcolumns.get<0>().end() && (defaultKindToGetKind(columns.get<1>().find(jt->getNameInStorage())->default_desc.kind) & options.kind))
            return ColumnDescription{jt->name, jt->type};
    }

    return {};
}

std::optional<NameAndTypePair> ColumnsDescription::tryGetSubcolumn(const String & subcolumn_name) const
{
    auto column = tryGetColumn(GetColumnsOptions(GetColumnsOptions::All).withRegularSubcolumns(), subcolumn_name);
    if (column && column->isSubcolumn())
        return column;
    return {};
}

std::optional<const ColumnDescription> ColumnsDescription::tryGetColumnOrSubcolumnDescription(GetColumnsOptions::Kind kind, const String & column_name) const
{
    return tryGetColumnDescription(GetColumnsOptions(kind).withSubcolumns(), column_name);
}

NameAndTypePair ColumnsDescription::getColumnOrSubcolumn(GetColumnsOptions::Kind kind, const String & column_name) const
{
    auto column = tryGetColumnOrSubcolumn(kind, column_name);
    if (!column)
        throw Exception(ErrorCodes::NO_SUCH_COLUMN_IN_TABLE,
            "There is no column or subcolumn {} in table.", column_name);

    return *column;
}

std::optional<NameAndTypePair> ColumnsDescription::tryGetPhysical(const String & column_name) const
{
    return tryGetColumn(GetColumnsOptions::AllPhysical, column_name);
}

NameAndTypePair ColumnsDescription::getPhysical(const String & column_name) const
{
    auto column = tryGetPhysical(column_name);
    if (!column)
        throw Exception(ErrorCodes::NO_SUCH_COLUMN_IN_TABLE,
            "There is no physical column {} in table.", column_name);

    return *column;
}

bool ColumnsDescription::hasPhysical(const String & column_name) const
{
    auto it = columns.get<1>().find(column_name);
    return it != columns.get<1>().end() &&
        it->default_desc.kind != ColumnDefaultKind::Alias && it->default_desc.kind != ColumnDefaultKind::Ephemeral;
}

bool ColumnsDescription::hasNotAlias(const String & column_name) const
{
    auto it = columns.get<1>().find(column_name);
    return it != columns.get<1>().end() && it->default_desc.kind != ColumnDefaultKind::Alias;
}

bool ColumnsDescription::hasAlias(const String & column_name) const
{
    auto it = columns.get<1>().find(column_name);
    return it != columns.get<1>().end() && it->default_desc.kind == ColumnDefaultKind::Alias;
}

bool ColumnsDescription::hasColumnOrSubcolumn(GetColumnsOptions::Kind kind, const String & column_name) const
{
    auto it = columns.get<1>().find(column_name);
    if ((it != columns.get<1>().end() && (defaultKindToGetKind(it->default_desc.kind) & kind)) || hasSubcolumn(kind, column_name))
        return true;

    return false;
}

bool ColumnsDescription::hasColumnOrNested(GetColumnsOptions::Kind kind, const String & column_name) const
{
    auto range = getNameRange(columns, column_name);
    return range.first != range.second &&
        defaultKindToGetKind(range.first->default_desc.kind) & kind;
}

bool ColumnsDescription::hasDefaults() const
{
    for (const auto & column : columns)
        if (column.default_desc.expression)
            return true;
    return false;
}

bool ColumnsDescription::hasOnlyOrdinary() const
{
    for (const auto & column : columns)
        if (column.default_desc.kind != ColumnDefaultKind::Default)
            return false;
    return true;
}

ColumnDefaults ColumnsDescription::getDefaults() const
{
    ColumnDefaults ret;
    for (const auto & column : columns)
        if (column.default_desc.expression)
            ret.emplace(column.name, column.default_desc);

    return ret;
}

bool ColumnsDescription::hasDefault(const String & column_name) const
{
    auto it = columns.get<1>().find(column_name);
    return it != columns.get<1>().end() && it->default_desc.expression;
}

std::optional<ColumnDefault> ColumnsDescription::getDefault(const String & column_name) const
{
    auto it = columns.get<1>().find(column_name);
    if (it != columns.get<1>().end() && it->default_desc.expression)
        return it->default_desc;

    return {};
}


bool ColumnsDescription::hasCompressionCodec(const String & column_name) const
{
    const auto it = columns.get<1>().find(column_name);

    return it != columns.get<1>().end() && (it->codec != nullptr || !it->subcolumn_codecs.empty());
}

bool ColumnsDescription::hasExplicitDefaultCompressionCodec(const String & column_name) const
{
    const auto it = columns.get<1>().find(column_name);
    if (it == columns.get<1>().end() || it->codec == nullptr)
        return false;

    /// The stored codec descriptor is a `CODEC(...)` function whose arguments are the pipeline
    /// stages; a `Default` stage is kept as a bare `Default` identifier (see
    /// `CompressionCodecFactory::validateCodecAndGetPreprocessedAST`) and means "the part's default
    /// codec". It can be the only stage (`CODEC(Default)`) or the generic-compression stage of a
    /// longer pipeline (`CODEC(Delta, Default)`, `CODEC(NONE, Default)`), so look for it among all
    /// stages rather than requiring the degenerate single-stage form.
    const auto * codec_func = it->codec->as<ASTFunction>();
    if (!codec_func || !codec_func->arguments)
        return false;

    for (const auto & stage : codec_func->arguments->children)
    {
        const auto * identifier = stage->as<ASTIdentifier>();
        if (identifier && equalsCaseInsensitive(identifier->name(), DEFAULT_CODEC_NAME))
            return true;
    }

    return false;
}

ColumnsDescription::ColumnTTLs ColumnsDescription::getColumnTTLs() const
{
    ColumnTTLs ret;
    for (const auto & column : columns)
        if (column.ttl)
            ret.emplace(column.name, column.ttl);
    return ret;
}

ColumnsDescription ColumnsDescription::cloneNamesTypesAndDefaults() const
{
    ColumnsDescription res;
    for (const auto & column : columns)
    {
        ColumnDescription copy(column.name, DataTypeFactory::instance().get(column.type->getName()));
        copy.default_desc = column.default_desc;
        res.add(std::move(copy));
    }
    return res;
}

void ColumnsDescription::clearColumnTTLs()
{
    /// Deliberately not through `ColumnsDescription::modify`: that also rebuilds the column's
    /// subcolumns, which `add` does not register for an ALIAS column.
    for (auto it = columns.begin(); it != columns.end(); ++it)
        if (it->ttl)
            columns.modify(it, [](ColumnDescription & column) { column.ttl.reset(); });
    invalidateGetCache();
}

void ColumnsDescription::clearSubcolumnCodecs()
{
    for (auto it = columns.begin(); it != columns.end(); ++it)
    {
        if (!it->subcolumn_codecs.empty())
            columns.modify(it, [](ColumnDescription & column) { column.subcolumn_codecs.clear(); });
    }
    invalidateGetCache();
}

void ColumnsDescription::resetColumnTTLs()
{
    std::vector<ColumnDescription> old_columns;
    old_columns.reserve(columns.size());
    for (const auto & col : columns)
        old_columns.emplace_back(col);

    columns.clear();

    for (auto & col : old_columns)
    {
        col.ttl.reset();
        add(col);
    }
}


String ColumnsDescription::toString(bool include_comments, bool include_codecs) const
{
    WriteBufferFromOwnString buf;
    IAST::FormatState ast_format_state;

    writeCString("columns format version: 1\n", buf);
    DB::writeText(columns.size(), buf);
    writeCString(" columns:\n", buf);

    for (const ColumnDescription & column : columns)
        column.writeText(buf, ast_format_state, include_comments, include_codecs);

    if (!include_codecs)
        return buf.str();

    /// Subcolumn codecs are written after the columns, in the form of `CREATE TABLE`.
    for (const ColumnDescription & column : columns)
    {
        for (const auto & [subcolumn_name, codec] : column.subcolumn_codecs)
        {
            ASTCodecDeclaration declaration(column.name + "." + subcolumn_name, codec);
            writeCString("CODEC ", buf);
            writeEscapedString(formatASTStateAware(declaration, ast_format_state), buf);
            writeChar('\n', buf);
        }
    }

    return buf.str();
}

ColumnsDescription ColumnsDescription::parse(const String & str)
{
    ReadBufferFromString buf{str};

    assertString("columns format version: 1\n", buf);
    size_t count{};
    readText(count, buf);
    assertString(" columns:\n", buf);

    ColumnsDescription result;
    for (size_t i = 0; i < count; ++i)
    {
        ColumnDescription column;
        column.readText(buf);
        buf.ignore(1); /// ignore new line
        result.add(column);
    }

    while (!buf.eof())
    {
        String line;
        readEscapedStringUntilEOL(line, buf);
        buf.ignore(1); /// ignore new line

        ParserCodecDeclaration parser;
        ASTPtr ast = parseQuery(
            parser, line, "codec declaration parser", /* max_query_size = */ 0,
            DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);
        const auto & declaration = ast->as<ASTCodecDeclaration &>();

        auto subcolumn = result.tryGetSubcolumn(declaration.name);
        if (!subcolumn)
            throw Exception(ErrorCodes::CANNOT_PARSE_TEXT,
                "Cannot parse codec declaration: {} is not a subcolumn", backQuote(declaration.name));

        auto codec = CompressionCodecFactory::instance().validateCodecAndGetPreprocessedAST(
            declaration.getCodec(), subcolumn->type, CodecValidationSettings::trusted());
        result.modify(subcolumn->getNameInStorage(), [&](ColumnDescription & column)
        {
            column.subcolumn_codecs.set(subcolumn->getSubcolumnName(), codec);
        });
    }

    return result;
}

/// Whether the claim of `column_name` takes the subcolumn name from `owner_name`, which claimed it before.
static bool takesSubcolumnFrom(
    const ColumnsDescription::ColumnsContainer & columns, const String & column_name, const String & owner_name, const String & subcolumn_name)
{
    auto column_it = columns.get<1>().find(column_name);
    auto owner_it = columns.get<1>().find(owner_name);
    if (column_it == columns.get<1>().end() || owner_it == columns.get<1>().end())
        return false;

    const bool is_stored = column_it->default_desc.kind != ColumnDefaultKind::Ephemeral;
    if (is_stored != (owner_it->default_desc.kind != ColumnDefaultKind::Ephemeral))
        return is_stored;

    NamesAndTypes claimants;
    for (const auto & column : columns)
    {
        if (column.name == column_name || column.name == owner_name)
            claimants.emplace_back(column.name, column.type);
    }

    auto position = SubcolumnResolution::findColumnOfSubcolumn(subcolumn_name, claimants, /*allow_dynamic_subcolumns=*/ false);
    return position && claimants[*position].name == column_name;
}

void ColumnsDescription::addSubcolumns(const String & name_in_storage, const DataTypePtr & type_in_storage)
{
    IDataType::forEachSubcolumn([&](const auto &, const auto & subname, const auto & subdata)
    {
        auto subcolumn = NameAndTypePair(name_in_storage, subname, type_in_storage, subdata.type);
        /// Note, it is allowed to have columns with the same name as subcolumns, example:
        ///
        ///     `attribute.names` Array(LowCardinality(String)) ALIAS mapKeys(attribute),
        ///     `attribute.values` Array(String) ALIAS mapValues(attribute),
        ///     `attribute` Map(LowCardinality(String), String)
        ///
        /// Here, `attribute.values` is the column, **but**, `attribute` will have a `values` subcolumn.
        ///
        /// Of several columns that claim one name (`a.b.c` of `a` and `a.b`), the index keeps the claim of its owner.
        auto [it, inserted] = subcolumns.get<0>().insert(subcolumn);
        if (!inserted && it->getNameInStorage() != name_in_storage
            && takesSubcolumnFrom(columns, name_in_storage, it->getNameInStorage(), subcolumn.name))
            subcolumns.get<0>().replace(it, std::move(subcolumn));
    }, ISerialization::SubstreamData(type_in_storage->getDefaultSerialization()).withType(type_in_storage));
    invalidateGetCache();
}

void ColumnsDescription::removeSubcolumns(const String & name_in_storage)
{
    auto range = subcolumns.get<1>().equal_range(name_in_storage);
    if (range.first == range.second)
        return;

    Names removed_names;
    for (auto it = range.first; it != range.second; ++it)
        removed_names.push_back(it->name);
    subcolumns.get<1>().erase(range.first, range.second);
    invalidateGetCache();

    /// The names may be claimed by other columns as well.
    NameSet claimants;
    for (const auto & removed_name : removed_names)
    {
        for (auto [column_name, _] : Nested::getAllColumnAndSubcolumnPairs(removed_name))
        {
            if (column_name == name_in_storage || !claimants.emplace(column_name).second)
                continue;

            const auto * column = tryGet(String(column_name));
            if (column && column->default_desc.kind != ColumnDefaultKind::Alias)
                addSubcolumns(column->name, column->type);
        }
    }
}

VectorWithMemoryTracking<String> ColumnsDescription::getAllRegisteredNames() const
{
    VectorWithMemoryTracking<String> names;
    names.reserve(columns.size());
    for (const auto & column : columns)
    {
        if (!column.name.contains('.'))
            names.push_back(column.name);
    }
    return names;
}

std::optional<NameAndTypePair> ColumnsDescription::tryGetDynamicSubcolumn(const String & column_name, const GetColumnsOptions & options) const
{
    auto pairs = Nested::getAllColumnAndSubcolumnPairs(column_name);
    auto find_column = [&](std::string_view name) -> const ColumnDescription *
    {
        auto it = columns.get<1>().find(String(name));
        if (it != columns.get<1>().end() && it->type->hasDynamicSubcolumns() && (defaultKindToGetKind(it->default_desc.kind) & options.kind))
            return &*it;
        return nullptr;
    };
    auto is_stored = [](const ColumnDescription & column)
    {
        return (defaultKindToGetKind(column.default_desc.kind) & GetColumnsOptions::AllPhysical) != 0;
    };
    auto is_ephemeral = [](const ColumnDescription & column) { return column.default_desc.kind == ColumnDefaultKind::Ephemeral; };

    auto find_among = [&](const auto & is_claimant) -> std::optional<NameAndTypePair>
    {
        std::vector<const ColumnDescription *> found;
        for (auto [prefix, _] : pairs)
        {
            if (const auto * column = find_column(prefix); column && is_claimant(*column))
                found.push_back(column);
        }

        NamesAndTypes claimants;
        if (found.size() == 1)
            claimants.emplace_back(found.front()->name, found.front()->type);
        else if (found.size() > 1)
        {
            for (const auto & column : columns)
            {
                if (std::ranges::contains(found, &column))
                    claimants.emplace_back(column.name, column.type);
            }
        }

        if (auto position = SubcolumnResolution::findColumnOfSubcolumn(column_name, claimants))
        {
            const auto & column = claimants[*position];
            auto dynamic_subcolumn_name = std::string_view(column_name).substr(column.name.size() + 1);
            if (auto dynamic_subcolumn_type = column.type->tryGetSubcolumnType(dynamic_subcolumn_name))
                return NameAndTypePair(column.name, String(dynamic_subcolumn_name), column.type, dynamic_subcolumn_type);
        }
        return std::nullopt;
    };

    /// Stored claimants decide first, then EPHEMERAL ones; ALIAS columns get only a name none of them resolves.
    if (auto subcolumn = find_among(is_stored))
        return subcolumn;
    if (auto subcolumn = find_among(is_ephemeral))
        return subcolumn;

    for (auto [ordinary_column_name, dynamic_subcolumn_name] : pairs)
    {
        const auto * column = find_column(ordinary_column_name);
        if (column && !is_stored(*column))
        {
            if (auto dynamic_subcolumn_type = column->type->tryGetSubcolumnType(dynamic_subcolumn_name))
                return NameAndTypePair(String(ordinary_column_name), String(dynamic_subcolumn_name), column->type, dynamic_subcolumn_type);
        }
    }

    return std::nullopt;
}


void getDefaultExpressionInfoInto(const ASTColumnDeclaration & col_decl, const DataTypePtr & data_type, DefaultExpressionsInfo & info)
{
    auto col_default_expression = col_decl.getDefaultExpression();
    if (!col_default_expression)
        return;

    /// Track DEFAULT/MATERIALIZED columns (value computed and stored); ALIAS/EPHEMERAL are excluded.
    if (col_decl.default_specifier == ColumnDefaultSpecifier::Default
        || col_decl.default_specifier == ColumnDefaultSpecifier::Materialized)
        info.insert_time_default_columns.insert(col_decl.name);

    /** For columns with explicitly-specified type create two expressions:
    * 1. conversion of the default expression to the explicitly-specified type, aliased as the column name
    * 2. the default expression itself, aliased as the column name with a _tmp suffix, so that the block
    *    also carries the type the expression has before the conversion
    *
    * Expression (1) holds its own copy of the default expression rather than referring to the alias of
    * expression (2). Referring to it made every error inside the default expression surface as a failure
    * to resolve that alias: `DEFAULT nosuch` reported `Unknown expression or function identifier
    * 'b_tmp_alter15627740530694008313'` - a name the user has never seen - and even offered it as the
    * hint for itself. The two expressions are analysed, and at most executed on empty columns, so the copy costs
    * nothing.
    */
    if (col_decl.getType())
    {
        const auto & final_column_name = col_decl.name;
        const auto tmp_column_name = final_column_name + "_tmp_alter" + toString(randomSeed());
        const auto * data_type_ptr = data_type.get();

        info.expr_list->children.emplace_back(setAlias(
            addTypeConversionToAST(col_default_expression->clone(), data_type_ptr->getName()), final_column_name));

        info.expr_list->children.emplace_back(setAlias(col_default_expression->clone(), tmp_column_name));
    }
    else
    {
        info.has_columns_with_default_without_type = true;
        info.expr_list->children.emplace_back(setAlias(col_default_expression->clone(), col_decl.name));
    }
}

namespace
{

/// Recursively check if an AST tree contains any subquery nodes at any depth.
/// Used during DDL validation to reject subqueries nested inside function arguments
/// in DEFAULT/ALIAS/MATERIALIZED expressions (e.g. `ALIAS toString((SELECT ...))`)
/// that the previous shallow check on direct children would miss.
bool hasSubqueryInTree(const ASTPtr & ast)
{
    checkStackSize();

    if (!ast)
        return false;
    if (ast->as<ASTSelectQuery>() || ast->as<ASTSelectWithUnionQuery>() || ast->as<ASTSubquery>())
        return true;
    for (const auto & child : ast->children)
        if (hasSubqueryInTree(child))
            return true;
    return false;
}

void assertNoMatcherNodes(const QueryTreeNodePtr & node, const String & context_description)
{
    checkStackSize();

    if (node->getNodeType() == QueryTreeNodeType::MATCHER)
    {
        throw Exception(
            ErrorCodes::UNKNOWN_IDENTIFIER,
            "Matcher (e.g. asterisk '*' or COLUMNS expression) is not allowed {}. "
            "Use explicit column names instead",
            context_description);
    }

    for (const auto & child : node->getChildren())
    {
        if (child)
            assertNoMatcherNodes(child, context_description);
    }
}

void collectAliasDependenciesFromAST(
    const ASTPtr & node,
    const NameSet & candidate_names,
    NameSet & dependencies)
{
    if (!node)
        return;

    if (const auto * identifier = node->as<ASTIdentifier>())
    {
        const auto & column_name = identifier->name();
        if (candidate_names.contains(column_name))
            dependencies.insert(column_name);
        return;
    }

    for (const auto & child : node->children)
        if (child)
            collectAliasDependenciesFromAST(child, candidate_names, dependencies);
}

[[noreturn]] void throwDefaultCycleException(const Strings & cycle_path)
{
    Strings formatted_cycle = cycle_path;
    formatted_cycle.emplace_back(cycle_path.front());

    std::string message;
    message.reserve(32 * formatted_cycle.size());
    for (size_t i = 0; i < formatted_cycle.size(); ++i)
    {
        if (i)
            message += " -> ";
        message += formatted_cycle[i];
    }

    throw Exception(ErrorCodes::CYCLIC_ALIASES, "Cyclic alias detected in column DEFAULT expressions: {}", message);
}

/**
 * Build a dependency graph between all aliases present in the DEFAULT expression list.
 * The additional alias map is required because typed defaults are rewritten into temporary
 * aliases (e.g. `a_tmp_alter...`) before the analyzer runs, so we must consider every alias,
 * not only user-visible column names, to detect cycles that pass through those synthetic nodes.
 */
void detectRecursiveDefaultCycles(
    const ASTPtr & expression_list,
    const NameSet & default_column_names)
{
    if (!expression_list || default_column_names.empty())
        return;

    const auto * list_node = expression_list->as<ASTExpressionList>();
    if (!list_node)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Default expression list node is expected to be a list node");

    NameSet alias_names;
    std::unordered_map<String, ASTPtr> alias_to_expression;
    alias_names.reserve(list_node->children.size());
    alias_to_expression.reserve(list_node->children.size());
    for (const auto & child : list_node->children)
    {
        if (!child)
            continue;

        String alias = child->tryGetAlias();
        if (alias.empty())
            alias = child->getColumnName();

        if (alias.empty())
            continue;

        alias_names.insert(alias);
        alias_to_expression.emplace(alias, child);
    }

    enum class Color
    {
        White,
        Gray,
        Black,
    };

    std::unordered_map<String, Color> colors;
    colors.reserve(alias_to_expression.size());

    Strings dfs_stack;
    dfs_stack.reserve(alias_to_expression.size());

    std::function<void(const String &)> dfs = [&](const String & vertex)
    {
        checkStackSize();

        auto & color = colors[vertex];
        if (color == Color::Black)
            return;
        if (color == Color::Gray)
        {
            auto it = std::find(dfs_stack.begin(), dfs_stack.end(), vertex);
            Strings cycle;
            if (it != dfs_stack.end())
                cycle.assign(it, dfs_stack.end());
            else
                cycle.emplace_back(vertex);
            throwDefaultCycleException(cycle);
        }

        color = Color::Gray;
        dfs_stack.push_back(vertex);

        NameSet dependencies;
        if (auto it = alias_to_expression.find(vertex); it != alias_to_expression.end())
        {
            collectAliasDependenciesFromAST(it->second, alias_names, dependencies);
            for (const auto & dependency : dependencies)
                dfs(dependency);
        }

        dfs_stack.pop_back();
        color = Color::Black;
    };

    for (const auto & column_name : default_column_names)
    {
        if (!alias_names.contains(column_name))
            continue;

        if (colors[column_name] != Color::Black)
            dfs(column_name);
    }
}

/// Reject a DEFAULT/MATERIALIZED column whose resolved expression reads a virtual column of the dummy
/// table (directly or transitively). Only columns in insert_time_default_columns are checked; ALIAS
/// and EPHEMERAL may reference virtuals. A declared column that shadows a virtual name is not flagged.
void assertInsertTimeDefaultsDoNotReferenceVirtuals(
    const QueryTreeNodePtr & projection_list,
    const NamesAndTypes & projection_columns,
    const QueryTreeNodePtr & fake_table_expression,
    const VirtualColumnsDescription & virtual_columns,
    const NameSet & declared_columns,
    const NameSet & insert_time_default_columns)
{
    if (insert_time_default_columns.empty() || virtual_columns.empty())
        return;

    const auto & children = projection_list->as<ListNode &>().getNodes();
    for (size_t i = 0; i < children.size() && i < projection_columns.size(); ++i)
    {
        if (!insert_time_default_columns.contains(projection_columns[i].name))
            continue;

        std::vector<const IQueryTreeNode *> stack{children[i].get()};
        std::unordered_set<const IQueryTreeNode *> visited;
        while (!stack.empty())
        {
            const auto * node = stack.back();
            stack.pop_back();
            if (!node || !visited.insert(node).second)
                continue;

            if (const auto * column_node = node->as<ColumnNode>())
            {
                /// A virtual-column reference: resolved against the dummy table, a virtual name, and not
                /// shadowed by a declared column (a real column of that name is allowed).
                const auto & column_name = column_node->getColumnName();
                if (column_node->getColumnSourceOrNull() == fake_table_expression
                    && virtual_columns.has(column_name)
                    && !declared_columns.contains(column_name))
                {
                    throw Exception(
                        ErrorCodes::UNKNOWN_IDENTIFIER,
                        "Missing columns: '{}' while processing '{}': a DEFAULT or MATERIALIZED expression "
                        "cannot reference the virtual column '{}'",
                        column_name,
                        projection_columns[i].name,
                        column_name);
                }
            }

            for (const auto & child : node->getChildren())
                stack.push_back(child.get());
        }
    }
}

bool isLambda(const ActionsDAG::Node & node) { return typeid_cast<const DataTypeFunction *>(node.result_type.get()) != nullptr; }

void assertNotAlwaysFailingOutputs(ActionsDAG::IntermediateExecutionResult & node_to_column, const ActionsDAG::NodeRawConstPtrs & outputs);

/// Throws if a lambda body fails on empty columns. An unexpected shape skips the check, which only lets the default through.
void assertNotAlwaysFailingLambdaBody(const IColumn & lambda_value, const String & lambda_name)
{
    checkStackSize();
    const IColumn * data = &lambda_value;
    if (const auto * column_const = checkAndGetColumn<ColumnConst>(data))
        data = &column_const->getDataColumn();

    const auto * column_function = checkAndGetColumn<ColumnFunction>(data);
    chassert(column_function, "the value of a lambda is a `ColumnFunction`");
    if (!column_function)
        return;

    const auto * function_expression = typeid_cast<const FunctionExpression *>(column_function->getFunction().get());
    chassert(function_expression, "the function of a lambda value is a `FunctionExpression`");
    if (!function_expression)
        return;

    const auto & lambda_body = function_expression->getActionsDAGForSemanticAnalysis();
    const auto & lambda_outputs = lambda_body.getOutputs();
    const auto & lambda_capture = function_expression->getCapture();
    const auto & captured_columns = column_function->getCapturedColumns();
    ActionsDAG::IntermediateExecutionResult body_columns;
    for (const auto * input : lambda_body.getInputs())
    {
        auto it = std::ranges::find(lambda_capture.captured_names, input->result_name);
        if (it != lambda_capture.captured_names.end())
        {
            const auto i = std::ranges::distance(lambda_capture.captured_names.begin(), it);
            body_columns[input] = {captured_columns[i].column->cloneResized(0), input->result_type, input->result_name};
            if (isLambda(*input))
                assertNotAlwaysFailingLambdaBody(*captured_columns[i].column, input->result_name);
        }
        else
        {
            chassert(
                lambda_capture.lambda_arguments.contains(input->result_name),
                "an input of a lambda body is a captured column or a lambda argument");
            if (isLambda(*input))
            {
                chassert(false, "a lambda argument is never a function");
                return;
            }

            body_columns[input] = {input->result_type->createColumn(), input->result_type, input->result_name};
        }
    }

    try
    {
        assertNotAlwaysFailingOutputs(body_columns, lambda_outputs);
    }
    catch (Exception & e)
    {
        e.addMessage("in the lambda function {}, which fails whenever it runs", backQuote(lambda_name));
        throw;
    }
}

/// The closure of a lambda node, built from its captured columns without running the body.
/// Null for an alias or when a captured value is unknown, such as a constant folded from `dictGet`: the body is then not checked.
ColumnPtr getLambdaValue(ActionsDAG::IntermediateExecutionResult & node_to_column, const ActionsDAG::Node * node)
{
    if (node->type == ActionsDAG::ActionType::COLUMN)
        return node->column;

    if (node->type == ActionsDAG::ActionType::FUNCTION)
    {
        auto evaluation_result = ActionsDAG::evaluatePartialResult(node_to_column, {node}, /*input_rows_count=*/0);
        return std::move(evaluation_result[0].column);
    }

    if (node->type == ActionsDAG::ActionType::ALIAS)
        return nullptr;

    chassert(false, "Lambda nodes can only be of type `COLUMN`, `FUNCTION`, or `ALIAS`");
    return nullptr;
}

/// Throws if an expression under `outputs` fails on empty columns. A function is unsafe if it is not deterministic, not
/// suitable for constant folding, or calls an unsafe lambda; it is not run and gets a placeholder.
void assertNotAlwaysFailingOutputs(ActionsDAG::IntermediateExecutionResult & node_to_column, const ActionsDAG::NodeRawConstPtrs & outputs)
{
    auto is_safe_function
        = [](const IFunctionBase & function) { return function.isSuitableForConstantFolding() && function.isDeterministic(); };
    /// An unsafe lambda makes its caller unsafe: with constant arguments, the caller runs it even without rows.
    auto is_unsafe = [&](const ActionsDAG::Node & node)
    {
        if (node.type != ActionsDAG::ActionType::FUNCTION || isLambda(node))
            return false;
        return !is_safe_function(*node.function_base)
            || std::ranges::any_of(
                node.children,
                [&](const ActionsDAG::Node * child) { return isLambda(*child) && !allNodeFunctions(*child, is_safe_function); });
    };

    auto is_cast_to_constant_type = [](const ActionsDAG::Node & node)
    {
        if (node.type != ActionsDAG::ActionType::FUNCTION || !node.function_base || node.children.size() != 2)
            return false;

        const auto function_name = node.function_base->getName();
        return (function_name == "CAST" || function_name == "_CAST") && node.children[1]->column;
    };

    /// The visit seeds unknown values and placeholders and checks casts and lambda bodies; the call after it evaluates the rest.
    visitNodesPostOrder(
        outputs,
        [&](const ActionsDAG::Node * node)
        {
            /// A constant folded from a non-deterministic function, such as `dictGet`, can differ at INSERT: its value is unknown.
            if (node->type == ActionsDAG::ActionType::COLUMN && !node->is_deterministic_constant)
            {
                node_to_column[node] = {nullptr, node->result_type, node->result_name};
                return;
            }

            /// A cast fails or passes by its types alone, so run it on an empty column when its value is unknown; the cast stays unknown.
            if (is_cast_to_constant_type(*node))
            {
                const auto * value = node->children[0];
                const auto * type = node->children[1];

                const auto value_result = ActionsDAG::evaluatePartialResult(node_to_column, {value}, /*input_rows_count=*/0);

                if (!value_result[0].column)
                {
                    ColumnsWithTypeAndName arguments{
                        {value->result_type->createColumn(), value->result_type, value->result_name},
                        {type->column, type->result_type, type->result_name}};

                    std::ignore = node->function->execute(arguments, node->result_type, /*input_rows_count=*/0, /*dry_run=*/true);
                }
                return;
            }

            if (isLambda(*node))
            {
                const auto lambda_column = getLambdaValue(node_to_column, node);
                if (lambda_column != nullptr)
                    assertNotAlwaysFailingLambdaBody(*lambda_column, node->result_name);
            }

            if (!is_unsafe(*node))
                return;

            /// Evaluate the arguments but not the lambdas: only the function, which does not run here, calls them.
            ActionsDAG::NodeRawConstPtrs arguments;
            for (const auto * child : node->children)
                if (!isLambda(*child))
                    arguments.push_back(child);
            std::ignore = ActionsDAG::evaluatePartialResult(node_to_column, arguments, /*input_rows_count=*/0);

            /// Unknown if the analysis folded it, as its value can change before INSERT; else an empty column.
            ColumnPtr placeholder = node->column ? nullptr : node->result_type->createColumn();
            node_to_column[node] = {placeholder, node->result_type, node->result_name};
        },
        [&](const ActionsDAG::Node * node) { return node_to_column.contains(node); });

    std::ignore = ActionsDAG::evaluatePartialResult(node_to_column, outputs, /*input_rows_count=*/0);
}

/// Analysis only derives types, so a default that always fails, such as an impossible cast, passes it; running it on
/// empty columns finds that.
void assertNoDefaultAlwaysFails(
    const ActionsDAG & actions,
    const NamesAndTypes & projection_columns,
    const NameSet & table_column_names,
    const NamesAndTypesList & all_columns)
{
    const auto & outputs = actions.getOutputs();

    ActionsDAG::IntermediateExecutionResult node_to_column;
    for (const auto & node : actions.getNodes())
        if (node.type == ActionsDAG::ActionType::INPUT)
            node_to_column[&node] = {node.result_type->createColumn(), node.result_type, node.result_name};

    /// Children first, so a failure names the innermost default; keyed by the node under the aliases, which other defaults reach.
    UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, VectorWithMemoryTracking<size_t>> outputs_of_node;
    for (size_t i = 0; i != outputs.size(); ++i)
        outputs_of_node[skipAliases(outputs[i])].push_back(i);

    visitNodesPostOrder(
        outputs,
        [&](const ActionsDAG::Node * computing_node)
        {
            auto it = outputs_of_node.find(computing_node);
            if (it == outputs_of_node.end())
                return;

            for (const size_t i : it->second)
            {
                try
                {
                    assertNotAlwaysFailingOutputs(node_to_column, {outputs[i]});
                }
                catch (Exception & e)
                {
                    /// `<column>_tmp_alter<random>` is the output before the conversion to the type: report it for its column.
                    String column_name = projection_columns[i].name;
                    if (!table_column_names.contains(column_name))
                        column_name = column_name.substr(0, column_name.rfind("_tmp_alter"));
                    /// Null for a flattened `Nested` column: its default is checked under the name of the whole column.
                    const auto column = all_columns.tryGetByName(column_name);
                    e.addMessage(
                        "in the default expression of column {}{} (it fails whatever the values are; set "
                        "`allow_default_expressions_that_always_fail = 1` to allow it)",
                        backQuote(column_name),
                        column ? " of type " + backQuote(column->type->getName()) : "");
                    throw;
                }
            }
        });
}

std::optional<Block> validateDefaultsWithAnalyzer(
    ASTPtr default_expr_list,
    const NamesAndTypesList & all_columns,
    ContextPtr context,
    bool get_sample_block,
    const NameSet & insert_time_default_columns,
    bool reject_always_failing_defaults)
{
    chassert(get_sample_block || !reject_always_failing_defaults);
    if (!default_expr_list || default_expr_list->children.empty())
    {
        if (!get_sample_block)
            return {};
        return Block{};
    }

    auto execution_context = Context::createCopy(context);
    /// Column defaults are stored SQL: read table names in them as written.
    execution_context->setAllowCompoundTableIdentifierQualification(false);
    if (execution_context->getSettingsRef()[Setting::enable_case_insensitive_syntax])
        execution_context->setSetting("enable_case_insensitive_syntax", false);

    NameSet table_column_names;
    table_column_names.reserve(all_columns.size());
    for (const auto & column : all_columns)
        table_column_names.insert(column.name);

    NameSet default_column_names;
    default_column_names.reserve(default_expr_list->children.size());
    for (const auto & child : default_expr_list->children)
    {
        if (!child)
            continue;
        String alias = child->tryGetAlias();
        if (alias.empty())
            alias = child->getColumnName();
        if (!alias.empty() && table_column_names.contains(alias))
            default_column_names.insert(alias);
    }

    detectRecursiveDefaultCycles(default_expr_list, default_column_names);

    ColumnsDescription fake_column_descriptions(all_columns);
    auto storage = std::make_shared<StorageDummy>(StorageID{"dummy", "dummy"}, fake_column_descriptions);
    auto fake_table_expression = std::make_shared<TableNode>(storage, execution_context);

    GlobalPlannerContextPtr global_planner_context = std::make_shared<GlobalPlannerContext>(nullptr, nullptr, nullptr, FiltersForTableExpressionMap{});
    auto planner_context = std::make_shared<PlannerContext>(execution_context, global_planner_context, SelectQueryOptions{});

    QueryAnalyzer analyzer(/* only_analyze */ true);

    auto query_node = std::make_shared<QueryNode>(execution_context);
    auto expression_list = buildQueryTree(default_expr_list, execution_context);

    /// Fail fast before analyzer expands matchers into concrete columns.
    assertNoMatcherNodes(expression_list, "in column DEFAULT expression");

    query_node->getProjectionNode() = expression_list;
    query_node->getJoinTreeNode() = fake_table_expression;

    QueryTreeNodePtr query_tree = query_node;
    analyzer.resolve(query_tree, nullptr, execution_context);

    query_node = std::static_pointer_cast<QueryNode>(query_tree);
    expression_list = query_node->getProjectionNode();

    assertNoAggregateFunctionNodes(expression_list, "in column DEFAULT expression");

    const auto dummy_metadata = storage->getInMemoryMetadataPtr(execution_context, false);
    assertInsertTimeDefaultsDoNotReferenceVirtuals(
        expression_list,
        query_node->getProjectionColumns(),
        fake_table_expression,
        dummy_metadata->virtuals,
        table_column_names,
        insert_time_default_columns);

    if (!get_sample_block)
        return {};

    collectSourceColumns(expression_list, planner_context, false);
    collectSets(expression_list, *planner_context);

    ColumnNodePtrWithLocalHashSet empty_correlated_columns_set;
    auto [actions, _] = buildActionsDAGFromExpressionNode(
        expression_list,
        {},
        planner_context,
        empty_correlated_columns_set);

    const auto & projection_columns = query_node->getProjectionColumns();
    auto & outputs = actions.getOutputs();

    NamesWithAliases rename_pairs;
    rename_pairs.reserve(outputs.size());

    for (size_t i = 0; i != outputs.size(); ++i)
        rename_pairs.emplace_back(outputs[i]->result_name, projection_columns[i].name);

    // do the actual projecting/renaming for the output actions
    actions.project(rename_pairs);

    for (const auto & action : actions.getNodes())
        if (action.isArrayJoin())
            throw Exception(ErrorCodes::THERE_IS_NO_DEFAULT_VALUE, "Unsupported default value that requires ARRAY JOIN action");

    if (reject_always_failing_defaults)
        assertNoDefaultAlwaysFails(actions, projection_columns, table_column_names, all_columns);

    Block result_block;
    for (const auto * output : outputs)
        result_block.insert(ColumnWithTypeAndName{output->column, output->result_type, output->result_name});

    return result_block;
}

std::optional<Block> validateColumnsDefaultsAndGetSampleBlockImpl(
    ASTPtr default_expr_list,
    const NamesAndTypesList & all_columns,
    ContextPtr context,
    bool get_sample_block,
    const NameSet & insert_time_default_columns,
    bool reject_always_failing_defaults)
{
    if (!default_expr_list || default_expr_list->children.empty())
    {
        if (!get_sample_block)
            return {};
        return Block{};
    }

    for (const auto & child : default_expr_list->children)
        if (hasSubqueryInTree(child))
            throw Exception(ErrorCodes::THERE_IS_NO_DEFAULT_VALUE, "Select query is not allowed in columns DEFAULT expression");

    try
    {
        return validateDefaultsWithAnalyzer(
            default_expr_list, all_columns, context, get_sample_block, insert_time_default_columns, reject_always_failing_defaults);
    }
    catch (Exception & ex)
    {
        ex.addMessage("default expression and column type are incompatible.");
        throw;
    }
}
}

void validateColumnsDefaults(ASTPtr default_expr_list, const NamesAndTypesList & all_columns, ContextPtr context, const NameSet & insert_time_default_columns)
{
    /// Do not execute the default expressions as they might be heavy, e.g.: access remote servers, etc.
    validateColumnsDefaultsAndGetSampleBlockImpl(
        default_expr_list,
        all_columns,
        context,
        /*get_sample_block=*/false,
        insert_time_default_columns,
        /*reject_always_failing_defaults=*/false);
}

Block validateColumnsDefaultsAndGetSampleBlock(
    ASTPtr default_expr_list,
    const NamesAndTypesList & all_columns,
    ContextPtr context,
    const NameSet & insert_time_default_columns,
    bool reject_always_failing_defaults)
{
    auto result = validateColumnsDefaultsAndGetSampleBlockImpl(
        default_expr_list,
        all_columns,
        context,
        /*get_sample_block=*/true,
        insert_time_default_columns,
        reject_always_failing_defaults);
    chassert(result.has_value());
    return std::move(*result);
}

bool prewhereSupportedColumnsContain(
    const NameSet & supported_columns, bool include_subcolumns, const ColumnsDescription & columns, const String & column_name)
{
    if (supported_columns.contains(column_name))
        return true;

    if (!include_subcolumns)
        return false;

    auto column = columns.tryGetColumnOrSubcolumn(GetColumnsOptions::All, column_name);
    return column && column->isSubcolumn() && supported_columns.contains(column->getNameInStorage());
}

bool canPushDownRowPolicyFilter(const IStorage & storage, const ColumnsDescription & columns, const Names & required_columns)
{
    if (!storage.supportsPrewhere() || storage.isRemote())
        return false;

    if (const auto supported_prewhere_columns = storage.supportedPrewhereColumns())
    {
        const bool include_subcolumns = storage.supportedPrewhereColumnsIncludeSubcolumns();
        for (const auto & column_name : required_columns)
        {
            if (!prewhereSupportedColumnsContain(*supported_prewhere_columns, include_subcolumns, columns, column_name))
                return false;
        }
    }

    return true;
}

}
