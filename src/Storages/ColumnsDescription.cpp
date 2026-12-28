#include <Storages/ColumnsDescription.h>

#include <memory>
#include <mutex>
#include <shared_mutex>
#include <Compression/CompressionFactory.h>
#include <algorithm>
#include <functional>
#include <unordered_map>
#include <Core/Defines.h>
#include <Core/Settings.h>
#include <Core/Names.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeCustom.h>
#include <DataTypes/DataTypeCustomSimpleAggregateFunction.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeNested.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/NestedUtils.h>
#include <DataTypes/Serializations/SerializationQuantizedVector.h>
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
#include <Common/checkStackSize.h>
#include <Common/quoteString.h>
#include <Common/randomSeed.h>
#include <Common/typeid_cast.h>
#include <Analyzer/AggregationUtils.h>
#include <Analyzer/ColumnNode.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/FunctionNode.h>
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


namespace DB
{

namespace Setting
{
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
    if (add_subcolumns && column.default_desc.kind != ColumnDefaultKind::Alias)
        addSubcolumns(column.name, column.type);
    columns.get<0>().insert(insert_it, std::move(column));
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
    const bool has_subcolumns = subcolumns.get<1>().find(column_from) != subcolumns.get<1>().end();
    removeSubcolumns(column_from);

    bool renamed = columns.get<1>().modify_key(it, [&column_to] (String & old_name)
    {
        old_name = column_to;
    });

    if (renamed && has_subcolumns)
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

            addSubcolumns(nested_column.name, nested_column.type);
            columns.get<0>().insert(it, std::move(nested_column));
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
        /// `d.\`Tuple(a UInt64)\`.a`): they are resolved by the same type-aware, first-matching-prefix
        /// logic as `ColumnsDescription::tryGetDynamicSubcolumn` and the analyzer's
        /// `TableExpressionData::tryGetSubcolumnInfo`, and `getNameInStorage` returns their parent
        /// column. A real column (including one whose name legitimately contains a dot) resolves to
        /// itself.
        ///
        /// We must NOT fall back to the longest *existing* dotted prefix here: it is not type-aware
        /// and can disagree with identifier resolution. When a shorter dynamic column and a longer
        /// dotted real column coexist (e.g. `json JSON` and `\`json.a\` JSON`), `json.a.b` resolves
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
        subcolumns.get<0>().insert(std::move(subcolumn));
    }, ISerialization::SubstreamData(type_in_storage->getDefaultSerialization()).withType(type_in_storage));
    invalidateGetCache();
}

void ColumnsDescription::removeSubcolumns(const String & name_in_storage)
{
    auto range = subcolumns.get<1>().equal_range(name_in_storage);
    if (range.first != range.second)
    {
        subcolumns.get<1>().erase(range.first, range.second);
        invalidateGetCache();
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
    for (auto [ordinary_column_name, dynamic_subcolumn_name] : Nested::getAllColumnAndSubcolumnPairs(column_name))
    {
        auto it = columns.get<1>().find(String(ordinary_column_name));
        if (it != columns.get<1>().end() && it->type->hasDynamicSubcolumns() && (defaultKindToGetKind(it->default_desc.kind) & options.kind))
        {
            if (auto dynamic_subcolumn_type = it->type->tryGetSubcolumnType(dynamic_subcolumn_name))
                return NameAndTypePair(String(ordinary_column_name), String(dynamic_subcolumn_name), it->type, dynamic_subcolumn_type);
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
    * hint for itself. The two expressions are only analysed, never executed, so the copy costs nothing.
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

/// The dependencies of a default when the analyzer cannot bind it: every identifier named like a default, or like a subcolumn
/// of one (`a.x` of `a`, when there is no column `a.x`).
void collectAliasDependenciesFromAST(
    const ASTPtr & node,
    const NameSet & candidate_names,
    const NameSet & column_names,
    NameSet & dependencies)
{
    if (!node)
        return;

    if (const auto * identifier = node->as<ASTIdentifier>())
    {
        auto column_name = Nested::tryGetColumnNameInStorage(identifier->name(), column_names).value_or(identifier->name());
        if (candidate_names.contains(column_name))
            dependencies.insert(column_name);
        return;
    }

    for (const auto & child : node->children)
        if (child)
            collectAliasDependenciesFromAST(child, candidate_names, column_names, dependencies);
}

/// For each default of `expression_list` (aliased by its column name), the columns of `candidate_names` that it reads, as the
/// analyzer binds its identifiers: a local alias, a lambda parameter, a column or the column of a subcolumn, so `b.x` and
/// `` `b.x` `` read `b`, and a name registered as the subcolumn of another column reads that column. The defaults are analysed
/// together, as `validateDefaultsWithAnalyzer` analyses them (an alias of one default is seen by the others), but without their
/// column names as aliases, so that a default reads the columns and not the expressions of the other defaults; and against the
/// columns as the table registers them: the subcolumns of an ALIAS column are not registered (`ColumnsDescription::add`).
/// Nothing is executed. Returns nullopt when the analyzer fails: for an error of the analysis of the defaults, which is reported
/// after the cycle check, as for a structural read of a column whose type comes from its default when the defaults do not
/// analyse (that type is then unknown).
std::optional<std::unordered_map<String, NameSet>> tryCollectDefaultDependenciesWithAnalyzer(
    const ASTExpressionList & expression_list,
    const NameSet & candidate_names,
    const NamesAndTypesList & all_columns,
    const NameSet & alias_columns,
    const ContextPtr & context)
{
    NameSet column_names;
    std::unordered_map<String, DataTypePtr> column_types;
    for (const auto & column : all_columns)
    {
        column_names.insert(column.name);
        column_types.emplace(column.name, column.type);
    }

    /// A subcolumn that the table does not register, of an ALIAS column or a dynamic one (`j.x` of a JSON `j`), is read under
    /// its full name (`AnalysisTableExpressionData::tryGetSubcolumnInfo`): it reads the column that this lookup found.
    auto get_column_in_storage = [&](const String & name) -> String
    {
        if (column_names.contains(name))
            return name;
        for (auto [column, subcolumn] : Nested::getAllColumnAndSubcolumnPairs(name))
            if (auto it = column_types.find(String(column)); it != column_types.end() && it->second->tryGetSubcolumnType(subcolumn))
                return it->first;
        return Nested::tryGetColumnNameInStorage(name, column_names).value_or(name);
    };

    /// The `_tmp_alter` copies of the typed defaults are left out: they hold the same expressions.
    auto expressions = make_intrusive<ASTExpressionList>();
    Names expression_columns;
    for (const auto & child : expression_list.children)
    {
        if (!child || !column_names.contains(child->tryGetAlias()))
            continue;
        expression_columns.push_back(child->tryGetAlias());
        expressions->children.push_back(child->clone());
        expressions->children.back()->setAlias({});
    }

    try
    {
        ColumnsDescription columns;
        for (const auto & column : all_columns)
            columns.add(ColumnDescription(column.name, column.type), /* after_column = */ {}, /* first = */ false,
                /* add_subcolumns = */ !alias_columns.contains(column.name));

        auto execution_context = Context::createCopy(context);
        execution_context->setAllowCompoundTableIdentifierQualification(false);

        auto storage = std::make_shared<StorageDummy>(StorageID{"dummy", "dummy"}, columns);
        auto table_expression = std::make_shared<TableNode>(storage, execution_context);
        auto query_node = std::make_shared<QueryNode>(execution_context);
        query_node->getProjectionNode() = buildQueryTree(expressions, execution_context);
        query_node->getJoinTreeNode() = table_expression;
        /// A matcher would read every column; it is rejected after the cycle check.
        assertNoMatcherNodes(query_node->getProjectionNode(), "in column DEFAULT expression");

        QueryTreeNodePtr query_tree = query_node;
        QueryAnalyzer(/* only_analyze */ true).resolve(query_tree, nullptr, execution_context);

        const auto & nodes = query_tree->as<QueryNode &>().getProjection().getNodes();
        if (nodes.size() != expression_columns.size())
            return std::nullopt;

        std::unordered_map<String, NameSet> dependencies;
        for (size_t i = 0; i < nodes.size(); ++i)
        {
            auto & expression_dependencies = dependencies[expression_columns[i]];
            std::vector<const IQueryTreeNode *> stack{nodes[i].get()};
            std::unordered_set<const IQueryTreeNode *> visited;
            while (!stack.empty())
            {
                const auto * node = stack.back();
                stack.pop_back();
                if (!node || !visited.insert(node).second)
                    continue;

                if (const auto * column_node = node->as<ColumnNode>())
                {
                    /// A column of a lambda parameter has the lambda as its source.
                    if (column_node->getColumnSourceOrNull() == table_expression)
                    {
                        auto column_name = get_column_in_storage(column_node->getColumn().getNameInStorage());
                        if (candidate_names.contains(column_name))
                            expression_dependencies.insert(column_name);
                    }
                    continue;
                }

                /// A `Nested` prefix `n` is read as `nested` of the members `n.*` (`tryResolveIdentifierAsNestedPrefix`, the only
                /// `nested` node not built from the query), but a default is calculated from the members in the block, which do
                /// not include those still to be calculated, so it reads no default through it.
                if (const auto * function_node = node->as<FunctionNode>();
                    function_node && function_node->getFunctionName() == "nested" && !function_node->hasOriginalAST())
                    continue;

                /// A folded constant still reads the columns of its expression (`toTypeName(b)`), as it did before.
                if (const auto * constant_node = node->as<ConstantNode>(); constant_node && constant_node->hasSourceExpression())
                    stack.push_back(constant_node->getSourceExpression().get());

                for (const auto & child : node->getChildren())
                    stack.push_back(child.get());
            }
        }
        return dependencies;
    }
    catch (const Exception &)
    {
        return std::nullopt;
    }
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
 * With `cycle_columns`, only a cycle through one of those columns is reported: a search starts
 * from each of them and reports only a return to it.
 * The edges are the columns that each default reads, as the analyzer binds them (`tryCollectDefaultDependenciesWithAnalyzer`),
 * or, when it cannot, the identifiers named like a default.
 */
void detectRecursiveDefaultCycles(
    const ASTPtr & expression_list,
    const NameSet & default_column_names,
    const NamesAndTypesList & all_columns,
    const NameSet & alias_columns,
    const ContextPtr & context,
    const NameSet * cycle_columns = nullptr)
{
    if (!expression_list)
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

    auto dependencies = tryCollectDefaultDependenciesWithAnalyzer(*list_node, alias_names, all_columns, alias_columns, context);
    if (!dependencies)
    {
        NameSet column_names;
        for (const auto & column : all_columns)
            column_names.insert(column.name);

        dependencies.emplace();
        for (const auto & [alias, expression] : alias_to_expression)
            collectAliasDependenciesFromAST(expression, alias_names, column_names, (*dependencies)[alias]);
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

    const String * target = nullptr;

    std::function<void(const String &)> dfs = [&](const String & vertex)
    {
        checkStackSize();

        auto & color = colors[vertex];
        if (color == Color::Black)
            return;
        if (color == Color::Gray)
        {
            if (target && vertex != *target)
                return;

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

        if (auto it = dependencies->find(vertex); it != dependencies->end())
        {
            for (const auto & dependency : it->second)
                dfs(dependency);
        }

        dfs_stack.pop_back();
        color = Color::Black;
    };

    if (cycle_columns)
    {
        for (const auto & column_name : *cycle_columns)
        {
            if (!alias_names.contains(column_name))
                continue;

            colors.clear();
            target = &column_name;
            dfs(column_name);
        }
        return;
    }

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

std::optional<Block> validateDefaultsWithAnalyzer(ASTPtr default_expr_list, const NamesAndTypesList & all_columns, ContextPtr context, bool get_sample_block, const NameSet & insert_time_default_columns, bool check_cycles, const NameSet & alias_columns)
{
    if (!default_expr_list || default_expr_list->children.empty())
    {
        if (!get_sample_block)
            return {};
        return Block{};
    }

    auto execution_context = Context::createCopy(context);
    /// Column defaults are stored SQL: read table names in them as written.
    execution_context->setAllowCompoundTableIdentifierQualification(false);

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

    ColumnsDescription fake_column_descriptions(all_columns);
    auto storage = std::make_shared<StorageDummy>(StorageID{"dummy", "dummy"}, fake_column_descriptions);
    auto fake_table_expression = std::make_shared<TableNode>(storage, execution_context);

    GlobalPlannerContextPtr global_planner_context = std::make_shared<GlobalPlannerContext>(nullptr, nullptr, nullptr, FiltersForTableExpressionMap{});
    auto planner_context = std::make_shared<PlannerContext>(execution_context, global_planner_context, SelectQueryOptions{});

    QueryAnalyzer analyzer(/* only_analyze */ true);

    auto query_node = std::make_shared<QueryNode>(execution_context);
    QueryTreeNodePtr query_tree = query_node;
    try
    {
        auto expression_list = buildQueryTree(default_expr_list, execution_context);

        /// Fail fast before analyzer expands matchers into concrete columns.
        assertNoMatcherNodes(expression_list, "in column DEFAULT expression");

        query_node->getProjectionNode() = expression_list;
        query_node->getJoinTreeNode() = fake_table_expression;

        analyzer.resolve(query_tree, nullptr, execution_context);
    }
    catch (...)
    {
        /// A cycle is reported first: it may be what the analysis failed on.
        if (check_cycles)
            detectRecursiveDefaultCycles(default_expr_list, default_column_names, all_columns, alias_columns, context);
        throw;
    }

    query_node = std::static_pointer_cast<QueryNode>(query_tree);
    auto expression_list = query_node->getProjectionNode();

    if (check_cycles)
    {
        /// The cycle check binds the defaults with the types that the analysis gave them: a column whose type comes from its
        /// default has a placeholder type until then (`InterpreterCreateQuery::getColumnType`), and a structural read of it
        /// (`d.1`) would not bind.
        std::unordered_map<String, DataTypePtr> default_types;
        for (const auto & column : query_node->getProjectionColumns())
            default_types.emplace(column.name, column.type);

        NamesAndTypesList typed_columns;
        for (const auto & column : all_columns)
        {
            auto it = default_types.find(column.name);
            typed_columns.emplace_back(column.name, it != default_types.end() ? it->second : column.type);
        }
        detectRecursiveDefaultCycles(default_expr_list, default_column_names, typed_columns, alias_columns, context);
    }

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

    // Get all projected column names from actions dag and rename/alias each output result to match the original column names in the sample output block.
    const auto & projection_columns = query_node->getProjectionColumns();
    auto & outputs = actions.getOutputs();
    NamesWithAliases rename_pairs;
    rename_pairs.reserve(outputs.size());

    for (size_t i = 0; i != outputs.size(); ++i)
        rename_pairs.emplace_back(outputs[i]->result_name, projection_columns[i].name);

    // do the actual projecting/renaming for the output actions
    actions.project(rename_pairs);

    for (const auto & action : actions.getNodes())
        if (action.type == ActionsDAG::ActionType::ARRAY_JOIN)
            throw Exception(ErrorCodes::THERE_IS_NO_DEFAULT_VALUE, "Unsupported default value that requires ARRAY JOIN action");

    Block result_block;
    for (const auto * output : outputs)
        result_block.insert(ColumnWithTypeAndName{output->column, output->result_type, output->result_name});

    return result_block;
}

std::optional<Block> validateColumnsDefaultsAndGetSampleBlockImpl(ASTPtr default_expr_list, const NamesAndTypesList & all_columns, ContextPtr context, bool get_sample_block, const NameSet & insert_time_default_columns, bool check_cycles = true, const NameSet & alias_columns = {})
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
        return validateDefaultsWithAnalyzer(default_expr_list, all_columns, context, get_sample_block, insert_time_default_columns, check_cycles, alias_columns);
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
    validateColumnsDefaultsAndGetSampleBlockImpl(default_expr_list, all_columns, context, /*get_sample_block=*/false, insert_time_default_columns);
}

Block validateColumnsDefaultsAndGetSampleBlock(ASTPtr default_expr_list, const NamesAndTypesList & all_columns, ContextPtr context, const NameSet & insert_time_default_columns, bool check_cycles, const NameSet & alias_columns)
{
    auto result = validateColumnsDefaultsAndGetSampleBlockImpl(default_expr_list, all_columns, context, /*get_sample_block=*/true, insert_time_default_columns, check_cycles, alias_columns);
    chassert(result.has_value());
    return std::move(*result);
}

void checkNoDefaultCyclesThrough(ASTPtr default_expr_list, const ColumnsDescription & all_columns, const NameSet & columns, ContextPtr context)
{
    NameSet alias_columns;
    for (const auto & column : all_columns.getAliases())
        alias_columns.insert(column.name);
    detectRecursiveDefaultCycles(default_expr_list, /* default_column_names = */ {}, all_columns.getAll(), alias_columns, context, &columns);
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
