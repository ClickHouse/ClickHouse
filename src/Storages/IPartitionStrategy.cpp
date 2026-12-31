#include <Storages/IPartitionStrategy.h>
#include <Formats/FormatFactory.h>
#include <IO/CompressionMethod.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTLiteral.h>
#include <Interpreters/ActionsDAG.h>
#include <Planner/AnalyzeExpression.h>
#include <Storages/PartitionedSink.h>
#include <Functions/generateSnowflakeID.h>
#include <Interpreters/Context.h>
#include <Storages/KeyDescription.h>
#include <Poco/String.h>
#include <boost/algorithm/string/join.hpp>
#include <boost/algorithm/string/case_conv.hpp>
#include <Core/Settings.h>
#include <Storages/ColumnsDescription.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <Common/StringUtils.h>

namespace DB
{

namespace ErrorCodes
{
extern const int LOGICAL_ERROR;
extern const int BAD_ARGUMENTS;
}

namespace
{
    using PartitionExpressionActionsAndColumnName = IPartitionStrategy::PartitionExpressionActionsAndColumnName;

    /// Builds AST for hive partition path format
    ///  `partition_column_1=toString(partition_value_expr_1)/ ... /partition_column_N=toString(partition_value_expr_N)/`
    /// for given partition columns list and a partition by AST.
    ASTPtr buildHivePartitionAST(
        ASTPtr partition_by,
        const NamesAndTypesList & partition_columns)
    {
        ASTs concat_args;

        if (const auto * tuple_function = partition_by->as<ASTFunction>();
            tuple_function && tuple_function->name == "tuple")
        {
            if (tuple_function->arguments->children.size() != partition_columns.size())
            {
                throw Exception(
                    ErrorCodes::LOGICAL_ERROR,
                    "The partition by expression has a different number of columns than what is expected by ClickHouse. "
                    "This is a bug.");
            }

            std::size_t index = 0;

            for (const auto & partition_column : partition_columns)
            {
                const auto & child = tuple_function->arguments->children[index];
                ++index;

                concat_args.push_back(make_intrusive<ASTLiteral>(partition_column.name + "="));

                concat_args.push_back(makeASTFunction("toString", child));

                concat_args.push_back(make_intrusive<ASTLiteral>("/"));
            }
        }
        else
        {
            if (partition_columns.size() != 1)
            {
                throw Exception(
                    ErrorCodes::LOGICAL_ERROR,
                    "Expected partition expression to contain a single argument, got {} instead", partition_columns.size());
            }

            ASTs to_string_args = {1, partition_by};
            concat_args.push_back(make_intrusive<ASTLiteral>(partition_columns.front().name + "="));
            concat_args.push_back(makeASTFunction("toString", std::move(to_string_args)));
            concat_args.push_back(make_intrusive<ASTLiteral>("/"));
        }

        return makeASTFunction("concat", std::move(concat_args));
    }

    Block buildBlockWithoutPartitionColumns(
        const Block & sample_block,
        const std::unordered_set<std::string> & partition_expression_required_columns_set)
    {
        Block result;
        for (size_t i = 0; i < sample_block.columns(); i++)
        {
            if (!partition_expression_required_columns_set.contains(sample_block.getByPosition(i).name))
            {
                result.insert(sample_block.getByPosition(i));
            }
        }

        return result;
    }

    ASTPtr buildToStringPartitionAST(ASTPtr partition_by)
    {
        ASTs arguments(1, partition_by);
        return makeASTFunction("toString", std::move(arguments));
    }

    template <typename BuildAST>
    PartitionExpressionActionsAndColumnName getCachedOrBuildActions(
        const std::optional<PartitionExpressionActionsAndColumnName> & cached_result,
        const IPartitionStrategy & partition_strategy,
        BuildAST && build_ast)
    {
        /// The cache write happens in the cacheDeterministicActions function, which is called from the constructor of the partition strategy.
        /// If the actions are not deterministic, it will not be cached.
        if (cached_result)
            return *cached_result;

        auto expression_ast = build_ast();
        return partition_strategy.getPartitionExpressionActions(expression_ast);
    }

    void cacheDeterministicActions(
        std::optional<PartitionExpressionActionsAndColumnName> & cached_result,
        const PartitionExpressionActionsAndColumnName & actions_with_column)
    {
        if (!actions_with_column.actions->getActionsDAG().hasNonDeterministic())
            cached_result = actions_with_column;
    }

    std::shared_ptr<IPartitionStrategy> createHivePartitionStrategy(
        ASTPtr partition_by,
        const Block & sample_block,
        ContextPtr context,
        const std::string & file_format,
        bool globbed_path,
        bool contains_partition_wildcard,
        bool partition_columns_in_data_file,
        const std::string & compression_method,
        bool format_may_be_unresolved)
    {
        if (!partition_by)
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Partition strategy hive can not be used without a PARTITION BY expression");
        }

        if (globbed_path)
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Partition strategy {} can not be used with a globbed path", "hive");
        }

        if (contains_partition_wildcard)
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Partition strategy hive can not be used with a '_partition_id' wildcard in the path");
        }

        if (file_format.empty() || (file_format == "auto" && !format_may_be_unresolved))
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "File format can't be empty for hive style partitioning");
        }

        const auto partition_key_description = KeyDescription::getKeyFromAST(partition_by, ColumnsDescription::fromNamesAndTypes(sample_block.getNamesAndTypes()), {}, context);

        for (const auto & partition_expression_column : partition_key_description.sample_block)
        {
            if (!sample_block.has(partition_expression_column.name))
            {
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "Hive partitioning expects that the partition by expression columns are a part of the storage columns, could not find '{}' in storage",
                    partition_expression_column.name);
            }

            const auto & type = partition_expression_column.type;
            const bool is_type_supported = isInteger(type) || isDateOrDate32OrTimeOrTime64OrDateTimeOrDateTime64(type) || isStringOrFixedString(type);

            if (!is_type_supported)
            {
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "Hive partitioning supports only partition columns of types: Integer, Date, Time, DateTime and String/FixedString. Found '{}'",
                    type->getName());
            }
        }

        return std::make_shared<HiveStylePartitionStrategy>(
            partition_key_description,
            sample_block,
            context,
            file_format,
            partition_columns_in_data_file,
            compression_method);
    }

    std::shared_ptr<IPartitionStrategy> createWildcardPartitionStrategy(
        ASTPtr partition_by,
        const Block & sample_block,
        ContextPtr context,
        bool contains_partition_wildcard,
        bool partition_columns_in_data_file)
    {
        if (!partition_by)
        {
            return nullptr;
        }

        /// Backwards incompatible in the sense that `create table s3_table engine=s3('path_without_wildcard') PARTITION BY ... used to be valid,
        /// but it is not anymore
        if (!contains_partition_wildcard)
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Partition strategy wildcard can not be used without a '_partition_id' wildcard");
        }

        if (!partition_columns_in_data_file)
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Partition strategy {} can not be used with partition_columns_in_data_file=0", "wildcard");
        }

        return std::make_shared<WildcardPartitionStrategy>(
            KeyDescription::getKeyFromAST(partition_by, ColumnsDescription::fromNamesAndTypes(sample_block.getNamesAndTypes()), {}, context),
            sample_block,
            context);
    }
}

IPartitionStrategy::IPartitionStrategy(const KeyDescription & partition_key_description_, const Block & sample_block_, ContextPtr context_)
: partition_key_description(partition_key_description_), sample_block(sample_block_), context(context_)
{
}

NamesAndTypesList IPartitionStrategy::getPartitionColumns() const
{
    return partition_key_description.sample_block.getNamesAndTypesList();
}

const KeyDescription & IPartitionStrategy::getPartitionKeyDescription() const
{
    return partition_key_description;
}

IPartitionStrategy::PartitionExpressionActionsAndColumnName
IPartitionStrategy::getPartitionExpressionActions(ASTPtr & expression_ast) const
{
    auto actions_dag = analyzeExpressionToActionsDAG(expression_ast, sample_block.getNamesAndTypesList(), context);

    PartitionExpressionActionsAndColumnName result;
    result.actions = std::make_shared<ExpressionActions>(
        std::move(actions_dag), ExpressionActionsSettings(context), false);
    result.column_name = expression_ast->getColumnName();

    return result;
}

ColumnPtr IPartitionStrategy::computePartitionKey(
    const Chunk & chunk, const PartitionExpressionActionsAndColumnName & partition_key_actions) const
{
    Block block_with_partition_by_expr = sample_block.cloneWithoutColumns();
    block_with_partition_by_expr.setColumns(chunk.getColumns());
    partition_key_actions.actions->execute(block_with_partition_by_expr);

    return block_with_partition_by_expr.getByName(partition_key_actions.column_name).column;
}

std::shared_ptr<IPartitionStrategy> PartitionStrategyFactory::get(StrategyType strategy,
                                                                 ASTPtr partition_by,
                                                                 const NamesAndTypesList & partition_columns,
                                                                 ContextPtr context,
                                                                 const std::string & file_format,
                                                                 bool globbed_path,
                                                                 bool contains_partition_wildcard,
                                                                 bool partition_columns_in_data_file,
                                                                 const std::string & compression_method,
                                                                 bool format_may_be_unresolved)
{
    Block block;
    for (const auto & partition_column : partition_columns)
    {
        block.insert({partition_column.type, partition_column.name});
    }

    switch (strategy)
    {
        case StrategyType::WILDCARD:
            return createWildcardPartitionStrategy(
                partition_by,
                block,
                context,
                contains_partition_wildcard,
                partition_columns_in_data_file);
        case StrategyType::HIVE:
            return createHivePartitionStrategy(
                partition_by,
                block,
                context,
                file_format,
                globbed_path,
                contains_partition_wildcard,
                partition_columns_in_data_file,
                compression_method,
                format_may_be_unresolved);
        case StrategyType::NONE:
        {
            if (!partition_columns_in_data_file && strategy == PartitionStrategyFactory::StrategyType::NONE)
            {
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "Partition strategy `none` cannot be used with partition_columns_in_data_file=0");
            }
            /// Unreachable for plain object storage, used only by Data Lakes for now
            return nullptr;
        }
    }
}

WildcardPartitionStrategy::WildcardPartitionStrategy(const KeyDescription & partition_key_description_, const Block & sample_block_, ContextPtr context_)
    : IPartitionStrategy(partition_key_description_, sample_block_, context_)
{
    auto actions_with_column = getCachedOrBuildActions(
        cached_result,
        *this,
        [&] { return buildToStringPartitionAST(partition_key_description.definition_ast); });
    cacheDeterministicActions(cached_result, actions_with_column);
}

IPartitionStrategy::PartitionExpressionActionsAndColumnName WildcardPartitionStrategy::getPartitionKeyActions() const
{
    return getCachedOrBuildActions(
        cached_result,
        *this,
        [&] { return buildToStringPartitionAST(partition_key_description.definition_ast); });
}

std::string WildcardPartitionStrategy::getPathForRead(
    const std::string & prefix)
{
    return prefix;
}

std::string WildcardPartitionStrategy::getPathForWrite(
    const std::string & prefix,
    const std::string & partition_key)
{
    return PartitionedSink::replaceWildcards(prefix, partition_key);
}

NumberedFileNames WildcardPartitionStrategy::getNumberedPathsForWrite(
    const std::string & prefix,
    const std::string & partition_key,
    const std::string & /* path_for_write */)
{
    /// The number is placed into the path pattern, before the partition key is substituted into it. The partition
    /// key is data: with the number placed into the path of the partition instead, a key with a dot in it would
    /// shift the number into the middle of itself (`data_{_partition_id}.csv` with the key `a.b` would give
    /// `data_a.1.b.csv`).
    return {
        .getName = [prefix, partition_key](size_t sequence_number)
        {
            return PartitionedSink::replaceWildcards(addSequenceNumberToFileName(prefix, sequence_number), partition_key);
        },
        .may_be_names_of_other_partitions = numberedNamesMayBeNamesOfOtherPartitions(prefix),
    };
}

bool WildcardPartitionStrategy::numberedNamesMayBeNamesOfOtherPartitions(const std::string & prefix) const
{
    /// A partition id is the partition key converted to a string. The types listed here never have a dot in it,
    /// so the number, which always comes after a dot, cannot be a part of the id of another partition.
    const auto & key_types = partition_key_description.data_types;
    const bool ids_have_no_dots = !key_types.empty()
        && std::ranges::all_of(
            key_types,
            [](const DataTypePtr & type)
            {
                const WhichDataType which(removeLowCardinalityAndNullable(type));
                return which.isInteger() || which.isDate() || which.isDate32() || which.isDateTime() || which.isUUID();
            });
    if (ids_have_no_dots)
        return false;

    /// The numbered name of a partition is the pattern with `.N` inserted, and the first name of another partition is
    /// the pattern without it, so they can be the same only if the partition ids absorb the difference. Comparing the
    /// two names from the end: the part of the pattern after the number is the same in both, unless it has the partition
    /// id in it. Next, the numbered name has the digits of the number, while the other name has the part of the pattern
    /// before the number. If that part ends with a character of the pattern that is not a digit, the names differ.
    /// If it ends with the partition id (possibly followed by digits), the id of the other partition can be the id of
    /// this partition followed by `.N`: `p_{_partition_id}.tsv` gives `p_a.1.tsv` for both the partition `a` and the
    /// partition `a.1`.
    const std::string_view wildcard = PartitionedSink::PARTITION_ID_WILDCARD;
    const size_t number_pos = getSequenceNumberPositionInFileName(prefix);
    const std::string_view before_number = std::string_view(prefix).substr(0, number_pos);
    const std::string_view after_number = std::string_view(prefix).substr(number_pos);

    if (after_number.contains(wildcard))
        return true;

    size_t end = before_number.size();
    while (end > 0 && isNumericASCII(before_number[end - 1]))
        --end;
    return before_number.substr(0, end).ends_with(wildcard);
}

HiveStylePartitionStrategy::HiveStylePartitionStrategy(
    const KeyDescription & partition_key_description_,
    const Block & sample_block_,
    ContextPtr context_,
    const std::string & file_format_,
    bool partition_columns_in_data_file_,
    const std::string & compression_method_)
    : IPartitionStrategy(partition_key_description_, sample_block_, context_),
    file_format(file_format_),
    partition_columns_in_data_file(partition_columns_in_data_file_),
    compression_method(compression_method_)
{
    const auto partition_columns = getPartitionColumns();
    for (const auto & partition_column : partition_columns)
    {
        partition_columns_name_set.insert(partition_column.name);
    }

    block_without_partition_columns = buildBlockWithoutPartitionColumns(sample_block, partition_columns_name_set);

    auto actions_with_column = getCachedOrBuildActions(
        cached_result,
        *this,
        [&] { return buildHivePartitionAST(partition_key_description.definition_ast, getPartitionColumns()); });
    cacheDeterministicActions(cached_result, actions_with_column);
}

std::string HiveStylePartitionStrategy::getPathForRead(const std::string & prefix)
{
    /// Match every file extension registered for the format, not only the lowercased format
    /// name: for most formats the name is not the extension real files carry (`JSONEachRow`
    /// files are named `.jsonl` / `.ndjson`, `CSVWithNames` files are named `.csv`), and a
    /// glob built from the format name alone silently matches nothing over such a lake.
    /// The lowercased format name is always one of the registered extensions, so the files
    /// ClickHouse itself writes (see getPathForWrite) keep matching.
    const auto extensions = FormatFactory::instance().getFileExtensionsForFormat(file_format);

    /// The glob is matched against the object key as it is stored, before anything decompresses it
    /// (`GlobIterator` filters the listing, while the compression method is derived much later, in
    /// `ReadBufferIterator`), so a compressed lake of `key=1/data.jsonl.gz` objects is invisible to
    /// a glob of bare extensions. The glob has to accept exactly the names the reader would accept,
    /// which is the rule of `chooseCompressionMethod`:
    ///  - `auto` (the default): the file name decides, so spell out every suffix it recognizes;
    ///  - an explicit codec: the file name is ignored, so a `gzip` lake of `data.jsonl.custom` objects
    ///    is as readable as one of `data.jsonl.gz` objects, and anything after the format extension
    ///    must match. The bare extension is kept too, because an explicit codec also applies to
    ///    files named without any suffix - and that is what `getPathForWrite` produces;
    ///  - `none`: the files carry no compression layer, so a suffix after the format extension is
    ///    not a compression spelling to accept but foreign data (`.parquet.crc` sidecars and the
    ///    like), and only the bare extensions match.
    VectorWithMemoryTracking<String> alternatives = extensions;

    std::string compression_hint = compression_method;
    boost::algorithm::to_lower(compression_hint);

    if (compression_hint.empty() || compression_hint == "auto")
    {
        for (const auto & compression_suffix : getFileSuffixesForCompressionMethodHint(compression_method))
            for (const auto & extension : extensions)
                alternatives.push_back(extension + "." + compression_suffix);
    }
    else if (compression_hint != "none")
    {
        /// A misspelled codec is not validated here: this runs on `ATTACH` and at server startup too,
        /// where throwing would make existing metadata unloadable. `CREATE TABLE` rejects it in
        /// `StorageObjectStorageConfiguration::initPartitionStrategy`, and a table attached from older
        /// metadata keeps the suffix alternatives, so its reads reach `chooseCompressionMethod` and
        /// fail loudly with `Unknown compression method` instead of silently matching nothing.
        ///
        /// The suffix is arbitrary, but it has to be a suffix: `.csv.*` and not `.csv*`, which is a
        /// prefix match on the extension and would hand the `data.csvwithnames.gz` files of a sibling
        /// `CSVWithNames` lake to the `CSV` parser (the reader trusts the explicit codec and never looks
        /// at the name). The format boundary is the `.` after the extension.
        for (const auto & extension : extensions)
            alternatives.push_back(extension + ".*");
    }

    if (alternatives.size() == 1)
        return prefix + "**." + alternatives.front();

    return prefix + "**.{" + boost::algorithm::join(alternatives, ",") + "}";
}

std::string HiveStylePartitionStrategy::getPathForWrite(
    const std::string & prefix,
    const std::string & partition_key)
{
    std::string path;

    if (!prefix.empty())
    {
        path += prefix;
        if (path.back() != '/')
        {
            path += '/';
        }
    }

    /// Not adding '/' because buildExpressionHive() always adds a trailing '/'
    path += partition_key;

    /*
     * File extension is toLower(format)
     * This isn't ideal, but I guess multiple formats can be specified and introduced.
     * So I think it is simpler to keep it this way.
     *
     * Or perhaps implement something like `IInputFormat::getFileExtension()`
     */
    path += std::to_string(generateSnowflakeID()) + "." + Poco::toLower(file_format);

    return path;
}

NumberedFileNames HiveStylePartitionStrategy::getNumberedPathsForWrite(
    const std::string & /* prefix */,
    const std::string & /* partition_key */,
    const std::string & path_for_write)
{
    /// The partition key makes up the directories of the path, and the name of the file is generated,
    /// so the number is placed into the name of the file as for a plain path.
    return getNumberedFileNames(path_for_write);
}

IPartitionStrategy::PartitionExpressionActionsAndColumnName HiveStylePartitionStrategy::getPartitionKeyActions() const
{
    return getCachedOrBuildActions(
        cached_result,
        *this,
        [&] { return buildHivePartitionAST(partition_key_description.definition_ast, getPartitionColumns()); });
}

ColumnRawPtrs HiveStylePartitionStrategy::getFormatChunkColumns(const Chunk & chunk)
{
    ColumnRawPtrs result;
    if (partition_columns_in_data_file)
    {
        for (const auto & column : chunk.getColumns())
        {
            result.emplace_back(column.get());
        }

        return result;
    }

    if (chunk.getNumColumns() != sample_block.columns())
    {
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Incorrect number of columns in chunk. Expected {}, found {}",
            sample_block.columns(), chunk.getNumColumns());
    }

    for (size_t i = 0; i < sample_block.columns(); i++)
    {
        if (!partition_columns_name_set.contains(sample_block.getByPosition(i).name))
        {
            result.emplace_back(chunk.getColumns()[i].get());
        }
    }

    return result;
}

Block HiveStylePartitionStrategy::getFormatHeader()
{
    if (partition_columns_in_data_file)
    {
        return sample_block;
    }

    return block_without_partition_columns;
}

}
