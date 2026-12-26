#include <TableFunctions/TableFunctionMergeTreeParts.h>

#include <Analyzer/TableFunctionNode.h>
#include <Common/assert_cast.h>
#include <Common/FieldVisitorToString.h>
#include <Common/Hex.h>
#include <Common/StringUtils.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Storages/checkAndGetLiteralArgument.h>
#include <TableFunctions/TableFunctionFactory.h>
#include <Interpreters/parseColumnsListForTableFunction.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <Interpreters/Context.h>
#include <Interpreters/FunctionSecretArgumentsFinder.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Disks/DiskFromAST.h>
#include <Disks/IDisk.h>
#include <Disks/ReadOnlyDiskWrapper.h>
#include <Storages/ObjectStorage/Utils.h>

#include <fmt/ranges.h>

#include <algorithm>
#include <array>
#include <optional>
#include <filesystem>

namespace fs = std::filesystem;


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
}


/// Whether the path has a `..` component, with `\` taken for a separator as well as `/`.
static bool hasParentDirectoryComponent(std::string_view path)
{
    size_t begin = 0;
    for (size_t i = 0; i <= path.size(); ++i)
    {
        if (i == path.size() || path[i] == '/' || path[i] == '\\')
        {
            if (path.substr(begin, i - begin) == "..")
                return true;
            begin = i + 1;
        }
    }
    return false;
}

/// Whether the path has a `..` component as it is written, or once its percent-encoding is decoded, however many
/// times it is nested (`%2e%2e`, `%252e%252e`, `..%2f`).
static bool leavesRootAfterPercentDecoding(const String & path)
{
    String decoded = path;
    while (true)
    {
        if (hasParentDirectoryComponent(decoded))
            return true;

        String next;
        next.reserve(decoded.size());
        for (size_t i = 0; i < decoded.size(); ++i)
        {
            if (decoded[i] == '%' && i + 2 < decoded.size() && isHexDigit(decoded[i + 1]) && isHexDigit(decoded[i + 2]))
            {
                next += static_cast<char>(unhex2(decoded.data() + i + 1));
                i += 2;
            }
            else
                next += decoded[i];
        }

        /// Every decoded sequence makes the path shorter, so this ends.
        if (next.size() == decoded.size())
            return false;
        decoded = std::move(next);
    }
}

/// The kind of source a disk with the given data source reads from; the same kinds that the
/// `file`, `s3`, ... table functions check access for.
static std::optional<AccessTypeObjects::Source> getSourceForDataSource(const DataSourceDescription & data_source)
{
    if (data_source.type == DataSourceType::Local)
        return AccessTypeObjects::Source::FILE;

    switch (data_source.object_storage_type)
    {
        case ObjectStorageType::S3:
            return AccessTypeObjects::Source::S3;
        case ObjectStorageType::Azure:
            return AccessTypeObjects::Source::AZURE;
        case ObjectStorageType::HDFS:
            return AccessTypeObjects::Source::HDFS;
        case ObjectStorageType::Web:
            return AccessTypeObjects::Source::URL;
        case ObjectStorageType::Local:
            return AccessTypeObjects::Source::FILE;
        case ObjectStorageType::SFTP:
            return AccessTypeObjects::Source::SFTP;
        /// A native GCS disk is not accepted by `mergeTreeParts`: it has no source of its own to check access for.
        case ObjectStorageType::GCS:
        case ObjectStorageType::None:
        case ObjectStorageType::Max:
            return std::nullopt;
    }
}

std::optional<AccessTypeObjects::Source> TableFunctionMergeTreeParts::getSourceAccessObject() const
{
    if (!source_access)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Arguments of table function `{}` are not parsed yet", getName());

    return source_access;
}

VectorWithMemoryTracking<size_t> TableFunctionMergeTreeParts::skipAnalysisForArguments(const QueryTreeNodePtr & query_node_table_function, ContextPtr) const
{
    const auto & table_function_node = query_node_table_function->as<TableFunctionNode &>();
    size_t arguments_size = table_function_node.getArguments().getNodes().size();

    VectorWithMemoryTracking<size_t> result_indexes;
    result_indexes.reserve(arguments_size);
    for (size_t i = 0; i < arguments_size; ++i)
        result_indexes.push_back(i);

    return result_indexes;
}

StoragePtr TableFunctionMergeTreeParts::executeImpl(
    const ASTPtr & /*ast_function*/, ContextPtr context, const String & table_name, ColumnsDescription /*cached_columns*/, bool /*is_insert_query*/) const
{
    /// Not `getActualTableStructure`: it validates the disk description, and `createTransientDisk` below does that anyway.
    auto columns = parseColumnsListFromString(structure, context);

    /// The access and readonly checks have passed by now, so the disk may be created. It is not
    /// registered in the context: it lives only as long as the storage, so a query cannot grow the
    /// global disk map or leave directories behind by merely being parsed.
    auto info = read_from_parts_info;

    /// `StorageMergeTreeParts::read` does not touch the disk when there are no marks to read, and creating
    /// the disk is not free of side effects (a local disk creates its directory), so a query that reads
    /// nothing only validates the disk description.
    const bool has_marks_to_read = std::ranges::any_of(info.parts, [](const auto & part) { return part.ranges.getNumberOfMarks() > 0; });
    if (named_disk)
    {
        /// A disk of the server is used as it is: nothing is created or started for the query. The table function
        /// only reads, and the wrapper makes sure that nothing can be written through the storage.
        if (has_marks_to_read)
            info.disk = std::make_shared<ReadOnlyDiskWrapper>(named_disk);
    }
    else if (!has_marks_to_read)
    {
        DiskFromAST::validateTransientDisk(disk_function_ast, context);
    }
    else
    {
        info.disk = DiskFromAST::createTransientDisk(disk_function_ast, context);

        /// The access check trusted the literal `type` of the disk description; make sure the disk that
        /// came out of it reads from the same kind of source.
        if (getSourceForDataSource(info.disk->getDataSourceDescription()) != source_access)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                            "The disk of table function `{}` reads from a different kind of source ({}) than access was checked for",
                            getName(), info.disk->getDataSourceDescription().toString());
    }

    auto storage = std::make_shared<StorageMergeTreeParts>(
        info,
        StorageID(getDatabaseName(), table_name),
        columns,
        ConstraintsDescription{},
        context);

    storage->startup();
    return storage;
}

ColumnsDescription TableFunctionMergeTreeParts::getActualTableStructure(ContextPtr context, bool /*is_insert_query*/) const
{
    /// `DESCRIBE` stops here and never creates the disk, so the restrictions on the disk description that
    /// are known before the disk exists (the local paths, the S3 credentials) are checked here, so that `DESCRIBE` accepts only what a read would accept.
    /// A disk given by its name was checked when the arguments were parsed.
    if (!named_disk)
        DiskFromAST::validateTransientDisk(disk_function_ast, context);
    return parseColumnsListFromString(structure, context);
}

std::optional<ColumnsDescription> TableFunctionMergeTreeParts::getVirtualsWithoutExecution() const
{
    /// `DESCRIBE` must not create the disk, and the virtual columns do not depend on it.
    ColumnsDescription result;
    for (const auto & column : StorageMergeTreeParts::createVirtuals())
        result.add(column);
    return result;
}

void TableFunctionMergeTreeParts::parseArguments(const ASTPtr & ast_function, ContextPtr context)
{
    static constexpr auto arguments_num = 4;
    static const UnorderedSetWithMemoryTracking<std::string_view> arg_names = {
        "structure",
        "parts",
        "disk",
        "table_settings"
    };

    static const auto help_message = fmt::format(
        "Table function `{}` requires {} arguments: \n"
        "1) Column names and their types which will be read: `structure(x Int8, y String, ...)`\n"
        "2) Data parts information represented as a list: "
        "\n parts(\n\tWide(path='<part_relative_path>', marks_count=n, ranges=[(x1, y1), (x2, y2), ...], has_lightweight_delete=0)\n\t...\n)\n"
        "3) Disk configuration: `disk(type=s3, endpoint='<endpoint>', ...)`\n"
        "4) Settings: `table_settings(index_granularity_bytes=x, index_granularity=y, share_nested_offsets=z, format_version=v)`, "
        "of which only `index_granularity_bytes` is required",
        getName(), arguments_num);

    const auto & func_args = ast_function->as<ASTFunction &>();

    if (!func_args.arguments)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Table function `{}` must have arguments", getName());

    ASTs & args = func_args.arguments->children;

    if (args.size() != arguments_num)
        throw Exception(
            ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
            "Incorrect number of arguments: {}.\n{}",
            args.size(), help_message);

    auto throw_bad_argument = [](size_t arg_num, const std::string & hint = "")
    {
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Incorrect argument: #{}{}.\n{}",
            arg_num, hint.empty() ? hint : ": " + hint, help_message);
    };

    auto get_function_args = [&](
        size_t argument_number,
        const ASTPtr & ast,
        const UnorderedSetWithMemoryTracking<std::string_view> & possible_function_names = {},
        std::optional<size_t> function_args_min_number = std::nullopt,
        std::optional<size_t> function_args_max_number = std::nullopt) -> ASTs
    {
        const auto * function = ast->as<ASTFunction>();

        if (!function)
            throw_bad_argument(argument_number, fmt::format("expected a function with name: {}", fmt::join(possible_function_names, ", ")));

        if (!possible_function_names.empty() && !possible_function_names.contains(function->name))
            throw_bad_argument(argument_number, fmt::format(
                                    "expected a function with name: {}, got: {} ({})",
                                    fmt::join(possible_function_names, ", "), function->name, function->dumpTree()));

        const auto * function_args_expr = assert_cast<const ASTExpressionList *>(function->arguments.get());
        if (!function_args_expr)
            throw_bad_argument(argument_number, fmt::format("expected expression list of `{}` function arguments", function->name));

        const auto & function_args = function_args_expr->children;
        if ((function_args_min_number && function_args.size() < *function_args_min_number)
            || (function_args_max_number && function_args.size() > *function_args_max_number))
        {
            auto min = function_args_min_number ? toString(*function_args_min_number) : "-";
            auto max = function_args_max_number ? toString(*function_args_max_number) : "-";
            throw_bad_argument(argument_number, fmt::format(
                                    "expected arguments size to be in range [{}, {}] in function `{}`, got {}",
                                    min, max, function->name, function_args.size()));
        }

        return function_args;
    };

    auto get_key_value_result = [&](
        size_t argument_number,
        const ASTPtr & ast,
        const UnorderedSetWithMemoryTracking<std::string_view> & possible_key_names = {}) -> std::pair<std::string, ASTPtr>
    {
        auto equals_function_args = get_function_args(argument_number, ast, {"equals"}, 2, 2);

        if (!equals_function_args[0]->as<ASTIdentifier>() && !equals_function_args[0]->as<ASTLiteral>())
            throw_bad_argument(argument_number, "expected key to be identifier or literal");

        auto literal = evaluateConstantExpressionOrIdentifierAsLiteral(equals_function_args[0], context);
        auto key = checkAndGetLiteralArgument<String>(literal, "key");

        if (!possible_key_names.empty() && !possible_key_names.contains(key))
            throw_bad_argument(argument_number, fmt::format(
                                    "expected argument to be one of: {}, got: {}",
                                    fmt::join(possible_key_names, ", "), key));

        return {key, equals_function_args[1]};
    };

    ASTPtr disk_function;
    size_t disk_arg_num = 0;
    UnorderedSetWithMemoryTracking<std::string_view> seen_arg_names;

    size_t arg_num = 1;
    for (const auto & arg : args)
    {
        const auto * function = arg->as<ASTFunction>();
        if (!function)
            throw_bad_argument(arg_num, fmt::format(
                                    "expected a function with name: {}, got not function: \"{}\"",
                                    fmt::join(arg_names, ", "), arg->formatForErrorMessage()));
        if (!arg_names.contains(function->name))
            throw_bad_argument(arg_num, fmt::format(
                                    "expected a function with name: {}, got: {}",
                                    fmt::join(arg_names, ", "), function->name));
        if (!seen_arg_names.emplace(*arg_names.find(function->name)).second)
            throw_bad_argument(arg_num, fmt::format("argument `{}` is passed more than once", function->name));

        if (function->name == "structure") /// Parse structure as `structure(x Int8, y String, ...)`.
        {
            const auto & structure_function_args = get_function_args(arg_num, arg, {"structure"}, 1, 1);
            structure = checkAndGetLiteralArgument<String>(structure_function_args[0], "structure");
        }
        else if (function->name == "parts")
        /// Parse data parts information:
        /// parts
        /// (
        ///     Wide(path='<part_relative_path>', marks_count=n, ranges=[(x1, y1), (x2, y2), ...], has_lightweight_delete=0)
        ///     ...
        /// )
        {
            auto parts_function_args = get_function_args(arg_num, arg, {"parts"});
            for (const auto & part_expr : parts_function_args)
            {
                StorageMergeTreeParts::ReadFromPartsInfo::ReadFromPart part;

                auto part_function_args = get_function_args(arg_num, part_expr, {"Wide", "Compact"}, 4, 4);
                auto function_name = part_expr->as<ASTFunction>()->name;
                part.type.fromString(function_name);

                /// path = '<path>'
                {
                    auto [_, path_ast] = get_key_value_result(arg_num, part_function_args[0], {"path"});
                    auto literal = evaluateConstantExpressionOrIdentifierAsLiteral(path_ast, context);
                    part.relative_path = checkAndGetLiteralArgument<String>(literal, "path");

                    /// No file system and no object storage takes a path that is longer than this, and the checks
                    /// below take time that grows with the length of the path, which a short constant expression
                    /// can make long, so a longer path is rejected before them.
                    static constexpr size_t max_part_path_size = 4096;
                    if (part.relative_path.size() > max_part_path_size)
                        throw_bad_argument(arg_num, fmt::format(
                            "`path` is too long: {} bytes, the maximum is {}", part.relative_path.size(), max_part_path_size));

                    /// The path is joined onto the root of the disk when the part is read, and
                    /// `std::filesystem` drops the left-hand side of the join for an absolute right-hand
                    /// side and keeps `..` components. Without this check a part path could step outside
                    /// the disk, which is the only thing that confines the query to what the disk exposes.
                    const fs::path part_path(part.relative_path);
                    if (part_path.is_absolute())
                        throw_bad_argument(arg_num, fmt::format(
                            "`path` must be relative to the root of the disk, got an absolute path: {}", part.relative_path));
                    for (const auto & component : part_path)
                        if (component == "..")
                            throw_bad_argument(arg_num, fmt::format(
                                "`path` must not leave the root of the disk, got: {}", part.relative_path));

                    /// A disk over HTTP (`web`) sends the path in a URL, and the server decodes the percent-encoding
                    /// of the path before it resolves `..`, so `%2e%2e/` is the parent directory there, and some
                    /// servers take `\` for a separator. The location that a filtered grant is checked against would
                    /// not confine such a path, so no decoded form of the path may have such a component either.
                    if (leavesRootAfterPercentDecoding(part.relative_path))
                        throw_bad_argument(arg_num, fmt::format(
                            "`path` must not leave the root of the disk, also not after its percent-encoding is decoded, got: {}",
                            part.relative_path));
                }

                /// marks_count = n
                {
                    auto [_, marks_count_ast] = get_key_value_result(arg_num, part_function_args[1], {"marks_count"});
                    auto literal = evaluateConstantExpressionOrIdentifierAsLiteral(marks_count_ast, context);
                    part.marks_count = checkAndGetLiteralArgument<UInt64>(literal, "marks_count");
                }

                /// ranges = [ ... ]
                {
                    auto [_, ranges_ast] = get_key_value_result(arg_num, part_function_args[2], {"ranges"});
                    auto literal = evaluateConstantExpressionAsLiteral(ranges_ast, context);
                    const auto & ranges_field = literal->as<ASTLiteral &>().value;
                    if (ranges_field.getType() != Field::Types::Array)
                        throw_bad_argument(arg_num, "expected an array in `ranges = [(x1, x2), ...]`");

                    for (const auto & range : ranges_field.safeGet<Array>())
                    {
                        if (range.getType() != Field::Types::Tuple)
                            throw_bad_argument(arg_num, "expected tuples in `ranges = [(x1, x2), ...]`");

                        const auto & range_tuple = range.safeGet<Tuple>();
                        if (range_tuple.size() != 2)
                            throw_bad_argument(arg_num, "expected tuples of two elements in `ranges = [(x1, x2), ...]`");

                        /// A negative bound would slip through `safeGet<UInt64>`, which lets `Int64`
                        /// through by reinterpretation.
                        if (range_tuple[0].getType() != Field::Types::UInt64 || range_tuple[1].getType() != Field::Types::UInt64)
                            throw_bad_argument(arg_num, "expected non-negative integers in `ranges = [(x1, x2), ...]`");

                        const auto range_begin = range_tuple[0].safeGet<UInt64>();
                        const auto range_end = range_tuple[1].safeGet<UInt64>();

                        /// The ranges drive the read scheduler directly, and `MarkRange` checks
                        /// `begin <= end` only with an assertion that release builds compile out, so
                        /// anything invalid here would underflow the mark arithmetic instead of failing.
                        if (range_begin >= range_end)
                            throw_bad_argument(arg_num, fmt::format(
                                "expected `begin < end` in every range of `ranges`, got ({}, {})", range_begin, range_end));
                        if (range_end > part.marks_count)
                            throw_bad_argument(arg_num, fmt::format(
                                "range ({}, {}) ends beyond `marks_count` = {}", range_begin, range_end, part.marks_count));
                        if (!part.ranges.empty() && range_begin < part.ranges.back().end)
                            throw_bad_argument(arg_num, fmt::format(
                                "expected the ranges of `ranges` to be sorted and non-overlapping, got ({}, {}) after ({}, {})",
                                range_begin, range_end, part.ranges.back().begin, part.ranges.back().end));

                        part.ranges.emplace_back(range_begin, range_end);
                    }
                }

                /// has_lightweight_delete=1(0)
                {
                    auto [_, has_lightweight_delete] = get_key_value_result(arg_num, part_function_args[3], {"has_lightweight_delete"});
                    auto literal = evaluateConstantExpressionOrIdentifierAsLiteral(has_lightweight_delete, context);
                    part.has_lightweight_delete = checkAndGetLiteralArgument<UInt64>(literal, "has_lightweight_delete");
                }

                read_from_parts_info.parts.push_back(std::move(part));
            }
        }
        else if (function->name == "disk")
        /// Parse disk configuration: `disk(type=s3, path='<path>', ...)`.
        {
            disk_function = arg;
            disk_arg_num = arg_num;
        }
        else if (function->name == "table_settings")
        /// Parse required settings:
        /// - index_granularity_bytes
        {
            const auto & settings_function_args = get_function_args(arg_num, arg, {"table_settings"});
            static const UnorderedSetWithMemoryTracking<std::string_view> settings = {
                "index_granularity_bytes", "index_granularity", "share_nested_offsets", "format_version"};
            /// Everything else is left at its default, but these have no default that is right for
            /// every part: they decide how the marks and the streams of the part are laid out.
            static const UnorderedSetWithMemoryTracking<std::string_view> required_settings = {"index_granularity_bytes"};
            UnorderedMapWithMemoryTracking<std::string, std::string> parsed_settings;

            for (const auto & setting_arg : settings_function_args)
            {
                auto [key, setting_ast] = get_key_value_result(arg_num, setting_arg, settings);
                auto value_literal = evaluateConstantExpressionOrIdentifierAsLiteral(setting_ast, context);
                parsed_settings.emplace(key, convertFieldToString(value_literal->as<ASTLiteral>()->value));
            }

            for (const auto & setting : required_settings)
            {
                if (!parsed_settings.contains(std::string(setting)))
                    throw_bad_argument(arg_num, fmt::format("setting `{}` is required, but was not found in arguments", setting));
            }

            read_from_parts_info.index_granularity_bytes = parse<size_t>(parsed_settings["index_granularity_bytes"]);

            if (auto it = parsed_settings.find("index_granularity"); it != parsed_settings.end())
            {
                read_from_parts_info.index_granularity = parse<size_t>(it->second);
                if (!read_from_parts_info.index_granularity)
                    throw_bad_argument(arg_num, "setting `index_granularity` must not be zero");
            }

            if (auto it = parsed_settings.find("share_nested_offsets"); it != parsed_settings.end())
                read_from_parts_info.share_nested_offsets = parse<UInt64>(it->second) != 0;

            if (auto it = parsed_settings.find("format_version"); it != parsed_settings.end())
            {
                auto format_version = parse<UInt64>(it->second);
                if (format_version > MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING.toUnderType())
                    throw_bad_argument(arg_num, fmt::format("setting `format_version` must be `0` or `1`, got `{}`", format_version));
                read_from_parts_info.format_version = MergeTreeDataFormatVersion(static_cast<UInt32>(format_version));
            }
        }

        ++arg_num;
    }

    if (!disk_function)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Argument `disk` is required, but was not found.\n{}", help_message);

    /// `disk('name')` names a disk of the server instead of describing one. The rule is the one of a table engine that
    /// names a disk: the administrator has listed the disk in `allowed_disks_for_table_engines`. It is checked before
    /// the disk is looked up, so that a query learns nothing about a disk that it may not use. Such a disk reads with
    /// what the server has configured for it, and it has more than the parts that the query names, so the query needs
    /// the grant for the source of the disk without a filter.
    if (const ASTs disk_args = get_function_args(disk_arg_num, disk_function, {"disk"});
        disk_args.size() == 1 && disk_args.front()->as<ASTLiteral>()
        && disk_args.front()->as<ASTLiteral>()->value.getType() == Field::Types::String)
    {
        const auto disk_name = disk_args.front()->as<ASTLiteral>()->value.safeGet<String>();
        auto disk = getDiskForDataLake(disk_name, context, /* is_replayed_definition */ false);

        source_access = getSourceForDataSource(disk->getDataSourceDescription());
        if (!source_access)
            throw_bad_argument(disk_arg_num, fmt::format(
                "table function `{}` cannot read from the disk `{}` ({})",
                getName(), disk_name, disk->getDataSourceDescription().toString()));

        named_disk = std::move(disk);
        return;
    }

    /// Prepare the description of the disk. The disk itself is created in `executeImpl`: creating a
    /// disk starts it (a local disk creates its directory right away), which must not happen before
    /// the access and readonly checks have passed.
    {
        ASTs disk_args = get_function_args(disk_arg_num, disk_function, {"disk"});

        /// The table function only reads, so the disk is created read-only. The access check would write a
        /// test file, which a read-only disk rejects, so it has to be skipped. Both are forced, so drop the
        /// values the query gave for them: the first occurrence of a key in the configuration wins.
        /// `read_only` is an option of object storage disks only (a `local` disk does not read it and
        /// rejects it as an unknown element), so it is added below, once the type of the disk is known.
        static constexpr std::array<std::string_view, 2> forced_disk_settings = {"read_only", "skip_access_check"};

        auto is_forced_setting = [&](const ASTPtr & disk_arg)
        {
            const auto * equals = disk_arg->as<ASTFunction>();
            if (!equals || equals->name != "equals" || !equals->arguments || equals->arguments->children.size() != 2)
                return false;
            const auto * key = equals->arguments->children[0]->as<ASTIdentifier>();
            return key && std::ranges::find(forced_disk_settings, key->name()) != forced_disk_settings.end();
        };

        auto make_setting = [](std::string_view key, UInt64 value)
        {
            return makeASTFunction("equals", make_intrusive<ASTIdentifier>(String(key)), make_intrusive<ASTLiteral>(value));
        };

        auto disk_function_to_create = make_intrusive<ASTFunction>();
        disk_function_to_create->name = "disk";
        disk_function_to_create->arguments = make_intrusive<ASTExpressionList>();
        disk_function_to_create->children.push_back(disk_function_to_create->arguments);
        for (const auto & disk_arg : disk_args)
            if (!is_forced_setting(disk_arg))
                disk_function_to_create->arguments->children.push_back(disk_arg->clone());
        disk_function_to_create->arguments->children.push_back(make_setting("skip_access_check", 1));

        disk_function_ast = disk_function_to_create;

        /// Access is checked before the disk exists, so the source to check it for has to be readable
        /// from the description itself: the `type` (and `object_storage_type`) must be given literally.
        /// A wrapper disk cannot tell what kind of source the query is going to read, so it is rejected
        /// here, before the disk is created.
        /// The location keys are taken along the way: they are what a filtered source grant is matched
        /// against.
        ///
        /// Every key that decides the source or its location may be given only once: the first
        /// occurrence of a key in the configuration wins when the disk is created, so a repeated key
        /// would let the check look at one value while the disk uses another.
        static constexpr std::array<std::string_view, 9> source_keys = {
            "type", "object_storage_type", "metadata_type", "endpoint", "endpoint_subpath",
            "storage_account_url", "connection_string", "container_name", "container"};
        /// The keys that were given, with their value if it is a plain literal.
        UnorderedMapWithMemoryTracking<std::string, std::optional<std::string>> source_args;
        for (const auto & disk_arg : disk_args)
        {
            const auto * equals = disk_arg->as<ASTFunction>();
            if (!equals || equals->name != "equals" || !equals->arguments || equals->arguments->children.size() != 2)
                continue;
            const auto * key = equals->arguments->children[0]->as<ASTIdentifier>();
            if (!key)
                continue;

            /// The disk is query-local and never registered, so a `name` could not refer to anything.
            /// `createTransientDisk` rejects it as well, but `DESCRIBE` never gets that far, so it is
            /// rejected here, where every way of using the table function passes.
            if (key->name() == "name")
                throw_bad_argument(disk_arg_num, "`name` is not allowed in the disk description");

            if (std::ranges::find(source_keys, key->name()) == source_keys.end())
                continue;

            if (source_args.contains(key->name()))
                throw_bad_argument(disk_arg_num, fmt::format("`{}` is given more than once in the disk description", key->name()));

            const auto & value_ast = equals->arguments->children[1];
            std::optional<std::string> value;
            if (value_ast->as<ASTLiteral>() || value_ast->as<ASTIdentifier>())
            {
                auto value_literal = evaluateConstantExpressionOrIdentifierAsLiteral(value_ast, context);
                auto literal_value = checkAndGetLiteralArgument<String>(value_literal, key->name());
                if (!literal_value.contains('{'))
                    value = std::move(literal_value);
            }

            /// A location that is not written as a plain literal simply is not used for the check: the
            /// query is then held to the unfiltered grant on the source, which is the stricter outcome.
            /// The kind of the source cannot be left open like that.
            if ((key->name() == "type" || key->name() == "object_storage_type") && !value)
                throw_bad_argument(disk_arg_num, fmt::format(
                    "the `{}` of the disk must be a literal value, not a substitution", key->name()));

            source_args.emplace(key->name(), std::move(value));
        }

        auto get_source_arg = [&](const std::string & key) -> std::string
        {
            auto it = source_args.find(key);
            return it != source_args.end() && it->second ? *it->second : std::string{};
        };

        const auto type = get_source_arg("type");
        const auto object_storage_type = get_source_arg("object_storage_type");

        if (type.empty())
            throw_bad_argument(disk_arg_num, "the disk description requires an explicit `type`");

        /// The names are the ones `DiskFactory` and `ObjectStorageFactory` register, including the
        /// compatibility aliases, so that every disk the factories can create for a readable source is
        /// accepted here.
        auto source_for_backend = [&](const std::string & backend) -> std::optional<AccessTypeObjects::Source>
        {
            if (backend == "local" || backend == "local_blob_storage" || backend == "local_plain" || backend == "local_plain_rewritable")
                return AccessTypeObjects::Source::FILE;
            if (backend == "s3" || backend == "s3_plain" || backend == "s3_plain_rewritable" || backend == "s3_with_keeper")
                return AccessTypeObjects::Source::S3;
            if (backend == "azure_blob_storage" || backend == "azure" || backend == "azure_plain" || backend == "azure_plain_rewritable")
                return AccessTypeObjects::Source::AZURE;
            if (backend == "hdfs")
                return AccessTypeObjects::Source::HDFS;
            if (backend == "web")
                return AccessTypeObjects::Source::URL;
            return std::nullopt;
        };

        /// `local` is a disk of its own; every other type is an object storage disk, whose backend is
        /// `object_storage_type` when it is given and the `type` itself otherwise, the same way
        /// `ObjectStorageFactory::create` picks it. `object_storage` is only a wrapper, so it always
        /// needs the `object_storage_type`.
        /// `DiskFactory` dispatches on the `type`, so it must be a direct disk or object storage type on its
        /// own: a wrapper such as `cache` or `encrypted` reads from another disk, which is not the one described,
        /// whatever `object_storage_type` says.
        const bool direct_type = type == "object_storage" || source_for_backend(type).has_value();
        const auto & backend = (type == "local" || object_storage_type.empty()) ? type : object_storage_type;
        source_access = direct_type ? source_for_backend(backend) : std::nullopt;
        if (!source_access)
            throw_bad_argument(disk_arg_num, fmt::format(
                "table function `{}` cannot read from a disk of type `{}`",
                getName(), object_storage_type.empty() ? type : type + ", object_storage_type = " + object_storage_type));

        if (type != "local")
            disk_function_to_create->arguments->children.push_back(make_setting("read_only", 1));

        /// An object storage disk reads under its location, so that is the URI a filtered source grant
        /// is matched against. Only plain literals are trusted: a substitution or a macro would make the
        /// created disk read from somewhere else than what was checked, and an `endpoint_subpath` moves
        /// the data below the location. An `endpoint` wins over everything else, the same way the disk
        /// creators prefer it. A local disk has no URI, as `file` has none. An Azure disk has none either:
        /// a filtered `READ ON AZURE` grant is matched against a blob name, as `azureBlobStorage` does,
        /// while the disk reads any blob of its container, so it needs the unfiltered grant.
        ///
        /// The location says where the disk reads only when the metadata derives the object keys from
        /// the paths of the files: `plain`, `plain_rewritable` and `web`. A metadata storage that keeps
        /// the keys in metadata files (`local`, `keeper`) reads whatever key a metadata file names,
        /// which need not be below the location, so such a disk needs the unfiltered grant as well.
        /// Without a `metadata_type`, the disk picks it the same way `registerDiskObjectStorage` does:
        /// from its `type`, and failing that from its backend. A `metadata_type` that is not a plain
        /// literal is not trusted to confine anything.
        auto metadata_type = get_source_arg("metadata_type");
        if (!source_args.contains("metadata_type"))
        {
            if (type.contains("with_keeper"))
                metadata_type = "keeper";
            else if (type.contains("plain") && type.contains("rewritable"))
                metadata_type = "plain_rewritable";
            else if (type.contains("plain"))
                metadata_type = "plain";
            else if (backend == "web")
                metadata_type = "web";
            else
                metadata_type = "local";
        }
        const bool keys_are_confined_to_location
            = metadata_type == "plain" || metadata_type == "plain_rewritable" || metadata_type == "web";

        if (*source_access != AccessTypeObjects::Source::FILE
            && *source_access != AccessTypeObjects::Source::AZURE
            && keys_are_confined_to_location
            && !source_args.contains("endpoint_subpath")
            && source_args.contains("endpoint"))
        {
            function_uri = get_source_arg("endpoint");
        }
    }
}

void registerTableFunctionMergeTreeParts(TableFunctionFactory & factory);
void registerTableFunctionMergeTreeParts(TableFunctionFactory & factory)
{
    factory.registerFunction<TableFunctionMergeTreeParts>(
        {.description = R"DOCS_MD(
Reads a set of MergeTree data parts that are described explicitly in the query, from a disk that is
also described in the query. It needs neither a table nor any table metadata on the server that runs
the query, so it can read the parts of a table that lives on another server, as long as the disk with
the data is reachable.

It is a low-level introspection function: everything that a `MergeTree` table would normally take from
its own metadata - the list of parts, the mark ranges to read, the column structure and the index
granularity - has to be passed as arguments. Passing values that do not match the data on the disk
results in an error or in garbage being returned.

## Syntax {#syntax}

```sql
mergeTreeParts(structure(...), parts(...), disk(...), table_settings(...))
```

## Arguments {#arguments}

| Argument         | Description                                                                        |
|------------------|------------------------------------------------------------------------------------|
| `structure`      | Column names and types to read, as a single string: `structure('x Int8, y String')`. |
| `parts`          | The list of data parts to read, see below.                                           |
| `disk`           | The disk holding the parts: `disk(...)` with a description, configured the same way as in `SETTINGS disk = disk(...)` of a table definition, or `disk('name')` with the name of a disk of the server. A described disk is created for the query, read-only. A disk of the server is used as it is. |
| `table_settings` | The settings of the table the parts belong to that the reader cannot infer, see below. |

Every part in `parts` is described by a function named after the part type, `Wide` or `Compact`, whose
four arguments come in this order:

```sql
parts(
    Wide(path = 'store/707/70794cd7-9505-4011-9400-fde425bb25d1/20000101_1_1_0/',
         marks_count = 4,
         ranges = [(0, 3)],
         has_lightweight_delete = 0),
    ...
)
```

| Part argument            | Description                                                        |
|--------------------------|--------------------------------------------------------------------|
| `path`                   | Path of the part directory, relative to the root of the disk, at most 4096 bytes. It must not have a `..` component, also not a percent-encoded one (`%2e%2e`). |
| `marks_count`            | Number of marks in the part (`marks` in `system.parts`).             |
| `ranges`                 | Mark ranges to read, as an array of half-open `(begin, end)` tuples. The ranges must be non-empty, sorted, non-overlapping, and end at or before `marks_count`. |
| `has_lightweight_delete` | Whether the part has a materialized lightweight delete mask.         |

The part type, `marks_count` and `has_lightweight_delete` are checked against the part on the disk, and
a part whose description does not match is rejected with a `BAD_ARGUMENTS` error. Patch parts of
lightweight updates (named `patch-...`) are rejected too: they hold updates to the rows of other parts
rather than rows of their own, and applying them is not supported.

`table_settings` carries the settings of the table the parts belong to that cannot be inferred from the
parts themselves:

| Setting                  | Description                                                        |
|--------------------------|--------------------------------------------------------------------|
| `index_granularity_bytes` | Required. The `index_granularity_bytes` of the table. `0` means the parts have non-adaptive marks, and then `index_granularity` is what the granule size is taken from. |
| `index_granularity`       | The `index_granularity` of the table, `8192` by default. It is only used for parts with non-adaptive marks. |
| `share_nested_offsets`    | The `share_nested_offsets` of the table, `1` by default. It decides the names of the offsets streams of a `Nested` column, so a part written with `share_nested_offsets = 0` cannot be read without passing it here. |
| `format_version`          | The format version of the table, `1` by default. A table created with the deprecated syntax `MergeTree(date, ...)` has format version `0`, and the names of its parts (`20150101_20150131_1_1_0`) can only be parsed with `format_version = 0`. |

## Returned value {#returned-value}

A table with the columns given in `structure`, containing the rows of the requested mark ranges of the
requested parts. `PREWHERE` is supported and is pushed down to the part readers.

The function configures a disk from its arguments, so it is not allowed in readonly mode, and the
restrictions on dynamically configured disks apply: a local disk must live under
`custom_local_disks_base_directory`, and an S3 disk must not resolve the server's own credentials.
An object storage disk with `local` metadata (the default for `type = s3`, `azure_blob_storage`, `hdfs`
and `local_blob_storage` without a `metadata_type`) needs an explicit `metadata_path` under
`custom_local_disks_base_directory`; to read the parts directly from the object storage, use
`metadata_type = plain`.
The `type` of the disk (and `object_storage_type` when `type = object_storage`) must be a literal
value: it decides what kind of source the access of the query is checked for (`READ ON S3`,
`READ ON FILE`, ...), and the disk is only created after that check passes. A filtered grant, such as
`GRANT READ ON S3('https://mybucket.s3.amazonaws.com/data/.*')`, is matched against the `endpoint` of
the disk description, which then has to be a literal value as well; a local disk needs the unfiltered
`READ ON FILE` grant, as the `file` table function does, and an Azure disk needs the unfiltered
`READ ON AZURE` grant, because it reads any blob of its container. A disk with `local` metadata needs
the unfiltered grant too: its metadata files name the objects to read, and those need not be under the
`endpoint`. The keys that decide the source and its location (`type`, `object_storage_type`,
`metadata_type`, `endpoint`, `storage_account_url`, ...) can be given only once. `persistent_removal_log`
is not allowed: a query must not replay the queue of removed objects of the disk. The disk is local to
the query and is not registered on the server.

A disk of the server can be given by its name instead, as `disk('name')`. Nothing is created for the query
then: the disk is used as the server has it, with its metadata loaded and with its caches, which saves the
time of creating a disk in every query. The administrator allows it by listing the disk in the server
setting `allowed_disks_for_table_engines`, and the query needs the `READ` grant on the source of the disk
without a filter, because the disk reads with what the server has configured for it, and more than the
parts that the query names.

`SELECT` and `DESCRIBE` need the `READ` grant on the source. `CREATE TABLE ... AS mergeTreeParts(...)`
follows the rule of every table function that creates a persistent table over a source, such as `s3`
or `file`: it needs both `READ` and `WRITE` on the source.

## Usage example {#usage-example}

```sql
SELECT count()
FROM mergeTreeParts(
    structure('dt Date, id Int64, data String'),
    parts(Wide(path = 'store/707/70794cd7-9505-4011-9400-fde425bb25d1/20000101_1_1_0/',
               marks_count = 1954,
               ranges = [(0, 1953)],
               has_lightweight_delete = 0)),
    disk(type = s3, metadata_type = plain, endpoint = 'https://mybucket.s3.amazonaws.com/data/',
         access_key_id = '...', secret_access_key = '...'),
    table_settings(index_granularity_bytes = 10485760))
```

The same with a disk that is configured on the server as `shared_parts`:

```sql
SELECT count()
FROM mergeTreeParts(
    structure('dt Date, id Int64, data String'),
    parts(Wide(path = 'store/707/70794cd7-9505-4011-9400-fde425bb25d1/20000101_1_1_0/',
               marks_count = 1954,
               ranges = [(0, 1953)],
               has_lightweight_delete = 0)),
    disk('shared_parts'),
    table_settings(index_granularity_bytes = 10485760))
```
)DOCS_MD",
         .category = FunctionDocumentation::Category::TableFunction},
        /// The disk description carries the credentials of the disk. Its values are hidden like those of
        /// `SETTINGS disk = disk(...)` of a table: all but the `type`, the nested `disk` and the `name`.
        {.custom = [](FunctionSecretArgumentsFinder & finder) { finder.maskNestedSecretMap("disk", {"type", "disk", "name"}); }});
}

}
