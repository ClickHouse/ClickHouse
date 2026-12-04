#include <Parsers/ASTDataType.h>
#include <Parsers/ASTColumnsTransformers.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTQueryParameter.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/ASTTTLElement.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Parsers/ParserCreateQuery.h>
#include <Parsers/ParserDataType.h>
#include <Parsers/TokenIterator.h>
#include <Parsers/isKeyValueArgument.h>
#include <Common/Exception.h>
#include <Common/SipHash.h>
#include <Common/StringUtils.h>
#include <Core/Defines.h>
#include <IO/Operators.h>
#include <Parsers/ASTJSONHelpers.h>
#include <Parsers/ASTJSONReadHelpers.h>

#include <algorithm>
#include <limits>
#include <optional>
#include <unordered_set>
#include <vector>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

namespace
{

bool equalsCaseInsensitiveString(std::string_view lhs, std::string_view rhs)
{
    if (lhs.size() != rhs.size())
        return false;
    for (size_t i = 0; i < lhs.size(); ++i)
        if (!equalsCaseInsensitive(lhs[i], rhs[i]))
            return false;
    return true;
}

bool containsCaseInsensitive(std::string_view haystack, std::string_view needle)
{
    if (haystack.size() < needle.size())
        return false;
    for (size_t i = 0; i + needle.size() <= haystack.size(); ++i)
        if (equalsCaseInsensitiveString(haystack.substr(i, needle.size()), needle))
            return true;
    return false;
}

bool isBareUUIDTypeName(const String & name)
{
    return equalsCaseInsensitiveString(name, "uuid");
}

using LambdaNames = std::unordered_set<String>;

bool substituteBareUUIDInPlace(
    IAST & ast, bool in_table_function_position, std::string_view replacement, const LambdaNames * lambda_names = nullptr);
bool foldConstantStringExpression(ASTPtr & argument, const LambdaNames * lambda_names);

/// Position of the type name argument of a function, or `last_type_name_argument` when the type name is
/// always the last argument (as for the `JSONExtract` family, which takes a variable number of path arguments).
constexpr size_t last_type_name_argument = std::numeric_limits<size_t>::max();

struct TypeNameArgument
{
    std::string_view function_name;
    size_t argument_index;
};

/** Functions that declare their result type through a data type name in a string literal argument.
  *
  * The parser canonicalizes `CAST(expr AS T)` and `expr::T` into `CAST(expr, 'T')`, so inside persisted
  * expressions (column defaults, `ORDER BY` / `PARTITION BY` / TTL expressions, view and `AS SELECT`
  * definitions) a type name written that way survives only as such a literal. The other functions take a type
  * name as a string in the query text to begin with. All of them resolve a bare `UUID` through
  * `DataTypeFactory`, so `uuid_type_version` has to be materialized into them as well - otherwise the setting
  * would be silently ignored there.
  *
  * Deliberately absent are the functions that do not declare a type but look up an existing one by name -
  * `variantElement`, `dynamicElement`, `getTypeSerializationStreams`. There the name has to match a type that
  * is already present in the data, which may well be the historical `UUID`; rewriting it could silently turn
  * such an expression into `NULL`s instead of failing loudly.
  */
constexpr TypeNameArgument type_name_arguments[]
{
    {"CAST", 1},
    {"_CAST", 1},
    {"accurateCast", 1},
    {"accurateCastOrNull", 1},
    {"accurateCastOrDefault", 1},
    {"reinterpret", 1},
    {"defaultValueOfTypeName", 0},
    {"JSONExtract", last_type_name_argument},
    {"JSONExtractKeysAndValues", last_type_name_argument},
    {"JSONExtractCaseInsensitive", last_type_name_argument},
    {"JSONExtractKeysAndValuesCaseInsensitive", last_type_name_argument},
};

bool substituteBareUUIDInTypeNameLiteral(ASTFunction & function, std::string_view replacement, const LambdaNames * lambda_names)
{
    if (!function.arguments)
        return false;

    auto & arguments = function.arguments->children;
    std::optional<size_t> type_argument_index;

    for (const auto & candidate : type_name_arguments)
    {
        if (!equalsCaseInsensitiveString(function.name, candidate.function_name))
            continue;

        if (candidate.argument_index == last_type_name_argument)
        {
            /// The first argument is the value to extract from, so the type can only be a later argument.
            if (arguments.size() >= 2)
                type_argument_index = arguments.size() - 1;
        }
        else if (candidate.argument_index < arguments.size())
        {
            type_argument_index = candidate.argument_index;
        }

        break;
    }

    if (!type_argument_index)
        return false;

    /// Fold a copy, so that an argument is replaced by a literal only when the type name in it is rewritten.
    auto & type_argument = arguments[*type_argument_index];
    ASTPtr folded_type_argument = type_argument->clone();
    if (!foldConstantStringExpression(folded_type_argument, lambda_names))
        return false;

    auto * type_literal = folded_type_argument->as<ASTLiteral>();
    if (!type_literal || type_literal->value.getType() != Field::Types::String)
        return false;

    const auto & type_name = type_literal->value.safeGet<String>();
    if (!containsCaseInsensitive(type_name, "uuid"))
        return false;

    Tokens tokens(type_name.data(), type_name.data() + type_name.size());
    IParser::Pos pos(tokens, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);
    Expected expected;
    ASTPtr type_ast;

    /// An unparsable type string is left as is: it is not a bare `UUID`, and resolving it will fail later anyway.
    if (!ParserDataType{}.parse(pos, type_ast, expected) || !type_ast || pos->type != TokenType::EndOfStream)
        return false;

    if (!substituteBareUUIDInPlace(*type_ast, false, replacement))
        return false;

    type_literal->value = type_ast->formatWithSecretsOneLine();
    type_argument = std::move(folded_type_argument);
    return true;
}

/// Rewrites a bare `UUID` in a data type name given as a string, such as the declared type of a query parameter
/// (`{p:Array(UUID)}`). A string that does not parse as a data type is left as is.
bool substituteBareUUIDInTypeNameString(String & type_name, std::string_view replacement)
{
    if (!containsCaseInsensitive(type_name, "uuid"))
        return false;

    Tokens tokens(type_name.data(), type_name.data() + type_name.size());
    IParser::Pos pos(tokens, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);
    Expected expected;
    ASTPtr type_ast;

    if (!ParserDataType{}.parse(pos, type_ast, expected) || !type_ast || pos->type != TokenType::EndOfStream)
        return false;

    if (!substituteBareUUIDInPlace(*type_ast, false, replacement))
        return false;

    type_name = type_ast->formatWithSecretsOneLine();
    return true;
}

/** Rewrites a string literal that holds a whole columns declaration list ("a UInt8, id UUID").
  *
  * Table functions such as `file`, `url`, `s3`, `format`, `input` and `generateRandom` take the schema of the
  * data as such a string. When a definition containing one of them is persisted (a view, a `CREATE TABLE ... AS`
  * a table function), that string is stored verbatim and reparsed on every execution through
  * `parseColumnsListFromString`. Materializing the setting into the literal freezes the persisted schema, the
  * same way it is frozen for a regular column declaration list.
  */
bool substituteBareUUIDInColumnsListLiteral(ASTLiteral & literal, std::string_view replacement)
{
    if (literal.value.getType() != Field::Types::String)
        return false;

    const auto & structure = literal.value.safeGet<String>();
    if (!containsCaseInsensitive(structure, "uuid"))
        return false;

    Tokens tokens(structure.data(), structure.data() + structure.size());
    IParser::Pos pos(tokens, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);
    Expected expected;
    ASTPtr columns_list;

    /// Requiring the whole literal to parse as a columns declaration list is what makes this safe to try on
    /// every string argument: a path, a format name or a URL does not parse as one, so it is left alone.
    if (!ParserColumnDeclarationList{true, true}.parse(pos, columns_list, expected) || !columns_list
        || pos->type != TokenType::EndOfStream)
        return false;

    if (!substituteBareUUIDInPlace(*columns_list, false, replacement))
        return false;

    literal.value = columns_list->formatWithSecretsOneLine();
    return true;
}

/// Functions that take a columns declaration list as a string, in the argument at the given index.
constexpr TypeNameArgument columns_list_arguments[]
{
    {"structureToCapnProtoSchema", 0},
    {"structureToProtobufSchema", 0},
};

/// Table functions that accept the schema as a named `structure = ...` argument.
constexpr std::string_view table_functions_with_named_structure_argument[]
{
    "file", "fileCluster",
    "url", "urlCluster",
    "hdfs", "hdfsCluster",
    "s3", "s3Cluster", "gcs", "oss", "cosn",
    "azureBlobStorage", "azureBlobStorageCluster",
    "iceberg", "icebergCluster", "icebergS3", "icebergS3Cluster", "icebergAzure", "icebergAzureCluster",
    "icebergHDFS", "icebergHDFSCluster", "icebergLocal", "icebergLocalCluster",
    "deltaLake", "deltaLakeCluster", "deltaLakeS3", "deltaLakeS3Cluster", "deltaLakeAzure", "deltaLakeAzureCluster",
    "deltaLakeLocal",
    "hudi", "hudiCluster",
    "paimon", "paimonCluster", "paimonS3", "paimonS3Cluster", "paimonAzure", "paimonAzureCluster",
    "paimonHDFS", "paimonHDFSCluster", "paimonLocal",
    "mongodb", "elasticsearch",
};

bool tableFunctionHasNamedStructureArgument(std::string_view name)
{
    return std::ranges::any_of(
        table_functions_with_named_structure_argument,
        [&](std::string_view candidate) { return equalsCaseInsensitiveString(name, candidate); });
}

/// Return the structure argument of a table function, if this overload has one.
///
/// This must follow the individual table-function signatures. In particular, a string which happens to look like
/// a columns list is still data for `format(format, data)`, and must not be rewritten.
std::vector<ASTPtr *> getTableFunctionStructureArguments(ASTFunction & table_function)
{
    if (!table_function.arguments)
        return {};

    auto & arguments = table_function.arguments->children;
    const auto argument_at = [&arguments](size_t index) -> ASTPtr * { return index < arguments.size() ? &arguments[index] : nullptr; };

    /// Only the table functions that take `key = value` arguments have a named schema argument: the file-like and
    /// object-storage families (named collection overrides and key-value arguments), `mongodb` and `elasticsearch`.
    /// Everywhere else an argument of the form `structure = ...` is an ordinary comparison, such as a row of `values`,
    /// the limit of `numbers` or a `String` parameter of a parameterized view that refers to something named
    /// `structure`, and it is data, not a schema. So the named form is recognized by an explicit list of table
    /// functions, never for an unknown name.
    if (tableFunctionHasNamedStructureArgument(table_function.name))
    {
        /// Named arguments override a positional structure slot. This also covers the object-storage table-function
        /// family, whose positional signatures differ according to credentials, but all share `structure = ...`.
        for (auto & argument : arguments)
        {
            auto * equals = argument->as<ASTFunction>();
            if (!equals || !equalsCaseInsensitiveString(equals->name, "equals") || !equals->arguments
                || equals->arguments->children.size() != 2)
                continue;

            const auto * name = equals->arguments->children[0]->as<ASTIdentifier>();
            if (name && equalsCaseInsensitiveString(name->name(), "structure"))
                return {&equals->arguments->children[1]};
        }
    }

    const auto all_columns_list_arguments = [&arguments](size_t begin)
    {
        std::vector<ASTPtr *> result;
        if (arguments.size() <= begin)
            return result;
        result.reserve(arguments.size() - begin);
        for (size_t index = begin; index < arguments.size(); ++index)
            result.push_back(&arguments[index]);
        return result;
    };

    /// `azureBlobStorage` has several positional overloads. The structure, when present, is always
    /// the final argument of the corresponding overload; other trailing strings can be credentials,
    /// a format, or a compression method and must stay unchanged. As in the parser (see
    /// `TableFunctionObjectStorage::parseArguments` and `AzureStorageParsedArguments::fromAST`), the `SETTINGS` clause,
    /// the first `extra_credentials(...)` and the trailing key-value arguments, such as `partition_strategy = 'hive'`,
    /// do not take a positional slot.
    const auto azure_structure_argument = [&arguments](size_t first_argument) -> std::vector<ASTPtr *>
    {
        std::vector<ASTPtr *> positional_arguments;
        bool seen_settings = false;
        bool seen_extra_credentials = false;
        for (size_t index = first_argument; index < arguments.size(); ++index)
        {
            if (!seen_settings && arguments[index]->as<ASTSetQuery>())
            {
                seen_settings = true;
                continue;
            }
            if (const auto * function = arguments[index]->as<ASTFunction>();
                !seen_extra_credentials && function && function->name == "extra_credentials")
            {
                seen_extra_credentials = true;
                continue;
            }
            positional_arguments.push_back(&arguments[index]);
        }
        while (!positional_arguments.empty() && isKeyValueArgument(**positional_arguments.back()))
            positional_arguments.pop_back();

        switch (positional_arguments.size())
        {
            case 4:
            case 6:
            case 7:
            case 8:
            case 9:
            case 10:
                return {positional_arguments.back()};
            default:
                return {};
        }
    };

    if (equalsCaseInsensitiveString(table_function.name, "format"))
        return arguments.size() == 3 ? std::vector{argument_at(1)} : std::vector<ASTPtr *>{};
    if (equalsCaseInsensitiveString(table_function.name, "generateRandom") || equalsCaseInsensitiveString(table_function.name, "input")
        || equalsCaseInsensitiveString(table_function.name, "null"))
        return {argument_at(0)};
    /// `values` treats its first argument as a schema only when it is already a string literal
    /// (see `TableFunctionValues::parseArguments`); otherwise it is the first row. Folding a constant string
    /// expression there would change which overload the persisted query uses, so only a literal is rewritten.
    if (equalsCaseInsensitiveString(table_function.name, "values"))
        return (arguments.size() > 1 && arguments[0]->as<ASTLiteral>()) ? std::vector{argument_at(0)} : std::vector<ASTPtr *>{};
    if (equalsCaseInsensitiveString(table_function.name, "file") || equalsCaseInsensitiveString(table_function.name, "url")
        || equalsCaseInsensitiveString(table_function.name, "s3") || equalsCaseInsensitiveString(table_function.name, "gcs")
        || equalsCaseInsensitiveString(table_function.name, "oss") || equalsCaseInsensitiveString(table_function.name, "cosn")
        || equalsCaseInsensitiveString(table_function.name, "hdfs")
        || equalsCaseInsensitiveString(table_function.name, "executable") || equalsCaseInsensitiveString(table_function.name, "paimon")
        || equalsCaseInsensitiveString(table_function.name, "paimonS3") || equalsCaseInsensitiveString(table_function.name, "deltaLake")
        || equalsCaseInsensitiveString(table_function.name, "deltaLakeS3") || equalsCaseInsensitiveString(table_function.name, "hudi")
        || equalsCaseInsensitiveString(table_function.name, "iceberg") || equalsCaseInsensitiveString(table_function.name, "icebergS3")
        || equalsCaseInsensitiveString(table_function.name, "icebergHDFS") || equalsCaseInsensitiveString(table_function.name, "paimonHDFS")
        || equalsCaseInsensitiveString(table_function.name, "icebergLocal")
        || equalsCaseInsensitiveString(table_function.name, "deltaLakeLocal")
        || equalsCaseInsensitiveString(table_function.name, "paimonLocal"))
        return all_columns_list_arguments(2);
    /// The Azure data-lake table functions reuse the positional signatures of `azureBlobStorage`, where argument 2
    /// is the blob path, not the structure.
    if (equalsCaseInsensitiveString(table_function.name, "azureBlobStorage")
        || equalsCaseInsensitiveString(table_function.name, "icebergAzure")
        || equalsCaseInsensitiveString(table_function.name, "deltaLakeAzure")
        || equalsCaseInsensitiveString(table_function.name, "paimonAzure"))
        return azure_structure_argument(0);
    if (equalsCaseInsensitiveString(table_function.name, "fileCluster") || equalsCaseInsensitiveString(table_function.name, "urlCluster")
        || equalsCaseInsensitiveString(table_function.name, "hdfsCluster") || equalsCaseInsensitiveString(table_function.name, "s3Cluster")
        || equalsCaseInsensitiveString(table_function.name, "paimonCluster")
        || equalsCaseInsensitiveString(table_function.name, "paimonS3Cluster")
        || equalsCaseInsensitiveString(table_function.name, "deltaLakeCluster")
        || equalsCaseInsensitiveString(table_function.name, "deltaLakeS3Cluster")
        || equalsCaseInsensitiveString(table_function.name, "hudiCluster")
        || equalsCaseInsensitiveString(table_function.name, "icebergCluster")
        || equalsCaseInsensitiveString(table_function.name, "icebergS3Cluster")
        || equalsCaseInsensitiveString(table_function.name, "icebergHDFSCluster")
        || equalsCaseInsensitiveString(table_function.name, "paimonHDFSCluster")
        || equalsCaseInsensitiveString(table_function.name, "icebergLocalCluster"))
        return all_columns_list_arguments(3);
    if (equalsCaseInsensitiveString(table_function.name, "azureBlobStorageCluster")
        || equalsCaseInsensitiveString(table_function.name, "icebergAzureCluster")
        || equalsCaseInsensitiveString(table_function.name, "deltaLakeAzureCluster")
        || equalsCaseInsensitiveString(table_function.name, "paimonAzureCluster"))
        return azure_structure_argument(1);
    if (equalsCaseInsensitiveString(table_function.name, "mongodb"))
        return arguments.size() == 3 || arguments.size() == 4 ? std::vector{argument_at(2)}
            : arguments.size() >= 6 && arguments.size() <= 8  ? std::vector{argument_at(5)}
                                                               : std::vector<ASTPtr *>{};
    if (equalsCaseInsensitiveString(table_function.name, "redis"))
        return {argument_at(2)};
    /// As in `TableFunctionYTsaurus::parseArguments`, the first `SETTINGS` clause does not take a positional slot.
    if (equalsCaseInsensitiveString(table_function.name, "ytsaurus"))
    {
        std::vector<ASTPtr *> positional_arguments;
        bool seen_settings = false;
        for (auto & argument : arguments)
        {
            if (!seen_settings && argument->as<ASTSetQuery>())
            {
                seen_settings = true;
                continue;
            }
            positional_arguments.push_back(&argument);
        }
        if (positional_arguments.size() == 2 || positional_arguments.size() == 4)
            return {positional_arguments.back()};
        return {};
    }
    if (equalsCaseInsensitiveString(table_function.name, "hive"))
        return {argument_at(3)};

    return {};
}

/// Fold every argument of the function into a string, recursively. Fails when any argument is not a
/// constant string expression this folder understands.
bool foldFunctionArgumentsToStrings(ASTFunction & function, std::vector<String> & values, const LambdaNames * lambda_names)
{
    values.clear();
    values.reserve(function.arguments->children.size());
    for (auto & child : function.arguments->children)
    {
        /// An alias inside the folded expression can be referenced elsewhere in the query, and the folded literal
        /// cannot keep it.
        if (!child->tryGetAlias().empty() || !foldConstantStringExpression(child, lambda_names))
            return false;
        const auto * literal = child->as<ASTLiteral>();
        if (literal->value.getType() != Field::Types::String)
            return false;
        values.push_back(literal->value.safeGet<String>());
    }
    return true;
}

/// Mirrors `replaceOne` / `replaceAll`: non-overlapping occurrences are replaced left to right, and an
/// empty pattern leaves the haystack unchanged (see `ReplaceStringImpl::vectorConstantConstant`).
String replaceSubstring(const String & haystack, const String & needle, const String & replacement, bool replace_all)
{
    if (needle.empty())
        return haystack;

    String result;
    size_t pos = 0;
    while (true)
    {
        const size_t match = haystack.find(needle, pos);
        if (match == String::npos)
            break;
        result.append(haystack, pos, match - pos);
        result += replacement;
        pos = match + needle.size();
        if (!replace_all)
            break;
    }
    result.append(haystack, pos, String::npos);
    return result;
}

/** Materialize the subset of constant expressions accepted as type-name and structure carriers before freezing
  * their type. The carriers are evaluated as constant expressions later, so a persisted `concat('id ', 'UUID')`
  * must become a literal now.
  *
  * The fold is a whitelist of deterministic string functions whose byte-level runtime semantics are mirrored
  * here exactly: this runs during query normalization, where the expression evaluator (and the `Context` it
  * needs) is not available. An expression outside the whitelist is left alone, and the carrier is then not
  * materialized - the same as for any other dynamically built type name, which the setting deliberately does
  * not chase.
  *
  * The alias of the folded expression is kept on the resulting literal. An expression with an alias nested inside it
  * is not folded, because that alias can be referenced elsewhere in the query.
  *
  * The callers fold a copy of the argument and replace the original only when they rewrite the folded literal, so that
  * an expression without a bare `UUID` is left as written.
  */
bool foldConstantStringExpression(ASTPtr & argument, const LambdaNames * lambda_names)
{
    if (argument->as<ASTLiteral>())
        return true;

    const auto make_literal = [&](String value)
    {
        auto literal = make_intrusive<ASTLiteral>(Field(std::move(value)));
        literal->setAlias(argument->tryGetAlias());
        argument = std::move(literal);
    };

    auto * function = argument->as<ASTFunction>();
    if (!function || !function->arguments || function->parameters)
        return false;

    /// A lambda declared with the same name takes precedence over the function (see `collectLambdaNames`).
    if (lambda_names && lambda_names->contains(function->name))
        return false;

    const auto is = [&](std::string_view name) { return equalsCaseInsensitiveString(function->name, name); };

    std::vector<String> values;

    if (is("concat"))
    {
        if (!foldFunctionArgumentsToStrings(*function, values, lambda_names) || values.empty())
            return false;
        String result;
        for (const auto & value : values)
            result += value;
        make_literal(std::move(result));
        return true;
    }

    if (is("replaceOne") || is("replaceAll") || is("replace"))
    {
        if (!foldFunctionArgumentsToStrings(*function, values, lambda_names) || values.size() != 3)
            return false;
        make_literal(replaceSubstring(values[0], values[1], values[2], !is("replaceOne")));
        return true;
    }

    /// The ASCII-only case flips; `upperUTF8` / `lowerUTF8` are deliberately absent.
    if (is("upper") || is("ucase") || is("lower") || is("lcase"))
    {
        if (!foldFunctionArgumentsToStrings(*function, values, lambda_names) || values.size() != 1)
            return false;
        const bool to_upper = is("upper") || is("ucase");
        for (auto & c : values[0])
        {
            if (to_upper && c >= 'a' && c <= 'z')
                c = static_cast<char>(c - 'a' + 'A');
            else if (!to_upper && c >= 'A' && c <= 'Z')
                c = static_cast<char>(c - 'A' + 'a');
        }
        make_literal(std::move(values[0]));
        return true;
    }

    return false;
}

/** Rewrite the schema string of a table function in a persisted definition.
  */
bool substituteBareUUIDInTableFunction(ASTFunction & table_function, std::string_view replacement, const LambdaNames * lambda_names)
{
    bool substituted = false;
    for (auto * structure_argument : getTableFunctionStructureArguments(table_function))
    {
        if (!structure_argument)
            continue;
        /// Fold a copy, so that an argument is replaced by a literal only when the schema in it is rewritten.
        ASTPtr folded_structure_argument = (*structure_argument)->clone();
        if (foldConstantStringExpression(folded_structure_argument, lambda_names)
            && substituteBareUUIDInColumnsListLiteral(*folded_structure_argument->as<ASTLiteral>(), replacement))
        {
            *structure_argument = std::move(folded_structure_argument);
            substituted = true;
        }
    }
    return substituted;
}

bool substituteBareUUIDInColumnsListLiteralArgument(ASTFunction & function, std::string_view replacement, const LambdaNames * lambda_names)
{
    if (!function.arguments)
        return false;

    auto & arguments = function.arguments->children;
    for (const auto & candidate : columns_list_arguments)
    {
        if (!equalsCaseInsensitiveString(function.name, candidate.function_name))
            continue;
        if (candidate.argument_index >= arguments.size())
            return false;
        /// Fold a copy, so that the argument is replaced by a literal only when the schema in it is rewritten.
        ASTPtr folded_argument = arguments[candidate.argument_index]->clone();
        if (!foldConstantStringExpression(folded_argument, lambda_names)
            || !substituteBareUUIDInColumnsListLiteral(*folded_argument->as<ASTLiteral>(), replacement))
            return false;
        arguments[candidate.argument_index] = std::move(folded_argument);
        return true;
    }

    return false;
}

/** The index of the positional argument of a table function that can itself be a table function, e.g. `loop(url(...))`,
  * `viewIfPermitted(SELECT ... ELSE url(...))` or `remote('addresses', url(...))`. Other arguments of these table
  * functions and the arguments of all other table functions are scalar, and a scalar function among them can share its
  * name with a table function (the string formatting `format(pattern, ...)` in
  * `mongodb('host', 'db', format('{} {}', 'id UUID', 'x'), ...)` or in the sharding key of `remote`), so it must not
  * be treated as one.
  */
std::optional<size_t> getTableFunctionArgumentIndex(const ASTFunction & function)
{
    /// `loop(database, table)` takes a scalar database name, only `loop(table_function(...))` takes a table function.
    if (equalsCaseInsensitiveString(function.name, "loop"))
    {
        if (function.arguments && function.arguments->children.size() == 1)
            return 0;
        return std::nullopt;
    }
    for (const auto * name : {"viewIfPermitted", "remote", "remoteSecure", "cluster", "clusterAllReplicas"})
        if (equalsCaseInsensitiveString(function.name, name))
            return 1;
    return std::nullopt;
}

/// The value of the named argument `database = table_function(...)` of `remote(named_collection, database = url(...))`,
/// or `nullptr` if `argument` is not such a named argument. Other named arguments (such as `sharding_key`) are scalar.
const ASTPtr * getNamedTableFunctionArgument(const ASTPtr & argument)
{
    const auto * equals = argument->as<ASTFunction>();
    if (!equals || equals->name != "equals" || !equals->arguments || equals->arguments->children.size() != 2)
        return nullptr;
    const auto * name = equals->arguments->children[0]->as<ASTIdentifier>();
    if (!name || (name->name() != "database" && name->name() != "db"))
        return nullptr;
    return &equals->arguments->children[1];
}

/** Rewrite bare `UUID` type names in a persisted definition.
  *
  * `in_table_function_position` tells whether `ast` is (or is nested inside the arguments of) a table function.
  * The schema-string rewrite must only be applied there: several table functions share their name with a regular
  * scalar function, most notably `format`, which is both `format(format_name, structure, data)` and the string
  * formatting function `format(pattern, ...)`. Rewriting by name alone would corrupt the data argument of a
  * persisted `SELECT format('{} {}', 'id UUID', 'x')`.
  *
  * `replacement` is the explicit type name a bare `UUID` is rewritten to: `UUID2` to materialize
  * `uuid_type_version = 2`, or `UUID1` to pin the historical type.
  */
/// Aliases of identifiers, as in `WITH f AS g`: alias -> name of the identifier.
using IdentifierAliases = std::vector<std::pair<String, String>>;

void collectLambdaNamesImpl(const IAST & ast, LambdaNames & lambda_names, IdentifierAliases & identifier_aliases)
{
    if (const auto * function = ast.as<ASTFunction>(); function && function->name == "lambda")
    {
        if (auto alias = function->tryGetAlias(); !alias.empty())
            lambda_names.insert(std::move(alias));

        /// A formal parameter of a lambda can be bound to a lambda, as in `(f -> f('UUID'))(x -> x)`, and a call
        /// of the parameter then takes precedence over a function of the same name.
        if (function->arguments && !function->arguments->children.empty())
        {
            if (const auto * parameters = function->arguments->children[0]->as<ASTFunction>(); parameters && parameters->arguments)
            {
                for (const auto & parameter : parameters->arguments->children)
                    if (const auto * parameter_identifier = parameter->as<ASTIdentifier>())
                        lambda_names.insert(parameter_identifier->name());
            }
        }
    }
    else if (const auto * identifier = ast.as<ASTIdentifier>())
    {
        if (auto alias = identifier->tryGetAlias(); !alias.empty())
            identifier_aliases.emplace_back(std::move(alias), identifier->name());
    }

    /// The same nodes owning expressions outside of `children` as in `substituteBareUUIDInPlace`.
    if (const auto * ttl_element = ast.as<ASTTTLElement>())
    {
        for (const auto & expression : ttl_element->group_by_key)
            if (expression)
                collectLambdaNamesImpl(*expression, lambda_names, identifier_aliases);
        for (const auto & assignment : ttl_element->group_by_assignments)
            if (assignment)
                collectLambdaNamesImpl(*assignment, lambda_names, identifier_aliases);
    }
    else if (const auto * apply_transformer = ast.as<ASTColumnsApplyTransformer>())
    {
        if (apply_transformer->parameters)
            collectLambdaNamesImpl(*apply_transformer->parameters, lambda_names, identifier_aliases);
        if (apply_transformer->lambda)
            collectLambdaNamesImpl(*apply_transformer->lambda, lambda_names, identifier_aliases);
    }

    for (const auto & child : ast.children)
        if (child)
            collectLambdaNamesImpl(*child, lambda_names, identifier_aliases);
}

}

/// A call `f('UUID')` of such a name passes an ordinary string, not a type name.
void collectLambdaNames(const IAST & ast, std::unordered_set<String> & lambda_names)
{
    IdentifierAliases identifier_aliases;
    collectLambdaNamesImpl(ast, lambda_names, identifier_aliases);

    /// Each iteration adds at least one name, so this ends even for a cycle of aliases.
    bool added = true;
    while (added)
    {
        added = false;
        for (const auto & [alias, name] : identifier_aliases)
            if (lambda_names.contains(name) && lambda_names.insert(alias).second)
                added = true;
    }
}

namespace
{

/// `lambda_names` are the names of the lambdas declared in the whole definition (see `collectLambdaNames`). A call of
/// such a name is not considered a call of a function with a type name argument. This is conservative: the scope of
/// the lambda is not taken into account.
bool substituteBareUUIDInPlace(IAST & ast, bool in_table_function_position, std::string_view replacement, const LambdaNames * lambda_names)
{
    bool substituted = false;

    if (auto * data_type = ast.as<ASTDataType>(); data_type && isBareUUIDTypeName(data_type->name))
    {
        data_type->name = String(replacement);
        substituted = true;
    }

    /// The declared type of a query parameter is stored as a string. In a parameterized view, the parameters are
    /// substituted only when the view is used, and the type is then resolved from the stored definition.
    if (auto * query_parameter = ast.as<ASTQueryParameter>())
        substituted |= substituteBareUUIDInTypeNameString(query_parameter->type, replacement);

    /// Some nodes own expressions that are not stored in `children`.
    if (auto * ttl_element = ast.as<ASTTTLElement>())
    {
        for (const auto & expression : ttl_element->group_by_key)
            if (expression)
                substituted |= substituteBareUUIDInPlace(*expression, false, replacement, lambda_names);
        for (const auto & assignment : ttl_element->group_by_assignments)
            if (assignment)
                substituted |= substituteBareUUIDInPlace(*assignment, false, replacement, lambda_names);
    }
    else if (auto * apply_transformer = ast.as<ASTColumnsApplyTransformer>())
    {
        if (apply_transformer->parameters)
            substituted |= substituteBareUUIDInPlace(*apply_transformer->parameters, false, replacement, lambda_names);
        if (apply_transformer->lambda)
            substituted |= substituteBareUUIDInPlace(*apply_transformer->lambda, false, replacement, lambda_names);
    }

    auto * function = ast.as<ASTFunction>();
    if (function && !(lambda_names && lambda_names->contains(function->name)))
    {
        substituted |= substituteBareUUIDInTypeNameLiteral(*function, replacement, lambda_names);
        substituted |= substituteBareUUIDInColumnsListLiteralArgument(*function, replacement, lambda_names);
        if (in_table_function_position)
            substituted |= substituteBareUUIDInTableFunction(*function, replacement, lambda_names);
    }

    /// A table function is recognized by its position rather than by its name, so that the schema string of any
    /// table function is frozen, including ones added later.
    const IAST * table_function_child = nullptr;
    if (const auto * table_expression = ast.as<ASTTableExpression>())
        table_function_child = table_expression->table_function.get();
    else if (const auto * create = ast.as<ASTCreateQuery>())
        table_function_child = create->as_table_function;
    else if (const auto * storage = ast.as<ASTStorage>(); storage && storage->engine
             && (equalsCaseInsensitiveString(storage->engine->name, "Remote")
                 || equalsCaseInsensitiveString(storage->engine->name, "RemoteSecure")))
        /// The `Remote` and `RemoteSecure` engines take the arguments of the `remote` table function, including a
        /// nested table function (`ENGINE = Remote('addresses', url(...))`), so the engine is in the same position.
        table_function_child = storage->engine;

    /// A table function nested in a wrapper (for example, `loop(url(...))`) does not have a dedicated
    /// table-expression node of its own, so only the argument of a wrapper that can be a table function keeps the
    /// position (including the named argument `remote(collection, database = url(...))`). Other arguments of a
    /// wrapper and arguments of any other function, including scalar functions nested in table function arguments,
    /// do not.
    std::optional<size_t> table_function_argument_index;
    if (in_table_function_position && function && function->arguments)
        table_function_argument_index = getTableFunctionArgumentIndex(*function);

    for (const auto & child : ast.children)
    {
        if (!child)
            continue;

        if (!table_function_argument_index || child != function->arguments)
        {
            substituted |= substituteBareUUIDInPlace(*child, child.get() == table_function_child, replacement, lambda_names);
            continue;
        }

        const auto & arguments = function->arguments->children;
        for (size_t i = 0; i < arguments.size(); ++i)
        {
            if (!arguments[i])
                continue;

            if (const auto * value = getNamedTableFunctionArgument(arguments[i]))
            {
                const auto & equals_arguments = arguments[i]->as<ASTFunction &>().arguments->children;
                substituted |= substituteBareUUIDInPlace(*equals_arguments[0], false, replacement, lambda_names);
                substituted |= substituteBareUUIDInPlace(**value, true, replacement, lambda_names);
            }
            else
            {
                substituted |= substituteBareUUIDInPlace(*arguments[i], i == *table_function_argument_index, replacement, lambda_names);
            }
        }
    }

    return substituted;
}

}

ASTPtr applyUUIDTypeVersion(const ASTPtr & type_ast, UInt64 uuid_type_version)
{
    if (uuid_type_version != 2 || !type_ast)
        return type_ast;

    auto cloned = type_ast->clone();
    LambdaNames lambda_names;
    collectLambdaNames(*cloned, lambda_names);
    if (substituteBareUUIDInPlace(*cloned, false, "UUID2", &lambda_names))
        return cloned;
    return type_ast;
}

bool applyUUIDTypeVersionInPlace(IAST & ast, UInt64 uuid_type_version)
{
    if (uuid_type_version != 2)
        return false;

    LambdaNames lambda_names;
    collectLambdaNames(ast, lambda_names);
    return substituteBareUUIDInPlace(ast, false, "UUID2", &lambda_names);
}

bool applyUUIDTypeVersionInPlace(IAST & ast, UInt64 uuid_type_version, const LambdaNames & outer_lambda_names)
{
    if (uuid_type_version != 2)
        return false;

    LambdaNames lambda_names = outer_lambda_names;
    collectLambdaNames(ast, lambda_names);
    return substituteBareUUIDInPlace(ast, false, "UUID2", &lambda_names);
}

bool pinHistoricalUUIDTypeNamesInPlace(IAST & ast)
{
    LambdaNames lambda_names;
    collectLambdaNames(ast, lambda_names);
    return substituteBareUUIDInPlace(ast, false, "UUID1", &lambda_names);
}

String ASTDataType::getID(char delim) const
{
    return "DataType" + (delim + name);
}

ASTPtr ASTDataType::clone() const
{
    auto res = make_intrusive<ASTDataType>(*this);
    const auto & arguments = getArguments();
    res->children.clear();

    if (arguments)
        res->children.push_back(arguments->clone());

    return res;
}

ASTPtr ASTDataType::getArguments() const
{
    if (!children.empty())
        return children[0];
    return nullptr;
}

void ASTDataType::writeJSON(WriteBuffer & out) const
{
    JSONObjectWriter w(out, "DataType");
    w.writeString("name", name);
    if (auto args = getArguments())
        w.writeChild("arguments", args);
}

void ASTDataType::readJSON(const Poco::JSON::Object & json)
{
    JSONObjectReader r(json);

    name = r.getString("name");
    if (name.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Empty 'name' for ASTDataType");

    /// `arguments` is the `ASTExpressionList` produced by `ParserDataType`. `formatImpl` only prints
    /// the `(...)` when this child has its own `children`, so a non-list node here would be silently
    /// dropped (e.g. `Nullable(UInt8)` formatting as bare `Nullable`). Reject it at the JSON boundary.
    auto args = r.readChildOfType<ASTExpressionList>("arguments");
    if (args)
        children.push_back(args);
}

void ASTDataType::resetArguments()
{
    children.clear();
}

void ASTDataType::updateTreeHashImpl(SipHash & hash_state, bool) const
{
    hash_state.update(name.size());
    hash_state.update(name);
    /// Children are hashed automatically.
}

void ASTDataType::formatImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState & state, FormatStateStacked frame) const
{
    ostr << name;

    const auto & arguments = getArguments();
    if (arguments && !arguments->children.empty())
    {
        ostr << '(';

        if (!settings.one_line && settings.print_pretty_type_names && name == "Tuple")
        {
            ++frame.indent;
            std::string indent_str = settings.one_line ? "" : "\n" + std::string(4 * frame.indent, ' ');
            for (size_t i = 0, size = arguments->children.size(); i < size; ++i)
            {
                if (i != 0)
                    ostr << ',';
                ostr << indent_str;
                arguments->children[i]->format(ostr, settings, state, frame);
            }
        }
        else
        {
            frame.expression_list_prepend_whitespace = false;
            arguments->format(ostr, settings, state, frame);
        }

        ostr << ')';
    }
}

}
