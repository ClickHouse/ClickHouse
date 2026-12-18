#include <Parsers/ASTCreateWasmFunctionQuery.h>

#include <Parsers/ASTDataType.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTJSONHelpers.h>
#include <Parsers/ASTJSONReadHelpers.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTNameTypePair.h>

#include <Common/quoteString.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <Functions/UserDefined/UserDefinedWebAssembly.h>
#include <IO/Operators.h>
#include <Parsers/ASTSetQuery.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

String ASTCreateWasmFunctionQuery::getID(char delim) const
{
    return fmt::format("CreateWasmFunctionQuery{}{}", delim, getIdentifierName(function_name_ast));
}

ASTPtr ASTCreateWasmFunctionQuery::clone() const
{
    auto res = make_intrusive<ASTCreateWasmFunctionQuery>(*this);
    res->children.clear();

    res->setName(function_name_ast->clone());
    res->setArguments(arguments_ast->clone());
    if (state_type_ast)
        res->setStateType(state_type_ast->clone());
    if (result_type_ast)
        res->setReturnType(result_type_ast->clone());
    res->setModuleName(module_name_ast->clone());
    if (source_function_name_ast)
        res->setSourceFunctionName(source_function_name_ast->clone());
    if (module_hash_ast)
        res->setModuleHash(module_hash_ast->clone());
    if (abi_ast)
        res->setAbi(abi_ast->clone());

    return res;
}

void ASTCreateWasmFunctionQuery::formatImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState & state, FormatStateStacked frame) const
{

    ostr << "CREATE ";

    if (or_replace)
        ostr << "OR REPLACE ";

    if (is_aggregate)
        ostr << "AGGREGATE ";

    ostr << "FUNCTION ";

    if (if_not_exists)
        ostr << "IF NOT EXISTS ";


    if (function_name_ast)
        function_name_ast->format(ostr, settings, state, frame);

    formatOnCluster(ostr, settings);

    ostr << " LANGUAGE WASM";

    if (arguments_ast)
    {
        ostr << " ARGUMENTS " << "(";
        arguments_ast->format(ostr, settings, state, frame);
        ostr << ")";
    }

    if (state_type_ast)
    {
        ostr << " STATE ";
        state_type_ast->format(ostr, settings, state, frame);
    }

    if (result_type_ast)
    {
        ostr << " RETURNS ";
        result_type_ast->format(ostr, settings, state, frame);
    }

    if (module_name_ast)
    {
        ostr << " FROM ";
        module_name_ast->format(ostr, settings, state, frame);

        if (source_function_name_ast)
        {
            ostr << " :: ";
            source_function_name_ast->format(ostr, settings, state, frame);
        }
    }

    if (abi_ast)
    {
        ostr << " ABI ";
        abi_ast->format(ostr, settings, state, frame);
    }

    if (is_deterministic)
        ostr << " DETERMINISTIC";

    if (module_hash_ast)
    {
        ostr << " SHA256_HASH ";
        module_hash_ast->format(ostr, settings, state, frame);
    }

    if (!function_settings.empty())
    {
        ostr << " SETTINGS ";

        auto settings_changes_ast = make_intrusive<ASTSetQuery>();
        settings_changes_ast->changes = function_settings;
        settings_changes_ast->is_standalone = false;
        settings_changes_ast->format(ostr, settings, state, frame);
    }
}

String ASTCreateWasmFunctionQuery::getFunctionName() const
{
    return getIdentifierName(function_name_ast);
}

static String getAstAsStringLiteral(const ASTPtr & ast)
{
    if (const auto * literal = typeid_cast<const ASTLiteral *>(ast.get()))
        return literal->value.safeGet<String>();
    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected ASTLiteral, got '{}'", ast->formatForErrorMessage());
}

void ASTCreateWasmFunctionQuery::setModuleHash(String hash_str)
{
    module_hash_ast = make_intrusive<ASTLiteral>(hash_str);
}

void ASTCreateWasmFunctionQuery::writeJSON(WriteBuffer & out) const
{
    JSONObjectWriter w(out, "CreateWasmFunctionQuery");

    w.writeBool("or_replace", or_replace);
    w.writeBool("if_not_exists", if_not_exists);
    w.writeBool("is_deterministic", is_deterministic);
    w.writeBool("is_aggregate", is_aggregate);

    if (!cluster.empty())
        w.writeString("cluster", cluster);

    w.writeChild("function_name", function_name_ast);
    w.writeChild("arguments", arguments_ast);
    w.writeChild("state_type", state_type_ast);
    w.writeChild("result_type", result_type_ast);
    w.writeChild("module_name", module_name_ast);
    w.writeChild("source_function_name", source_function_name_ast);
    w.writeChild("module_hash", module_hash_ast);
    w.writeChild("abi", abi_ast);

    if (!function_settings.empty())
    {
        w.writeKey("function_settings");
        auto & o = w.getOut();
        const auto & fs = w.getFormatSettings();
        o << '[';
        for (size_t i = 0; i < function_settings.size(); ++i)
        {
            if (i > 0) o << ',';
            o << "{\"name\":";
            writeJSONString(function_settings[i].name, o, fs);
            w.writeFieldValue("value", function_settings[i].value);
            o << '}';
        }
        o << ']';
    }
}

void ASTCreateWasmFunctionQuery::readJSON(const Poco::JSON::Object & json)
{
    JSONObjectReader r(json);

    or_replace = r.getBool("or_replace");
    if_not_exists = r.getBool("if_not_exists");
    is_deterministic = r.getBool("is_deterministic");
    is_aggregate = r.getBool("is_aggregate");
    cluster = r.getString("cluster");

    children.clear();
    function_name_ast = nullptr;
    arguments_ast = nullptr;
    state_type_ast = nullptr;
    result_type_ast = nullptr;
    module_name_ast = nullptr;
    module_hash_ast = nullptr;
    source_function_name_ast = nullptr;
    abi_ast = nullptr;
    function_settings.clear();

    /// All of these are parser-owned child shapes and are downcast to concrete types during
    /// `validateAndGetDefinition`/formatting: `function_name`/`abi` via `getIdentifierName`
    /// (must be `ASTIdentifier`), `arguments` is iterated as an `ASTExpressionList` of argument
    /// types, and the module fields are read with `getAstAsStringLiteral` (must be string
    /// `ASTLiteral`s). Restore them with concrete type checks so malformed `clickhouse_json`
    /// cannot build a parser-impossible AST that silently changes semantics (e.g. an `arguments`
    /// `Identifier` formatting as `ARGUMENTS (x)` but contributing zero argument types) or reaches
    /// an `UNEXPECTED_AST_STRUCTURE`/`Field`-cast path later. `result_type` is parser-produced only
    /// through `ParserDataType`, whose top-level node is always a data type (`ASTDataType` or a
    /// subclass), so a non-type subtree there is rejected as well instead of surviving until
    /// `validateAndGetDefinition` or formatting a parser-impossible `RETURNS` clause.
    auto read_string_literal = [&](const char * key) -> ASTPtr
    {
        ASTPtr ast = r.readChildOfType<ASTLiteral>(key);
        if (ast && ast->as<ASTLiteral &>().value.getType() != Field::Types::String)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "'{}' must be a string literal for `CreateWasmFunctionQuery` during AST JSON deserialization", key);
        return ast;
    };

    if (auto ast = r.readChildOfType<ASTIdentifier>("function_name"))
        setName(std::move(ast));
    else
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Missing 'function_name' for `CreateWasmFunctionQuery` during AST JSON deserialization");
    if (auto ast = r.readChildOfType<ASTExpressionList>("arguments"))
    {
        /// `ParserCreateFunctionQuery` builds `ARGUMENTS (...)` from `ParserNameTypePairList` or
        /// `ParserTypeList` (or leaves it empty), so every child is either an `ASTNameTypePair` or a
        /// data-type node, and the two shapes never mix within one list. Reject anything else here
        /// so a foreign child cannot format as parser-impossible SQL (`ARGUMENTS (1)`) or reach
        /// `DataTypeFactory::get` in `validateAndGetDefinition` as `UNEXPECTED_AST_STRUCTURE`.
        bool has_name_type_pair = false;
        bool has_bare_type = false;
        for (const auto & argument : ast->children)
        {
            if (argument->as<ASTNameTypePair>())
                has_name_type_pair = true;
            else if (dynamic_cast<const ASTDataType *>(argument.get()))
                has_bare_type = true;
            else
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Each 'arguments' child must be a name-type pair or a data type for `CreateWasmFunctionQuery` during AST JSON deserialization");
        }
        if (has_name_type_pair && has_bare_type)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "'arguments' cannot mix name-type pairs and bare data types for `CreateWasmFunctionQuery` during AST JSON deserialization");
        setArguments(std::move(ast));
    }
    else
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Missing 'arguments' for `CreateWasmFunctionQuery` during AST JSON deserialization");
    if (auto ast = r.readChild("state_type"))
    {
        /// The parser accepts a `STATE` clause only in `CREATE AGGREGATE FUNCTION`.
        if (!is_aggregate || !dynamic_cast<const ASTDataType *>(ast.get()))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "'state_type' must be a data type of an aggregate function for `CreateWasmFunctionQuery` during AST JSON deserialization");
        setStateType(std::move(ast));
    }
    if (auto ast = r.readChild("result_type"))
    {
        if (!dynamic_cast<const ASTDataType *>(ast.get()))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "'result_type' must be a data type for `CreateWasmFunctionQuery` during AST JSON deserialization");
        setReturnType(std::move(ast));
    }
    else if (!state_type_ast)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Missing 'result_type' for `CreateWasmFunctionQuery` during AST JSON deserialization");
    if (auto ast = read_string_literal("module_name"))
        setModuleName(std::move(ast));
    else
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Missing 'module_name' for `CreateWasmFunctionQuery` during AST JSON deserialization");
    if (auto ast = read_string_literal("source_function_name"))
        setSourceFunctionName(std::move(ast));
    if (auto ast = read_string_literal("module_hash"))
        setModuleHash(std::move(ast));
    if (auto ast = r.readChildOfType<ASTIdentifier>("abi"))
        setAbi(std::move(ast));

    if (r.has("function_settings"))
    {
        auto arr = r.getArray("function_settings");
        if (!arr)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "'function_settings' is not an array during AST JSON deserialization");
        for (unsigned int i = 0; i < arr->size(); ++i)
        {
            auto change_obj = arr->getObject(i);
            if (!change_obj)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Null element at index {} in 'function_settings' array during AST JSON deserialization", i);
            SettingChange change;
            /// Read the name strictly so a non-string value is rejected with `BAD_ARGUMENTS`
            /// instead of being coerced into a setting name.
            JSONObjectReader change_reader(*change_obj);
            change.name = change_reader.getString("name");
            auto value_obj = change_obj->getObject("value");
            if (!value_obj)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Missing 'value' at index {} in 'function_settings' array during AST JSON deserialization", i);
            change.value = JSONObjectReader::readFieldFromObject(*value_obj);
            function_settings.push_back(std::move(change));
        }
    }
}

namespace
{

/// A state value is copied between ClickHouse and the guest in each call, and later versions store it.
/// So only plain value types are allowed.
bool isAllowedAggregateStateType(const IDataType & type)
{
    const WhichDataType which(type);

    if (which.isNativeNumber() || which.isInt128() || which.isUInt128() || which.isInt256() || which.isUInt256()
        || which.isDecimal() || which.isStringOrFixedString() || which.isDateOrDate32OrTimeOrTime64OrDateTimeOrDateTime64()
        || which.isUUID() || which.isIPv4() || which.isIPv6() || which.isEnum())
        return true;

    if (const auto * nullable = typeid_cast<const DataTypeNullable *>(&type))
    {
        const auto & nested = *nullable->getNestedType();
        return !isArray(nested) && !isTuple(nested) && !isMap(nested) && isAllowedAggregateStateType(nested);
    }

    if (const auto * array = typeid_cast<const DataTypeArray *>(&type))
        return isAllowedAggregateStateType(*array->getNestedType());

    if (const auto * map = typeid_cast<const DataTypeMap *>(&type))
        return isAllowedAggregateStateType(*map->getKeyType()) && isAllowedAggregateStateType(*map->getValueType());

    if (const auto * tuple = typeid_cast<const DataTypeTuple *>(&type))
        return !tuple->getElements().empty() && std::ranges::all_of(tuple->getElements(), [](const auto & element) { return isAllowedAggregateStateType(*element); });

    return false;
}

void validateAggregateDefinition(const ASTCreateWasmFunctionQuery::Definition & info, bool has_abi_clause)
{
    if (has_abi_clause && info.abi_version != WasmAbiVersion::BufferedV1)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "WebAssembly aggregate function '{}' supports only ABI BUFFERED_V1, got {}", info.function_name, toString(info.abi_version));

    if (!isAllowedAggregateStateType(*info.state_type))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Type {} cannot be the state of WebAssembly aggregate function '{}'. Allowed types: numbers, Bool, String, FixedString, "
            "date and time types, Decimal, UUID, IPv4, IPv6, Enum, and Array, Tuple, Map and Nullable of them",
            info.state_type->getName(), info.function_name);

    /// The guest gets the number of rows of a group from the argument arrays.
    if (info.argument_types.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "WebAssembly aggregate function '{}' must have at least one argument", info.function_name);

    for (size_t i = 0; i < info.argument_types.size(); ++i)
    {
        /// The aggregate function factory removes `Nullable` and `LowCardinality` from the arguments.
        if (info.argument_types[i]->isNullable() || info.argument_types[i]->lowCardinality())
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Argument {} of WebAssembly aggregate function '{}' has type {}. Nullable and LowCardinality arguments are not allowed, "
                "declare the nested type: rows with NULL are skipped",
                i + 1, info.function_name, info.argument_types[i]->getName());

        if (info.argument_names[i] == "state")
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Argument of WebAssembly aggregate function '{}' cannot have the name `state`: it is the name of the state column",
                info.function_name);
    }
}

}

ASTCreateWasmFunctionQuery::Definition ASTCreateWasmFunctionQuery::validateAndGetDefinition() const
{
    ASTCreateWasmFunctionQuery::Definition info;

    info.function_name = getFunctionName();

    const auto & data_type_factory = DataTypeFactory::instance();
    for (const auto & argument_type : arguments_ast->children)
    {
        const auto * name_type_pair = argument_type->as<ASTNameTypePair>();
        if (name_type_pair)
        {
            info.argument_names.push_back(name_type_pair->name);
            info.argument_types.push_back(data_type_factory.get(name_type_pair->type));
        }
        else
        {
            info.argument_names.push_back("");
            info.argument_types.push_back(data_type_factory.get(argument_type));
        }
    }

    info.is_aggregate = is_aggregate;
    if (is_aggregate)
    {
        /// The default state is opaque bytes. The guest owns their format.
        info.state_type = state_type_ast ? data_type_factory.get(state_type_ast) : std::make_shared<DataTypeString>();
        info.has_finalize = result_type_ast != nullptr;
        info.result_type = result_type_ast ? data_type_factory.get(result_type_ast) : info.state_type;
        info.abi_version = WasmAbiVersion::BufferedV1;
    }
    else
    {
        info.result_type = data_type_factory.get(result_type_ast);
    }

    info.module_name = getAstAsStringLiteral(module_name_ast);
    if (module_hash_ast)
        info.module_hash = getAstAsStringLiteral(module_hash_ast);

    if (source_function_name_ast)
        info.source_function_name = getAstAsStringLiteral(source_function_name_ast);

    if (abi_ast)
    {
        String abi_name = getIdentifierName(abi_ast);
        info.abi_version = getWasmAbiFromString(abi_name);
    }

    info.is_deterministic = is_deterministic;

    for (const auto & setting : function_settings)
        info.settings.trySet(setting.name, setting.value);

    if (is_aggregate)
        validateAggregateDefinition(info, abi_ast != nullptr);

    return info;
}

}
