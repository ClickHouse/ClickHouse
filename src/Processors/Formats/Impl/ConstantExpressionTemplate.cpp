#include <Columns/ColumnConst.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnsNumber.h>
#include <Common/SipHash.h>
#include <Core/BlockMissingValues.h>
#include <Formats/FormatSettings.h>
#include <Formats/ParseError.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/FieldToDataType.h>
#include <Functions/FunctionFactory.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionFactory.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionVisitor.h>
#include <Interpreters/ExecuteScalarSubqueriesVisitor.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/PreparedSets.h>
#include <Interpreters/ReplaceQueryParameterVisitor.h>
#include <Interpreters/TreeOptimizer.h>
#include <Interpreters/Context.h>
#include <Interpreters/convertFieldToType.h>
#include <Interpreters/castColumn.h>
#include <Interpreters/misc.h>
#include <Interpreters/substituteLambdaAliases.h>
#include <IO/Operators.h>
#include <IO/ReadHelpers.h>
#include <DataTypes/Serializations/ISerialization.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTQueryParameter.h>
#include <Parsers/CommonParsers.h>
#include <Planner/AnalyzeExpression.h>
#include <Processors/Formats/Impl/ConstantExpressionTemplate.h>
#include <Parsers/ExpressionElementParsers.h>
#include <boost/functional/hash.hpp>
#include <base/sanitizer_defs.h>


namespace DB
{
namespace Setting
{
    extern const SettingsBool enable_named_columns_in_function_tuple;
    extern const SettingsUInt64 max_expanded_ast_elements;
    extern const SettingsBool prefer_column_name_to_alias;
    extern const SettingsUInt64 max_parser_backtracks;
    extern const SettingsUInt64 max_parser_depth;
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int SYNTAX_ERROR;
    extern const int BAD_ARGUMENTS;
}

/// Extract token info from the original AST before cloning.
/// Traverses AST in DFS order and collects LiteralTokenInfo for each literal from the token_map.
static void extractLiteralTokensImpl(
    const ASTPtr & ast, const LiteralTokenMap & token_map, VectorWithMemoryTracking<std::optional<LiteralTokenInfo>> & result, ContextPtr context)
{
    if (auto * literal = ast->as<ASTLiteral>())
    {
        /// Null and Bool literals are never recorded by the parser, so always push nullopt.
        Field::Types::Which field_type = literal->value.getType();
        if (field_type == Field::Types::Null || field_type == Field::Types::Bool)
        {
            result.push_back(std::nullopt);
            return;
        }

        /// Only literals actually tokenized from the query carry valid token info. A literal
        /// synthesized by the parser (e.g. the Tuple/Array slow path, the EXTRACT arithmetic
        /// operands, casts) has the bit unset, so we must ignore any token_map entry it may have
        /// inherited from a freed, previously recorded literal that reused its address.
        if (!literal->hasTokenInfo())
        {
            result.push_back(std::nullopt);
            return;
        }

        if (const auto * token_info = token_map.find(literal))
            result.push_back(*token_info);
        else
            result.push_back(std::nullopt);
        return;
    }

    if (auto * func = ast->as<ASTFunction>())
    {
        if (func->name == "lambda")
            return;

        if (func->name.starts_with("toInterval"))
            return;

        FunctionOverloadResolverPtr builder = FunctionFactory::instance().get(func->name, context);
        ColumnNumbers dont_visit_children = builder->getArgumentsThatAreAlwaysConstant();

        if (func->arguments)
        {
            for (size_t i = 0; i < func->arguments->children.size(); ++i)
            {
                if (std::find(dont_visit_children.begin(), dont_visit_children.end(), i) == dont_visit_children.end())
                    extractLiteralTokensImpl(func->arguments->children[i], token_map, result, context);
            }
        }
        return;
    }
}

static VectorWithMemoryTracking<std::optional<LiteralTokenInfo>> extractLiteralTokens(
    const ASTPtr & ast, const LiteralTokenMap & token_map, ContextPtr context)
{
    VectorWithMemoryTracking<std::optional<LiteralTokenInfo>> result;
    extractLiteralTokensImpl(ast, token_map, result, context);
    return result;
}


struct SpecialParserType
{
    SpecialParserType() = default;
    explicit SpecialParserType(Field::Types::Which main_type_) : main_type(main_type_) {}

    Field::Types::Which main_type = Field::Types::String;
    bool is_nullable = false;
    bool is_array = false;
    bool is_tuple = false;
    bool is_map = false;
    /// Type and nullability
    VectorWithMemoryTracking<std::pair<Field::Types::Which, bool>> nested_types;

    [[nodiscard]] bool useDefaultParser() const
    {
        return main_type == Field::Types::String || (!nested_types.empty()
            && std::all_of(
                nested_types.begin(),
                nested_types.end(),
                [](const auto & type) { return type.first == Field::Types::String; }));
    }
};

struct LiteralInfo
{
    using ASTLiteralPtr = boost::intrusive_ptr<ASTLiteral>;
    LiteralInfo(const ASTLiteralPtr & literal_, const String & column_name_, bool force_nullable_, const LiteralTokenInfo & token_info_)
            : literal(literal_), dummy_column_name(column_name_), force_nullable(force_nullable_), token_info(token_info_) { }
    ASTLiteralPtr literal;
    String dummy_column_name;
    /// Make column nullable even if expression type is not.
    /// (for literals in functions like ifNull and assumeNotNul, which never return NULL even for NULL arguments)
    bool force_nullable;
    /// Position in query string for sorting and template construction
    LiteralTokenInfo token_info;

    DataTypePtr type;
    SpecialParserType special_parser;
};

static void fillLiteralInfo(DataTypes & nested_types, LiteralInfo & info)
{
    size_t elements_num = nested_types.size();
    info.special_parser.nested_types.reserve(elements_num);

    for (auto & nested_type : nested_types)
    {
        /// It can be Array(Nullable(nested_type)) or Tuple(..., Nullable(nested_type), ...)
        bool is_nullable = false;
        if (const auto * nullable = dynamic_cast<const DataTypeNullable *>(nested_type.get()))
        {
            nested_type = nullable->getNestedType();
            is_nullable = true;
        }

        WhichDataType type_info{nested_type};
        Field::Types::Which field_type = {};

        if (isBool(nested_type))
        {
            field_type = Field::Types::Bool;
        }
        /// Promote integers to 64 bit types
        else if (type_info.isNativeUInt())
        {
            nested_type = make_intrusive<DataTypeUInt64>();
            field_type = Field::Types::UInt64;
        }
        else if (type_info.isNativeInt())
        {
            nested_type = make_intrusive<DataTypeInt64>();
            field_type = Field::Types::Int64;
        }
        else if (type_info.isFloat64())
        {
            field_type = Field::Types::Float64;
        }
        else if (type_info.isString())
        {
            field_type = Field::Types::String;
        }
        else if (type_info.isArray())
        {
            field_type = Field::Types::Array;
        }
        else if (type_info.isTuple())
        {
            field_type = Field::Types::Tuple;
        }
        else if (type_info.isMap())
        {
            field_type = Field::Types::Map;
        }
        else
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected literal type inside Array: {}. It's a bug",
                            nested_type->getName());

        if (is_nullable)
            nested_type = make_intrusive<DataTypeNullable>(nested_type);

        info.special_parser.nested_types.emplace_back(field_type, is_nullable);
    }
}

/// Extracts ASTLiterals from expression, replaces them with ASTIdentifiers where needed
/// and deduces data types for dummy columns by field type of literal
class ReplaceLiteralsVisitor
{
public:
    LiteralsInfo replaced_literals;
    ContextPtr context;
    const VectorWithMemoryTracking<std::optional<LiteralTokenInfo>> & token_info_vec;
    size_t token_info_index = 0;
    /// Inside the set of `IN` (an enumeration of values) the literals are not replaced.
    bool inside_set_of_in = false;

    ReplaceLiteralsVisitor(ContextPtr context_, const VectorWithMemoryTracking<std::optional<LiteralTokenInfo>> & token_info_vec_)
        : context(context_), token_info_vec(token_info_vec_) { }

    void visit(ASTPtr & ast, bool force_nullable)
    {
        if (visitIfLiteral(ast, force_nullable))
            return;
        if (auto * function = ast->as<ASTFunction>())
            visit(*function, force_nullable);
        else if (ast->as<ASTQueryParameter>())
            return;
        else if (ast->as<ASTIdentifier>())
            throw DB::Exception(ErrorCodes::SYNTAX_ERROR, "Identifier in constant expression");
        else
            throw DB::Exception(ErrorCodes::SYNTAX_ERROR, "Syntax error in constant expression");
    }

private:
    void visitChildren(
        ASTPtr & ast, const ColumnNumbers & dont_visit_children, const VectorWithMemoryTracking<char> & force_nullable, bool is_in)
    {
        for (size_t i = 0; i < ast->children.size(); ++i)
        {
            if (std::find(dont_visit_children.begin(), dont_visit_children.end(), i) != dont_visit_children.end())
                continue;

            /// The set of `IN` is a constant: `x IN (1, 2)` has another meaning than `x IN (column)`, so its literals are not replaced.
            bool was_inside_set_of_in = std::exchange(inside_set_of_in, inside_set_of_in || (is_in && i == 1));
            visit(ast->children[i], force_nullable[i]);
            inside_set_of_in = was_inside_set_of_in;
        }
    }

    void visit(ASTFunction & function, bool force_nullable)
    {
        if (function.name == "lambda")
            return;

        /// Parsing of INTERVALs is quite hacky. Expressions are rewritten during parsing like this:
        /// "now() + interval 1 day" -> "now() + toIntervalDay(1)"
        /// "select now() + INTERVAL '1 day 1 hour 1 minute'" -> "now() + (toIntervalDay(1), toIntervalHour(1), toIntervalMinute(1))"
        /// so the AST is completely different from the original expression .
        /// Avoid extracting these literals and simply compare tokens. It makes the template less flexible but much simpler.
        if (function.name.starts_with("toInterval"))
            return;

        FunctionOverloadResolverPtr builder = FunctionFactory::instance().get(function.name, context);
        /// Do not replace literals which must be constant
        ColumnNumbers dont_visit_children = builder->getArgumentsThatAreAlwaysConstant();
        /// Allow nullable arguments if function never returns NULL
        ColumnNumbers can_always_be_nullable = builder->getArgumentsThatDontImplyNullableReturnType(function.arguments->children.size());

        VectorWithMemoryTracking<char> force_nullable_arguments(function.arguments->children.size(), force_nullable);
        for (auto & idx : can_always_be_nullable)
            if (idx < force_nullable_arguments.size())
                force_nullable_arguments[idx] = true;

        /// Only an enumeration of values (`x IN (1, 2)`, `x IN [1, 2]`) is a constant set. Any other function on the right of
        /// `IN` (`x IN range(3)`) is calculated as an array, and its literals can become placeholders.
        bool was_inside_set_of_in = std::exchange(inside_set_of_in, inside_set_of_in && (function.name == "tuple" || function.name == "array"));
        visitChildren(function.arguments, dont_visit_children, force_nullable_arguments, functionIsInOrGlobalInOperator(function.name));
        inside_set_of_in = was_inside_set_of_in;
    }

    bool visitIfLiteral(ASTPtr & ast, bool force_nullable)
    {
        auto literal = boost::dynamic_pointer_cast<ASTLiteral>(ast);
        if (!literal)
            return false;

        /// Get token info for this literal from pre-extracted vector (by DFS index)
        chassert(token_info_index < token_info_vec.size());
        auto token_info = token_info_vec[token_info_index];
        ++token_info_index;

        /// Skip Null and Bool literals - they are never recorded by the parser,
        /// but might have stale token info due to memory address reuse.
        /// Also skip if token_info is nullopt (literal wasn't recorded).
        Field::Types::Which field_type = literal->value.getType();
        if (field_type == Field::Types::Null || field_type == Field::Types::Bool)
            return true;

        if (token_info.has_value())
        {
            /// Do not replace empty array and array of NULLs
            if (literal->value.getType() == Field::Types::Array)
            {
                const Array & array = literal->value.safeGet<Array>();
                auto not_null = std::find_if_not(array.begin(), array.end(), [](const auto & elem) { return elem.isNull(); });
                if (not_null == array.end())
                    return true;
            }
            else if (literal->value.getType() == Field::Types::Map)
            {
                const Map & map = literal->value.safeGet<Map>();
                if (map.size() % 2)
                    return false;
            }
            else if (literal->value.getType() == Field::Types::Tuple)
            {
                const Tuple & tuple = literal->value.safeGet<Tuple>();

                for (const auto & value : tuple)
                    if (value.isNull())
                        return true;
            }

            /// A literal of the set of `IN` that would become a placeholder makes no template, as before the analyzer
            /// was used for it, and the rows are calculated one by one. Keeping the literals of the set in the template
            /// would change the result of the expression: the other literals become placeholders of wider types
            /// (`bitNot(0)` is `UInt64` there, and `UInt8` otherwise). The literals that are never replaced (an array
            /// of only `NULL`, a tuple with `NULL`) keep the template, as before.
            if (inside_set_of_in)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                                "The set of IN is not supported in a template of a constant expression, the rows are calculated one by one");

            /// When generating placeholder names, ensure that we use names
            /// requiring quotes to be valid identifiers. This prevents the
            /// tuple() function from generating named tuples. Otherwise,
            /// inserting named tuples with different names into another named
            /// tuple will result in only default values being inserted.
            String column_name = "-dummy-" + std::to_string(replaced_literals.size());
            replaced_literals.emplace_back(literal, column_name, force_nullable, *token_info);
            setDataType(replaced_literals.back());
            ast = make_intrusive<ASTIdentifier>(column_name);
        }
        return true;
    }

    static void setDataType(LiteralInfo & info)
    {
        /// Type (Field::Types:Which) of literal in AST can be:
        /// 1. simple literal type: String, UInt64, Int64, Float64, Null
        /// 2. complex literal type: Array or Tuple of simple literals
        /// 3. Array or Tuple of complex literals
        /// Null and empty Array literals are considered as tokens, because template with Nullable(Nothing) or Array(Nothing) is useless.

        Field::Types::Which field_type = info.literal->value.getType();

        /// We have to use ParserNumber instead of type->deserializeAsTextQuoted() for arithmetic types
        /// to check actual type of literal and avoid possible overflow and precision issues.
        info.special_parser = SpecialParserType(field_type);

        /// Do not use 8, 16 and 32 bit types, so template will match all integers
        if (field_type == Field::Types::UInt64)
            info.type = make_intrusive<DataTypeUInt64>();
        else if (field_type == Field::Types::Int64)
            info.type = make_intrusive<DataTypeInt64>();
        else if (field_type == Field::Types::Float64)
            info.type = make_intrusive<DataTypeFloat64>();
        else if (field_type == Field::Types::String)
            info.type = make_intrusive<DataTypeString>();
        else if (field_type == Field::Types::Array)
        {
            info.special_parser.is_array = true;
            info.type = applyVisitor(FieldToDataType(), info.literal->value);
            DataTypes nested_types = { assert_cast<const DataTypeArray &>(*info.type).getNestedType() };
            fillLiteralInfo(nested_types, info);
            info.type = make_intrusive<DataTypeArray>(nested_types[0]);
        }
        else if (field_type == Field::Types::Tuple)
        {
            info.special_parser.is_tuple = true;
            info.type = applyVisitor(FieldToDataType(), info.literal->value);
            auto nested_types = assert_cast<const DataTypeTuple &>(*info.type).getElements();
            fillLiteralInfo(nested_types, info);
            info.type = make_intrusive<DataTypeTuple>(nested_types);
        }
        else if (field_type == Field::Types::Map)
        {
            info.special_parser.is_map = true;

            info.type = applyVisitor(FieldToDataType(), info.literal->value);
            auto nested_types = assert_cast<const DataTypeMap &>(*info.type).getKeyValueTypes();
            fillLiteralInfo(nested_types, info);
            info.type = make_intrusive<DataTypeMap>(nested_types);
        }
        else
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Unexpected literal type {}",
                info.literal->value.getTypeName());

        /// Allow literal to be NULL, if result column has nullable type or if function never returns NULL
        if (info.force_nullable && info.type->canBeInsideNullable())
        {
            info.type = makeNullable(info.type);
            info.special_parser.is_nullable = true;
        }
    }
};


/// With `enable_named_columns_in_function_tuple`, an alias of an argument of `tuple` names the element of the tuple, and `CAST`
/// to the type of the column matches the elements of a named tuple by name. But the elements are inserted by position, whatever
/// the aliases are, as when a row is calculated without a template. An argument inside `identity` gives no name to the element,
/// while its alias stays visible to the rest of the expression.
///
/// `identity` is not calculated at the analysis, so inside an argument that must be a constant (`inside_always_constant_argument`)
/// the aliased argument is put inside `tupleElement(tuple(argument), 1)` instead: it gives no name to the element either, and it is
/// folded into a constant.
///
/// `formatRow` names the fields of the row by the names of the tuples in its arguments (`names_reach_format_row`), so the
/// tuples whose names reach the formatted row through other tuples, arrays and maps keep them. A tuple under any other
/// function, e.g. `CAST`, gives no names to its elements, because they are not seen in the row, but would match by name.
static void wrapAliasedArgumentsOfTupleIntoIdentity(
    ASTPtr & ast, const ContextPtr & context, bool inside_always_constant_argument, bool names_reach_format_row)
{
    auto * function = ast->as<ASTFunction>();
    if (!function || !function->arguments)
        return;

    auto & arguments = function->arguments->children;

    bool is_format_row = function->name == "formatRow" || function->name == "formatRowNoNewline";
    bool is_tuple = function->name == "tuple";
    bool passes_names_to_format_row = is_format_row
        || (names_reach_format_row && (is_tuple || function->name == "array" || function->name == "map"));

    ColumnNumbers always_constant_arguments;
    if (auto resolver = FunctionFactory::instance().tryGet(function->name, context))
        always_constant_arguments = resolver->getArgumentsThatAreAlwaysConstant();

    bool is_lambda = isASTLambdaFunction(*function);
    bool is_in = functionIsInOrGlobalInOperator(function->name);
    for (size_t i = 0; i < arguments.size(); ++i)
    {
        /// The parameters of a lambda are not expressions, and the set of `IN` is a constant, in which the names mean nothing.
        if ((is_lambda && i == 0) || (is_in && i == 1))
            continue;
        bool is_always_constant
            = std::find(always_constant_arguments.begin(), always_constant_arguments.end(), i) != always_constant_arguments.end();
        wrapAliasedArgumentsOfTupleIntoIdentity(
            arguments[i], context, inside_always_constant_argument || is_always_constant, passes_names_to_format_row);
    }

    if (is_tuple && !names_reach_format_row)
    {
        for (auto & argument : arguments)
        {
            if (argument->tryGetAlias().empty())
                continue;
            if (inside_always_constant_argument)
                argument = makeASTFunction("tupleElement", makeASTFunction("tuple", std::move(argument)), make_intrusive<ASTLiteral>(UInt64(1)));
            else
                argument = makeASTFunction("identity", std::move(argument));
        }
    }
}


/// Expression template is a sequence of tokens and data types of literals.
/// E.g. template of "position('some string', 'other string') != 0" is
/// ["position", "(", DataTypeString, ",", DataTypeString, ")", "!=", DataTypeUInt64]
ConstantExpressionTemplate::TemplateStructure::TemplateStructure(LiteralsInfo & replaced_literals, TokenIterator expression_begin, TokenIterator expression_end,
                                                                 ASTPtr & expression, const IDataType & result_type, bool null_as_default_, ContextPtr context)
{
    null_as_default = null_as_default_;

    ::sort(replaced_literals.begin(), replaced_literals.end(), [](const LiteralInfo & a, const LiteralInfo & b)
    {
        return a.token_info.begin < b.token_info.begin;
    });

    /// Make sequence of tokens and determine IDataType by Field::Types:Which for each literal.
    token_after_literal_idx.reserve(replaced_literals.size());
    special_parser.resize(replaced_literals.size());
    serializations.resize(replaced_literals.size());

    TokenIterator prev_end = expression_begin;
    for (size_t i = 0; i < replaced_literals.size(); ++i)
    {
        const LiteralInfo & info = replaced_literals[i];
        while (prev_end->begin < info.token_info.begin)
        {
            tokens.emplace_back(prev_end->begin, prev_end->size());
            ++prev_end;
        }
        token_after_literal_idx.push_back(tokens.size());

        special_parser[i] = info.special_parser;

        literals.insert({nullptr, info.type, info.dummy_column_name});

        /// Skip past the literal tokens
        while (prev_end < expression_end && prev_end->begin < info.token_info.end)
            ++prev_end;

        serializations[i] = info.type->getDefaultSerialization();
    }

    while (prev_end < expression_end)
    {
        tokens.emplace_back(prev_end->begin, prev_end->size());
        ++prev_end;
    }

    /// The literals in the bodies of lambdas are not replaced, so a condition of `if` there can be a constant. Replace such an `if`
    /// by its branch, as `TreeRewriter` did before the template was analyzed: the analysis rejects e.g. a condition of type `Int8`.
    /// As in `TreeRewriter`, the SQL UDFs are inlined and the scalar subqueries are executed before, because the condition may come
    /// from them. The analysis below would do both anyway.
    if (!UserDefinedSQLFunctionFactory::instance().empty())
        UserDefinedSQLFunctionVisitor::visit(expression, context);
    {
        Scalars scalars;
        Scalars local_scalars;
        ExecuteScalarSubqueriesVisitor::Data scalar_subqueries_data{
            WithContext{context}, /*subquery_depth=*/ 0, scalars, local_scalars, /*only_analyze=*/ false,
            /*is_create_parameterized_view=*/ false, /*replace_only_to_literals=*/ true, /*max_literal_size=*/ std::nullopt};
        ExecuteScalarSubqueriesVisitor(scalar_subqueries_data).visit(expression);
    }
    /// `TreeRewriter` also substituted the aliases defined in the bodies of lambdas outside them, where the analysis does not see them,
    /// and resolved a compound alias (`c.x`) by its full name, while the analysis looks up only its first part.
    const auto & settings = context->getSettingsRef();
    renameCompoundAliases(
        expression, literals.getNamesAndTypesList(), "__values_compound_alias_", settings[Setting::prefer_column_name_to_alias]);
    substituteLambdaAliases(
        expression, settings[Setting::max_expanded_ast_elements], literals.getNamesAndTypesList(), settings[Setting::prefer_column_name_to_alias]);
    TreeOptimizer::foldIfWithConstantCondition(expression);

    /// After the `if` is replaced: the branch with an alias may become an argument of a tuple.
    if (context->getSettingsRef()[Setting::enable_named_columns_in_function_tuple])
        wrapAliasedArgumentsOfTupleIntoIdentity(expression, context, /*inside_always_constant_argument=*/ false, /*names_reach_format_row=*/ false);

    addNodesToCastResult(result_type, expression, null_as_default);

    /// The result column has the name of the expression as it is passed to the analysis.
    result_column_name = expression->getColumnName();
    /// The sets of `IN` subqueries are left unbuilt to be rejected below, as without a template the row is
    /// evaluated as a single expression, which does not allow them.
    std::vector<FutureSetFromSubqueryPtr> unbuilt_subquery_sets; // STYLE_CHECK_ALLOW_STD_CONTAINERS: the type of the out-parameter of `analyzeExpressionToActionsDAG`
    auto actions_dag = analyzeExpressionToActionsDAG(
        expression, literals.getNamesAndTypesList(), context,
        /* add_aliases */ false, /* project_result */ true, /* build_subquery_sets */ false, &unbuilt_subquery_sets);
    actions_on_literals = std::make_shared<ExpressionActions>(
        std::move(actions_dag), ExpressionActionsSettings(context, CompileExpressions::no), /* project_inputs */ false);
    if (actions_on_literals->hasArrayJoin())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "Array joins are not allowed in constant expressions for IN, VALUES, LIMIT and similar sections.");

    /// `evaluateAll` executes the actions directly, so the sets of `IN` subqueries are never built.
    if (!unbuilt_subquery_sets.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "Subqueries are not allowed in constant expressions for IN, VALUES, LIMIT and similar sections.");

}

String ConstantExpressionTemplate::TemplateStructure::dumpTemplate() const
{
    WriteBufferFromOwnString res;

    size_t cur_column = 0;
    size_t cur_token = 0;
    size_t num_columns = literals.columns();
    while (cur_column < num_columns)
    {
        size_t skip_tokens_until = token_after_literal_idx[cur_column];
        while (cur_token < skip_tokens_until)
        {
            res << quote << tokens[cur_token] << ", ";
            ++cur_token;
        }

        const DataTypePtr & type = literals.getByPosition(cur_column).type;
        res << type->getName() << ", ";
        ++cur_column;
    }

    while (cur_token < tokens.size())
    {
        res << quote << tokens[cur_token] << ", ";
        ++cur_token;
    }

    res << "eof";
    return res.str();
}

UInt64 ConstantExpressionTemplate::TemplateStructure::getTemplateHash(const ASTPtr & expression,
                                                                      const LiteralsInfo & replaced_literals,
                                                                      const DataTypePtr & result_column_type,
                                                                      bool null_as_default,
                                                                      const String & salt)
{
    /// TODO distinguish expressions with the same AST and different tokens (e.g. "CAST(expr, 'Type')" and "CAST(expr AS Type)")
    SipHash hash_state;
    hash_state.update(result_column_type->getName());

    expression->updateTreeHash(hash_state, /*ignore_aliases=*/ true);

    for (const auto & info : replaced_literals)
        hash_state.update(info.type->getName());
    hash_state.update(null_as_default);

    /// Allows distinguish expression in the last column in Values format
    hash_state.update(salt);

    return hash_state.get64();
}


ConstantExpressionTemplate::TemplateStructurePtr
ConstantExpressionTemplate::Cache::getFromCacheOrConstruct(const DataTypePtr & result_column_type,
                                                           bool null_as_default,
                                                           TokenIterator expression_begin,
                                                           TokenIterator expression_end,
                                                           const ASTPtr & expression_,
                                                           const LiteralTokenMap & token_map,
                                                           ContextPtr context,
                                                           bool * found_in_cache,
                                                           const String & salt)
{
    TemplateStructurePtr res;
    /// Extract token info from original AST before cloning.
    /// The token_map keys are pointers to original AST nodes, so we must
    /// extract the info before cloning to ensure the pointers match.
    auto token_info_vec = extractLiteralTokens(expression_, token_map, context);
    ASTPtr expression = expression_->clone();
    ReplaceLiteralsVisitor visitor(context, token_info_vec);
    visitor.visit(expression, result_column_type->isNullable() || null_as_default);
    ReplaceQueryParameterVisitor param_visitor(context->getQueryParameters());
    param_visitor.visit(expression);
    const bool insert_default_for_null = null_as_default && !canContainNull(*result_column_type);

    UInt64 template_hash = TemplateStructure::getTemplateHash(expression, visitor.replaced_literals, result_column_type, insert_default_for_null, salt);
    auto iter = cache.find(template_hash);
    if (iter == cache.end())
    {
        if (max_size <= cache.size())
            cache.clear();
        auto new_structure = std::make_shared<TemplateStructure>(visitor.replaced_literals, expression_begin, expression_end,
                                                                 expression, *result_column_type, insert_default_for_null, context);
        new_structure->hash = template_hash;
        res = std::move(new_structure);
        cache.insert({template_hash, res});
        if (found_in_cache)
            *found_in_cache = false;
    }
    else
    {
        /// FIXME process collisions correctly
        res = iter->second;
        if (found_in_cache)
            *found_in_cache = true;
    }

    return res;
}

bool ConstantExpressionTemplate::Cache::contains(const ConstantExpressionTemplate & expression_template) const
{
    auto it = cache.find(expression_template.structure->hash);
    return it != cache.end() && it->second == expression_template.structure;
}

bool ConstantExpressionTemplate::parseExpression(
    ReadBuffer & istr, const TokenIterator & token_iterator, const FormatSettings & format_settings, const Settings & settings,
    bool match_fresh_deduction)
{
    size_t cur_column = 0;
    try
    {
        if (tryParseExpression(istr, token_iterator, format_settings, cur_column, settings, match_fresh_deduction))
        {
            ++rows_count;
            return true;
        }
    }
    catch (DB::Exception & e)
    {
        for (size_t i = 0; i < cur_column; ++i)
            columns[i]->popBack(1);

        if (!isParseError(e.code()))
            throw;

        return false;
    }

    for (size_t i = 0; i < cur_column; ++i)
        columns[i]->popBack(1);
    return false;
}

bool ConstantExpressionTemplate::tryParseExpression(
    ReadBuffer & istr,
    const TokenIterator & token_iterator,
    const FormatSettings & format_settings,
    size_t & cur_column,
    const Settings & settings,
    bool match_fresh_deduction)
{
    /// A fresh deduction types a collection by its elements, which are checked only for numeric non-nullable ones.
    if (match_fresh_deduction
        && std::ranges::any_of(structure->special_parser, [](const SpecialParserType & parser)
        {
            bool is_collection = parser.is_array || parser.is_tuple || parser.is_map;
            return (is_collection && parser.useDefaultParser())
                || std::ranges::any_of(parser.nested_types, [](const auto & nested) { return nested.second; });
        }))
        return false;

    /// A fresh deduction reads the row with `Lexer`, so a token must be a whole lexed token, not a part of a comment or a word.
    TokenIterator lexed = token_iterator;
    auto check_token = [&](const String & token)
    {
        if (match_fresh_deduction)
        {
            while (lexed.isValid() && lexed->begin < istr.position())
                ++lexed;
            if (lexed->begin != istr.position() || lexed->size() != token.size())
                return false;
        }
        return checkString(token, istr);
    };

    size_t cur_token = 0;
    size_t num_columns = structure->literals.columns();
    while (cur_column < num_columns)
    {
        size_t skip_tokens_until = structure->token_after_literal_idx[cur_column];
        while (cur_token < skip_tokens_until)
        {
            /// TODO skip comments
            skipWhitespaceIfAny(istr);
            if (!check_token(structure->tokens[cur_token]))
                return false;
            ++cur_token;
        }
        skipWhitespaceIfAny(istr);

        /// A fresh deduction keeps `NULL` as a token.
        if (match_fresh_deduction && istr.available() >= 4 && 0 == strncasecmp(istr.position(), "NULL", 4))
            return false;

        const DataTypePtr & type = structure->literals.getByPosition(cur_column).type;
        if (format_settings.values.accurate_types_of_literals && !structure->special_parser[cur_column].useDefaultParser())
        {
            if (!parseLiteralAndAssertType(istr, token_iterator, type.get(), cur_column, settings, match_fresh_deduction, lexed))
                return false;
        }
        else
            structure->serializations[cur_column]->deserializeTextQuoted(*columns[cur_column], istr, format_settings);

        ++cur_column;
    }
    while (cur_token < structure->tokens.size())
    {
        skipWhitespaceIfAny(istr);
        if (!check_token(structure->tokens[cur_token]))
            return false;
        ++cur_token;
    }

    return true;
}

NO_SANITIZE_UNSIGNED_OVERFLOW
bool ConstantExpressionTemplate::parseLiteralAndAssertType(
    ReadBuffer & istr, const TokenIterator & token_iterator, const IDataType * complex_type, size_t column_idx, const Settings & settings,
    bool match_fresh_deduction, TokenIterator & lexed)
{
    using Type = Field::Types::Which;

    /// TODO in case of type mismatch return some hints to deduce new template faster
    if (istr.eof())
        return false;

    SpecialParserType type_info = structure->special_parser[column_idx];

    /// If literal does not fit entirely in the buffer, parsing error will happen.
    /// However, it's possible to deduce new template (or use template from cache) after error like it was template mismatch.

    if (type_info.is_array || type_info.is_tuple || type_info.is_map)
    {
        ParserArrayOfLiterals parser_array;
        ParserTupleOfLiterals parser_tuple;

        IParser::Pos iterator(
            token_iterator, static_cast<unsigned>(settings[Setting::max_parser_depth]), static_cast<unsigned>(settings[Setting::max_parser_backtracks]));
        while (iterator->begin < istr.position())
            ++iterator;
        Expected expected;
        ASTPtr ast;
        if (!parser_array.parse(iterator, ast, expected) && !parser_tuple.parse(iterator, ast, expected))
            return false;

        istr.position() = const_cast<char *>(iterator->begin);

        const Field & collection = ast->as<ASTLiteral &>().value;
        auto collection_type = applyVisitor(FieldToDataType(), collection);

        DataTypes nested_types;
        if (type_info.is_array)
        {
            const auto * array_type = typeid_cast<const DataTypeArray *>(collection_type.get());
            if (!array_type)
                return false;
            nested_types = {array_type->getNestedType()};
        }
        else if (type_info.is_tuple)
        {
            const auto * tuple_type = typeid_cast<const DataTypeTuple *>(collection_type.get());
            if (!tuple_type)
                return false;
            nested_types = tuple_type->getElements();
        }
        else
        {
            const auto * map_type = typeid_cast<const DataTypeMap *>(collection_type.get());
            if (!map_type)
                return false;
            nested_types = map_type->getKeyValueTypes();
        }

        if (nested_types.size() != type_info.nested_types.size())
            return false;

        for (size_t i = 0; i < nested_types.size(); ++i)
        {
            const auto & [nested_field_type, is_nullable] = type_info.nested_types[i];
            if (is_nullable)
                if (const auto * nullable = dynamic_cast<const DataTypeNullable *>(nested_types[i].get()))
                    nested_types[i] = nullable->getNestedType();

            WhichDataType nested_type_info(nested_types[i]);
            bool is_bool = isBool(nested_types[i]);
            bool are_types_compatible =
                (is_bool && nested_field_type == Type::Bool) ||
                (!is_bool && nested_type_info.isNativeUInt() && nested_field_type == Type::UInt64) ||
                (nested_type_info.isNativeInt()  && nested_field_type == Type::Int64)  ||
                (nested_type_info.isFloat64()    && nested_field_type == Type::Float64);

            if (!are_types_compatible)
                return false;
        }

        Field array_same_types = convertFieldToType(collection, *complex_type, nullptr);
        columns[column_idx]->insert(array_same_types);
        return true;
    }

    Field number;
    if (type_info.is_nullable && 4 <= istr.available() && 0 == strncasecmp(istr.position(), "NULL", 4))
    {
        istr.position() += 4;
    }
    else
    {
        /// ParserNumber::parse(...) is about 20x slower than strtod(...)
        /// because of using ASTPtr, Expected and Tokens, which are not needed here.
        /// Parse numeric literal in the same way, as ParserNumber does, but use strtod and strtoull directly.
        bool negative = *istr.position() == '-';
        if (negative || *istr.position() == '+')
            ++istr.position();
        const char * number_begin = istr.position();

        static constexpr size_t MAX_LENGTH_OF_NUMBER = 319;
        char buf[MAX_LENGTH_OF_NUMBER + 1];
        size_t bytes_to_copy = std::min(istr.available(), MAX_LENGTH_OF_NUMBER);
        memcpy(buf, istr.position(), bytes_to_copy);
        buf[bytes_to_copy] = 0;

        const bool hex_like = bytes_to_copy >= 2 && buf[0] == '0' && (buf[1] == 'x' || buf[1] == 'X');

        char * pos_double = buf;
        errno = 0;
        Float64 float_value = std::strtod(buf, &pos_double);
        if (pos_double == buf || errno == ERANGE || float_value < 0)
            return false;

        if (negative)
            float_value = -float_value;

        char * pos_integer = buf;
        errno = 0;
        UInt64 uint_value = std::strtoull(buf, &pos_integer, hex_like ? 16 : 10);
        if (pos_integer == pos_double && errno != ERANGE && (!negative || uint_value <= (1ULL << 63)))
        {
            istr.position() += pos_integer - buf;
            /// `ParserNumber` reads `-0` as UInt64.
            if (negative && type_info.main_type == Type::Int64 && (uint_value != 0 || !match_fresh_deduction))
                number = static_cast<Int64>(-uint_value);
            else if (type_info.main_type == Type::UInt64 && (!negative || uint_value == 0))
                number = uint_value;
            else
                return false;
        }
        else if (type_info.main_type == Type::Float64)
        {
            istr.position() += pos_double - buf;
            number = float_value;
        }
        else
            return false;

        /// `ParserNumber` reads one token after the sign.
        if (match_fresh_deduction)
        {
            while (lexed.isValid() && lexed->begin < number_begin)
                ++lexed;
            if (lexed->end != istr.position())
                return false;
        }
    }

    columns[column_idx]->insert(number);
    return true;
}

ColumnPtr ConstantExpressionTemplate::evaluateAll(BlockMissingValues & nulls, size_t column_idx, const DataTypePtr & expected_type, size_t offset)
{
    Block evaluated = structure->literals.cloneWithColumns(std::move(columns));
    columns = structure->literals.cloneEmptyColumns();
    if (!structure->literals.columns())
        evaluated.insert({ColumnConst::create(ColumnUInt8::create(1, static_cast<UInt8>(0)), rows_count), make_intrusive<DataTypeUInt8>(), "_dummy"});
    structure->actions_on_literals->execute(evaluated);

    if (evaluated.empty() || evaluated.rows() != rows_count)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Number of rows mismatch after evaluation of batch of constant expressions: "
                        "got {} rows for {} expressions", evaluated.rows(), rows_count);

    if (!evaluated.has(structure->result_column_name))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot evaluate template {}, block structure:\n{}",
                        structure->result_column_name, evaluated.dumpStructure());

    rows_count = 0;
    auto res = evaluated.getByName(structure->result_column_name);
    res.column = res.column->convertToFullColumnIfConst();
    if (!structure->null_as_default)
        return castColumn(res, expected_type);

    /// Extract column with evaluated expression and mask for NULLs
    const auto & tuple = assert_cast<const ColumnTuple &>(*res.column);
    if (tuple.tupleSize() != 2)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Invalid tuple size, it'a a bug");
    const auto & is_null = assert_cast<const ColumnUInt8 &>(tuple.getColumn(1));

    for (size_t i = 0; i < is_null.size(); ++i)
        if (is_null.getUInt(i))
            nulls.setBit(column_idx, offset + i);

    res.column = tuple.getColumnPtr(0);
    res.type = assert_cast<const DataTypeTuple &>(*res.type).getElements()[0];
    return castColumn(res, expected_type);
}

void ConstantExpressionTemplate::TemplateStructure::addNodesToCastResult(const IDataType & result_column_type, ASTPtr & expr, bool null_as_default)
{
    /// Replace "expr" with "CAST(expr, 'TypeName')"
    /// or with "(if(isNull(_dummy_0 AS _expression), defaultValueOfTypeName('TypeName'), _CAST(_expression, 'TypeName')), isNull(_expression))" if null_as_default is true
    if (null_as_default)
    {
        expr->setAlias("_expression");

        auto is_null = makeASTFunction("isNull", make_intrusive<ASTIdentifier>("_expression"));
        is_null->setAlias("_is_expression_nullable");

        auto default_value = makeASTFunction("defaultValueOfTypeName", make_intrusive<ASTLiteral>(result_column_type.getName()));
        auto cast = makeASTFunction("_CAST", std::move(expr), make_intrusive<ASTLiteral>(result_column_type.getName()));

        auto cond = makeASTFunction("if", std::move(is_null), std::move(default_value), std::move(cast));
        expr = makeASTFunction("tuple", std::move(cond), make_intrusive<ASTIdentifier>("_is_expression_nullable"));
    }
    else
    {
        expr = makeASTFunction("_CAST", std::move(expr), make_intrusive<ASTLiteral>(result_column_type.getName()));
    }
}

}
