#include <Common/StringUtils.h>
#include <algorithm>
#include <string_view>

#include <Parsers/ASTFunction.h>
#include <Parsers/HiddenSecretsCollector.h>
#include <Parsers/ASTFormatting.h>
#include <Parsers/ASTJSONHelpers.h>
#include <Parsers/ASTJSONReadHelpers.h>


#include <Common/HiddenSecret.h>
#include <Common/quoteString.h>
#include <Common/checkStackSize.h>
#include <Common/FieldVisitorToString.h>
#include <Common/KnownObjectNames.h>
#include <Common/SipHash.h>
#include <IO/Operators.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Parsers/ASTAsterisk.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTOrderByElement.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSubquery.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/ASTWindowDefinition.h>
#include <Parsers/CommonParsers.h>
#include <Parsers/ExpressionListParsers.h>
#include <Parsers/FunctionSecretArgumentsFinderAST.h>
#include <Parsers/parseIntervalKind.h>
#include <Poco/String.h>
#include <Common/VectorWithMemoryTracking.h>


using namespace std::literals;


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int UNEXPECTED_AST_STRUCTURE;
    extern const int UNKNOWN_FUNCTION;
}


boost::intrusive_ptr<ASTFunction> makeASTLambda(const Strings & param_names, ASTPtr && body)
{
    auto tuple = makeASTFunction("tuple");
    auto & tuple_args = tuple->arguments->children;
    tuple_args.reserve(param_names.size());
    for (const auto & param_name : param_names)
        tuple_args.emplace_back(make_intrusive<ASTIdentifier>(param_name));
    return makeASTFunction("lambda", std::move(tuple), std::move(body));
}

boost::intrusive_ptr<ASTFunction> makeASTLambda(std::initializer_list<String> param_names, ASTPtr && body)
{
    return makeASTLambda(Strings{param_names}, std::move(body));
}


void ASTFunction::setNoEmptyArgs(bool value)
{
    flags<ASTFunctionFlags>().no_empty_args = value;
    /// Also clear the empty arguments node to keep formatting round-trip consistent:
    /// `MergeTree()` with noEmptyArgs formats as `MergeTree`, which re-parses without arguments.
    if (value && arguments && arguments->children.empty())
    {
        children.erase(std::remove(children.begin(), children.end(), arguments), children.end());
        arguments.reset();
    }
}


void ASTFunction::appendColumnNameImpl(WriteBuffer & ostr) const
{
    checkStackSize();

    /// These functions contain some unexpected ASTs in arguments (e.g. SETTINGS or even a SELECT query)
    if (name == "view" || name == "viewIfPermitted" || name == "mysql" || name == "postgresql" || name == "oracle" || name == "mongodb" || name == "s3"
        || name == "obfuscate")
        throw Exception(ErrorCodes::UNKNOWN_FUNCTION, "Table function '{}' cannot be used as an expression", name);

    /// If function can be converted to literal it will be parsed as literal after formatting.
    /// In distributed query it may lead to mismatched column names.
    /// To avoid it we check whether we can convert function to literal.
    if (auto literal = toLiteral())
    {
        literal->appendColumnName(ostr);
        return;
    }

    writeString(name, ostr);

    if (parameters)
    {
        writeChar('(', ostr);
        for (auto it = parameters->children.begin(); it != parameters->children.end(); ++it)
        {
            if (it != parameters->children.begin())
                writeCString(", ", ostr);

            (*it)->appendColumnName(ostr);
        }
        writeChar(')', ostr);
    }

    writeChar('(', ostr);
    if (arguments)
    {
        for (auto it = arguments->children.begin(); it != arguments->children.end(); ++it)
        {
            if (it != arguments->children.begin())
                writeCString(", ", ostr);

            (*it)->appendColumnName(ostr);
        }
    }

    if (hasOrderByCombinator())
    {
        FormatSettings format_settings{true /* one_line */};
        FormatState state;
        FormatStateStacked frame;
        writeCString(" ORDER BY ", ostr);
        order_by_combinator_columns->format(ostr, format_settings, state, frame);
        if (auto limit = getOrderByCombinatorLimit())
        {
            writeCString(" LIMIT ", ostr);
            writeIntText(*limit, ostr);
        }
    }

    writeChar(')', ostr);

    if (getNullsAction() == NullsAction::RESPECT_NULLS)
        writeCString(" RESPECT NULLS", ostr);
    else if (getNullsAction() == NullsAction::IGNORE_NULLS)
        writeCString(" IGNORE NULLS", ostr);

    if (isWindowFunction())
    {
        writeCString(" OVER ", ostr);
        if (!window_name.empty())
        {
            ostr << window_name;
        }
        else
        {
            FormatSettings format_settings{true /* one_line */};
            FormatState state;
            FormatStateStacked frame;
            writeCString("(", ostr);
            window_definition->format(ostr, format_settings, state, frame);
            writeCString(")", ostr);
        }
    }
}

void ASTFunction::writeJSON(WriteBuffer & out) const
{
    JSONObjectWriter w(out, "Function");
    w.writeString("name", name);
    w.writeChild("arguments", arguments);
    w.writeChild("parameters", parameters);
    w.writeChild("order_by_combinator_columns", order_by_combinator_columns);
    if (auto limit = getOrderByCombinatorLimit())
        w.writeUInt("order_by_combinator_limit", *limit);
    if (!window_name.empty())
        w.writeString("window_name", window_name);
    w.writeChild("window_definition", window_definition);
    if (isOperator())
        w.writeBool("is_operator", true);
    if (isWindowFunction())
        w.writeBool("is_window_function", true);
    if (isLambdaFunction())
        w.writeBool("is_lambda_function", true);
    if (preferSubqueryToFunctionFormatting())
        w.writeBool("prefer_subquery_to_function_formatting", true);
    if (noEmptyArgs())
        w.writeBool("no_empty_args", true);
    if (isCompoundName())
        w.writeBool("is_compound_name", true);
    if (getNullsAction() == NullsAction::RESPECT_NULLS)
        w.writeString("nulls_action", "RESPECT_NULLS");
    else if (getNullsAction() == NullsAction::IGNORE_NULLS)
        w.writeString("nulls_action", "IGNORE_NULLS");
    if (getKind() != Kind::ORDINARY_FUNCTION)
    {
        const char * kind_str = nullptr;
        switch (getKind())
        {
            case Kind::WINDOW_FUNCTION: kind_str = "WINDOW_FUNCTION"; break;
            case Kind::LAMBDA_FUNCTION: kind_str = "LAMBDA_FUNCTION"; break;
            case Kind::TABLE_ENGINE: kind_str = "TABLE_ENGINE"; break;
            case Kind::DATABASE_ENGINE: kind_str = "DATABASE_ENGINE"; break;
            case Kind::BACKUP_NAME: kind_str = "BACKUP_NAME"; break;
            case Kind::CODEC: kind_str = "CODEC"; break;
            case Kind::STATISTICS: kind_str = "STATISTICS"; break;
            default: break;
        }
        if (kind_str)
            w.writeString("kind", kind_str);
    }
    w.writeAlias(*this);
}

static bool containsBareSelectQuery(const IAST * node)
{
    checkStackSize();

    const auto * list = node ? node->as<ASTExpressionList>() : nullptr;
    if (!list)
        return false;
    for (const auto & child : list->children)
        if (isBareSelectQuery(child.get()) || containsBareSelectQuery(child.get()))
            return true;
    return false;
}

static bool hasExpressionListChild(const IAST * node)
{
    const auto * list = node ? node->as<ASTExpressionList>() : nullptr;
    if (!list)
        return false;
    return std::ranges::any_of(list->children, [](const ASTPtr & child) { return child->as<ASTExpressionList>() != nullptr; });
}

void ASTFunction::readJSON(const Poco::JSON::Object & json)
{
    JSONObjectReader r(json);
    name = r.getString("name");
    if (name.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Empty 'name' for ASTFunction");

    setIsOperator(r.getBool("is_operator"));
    setIsWindowFunction(r.getBool("is_window_function"));
    setIsLambdaFunction(r.getBool("is_lambda_function"));
    setPreferSubqueryToFunctionFormatting(r.getBool("prefer_subquery_to_function_formatting"));
    setNoEmptyArgs(r.getBool("no_empty_args"));
    setIsCompoundName(r.getBool("is_compound_name"));

    String nulls_action_str = r.getString("nulls_action");
    if (nulls_action_str == "RESPECT_NULLS")
        setNullsAction(NullsAction::RESPECT_NULLS);
    else if (nulls_action_str == "IGNORE_NULLS")
        setNullsAction(NullsAction::IGNORE_NULLS);
    else if (!nulls_action_str.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown 'nulls_action' value '{}' during AST JSON deserialization", nulls_action_str);

    String kind_str = r.getString("kind");
    if (kind_str == "WINDOW_FUNCTION")
        setKind(Kind::WINDOW_FUNCTION);
    else if (kind_str == "LAMBDA_FUNCTION")
        setKind(Kind::LAMBDA_FUNCTION);
    else if (kind_str == "TABLE_ENGINE")
        setKind(Kind::TABLE_ENGINE);
    else if (kind_str == "DATABASE_ENGINE")
        setKind(Kind::DATABASE_ENGINE);
    else if (kind_str == "BACKUP_NAME")
        setKind(Kind::BACKUP_NAME);
    else if (kind_str == "CODEC")
        setKind(Kind::CODEC);
    else if (kind_str == "STATISTICS")
        setKind(Kind::STATISTICS);
    else if (!kind_str.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown 'kind' value '{}' during AST JSON deserialization", kind_str);

    /// `arguments` and `parameters` are parser-produced `ASTExpressionList` children. The formatter
    /// iterates their `children`, so a scalar node here would silently rewrite the function (e.g.
    /// `f(x)` becoming `f()`). Reject any other node type at the JSON boundary with `BAD_ARGUMENTS`.
    arguments = r.readChildOfType<ASTExpressionList>("arguments");
    if (arguments)
        children.push_back(arguments);

    parameters = r.readChildOfType<ASTExpressionList>("parameters");
    if (parameters)
        children.push_back(parameters);

    /// The sort list of the `ORDER BY` aggregate function combinator, e.g. `groupArray(x ORDER BY y LIMIT 1)`.
    /// The parser produces it as a non-empty list of `ASTOrderByElement`, and the LIMIT only together with it.
    order_by_combinator_columns = r.readChildOfType<ASTExpressionList>("order_by_combinator_columns");
    if (order_by_combinator_columns)
    {
        if (order_by_combinator_columns->children.empty()
            || !std::ranges::all_of(order_by_combinator_columns->children, [](const ASTPtr & child) { return child->as<ASTOrderByElement>() != nullptr; }))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "'order_by_combinator_columns' must be a non-empty list of order by elements during AST JSON deserialization");
        children.push_back(order_by_combinator_columns);
    }

    if (r.has("order_by_combinator_limit"))
    {
        if (!order_by_combinator_columns)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "'order_by_combinator_limit' requires 'order_by_combinator_columns' during AST JSON deserialization");
        setOrderByCombinatorLimit(r.getUInt("order_by_combinator_limit"));
    }

    window_name = r.getString("window_name");

    /// `window_definition` is parser-produced as an `ASTWindowDefinition`; `finishFormatWithWindow`
    /// prints it inside `OVER (...)` and `QueryTreeBuilder::buildWindow` does
    /// `window_definition->as<const ASTWindowDefinition &>()`. Reject any other node type from
    /// malformed `clickhouse_json` here instead of reaching that downstream cast.
    window_definition = r.readChildOfType<ASTWindowDefinition>("window_definition");
    if (window_definition)
        children.push_back(window_definition);

    /// A window payload or window kind is only formatted when the function is a window function.
    /// Accepting such input while 'is_window_function' is false would silently drop the OVER (...) clause,
    /// producing an AST the parser cannot have produced.
    if ((r.has("window_name") || window_definition || getKind() == Kind::WINDOW_FUNCTION) && !isWindowFunction())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "'window_name', 'window_definition' or 'kind' = 'WINDOW_FUNCTION' require 'is_window_function' to be true during AST JSON deserialization");

    /// The parser only assigns `kind = LAMBDA_FUNCTION` together with `is_lambda_function`
    /// (`makeASTFunction` for the lambda operator). Reject a `clickhouse_json` payload that marks a
    /// function as the lambda kind without the flag, which the parser could not have produced.
    /// Note the reverse does not hold: `APPLY (x -> ...)` sets `is_lambda_function` while leaving
    /// `kind` ordinary, so only this single direction is a parser invariant.
    if (getKind() == Kind::LAMBDA_FUNCTION && !isLambdaFunction())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "'kind' = 'LAMBDA_FUNCTION' requires 'is_lambda_function' to be true during AST JSON deserialization");

    /// No parser producer of `is_lambda_function` sets it on a function of any other shape.
    if (isLambdaFunction() && !isASTLambdaFunction(*this))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "'is_lambda_function' requires the function to be of the form `lambda(tuple(...), body)` during AST JSON deserialization");

    if (isWindowFunction() && window_name.empty() && !window_definition)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Window function requires either a non-empty 'window_name' or a 'window_definition' child during AST JSON deserialization");

    /// A bare select query argument is parser-producible only as `view(SELECT ...)`,
    /// `obfuscate(SELECT ...)` (`ObfuscateLayer`) or `viewIfPermitted(SELECT ... ELSE f(...))`, none of
    /// which carries parameters, a window, a NULLS action or query output options.
    bool is_view = equalsCaseInsensitive(name, "view");
    bool is_view_if_permitted = equalsCaseInsensitive(name, "viewIfPermitted");
    bool is_obfuscate = equalsCaseInsensitive(name, "obfuscate");
    if (containsBareSelectQuery(arguments.get()) || containsBareSelectQuery(parameters.get()))
    {
        const auto * view_select
            = arguments && !arguments->children.empty() ? arguments->children[0]->as<ASTSelectWithUnionQuery>() : nullptr;
        bool is_view_shape = (is_view || is_obfuscate) && arguments && arguments->children.size() == 1 && view_select;
        bool is_view_if_permitted_shape = is_view_if_permitted && arguments && arguments->children.size() == 2 && view_select
            && arguments->children[1]->as<ASTFunction>();
        bool is_table_function_shape = (is_view_shape || is_view_if_permitted_shape) && !parameters && !isWindowFunction()
            && getNullsAction() == NullsAction::EMPTY && !view_select->hasOutputOptions();
        if (!is_table_function_shape)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "A select query argument is only allowed in 'view(SELECT ...)', 'obfuscate(SELECT ...)' or "
                "'viewIfPermitted(SELECT ... ELSE f(...))' during AST JSON deserialization");
        if (is_view_if_permitted_shape)
            arguments->children[1]->as<ASTFunction &>().setKind(Kind::TABLE_FUNCTION);

        /// For the table function form the parser emits only the canonical spelling (`ViewLayer` and
        /// `ObfuscateLayer` dispatch on the lowercased name but always produce `view`,
        /// `viewIfPermitted` or `obfuscate`), and execution matches the name case-sensitively (e.g.
        /// `StorageView::replaceWithSubquery` and the table function factory, where none of these
        /// three is registered case-insensitively), so a non-canonical spelling that reaches the
        /// interpreter through `clickhouse_json` would fail. Canonicalize it the way the parser does.
        if (is_view)
            name = "view";
        else if (is_view_if_permitted)
            name = "viewIfPermitted";
        else
            name = "obfuscate";
    }

    /// A child of `arguments` or `parameters` is an expression, and an expression list is not one.
    if (hasExpressionListChild(arguments.get()) || hasExpressionListChild(parameters.get()))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "'arguments' and 'parameters' cannot have an expression list child during AST JSON deserialization");

    r.readAlias(*this);
}

void ASTFunction::finishFormatWithWindow(WriteBuffer & ostr, const FormatSettings & settings, FormatState & state, FormatStateStacked frame) const
{
    if (getNullsAction() == NullsAction::RESPECT_NULLS)
        ostr << " RESPECT NULLS";
    else if (getNullsAction() == NullsAction::IGNORE_NULLS)
        ostr << " IGNORE NULLS";

    if (!isWindowFunction())
        return;

    ostr << " OVER ";
    if (!window_name.empty())
    {
        ostr << backQuoteIfNeed(window_name);
    }
    else
    {
        ostr << "(";
        window_definition->format(ostr, settings, state, std::move(frame));
        ostr << ")";
    }
}

/** Get the text that identifies this element. */
String ASTFunction::getID(char delim) const
{
    return "Function" + (delim + name);
}

ASTPtr ASTFunction::clone() const
{
    auto res = make_intrusive<ASTFunction>(*this);
    res->children.clear();

    if (arguments) { res->arguments = arguments->clone(); res->children.push_back(res->arguments); }
    if (parameters) { res->parameters = parameters->clone(); res->children.push_back(res->parameters); }
    if (order_by_combinator_columns)
    {
        res->order_by_combinator_columns = order_by_combinator_columns->clone();
        res->children.push_back(res->order_by_combinator_columns);
    }

    if (window_definition)
    {
        res->window_definition = window_definition->clone();
        res->children.push_back(res->window_definition);
    }

    return res;
}

void ASTFunction::updateTreeHashImpl(SipHash & hash_state, bool ignore_aliases) const
{
    hash_state.update(name.size());
    hash_state.update(name);
    ASTWithAlias::updateTreeHashImpl(hash_state, ignore_aliases);

    hash_state.update(getNullsAction());

    /// The ORDER BY sort list of the aggregate function combinator is a child, but the LIMIT is not.
    if (hasOrderByCombinator())
    {
        auto limit = getOrderByCombinatorLimit();
        hash_state.update(limit.has_value());
        if (limit)
            hash_state.update(*limit);
    }

    /// The function composition operator `f | g` and an ordinary call to a function of the same
    /// name are different expressions, see the formatting of `__compose` below.
    if (name == "__compose"sv)
        hash_state.update(isOperator());

    if (isWindowFunction())
    {
        hash_state.update(window_name.size());
        hash_state.update(window_name);
        if (window_definition)
            window_definition->updateTreeHashImpl(hash_state, ignore_aliases);
    }
}

template <typename Container>
static ASTPtr createLiteral(const ASTs & arguments)
{
    Container container;

    for (const auto & arg : arguments)
    {
        if (const auto * literal = arg->as<ASTLiteral>())
        {
            container.push_back(literal->value);
        }
        else if (auto * func = arg->as<ASTFunction>())
        {
            if (auto func_literal = func->toLiteral())
                container.push_back(func_literal->as<ASTLiteral>()->value);
            else
                return {};
        }
        else
            /// Some of the Array or Tuple arguments is not literal
            return {};
    }

    return make_intrusive<ASTLiteral>(container);
}

ASTPtr ASTFunction::toLiteral() const
{
    if (!arguments)
        return {};

    if (name == "array")
        return createLiteral<Array>(arguments->children);

    if (name == "tuple")
        return createLiteral<Tuple>(arguments->children);

    return {};
}


ASTSelectWithUnionQuery * ASTFunction::tryGetQueryArgument() const
{
    if (arguments && arguments->children.size() == 1)
    {
        return arguments->children[0]->as<ASTSelectWithUnionQuery>();
    }
    return nullptr;
}


/// Whether a nested secret map child is a `key = value` argument whose value stays visible when the
/// map is masked: its key is one of `visible_keys`.
static bool isNonSecretMapChild(const VectorWithMemoryTracking<std::string> & visible_keys, const IAST * arg)
{
    const auto * equals_func = arg->as<ASTFunction>();
    if (!equals_func || equals_func->name != "equals" || !equals_func->arguments || equals_func->arguments->children.size() != 2)
        return false;
    /// Keep the value visible only when it is a plain literal or identifier; a non-literal value (e.g.
    /// `role_arn = headers('Authorization' = '...')`) can hide a nested secret and is formatted verbatim
    /// before the parser rejects it, so fail closed.
    const auto & value_ast = equals_func->arguments->children[1];
    if (!value_ast->as<ASTLiteral>() && !value_ast->as<ASTIdentifier>())
        return false;
    const auto & key_ast = equals_func->arguments->children[0];
    if (const auto * key_literal = key_ast->as<ASTLiteral>())
        return key_literal->value.getType() == Field::Types::String
            && std::ranges::contains(visible_keys, key_literal->value.safeGet<String>());
    if (const auto * key_identifier = key_ast->as<ASTIdentifier>())
        return std::ranges::contains(visible_keys, key_identifier->name());
    return false;
}

static bool formatNamedArgWithHiddenValue(IAST * arg, WriteBuffer & ostr, const IAST::FormatSettings & settings, IAST::FormatState & state, IAST::FormatStateStacked frame)
{
    const auto * equals_func = arg->as<ASTFunction>();
    if (!equals_func || (equals_func->name != "equals"))
        return false;
    const auto * expr_list = equals_func->arguments->as<ASTExpressionList>();
    if (!expr_list)
        return false;
    const auto & equal_args = expr_list->children;
    if (equal_args.size() != 2)
        return false;

    equal_args[0]->format(ostr, settings, state, std::move(frame));
    ostr << " = ";
    ostr << HIDDEN_SECRET_LITERAL;
    if (settings.hidden_secrets)
        settings.hidden_secrets->add(*equal_args[1]);

    return true;
}

/// Only some types of arguments are accepted by the parser of the '->' operator.
static bool isAcceptableArgumentsForLambdaExpression(const ASTs & arguments)
{
    if (arguments.size() == 2)
    {
        const auto & first_argument = arguments[0];
        if (first_argument->as<ASTIdentifier>())
            return true;
        const ASTFunction * first_argument_function = first_argument->as<ASTFunction>();
        if (first_argument_function && (first_argument_function->name == "tuple") && first_argument_function->arguments)
        {
            const auto & tuple_args = first_argument_function->arguments->children;
            auto all_tuple_arguments_are_identifiers
                = std::all_of(tuple_args.begin(), tuple_args.end(), [](const ASTPtr & x) { return x->as<ASTIdentifier>(); });
            if (all_tuple_arguments_are_identifiers)
                return true;
        }
    }
    return false;
}

namespace
{

struct FunctionOperatorMapping
{
    std::string_view function_name;
    std::string_view operator_name;
};

}

/// A bare `ANY` followed by a single subquery is the SQL quantifier, which the parser rewrites to `IN`, so a
/// function actually named `any` (the aggregate) in that shape only survives a re-parse while quoted.
/// Likewise `columns(...)` parses as a `COLUMNS` matcher
static bool functionNameNeedsQuoting(const String & name, const ASTPtr & arguments)
{
    return equalsCaseInsensitive(name, "columns")
        || (equalsCaseInsensitive(name, "any") && arguments && arguments->children.size() == 1
            && arguments->children[0]->as<ASTSubquery>());
}

/// A compound name (`db.view(...)`) is written part by part: one quoted `db.view` token parses back as a one-part name.
/// A keyword part is quoted: `1 IN partition.pv(1)` does not parse.
/// A part may contain dots, so a dot splits only between non-empty parts: an empty quoted identifier does not parse.
static void writeFunctionName(
    WriteBuffer & ostr, const IAST::FormatSettings & settings, const String & name, bool is_compound_name, const ASTPtr & arguments)
{
    if (!is_compound_name)
    {
        ostr << (functionNameNeedsQuoting(name, arguments) ? backQuote(name) : backQuoteIfNeed(name));
        return;
    }

    const auto & keywords = getKeyWordSet();
    auto write_part = [&](size_t begin, size_t end)
    {
        const String part = name.substr(begin, end - begin);
        settings.writeIdentifier(ostr, part, /*ambiguous=*/keywords.contains(Poco::toUpper(part)));
    };

    size_t begin = 0;
    for (size_t dot = name.find('.'); dot != String::npos; dot = name.find('.', dot + 1))
    {
        if (dot == begin || dot + 1 == name.size())
            continue;
        write_part(begin, dot);
        ostr << '.';
        begin = dot + 1;
    }
    write_part(begin, name.size());
}

void ASTFunction::formatImplWithoutAlias(WriteBuffer & ostr, const FormatSettings & settings, FormatState & state, FormatStateStacked frame) const
{
    frame.expression_list_prepend_whitespace = false;
    auto kind = getKind();
    if (kind == Kind::CODEC || kind == Kind::STATISTICS || kind == Kind::BACKUP_NAME)
        frame.allow_operators = false;
    FormatStateStacked nested_need_parens = frame;
    FormatStateStacked nested_dont_need_parens = frame;
    nested_need_parens.need_parens = true;
    nested_dont_need_parens.need_parens = false;
    /// `list_element_index` describes the node's position among the direct elements of the
    /// enclosing expression list and is only meaningful one level deep. Operands reached
    /// through an operator (tupleElement, arrayElement, etc.) are not list elements, so reset
    /// it here; the argument-list loops below re-set it explicitly per argument when needed.
    nested_need_parens.list_element_index = 0;
    nested_dont_need_parens.list_element_index = 0;

    /// Whether the function does not fit on the current line, so its arguments start on new lines (see ASTFormatting.h).
    /// The NULLS modifier and the window clause after the arguments are not taken into account. Neither are the enclosing parentheses,
    /// so the decision is the same whether they are added here or written around a parenthesized expression.
    /// The text written by `written_prefix` (the name and the parameters) is already on the line, so it is not counted.
    auto should_wrap = [&](const std::function<void(WriteBuffer &, FormatState &)> & written_prefix = {})
    {
        return shouldWrapAST(ostr, state, frame, [&]
        {
            FormatStateStacked flat_frame = frame;
            flat_frame.need_parens = false;
            String text = formatASTWithoutWrapping([&](WriteBuffer & out, FormatState & flat_state)
            {
                formatImplWithoutAlias(out, settings, flat_state, flat_frame);
            });
            if (isWindowFunction())
                text.resize(text.size() - formatASTWithoutWrapping([&](WriteBuffer & out, FormatState & flat_state)
                {
                    finishFormatWithWindow(out, settings, flat_state, flat_frame);
                }).size());
            /// The alias is written right after the arguments, so it has to fit on the line too.
            else if (!alias.empty())
                text += formatASTWithoutWrapping([&](WriteBuffer & out, FormatState &)
                {
                    out << " AS ";
                    settings.writeIdentifier(out, alias, /*ambiguous=*/false);
                });
            if (written_prefix)
                text.erase(0, formatASTWithoutWrapping(written_prefix).size());
            return text;
        });
    };
    /// A list item with its separator, for packing (see writeASTListSpace).
    auto format_without_wrapping = [&](const ASTPtr & argument, const FormatStateStacked & argument_frame, bool with_separator)
    {
        return formatASTWithoutWrapping([&](WriteBuffer & out, FormatState & flat_state)
        {
            argument->format(out, settings, flat_state, argument_frame);
            if (with_separator)
                out.write(',');
        });
    };

    if (auto * query = tryGetQueryArgument())
    {
        std::string nl_or_nothing = settings.one_line ? "" : "\n";
        std::string indent_str = settings.one_line ? "" : std::string(4u * frame.indent, ' ');
        if (!name.empty())
            writeFunctionName(ostr, settings, name, isCompoundName(), arguments);
        ostr << "(";
        ostr << nl_or_nothing;
        FormatStateStacked frame_nested = frame;
        frame_nested.need_parens = false;
        frame_nested.parent_has_trailing_settings = false;
        ++frame_nested.indent;
        query->format(ostr, settings, state, frame_nested);
        ostr << nl_or_nothing << indent_str;
        ostr << ")";
        return;
    }

    /// The `ELSE` form exists only for the table function `viewIfPermitted(SELECT ... ELSE table_function(...))`,
    /// whose arguments are always a bare select query and a function call (`ViewLayer` in the parser).
    /// In an expression context `viewIfPermitted` parses as an ordinary function (e.g. `viewIfPermitted(1, 2)`),
    /// and formatting it with `ELSE` would produce text that cannot be parsed back
    /// (inconsistent AST formatting, an exception in debug builds), so such shapes take the generic path below.
    /// The name check is case-insensitive: the parser dispatches to the table function parser on the
    /// lowercased name, so a non-canonical spelling (producible only through AST JSON deserialization)
    /// with this shape must also be printed in the `ELSE` form to stay parseable.
    if (arguments && !parameters && arguments->children.size() == 2 && equalsCaseInsensitive(name, "viewIfPermitted")
        && arguments->children[0]->as<ASTSelectWithUnionQuery>() && arguments->children[1]->as<ASTFunction>())
    {
        /// viewIfPermitted() needs special formatting: ELSE instead of comma between arguments, and better indents too.
        const auto * nl_or_nothing = settings.one_line ? "" : "\n";
        auto indent0 = settings.one_line ? "" : String(4u * frame.indent, ' ');
        auto indent1 = settings.one_line ? "" : String(4u * (frame.indent + 1), ' ');
        auto indent2 = settings.one_line ? "" : String(4u * (frame.indent + 2), ' ');
        ostr << name << "(" << nl_or_nothing;
        FormatStateStacked frame_nested = frame;
        frame_nested.need_parens = false;
        frame_nested.parent_has_trailing_settings = false;
        frame_nested.indent += 2;
        arguments->children[0]->format(ostr, settings, state, frame_nested);
        ostr << nl_or_nothing << indent1 << (settings.one_line ? " " : "")
             << "ELSE " << nl_or_nothing << indent2;
        /// The parser accepts only a function call after ELSE (it is a table function such as null('structure')),
        /// so a function that would normally be formatted as an operator (e.g. `not`) must keep
        /// the function-call form here, or the query could not be parsed back.
        FormatStateStacked frame_else = frame_nested;
        frame_else.allow_operators = false;
        arguments->children[1]->format(ostr, settings, state, frame_else);
        ostr << nl_or_nothing << indent0 << ")";
        return;
    }

    /// Should this function to be written as operator?
    bool written = false;

    /// `f | g` stays an operator also where operators are written as calls (e.g. in `CODEC`):
    /// `__compose(f, g)` is an ordinary call, see `updateTreeHashImpl`. The name must stay in sync with
    /// `function_composition_name` in `Analyzer/Resolve/FunctionCompositionRewrite.h`.
    if (isOperator() && arguments && !parameters && getNullsAction() == NullsAction::EMPTY && !isWindowFunction()
        && arguments->children.size() == 2 && name == "__compose"sv)
    {
        if (frame.need_parens)
            ostr << '(';
        arguments->children[0]->format(ostr, settings, state, nested_need_parens);
        ostr << " | ";
        arguments->children[1]->format(ostr, settings, state, nested_need_parens);
        if (frame.need_parens)
            ostr << ')';
        written = true;
    }

    if (!written && isOperator() && arguments && !parameters && frame.allow_operators && getNullsAction() == NullsAction::EMPTY
        && !isWindowFunction())
    {
        /// Unary prefix operators.
        if (arguments->children.size() == 1)
        {
            static constexpr std::array<FunctionOperatorMapping, 2> operators = {{
                {"negate", "-"},
                {"not", "NOT "},
            }};

            if (auto it = std::ranges::find_if(operators, [&](const auto & op) { return equalsCaseInsensitive(name, op.function_name); });
                it != operators.end())
            {
                const auto & func_symbol = it->operator_name;

                const auto * literal = arguments->children[0]->as<ASTLiteral>();
                const auto * function = arguments->children[0]->as<ASTFunction>();
                const auto * subquery = arguments->children[0]->as<ASTSubquery>();
                bool is_tuple = (literal && literal->value.getType() == Field::Types::Tuple)
                             || (function && function->name == "tuple" && function->arguments && function->arguments->children.size() > 1);
                bool is_array = (literal && literal->value.getType() == Field::Types::Array)
                             || (function && function->name == "array");
                bool has_alias = !arguments->children[0]->tryGetAlias().empty();

                /// Do not add parentheses for tuple and array literal, otherwise extra parens will be added `-((3, 7, 3), 1)` -> `-(((3, 7, 3), 1))`, `-[1]` -> `-([1])`
                bool literal_need_parens = literal && !is_tuple && !is_array;

                /// Negate always requires parentheses, otherwise -(-1) will be printed as --1
                /// Also extra parentheses are needed for subqueries with NOT, because NOT (SELECT 1) is ambiguous.
                /// Note: Tuples no longer need inside_parens for NOT because NOT is now always parsed as a
                /// unary prefix operator (not a function call), so NOT (1, 2, 3) correctly produces NOT(tuple(1,2,3)).
                /// Note: If the arg to negate/not/- has an alias, we never need the inside parens
                bool inside_parens = !has_alias
                    && ((name == "negate" && (literal_need_parens || (function && function->name == "negate")))
                        || (subquery && name == "not"));

                /// We DO need parentheses around a single literal
                /// For example, SELECT (NOT 0) + (NOT 0) cannot be transformed into SELECT NOT 0 + NOT 0, since
                /// this is equal to SELECT NOT (0 + NOT 0)
                /// Only negate (-) can safely move before parentheses: -(x + y) is unambiguous.
                /// NOT cannot: NOT (subquery) NOT LIKE x would be parsed as NOT ((subquery) NOT LIKE x),
                /// because boolean NOT has lower precedence than comparison operators.
                bool can_move_before_parens = frame.allow_moving_operators_before_parens && (name == "negate");
                bool outside_parens = frame.need_parens && (!can_move_before_parens || !inside_parens);

                /// Do not add extra parentheses for functions inside negate, i.e. -(-toUInt64(-(1)))
                if (inside_parens)
                    nested_need_parens.need_parens = false;

                if (outside_parens)
                    ostr << '(';

                ostr << func_symbol;

                if (inside_parens)
                {
                    ostr << '(';
                    /// We have just emitted `(` around the single argument, so suppress the
                    /// argument's own `parenthesized` parens (which would otherwise duplicate ours).
                    /// We bypass ASTExpressionList::format here to ensure the flag reaches the
                    /// argument node directly (the flag is consumed at the first IAST::format call).
                    FormatStateStacked inner_frame = nested_need_parens;
                    inner_frame.wrapped_in_parens = true;
                    arguments->children[0]->format(ostr, settings, state, inner_frame);
                    ostr << ')';
                }
                else
                {
                    arguments->format(ostr, settings, state, nested_need_parens);
                }
                written = true;

                if (outside_parens)
                    ostr << ')';
            }
        }

        /// Unary postfix operators.
        if (!written && arguments->children.size() == 1)
        {
            static constexpr std::array<FunctionOperatorMapping, 2> operators = {{
                {"isNull", " IS NULL"},
                {"isNotNull", " IS NOT NULL"},
            }};

            if (auto it = std::ranges::find_if(operators, [&](const auto & op) { return equalsCaseInsensitive(name, op.function_name); });
                it != operators.end())
            {
                if (frame.need_parens)
                    ostr << '(';
                arguments->format(ostr, settings, state, nested_need_parens);
                ostr << it->operator_name;
                if (frame.need_parens)
                    ostr << ')';

                written = true;
            }
        }

        /** need_parens - do we need parentheses around the expression with the operator.
          * They are needed only if this expression is included in another expression with the operator.
          */

        /// LIKE and SIMILAR TO can carry a 3rd (String) argument that is the ESCAPE character.
        bool is_operator_with_escape = false;
        if (arguments->children.size() == 3
            && (name == "like" || name == "ilike" || name == "notLike" || name == "notILike"
                || name == "similarTo" || name == "notSimilarTo"))
        {
            if (const auto * escape_literal = arguments->children[2]->as<ASTLiteral>())
                is_operator_with_escape = escape_literal->value.getType() == Field::Types::String;
        }
        if (!written && (arguments->children.size() == 2 || is_operator_with_escape))
        {
            static constexpr std::array<FunctionOperatorMapping, 23> operators =
            {{
                {"multiply",          " * "},
                {"divide",            " / "},
                {"modulo",            " % "},
                {"plus",              " + "},
                {"minus",             " - "},
                {"notEquals",         " != "},
                {"lessOrEquals",      " <= "},
                {"greaterOrEquals",   " >= "},
                {"less",              " < "},
                {"greater",           " > "},
                {"equals",            " = "},
                {"isNotDistinctFrom", " <=> "},
                {"isDistinctFrom",    " IS DISTINCT FROM "},
                {"like",              " LIKE "},
                {"ilike",             " ILIKE "},
                {"notLike",           " NOT LIKE "},
                {"notILike",          " NOT ILIKE "},
                {"similarTo",         " SIMILAR TO "},
                {"notSimilarTo",      " NOT SIMILAR TO "},
                {"in",                " IN "},
                {"notIn",             " NOT IN "},
                {"globalIn",          " GLOBAL IN "},
                {"globalNotIn",       " GLOBAL NOT IN "}
            }};

            if (auto it = std::ranges::find(operators, name, &FunctionOperatorMapping::function_name); it != operators.end())
            {
                /// IN operators need extra parentheses to avoid parsing ambiguity when used as function arguments.
                /// The parser cannot handle IN inside multi-argument function calls without parentheses.
                /// Example: position(1 IN (SELECT 1), 2) must be formatted as position((1 IN (SELECT 1)), 2)
                bool is_in_operator = (name == "in" || name == "notIn" || name == "globalIn" || name == "globalNotIn");
                bool in_function_args = frame.current_function != nullptr;
                bool need_parens_around_in = frame.need_parens || (is_in_operator && in_function_args);
                if (need_parens_around_in)
                    ostr << '(';
                /// Our wrapping `(...)` (either from need_parens_around_in here, or from the
                /// `parenthesized` flag handled in IAST::format) already isolates this IN from
                /// the enclosing function-argument list, so descendants must not add another
                /// layer of parens for the same reason. Clear `current_function` for the
                /// children so a nested IN sees `in_function_args == false`. Without this, a
                /// query like `f(1, 2 IN ((3 IN (4, 5)) AS x))` formats as
                /// `f(1, (2 IN ((3 IN (4, 5)) AS x)))`, the re-parse sets `parenthesized=true`
                /// on the outer IN (so `IAST::format` emits the outer parens and resets
                /// `current_function`), and the second format drops the inner `(3 IN (4, 5))`,
                /// breaking the format-parse-format round-trip check.
                if (need_parens_around_in)
                {
                    nested_need_parens.current_function = nullptr;
                    nested_dont_need_parens.current_function = nullptr;
                }
                arguments->children[0]->format(ostr, settings, state, nested_need_parens);
                ostr << it->operator_name;

                /// Format `x IN 1` as `x IN (1)`: put parens around the right-hand side even if
                /// there is a single element in the set (some external databases the query can be
                /// forwarded to require them). Self-grouping forms — subqueries, function calls,
                /// tuple and array literals — emit their own brackets; an aliased right-hand side
                /// is wrapped in parens by the generic aliased-expression handling.
                const auto * second_arg_func = arguments->children[1]->as<ASTFunction>();
                const auto * second_arg_literal = arguments->children[1]->as<ASTLiteral>();
                bool is_literal_tuple_or_array = second_arg_literal
                    && (second_arg_literal->value.getType() == Field::Types::Tuple
                        || second_arg_literal->value.getType() == Field::Types::Array);

                bool extra_parens_around_in_rhs = is_in_operator
                    && !arguments->children[1]->as<ASTSubquery>() && !second_arg_func && !is_literal_tuple_or_array
                    && arguments->children[1]->tryGetAlias().empty();

                if (extra_parens_around_in_rhs)
                {
                    ostr << '(';
                    /// We have just emitted `(` around the right-hand side, so suppress the
                    /// child's own `parenthesized` parens (which would otherwise duplicate ours).
                    FormatStateStacked inner_frame = nested_dont_need_parens;
                    inner_frame.wrapped_in_parens = true;
                    arguments->children[1]->format(ostr, settings, state, inner_frame);
                    ostr << ')';
                }
                else
                    arguments->children[1]->format(ostr, settings, state, nested_need_parens);

                /// LIKE/ILIKE/SIMILAR TO with ESCAPE clause: format the 3rd argument as ESCAPE 'char'
                if (is_operator_with_escape)
                {
                    ostr << " ESCAPE ";
                    arguments->children[2]->format(ostr, settings, state, nested_dont_need_parens);
                }

                if (need_parens_around_in)
                    ostr << ')';
                written = true;
            }

            if (!written && name == "arrayElement"sv)
            {
                if (frame.need_parens)
                    ostr << '(';

                /// Don't allow moving operators like '-' before parens,
                /// otherwise (-(42))[3] will be formatted as -(42)[3] that will be parsed as -(42[3]);
                nested_need_parens.allow_moving_operators_before_parens = false;
                arguments->children[0]->format(ostr, settings, state, nested_need_parens);
                ostr << '[';
                arguments->children[1]->format(ostr, settings, state, nested_dont_need_parens);
                ostr << ']';
                written = true;

                if (frame.need_parens)
                    ostr << ')';
            }

            if (!written && name == "tupleElement"sv && arguments->children.size() == 2)
            {
                // fuzzer sometimes may insert tupleElement() created from ASTLiteral:
                //
                //     Function_tupleElement, 0xx
                //     -ExpressionList_, 0xx
                //     --Literal_Int64_255, 0xx
                //     --Literal_Int64_100, 0xx
                //
                // And in this case it will be printed as "255.100", which
                // later will be parsed as float, and formatting will be
                // inconsistent.
                //
                // So instead of printing it as regular tuple,
                // let's print it as ExpressionList instead (i.e. with ", " delimiter).
                //
                // Only use dot-syntax for 2-argument tupleElement (expr.field).
                // The 3-argument form tupleElement(expr, field, default) cannot use
                // dot-syntax because the default value would be lost during formatting.
                bool tuple_arguments_valid = true;
                const auto * lit_left = arguments->children[0]->as<ASTLiteral>();
                const auto * lit_right = arguments->children[1]->as<ASTLiteral>();

                if (arguments->children[0]->as<ASTAsterisk>())
                    tuple_arguments_valid = false;

                if (lit_left)
                {
                    Field::Types::Which type = lit_left->value.getType();
                    if (type != Field::Types::Tuple && type != Field::Types::Array)
                    {
                        tuple_arguments_valid = false;
                    }
                }

                /// It can be printed in a form of 'x.1' only if right hand side
                /// is an unsigned integer lineral. We also allow nonnegative
                /// signed integer literals, because the fuzzer sometimes inserts
                /// them, and we want to have consistent formatting.
                if (tuple_arguments_valid && lit_right)
                {
                    if (isInt64OrUInt64FieldType(lit_right->value.getType())
                        && lit_right->value.safeGet<Int64>() >= 0)
                    {
                        if (frame.need_parens)
                            ostr << '(';

                        /// Little hack: Expression like this: (tab.*).1 (tab contains single tuple column)
                        /// causes inconsistent formatting because it is formatted as tab.*.1 which is invalid.
                        /// So when child 0 has more than one element, we surround it with parens.
                        /// Exception: array and tuple functions format with their own brackets ([...] and (...)),
                        /// which are already unambiguous with .N syntax. Adding extra parens around them
                        /// would cause inconsistent formatting when re-parsed, because the parser's fast path
                        /// creates ASTLiteral (size=1, no parens) while ASTFunction has size>1.
                        const auto * left_func = arguments->children[0]->as<ASTFunction>();
                        bool left_needs_parens = !arguments->children[0]->children.empty()
                            && !(left_func && (left_func->name == "array" || left_func->name == "tuple"));

                        if (left_needs_parens)
                        {
                            nested_need_parens.need_parens = false; /// Don't want duplicate parens
                            /// We have just emitted `(` around the child, so suppress the
                            /// child's own `parenthesized` parens (which would otherwise duplicate ours).
                            nested_need_parens.wrapped_in_parens = true;
                            /// These parens isolate the operand from an enclosing argument list, so a descendant IN needs none.
                            nested_need_parens.current_function = nullptr;
                            ostr << '(';
                        }

                        /// Don't allow moving operators like '-' before parens,
                        /// otherwise (-(42)).1 will be formatted as -(42).1 that will be parsed as -((42).1)
                        nested_need_parens.allow_moving_operators_before_parens = false;
                        arguments->children[0]->format(ostr, settings, state, nested_need_parens);

                        if (left_needs_parens)
                            ostr << ')';

                        ostr << ".";
                        /// An alias on the index has to stay inside its parens: `.(1) AS a` re-parses
                        /// as the alias of the whole tupleElement. Copy the pristine frame, not
                        /// `nested_need_parens`, which the left-operand code above has mutated.
                        FormatStateStacked index_frame = nested_dont_need_parens;
                        index_frame.need_parens = true;
                        arguments->children[1]->format(ostr, settings, state, index_frame);
                        written = true;

                        if (frame.need_parens)
                            ostr << ')';
                    }
                }
            }

            /// Only some types of arguments are accepted by the parser of the '->' operator.
            if (!written && name == "lambda"sv && isAcceptableArgumentsForLambdaExpression(arguments->children))
            {
                const auto & first_argument = arguments->children[0];
                const ASTFunction * first_argument_function = first_argument->as<ASTFunction>();
                bool first_argument_is_tuple = first_argument_function && first_argument_function->name == "tuple";

                /// Special case: zero elements tuple in lhs of lambda is printed as ().
                /// Special case: one-element tuple in lhs of lambda is printed as its element.
                /// If lambda function is not the first element in the list, it has to be put in parentheses.
                /// Example: f(x, (y -> z)) should not be printed as f((x, y) -> z).

                if (frame.need_parens || frame.list_element_index > 0)
                    ostr << '(';

                if (first_argument_is_tuple
                    && first_argument_function->arguments
                    && (first_argument_function->arguments->children.size() == 1 || first_argument_function->arguments->children.empty()))
                {
                    if (first_argument_function->arguments->children.size() == 1)
                        first_argument_function->arguments->children[0]->format(ostr, settings, state, nested_need_parens);
                    else
                        ostr << "()";
                }
                else
                    first_argument->format(ostr, settings, state, nested_need_parens);

                ostr << " -> ";
                arguments->children[1]->format(ostr, settings, state, nested_need_parens);
                if (frame.need_parens || frame.list_element_index > 0)
                    ostr << ')';
                written = true;
            }
        }

        if (!written && arguments->children.size() >= 2)
        {
            constexpr std::array<FunctionOperatorMapping, 2> operators
            {{
                {"and", " AND "},
                {"or", " OR "}
            }};

            if (auto it = std::ranges::find(operators, name, &FunctionOperatorMapping::function_name); it != operators.end())
            {
                if (frame.need_parens)
                    ostr << '(';
                /// A wrapped chain starts every next operand on a new line: `a\n    AND b`.
                /// It is indented deeper than the enclosing chain, even if it starts on the same line.
                const bool wrap = should_wrap();
                FormatStateStacked operand_frame = nested_need_parens;
                if (wrap)
                    ++operand_frame.indent;
                for (size_t i = 0; i < arguments->children.size(); ++i)
                {
                    if (i != 0 && wrap)
                    {
                        writeASTNewLine(ostr, operand_frame.indent);
                        ostr << it->operator_name.substr(1);
                    }
                    else if (i != 0)
                        ostr << it->operator_name;
                    if (arguments->children[i]->as<ASTSetQuery>())
                        ostr << "SETTINGS ";
                    arguments->children[i]->format(ostr, settings, state, operand_frame);
                }
                if (frame.need_parens)
                    ostr << ')';
                written = true;
            }
        }

        /// Writes the elements of an array, tuple or map, each on a new line if they do not fit on the current one.
        const auto format_elements = [&](std::string_view open, char close)
        {
            const bool wrap = !arguments->children.empty() && should_wrap();
            formatASTList(*arguments, open, close, wrap, ostr, settings, state, nested_dont_need_parens);
        };

        if (!written && name == "array"sv && isOperator())
        {
            format_elements("[", ']');
            written = true;
        }

        /// Note: `frame.need_parens` cannot be set here together with a non-empty alias:
        /// the generic aliased-expression handling consumes it (emitting the wrapping parens)
        /// before calling `formatImplWithoutAlias`.
        if (!written && arguments->children.size() >= 2 && name == "tuple"sv && isOperator())
        {
            format_elements("(", ')');
            written = true;
        }

        if (!written && name == "map"sv)
        {
            format_elements("map(", ')');
            written = true;
        }
    }

    if (written)
    {
        finishFormatWithWindow(ostr, settings, state, frame);
        return;
    }

    /// In function-call form `not(x)` re-parses as `NOT (x)`, same AST, so skip quoting
    bool is_plain_not_call = !frame.allow_operators && equalsCaseInsensitive(name, "not") && arguments
        && arguments->children.size() == 1 && !parameters && getNullsAction() == NullsAction::EMPTY && !isWindowFunction();

    /// `not(` is the prefix operator `NOT`, so it takes the parentheses an operator would get, e.g. as an operand of `|`.
    const bool plain_not_call_needs_parens = is_plain_not_call && frame.need_parens;
    if (plain_not_call_needs_parens)
        ostr << '(';

    SecretArgumentsResult secret_arguments;
    if (arguments && !settings.show_secrets)
        secret_arguments = findSecretArguments(*this);
    const auto record_hidden = [&](const IAST & hidden)
    {
        if (settings.hidden_secrets)
            settings.hidden_secrets->add(hidden);
    };
    const auto record_masked = [&](const IAST & original, std::string_view masked)
    {
        if (settings.hidden_secrets)
            settings.hidden_secrets->add(original, masked);
    };

    const auto write_name_and_parameters = [&](WriteBuffer & out, FormatState & out_state)
    {
        /// Empty names are used rarely, to format queries with an extra pair of parentheses for external databases.
        if (is_plain_not_call)
            out << name;
        else if (!name.empty())
            writeFunctionName(out, settings, name, isCompoundName(), arguments);

        if (!parameters)
            return;
        if (secret_arguments.hide_parameters)
        {
            out << '(';
            for (size_t i = 0; i < parameters->children.size(); ++i)
            {
                out << (i == 0 ? "" : ", ") << HIDDEN_SECRET_LITERAL;
                record_hidden(*parameters->children[i]);
            }
            out << ')';
        }
        else
            formatASTListInParentheses(*parameters, out, settings, out_state, nested_dont_need_parens);
    };
    write_name_and_parameters(ostr, state);
    /// The arguments are wrapped if they do not fit after the parameters, which are wrapped on their own.
    const bool wrap_arguments = arguments && !arguments->children.empty() && should_wrap(write_name_and_parameters);

    /// If the function has a NULLS modifier (IGNORE NULLS / RESPECT NULLS), we must always print
    /// parentheses, otherwise the modifier cannot be parsed back (e.g. `count IGNORE NULLS` is not parseable).
    bool has_nulls_action = getNullsAction() != NullsAction::EMPTY;
    /// A window function must always print its parentheses too: `f() OVER (...)` re-parses with the empty
    /// `()`, so dropping them (e.g. when `noEmptyArgs()` was set on a no-argument window function parsed in a
    /// CODEC/engine context) would make the formatting inconsistent across a parse round-trip.
    bool need_parens
        = (arguments && !arguments->children.empty()) || !noEmptyArgs() || has_nulls_action || isWindowFunction();

    if (need_parens)
        ostr << '(';

    if (arguments)
    {
        /// The sizes of hidden secrets must not affect the layout, so their arguments are not packed.
        const bool pack_arguments = wrap_arguments && arePlainValuesAST(arguments->children)
            && (settings.show_secrets || !secret_arguments.hasSecrets());
        if (wrap_arguments)
        {
            ++nested_dont_need_parens.indent;
            writeASTNewLine(ostr, nested_dont_need_parens.indent);
        }

        for (size_t i = 0, size = arguments->children.size(); i < size; ++i)
        {
            if (i != 0)
            {
                ostr << ',';
                writeASTListSpace(ostr, state, nested_dont_need_parens.indent, wrap_arguments,
                    pack_arguments ? format_without_wrapping(arguments->children[i], nested_dont_need_parens, i + 1 < size) : "");
            }

            const auto & argument = arguments->children[i];
            if (argument->as<ASTSetQuery>())
                ostr << "SETTINGS ";

            if (!settings.show_secrets)
            {
                /// A nested secret map like `headers(..)` / `extra_credentials(..)` has its values
                /// hidden but its keys kept. Checked before the secret-span branch below because such a
                /// map can itself fall inside a named span, where it must not be formatted as `key = ...`.
                const ASTFunction * function = argument->as<ASTFunction>();
                const auto nested_map = function && function->arguments ? secret_arguments.nested_maps.find(function->name)
                                                                        : secret_arguments.nested_maps.end();
                if (nested_map != secret_arguments.nested_maps.end())
                {
                    /// headers('foo' = '[HIDDEN]', 'bar' = '[HIDDEN]')
                    ostr << function->name << "(";
                    for (size_t j = 0; j < function->arguments->children.size(); ++j)
                    {
                        if (j != 0)
                            ostr << ", ";
                        auto inner_arg = function->arguments->children[j];
                        /// Known non-secret identifiers keep their values; a child that is not
                        /// `key = value` cannot be split into a visible key and a hidden value and may
                        /// be the secret itself, so it fails closed and is hidden whole.
                        if (isNonSecretMapChild(nested_map->second, inner_arg.get()))
                            inner_arg->format(ostr, settings, state, nested_dont_need_parens);
                        else if (!formatNamedArgWithHiddenValue(inner_arg.get(), ostr, settings, state, nested_dont_need_parens))
                        {
                            ostr << HIDDEN_SECRET_LITERAL;
                            record_hidden(*inner_arg);
                        }
                    }
                    ostr << ")";
                    continue;
                }

                /// An individually masked argument: for the named `key = value` form the key stays
                /// visible; anything else (a positional secret, or a malformed argument swept in by
                /// a fail-closed rule) is hidden whole.
                if (auto masked = secret_arguments.masked_arguments.find(i); masked != secret_arguments.masked_arguments.end())
                {
                    const auto * func_ast = typeid_cast<const ASTFunction *>(argument.get());
                    if (masked->second && func_ast && func_ast->name == "equals" && func_ast->arguments && func_ast->arguments->children.size() == 2)
                    {
                        func_ast->arguments->children[0]->format(ostr, settings, state, nested_dont_need_parens);
                        ostr << " = ";
                        record_hidden(*func_ast->arguments->children[1]);
                    }
                    else
                        record_hidden(*argument);
                    ostr << HIDDEN_SECRET_LITERAL;
                    continue;
                }

                /// An argument with a partially masked replacement (e.g. a presigned S3 URL whose
                /// credential parameters are hidden but whose host and path are kept). Checked after the
                /// individual masks, so an argument a fail-closed rule hides whole is not partially shown.
                if (auto replaced = secret_arguments.replaced_arguments.find(i); replaced != secret_arguments.replaced_arguments.end())
                {
                    ostr << replaced->second;
                    record_masked(*argument, replaced->second);
                    continue;
                }

                if (secret_arguments.start <= i && i < secret_arguments.start + secret_arguments.count)
                {
                    const IAST * hidden = argument.get();
                    if (secret_arguments.are_named)
                    {
                        /// Print `key = ` only for a well-formed `key = value` argument. Anything else
                        /// swept into the named span (e.g. a positional literal between two named
                        /// secrets) may itself be the secret, so fail closed: emit only the hidden
                        /// marker below without echoing the argument.
                        const auto * func_ast = typeid_cast<const ASTFunction *>(argument.get());
                        if (func_ast && func_ast->name == "equals" && func_ast->arguments && func_ast->arguments->children.size() == 2)
                        {
                            func_ast->arguments->children[0]->format(ostr, settings, state, nested_dont_need_parens);
                            ostr << " = ";
                            hidden = func_ast->arguments->children[1].get();
                        }
                    }
                    if (!secret_arguments.replacement.empty())
                    {
                        const String replacement = secret_arguments.quote_replacement
                            ? quoteString(secret_arguments.replacement)
                            : secret_arguments.replacement;
                        ostr << replacement;
                        record_masked(*hidden, replacement);
                    }
                    else
                    {
                        ostr << HIDDEN_SECRET_LITERAL;
                        record_hidden(*hidden);
                    }
                    if (size <= secret_arguments.start + secret_arguments.count && !secret_arguments.are_named)
                    {
                        /// All other arguments should also be hidden.
                        for (size_t j = i + 1; j < size; ++j)
                            record_hidden(*arguments->children[j]);
                        /// A message can show the hidden arguments together, like `'a', 'b'`.
                        if (settings.hidden_secrets && i + 1 < size)
                        {
                            String hidden_arguments = argument->formatWithSecretsOneLine();
                            for (size_t j = i + 1; j < size; ++j)
                                hidden_arguments += ", " + arguments->children[j]->formatWithSecretsOneLine();
                            settings.hidden_secrets->addText(hidden_arguments);
                        }
                        break;
                    }
                    continue;
                }
            }

            nested_dont_need_parens.list_element_index = i;
            /// Mark that we're formatting an argument of this function (needed for IN operator parentheses)
            if (arguments->children.size() > 1)
                nested_dont_need_parens.current_function = this;
            /// The parser reads a bare interval kind as the unit of `dateDiff`: `dateDiff(second, a, b)` is
            /// `dateDiff('second', a, b)`. So an identifier with such a name is quoted. Parentheses around it are
            /// redundant and are not written.
            if (i == 0 && isDateDiffFunctionName(name))
            {
                const auto * identifier = argument->as<ASTIdentifier>();
                if (identifier && identifier->alias.empty() && isIntervalKindKeyword(identifier->name()))
                {
                    settings.writeIdentifier(ostr, identifier->name(), /*ambiguous=*/true);
                    continue;
                }
            }
            /// When formatting in function-call form (operators disabled, e.g. `EXPLAIN SYNTAX`),
            /// the function call's own `(arg1, arg2, ...)` parens already group each argument, so the
            /// argument's own `parenthesized` flag would emit redundant parens like
            /// `multiply((plus(1, 2)), 3)` for `(1 + 2) * 3`. Suppress them. We leave the normal
            /// formatting path (`allow_operators = true`) unchanged so non-`EXPLAIN SYNTAX` queries
            /// keep round-tripping the user's parens.
            FormatStateStacked argument_frame = nested_dont_need_parens;
            if (!frame.allow_operators)
                argument_frame.wrapped_in_parens = true;
            argument->format(ostr, settings, state, argument_frame);
        }

    }

    /// Aggregate function combinator: ORDER BY ... [LIMIT N] inside the function arguments.
    /// Example: groupArray(value ORDER BY ts DESC LIMIT 10).
    /// Must be printed BEFORE the closing parenthesis so the syntactic sugar round-trips correctly.
    if (hasOrderByCombinator())
    {
        ostr << " ORDER BY ";
        order_by_combinator_columns->format(ostr, settings, state, frame);
        if (auto limit = getOrderByCombinatorLimit())
            ostr << " LIMIT " << *limit;
    }

    if (wrap_arguments)
        writeASTNewLine(ostr, frame.indent);
    if (need_parens)
        ostr << ')';

    if (plain_not_call_needs_parens)
        ostr << ')';

    finishFormatWithWindow(ostr, settings, state, frame);
}

bool ASTFunction::hasSecretParts() const
{
    const auto secret_arguments = findSecretArguments(*this);
    return secret_arguments.hasSecrets() || (secret_arguments.hide_parameters && parameters && !parameters->children.empty())
        || childrenHaveSecretParts();
}

String getFunctionName(const IAST * ast)
{
    String res;
    if (tryGetFunctionNameInto(ast, res))
        return res;
    if (ast)
        throw Exception(ErrorCodes::UNEXPECTED_AST_STRUCTURE, "{} is not an function", ast->formatForErrorMessage());
    throw Exception(ErrorCodes::UNEXPECTED_AST_STRUCTURE, "AST node is nullptr");
}

std::optional<String> tryGetFunctionName(const IAST * ast)
{
    String res;
    if (tryGetFunctionNameInto(ast, res))
        return res;
    return {};
}

bool tryGetFunctionNameInto(const IAST * ast, String & name)
{
    if (ast)
    {
        if (const auto * node = ast->as<ASTFunction>())
        {
            name = node->name;
            return true;
        }
    }
    return false;
}

bool isASTLambdaFunction(const ASTFunction & function)
{
    if (function.name == "lambda" && function.arguments && function.arguments->children.size() == 2)
    {
        const auto * lambda_args_tuple = function.arguments->children.at(0)->as<ASTFunction>();
        return lambda_args_tuple && lambda_args_tuple->name == "tuple" && lambda_args_tuple->arguments
            && !lambda_args_tuple->parameters;
    }

    return false;
}

}
