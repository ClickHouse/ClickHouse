#include <Interpreters/pullUpTupleElementDefaults.h>

#include <Core/Names.h>
#include <DataTypes/DataTypeAggregateFunction.h>
#include <DataTypes/DataTypeFactory.h>
#include <Parsers/ASTColumnDeclaration.h>
#include <Parsers/ASTDataType.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTNameTypePair.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSubquery.h>
#include <Parsers/ASTTupleDataType.h>
#include <Parsers/ASTWithAlias.h>
#include <Common/Exception.h>

#include <algorithm>
#include <optional>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int NOT_IMPLEMENTED;
}

namespace
{

/// Helpers for pulling up DEFAULT expressions written inside Tuple data types to the column level.
/// For example, the column `c Tuple(a UInt8, s String DEFAULT 'Hello')` is normalized to
/// `c Tuple(a UInt8, s String) DEFAULT tuple(defaultValueOfTypeName('UInt8'), 'Hello')`.
/// See https://github.com/ClickHouse/ClickHouse/issues/2797.

/// Pin the aggregate-function state versions in a data type the same way they are going to be pinned
/// in the type of the column (see `InterpreterCreateQuery::getColumnType` and `AlterCommand::parse`).
void pinStateVersions(DataTypePtr & data_type, TupleElementDefaultStateVersion state_version)
{
    switch (state_version)
    {
        case TupleElementDefaultStateVersion::PinCurrent:
            pinCurrentStateVersionToAggregateFunctions(data_type);
            break;
        case TupleElementDefaultStateVersion::PinOldest:
            setVersionToAggregateFunctions(data_type, true);
            break;
        case TupleElementDefaultStateVersion::AsWritten:
            break;
    }
}

/// Build `defaultValueOfTypeName('<type>')` for the (already stripped) element type, used to fill
/// positions of a tuple that do not have an explicit DEFAULT. The type name is parsed back, so it is
/// formatted without `query_masking_rules` (unlike `formatForLogging`), which could alter it.
/// The built value is cast to the type of the column, which has the aggregate-function state versions
/// pinned according to `state_version`. A `Variant` alternative is matched by its exact name, so if the
/// pinning changes the type, the name of the pinned type is used, otherwise the type is kept as written.
ASTPtr makeDefaultValueOfType(const IAST & type, TupleElementDefaultStateVersion state_version)
{
    String type_name = type.formatWithSecretsOneLine();
    if (state_version != TupleElementDefaultStateVersion::AsWritten)
    {
        DataTypePtr data_type = DataTypeFactory::instance().get(type_name);
        const String unpinned_name = data_type->getName();
        pinStateVersions(data_type, state_version);
        if (data_type->getName() != unpinned_name)
            type_name = data_type->getName();
    }
    return makeASTFunction("defaultValueOfTypeName", make_intrusive<ASTLiteral>(type_name));
}

/// Build `tuple(e0, e1, ...)` where each element is either its explicit default expression or the
/// default value of its type.
ASTPtr makeTupleDefault(const ASTs & element_types, const ASTs & element_defaults, TupleElementDefaultStateVersion state_version)
{
    auto arguments = make_intrusive<ASTExpressionList>();
    arguments->children.reserve(element_defaults.size());
    for (size_t i = 0; i < element_defaults.size(); ++i)
    {
        if (element_defaults[i])
            arguments->children.push_back(element_defaults[i]);
        else
            arguments->children.push_back(makeDefaultValueOfType(*element_types[i], state_version));
    }

    auto function = make_intrusive<ASTFunction>();
    function->name = "tuple";
    function->arguments = arguments;
    function->children.push_back(arguments);
    return function;
}

/// Build `CAST(<expression>, '<type>')`. Used for a default pulled up out of a `Variant` alternative:
/// a value is convertible to a `Variant` only when its type is exactly one of the alternatives (they
/// are matched by name), so the built tuple has to be brought to the type of the alternative it came
/// from first. The name of the alternative is taken from the type as the column is going to have it:
/// the column type gets the aggregate-function state versions pinned according to `state_version`,
/// so an unversioned `AggregateFunction` written in the alternative may be spelled with a version in
/// the column type.
ASTPtr makeCastToType(ASTPtr expression, const ASTPtr & type, TupleElementDefaultStateVersion state_version)
{
    DataTypePtr data_type = DataTypeFactory::instance().get(type);
    pinStateVersions(data_type, state_version);
    return makeASTFunction("CAST", std::move(expression), make_intrusive<ASTLiteral>(data_type->getName()));
}

bool isLambda(const IAST & ast)
{
    const auto * function = ast.as<ASTFunction>();
    return function && function->name == "lambda" && function->arguments && function->arguments->children.size() == 2;
}

/// Collect the aliases of the subexpressions of an expression, e.g. `b` in `(1 AS b) + b`. An alias is
/// visible in the whole expression, so an identifier with this name refers to the aliased subexpression,
/// not to a column or a tuple element. The aliases in the body of a lambda are visible only in that lambda,
/// so they are not collected (the alias of a lambda itself is): `collectReferencedIdentifiers` binds them in the body.
void collectExpressionAliases(const IAST & ast, NameSet & aliases)
{
    /// A subquery has its own scope.
    if (ast.as<ASTSubquery>() || ast.as<ASTSelectWithUnionQuery>())
        return;

    if (const auto * with_alias = dynamic_cast<const ASTWithAlias *>(&ast))
    {
        String alias = with_alias->tryGetAlias();
        if (!alias.empty())
            aliases.insert(std::move(alias));
    }

    if (isLambda(ast))
        return;

    for (const auto & child : ast.children)
        collectExpressionAliases(*child, aliases);
}

/// Whether an identifier is bound to a name of the expression itself (an alias or a lambda parameter)
/// rather than referencing a column or a tuple element. An identifier is bound by its whole name or by
/// its leading parts, e.g. `x.n.v` is bound to the lambda parameter `x`, and `` `c.b`.x `` to the alias `c.b`.
/// An identifier carrying its own name as an alias (`b AS b`) still references `b`.
bool isBoundInExpression(const ASTIdentifier & identifier, const NameSet & bound)
{
    if (bound.empty() || identifier.tryGetAlias() == identifier.name())
        return false;

    String prefix;
    for (const auto & part : identifier.name_parts)
    {
        if (!prefix.empty())
            prefix += '.';
        prefix += part;
        if (bound.contains(prefix))
            return true;
    }
    return bound.contains(identifier.name());
}

/// Collect the names of identifiers referenced by an expression (for the ambiguity check below).
/// `names` receives the complete names of the referenced identifiers (`c.a` for both the compound
/// identifier `c.a` and the quoted `` `c.a` ``), `roots` receives the root of every compound identifier
/// (`c` for `c.a`). Lambda parameters (e.g. `x` in `arrayMap(x -> x + 1, arr)`) and expression aliases
/// (e.g. `b` in `(1 AS b) + b`) are local names, not references to columns or tuple elements, so they are
/// skipped while the free identifiers are still collected. `bound` holds the aliases of the expression
/// and the names currently bound by enclosing lambdas.
void collectReferencedIdentifiers(const IAST & ast, NameSet & names, NameSet & roots, NameSet & bound)
{
    if (isLambda(ast))
    {
        const auto * function = ast.as<ASTFunction>();
        /// The first argument of a lambda is always a `tuple(...)` of parameter identifiers; only
        /// its second argument (the body) can reference outer names.
        Names added;
        if (const auto * params = function->arguments->children[0]->as<ASTFunction>();
            params && params->name == "tuple" && params->arguments)
        {
            for (const auto & param : params->arguments->children)
                if (const auto * identifier = param->as<ASTIdentifier>())
                    if (bound.insert(identifier->name()).second)
                        added.push_back(identifier->name());
        }

        /// The aliases in the body of the lambda are bound in the body only.
        NameSet body_aliases;
        collectExpressionAliases(*function->arguments->children[1], body_aliases);
        for (const auto & alias : body_aliases)
            if (bound.insert(alias).second)
                added.push_back(alias);

        collectReferencedIdentifiers(*function->arguments->children[1], names, roots, bound);

        for (const auto & name : added)
            bound.erase(name);
        return;
    }

    if (const auto * identifier = ast.as<ASTIdentifier>())
    {
        /// The leading parts of a compound identifier (`x` in `x.y`) determine what it refers to: if they
        /// are a bound alias or lambda parameter, the whole reference is local and must not be collected.
        if (!isBoundInExpression(*identifier, bound))
        {
            names.insert(identifier->name());
            if (!identifier->name_parts.empty())
                roots.insert(identifier->name_parts.front());
        }
        return;
    }

    for (const auto & child : ast.children)
        collectReferencedIdentifiers(*child, names, roots, bound);
}

/// The functions whose calls the pull-up generates, see `makeTupleDefault`, `makeDefaultValueOfType` and `makeCastToType`.
const std::vector<String> & generatedFunctionNames()
{
    static const std::vector<String> names{"tuple", "defaultValueOfTypeName", "CAST"};
    return names;
}

/// Collect the names of the functions called in an expression, including in the bodies of the lambdas.
void collectCalledFunctionNames(const IAST & ast, NameSet & names)
{
    /// A subquery has its own scope.
    if (ast.as<ASTSubquery>() || ast.as<ASTSelectWithUnionQuery>())
        return;

    if (const auto * function = ast.as<ASTFunction>())
        names.insert(function->name);

    for (const auto & child : ast.children)
        collectCalledFunctionNames(*child, names);
}

[[noreturn]] void throwSelfReference(const String & column_name)
{
    throw Exception(ErrorCodes::BAD_ARGUMENTS,
        "DEFAULT expression inside the data type of column '{}' references the column itself. "
        "A default expression cannot depend on the column it defines.",
        column_name);
}

/// A DEFAULT expression may reference other columns of the table, but not elements of the tuple it
/// is written in, nor elements of an enclosing tuple: after the pull-up such a reference would be
/// resolved against the table columns, so a name that collides with a visible element name is
/// ambiguous and is rejected. Only the element names visible at the place of the default are
/// considered - elements of unrelated (sibling or deeper) tuples cannot be referenced at all, so
/// reusing their names elsewhere in the table is not ambiguous.
void checkDefaultDoesNotReferenceElements(
    const IAST & expression, const NameSet & visible_element_names, const String & column_name, NameSet & subcolumn_references)
{
    NameSet referenced;
    NameSet referenced_roots;
    NameSet bound;
    collectExpressionAliases(expression, bound);

    /// The pull-up wraps the defaults into calls of `tuple`, `defaultValueOfTypeName` and `CAST`, which share the scope
    /// of the defaults. A function call is resolved to a lambda with the same alias, if there is one, so an alias with
    /// the name of a generated function (`(x -> 7) AS defaultValueOfTypeName`) would silently change the built default.
    /// The aliases in the body of a lambda are local to it, so they cannot interfere and are not collected.
    for (const auto & generated_function : generatedFunctionNames())
        if (bound.contains(generated_function))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "DEFAULT expression inside the data type of column '{}' defines the alias '{}', which is the name of a function "
                "used to build the default value of the column. Use a different alias.",
                column_name, generated_function);

    collectReferencedIdentifiers(expression, referenced, referenced_roots, bound);

    /// The default cannot reference the column it is written in, neither directly (`c`) nor through
    /// subcolumn syntax (`c.a`, or the quoted spelling `` `c.a` ``): after the pull-up it becomes a
    /// self-referential column-level default. A name with the `<column>.` prefix, quoted or not, may
    /// as well be an independent column named `c.a`, so it is a self-reference unless a table column
    /// has exactly this name. That is why only the complete names are checked here, not the roots of
    /// compound identifiers. The table columns are known only to the caller, so such names are
    /// collected into `subcolumn_references` and checked by `pullUpTupleElementDefaults`. This has to be rejected
    /// here: the cycle detection in `ColumnsDescription` compares whole identifiers, so it does not
    /// recognize `c.a` as a reference to the column `c`, and the failure would be deferred to the first
    /// insert that omits the column.
    const String column_subcolumn_prefix = column_name + ".";
    for (const auto & name : referenced)
    {
        if (name == column_name)
            throwSelfReference(column_name);
        if (name.starts_with(column_subcolumn_prefix))
            subcolumn_references.insert(name);
    }

    /// The roots of compound identifiers are checked for the ambiguity as well: in `a.b`, `a` may be
    /// an element name.
    for (const NameSet * names : {&referenced, &referenced_roots})
        for (const auto & name : *names)
            if (visible_element_names.contains(name))
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "DEFAULT expression inside the data type of column '{}' references '{}', which is a tuple/nested "
                    "element name. Default expressions cannot reference other elements of the same tuple/nested, and a "
                    "reference that collides with an element name is ambiguous.",
                    column_name, name);
}

/// Strip the DEFAULT expression from a name-type pair (turning it back into a plain element).
void stripDefaultFromNameTypePair(ASTNameTypePair & pair)
{
    pair.default_expression = nullptr;
    pair.children.clear();
    if (pair.type)
        pair.children.push_back(pair.type);
}

/// A type that already admits NULL and must not be wrapped again: `Nullable(...)`,
/// `LowCardinality(Nullable(...))`, or a type that carries NULL as one of its own values and cannot
/// be placed inside `Nullable` at all - `Variant(...)` and `Dynamic`.
/// `SimpleAggregateFunction(f, T)` is a transparent wrapper: its storage type is `T`, so it is
/// already nullable exactly when `T` is.
bool typeIsAlreadyNullable(const ASTPtr & type)
{
    const auto * data_type = type->as<ASTDataType>();
    if (!data_type)
        return false;

    if (data_type->name == "Nullable" || data_type->name == "Variant" || data_type->name == "Dynamic")
        return true;

    const auto arguments = data_type->getArguments();

    if (data_type->name == "LowCardinality")
    {
        if (arguments && arguments->children.size() == 1)
            if (const auto * inner = arguments->children[0]->as<ASTDataType>())
                return inner->name == "Nullable";
    }

    if (data_type->name == "SimpleAggregateFunction")
    {
        /// The first argument is the aggregate function, the second one is the storage type.
        if (arguments && arguments->children.size() >= 2)
            return typeIsAlreadyNullable(arguments->children[1]);
    }

    return false;
}

/// Match the `DEFAULT NULL` normalization for ordinary column declarations: NULL defaults promote
/// a non-nullable type to Nullable. LowCardinality can only wrap Nullable, not the other way round.
ASTPtr makeNullableType(ASTPtr type)
{
    if (const auto * data_type = type->as<ASTDataType>(); data_type && data_type->name == "LowCardinality")
    {
        const auto arguments = data_type->getArguments();
        if (arguments && arguments->children.size() == 1)
            return makeASTDataType("LowCardinality", makeASTDataType("Nullable", arguments->children[0]));
    }

    return makeASTDataType("Nullable", std::move(type));
}

bool isLiteralNull(const ASTPtr & expression)
{
    const auto * literal = expression ? expression->as<ASTLiteral>() : nullptr;
    return literal && literal->value.isNull();
}

/// A pure presence test: whether a data type AST contains a DEFAULT expression on any tuple element,
/// at any depth. Unlike `buildAndStripTupleDefaults` it neither modifies the type nor validates the
/// defaults it finds, so a wrapper that does not support defaults at all reports `NOT_IMPLEMENTED`
/// uniformly instead of a validation error (ambiguity, self-reference) of a default inside it.
bool typeContainsTupleElementDefaults(const IAST & type)
{
    if (const auto * pair = type.as<ASTNameTypePair>(); pair && pair->default_expression)
        return true;

    for (const auto & child : type.children)
        if (typeContainsTupleElementDefaults(*child))
            return true;
    return false;
}

/// Recursively walk a data type AST, building a column-level default expression from any DEFAULT
/// expressions reachable through a chain of Tuples and stripping them from the type. Returns the
/// default-value expression if the type (recursively) contains DEFAULTs, otherwise nullptr.
///
/// A DEFAULT inside a non-Tuple wrapper (Array, Map, Nested, ...) cannot be represented as a static
/// column default, so it is rejected with NOT_IMPLEMENTED.
///
/// `outer_element_names` holds the element names visible at this point of the walk (the elements of
/// the enclosing tuples); every explicit default is checked against the names visible where it is
/// written, which is why the check happens here rather than in the caller.
ASTPtr buildAndStripTupleDefaults(
    IAST & type,
    const NameSet & outer_element_names,
    const String & column_name,
    TupleElementDefaultStateVersion state_version,
    NameSet & subcolumn_references)
{
    /// Named/unnamed tuple parsed via the fast path (ASTTupleDataType). It never carries DEFAULTs
    /// directly (those force the generic parser path), but its element types might contain them.
    if (auto * tuple = type.as<ASTTupleDataType>())
    {
        NameSet element_names = outer_element_names;
        for (const auto & name : tuple->element_names)
            if (!name.empty())
                element_names.insert(name);

        const auto arguments = tuple->getArguments();
        if (!arguments)
            return nullptr;

        bool has_default = false;
        ASTs element_defaults(arguments->children.size());
        for (size_t i = 0; i < arguments->children.size(); ++i)
        {
            element_defaults[i] = buildAndStripTupleDefaults(
                *arguments->children[i], element_names, column_name, state_version, subcolumn_references);
            has_default |= element_defaults[i] != nullptr;
        }

        if (!has_default)
            return nullptr;
        return makeTupleDefault(arguments->children, element_defaults, state_version);
    }

    auto * data_type = type.as<ASTDataType>();
    if (!data_type)
        return nullptr;

    const auto arguments = data_type->getArguments();

    /// Generic Tuple parsed via the fallback path: elements are ASTNameTypePair (possibly with a
    /// DEFAULT) or bare types.
    if (data_type->name == "Tuple")
    {
        if (!arguments)
            return nullptr;

        /// Collect the names of all elements of this tuple first: a default written on the first
        /// element is equally ambiguous with respect to the name of the last one.
        NameSet element_names = outer_element_names;
        for (const auto & child : arguments->children)
            if (const auto * pair = child->as<ASTNameTypePair>(); pair && !pair->name.empty())
                element_names.insert(pair->name);

        bool has_default = false;
        ASTs element_types(arguments->children.size());
        ASTs element_defaults(arguments->children.size());
        for (size_t i = 0; i < arguments->children.size(); ++i)
        {
            ASTPtr & child = arguments->children[i];
            if (auto * pair = child->as<ASTNameTypePair>())
            {
                ASTPtr explicit_default = pair->default_expression;
                ASTPtr nested_default = buildAndStripTupleDefaults(
                    *pair->type, element_names, column_name, state_version, subcolumn_references);

                if (explicit_default && nested_default)
                    throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "Tuple element '{}' has both a DEFAULT expression and DEFAULT expressions inside its type",
                        pair->name);

                if (explicit_default)
                {
                    checkDefaultDoesNotReferenceElements(*explicit_default, element_names, column_name, subcolumn_references);
                    if (isLiteralNull(explicit_default) && !typeIsAlreadyNullable(pair->type))
                        pair->type = makeNullableType(pair->type);
                    stripDefaultFromNameTypePair(*pair);
                }

                element_types[i] = pair->type;
                element_defaults[i] = explicit_default ? explicit_default : nested_default;
            }
            else
            {
                element_types[i] = child;
                element_defaults[i] = buildAndStripTupleDefaults(*child, element_names, column_name, state_version, subcolumn_references);
            }
            has_default |= element_defaults[i] != nullptr;
        }

        if (!has_default)
            return nullptr;
        return makeTupleDefault(element_types, element_defaults, state_version);
    }

    /// Nested: collect element names and reject any DEFAULT (it is Array(Tuple(...)) and a scalar
    /// element default cannot be a static array column default).
    if (data_type->name == "Nested")
    {
        if (arguments)
        {
            for (const auto & child : arguments->children)
            {
                auto * pair = child->as<ASTNameTypePair>();
                if (!pair)
                    continue;

                /// A default anywhere inside is rejected, so only its presence is tested: `NOT_IMPLEMENTED`
                /// is the accurate diagnostic here, not an ambiguity or self-reference error.
                if (typeContainsTupleElementDefaults(*pair))
                    throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                        "DEFAULT expressions inside Nested are not supported (found for element '{}'). "
                        "Only Tuple supports DEFAULT expressions for its elements.",
                        pair->name);
            }
        }
        return nullptr;
    }

    /// Nullable is a transparent wrapper: a DEFAULT inside Nullable(Tuple(...)) (enabled by the
    /// enable_nullable_tuple_type setting) is representable as the same column-level tuple(...)
    /// default, which is then cast to the nullable tuple type. If the setting is off, the
    /// Nullable(Tuple) type itself is rejected later during type validation.
    if (data_type->name == "Nullable")
    {
        if (!arguments || arguments->children.size() != 1)
            return nullptr;
        return buildAndStripTupleDefaults(*arguments->children[0], outer_element_names, column_name, state_version, subcolumn_references);
    }

    /// Variant is a transparent wrapper as well: a value of one of its alternatives is a valid value
    /// of the whole Variant, so a DEFAULT inside `Variant(..., Tuple(...))` is representable as the
    /// column-level default of that alternative. Conversion to a Variant requires the value to have
    /// exactly the type of an alternative, so the pulled-up tuple is cast to the alternative type
    /// before it becomes the column default.
    if (data_type->name == "Variant")
    {
        if (!arguments)
            return nullptr;

        ASTPtr result;
        for (const auto & child : arguments->children)
        {
            ASTPtr alternative_default = buildAndStripTupleDefaults(
                *child, outer_element_names, column_name, state_version, subcolumn_references);
            if (!alternative_default)
                continue;

            if (result)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "DEFAULT expressions inside the data type of column '{}' are written in more than one alternative "
                    "of a Variant. A column has a single default value, so at most one alternative may define it.",
                    column_name);

            result = makeCastToType(std::move(alternative_default), child, state_version);
        }
        return result;
    }

    /// SimpleAggregateFunction is a transparent wrapper too: the column stores plain values of its
    /// storage type, which is the first type argument (`DataTypeCustomSimpleAggregateFunction::create`
    /// takes `argument_types[0]` as the storage type), and a plain value casts into the
    /// SimpleAggregateFunction type. So a DEFAULT inside `SimpleAggregateFunction(f, Tuple(...))` is
    /// representable as the column-level default built from the storage type. Further type arguments
    /// (if any) do not describe the stored value, so a DEFAULT inside them is not representable.
    if (data_type->name == "SimpleAggregateFunction")
    {
        if (!arguments || arguments->children.size() < 2)
            return nullptr;

        /// children[0] is the aggregate function, children[1] is the storage type.
        ASTPtr result = buildAndStripTupleDefaults(
            *arguments->children[1], outer_element_names, column_name, state_version, subcolumn_references);

        for (size_t i = 2; i < arguments->children.size(); ++i)
        {
            /// As for `Nested`: only the presence is tested, so that an unsupported default is reported as such.
            if (typeContainsTupleElementDefaults(*arguments->children[i]))
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "DEFAULT expressions are not supported inside an argument type of SimpleAggregateFunction other "
                    "than the first one (the storage type)");
        }
        return result;
    }

    /// Any other composite type (Array, Map, LowCardinality, ...): a DEFAULT inside is not
    /// representable as a static column default.
    if (arguments)
    {
        for (const auto & child : arguments->children)
        {
            /// As for `Nested`: only the presence is tested, so that an unsupported default is reported as such.
            if (typeContainsTupleElementDefaults(*child))
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "DEFAULT expressions inside {} are not supported; they are only supported inside Tuple",
                    data_type->name);
        }
    }
    return nullptr;
}

}

bool pullUpTupleElementDefaults(
    ASTColumnDeclaration & col_decl, TupleElementDefaultStateVersion state_version, const IsTableColumn & is_table_column)
{
    auto type = col_decl.getType();
    if (!type)
        return false;

    /// The ambiguity check for the individual defaults happens during the walk, where the set of
    /// element names visible at each default is known.
    NameSet subcolumn_references;
    ASTPtr built_default = buildAndStripTupleDefaults(*type, {}, col_decl.name, state_version, subcolumn_references);
    if (!built_default)
        return false;

    /// A name with the `<column>.` prefix may belong to another column with a dotted name: either it is
    /// exactly the name of a table column (`c.n`), or a subcolumn of such a column (`c.n.x` of the column
    /// `c.n`, `c.a.size0` of the column `c.a`). An exact column name takes precedence over a subcolumn, as
    /// in `ColumnsDescription::tryGetColumn`. Otherwise the name is owned by the column being defined, so it
    /// is a self-reference. Whether the name is a subcolumn of the type written here is deliberately not
    /// required: the type is not final yet. It may still be wrapped in `Nullable` (by the `NULL` modifier or
    /// `data_type_default_nullable`), which adds the `null` subcolumn, and a later `MODIFY COLUMN` of the
    /// same query may change it while keeping this default. A name which is owned neither by another column
    /// nor by this one cannot be resolved in any case, so rejecting it does not reject a valid default.
    /// `is_table_column` is called only for such a name, so it is not called for a default that does not need it.
    std::optional<DataTypePtr> written_type;
    for (const auto & name : subcolumn_references)
    {
        if (!is_table_column)
            throwSelfReference(col_decl.name);

        if (is_table_column(name))
            continue;

        /// Look for another column owning the name as its subcolumn: a table column named by a proper
        /// prefix of the name that ends at a dot and is longer than the name of this column.
        bool owned_by_other_column = false;
        for (size_t pos = name.find('.', col_decl.name.size() + 1); pos != String::npos; pos = name.find('.', pos + 1))
        {
            if (is_table_column(name.substr(0, pos)))
            {
                owned_by_other_column = true;
                break;
            }
        }

        if (!owned_by_other_column)
            throwSelfReference(col_decl.name);

        /// If the column being defined has such a subcolumn as well, the name is ambiguous: both columns
        /// register a subcolumn with this name, and which of them it resolves to depends on the order of the
        /// columns. Reject it rather than risk a self-referential default.
        if (!written_type)
            written_type = DataTypeFactory::instance().get(type);
        if ((*written_type)->hasSubcolumn(name.substr(col_decl.name.size() + 1)))
            throwSelfReference(col_decl.name);
    }

    if (col_decl.default_specifier != ColumnDefaultSpecifier::Empty || col_decl.getDefaultExpression())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Column '{}' cannot have both a column-level default and DEFAULT expressions inside its data type",
            col_decl.name);

    col_decl.setDefaultExpression(std::move(built_default));
    col_decl.default_specifier = ColumnDefaultSpecifier::Default;
    return true;
}

void collectTupleElementDefaults(const IAST & type, ASTs & defaults)
{
    if (const auto * pair = type.as<ASTNameTypePair>(); pair && pair->default_expression)
        defaults.push_back(pair->default_expression);

    for (const auto & child : type.children)
        collectTupleElementDefaults(*child, defaults);
}

bool definesAliasOfGeneratedFunction(const IAST & expression)
{
    NameSet aliases;
    collectExpressionAliases(expression, aliases);
    return std::ranges::any_of(generatedFunctionNames(), [&](const String & name) { return aliases.contains(name); });
}

void checkGeneratedFunctionsAreNotCaptured(const std::vector<ColumnDefaultForCaptureCheck> & defaults)
{
    std::vector<NameSet> generated_aliases(defaults.size());
    std::vector<NameSet> generated_calls(defaults.size());
    for (size_t i = 0; i < defaults.size(); ++i)
    {
        if (!defaults[i].expression)
            continue;

        NameSet aliases;
        collectExpressionAliases(*defaults[i].expression, aliases);
        NameSet calls;
        collectCalledFunctionNames(*defaults[i].expression, calls);
        for (const auto & generated_function : generatedFunctionNames())
        {
            if (aliases.contains(generated_function))
                generated_aliases[i].insert(generated_function);
            if (calls.contains(generated_function))
                generated_calls[i].insert(generated_function);
        }
    }

    for (size_t caller = 0; caller < defaults.size(); ++caller)
    {
        for (const auto & function_name : generated_calls[caller])
        {
            for (size_t owner = 0; owner < defaults.size(); ++owner)
            {
                if (defaults[owner].column_name == defaults[caller].column_name)
                    continue;
                if (!defaults[caller].pulled_up && !defaults[owner].is_new)
                    continue;
                /// The default of a hidden column is not checked against a new alias: the exception would reveal
                /// that it calls the function.
                if (!defaults[caller].visible && !defaults[caller].pulled_up)
                    continue;
                if (!generated_aliases[owner].contains(function_name))
                    continue;
                if (!defaults[owner].visible)
                    throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "The default expression of column '{}' is built from the DEFAULT expressions inside its data type "
                        "with the function '{}', and the default expression of another column of the table defines an alias "
                        "with this name. The defaults of the columns share the aliases, so the alias would replace the function.",
                        defaults[caller].column_name, function_name);
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "The default expression of column '{}' defines the alias '{}', which is the name of a function used to "
                    "build the default value of column '{}' from the DEFAULT expressions inside its data type. The defaults "
                    "of the columns share the aliases, so the alias would replace the function. Use a different alias.",
                    defaults[owner].column_name, function_name, defaults[caller].column_name);
            }
        }
    }
}

void addColumnNamesOfDeclaration(const ASTColumnDeclaration & col_decl, bool flatten_nested, NameSet & names)
{
    if (flatten_nested)
    {
        /// `ColumnsDescription::flattenNested` replaces a `Nested` column with a column per element.
        const auto * data_type = col_decl.getType() ? col_decl.getType()->as<ASTDataType>() : nullptr;
        const auto arguments = data_type && data_type->name == "Nested" ? data_type->getArguments() : nullptr;
        if (arguments && !arguments->children.empty())
        {
            Names element_names;
            for (const auto & child : arguments->children)
            {
                const auto * pair = child->as<ASTNameTypePair>();
                if (!pair || pair->name.empty())
                {
                    /// Not flattened without explicit element names.
                    element_names.clear();
                    break;
                }
                element_names.push_back(pair->name);
            }

            if (!element_names.empty())
            {
                for (const auto & element_name : element_names)
                    names.insert(col_decl.name + "." + element_name);
                return;
            }
        }
    }

    names.insert(col_decl.name);
}

void pullUpTupleElementDefaultsInColumnList(const IAST & columns, TupleElementDefaultStateVersion state_version, bool flatten_nested)
{
    NameSet table_column_names;
    for (const auto & column : columns.children)
        addColumnNamesOfDeclaration(column->as<const ASTColumnDeclaration &>(), flatten_nested, table_column_names);

    std::vector<ColumnDefaultForCaptureCheck> defaults;
    bool has_pulled_up = false;
    for (const auto & column : columns.children)
    {
        auto & col_decl = column->as<ASTColumnDeclaration &>();
        const bool pulled_up = pullUpTupleElementDefaults(
            col_decl,
            state_version,
            [&](const String & name) { return table_column_names.contains(name); });
        has_pulled_up |= pulled_up;
        if (const auto & expression = col_decl.getDefaultExpression())
            defaults.push_back({col_decl.name, expression.get(), pulled_up, /*is_new=*/ false});
    }

    if (has_pulled_up)
        checkGeneratedFunctionsAreNotCaptured(defaults);
}

}
