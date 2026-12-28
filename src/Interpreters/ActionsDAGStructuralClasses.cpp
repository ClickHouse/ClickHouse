#include <Interpreters/ActionsDAGStructuralClasses.h>

#include <Columns/ColumnConst.h>
#include <Columns/ColumnFunction.h>
#include <Columns/ColumnNullable.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/Utils.h>
#include <Functions/FunctionsMiscellaneous.h>
#include <Functions/IFunction.h>
#include <Common/SipHash.h>

#include <limits>
#include <stack>

namespace DB
{

namespace
{

/// The column of a constant node, or nullptr. A set (`IN`) is a dummy column without a value.
const IColumn * tryGetConstantData(const ActionsDAG::Node & node)
{
    if (!node.column)
        return nullptr;

    const auto * column_const = typeid_cast<const ColumnConst *>(node.column.get());
    if (!column_const || (column_const->getDataColumn().isDummy() && !typeid_cast<const ColumnFunction *>(&column_const->getDataColumn())))
        return nullptr;

    return &column_const->getDataColumn();
}

/// A constant with a value that a function can compare: not a folded lambda.
bool isValueConstant(const ActionsDAG::Node & node)
{
    const auto * data = tryGetConstantData(node);
    return data && !typeid_cast<const ColumnFunction *>(data);
}

/// A folded lambda: a constant `ColumnFunction` of a `FunctionExpression`.
const FunctionExpression * tryGetFoldedLambda(const IColumn & data, const ColumnFunction *& column_function)
{
    column_function = typeid_cast<const ColumnFunction *>(&data);
    if (!column_function)
        return nullptr;
    return typeid_cast<const FunctionExpression *>(column_function->getFunction().get());
}

UInt64 hashConstant(const IDataType & type, const IColumn & data)
{
    SipHash hash;
    type.updateHash(hash);
    data.updateHashWithValue(0, hash);
    return hash.get64();
}

UInt128 hashFunctionState(const IFunctionBase & function)
{
    SipHash hash;
    function.updateHash(hash);
    return hash.get128();
}

/// Whether the remainder of a division by the constant second argument fits in `type`. `moduloLegacy` gives the remainder of
/// `modulo` in a narrower type, e.g. `Int8` instead of `Int16` for an `Int64`, and it wraps if the remainder does not fit.
bool remainderFits(const ColumnsWithTypeAndName & arguments, const IDataType & type)
{
    if (arguments.size() != 2 || !arguments[1].column || !isInteger(type))
        return false;

    const Field divisor = (*arguments[1].column)[0];
    UInt64 max_remainder = 0;
    if (divisor.getType() == Field::Types::UInt64 && divisor.safeGet<UInt64>() != 0)
        max_remainder = divisor.safeGet<UInt64>() - 1;
    else if (divisor.getType() == Field::Types::Int64 && divisor.safeGet<Int64>() > 0)
        max_remainder = static_cast<UInt64>(divisor.safeGet<Int64>() - 1);
    else if (divisor.getType() == Field::Types::Int64 && divisor.safeGet<Int64>() < 0)
        max_remainder = static_cast<UInt64>(-(divisor.safeGet<Int64>() + 1));
    else
        return false;

    const size_t bits = type.getSizeOfValueInMemory() * 8;
    if (bits > 64)
        return true;

    const bool is_signed = !type.isValueRepresentedByUnsignedInteger();
    const UInt64 max_value = is_signed ? (1ULL << (bits - 1)) - 1 : (bits == 64 ? std::numeric_limits<UInt64>::max() : (1ULL << bits) - 1);
    return max_remainder <= max_value;
}

}

ActionsDAGStructuralClasses::ActionsDAGStructuralClasses(Options options_)
    : options(std::move(options_))
{
}

void ActionsDAGStructuralClasses::addNodes(const ActionsDAG & dag)
{
    Scope scope{.node_classes = node_classes, .keep = true};
    for (const auto & node : dag.getNodes())
        addSubtree(&node, scope);
}

ActionsDAGStructuralClasses::ClassId ActionsDAGStructuralClasses::addSubtree(const Node * root)
{
    Scope scope{.node_classes = temporary_node_classes, .kept_node_classes = &node_classes};
    return addSubtree(root, scope);
}

ActionsDAGStructuralClasses::ClassId ActionsDAGStructuralClasses::addSubtree(const Node * root, Scope & scope)
{
    /// A post-order walk, so that the arguments have classes before the functions that read them.
    std::stack<std::pair<const Node *, bool>> stack;
    stack.emplace(root, false);
    while (!stack.empty())
    {
        auto [node, children_done] = stack.top();
        stack.pop();

        if (scope.tryGet(node))
            continue;

        if (children_done)
        {
            auto classes = classify(*node, scope);
            scope.node_classes.emplace(node, classes);
            continue;
        }

        stack.emplace(node, true);
        for (const auto * child : node->children)
            if (!scope.tryGet(child))
                stack.emplace(child, false);
    }

    return scope.get(root).main;
}

const ActionsDAGStructuralClasses::NodeClasses * ActionsDAGStructuralClasses::tryGetNodeClasses(const Node * node) const
{
    if (auto it = node_classes.find(node); it != node_classes.end())
        return &it->second;
    if (auto it = temporary_node_classes.find(node); it != temporary_node_classes.end())
        return &it->second;
    return nullptr;
}

std::optional<ActionsDAGStructuralClasses::ClassId> ActionsDAGStructuralClasses::tryGetClass(const Node * node) const
{
    const auto * classes = tryGetNodeClasses(node);
    if (!classes)
        return {};
    return classes->main;
}

std::optional<ActionsDAGStructuralClasses::ClassId> ActionsDAGStructuralClasses::tryGetSubstituteClass(const Node * node) const
{
    const auto * classes = tryGetNodeClasses(node);
    if (!classes)
        return {};
    return classes->substitute;
}

ActionsDAGStructuralClasses::NodeClasses ActionsDAGStructuralClasses::classify(const Node & node, Scope & scope)
{
    using ActionType = ActionsDAG::ActionType;

    if (node.type == ActionType::ALIAS)
        return scope.get(node.children.front());

    /// These nodes give another value for the same input.
    if (node.type == ActionType::ARRAY_JOIN || node.type == ActionType::PLACEHOLDER || !node.isDeterministic())
        return {.main = createClass(), .substitute = {}};

    if (node.type == ActionType::INPUT)
        return {.main = getInputClass(node, scope), .substitute = {}};

    /// A folded function is a constant too: a key can have `toUInt128(1)` where a predicate has the constant `1_UInt128`.
    if (const auto * data = tryGetConstantData(node))
    {
        const ColumnFunction * column_function = nullptr;
        if (const auto * expression = tryGetFoldedLambda(*data, column_function))
        {
            std::vector<ClassId> captured_classes;
            for (const auto & captured : column_function->getCapturedColumns())
            {
                const auto * captured_const = typeid_cast<const ColumnConst *>(captured.column.get());
                const IColumn & captured_data = captured_const ? captured_const->getDataColumn() : *captured.column;
                if (captured_data.size() != 1)
                    return {.main = createClass(), .substitute = {}};
                captured_classes.push_back(getConstantClass(captured.type, captured_data, scope.keep));
            }

            return {
                .main = getLambdaClass(
                    expression->getCapture(), expression->getActionsDAGForSemanticAnalysis(), std::move(captured_classes), node.result_type, scope),
                .substitute = {}};
        }

        return {.main = getConstantClass(node.result_type, *data, scope.keep), .substitute = {}};
    }

    /// A set (`IN`) has no value to compare. A function that reads a set is in a class of its own too, because the class of
    /// the set is unique.
    if (node.type != ActionType::FUNCTION || !node.function_base)
        return {.main = createClass(), .substitute = {}};

    if (const auto * capture = typeid_cast<const FunctionCapture *>(node.function_base.get()))
    {
        std::vector<ClassId> captured_classes;
        for (const auto * child : node.children)
            captured_classes.push_back(scope.get(child).main);

        return {
            .main = getLambdaClass(
                capture->getCapture(), capture->getActionsDAGForSemanticAnalysis(), std::move(captured_classes), node.result_type, scope),
            .substitute = {}};
    }

    NodeClasses result{.main = getFunctionClass(node, scope, /*substitute=*/false), .substitute = {}};

    const auto function_name = node.function_base->getName();
    bool has_substitute = std::ranges::any_of(options.function_substitutions, [&](const auto & substitution) { return substitution.first == function_name; });
    for (const auto * child : node.children)
        has_substitute = has_substitute || scope.get(child).substitute.has_value();

    if (has_substitute)
        result.substitute = getFunctionClass(node, scope, /*substitute=*/true);

    return result;
}

ActionsDAGStructuralClasses::ClassId ActionsDAGStructuralClasses::getInputClass(const Node & node, const Scope & scope)
{
    /// In the body of a lambda, the inputs are the captured columns and the lambda arguments.
    if (scope.input_classes)
    {
        auto it = scope.input_classes->find(node.result_name);
        return it == scope.input_classes->end() ? createClass() : it->second;
    }

    /// The inputs with one name read one column, and its values do not depend on the wrappers, the time zone or the custom name of
    /// the type: e.g. a data lake makes the partition key without `Nullable`. A function of the inputs still needs the same types.
    /// With `Options::match_inputs_by_name`, the other types are in the class too.
    const auto remove_wrappers = [](const DataTypePtr & type) { return removeNullable(removeLowCardinality(type)); };
    if (auto it = inputs_by_name.find(node.result_name); it != inputs_by_name.end())
        for (const auto & input : it->second)
            if (options.match_inputs_by_name || remove_wrappers(input.type)->equals(*remove_wrappers(node.result_type)))
                return input.class_id;

    if (!scope.keep)
        return createClass();

    auto & inputs = inputs_by_name[node.result_name];
    inputs.push_back({.type = node.result_type, .class_id = createClass()});
    return inputs.back().class_id;
}

ActionsDAGStructuralClasses::ClassId ActionsDAGStructuralClasses::getConstantClass(const DataTypePtr & type, const IColumn & data, bool keep)
{
    /// A value does not depend on `Nullable` and `LowCardinality`. A NULL keeps its type.
    DataTypePtr value_type = type;
    ColumnPtr value = data.convertToFullColumnIfLowCardinality();
    value_type = removeLowCardinality(value_type);
    if (const auto * nullable = typeid_cast<const ColumnNullable *>(value.get()); nullable && !nullable->isNullAt(0))
    {
        value = nullable->getNestedColumnPtr();
        value_type = removeNullable(value_type);
    }

    /// A constant that cannot be compared, e.g. a state of an aggregate function, is in a class of its own.
    if (!value_type->isComparable())
        return createClass();

    /// Only a constant of the same type can be in the class. If the hash of the same value is different, the constant only gets a
    /// class of its own, and a predicate does not match the key. The calls compare their constant arguments without the classes
    /// (see `getFunctionClass`).
    const UInt64 hash = hashConstant(*value_type, *value);
    if (auto it = constants_by_hash.find(hash); it != constants_by_hash.end())
        for (const auto & constant : it->second)
            if (isSameTypeWithTimeZones(*constant.type, *value_type) && isSameValue(*constant.column, *constant.type, 0, *value, *value_type, 0))
                return constant.class_id;

    if (!keep)
        return createClass();

    auto & constants = constants_by_hash[hash];
    constants.push_back({.type = value_type, .column = value, .class_id = createClass()});
    return constants.back().class_id;
}

ActionsDAGStructuralClasses::ClassId ActionsDAGStructuralClasses::getFunctionClass(const Node & node, const Scope & scope, bool substitute)
{
    String function_name = node.function_base->getName();
    if (substitute)
    {
        for (const auto & [from, to] : options.function_substitutions)
            if (function_name == from)
                function_name = to;
    }

    /// A substitute function can have another result type, e.g. for `Int64 % 16` `moduloLegacy` gives `Int8` and `modulo` gives
    /// `Int16`. Its calls are compared without the result type if the remainder fits in both types.
    const bool ignore_result_type
        = std::ranges::any_of(options.function_substitutions, [&](const auto & substitution) { return substitution.second == function_name; });

    /// For example, `formatRow` writes the names of its arguments into the result. See `IFunctionBase::dependsOnArgumentNames`.
    const bool with_names = node.function_base->dependsOnArgumentNames();

    FunctionCall call{
        .function = node.function_base,
        .state_hash = options.compare_function_state ? hashFunctionState(*node.function_base) : UInt128{},
        .arguments = {},
        .result_type = node.result_type,
        .argument_classes = {},
        .argument_names = {},
        .class_id = 0};

    for (const auto * child : node.children)
    {
        const auto * argument = child->getWithoutAlias();
        const bool is_constant = isValueConstant(*argument);
        call.arguments.push_back({is_constant ? argument->column : nullptr, argument->result_type, argument->result_name});

        const auto & classes = scope.get(child);
        call.argument_classes.push_back(substitute && classes.substitute ? *classes.substitute : classes.main);

        if (with_names)
            call.argument_names.push_back(child->result_name);
    }

    const auto remove_wrappers = [](const DataTypePtr & type) { return removeNullable(removeLowCardinality(type)); };

    auto matches = [&](const FunctionCall & other)
    {
        if (other.state_hash != call.state_hash || other.argument_names != call.argument_names || other.arguments.size() != call.arguments.size()
            || !haveSameImplicitTimeZones(*other.result_type, *call.result_type))
            return false;

        if (!isSameType(*remove_wrappers(other.result_type), *remove_wrappers(call.result_type))
            && (!ignore_result_type || !remainderFits(call.arguments, *remove_wrappers(other.result_type))
                || !remainderFits(call.arguments, *remove_wrappers(call.result_type))))
            return false;

        bool same_types = ignore_result_type || isSameType(*other.result_type, *call.result_type);
        for (size_t i = 0; i < call.arguments.size(); ++i)
        {
            const bool is_constant = call.arguments[i].column != nullptr;
            if (is_constant != (other.arguments[i].column != nullptr))
                return false;

            /// The constants are compared without their classes. If they differ, e.g. `1` as `UInt8` and as `Int32`, the functions
            /// compare them in `hasSameResultFor`.
            if (is_constant)
            {
                if (!isSameTypeWithTimeZones(*other.arguments[i].type, *call.arguments[i].type)
                    || !isSameValue(*other.arguments[i].column, *other.arguments[i].type, 0, *call.arguments[i].column, *call.arguments[i].type, 0))
                    same_types = false;
            }
            else if (other.argument_classes[i] != call.argument_classes[i])
                return false;

            if (!isSameType(*other.arguments[i].type, *call.arguments[i].type))
                same_types = false;
        }

        if (same_types)
            return true;

        return call.function->hasSameResultFor(call.arguments, other.arguments, other.result_type)
            && other.function->hasSameResultFor(other.arguments, call.arguments, call.result_type);
    };

    /// The calls of one class have the same hash. It does not depend on the values of the constants, but only the calls of the key
    /// are stored, so there are few calls with one hash.
    SipHash call_hash;
    call_hash.update(function_name);
    call_hash.update(call.state_hash);
    if (!ignore_result_type)
        call_hash.update(remove_wrappers(call.result_type)->getName());
    call_hash.update(call.arguments.size());
    for (size_t i = 0; i < call.arguments.size(); ++i)
    {
        const auto & argument = call.arguments[i];
        const bool is_constant = argument.column != nullptr;
        call_hash.update(is_constant);
        if (!is_constant)
            call_hash.update(call.argument_classes[i]);
    }
    for (const auto & name : call.argument_names)
        call_hash.update(name);

    const UInt128 hash = call_hash.get128();
    if (auto it = calls_by_hash.find(hash); it != calls_by_hash.end())
        for (const auto & other : it->second)
            if (matches(other))
                return other.class_id;

    if (!scope.keep)
        return createClass();

    auto & calls = calls_by_hash[hash];
    call.class_id = createClass();
    calls.push_back(std::move(call));
    return calls.back().class_id;
}

ActionsDAGStructuralClasses::ClassId ActionsDAGStructuralClasses::getLambdaClass(
    const LambdaCapture & capture,
    const ActionsDAG & body_dag,
    std::vector<ClassId> captured_classes,
    const DataTypePtr & type,
    const Scope & scope)
{
    const auto * body = body_dag.tryFindInOutputs(capture.return_name);
    if (!body || captured_classes.size() != capture.captured_names.size())
        return createClass();

    /// The body reads the captured columns and the lambda arguments. A lambda argument is known by its position and type, not
    /// by its name: `x -> x + 1` and `y -> y + 1` are one lambda.
    UnorderedMapWithMemoryTracking<String, ClassId> input_classes;
    for (size_t i = 0; i < captured_classes.size(); ++i)
        input_classes.emplace(capture.captured_names[i], captured_classes[i]);

    size_t position = 0;
    for (const auto & argument : capture.lambda_arguments)
    {
        input_classes.insert_or_assign(argument.name, getLambdaArgumentClass(scope.lambda_depth, position, argument.type, scope.keep));
        ++position;
    }

    /// The nodes of the body have classes only in this lambda, because the same body can capture other columns elsewhere.
    NodeClassMap body_classes;
    Scope body_scope{.node_classes = body_classes, .input_classes = &input_classes, .lambda_depth = scope.lambda_depth + 1, .keep = scope.keep};
    const ClassId body_class = addSubtree(body, body_scope);

    if (auto it = lambdas_by_body_class.find(body_class); it != lambdas_by_body_class.end())
        for (const auto & lambda : it->second)
            if (lambda.captured_classes == captured_classes && isSameType(*lambda.type, *type))
                return lambda.class_id;

    if (!scope.keep)
        return createClass();

    auto & lambdas = lambdas_by_body_class[body_class];
    lambdas.push_back({.type = type, .captured_classes = std::move(captured_classes), .class_id = createClass()});
    return lambdas.back().class_id;
}

ActionsDAGStructuralClasses::ClassId ActionsDAGStructuralClasses::getLambdaArgumentClass(size_t depth, size_t position, const DataTypePtr & type, bool keep)
{
    if (auto it = lambda_arguments.find({depth, position}); it != lambda_arguments.end())
        for (const auto & argument : it->second)
            if (isSameType(*argument.type, *type))
                return argument.class_id;

    if (!keep)
        return createClass();

    auto & arguments = lambda_arguments[{depth, position}];
    arguments.push_back({.type = type, .class_id = createClass()});
    return arguments.back().class_id;
}

ActionsDAGStructuralClasses::ClassId ActionsDAGStructuralClasses::createClass()
{
    const ClassId result = next_class;
    ++next_class;
    return result;
}

}
