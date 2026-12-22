#include <Analyzer/trySimplifyMapLookup.h>

#include <Analyzer/ColumnNode.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/LambdaNode.h>
#include <Analyzer/Utils.h>
#include <Columns/ColumnConst.h>
#include <Columns/validateColumnType.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/Settings.h>
#include <Core/ShortCircuitFunctionEvaluation.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/IDataType.h>
#include <Functions/FunctionFactory.h>
#include <Interpreters/Context.h>

#include <algorithm>

namespace DB
{
namespace Setting
{
    extern const SettingsBool enable_early_constant_folding;
    extern const SettingsShortCircuitFunctionEvaluation short_circuit_function_evaluation;
}

bool haveCompatibleMapLookupKeys(const DataTypeMap & input, const DataTypeMap & output)
{
    const auto & lhs = input.getKeyType();
    const auto & rhs = output.getKeyType();
    if (isSameType(*lhs, *rhs))
        return true;

    const auto lhs_base = removeLowCardinality(lhs);
    const auto rhs_base = removeLowCardinality(rhs);
    return isString(lhs_base) && isSameType(*lhs_base, *rhs_base);
}

namespace
{
constexpr size_t MAX_MAP_LOOKUP_DEPTH = 16;
constexpr size_t MAX_PUSHDOWN_STEPS = 64;
constexpr size_t MAX_CONSTANT_ARRAY_UNROLL = 64;

enum class MapAccessKind : uint8_t
{
    ArrayElement,
    ContainsKey,
};

struct FoldConfig
{
    bool fold_constants = true;
    bool allow_nondet_folding = true;
};

struct PushdownContext
{
    const ContextPtr & query_context;
    const MapColumnResolver & resolve_column;
    FoldConfig fold_cfg;
    bool short_circuit_enabled = true;
    bool applied_rule = false;
    size_t steps = 0;
};

bool isExprDeterministic(const QueryTreeNodePtr & node)
{
    return !queryTreeNodeContainsNonDeterministicFunction(node);
}

QueryTreeNodePtr preserveNonDeterminismIfConstant(
    QueryTreeNodePtr node,
    bool conds_deterministic,
    const QueryTreeNodePtr & non_det_source)
{
    if (conds_deterministic || !non_det_source || !node)
        return node;
    if (const auto * const_node = node->as<ConstantNode>(); const_node && const_node->isDeterministic())
    {
        return std::make_shared<ConstantNode>(
            ConstantValue{const_node->getColumn(), const_node->getResultType()},
            non_det_source,
            false);
    }
    return node;
}

QueryTreeNodePtr makeConstUInt8(
    bool value,
    bool is_deterministic = true,
    const QueryTreeNodePtr & source_expression = nullptr)
{
    if (!is_deterministic && source_expression)
    {
        auto dt = make_intrusive<DataTypeUInt8>();
        auto col = dt->createColumnConst(1, Field(static_cast<UInt64>(value ? 1 : 0)));
        const auto * col_const = typeid_cast<const ColumnConst *>(col.get());
        return std::make_shared<ConstantNode>(ConstantValue{col_const->getPtr(), std::move(dt)}, source_expression, false);
    }
    return std::make_shared<ConstantNode>(Field(static_cast<UInt64>(value ? 1 : 0)), make_intrusive<DataTypeUInt8>());
}

QueryTreeNodePtr makeConstBoolLike(
    bool value,
    const DataTypePtr & target_type,
    bool is_deterministic,
    const QueryTreeNodePtr & source_expression,
    const ContextPtr & context)
{
    QueryTreeNodePtr res = makeConstUInt8(value, is_deterministic, source_expression);
    if (!target_type || isSameType(*res->getResultType(), *target_type))
        return res;

    auto col = target_type->createColumnConst(1, Field(static_cast<UInt64>(value ? 1 : 0)));
    if (const auto * col_const = col ? typeid_cast<const ColumnConst *>(col.get()) : nullptr;
        col_const && !col_const->getDataColumn().isDummy() && columnMatchesType(*col, *target_type))
    {
        return std::make_shared<ConstantNode>(
            ConstantValue{col_const->getPtr(), target_type},
            is_deterministic ? nullptr : source_expression,
            is_deterministic);
    }

    return buildCastFunction(res, target_type, context, true);
}

QueryTreeNodePtr makeMapDefaultConstant(
    const DataTypePtr & value_type,
    bool is_deterministic = true,
    const QueryTreeNodePtr & source_expression = nullptr)
{
    QueryTreeNodePtr def_node = std::make_shared<ConstantNode>(value_type->getDefault(), value_type);
    return preserveNonDeterminismIfConstant(std::move(def_node), is_deterministic, source_expression);
}

bool isDefaultConstantForType(const QueryTreeNodePtr & node, const DataTypePtr & value_type)
{
    const auto * const_node = node ? node->as<ConstantNode>() : nullptr;
    if (!const_node)
        return false;
    return isSameType(*const_node->getResultType(), *value_type) && const_node->getValue() == value_type->getDefault();
}

bool referencesLambdaParam(const QueryTreeNodePtr & node, const IQueryTreeNode * lambda_args_ptr, const String & param_name)
{
    if (!node || isQueryOrUnionNode(node))
        return false;

    if (const auto * col_node = node->as<ColumnNode>())
    {
        auto src = col_node->getColumnSourceOrNull();
        if (src && src.get() == lambda_args_ptr && col_node->getColumnName() == param_name)
            return true;
    }

    for (const auto & child : node->getChildren())
    {
        if (child && referencesLambdaParam(child, lambda_args_ptr, param_name))
            return true;
    }
    return false;
}

/// The probe can be absent. Only evaluate key-dependent functions that are safe
/// even for keys on which the original lambda would never have run.
bool canEvaluateOnMissingKey(const QueryTreeNodePtr & node, const IQueryTreeNode * lambda_args, const String & key_name)
{
    if (!referencesLambdaParam(node, lambda_args, key_name))
        return true;

    const auto * fn = node->as<FunctionNode>();
    if (!fn)
        return node->as<ColumnNode>() != nullptr;

    const auto & args = fn->getArguments().getNodes();
    for (const auto & arg : args)
        if (!canEvaluateOnMissingKey(arg, lambda_args, key_name))
            return false;

    /// These operations have no throwing conversion in the following cases,
    /// but their generic implementations do not advertise that via `canThrow`.
    const auto & name = fn->getFunctionName();
    if (name == "and" || name == "or" || name == "not")
        return true;
    if (name == "has" && args.size() == 2)
    {
        const auto * array = typeid_cast<const DataTypeArray *>(args[0]->getResultType().get());
        return array && isString(array->getNestedType()) && isString(args[1]->getResultType());
    }
    if (name == "if" && args.size() == 3)
        return isSameType(*args[1]->getResultType(), *args[2]->getResultType());

    DataTypesWithConstInfo types;
    types.reserve(args.size());
    for (const auto & arg : args)
        types.push_back({arg->getResultType(), arg->as<ConstantNode>() != nullptr});
    return fn->getFunction() && !fn->getFunction()->canThrow(types);
}

bool isLambdaParamNode(const QueryTreeNodePtr & node, const IQueryTreeNode * lambda_args_ptr, const String & param_name)
{
    const auto * col_node = node ? node->as<ColumnNode>() : nullptr;
    if (!col_node)
        return false;
    auto src = col_node->getColumnSourceOrNull();
    return src && src.get() == lambda_args_ptr && col_node->getColumnName() == param_name;
}

bool hasDisallowedRewriteBodyNodes(const QueryTreeNodePtr & node)
{
    if (!node)
        return false;
    if (isQueryOrUnionNode(node))
        return true;

    if (const auto * fn = node->as<FunctionNode>())
    {
        if (!fn->isResolved() || !fn->isOrdinaryCall() || fn->getFunctionName() == "arrayJoin")
            return true;
        if (auto func = fn->getFunction(); func && (func->isStateful() || !func->isDeterministicInScopeOfQuery()))
            return true;
    }

    for (const auto & child : node->getChildren())
    {
        if (child && hasDisallowedRewriteBodyNodes(child))
            return true;
    }
    return false;
}

std::optional<bool> tryEvaluateConstantInTuple(
    const ConstantNode & lhs,
    const ConstantNode & rhs,
    bool is_not_in,
    const FoldConfig & fold_cfg)
{
    if (!fold_cfg.fold_constants || lhs.isNull() || rhs.isNull())
        return std::nullopt;
    if ((!lhs.isDeterministic() || !rhs.isDeterministic()) && !fold_cfg.allow_nondet_folding)
        return std::nullopt;

    const DataTypePtr lhs_base = removeLowCardinality(lhs.getResultType());
    if (!isString(lhs_base) && (!isInteger(lhs_base) || isBool(lhs_base)))
        return std::nullopt;

    const Field & lhs_val = lhs.getValue();
    const Field & rhs_val = rhs.getValue();

    bool found = false;
    if (rhs_val.getType() == Field::Types::Tuple)
    {
        const auto * tuple_type = typeid_cast<const DataTypeTuple *>(removeLowCardinality(rhs.getResultType()).get());
        const auto & tuple = rhs_val.safeGet<Tuple>();
        if (!tuple_type || tuple_type->getElements().size() != tuple.size())
            return std::nullopt;

        const auto & elem_types = tuple_type->getElements();
        for (size_t i = 0; i < tuple.size(); ++i)
        {
            if (tuple[i].isNull())
                return std::nullopt;
            const DataTypePtr elem_base = removeLowCardinality(elem_types[i]);
            if (!isSameType(*lhs_base, *elem_base))
                return std::nullopt;
            if (lhs_val == tuple[i])
            {
                found = true;
                break;
            }
        }
    }
    else
    {
        const DataTypePtr rhs_base = removeLowCardinality(rhs.getResultType());
        if (!isSameType(*lhs_base, *rhs_base))
            return std::nullopt;
        found = (lhs_val == rhs_val);
    }

    return is_not_in ? !found : found;
}

QueryTreeNodePtr tryFoldResolvedFunction(const QueryTreeNodePtr & node, const FoldConfig & fold_cfg)
{
    if (!fold_cfg.fold_constants)
        return node;

    const auto * fn = node ? node->as<FunctionNode>() : nullptr;
    if (!fn || !fn->isResolved() || !fn->isOrdinaryCall())
        return node;

    const String & name = fn->getFunctionName();
    const auto & args = fn->getArguments().getNodes();

    if (name == "in" || name == "notIn")
    {
        if (args.size() == 2 && !isNullableOrLowCardinalityNullable(fn->getResultType()))
        {
            const auto * lhs_const = args[0]->as<ConstantNode>();
            const auto * rhs_const = args[1]->as<ConstantNode>();
            if (lhs_const && rhs_const)
            {
                if (auto res = tryEvaluateConstantInTuple(*lhs_const, *rhs_const, name == "notIn", fold_cfg))
                {
                    const bool is_det = lhs_const->isDeterministic() && rhs_const->isDeterministic();
                    return makeConstUInt8(*res, is_det, node);
                }
            }
        }
        return node;
    }

    if (isNameOfInFunction(name))
        return node;

    auto func_base = fn->getFunction();
    if (!func_base || func_base->isStateful() || !func_base->isSuitableForConstantFolding()
        || !func_base->isDeterministicInScopeOfQuery())
        return node;

    if (!fold_cfg.allow_nondet_folding && !func_base->isDeterministic())
        return node;

    if (!std::ranges::all_of(args, [](const auto & arg) { return arg->getNodeType() == QueryTreeNodeType::CONSTANT; }))
        return node;

    const bool all_deterministic = std::ranges::all_of(args, isExprDeterministic);
    if (!all_deterministic && !fold_cfg.allow_nondet_folding)
        return node;

    return foldConstantFunction(node, all_deterministic);
}

QueryTreeNodePtr castResultIfNeeded(
    QueryTreeNodePtr expr,
    const DataTypePtr & target_type,
    const ContextPtr & context,
    const FoldConfig & fold_cfg)
{
    if (!expr || !target_type || isSameType(*expr->getResultType(), *target_type))
        return expr;
    return tryFoldResolvedFunction(buildCastFunction(expr, target_type, context, true), fold_cfg);
}

QueryTreeNodePtr convertConditionToNonNullableUInt8(
    QueryTreeNodePtr cond,
    const ContextPtr & context,
    const FoldConfig & fold_cfg)
{
    if (!cond || !isNullableOrLowCardinalityNullable(cond->getResultType()))
        return cond;

    return tryFoldResolvedFunction(
        createResolvedFunction(context, "ifNull", {std::move(cond), makeConstUInt8(false)}),
        fold_cfg);
}

QueryTreeNodePtr coerceSingleKeptLogicalOperand(
    QueryTreeNodePtr operand,
    const DataTypePtr & result_type,
    const ContextPtr & context,
    const FoldConfig & fold_cfg)
{
    if (isBool(operand->getResultType()))
        return castResultIfNeeded(std::move(operand), result_type, context, fold_cfg);

    QueryTreeNodePtr zero = std::make_shared<ConstantNode>(operand->getResultType()->getDefault(), operand->getResultType());
    QueryTreeNodePtr as_bool_uint8 = tryFoldResolvedFunction(
        createResolvedFunction(context, "notEquals", {std::move(operand), std::move(zero)}),
        fold_cfg);
    return castResultIfNeeded(std::move(as_bool_uint8), result_type, context, fold_cfg);
}

QueryTreeNodePtr substituteAndFoldExpr(
    const QueryTreeNodePtr & node,
    const IQueryTreeNode * k_source,
    const String & k_name,
    const QueryTreeNodePtr & k_replacement,
    const IQueryTreeNode * v_source,
    const String & v_name,
    const QueryTreeNodePtr & v_replacement,
    const ContextPtr & context,
    const FoldConfig & fold_cfg);

/// Unrolls `arrayExists` / `arrayAll` over a small constant array only when every element folds to a constant boolean.
QueryTreeNodePtr tryFoldConstantArrayQuantifier(
    const FunctionNode & fn,
    const ContextPtr & context,
    const FoldConfig & fold_cfg)
{
    if (!fold_cfg.fold_constants)
        return nullptr;

    const String & name = fn.getFunctionName();
    if ((name != "arrayExists" && name != "arrayAll") || isNullableOrLowCardinalityNullable(fn.getResultType()))
        return nullptr;

    const auto & args = fn.getArguments().getNodes();
    if (args.size() != 2)
        return nullptr;

    const auto * lambda = args[0]->as<LambdaNode>();
    const auto * arr_const = args[1]->as<ConstantNode>();
    if (!lambda || lambda->getArguments().getNames().size() != 1 || !lambda->getExpression()
        || hasDisallowedRewriteBodyNodes(lambda->getExpression())
        || !arr_const || arr_const->isNull() || !isArray(arr_const->getResultType()))
        return nullptr;

    if (!arr_const->isDeterministic() && !fold_cfg.allow_nondet_folding)
        return nullptr;

    const Array & arr = arr_const->getValue().safeGet<Array>();
    if (arr.size() > MAX_CONSTANT_ARRAY_UNROLL)
        return nullptr;

    const DataTypePtr & result_type = fn.getResultType();
    bool all_det = arr_const->isDeterministic();
    QueryTreeNodePtr non_det_src = all_det ? nullptr : args[1];

    if (arr.empty())
        return makeConstBoolLike(name == "arrayAll", result_type, all_det, non_det_src, context);

    const DataTypePtr elem_type = assert_cast<const DataTypeArray &>(*arr_const->getResultType()).getNestedType();
    const auto * lambda_args_ptr = &lambda->getArguments();
    const String & param_name = lambda->getArguments().getNames()[0];

    bool any_true = false;
    bool all_true = true;

    /// Evaluate all elements so runtime exceptions on later elements are never swallowed.
    for (const Field & elem : arr)
    {
        auto elem_col = elem_type->createColumnConst(1, elem);
        const auto * elem_col_const = typeid_cast<const ColumnConst *>(elem_col.get());
        QueryTreeNodePtr elem_node = std::make_shared<ConstantNode>(
            ConstantValue{elem_col_const->getPtr(), elem_type},
            args[1],
            arr_const->isDeterministic());

        QueryTreeNodePtr body = substituteAndFoldExpr(
            lambda->getExpression(),
            lambda_args_ptr,
            param_name,
            elem_node,
            nullptr,
            {},
            nullptr,
            context,
            fold_cfg);
        body = convertConditionToNonNullableUInt8(std::move(body), context, fold_cfg);

        if (!isExprDeterministic(body))
        {
            all_det = false;
            if (!non_det_src)
                non_det_src = body;
        }

        auto b = tryExtractConstantFromConditionNode(body);
        if (!b || (!all_det && !fold_cfg.allow_nondet_folding))
            return nullptr;

        any_true |= *b;
        all_true &= *b;
    }

    const bool res = (name == "arrayExists") ? any_true : all_true;
    return makeConstBoolLike(res, result_type, all_det, non_det_src, context);
}

void reresolveAndCastFunctionArgsIfNeeded(
    FunctionNode & fn,
    const VectorWithMemoryTracking<DataTypePtr> & orig_arg_types,
    const ContextPtr & context,
    const FoldConfig & fold_cfg)
{
    const String & fn_name = fn.getFunctionName();
    if (!isNameOfInFunction(fn_name) && FunctionFactory::instance().has(fn_name))
    {
        resolveOrdinaryFunctionNodeByName(fn, fn_name, context);
        return;
    }

    auto & args = fn.getArguments().getNodes();
    for (size_t i = 0; i < args.size() && i < orig_arg_types.size(); ++i)
    {
        if (args[i] && orig_arg_types[i] && !isSameType(*args[i]->getResultType(), *orig_arg_types[i]))
            args[i] = castResultIfNeeded(args[i], orig_arg_types[i], context, fold_cfg);
    }
}

QueryTreeNodePtr substituteAndFoldExpr(
    const QueryTreeNodePtr & node,
    const IQueryTreeNode * k_source,
    const String & k_name,
    const QueryTreeNodePtr & k_replacement,
    const IQueryTreeNode * v_source,
    const String & v_name,
    const QueryTreeNodePtr & v_replacement,
    const ContextPtr & context,
    const FoldConfig & fold_cfg)
{
    if (!node || isQueryOrUnionNode(node))
        return node ? node->clone() : nullptr;

    if (const auto * col_node = node->as<ColumnNode>())
    {
        auto src = col_node->getColumnSourceOrNull();
        auto make_cast_if_needed = [&](QueryTreeNodePtr rep)
        {
            return castResultIfNeeded(std::move(rep), col_node->getColumnType(), context, fold_cfg);
        };
        if (k_replacement && src && src.get() == k_source && col_node->getColumnName() == k_name)
            return make_cast_if_needed(k_replacement->clone());
        if (v_replacement && src && src.get() == v_source && col_node->getColumnName() == v_name)
            return make_cast_if_needed(v_replacement->clone());
        return node->clone();
    }

    QueryTreeNodePtr cloned = node->clone();
    if (auto * inner_lambda = cloned->as<LambdaNode>())
    {
        if (inner_lambda->getExpression())
        {
            const auto orig_type = inner_lambda->getExpression()->getResultType();
            QueryTreeNodePtr new_expr = substituteAndFoldExpr(
                inner_lambda->getExpression(), k_source, k_name, k_replacement, v_source, v_name, v_replacement, context, fold_cfg);
            new_expr = castResultIfNeeded(std::move(new_expr), orig_type, context, fold_cfg);
            inner_lambda->getExpression() = std::move(new_expr);
        }
        return cloned;
    }

    if (auto * fn = cloned->as<FunctionNode>())
    {
        auto & args = fn->getArguments().getNodes();
        const String & fn_name = fn->getFunctionName();
        const DataTypePtr orig_result_type = fn->getResultType();

        VectorWithMemoryTracking<DataTypePtr> orig_arg_types;
        orig_arg_types.reserve(args.size());
        for (const auto & arg : args)
            orig_arg_types.push_back(arg ? arg->getResultType() : nullptr);

        auto can_collapse_cond = [&](const QueryTreeNodePtr & cond) -> std::optional<bool>
        {
            if (!fold_cfg.fold_constants)
                return std::nullopt;
            if (!isExprDeterministic(cond) && !fold_cfg.allow_nondet_folding)
                return std::nullopt;
            return tryExtractConstantFromConditionNode(cond);
        };

        /// Top-down evaluation of conditionals so statically dead branches are never evaluated.
        if (fn->isResolved() && fn->isOrdinaryCall() && fn_name == "if" && args.size() == 3)
        {
            args[0] = substituteAndFoldExpr(args[0], k_source, k_name, k_replacement, v_source, v_name, v_replacement, context, fold_cfg);
            if (auto b = can_collapse_cond(args[0]))
            {
                const bool cond_det = isExprDeterministic(args[0]);
                QueryTreeNodePtr chosen = substituteAndFoldExpr(
                    *b ? args[1] : args[2], k_source, k_name, k_replacement, v_source, v_name, v_replacement, context, fold_cfg);
                return preserveNonDeterminismIfConstant(
                    castResultIfNeeded(std::move(chosen), orig_result_type, context, fold_cfg),
                    cond_det,
                    args[0]);
            }
            args[1] = substituteAndFoldExpr(args[1], k_source, k_name, k_replacement, v_source, v_name, v_replacement, context, fold_cfg);
            args[2] = substituteAndFoldExpr(args[2], k_source, k_name, k_replacement, v_source, v_name, v_replacement, context, fold_cfg);
            reresolveAndCastFunctionArgsIfNeeded(*fn, orig_arg_types, context, fold_cfg);
            return castResultIfNeeded(tryFoldResolvedFunction(cloned, fold_cfg), orig_result_type, context, fold_cfg);
        }

        if (fn->isResolved() && fn->isOrdinaryCall() && fn_name == "multiIf" && args.size() >= 3 && (args.size() % 2 == 1))
        {
            QueryTreeNodes kept_args;
            kept_args.reserve(args.size());
            bool all_conds_det = true;
            QueryTreeNodePtr non_det_src;

            for (size_t i = 0; i + 1 < args.size(); i += 2)
            {
                QueryTreeNodePtr cond_i = substituteAndFoldExpr(
                    args[i], k_source, k_name, k_replacement, v_source, v_name, v_replacement, context, fold_cfg);
                if (!isExprDeterministic(cond_i))
                {
                    all_conds_det = false;
                    if (!non_det_src)
                        non_det_src = cond_i;
                }

                auto b = can_collapse_cond(cond_i);
                if (b && !*b)
                    continue;

                QueryTreeNodePtr val_i = substituteAndFoldExpr(
                    args[i + 1], k_source, k_name, k_replacement, v_source, v_name, v_replacement, context, fold_cfg);

                if (b && *b)
                {
                    if (kept_args.empty())
                        return preserveNonDeterminismIfConstant(
                            castResultIfNeeded(std::move(val_i), orig_result_type, context, fold_cfg),
                            all_conds_det,
                            non_det_src);
                    kept_args.push_back(std::move(val_i));
                    const String rebuilt_name = (kept_args.size() == 3) ? "if" : "multiIf";
                    QueryTreeNodePtr rebuilt = createResolvedFunction(context, rebuilt_name, std::move(kept_args));
                    return preserveNonDeterminismIfConstant(
                        castResultIfNeeded(tryFoldResolvedFunction(rebuilt, fold_cfg), orig_result_type, context, fold_cfg),
                        all_conds_det,
                        non_det_src);
                }

                kept_args.push_back(std::move(cond_i));
                kept_args.push_back(std::move(val_i));
            }

            QueryTreeNodePtr else_val = substituteAndFoldExpr(
                args.back(), k_source, k_name, k_replacement, v_source, v_name, v_replacement, context, fold_cfg);
            if (kept_args.empty())
                return preserveNonDeterminismIfConstant(
                    castResultIfNeeded(std::move(else_val), orig_result_type, context, fold_cfg),
                    all_conds_det,
                    non_det_src);

            kept_args.push_back(std::move(else_val));
            if (kept_args.size() != args.size())
            {
                const String rebuilt_name = (kept_args.size() == 3) ? "if" : "multiIf";
                QueryTreeNodePtr rebuilt = createResolvedFunction(context, rebuilt_name, std::move(kept_args));
                return preserveNonDeterminismIfConstant(
                    castResultIfNeeded(tryFoldResolvedFunction(rebuilt, fold_cfg), orig_result_type, context, fold_cfg),
                    all_conds_det,
                    non_det_src);
            }

            args = std::move(kept_args);
            reresolveAndCastFunctionArgsIfNeeded(*fn, orig_arg_types, context, fold_cfg);
            return preserveNonDeterminismIfConstant(
                castResultIfNeeded(tryFoldResolvedFunction(cloned, fold_cfg), orig_result_type, context, fold_cfg),
                all_conds_det,
                non_det_src);
        }

        if (fn->isResolved() && fn->isOrdinaryCall()
            && (fn_name == "and" || fn_name == "or")
            && !isNullableOrLowCardinalityNullable(orig_result_type))
        {
            const bool is_and = (fn_name == "and");
            QueryTreeNodes kept;
            kept.reserve(args.size());
            bool all_dropped_det = true;
            QueryTreeNodePtr non_det_src;

            for (const auto & arg : args)
            {
                QueryTreeNodePtr arg_sub = substituteAndFoldExpr(
                    arg, k_source, k_name, k_replacement, v_source, v_name, v_replacement, context, fold_cfg);
                if (auto b = can_collapse_cond(arg_sub))
                {
                    const bool arg_det = isExprDeterministic(arg_sub);
                    all_dropped_det &= arg_det;
                    if (!arg_det && !non_det_src)
                        non_det_src = arg_sub;
                    if ((is_and && !*b) || (!is_and && *b))
                        return makeConstBoolLike(*b, orig_result_type, all_dropped_det, non_det_src ? non_det_src : arg_sub, context);
                    continue;
                }
                kept.push_back(std::move(arg_sub));
            }

            if (kept.empty())
                return makeConstBoolLike(is_and, orig_result_type, all_dropped_det, non_det_src, context);
            if (kept.size() == 1)
                return preserveNonDeterminismIfConstant(
                    coerceSingleKeptLogicalOperand(std::move(kept[0]), orig_result_type, context, fold_cfg),
                    all_dropped_det,
                    non_det_src);
            if (kept.size() != args.size())
                return preserveNonDeterminismIfConstant(
                    tryFoldResolvedFunction(createResolvedFunction(context, fn_name, std::move(kept)), fold_cfg),
                    all_dropped_det,
                    non_det_src);

            args = std::move(kept);
            reresolveAndCastFunctionArgsIfNeeded(*fn, orig_arg_types, context, fold_cfg);
            return tryFoldResolvedFunction(cloned, fold_cfg);
        }

        bool has_lambda_arg = false;
        for (auto & arg : args)
        {
            if (arg && arg->getNodeType() == QueryTreeNodeType::LAMBDA)
                has_lambda_arg = true;
            arg = substituteAndFoldExpr(
                arg, k_source, k_name, k_replacement, v_source, v_name, v_replacement, context, fold_cfg);
        }

        if (fn->isResolved() && fn->isOrdinaryCall())
        {
            if (has_lambda_arg)
            {
                if (auto folded_quantifier = tryFoldConstantArrayQuantifier(*fn, context, fold_cfg))
                    return folded_quantifier;
                return cloned;
            }

            reresolveAndCastFunctionArgsIfNeeded(*fn, orig_arg_types, context, fold_cfg);
            return tryFoldResolvedFunction(cloned, fold_cfg);
        }
    }

    return cloned;
}

QueryTreeNodePtr localFoldOnly(const QueryTreeNodePtr & expr, const ContextPtr & context, const FoldConfig & fold_cfg)
{
    return substituteAndFoldExpr(expr, nullptr, {}, nullptr, nullptr, {}, nullptr, context, fold_cfg);
}

std::optional<bool> tryCollapseCondition(const QueryTreeNodePtr & cond, const FoldConfig & fold_cfg)
{
    if (!fold_cfg.fold_constants || !cond)
        return std::nullopt;
    if (!isExprDeterministic(cond) && !fold_cfg.allow_nondet_folding)
        return std::nullopt;
    return tryExtractConstantFromConditionNode(cond);
}

/// Only push down map lookups for scalar key types whose values have a unique canonical
/// representation and identical equality semantics across `arrayElement`, `has`, `mapContainsKey`,
/// `mapUpdate`, and SQL `equals`. Composite (`Tuple`, `Array`, `Map`), floating-point
/// (`Float32`, `Float64`, `BFloat16`), decimal (`Decimal*`, `DateTime64`, `Time64`), and dynamic
/// (`Variant`, `Dynamic`, `JSON`) keys can diverge between `compareAt`, SQL `equals`, and
/// lambda evaluation, or are unsupported by `arrayElement`/`mapUpdate`.
bool isSupportedMapKeyType(const DataTypePtr & key_type)
{
    if (!key_type || isNullableOrLowCardinalityNullable(key_type))
        return false;

    const DataTypePtr base = removeLowCardinality(key_type);
    if (base->getCustomName() && !isBool(base))
        return false;

    const WhichDataType which(base);
    return which.isStringOrFixedString()
        || which.isInteger()
        || which.isEnum()
        || which.isDate()
        || which.isDate32()
        || which.isDateTime()
        || which.isTime()
        || which.isUUID()
        || which.isIPv4()
        || which.isIPv6();
}

QueryTreeNodePtr buildBaseMapAccess(
    const QueryTreeNodePtr & map_expr,
    const QueryTreeNodePtr & key_expr,
    MapAccessKind kind,
    const PushdownContext & ctx)
{
    const String fn_name = (kind == MapAccessKind::ArrayElement) ? "arrayElement" : "mapContainsKey";
    QueryTreeNodePtr res = createResolvedFunction(ctx.query_context, fn_name, {map_expr->clone(), key_expr->clone()});
    if (map_expr->getNodeType() == QueryTreeNodeType::CONSTANT)
        res = tryFoldResolvedFunction(res, ctx.fold_cfg);
    return res;
}

QueryTreeNodePtr tryPushMapAccess(
    const QueryTreeNodePtr & map_expr,
    const QueryTreeNodePtr & key_expr,
    MapAccessKind kind,
    PushdownContext & ctx,
    size_t depth)
{
    if (!map_expr || !key_expr || depth >= MAX_MAP_LOOKUP_DEPTH || ++ctx.steps > MAX_PUSHDOWN_STEPS)
        return nullptr;

    const auto type = map_expr->getResultType();
    const auto * map_type = typeid_cast<const DataTypeMap *>(type.get());
    if (!map_type)
        return nullptr;
    const auto & map_key_type = map_type->getKeyType();
    const auto & value_type = map_type->getValueType();

    if (!isSupportedMapKeyType(map_key_type))
        return nullptr;

    /// A `String` literal probes `LowCardinality(String)` by the same bytes. Keep the
    /// original probe type. Casting to other key types can introduce padding or change membership.
    const auto & probe_type = key_expr->getResultType();
    if (!isSameType(*probe_type, *map_key_type)
        && !(isString(probe_type) && isString(removeLowCardinality(map_key_type))))
        return nullptr;

    /// A map with `Nullable(Nothing)` values can still contain keys.
    if (isNothingOrNullableNothing(map_key_type) || isNothingOrNullableNothing(value_type))
        return nullptr;

    if (const auto * column = map_expr->as<ColumnNode>())
    {
        if (ctx.resolve_column && column->hasExpression())
        {
            if (auto expression = ctx.resolve_column(*column))
            {
                ctx.applied_rule = true;
                return tryPushMapAccess(expression, key_expr, kind, ctx, depth + 1);
            }
        }
        return buildBaseMapAccess(map_expr, key_expr, kind, ctx);
    }

    const auto * fn = map_expr->as<FunctionNode>();
    if (!fn || !fn->isResolved() || !fn->isOrdinaryCall())
        return buildBaseMapAccess(map_expr, key_expr, kind, ctx);

    const String & fn_name = fn->getFunctionName();
    const auto & args = fn->getArguments().getNodes();

    /// Membership only needs the key type. A value lookup also needs identical defaults.
    const auto compatible = [&](const QueryTreeNodePtr & input)
    {
        const auto input_type = input->getResultType();
        const auto * input_map = typeid_cast<const DataTypeMap *>(input_type.get());
        return input_map && haveCompatibleMapLookupKeys(*input_map, *map_type)
            && (kind == MapAccessKind::ContainsKey || isSameType(*input_map->getValueType(), *value_type));
    };

    /// Unwrap `_CAST` only for empty maps or compatible types.
    /// Otherwise casting `default(inner_V)` into `outer_V` can corrupt defaults or throw.
    if (fn_name == "_CAST" && args.size() == 2 && isMap(args[0]->getResultType()))
    {
        if (const auto * inner_fn = args[0]->as<FunctionNode>();
            inner_fn && inner_fn->isResolved() && inner_fn->isOrdinaryCall()
            && inner_fn->getFunctionName() == "map" && inner_fn->getArguments().getNodes().empty())
        {
            ctx.applied_rule = true;
            return (kind == MapAccessKind::ContainsKey) ? makeConstUInt8(false) : makeMapDefaultConstant(value_type);
        }

        if (const auto * inner_const = args[0]->as<ConstantNode>();
            inner_const && !inner_const->isNull() && inner_const->getValue().getType() == Field::Types::Map
            && inner_const->getValue().safeGet<Map>().empty())
        {
            ctx.applied_rule = true;
            return (kind == MapAccessKind::ContainsKey) ? makeConstUInt8(false) : makeMapDefaultConstant(value_type);
        }

        if (!compatible(args[0]))
            return buildBaseMapAccess(map_expr, key_expr, kind, ctx);

        return tryPushMapAccess(args[0], key_expr, kind, ctx, depth + 1);
    }

    /// Literal `map(k1, v1, k2, v2, ...)`
    if (fn_name == "map" && (args.size() % 2 == 0))
    {
        ctx.applied_rule = true;
        if (args.empty())
            return (kind == MapAccessKind::ContainsKey) ? makeConstUInt8(false) : makeMapDefaultConstant(value_type);

        if (kind == MapAccessKind::ContainsKey)
        {
            QueryTreeNodes eq_nodes;
            eq_nodes.reserve(args.size() / 2);
            for (size_t i = 0; i < args.size(); i += 2)
            {
                if (!isSameType(*args[i]->getResultType(), *map_key_type))
                    return nullptr;
                eq_nodes.push_back(createResolvedFunction(ctx.query_context, "equals", {key_expr->clone(), args[i]->clone()}));
            }

            QueryTreeNodePtr result = (eq_nodes.size() == 1)
                ? eq_nodes[0]
                : createResolvedFunction(ctx.query_context, "or", std::move(eq_nodes));
            return convertConditionToNonNullableUInt8(
                localFoldOnly(result, ctx.query_context, ctx.fold_cfg),
                ctx.query_context,
                ctx.fold_cfg);
        }

        QueryTreeNodes multi_if_args;
        multi_if_args.reserve(args.size() + 1);
        for (size_t i = 0; i < args.size(); i += 2)
        {
            if (!isSameType(*args[i]->getResultType(), *map_key_type))
                return nullptr;
            QueryTreeNodePtr v_i = castResultIfNeeded(args[i + 1]->clone(), value_type, ctx.query_context, ctx.fold_cfg);
            multi_if_args.push_back(createResolvedFunction(ctx.query_context, "equals", {key_expr->clone(), args[i]->clone()}));
            multi_if_args.push_back(std::move(v_i));
        }
        multi_if_args.push_back(makeMapDefaultConstant(value_type));

        const String cond_fn = (multi_if_args.size() == 3) ? "if" : "multiIf";
        QueryTreeNodePtr result = createResolvedFunction(ctx.query_context, cond_fn, std::move(multi_if_args));
        return localFoldOnly(result, ctx.query_context, ctx.fold_cfg);
    }

    /// `mapFilter((k, v) -> pred, inner_map)`
    if (fn_name == "mapFilter" && args.size() == 2)
    {
        const auto * lambda = args[0]->as<LambdaNode>();
        if (lambda && lambda->getArguments().getNames().size() == 2 && lambda->getExpression())
        {
            const auto * lambda_args_ptr = &lambda->getArguments();
            const String & k_name = lambda->getArguments().getNames()[0];
            const String & v_name = lambda->getArguments().getNames()[1];
            const auto & pred = lambda->getExpression();
            const auto & inner_map = args[1];

            /// With duplicate keys a value predicate can discard the first match and keep a later one.
            if (referencesLambdaParam(pred, lambda_args_ptr, v_name) || !canEvaluateOnMissingKey(pred, lambda_args_ptr, k_name))
                return nullptr;

            ctx.applied_rule = true;
            QueryTreeNodePtr pred_k = substituteAndFoldExpr(
                pred, lambda_args_ptr, k_name, key_expr, nullptr, {}, nullptr, ctx.query_context, ctx.fold_cfg);
            pred_k = convertConditionToNonNullableUInt8(std::move(pred_k), ctx.query_context, ctx.fold_cfg);
            const bool pred_det = isExprDeterministic(pred_k);

            if (auto b = tryCollapseCondition(pred_k, ctx.fold_cfg))
            {
                if (!*b)
                {
                    if (kind == MapAccessKind::ContainsKey)
                        return makeConstUInt8(false, pred_det, pred_k);
                    return makeMapDefaultConstant(value_type, pred_det, pred_k);
                }
                return preserveNonDeterminismIfConstant(
                    tryPushMapAccess(inner_map, key_expr, kind, ctx, depth + 1), pred_det, pred_k);
            }

            QueryTreeNodePtr inner_res = tryPushMapAccess(inner_map, key_expr, kind, ctx, depth + 1);
            if (!inner_res)
                return nullptr;

            if (kind == MapAccessKind::ContainsKey)
                return localFoldOnly(
                    createResolvedFunction(ctx.query_context, "and", {pred_k, inner_res}),
                    ctx.query_context,
                    ctx.fold_cfg);

            inner_res = castResultIfNeeded(std::move(inner_res), value_type, ctx.query_context, ctx.fold_cfg);
            return localFoldOnly(
                createResolvedFunction(ctx.query_context, "if", {pred_k, inner_res, makeMapDefaultConstant(value_type)}),
                ctx.query_context,
                ctx.fold_cfg);
        }
    }

    /// `mapApply((k, v) -> (out_k, out_v), inner_map)`
    if (fn_name == "mapApply" && args.size() == 2)
    {
        const auto * lambda = args[0]->as<LambdaNode>();
        const auto * tuple_fn = (lambda && lambda->getArguments().getNames().size() == 2 && lambda->getExpression())
            ? lambda->getExpression()->as<FunctionNode>()
            : nullptr;

        if (tuple_fn && tuple_fn->isResolved() && tuple_fn->isOrdinaryCall()
            && tuple_fn->getFunctionName() == "tuple" && tuple_fn->getArguments().getNodes().size() == 2)
        {
            const auto * lambda_args_ptr = &lambda->getArguments();
            const String & k_name = lambda->getArguments().getNames()[0];
            const String & v_name = lambda->getArguments().getNames()[1];
            const auto & out_k = tuple_fn->getArguments().getNodes()[0];
            const auto & out_v = tuple_fn->getArguments().getNodes()[1];
            const auto & inner_map = args[1];

            const auto inner_type = inner_map->getResultType();
            const auto * inner = typeid_cast<const DataTypeMap *>(inner_type.get());
            if (isLambdaParamNode(out_k, lambda_args_ptr, k_name) && inner && isSameType(*inner->getKeyType(), *map_key_type))
            {
                const bool uses_v = referencesLambdaParam(out_v, lambda_args_ptr, v_name);
                if (kind == MapAccessKind::ArrayElement && uses_v && !ctx.short_circuit_enabled)
                    return nullptr;

                ctx.applied_rule = true;
                if (kind == MapAccessKind::ContainsKey)
                    return tryPushMapAccess(inner_map, key_expr, MapAccessKind::ContainsKey, ctx, depth + 1);

                if (!canEvaluateOnMissingKey(out_v, lambda_args_ptr, k_name))
                    return nullptr;

                QueryTreeNodePtr out_v_k = substituteAndFoldExpr(
                    out_v, lambda_args_ptr, k_name, key_expr, nullptr, {}, nullptr, ctx.query_context, ctx.fold_cfg);

                if (isLambdaParamNode(out_v_k, lambda_args_ptr, v_name))
                {
                    if (!isSameType(*inner->getValueType(), *value_type))
                        return buildBaseMapAccess(map_expr, key_expr, kind, ctx);
                    return tryPushMapAccess(inner_map, key_expr, MapAccessKind::ArrayElement, ctx, depth + 1);
                }

                if (isDefaultConstantForType(out_v_k, value_type))
                    return out_v_k;

                QueryTreeNodePtr inner_has = tryPushMapAccess(inner_map, key_expr, MapAccessKind::ContainsKey, ctx, depth + 1);
                if (!inner_has)
                    return nullptr;
                if (auto has_const = tryCollapseCondition(inner_has, ctx.fold_cfg); has_const && !*has_const)
                    return makeMapDefaultConstant(value_type, isExprDeterministic(inner_has), inner_has);

                QueryTreeNodePtr out_v_final = out_v_k;
                if (referencesLambdaParam(out_v_k, lambda_args_ptr, v_name))
                {
                    QueryTreeNodePtr inner_val = tryPushMapAccess(
                        inner_map, key_expr, MapAccessKind::ArrayElement, ctx, depth + 1);
                    if (!inner_val)
                        return nullptr;
                    out_v_final = substituteAndFoldExpr(
                        out_v_k, nullptr, {}, nullptr, lambda_args_ptr, v_name, inner_val, ctx.query_context, ctx.fold_cfg);
                }

                out_v_final = castResultIfNeeded(std::move(out_v_final), value_type, ctx.query_context, ctx.fold_cfg);
                return localFoldOnly(
                    createResolvedFunction(ctx.query_context, "if", {inner_has, out_v_final, makeMapDefaultConstant(value_type)}),
                    ctx.query_context,
                    ctx.fold_cfg);
            }
        }
    }

    /// `mapUpdate(left_map, right_map)` -> right overrides left on matching key.
    if (fn_name == "mapUpdate" && args.size() == 2)
    {
        const auto & left_map = args[0];
        const auto & right_map = args[1];

        if (!compatible(left_map) || !compatible(right_map))
            return buildBaseMapAccess(map_expr, key_expr, kind, ctx);

        ctx.applied_rule = true;
        QueryTreeNodePtr right_has = tryPushMapAccess(right_map, key_expr, MapAccessKind::ContainsKey, ctx, depth + 1);
        if (!right_has)
            return nullptr;
        auto right_has_const = tryCollapseCondition(right_has, ctx.fold_cfg);
        const bool right_has_det = isExprDeterministic(right_has);

        if (kind == MapAccessKind::ContainsKey)
        {
            if (right_has_const && *right_has_const)
                return makeConstUInt8(true, right_has_det, right_has);

            QueryTreeNodePtr left_has = tryPushMapAccess(left_map, key_expr, MapAccessKind::ContainsKey, ctx, depth + 1);
            if (!left_has)
                return nullptr;
            if (right_has_const && !*right_has_const)
                return preserveNonDeterminismIfConstant(std::move(left_has), right_has_det, right_has);
            if (auto left_has_const = tryCollapseCondition(left_has, ctx.fold_cfg); left_has_const && !*left_has_const)
                return preserveNonDeterminismIfConstant(std::move(right_has), isExprDeterministic(left_has), left_has);
            return localFoldOnly(createResolvedFunction(ctx.query_context, "or", {right_has, left_has}), ctx.query_context, ctx.fold_cfg);
        }

        if (right_has_const && *right_has_const)
            return preserveNonDeterminismIfConstant(
                tryPushMapAccess(right_map, key_expr, MapAccessKind::ArrayElement, ctx, depth + 1),
                right_has_det,
                right_has);
        if (right_has_const && !*right_has_const)
            return preserveNonDeterminismIfConstant(
                tryPushMapAccess(left_map, key_expr, MapAccessKind::ArrayElement, ctx, depth + 1),
                right_has_det,
                right_has);

        QueryTreeNodePtr left_val = tryPushMapAccess(left_map, key_expr, MapAccessKind::ArrayElement, ctx, depth + 1);
        QueryTreeNodePtr right_val = tryPushMapAccess(right_map, key_expr, MapAccessKind::ArrayElement, ctx, depth + 1);
        if (!left_val || !right_val)
            return nullptr;

        if (!value_type->isNullable() && !isNullableOrLowCardinalityNullable(value_type)
            && isDefaultConstantForType(left_val, value_type))
            return preserveNonDeterminismIfConstant(std::move(right_val), isExprDeterministic(left_val), left_val);

        return localFoldOnly(
            createResolvedFunction(ctx.query_context, "if", {right_has, right_val, left_val}),
            ctx.query_context,
            ctx.fold_cfg);
    }

    /// `if` / `multiIf` returning Map (require matching branch key/value types).
    if (fn_name == "if" && args.size() == 3)
    {
        if (!compatible(args[1]) || !compatible(args[2]))
            return buildBaseMapAccess(map_expr, key_expr, kind, ctx);

        ctx.applied_rule = true;
        if (auto cond_const = tryCollapseCondition(args[0], ctx.fold_cfg))
            return preserveNonDeterminismIfConstant(
                tryPushMapAccess(*cond_const ? args[1] : args[2], key_expr, kind, ctx, depth + 1),
                isExprDeterministic(args[0]),
                args[0]);

        QueryTreeNodePtr true_res = tryPushMapAccess(args[1], key_expr, kind, ctx, depth + 1);
        QueryTreeNodePtr false_res = tryPushMapAccess(args[2], key_expr, kind, ctx, depth + 1);
        if (!true_res || !false_res)
            return nullptr;

        return localFoldOnly(
            createResolvedFunction(ctx.query_context, "if", {args[0]->clone(), true_res, false_res}),
            ctx.query_context,
            ctx.fold_cfg);
    }

    if (fn_name == "multiIf" && args.size() >= 3 && (args.size() % 2 == 1))
    {
        for (size_t i = 1; i < args.size(); i += 2)
            if (!compatible(args[i]))
                return buildBaseMapAccess(map_expr, key_expr, kind, ctx);
        if (!compatible(args.back()))
            return buildBaseMapAccess(map_expr, key_expr, kind, ctx);

        ctx.applied_rule = true;
        QueryTreeNodes new_args;
        new_args.reserve(args.size());
        bool all_conds_det = true;
        QueryTreeNodePtr non_det_src;

        for (size_t i = 0; i + 1 < args.size(); i += 2)
        {
            if (!isExprDeterministic(args[i]))
            {
                all_conds_det = false;
                if (!non_det_src)
                    non_det_src = args[i];
            }
            auto b = tryCollapseCondition(args[i], ctx.fold_cfg);
            if (b && !*b)
                continue;
            if (b && *b)
            {
                QueryTreeNodePtr branch_res = tryPushMapAccess(args[i + 1], key_expr, kind, ctx, depth + 1);
                if (!branch_res)
                    return nullptr;
                if (new_args.empty())
                    return preserveNonDeterminismIfConstant(std::move(branch_res), all_conds_det, non_det_src);
                new_args.push_back(std::move(branch_res));
                return preserveNonDeterminismIfConstant(
                    localFoldOnly(
                        createResolvedFunction(ctx.query_context, (new_args.size() == 3) ? "if" : "multiIf", std::move(new_args)),
                        ctx.query_context,
                        ctx.fold_cfg),
                    all_conds_det,
                    non_det_src);
            }
            QueryTreeNodePtr branch_res = tryPushMapAccess(args[i + 1], key_expr, kind, ctx, depth + 1);
            if (!branch_res)
                return nullptr;
            new_args.push_back(args[i]->clone());
            new_args.push_back(std::move(branch_res));
        }

        QueryTreeNodePtr else_res = tryPushMapAccess(args.back(), key_expr, kind, ctx, depth + 1);
        if (!else_res)
            return nullptr;
        if (new_args.empty())
            return preserveNonDeterminismIfConstant(std::move(else_res), all_conds_det, non_det_src);
        new_args.push_back(std::move(else_res));
        return preserveNonDeterminismIfConstant(
            localFoldOnly(
                createResolvedFunction(ctx.query_context, (new_args.size() == 3) ? "if" : "multiIf", std::move(new_args)),
                ctx.query_context,
                ctx.fold_cfg),
            all_conds_det,
            non_det_src);
    }

    return buildBaseMapAccess(map_expr, key_expr, kind, ctx);
}

}

QueryTreeNodePtr trySimplifyMapLookup(const FunctionNode & lookup, const ContextPtr & context, const MapColumnResolver & resolve_column)
{
    if (!lookup.isResolved() || !lookup.isOrdinaryCall() || lookup.isConvertedToNullable())
        return nullptr;

    MapAccessKind kind;
    const auto & name = lookup.getFunctionName();
    if (name == "arrayElement")
        kind = MapAccessKind::ArrayElement;
    else if (name == "has" || name == "mapContainsKey")
        kind = MapAccessKind::ContainsKey;
    else
        return nullptr;

    const auto & args = lookup.getArguments().getNodes();
    if (args.size() != 2 || isNothingOrNullableNothing(lookup.getResultType()))
        return nullptr;

    const auto outer_map_type_ptr = args[0]->getResultType();
    const auto * outer_map_type = typeid_cast<const DataTypeMap *>(outer_map_type_ptr.get());
    if (!outer_map_type || !isSupportedMapKeyType(outer_map_type->getKeyType()))
        return nullptr;

    const auto * key = args[1]->as<ConstantNode>();
    if (!key || !key->isDeterministic() || key->isNull() || isNullableOrLowCardinalityNullable(key->getResultType())
        || isNothingOrNullableNothing(key->getResultType()))
        return nullptr;

    auto map = args[0];
    if (const auto * column = map->as<ColumnNode>())
    {
        if (!resolve_column)
            return nullptr;
        map = resolve_column(*column);
    }
    if (!map || hasDisallowedRewriteBodyNodes(map))
        return nullptr;

    const auto & settings = context->getSettingsRef();
    const bool fold = settings[Setting::enable_early_constant_folding];
    PushdownContext ctx{
        context, resolve_column, {fold, fold && !context->isDistributed()},
        settings[Setting::short_circuit_function_evaluation] != ShortCircuitFunctionEvaluation::DISABLE};
    auto result = tryPushMapAccess(map, args[1], kind, ctx, 0);
    if (!result || !ctx.applied_rule)
        return nullptr;
    result = castResultIfNeeded(std::move(result), lookup.getResultType(), context, ctx.fold_cfg);
    return isSameType(*result->getResultType(), *lookup.getResultType()) ? result : nullptr;
}

}
