#include <Interpreters/ExpressionActionsSettings.h>

#include <Core/Settings.h>
#include <Interpreters/Context.h>

namespace DB
{
namespace Setting
{
    extern const SettingsBool compile_expressions;
    extern const SettingsShortCircuitFunctionEvaluation short_circuit_function_evaluation;
    extern const SettingsBool short_circuit_function_evaluation_reorder_arguments;
    extern const SettingsUInt64 max_temporary_columns;
    extern const SettingsUInt64 max_temporary_non_const_columns;
    extern const SettingsUInt64 min_count_to_compile_expression;
    extern const SettingsBool enable_lazy_columns_replication;
    extern const SettingsBool fuse_tensor_functions;
    extern const SettingsBool fuse_tensor_functions_of_arrays;
}

ExpressionActionsSettings::ExpressionActionsSettings(const Settings & from, CompileExpressions compile_expressions_)
{
    can_compile_expressions = from[Setting::compile_expressions];
    min_count_to_compile_expression = from[Setting::min_count_to_compile_expression];
    max_temporary_columns = from[Setting::max_temporary_columns];
    max_temporary_non_const_columns = from[Setting::max_temporary_non_const_columns];
    compile_expressions = compile_expressions_;
    short_circuit_function_evaluation = from[Setting::short_circuit_function_evaluation];
    short_circuit_function_evaluation_reorder_arguments = from[Setting::short_circuit_function_evaluation_reorder_arguments];
    enable_lazy_columns_replication = from[Setting::enable_lazy_columns_replication];
    fuse_tensor_functions = from[Setting::fuse_tensor_functions];
    fuse_tensor_functions_of_arrays = from[Setting::fuse_tensor_functions_of_arrays];
}

ExpressionActionsSettings::ExpressionActionsSettings(ContextPtr from, CompileExpressions compile_expressions_)
    : ExpressionActionsSettings(from->getSettingsRef(), compile_expressions_)
{
    /// The header of a block can need the execution of a lambda function, but `EXPLAIN` does not run Tensor Engine.
    if (from->getExplainedSubqueries())
        fuse_tensor_functions = false;
}

}
