#pragma once

#include <Core/ColumnNumbers.h>
#include <Common/SipHash.h>
#include <Core/ColumnsWithTypeAndName.h>
#include <Core/IResolvedFunction.h>
#include <Core/Names.h>
#include <Core/ValuesWithType.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <DataTypes/IDataType_fwd.h>
#include <Functions/ComparisonOrderDomain.h>
#include <Interpreters/Context_fwd.h>

#include <optional>

#include "config.h"

#include <concepts>
#include <functional>
#include <memory>

/// This file contains user interface for functions.

namespace llvm
{
    class LLVMContext;
    class Value;
    class IRBuilderBase;
}

struct FunctionsStressTestThread;

namespace DB
{

class Field;
struct FieldInterval;
using FieldIntervalPtr = std::shared_ptr<FieldInterval>;
struct ComparisonParams;

class IFunctionOverloadResolver;
using FunctionOverloadResolverPtr = std::shared_ptr<IFunctionOverloadResolver>;
using FunctionCreator = std::function<FunctionOverloadResolverPtr(ContextPtr)>;

struct FunctionExecutionProfile
{
    /// executed_rows records the number of rows processed by a function. In a short-circuit function,
    /// the executed_rows for lazily executed arguments can be less than the input rows, as some rows may
    /// be filtered out before the argument is executed.
    size_t executed_rows = 0;

    /// The total executed elapsed, including lazy_executed_additional_elapsed.
    size_t execution_elapsed = 0;

    /// When executing a function lazily, we filter out unprocessed rows using a bitmap and expand the
    /// result to the original size. The lazy_executed_additional_elapsed metric is the time of these
    /// operations for this function only: it is exactly what disappears when the function is executed eagerly.
    /// It does not include the same overhead of the lazily executed arguments, which is a part of
    /// execution_elapsed: they stay lazy under an eager parent, so that overhead remains in its eager cost.
    size_t lazy_executed_additional_elapsed = 0;

    /// For short-circuit lazy executed arguments, their execution must be profiled, with the first element
    /// of the pair indicating the argument's index.
    VectorWithMemoryTracking<std::pair<size_t, FunctionExecutionProfile>> argument_profiles;
};

/// The trailing parameter pack of the `IExecutableFunction::execute` wrappers: a single profile pointer for
/// the profiled execution, or nothing at all for the plain one. The plain instantiation has exactly the
/// signature and the code of the wrappers without profiling: even an unused parameter changes their stack
/// frames, and the hot functions executed under them are sensitive to the stack layout.
template <typename T>
concept FunctionExecutionProfilePointer = std::same_as<T, FunctionExecutionProfile *>;

/// The simplest executable object.
/// Motivation:
///  * Prepare something heavy once before main execution loop instead of doing it for each columns.
///  * Provide const interface for IFunctionBase (later).
///  * Create one executable function per thread to use caches without synchronization (later).
class IExecutableFunction
{
public:
    IExecutableFunction();

    virtual ~IExecutableFunction() = default;

    /// Get the main function name.
    [[nodiscard]] virtual String getName() const = 0;

    // profile is optional. It helps to improve expression execution.
    [[nodiscard]] ColumnPtr execute(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count, bool dry_run, FunctionExecutionProfile * profile = nullptr) const;

    /// True when a NULL argument makes `result_type` NULL. The default implementation for Nulls
    /// guarantees this only when `result_type` can hold a NULL. Functions that handle NULLs
    /// themselves but still propagate them (`CAST`, `toNullable`, ...) override this.
    [[nodiscard]] virtual bool isNullPropagating(const DataTypePtr & result_type) const;

    /// True when the result on not null values does not depend on whether the argument types are `Nullable` or `LowCardinality`.
    /// Only the result type can differ, e.g. `x % toNullable(19)` and `x % 19`, but not `byteSize(x, toNullable(19))`.
    /// It is true for the default implementations for `Nullable` and `LowCardinality`. Index analysis uses it to match expressions,
    /// and the filter push down uses it to remove the `Nullable` casts of `join_use_nulls`.
    [[nodiscard]] virtual bool isResultIndependentOfNullability(const DataTypes & /*arguments*/, const DataTypePtr & /*result_type*/) const
    {
        return useDefaultImplementationForNulls() && useDefaultImplementationForLowCardinalityColumns();
    }

    /// Cancel current execution if possible
    /// Method `execute` called from another thread should stop after this method is called and throw an exception.
    virtual void cancelExecution() const {}

    /// Returns indexes of arguments that must be `ColumnConst`.
    [[nodiscard]] virtual ColumnNumbers getArgumentsThatAreAlwaysConstant() const { return {}; }

protected:
    friend struct ::FunctionsStressTestThread;

    [[nodiscard]] virtual ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const = 0;

    [[nodiscard]] virtual ColumnPtr executeImplWithProfile(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count, FunctionExecutionProfile * profile) const;

    [[nodiscard]] virtual ColumnPtr executeDryRunImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const
    {
        return executeImpl(arguments, result_type, input_rows_count);
    }

    /** Default implementation in presence of Nullable arguments or NULL constants as arguments is the following:
      *  if some of arguments are NULL constants then return NULL constant (the underlying function
      *   may or may not be executed in this case),
      *  if some of arguments are Nullable, then execute function as usual for columns,
      *   where Nullable columns are substituted with nested columns,
      *   and wrap result in Nullable column where NULLs are in all rows where any of arguments are NULL.
      * The underlying function may or may not be called for the rows containing NULLs. When called,
      * arbitrary values are used instead of NULLs - whatever values happened to be in ColumnNullable's
      * nested column; typically default values, but that's not guaranteed.
      * So this only makes sense for functions that don't fail and don't have side effects.
      */
    [[nodiscard]] virtual bool useDefaultImplementationForNulls() const { return true; }

    /** Default implementation in presence of arguments with type Nothing is the following:
      *  If some of arguments have type Nothing then default implementation is to return constant column with type Nothing
      */
    [[nodiscard]] virtual bool useDefaultImplementationForNothing() const { return true; }

    /** If the function have non-zero number of arguments,
      *  and if all arguments are constant, that we could automatically provide default implementation:
      *  arguments are converted to ordinary columns with single value, then function is executed as usual,
      *  and then the result is converted to constant column.
      */
    [[nodiscard]] virtual bool useDefaultImplementationForConstants() const { return false; }

    /** If function arguments has single low cardinality column and all other arguments are constants, call function on nested column.
      * Otherwise, convert all low cardinality columns to ordinary columns.
      * Returns ColumnLowCardinality if at least one argument is ColumnLowCardinality.
      */
    [[nodiscard]] virtual bool useDefaultImplementationForLowCardinalityColumns() const { return true; }

    /** Called before the default implementation for LowCardinality when the result type is LowCardinality.
      * The default implementation computes the result as a full column and then inserts every row into a new
      * dictionary, which costs a hash table lookup per row. A function whose result is drawn from a small set
      * of values known in advance (e.g. `if` with constant branches) can build the dictionary indexes directly.
      * Returns nullptr to use the default implementation.
      */
    [[nodiscard]] virtual ColumnPtr executeForLowCardinalityResultImpl(
        const ColumnsWithTypeAndName & /*arguments*/, const DataTypePtr & /*result_type*/, size_t /*input_rows_count*/) const
    {
        return nullptr;
    }

    /** If function arguments has single sparse column and all other arguments are constants, call function on nested column.
      * Otherwise, convert all sparse columns to ordinary columns.
      * If default value doesn't change after function execution, returns sparse column as a result.
      * Otherwise, result column is converted to full.
      */
    [[nodiscard]] virtual bool useDefaultImplementationForSparseColumns() const { return true; }

    /** If function arguments have replicated columns with the same indexes and all other arguments are constants, call function on nested columns.
      * Otherwise, convert all replicated columns to ordinary columns.
      */
    [[nodiscard]] virtual bool useDefaultImplementationForReplicatedColumns() const { return true; }

    /** True if function can be called on default arguments and won't throw.
      * Counterexample: modulo(0, 0)
      *
      * Useful when executing on LowCardinality dictionary, which contains default value even if
      * none of the rows use it.
      *
      * Also used when executing on Nullable columns: `createBlockWithNestedColumns` leaves the rows
      * behind a NULL untouched, so a function that declines this contract is not executed on them
      * either - they are filtered out first and get NULL, or the default if the result type cannot be
      * `Nullable`. This means the nested value under a NULL is not observable for such a function, e.g.:
      *   select assumeNotNull(materialize(null::Nullable(Int32)) + 42) as x
      *   ┌──x─┐
      *   │ 42 │
      *   └────┘
      * still holds for `plus` (which accepts the contract), while a declining function such as
      * `modulo` yields the default of its result type there instead.
      */
    [[nodiscard]] virtual bool canBeExecutedOnDefaultArguments() const { return true; }
    /// The same for these arguments, for a function that throws on the default value of only some argument types.
    [[nodiscard]] virtual bool canBeExecutedOnDefaultArguments(const ColumnsWithTypeAndName & /*arguments*/) const { return canBeExecutedOnDefaultArguments(); }

    /// True if the result does not depend on the values of the non-constant arguments, e.g. `length` of a `FixedString(N)`.
    [[nodiscard]] virtual bool isResultIndependentOfArgumentValues(const ColumnsWithTypeAndName & /*arguments*/) const { return false; }

    /** True if function might throw an exception during execution.
      */
    [[nodiscard]] virtual bool canThrow(const DataTypesWithConstInfo & /*arguments*/) const { return true; }

    /** The default implementations above may execute the function over a representation that stores
      * equal rows once (replicated nested rows, sparse values, a LowCardinality dictionary) and map the
      * result back onto the logical rows, which is sound only if the result is determined by the
      * argument values. A function answering `false` is executed over materialized rows instead.
      * See `IFunction::isDeterministicInScopeOfQuery` for the property itself.
      */
    [[nodiscard]] virtual bool isDeterministicInScopeOfQuery() const { return true; }

private:

    template <FunctionExecutionProfilePointer... Profile>
    [[nodiscard]] ColumnPtr defaultImplementationForConstantArguments(
            const ColumnsWithTypeAndName & args,
            const DataTypePtr & result_type,
            size_t input_rows_count,
            bool dry_run,
            Profile... profile) const;

    template <FunctionExecutionProfilePointer... Profile>
    [[nodiscard]] ColumnPtr defaultImplementationForNulls(
            const ColumnsWithTypeAndName & args,
            const DataTypePtr & result_type,
            size_t input_rows_count,
            bool dry_run,
            Profile... profile) const;

    [[nodiscard]] ColumnPtr defaultImplementationForNothing(
            const ColumnsWithTypeAndName & args, const DataTypePtr & result_type, size_t input_rows_count) const;

    template <FunctionExecutionProfilePointer... Profile>
    [[nodiscard]] ColumnPtr executeWithoutLowCardinalityColumns(
            const ColumnsWithTypeAndName & args,
            const DataTypePtr & result_type,
            size_t input_rows_count,
            bool dry_run,
            Profile... profile) const;

    /// The function and every lambda passed to it are deterministic in the scope of the query.
    [[nodiscard]] bool isCallDeterministicInScopeOfQuery(const ColumnsWithTypeAndName & arguments) const;

    template <FunctionExecutionProfilePointer... Profile>
    [[nodiscard]] ColumnPtr executeWithoutSparseColumns(
            const ColumnsWithTypeAndName & arguments,
            const DataTypePtr & result_type,
            size_t input_rows_count,
            bool dry_run,
            Profile... profile) const;

    /// `execute` without overriding `FunctionExecutionProfile::executed_rows` with the logical rows of the call.
    template <FunctionExecutionProfilePointer... Profile>
    [[nodiscard]] ColumnPtr executeWithoutProfiledRows(
            const ColumnsWithTypeAndName & arguments,
            const DataTypePtr & result_type,
            size_t input_rows_count,
            bool dry_run,
            Profile... profile) const;

    template <FunctionExecutionProfilePointer... Profile>
    [[nodiscard]] ColumnPtr executeWithoutReplicatedColumns(
            const ColumnsWithTypeAndName & arguments,
            const DataTypePtr & result_type,
            size_t input_rows_count,
            bool dry_run,
            Profile... profile) const;

    bool short_circuit_function_evaluation_for_nulls = false;
    double short_circuit_function_evaluation_for_nulls_threshold = 0.0;
};

using ExecutableFunctionPtr = std::shared_ptr<IExecutableFunction>;

/** Function with known arguments and return type (when the specific overload was chosen).
  * It is also the point where all function-specific properties are known.
  */
class IFunctionBase : public IResolvedFunction
{
public:

    ~IFunctionBase() override = default;

    virtual ColumnPtr execute( /// NOLINT
        const ColumnsWithTypeAndName & arguments,
        const DataTypePtr & result_type,
        size_t input_rows_count,
        bool dry_run) const;

    virtual ColumnPtr execute( /// NOLINT
        const ColumnsWithTypeAndName & arguments,
        const DataTypePtr & result_type,
        size_t input_rows_count,
        bool dry_run,
        FunctionExecutionProfile * profile) const;

    /// Get the main function name.
    virtual String getName() const = 0;

    /// True if `rhs` is the same callable for ColumnFunction concatenation.
    /// `ColumnFunction::insertRangeFrom` keeps the destination FunctionBasePtr for all rows,
    /// so structureEquals must only succeed when executing either instance is equivalent.
    /// Default: the same object. Wrappers that mint a fresh IFunctionBase per chunk (e.g.
    /// FunctionExpression) override this to compare the underlying expression identity.
    virtual bool isEqual(const IFunctionBase & rhs) const { return this == &rhs; }

    /** Contributes whatever decides the values this function produces beyond its name, its
      * parameters and the types it was resolved for: a conversion, for instance, captures the
      * settings that tell it how to parse. Anything that keys an expression by a hash - the query
      * condition cache, the reuse of collected statistics - relies on this, so a function that
      * captures a setting must override this and hash it, as the conversions, the comparisons,
      * the `JSON*` functions, `JSONAllPaths*`, `JSONAllValues`, `has` / `indexOf` / `countEqual` and
      * `empty` / `notEmpty` on `JSON`, `countMatches`, `formatQuery`, `toJSONString` and `visibleWidth` do. A
      * function that does not is keyed by its name and types alone, and two sessions that differ in
      * the setting it captured share one key (the query condition cache still tells them apart by
      * `queryConditionCacheSettingsSalt`, the statistics cache does not).
      */
    virtual void updateHash(SipHash &) const {}

    const Array & getParameters() const final;

    /// Do preparations and return executable.
    /// sample_columns should contain data types of arguments and values of constants, if relevant.
    virtual ExecutableFunctionPtr prepare(const ColumnsWithTypeAndName & arguments) const = 0;

#if USE_EMBEDDED_COMPILER
    virtual ColumnNumbers getArgumentsThatDontParticipateInCompilation(const DataTypes & /*types*/) const { return {}; }

    virtual bool isCompilable() const { return false; }

    /** Produce LLVM IR code that operates on scalar values. See `toNativeType` in DataTypes/Native.h
      * for supported value types and how they map to LLVM types.
      *
      * NOTE: the builder is actually guaranteed to be exactly `llvm::IRBuilder<>`, so you may safely
      *       downcast it to that type. This method is specified with `IRBuilderBase` because forward-declaring
      *       templates with default arguments is impossible and including LLVM in such a generic header
      *       as this one is a major pain.
      */
    virtual llvm::Value * compile(llvm::IRBuilderBase & /*builder*/, const ValuesWithType & /*arguments*/) const;

#endif

    virtual bool isStateful() const { return false; }

    /** Returns true if the result of the function for a row depends on the block the function is executed on,
      * and not only on the values of the arguments in this row:
      * - on the number of rows in the block: `blockSize`, `blockSerializedSize`;
      * - on the position of the row and on the rows before it: every stateful function (`rowNumberInBlock`,
      *   `runningDifference`), and `arrayShuffle` with a seed, whose generator is advanced by each row;
      * - on the representation of the columns of the block: `isConstant`, `lowCardinalityIndices`, `dumpColumnStructure`,
      *   `toColumnTypeName`, `byteSize`.
      * Such a function returns another result if rows are removed from its block before it is executed, for example
      * by a filter that is applied before it instead of after it. An optimization that changes the block
      * an expression is evaluated on has to leave such an expression alone.
      *
      * This is not the same as being non-deterministic. `rand` is not deterministic, but it is not block-dependent:
      * its values are as good on a part of the rows as on all of them. `isConstant` is deterministic in the scope
      * of a query, but it is block-dependent.
      *
      * A function declares this property itself, and `ActionsDAG::hasBlockDependentFunctions` checks an expression,
      * so that an optimization does not need a list of such functions of its own.
      */
    virtual bool isBlockDependent() const { return isStateful(); }

    /** Returns true if evaluating the function is observable outside of the value it returns: it spends a
      * noticeable amount of time, performs an external request, or accounts profile events that a user can
      * read back. `sleep` and `sleepEachRow` are the in-tree examples.
      * Such a function still returns the same value for the same arguments, so it is neither
      * non-deterministic nor stateful, but an optimization that changes how many times or on how many rows
      * an expression is evaluated changes what an observer sees, so it has to leave the expression alone.
      */
    virtual bool hasObservableSideEffects() const { return false; }

    /** Returns true if the function maps a variable-size argument (`String`, `FixedString`, `Array`, `Map`)
      * to a small fixed-size result, so that computing it early and carrying the result instead of the
      * argument strictly reduces the volume of data flowing through the query plan.
      * Examples: `length`, `lengthUTF8`, `empty`, `notEmpty`.
      * Used by the `pushDownVolumeReducingFunction` query plan optimization.
      */
    virtual bool isVolumeReducing() const { return false; }

    /** Returns true if the function costs far more than reading its arguments, e.g. one network
      * request per row. Can be used to postpone the execution of such functions as much as possible
      * (e.g. PREWHERE vs. WHERE)
      */
    virtual bool isExpensive() const { return false; }

    /** Returns true if this is a spatial predicate for which bbox-disjoint pruning is safe.
      * Specifically: if the bounding boxes of the geometry arguments are disjoint,
      * the function is guaranteed to return 0/false for all such rows.
      * Default: false. Spatial intersection/containment functions override this to return true.
      * UDFs with spatial semantics can also override this to enable Parquet row group / page pruning.
      */
    virtual bool isSpatialPredicate() const { return false; }

    /** Returns true if every value of the result is 0, 1 or NULL, so comparing it with 0 or 1 yields the value
      * itself or its negation. A `UInt8` result type does not imply this (e.g. `countDigits`).
      */
    virtual bool isBooleanValued() const { return false; }

    /** Should we evaluate this function while constant folding, if arguments are constants?
      * Usually this is true. Notable counterexample is function 'sleep'.
      * If we will call it during query analysis, we will sleep extra amount of time.
      */
    virtual bool isSuitableForConstantFolding() const { return true; }

    /** If function isSuitableForConstantFolding then, this method will be called during query analysis
      * if some arguments are constants. For example logical functions (AndFunction, OrFunction) can
      * return the result based on some constant arguments.
      * Arguments are passed without modifications, useDefaultImplementationForNulls, useDefaultImplementationForNothing,
      * useDefaultImplementationForConstants, useDefaultImplementationForLowCardinality are not applied.
      */
    virtual ColumnPtr getConstantResultForNonConstArguments(
        const ColumnsWithTypeAndName & /* arguments */, const DataTypePtr & /* result_type */) const { return nullptr; }

    /** Function is called "injective" if it returns different result for different values of arguments.
      * Example: hex, negate, tuple...
      *
      * Function could be injective with some arguments fixed to some constant values.
      * Examples:
      *  plus(const, x);
      *  multiply(const, x) where x is an integer and constant is not divisible by two;
      *  concat(x, 'const');
      *  concat(x, 'const', y) where const contain at least one non-numeric character;
      *  concat with FixedString
      *  dictGet... functions takes name of dictionary as its argument,
      *   and some dictionaries could be explicitly defined as injective.
      *
      * It could be used, for example, to remove useless function applications from GROUP BY.
      *
      * Sometimes, function is not really injective, but considered as injective, for purpose of query optimization.
      * For example, toString function is not injective for Float64 data type,
      *  as it returns 'nan' for many different representation of NaNs.
      * But we assume, that it is injective. This could be documented as implementation-specific behaviour.
      *
      * sample_columns should contain data types of arguments and values of constants, if relevant.
      * NOTE: to check is function injective with any arguments, you can pass
      *       empty columns as sample_columns (since most of the time function will
      *       ignore it anyway, and creating arguments just for checking is
      *       function injective or not is overkill).
      */
    virtual bool isInjective(const ColumnsWithTypeAndName & /*sample_columns*/) const { return false; }

    /// For a comparison: the settings it was built with, which decide e.g. how it reads a string compared with a date. Null otherwise.
    virtual const ComparisonParams * getComparisonParams() const { return nullptr; }

    /** Function is called "idempotent" if f(f(x, c...), c...) = f(x, c...), and an "involution" if f(f(x, c...), c...) = x,
      * for every value of the first argument `x`, where the other arguments `c...` are the same constants.
      * Examples: `lower`, `toDate` and `floor` are idempotent, `reverse` and `bitNot` are involutions.
      *
      * If the result has the type of `x`, a function with one of these properties does not throw for any value of this type,
      * except for a value that is too large for the function.
      *
      * sample_columns are the same as for `isInjective`.
      */
    virtual bool isIdempotent(const ColumnsWithTypeAndName & /*sample_columns*/) const { return false; }
    virtual bool isInvolution(const ColumnsWithTypeAndName & /*sample_columns*/) const { return false; }

    /** For an idempotent function whose result has the type of the first argument: a `UInt8` column that tells which of the values
      * in the first argument the function can return. nullptr means exactly the values that the function does not change.
      * A function that is not exactly idempotent because of rounding errors must override it.
      */
    virtual ColumnPtr getPossibleResults(const ColumnsWithTypeAndName & /*arguments*/, size_t /*input_rows_count*/) const { return nullptr; }

    /** Return the shared ordering used by this resolved comparison.
      * An invalid domain means that composing this comparison transitively is not proven safe.
      */
    virtual ComparisonOrderDomain getComparisonOrderDomain() const
    {
        return {};
    }

    /** Function is called "deterministic", if it returns same result for same values of arguments.
      * Most of functions are deterministic. Notable counterexample is rand().
      * Sometimes, functions are "deterministic" in scope of single query
      *  (even for distributed query), but not deterministic it general.
      * Example: now(). Another example: functions that work with periodically updated dictionaries.
      *
      * Also means that the function cannot return different values depending on
      * the constness of arguments (same value, different constness => same result).
      * Counterexamples: `isConstant`, `toColumnTypeName`.
      */

    virtual bool isDeterministic() const { return true; }

    virtual bool isDeterministicInScopeOfQuery() const { return true; }

    /** This is a special flags for functions which return constant value for the server,
      * but the result could be different for different servers in distributed query.
      *
      * This functions can't support constant folding on the initiator, but can on the follower.
      * We can't apply some optimizations as well (e.g. can't remove constant result from GROUP BY key).
      * So, it is convenient to have a special flag for them.
      *
      * Examples are: "__getScalar" and every function from serverConstants.cpp
      */
    virtual bool isServerConstant() const { return false; }

    /** The result depends on the names of the argument columns, not only on their values and types.
      * Example: `formatRow('JSONEachRow', x)` writes the name of the column `x`.
      * The names of the same expression can differ, e.g. between a query and a table key, so expressions
      * with such a function must not be matched by name or by structure (index analysis, projections).
      */
    virtual bool dependsOnArgumentNames() const { return false; }

    /** The names of the arguments that the result depends on, if the function knows them (see `dependsOnArgumentNames`).
      * Two such functions with the same names give the same result for the same arguments, so their expressions
      * can be matched by structure, e.g. a lambda body with `formatRow` in a projection and in a query.
      */
    virtual std::optional<Names> getUsedArgumentNames() const { return {}; }

    /** Lets you know if the function is monotonic in a range of values.
      * This is used to work with the index in a sorted chunk of data.
      * And allows to use the index not only when it is written, for example `date >= const`, but also, for example, `toMonth(date) >= 11`.
      * All this is considered only for functions of one argument.
      */
    virtual bool hasInformationAboutMonotonicity() const { return false; }

    /** Lets you know if the function has its definition of preimage.
      * This is used to work with predicate optimizations, where the comparison between
      * f(x) and a constant c could be converted to the comparison between x and f's preimage [b, e).
      */
    virtual bool hasInformationAboutPreimage() const { return false; }

    struct ShortCircuitSettings
    {
        /// Should we enable lazy execution for the nth argument of short-circuit function?
        /// Example 1st argument: if(cond, then, else), we don't need to execute cond lazily.
        /// Example other arguments: 1st, 2nd, 3rd argument of dictGetOrDefault should always be calculated.
        UnorderedSetWithMemoryTracking<size_t> arguments_with_disabled_lazy_execution;

        /// Should we enable lazy execution for functions, that are common descendants of
        /// different short-circuit function arguments?
        /// Example 1: if (cond, expr1(..., expr, ...), expr2(..., expr, ...)), we don't need
        /// to execute expr lazily, because it's used in both branches.
        /// Example 2: and(expr1, expr2(..., expr, ...), expr3(..., expr, ...)), here we
        /// should enable lazy execution for expr, because it must be filtered by expr1.
        bool enable_lazy_execution_for_common_descendants_of_arguments{};
        /// Should we enable lazy execution without checking isSuitableForShortCircuitArgumentsExecution?
        /// Example: toTypeName(expr), even if expr contains functions that are not suitable for
        /// lazy execution (because of their simplicity), we shouldn't execute them at all.
        bool force_enable_lazy_execution{};
        /// Does the result of the function not depend on the order in which its arguments are executed,
        /// and can the function receive any of its arguments lazily? Example: and, or.
        /// Then `arguments_with_disabled_lazy_execution` is only a preference: if the argument listed there
        /// is heavy while another one is cheap, the cheap one is executed on all rows instead,
        /// and the function is free to execute its lazy arguments in any order,
        /// see `ExpressionActions` and `ShortCircuitArgumentStatistics`.
        bool arguments_are_commutative{};
    };

    /** Function is called "short-circuit" if it's arguments can be evaluated lazily
      * (examples: and, or, if, multiIf). If function is short circuit, it should be
      *  able to work with lazy executed arguments,
      *  this method will be called before function execution.
      *  If function is short circuit, it must define all fields in settings for
      *  appropriate preparations. Number of arguments is provided because some settings might depend on it.
      *  Example: multiIf(cond, else, then) and multiIf(cond1, else1, cond2, else2, ...), the first
      *  version can enable enable_lazy_execution_for_common_descendants_of_arguments setting, the second - not.
      */
    virtual bool isShortCircuit(ShortCircuitSettings & /*settings*/, size_t /*number_of_arguments*/) const { return false; }

    /** Should we evaluate this function lazily in short-circuit function arguments?
      * If function can throw an exception or it's computationally heavy, then
      * it's suitable, otherwise it's not (due to the overhead of lazy execution).
      * Suitability may depend on function arguments.
      */
    virtual bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const = 0;

    /// True if the function might throw an exception while it is executed, for these argument types.
    /// See `IFunction::canThrow`. The default is conservative.
    virtual bool canThrow(const DataTypesWithConstInfo & /*arguments*/) const { return true; }

    /// True if the result depends only on argument values, not column names. formatRowNoNewline
    /// and toTypeName are counter examples. Default is conservative
    virtual bool isNameInsensitive() const { return false; }

    /** Whether this function, called on `other_arguments` with the result type `other_result_type`, returns the same values as
      * on `arguments`, the arguments it was built for, when the arguments have the same values. A value does not depend on
      * `Nullable` and `LowCardinality`: `1` as `UInt8` and as `Nullable(UInt8)` is one value. The non-constant arguments have
      * the same values; the constant arguments have their columns in both lists, and the function compares them. Index analysis
      * uses it to match a key expression with a predicate that has another type, see `ActionsDAGStructuralClasses`.
      * The default is true only for the same types and the same constants.
      */
    [[nodiscard]] virtual bool hasSameResultFor(
        const ColumnsWithTypeAndName & arguments, const ColumnsWithTypeAndName & other_arguments, const DataTypePtr & other_result_type) const;

    /// The property of monotonicity for a certain range.
    struct Monotonicity
    {
        bool is_monotonic = false;   /// Is the function monotonous (non-decreasing or non-increasing).
        bool is_positive = true;     /// true if the function is non-decreasing, false if non-increasing. If is_monotonic = false, then it does not matter.
        bool is_always_monotonic = false; /// Is true if function is monotonic on the whole input range I
        bool is_strict = false;      /// true if the function is strictly decreasing or increasing.
        /// Is true if the function is monotonic over the whole subset of the input range on which it
        /// is defined and throws an exception for the rest (weaker than is_always_monotonic). A function
        /// that wraps around instead does not qualify, because a key expression stores its wrapped results.
        /// It is enough to push a comparison constant through a sorting or partition key expression:
        /// a constant outside of that subset is rejected by the guards in `applyFunctionChainToColumn`.
        /// It is not enough to map a key range through the function, which needs `is_monotonic`.
        bool is_always_monotonic_where_defined = false;
    };

    /** Get information about monotonicity on a range of values. Call only if hasInformationAboutMonotonicity.
      * NULL can be passed as one of the arguments. This means that the corresponding range is unlimited on the left or on the right.
      */
    virtual Monotonicity getMonotonicityForRange(const IDataType & /*type*/, const Field & /*left*/, const Field & /*right*/) const;

    /** Get the preimage of a function in the form of a left-closed and right-open interval. Call only if hasInformationAboutPreimage.
      * nullptr might be returned if the point (a single value) is invalid for this function.
      */
    virtual FieldIntervalPtr getPreimage(const IDataType & /*type*/, const Field & /*point*/) const;

    /// has same address for all aliases / case variants of a function
    /// nullptr when the function is constructed outside the factory
    const FunctionCreator * getFactoryHandle() const { return factory_handle; }
    void setFactoryHandle(const FunctionCreator * h) const { factory_handle = h; }

    /// A new resolver that builds this function with the same settings for other argument types,
    /// or nullptr if the function does not support it.
    virtual FunctionOverloadResolverPtr recreateOverloadResolver() const { return nullptr; }

private:
    mutable const FunctionCreator * factory_handle = nullptr;
};

using FunctionBasePtr = std::shared_ptr<const IFunctionBase>;

/// True if `lhs` and `rhs` give the same result for the same arguments as far as the names of the arguments are concerned:
/// none of them depends on the names, or both use the same names. See `IFunctionBase::dependsOnArgumentNames`.
bool haveSameUsedArgumentNames(const IFunctionBase & lhs, const IFunctionBase & rhs);


/** Creates IFunctionBase from argument types list (chooses one function overload).
  * Warning: One instance of IFunctionOverloadResolver can only be used to resolve one overload.
  *          To resolve a different overload, get a new IFunctionOverloadResolver from the factory.
  *          Calling `build` again with different arguments will subtly break things in some cases.
  *          TODO: Fix this. Known offenders are IFunction implementations with mutable fields,
  *                e.g. see `mutable bool to_nullable` in FunctionsConversion.h
  */
class IFunctionOverloadResolver : public std::enable_shared_from_this<IFunctionOverloadResolver>
{
public:
    virtual ~IFunctionOverloadResolver() = default;

    virtual FunctionBasePtr build(const ColumnsWithTypeAndName & arguments) const;

    /// Checks the privileges required to use the function. `build` calls it before anything else.
    /// Do not check privileges in the creator of a function: `FunctionFactory::get` creates functions
    /// also only to read their properties (for example, `isDeterministic`), and this must not throw.
    virtual void checkAccessOnBuild() const {}

    /// Checks the privileges that depend on the arguments, for example on the name of a dictionary. `build` calls it before it
    /// validates the arguments and before it chooses an adaptor for `Dynamic`, which resolves the function only at execution.
    virtual void checkArgumentsAccessOnBuild(const ColumnsWithTypeAndName & /*arguments*/) const {}

    void getLambdaArgumentTypes(DataTypes & arguments) const;

    void checkNumberOfArguments(size_t number_of_arguments) const;

    /// Get the main function name.
    virtual String getName() const = 0;

    /// For non-variadic functions, return number of arguments; otherwise return zero (that should be ignored).
    virtual size_t getNumberOfArguments() const = 0;

    /// TODO: This method should not be duplicated here and in IFunctionBase
    /// See the comment for the same method in IFunctionBase
    virtual bool isDeterministic() const { return true; }

    virtual bool isDeterministicInScopeOfQuery() const { return true; }
    virtual bool isInjective(const ColumnsWithTypeAndName &) const { return false; }
    virtual bool isServerConstant() const { return false; }
    virtual bool isVolumeReducing() const { return false; }
    virtual bool isShortCircuit(IFunctionBase::ShortCircuitSettings & /*settings*/, size_t /*number_of_arguments*/) const { return false; }
    /// Returns true for higher-order functions that accept a lambda expression as an argument
    /// (e.g. `arrayMap`, `arrayFilter`, `arrayFold`, `mapApply`). Used as a non-throwing
    /// capability check so callers can avoid invoking `getLambdaArgumentTypes`, which throws
    /// on non-higher-order functions.
    virtual bool isHigherOrderFunction() const { return false; }

    /// Override and return true if function needs to depend on the state of the data.
    virtual bool isStateful() const { return false; }

    /// See `IFunctionBase::isBlockDependent`. The answer can depend on the arguments: `arrayShuffle` is block-dependent with a seed.
    virtual bool isBlockDependent(const DataTypes & /*arguments*/) const { return isStateful(); }

    /// Override and return true if function could take different number of arguments.
    virtual bool isVariadic() const { return false; }

    /// See IFunctionBase::isSpatialPredicate.
    virtual bool isSpatialPredicate() const { return false; }

    /// See IFunctionBase::isBooleanValued.
    virtual bool isBooleanValued() const { return false; }

    /// See `IFunctionBase::isExpensive`.
    virtual bool isExpensive() const { return false; }

    /// For non-variadic functions, return number of arguments; otherwise return zero (that should be ignored).
    /// For higher-order functions (functions, that have lambda expression as at least one argument).
    /// You pass data types with empty DataTypeFunction for lambda arguments.
    /// This function will replace it with DataTypeFunction containing actual types.
    virtual void getLambdaArgumentTypesImpl(DataTypes & arguments) const;

    /// Returns indexes of arguments, that must be ColumnConst
    virtual ColumnNumbers getArgumentsThatAreAlwaysConstant() const { return {}; }

    /// Returns indexes if arguments, that can be Nullable without making result of function Nullable
    /// (for functions like isNull(x))
    virtual ColumnNumbers getArgumentsThatDontImplyNullableReturnType(size_t number_of_arguments [[maybe_unused]]) const { return {}; }

    /// Returns type that should be used as the result type in default implementation for Dynamic.
    /// Function should implement this method if its result type doesn't depend on the arguments types.
    virtual DataTypePtr getReturnTypeForDefaultImplementationForDynamic() const { return nullptr; }

    /// Overload that receives argument types for functions whose return type depends on argument types.
    /// By default delegates to the no-argument version above.
    virtual DataTypePtr getReturnTypeForDefaultImplementationForDynamic(const DataTypes & /*arguments*/) const
    {
        return getReturnTypeForDefaultImplementationForDynamic();
    }

    /// Whether this function allows omitting parentheses in SQL (e.g., NOW, CURRENT_TIMESTAMP)
    virtual bool allowsOmittingParentheses() const { return false; }

    /** The error code reported when the number of arguments does not fit the function's signature.
      *
      * Several functions historically reported a code more specific than
      * `NUMBER_OF_ARGUMENTS_DOESNT_MATCH` - `TOO_FEW_ARGUMENTS_FOR_FUNCTION`,
      * `TOO_MANY_ARGUMENTS_FOR_FUNCTION` or `BAD_ARGUMENTS` - and that code is part of their
      * user-visible contract. Overriding this keeps the legacy diagnostic while the argument
      * types are validated declaratively. `number_of_arguments` is the arity of the offending call.
      */
    virtual int getWrongNumberOfArgumentsErrorCode(size_t number_of_arguments) const;

    /** Declarative signature of this function, see DataTypes/FunctionSignature.h.
      *
      * When non-empty, the default getReturnTypeImpl uses this signature to validate argument
      * types/constness and compute the return type, throwing ILLEGAL_TYPE_OF_ARGUMENT on mismatch.
      *
      * Example: "f(T : Number) -> T".
      */
    virtual String getSignatureString() const { return {}; }

    /** Whether the declarative signature should propagate argument nullability into the result
      * type instead of matching it literally. When true, the default getReturnTypeImpl applies the
      * signature to the arguments with the outer Nullable removed and re-wraps the result in
      * Nullable if any argument was Nullable (and returns Nullable(Nothing) for an only-NULL
      * argument). This is for functions that do NOT use useDefaultImplementationForNulls (so the
      * framework does not do it for them) but still want the declarative signature to own the
      * non-Nullable result type — e.g. the conversion functions.
      */
    virtual bool signaturePropagatesNullability() const { return false; }

    DataTypePtr getReturnType(const ColumnsWithTypeAndName & arguments) const;

    const FunctionCreator * getFactoryHandle() const { return factory_handle; }
    void setFactoryHandle(const FunctionCreator * h) const { factory_handle = h; }

protected:

    virtual FunctionBasePtr buildImpl(const ColumnsWithTypeAndName & /* arguments */, const DataTypePtr & /* result_type */) const;

    virtual DataTypePtr getReturnTypeImpl(const DataTypes & /*arguments*/) const;

    /// This function will be called in default implementation. You can overload it or the previous one.
    virtual DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const;

    /** If useDefaultImplementationForNulls() is true, then change arguments for getReturnType() and build():
      *  if some of arguments are Nullable(Nothing) then don't call getReturnType(), call build() with return_type = Nullable(Nothing),
      *  if some of arguments are Nullable, then:
      *   - Nullable types are substituted with nested types for getReturnType() function
      *   - wrap getReturnType() result in Nullable type and pass to build
      *
      * Otherwise build returns build(arguments, getReturnType(arguments));
      * Note that the function may be called with garbage input for the null rows (but the output will be masked out),
      * so this is not suitable for heavy functions or functions with side effects.
      */
    virtual bool useDefaultImplementationForNulls() const { return true; }

    /** If useDefaultImplementationForNothing() is true, then change arguments for getReturnType() and build():
      *  if some of arguments are Nothing then don't call getReturnType(), call build() with return_type = Nothing,
      * Otherwise build returns build(arguments, getReturnType(arguments));
      */
    virtual bool useDefaultImplementationForNothing() const { return true; }

    /** If useDefaultImplementationForLowCardinalityColumns() is true, then change arguments for getReturnType() and build().
      * If function arguments has low cardinality types, convert them to ordinary types.
      * getReturnType returns ColumnLowCardinality if at least one argument type is ColumnLowCardinality.
      */
    virtual bool useDefaultImplementationForLowCardinalityColumns() const { return true; }

    /** If function arguments has single sparse column and all other arguments are constants, call function on nested column.
      * Otherwise, convert all sparse columns to ordinary columns.
      * If default value doesn't change after function execution, returns sparse column as a result.
      * Otherwise, result column is converted to full.
      */
    virtual bool useDefaultImplementationForSparseColumns() const { return true; }

    /// If it isn't, will convert all ColumnLowCardinality arguments to full columns.
    virtual bool canBeExecutedOnLowCardinalityDictionary() const { return true; }

    /** If useDefaultImplementationForDynamic() is true, then special FunctionBaseDynamicAdaptor will be used
     *  if function arguments has Dynamic column. This adaptor will build and execute this function for all
     *  internal types inside Dynamic column separately and construct result based on results for these types.
     *  If getReturnTypeForDefaultImplementationForDynamic() returns T, then result of such function
     *  will be Nullable(T), otherwise the result will be Dynamic.
     *
     *  We cannot use default implementation for Dynamic if function doesn't use default implementation for NULLs,
     *  because Dynamic column can contain NULLs and we should know how to process them.
      */
    virtual bool useDefaultImplementationForDynamic() const { return useDefaultImplementationForNulls(); }

    /** If useDefaultImplementationForVariant() is true, then special FunctionBaseVariantAdaptor will be used
     *  if function arguments has Variant column. This adaptor will build and execute this function for all
     *  internal types inside Variant column separately and construct result based on results for these types.
     *  The result will be Variant with the union of all variant types from arguments.
     *
     *  We cannot use default implementation for Variant if function doesn't use default implementation for NULLs,
     *  because Variant column can contain NULLs and we should know how to process them.
      */
    virtual bool useDefaultImplementationForVariant() const { return useDefaultImplementationForNulls(); }

    /** Controls the default `Variant` adaptor for a `Variant` argument that carries a custom type name
      * (e.g. `Geometry`, which is a custom-named `Variant`). Defaults to
      * `useDefaultImplementationForVariant`. A function returns false for the custom-named `Variant`
      * types it handles itself, to keep the custom name, while every other `Variant` argument still
      * goes through the default adaptor.
      */
    virtual bool useDefaultImplementationForVariantWithCustomName(const DataTypePtr & /*type*/) const { return useDefaultImplementationForVariant(); }

    /** Controls the default `Dynamic` and `Variant` adaptors per argument. When it returns false, a `Dynamic` or `Variant`
      * argument at `argument_index` does not make the function go through the adaptor: the function handles that argument
      * itself, while another `Dynamic` or `Variant` argument still can go through the adaptor.
      */
    virtual bool useDefaultImplementationForDynamicOrVariantArgument(const ColumnsWithTypeAndName & /*arguments*/, size_t /*argument_index*/) const { return true; }

private:

    DataTypePtr getReturnTypeWithoutLowCardinality(const ColumnsWithTypeAndName & arguments) const;

    /// mutable beacuse it's set after construction by FunctionFactory, resolvers themselves are otherwise immutable
    mutable const FunctionCreator * factory_handle = nullptr;
};

/// Old function interface. Check documentation in IFunction.h.
/// If client do not need stateful properties it can implement this interface.
class IFunction
{
public:

    virtual ~IFunction() = default;

    [[nodiscard]] virtual String getName() const = 0;

    /// See the comment for the same method in `IFunctionOverloadResolver`.
    virtual void checkAccessOnBuild() const {}

    /// See the comment for the same method in `IFunctionOverloadResolver`.
    virtual void checkArgumentsAccessOnBuild(const ColumnsWithTypeAndName & /*arguments*/) const {}

    /// See the comment for the same method in `IFunctionBase`: the adaptor that wraps this interface
    /// into one forwards to this.
    virtual void updateHash(SipHash &) const {}

    /// (Does `result_type` always come from a corresponding `getReturnTypeImpl` call?
    ///  No: FunctionCast::prepareRemoveNullable does something complicated and ends up not respecting
    ///  getReturnTypeImpl sometimes; I didn't understand it. This only applies to conversion functions,
    ///  not any IFunction. Are there other cases where getReturnTypeImpl result is not passed through?
    ///  I don't know. If you know, consider documenting it here.)
    [[nodiscard]] virtual ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const = 0;

    [[nodiscard]] virtual ColumnPtr executeImplWithProfile(
        const ColumnsWithTypeAndName & arguments,
        const DataTypePtr & result_type,
        size_t input_rows_count,
        FunctionExecutionProfile * profile) const;

    [[nodiscard]] virtual ColumnPtr executeImplDryRun(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const
    {
        return executeImpl(arguments, result_type, input_rows_count);
    }

    /// Cancel current `executeImpl` execution if possible
    virtual void cancelExecution() const {}

    /** Default implementation in presence of Nullable arguments or NULL constants as arguments is the following:
      *  if some of arguments are NULL constants then return NULL constant,
      *  if some of arguments are Nullable, then execute function as usual for columns,
      *   where Nullable columns are substituted with nested columns (they have arbitrary values in rows corresponding to NULL value)
      *   and wrap result in Nullable column where NULLs are in all rows where any of arguments are NULL.
      */
    [[nodiscard]] virtual bool useDefaultImplementationForNulls() const { return true; }

    /** True when a NULL argument makes `result_type` NULL. See `IExecutableFunction::isNullPropagating`:
      * override this when the function handles NULLs itself but still propagates them.
      */
    [[nodiscard]] virtual bool isNullPropagating(const DataTypePtr & result_type) const;

    /// See `IExecutableFunction::isResultIndependentOfNullability`.
    [[nodiscard]] virtual bool isResultIndependentOfNullability(const DataTypes & /*arguments*/, const DataTypePtr & /*result_type*/) const
    {
        return useDefaultImplementationForNulls() && useDefaultImplementationForLowCardinalityColumns();
    }

    /// A new resolver that builds this function with the same settings for other argument types, or nullptr if it does not
    /// support it. For a function that its own resolver creates for the argument types; a function that the factory creates
    /// for any argument types is reused as is.
    [[nodiscard]] virtual FunctionOverloadResolverPtr recreateOverloadResolver() const { return nullptr; }

    /** Default implementation in presence of arguments with type Nothing is the following:
      *  If some of arguments have type Nothing then default implementation is to return constant column with type Nothing
      */
    [[nodiscard]] virtual bool useDefaultImplementationForNothing() const { return true; }

    /** If the function have non-zero number of arguments,
      *  and if all arguments are constant, that we could automatically provide default implementation:
      *  arguments are converted to ordinary columns with single value, then function is executed as usual,
      *  and then the result is converted to constant column.
      */
    [[nodiscard]] virtual bool useDefaultImplementationForConstants() const { return false; }

    /** Some arguments could remain constant during this implementation.
      */
    [[nodiscard]] virtual ColumnNumbers getArgumentsThatAreAlwaysConstant() const { return {}; }

    /** If function arguments has single low cardinality column and all other arguments are constants, call function on nested column.
      * Otherwise, convert all low cardinality columns to ordinary columns.
      * Returns ColumnLowCardinality if at least one argument is ColumnLowCardinality.
      */
    [[nodiscard]] virtual bool useDefaultImplementationForLowCardinalityColumns() const { return true; }

    /** Called before the default implementation for LowCardinality when the result type is LowCardinality.
      * The default implementation computes the result as a full column and then inserts every row into a new
      * dictionary, which costs a hash table lookup per row. A function whose result is drawn from a small set
      * of values known in advance (e.g. `if` with constant branches) can build the dictionary indexes directly.
      * Returns nullptr to use the default implementation.
      */
    [[nodiscard]] virtual ColumnPtr executeForLowCardinalityResultImpl(
        const ColumnsWithTypeAndName & /*arguments*/, const DataTypePtr & /*result_type*/, size_t /*input_rows_count*/) const
    {
        return nullptr;
    }

    /** If function arguments has single sparse column and all other arguments are constants, call function on nested column.
      * Otherwise, convert all sparse columns to ordinary columns.
      * If default value doesn't change after function execution, returns sparse column as a result.
      * Otherwise, result column is converted to full.
      */
    [[nodiscard]] virtual bool useDefaultImplementationForSparseColumns() const { return true; }

    /** If function arguments have replicated columns with the same indexes and all other arguments are constants, call function on nested columns.
      * Otherwise, convert all replicated columns to ordinary columns.
      */
    [[nodiscard]] virtual bool useDefaultImplementationForReplicatedColumns() const { return true; }

    /// If it isn't, will convert all ColumnLowCardinality arguments to full columns.
    [[nodiscard]] virtual bool canBeExecutedOnLowCardinalityDictionary() const { return true; }

    [[nodiscard]] virtual bool useDefaultImplementationForDynamic() const { return useDefaultImplementationForNulls(); }
    [[nodiscard]] virtual DataTypePtr getReturnTypeForDefaultImplementationForDynamic() const { return nullptr; }
    [[nodiscard]] virtual DataTypePtr getReturnTypeForDefaultImplementationForDynamic(const DataTypes & /*arguments*/) const
    {
        return getReturnTypeForDefaultImplementationForDynamic();
    }

    [[nodiscard]] virtual bool useDefaultImplementationForVariant() const { return useDefaultImplementationForNulls(); }
    [[nodiscard]] virtual bool useDefaultImplementationForVariantWithCustomName(const DataTypePtr & /*type*/) const { return useDefaultImplementationForVariant(); }
    [[nodiscard]] virtual bool useDefaultImplementationForDynamicOrVariantArgument(const ColumnsWithTypeAndName & /*arguments*/, size_t /*argument_index*/) const { return true; }

    [[nodiscard]] virtual bool canBeExecutedOnDefaultArguments() const { return true; }
    [[nodiscard]] virtual bool canBeExecutedOnDefaultArguments(const ColumnsWithTypeAndName & /*arguments*/) const { return canBeExecutedOnDefaultArguments(); }
    [[nodiscard]] virtual bool isResultIndependentOfArgumentValues(const ColumnsWithTypeAndName & /*arguments*/) const { return false; }

    /// Properties from IFunctionBase (see IFunction.h)
    [[nodiscard]] virtual bool isSuitableForConstantFolding() const { return true; }
    [[nodiscard]] virtual ColumnPtr getConstantResultForNonConstArguments(const ColumnsWithTypeAndName & /*arguments*/, const DataTypePtr & /*result_type*/) const { return nullptr; }
    [[nodiscard]] virtual bool isInjective(const ColumnsWithTypeAndName & /*sample_columns*/) const { return false; }
    [[nodiscard]] virtual const ComparisonParams * getComparisonParams() const { return nullptr; }
    /// The function states only the property itself: the conditions that all functions share are in `FunctionToFunctionBaseAdaptor`.
    [[nodiscard]] virtual bool isIdempotent(const ColumnsWithTypeAndName & /*sample_columns*/) const { return false; }
    [[nodiscard]] virtual bool isInvolution(const ColumnsWithTypeAndName & /*sample_columns*/) const { return false; }
    [[nodiscard]] virtual ColumnPtr getPossibleResults(const ColumnsWithTypeAndName & /*arguments*/, size_t /*input_rows_count*/) const { return nullptr; }
    [[nodiscard]] virtual ComparisonOrderDomain getComparisonOrderDomain(const DataTypes & /*arguments*/) const
    {
        return {};
    }
    [[nodiscard]] virtual bool isDeterministic() const { return true; }
    [[nodiscard]] virtual bool isDeterministicInScopeOfQuery() const { return true; }
    [[nodiscard]] virtual bool isServerConstant() const { return false; }
    /// See `IFunctionBase::dependsOnArgumentNames`.
    [[nodiscard]] virtual bool dependsOnArgumentNames() const { return false; }
    /// See `IFunctionBase::getUsedArgumentNames`.
    [[nodiscard]] virtual std::optional<Names> getUsedArgumentNames() const { return {}; }
    [[nodiscard]] virtual bool isStateful() const { return false; }
    /// See `IFunctionBase::isBlockDependent`. The answer can depend on the arguments: `arrayShuffle` is block-dependent with a seed.
    [[nodiscard]] virtual bool isBlockDependent(const DataTypes & /*arguments*/) const { return isStateful(); }
    /// See `IFunctionBase::hasObservableSideEffects`.
    [[nodiscard]] virtual bool hasObservableSideEffects() const { return false; }
    /// See `IFunctionBase::isVolumeReducing`.
    [[nodiscard]] virtual bool isVolumeReducing() const { return false; }
    /// See `IFunctionBase::isExpensive`.
    [[nodiscard]] virtual bool isExpensive() const { return false; }
    [[nodiscard]] virtual bool isSpatialPredicate() const { return false; }
    /// See IFunctionBase::isBooleanValued.
    [[nodiscard]] virtual bool isBooleanValued() const { return false; }

    using ShortCircuitSettings = IFunctionBase::ShortCircuitSettings;
    virtual bool isShortCircuit(ShortCircuitSettings & /*settings*/, size_t /*number_of_arguments*/) const { return false; }
    /// The same as `isShortCircuit`, but the settings can depend on the argument types.
    virtual bool isShortCircuitForArgumentTypes(ShortCircuitSettings & settings, const DataTypes & arguments) const
    {
        return isShortCircuit(settings, arguments.size());
    }
    [[nodiscard]] virtual bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const = 0;

    /** True if the function might throw an exception while it is executed, for these argument types.
      * Examples: `intDiv` throws on division by zero, `repeat` throws when the result is too large,
      * `equals` throws when a string that is compared to a date cannot be parsed as a date.
      * Errors that depend only on the argument types are irrelevant here: they are reported for
      * every input, so they are not affected by the decisions this property is used for.
      * Logical errors are irrelevant as well, they are bugs and not a part of the contract.
      *
      * It is used to decide whether the rows that are not referenced have to be removed from
      * `ColumnReplicated` arguments before the function is executed: telling that a function
      * cannot throw while it can, surfaces as an exception thrown for rows that the query does
      * not use at all.
      *
      * It is also used to decide whether the arguments of `and`/`or` can be executed in another order
      * (see `IFunctionBase::canThrow`), which does not accept an approximation, so a function
      * describes this property in `canThrowIfKnown`, and `nullopt` means that it does not.
      *
      * For `ColumnReplicated`, the functions that do not describe it fall back to
      * `isSuitableForShortCircuitArgumentsExecution`, which answers a different question ("is it
      * worth to evaluate this function lazily"), and is only a rough approximation of this one:
      * a function that is expensive but cannot throw is reported as throwing (which is safe, it
      * just loses an optimization), while a function that is cheap and can throw is reported as
      * not throwing (which is not safe). Override `canThrowIfKnown` whenever possible.
      */
    [[nodiscard]] virtual std::optional<bool> canThrowIfKnown(const DataTypesWithConstInfo & /*arguments*/) const { return {}; }

    [[nodiscard]] bool canThrow(const DataTypesWithConstInfo & arguments) const
    {
        if (auto res = canThrowIfKnown(arguments))
            return *res;
        return isSuitableForShortCircuitArgumentsExecution(arguments);
    }

    /// Higher-order functions accept at least one lambda expression as an argument.
    [[nodiscard]] virtual bool isHigherOrderFunction() const { return false; }

    /// See `IFunctionBase::isNameInsensitive`
    [[nodiscard]] virtual bool isNameInsensitive() const { return false; }

    /** See `IFunctionBase::hasSameResultFor`. The default is also true if the types differ only in `Nullable` and
      * `LowCardinality`, and the function has the default implementation for them (`isResultIndependentOfNullability`,
      * `useDefaultImplementationForLowCardinalityColumns`).
      */
    [[nodiscard]] virtual bool hasSameResultFor(
        const ColumnsWithTypeAndName & arguments,
        const DataTypePtr & result_type,
        const ColumnsWithTypeAndName & other_arguments,
        const DataTypePtr & other_result_type) const;

    /// Whether the differences in `Nullable` and `LowCardinality` between the types of two calls do not change the values, see
    /// `hasSameResultFor`. The types must be equal without `Nullable` and `LowCardinality`, or differ in a way the caller checks.
    [[nodiscard]] bool areWrappersTransparent(
        const ColumnsWithTypeAndName & arguments,
        const DataTypePtr & result_type,
        const ColumnsWithTypeAndName & other_arguments,
        const DataTypePtr & other_result_type) const;

    [[nodiscard]] virtual bool hasInformationAboutMonotonicity() const { return false; }
    [[nodiscard]] virtual bool hasInformationAboutPreimage() const { return false; }

    /// Whether this function allows omitting parentheses in SQL (e.g., NOW, CURRENT_TIMESTAMP)
    [[nodiscard]] virtual bool allowsOmittingParentheses() const { return false; }

    using Monotonicity = IFunctionBase::Monotonicity;
    [[nodiscard]] virtual Monotonicity getMonotonicityForRange(const IDataType & /*type*/, const Field & /*left*/, const Field & /*right*/) const;
    [[nodiscard]] virtual FieldIntervalPtr getPreimage(const IDataType & /*type*/, const Field & /*point*/) const;

    /// For non-variadic functions, return number of arguments; otherwise return zero (that should be ignored).
    [[nodiscard]] virtual size_t getNumberOfArguments() const = 0;

    [[nodiscard]] virtual DataTypePtr getReturnTypeImpl(const DataTypes & /*arguments*/) const;

    /// Get the result type by argument type. If the function does not apply to these arguments, throw an exception.
    [[nodiscard]] virtual DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const;

    /** The error code reported when the number of arguments does not fit the function's signature.
      *
      * Several functions historically reported a code more specific than
      * `NUMBER_OF_ARGUMENTS_DOESNT_MATCH` - `TOO_FEW_ARGUMENTS_FOR_FUNCTION`,
      * `TOO_MANY_ARGUMENTS_FOR_FUNCTION` or `BAD_ARGUMENTS` - and that code is part of their
      * user-visible contract. Overriding this keeps the legacy diagnostic while the argument
      * types are validated declaratively. `number_of_arguments` is the arity of the offending call.
      */
    [[nodiscard]] virtual int getWrongNumberOfArgumentsErrorCode(size_t number_of_arguments) const;

    /// Declarative signature, see IFunction::getSignatureString. Same opt-in mechanism.
    [[nodiscard]] virtual String getSignatureString() const { return {}; }

    /// See IFunction::signaturePropagatesNullability.
    [[nodiscard]] virtual bool signaturePropagatesNullability() const { return false; }

    [[nodiscard]] virtual bool isVariadic() const { return false; }

    virtual void getLambdaArgumentTypes(DataTypes & /*arguments*/) const;

    [[nodiscard]] virtual ColumnNumbers getArgumentsThatDontImplyNullableReturnType(size_t /*number_of_arguments*/) const { return {}; }


#if USE_EMBEDDED_COMPILER
    [[nodiscard]] virtual ColumnNumbers getArgumentsThatDontParticipateInCompilation(const DataTypes & /*types*/) const { return {}; }

    [[nodiscard]] bool isCompilable(const DataTypes & arguments, const DataTypePtr & result_type) const;

    llvm::Value * compile(llvm::IRBuilderBase & builder, const ValuesWithType & arguments, const DataTypePtr & result_type) const;

#endif

protected:

#if USE_EMBEDDED_COMPILER

    [[nodiscard]] virtual bool isCompilableImpl(const DataTypes & /*arguments*/, const DataTypePtr & /*result_type*/) const { return false; }

    virtual llvm::Value * compileImpl(llvm::IRBuilderBase & /*builder*/, const ValuesWithType & /*arguments*/, const DataTypePtr & /*result_type*/) const;

#endif
};

using FunctionPtr = std::shared_ptr<IFunction>;

}
