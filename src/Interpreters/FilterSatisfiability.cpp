#include <Interpreters/FilterSatisfiability.h>

#include "config.h"

#if USE_Z3

#include <Columns/ColumnConst.h>
#include <Common/Exception.h>
#include <Common/LockMemoryExceptionInThread.h>
#include <Common/ProfileEvents.h>
#include <Common/Stopwatch.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/checkStackSize.h>
#include <Core/Field.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/IDataType.h>
#include <Functions/IFunction.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/ActionsDAG.h>
#include <base/extended_types.h>

#include <cmath>
#include <condition_variable>
#include <mutex>
#include <optional>

#include <z3++.h>


namespace ProfileEvents
{
    extern const Event SMTSolverChecks;
    extern const Event SMTSolverUnsatisfiableFilters;
    extern const Event SMTSolverLimitReached;
    extern const Event SMTSolverMicroseconds;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

/** A context of Z3 with a solver in it.
  *
  * Creating a context takes about two milliseconds and 17 MB, and the default solver of Z3 sets up a pipeline
  * of tactics for every check, which takes a millisecond more even for a filter of two comparisons. The solver
  * here is the plain SMT core ("simple solver"), and it is kept with its context between the filters: a filter
  * is asserted in a scope of its own (`push`, `pop`). A check of a small filter then takes under a hundred
  * microseconds in a loop, and a few hundred in a query, where the code and the data of the solver are not
  * in the caches of the processor.
  */
struct SolverInstance
{
    z3::context context;
    z3::solver solver;
    size_t uses = 0;
    /// The limit of steps that the solver has now. Setting a parameter makes the solver read all of them again.
    std::optional<unsigned> max_steps;

    SolverInstance()
        : solver(context, z3::solver::simple())
    {
        /// By default a check installs a handler of `SIGINT` of its own for its duration, so that Ctrl+C stops
        /// the solver. The handlers of a process are not for a library to replace: the server has its own one.
        solver.set("ctrl_c", false);
    }
};

/** A context is used by one thread at a time, and it is too large to have one for every thread, so a few
  * instances are shared. A check is short, as it is limited in steps, so a thread waits for an instance if all of
  * them are busy.
  */
class SolverPool
{
public:
    static SolverPool & instance()
    {
        static SolverPool pool;
        return pool;
    }

    std::unique_ptr<SolverInstance> acquire()
    {
        {
            std::unique_lock lock(mutex);
            has_free_instance.wait(lock, [&] { return !idle.empty() || num_instances < max_instances; });
            if (!idle.empty())
            {
                auto solver_instance = std::move(idle.back());
                idle.pop_back();
                return solver_instance;
            }
            ++num_instances;
        }

        try
        {
            return std::make_unique<SolverInstance>();
        }
        catch (...)
        {
            discard();
            throw;
        }
    }

    void release(std::unique_ptr<SolverInstance> solver_instance)
    {
        /// The tables of a context grow a little with every filter, so an instance is replaced after a while.
        if (solver_instance->uses >= max_uses_of_instance)
        {
            solver_instance.reset();
            discard();
            return;
        }

        {
            std::lock_guard lock(mutex);
            idle.push_back(std::move(solver_instance));
        }
        has_free_instance.notify_one();
    }

    /// An instance that was acquired is not returned: its state is unknown after an exception.
    void discard()
    {
        {
            std::lock_guard lock(mutex);
            --num_instances;
        }
        has_free_instance.notify_one();
    }

private:
    static constexpr size_t max_instances = 4;
    static constexpr size_t max_uses_of_instance = 4096;

    std::mutex mutex;
    std::condition_variable has_free_instance;
    VectorWithMemoryTracking<std::unique_ptr<SolverInstance>> idle;
    size_t num_instances = 0;
};

/// Returns the instance to the pool, or drops it if the filter was left with an exception.
class SolverGuard
{
public:
    SolverGuard()
        : solver_instance(SolverPool::instance().acquire())
    {
    }

    ~SolverGuard()
    {
        if (!solver_instance)
            return;
        solver_instance.reset();
        SolverPool::instance().discard();
    }

    SolverInstance & get() { return *solver_instance; }

    void release() { SolverPool::instance().release(std::move(solver_instance)); }

private:
    std::unique_ptr<SolverInstance> solver_instance;
};

/// The range of the values of a type whose values are integers for the solver.
struct IntegerType
{
    Int256 min;
    Int256 max;
    bool is_nullable = false;
};

/// A native integer of up to 64 bits or a `Bool`, also inside `Nullable` and `LowCardinality`.
/// The value of a `Bool` is its byte: this is what a comparison and an arithmetic function see.
/// A type with another custom name is not taken for its underlying type: it can compare in its own way.
std::optional<IntegerType> tryGetIntegerType(const DataTypePtr & type)
{
    auto nested_type = removeLowCardinality(type);
    const bool is_nullable = nested_type->isNullable();
    nested_type = removeNullable(nested_type);

    if (nested_type->hasCustomName() && !isBool(nested_type))
        return {};

    const auto range = [&](Int256 min, Int256 max) { return IntegerType{.min = min, .max = max, .is_nullable = is_nullable}; };
    switch (nested_type->getTypeId())
    {
        case TypeIndex::UInt8:
            return range(0, std::numeric_limits<UInt8>::max());
        case TypeIndex::UInt16:
            return range(0, std::numeric_limits<UInt16>::max());
        case TypeIndex::UInt32:
            return range(0, std::numeric_limits<UInt32>::max());
        case TypeIndex::UInt64:
            return range(0, std::numeric_limits<UInt64>::max());
        case TypeIndex::Int8:
            return range(std::numeric_limits<Int8>::min(), std::numeric_limits<Int8>::max());
        case TypeIndex::Int16:
            return range(std::numeric_limits<Int16>::min(), std::numeric_limits<Int16>::max());
        case TypeIndex::Int32:
            return range(std::numeric_limits<Int32>::min(), std::numeric_limits<Int32>::max());
        case TypeIndex::Int64:
            return range(std::numeric_limits<Int64>::min(), std::numeric_limits<Int64>::max());
        default:
            return {};
    }
}

/// A float that is not a NaN or an infinity is a fraction with a power of two below. It is written for the solver
/// as two decimal numbers, which fit 256 bits for the floats whose exponent is not too far from zero.
std::optional<String> tryGetExactFraction(Float64 value)
{
    if (!std::isfinite(value))
        return {};

    int exponent = 0;
    const Float64 fraction = std::frexp(value, &exponent);
    /// `fraction * 2^53` is an integer: a `Float64` has 53 bits of mantissa.
    const auto mantissa = static_cast<Int64>(std::ldexp(fraction, 53));
    exponent -= 53;

    static constexpr int max_shift = 180;
    if (exponent > max_shift || exponent < -max_shift)
        return {};

    if (exponent >= 0)
        return toString(Int256(mantissa) * (Int256(1) << exponent));
    return toString(mantissa) + "/" + toString(Int256(1) << -exponent);
}

/// A number, or NULL.
struct Numeric
{
    /// Of the sort `Int`, or `Real` for a float constant.
    z3::expr value;
    z3::expr is_null;
    /// The bounds of `value` if it is an integer: they tell whether a result of arithmetic fits its type.
    Int256 min = 0;
    Int256 max = 0;
    bool is_real = false;
    bool is_constant = false;
};

/// A condition in three-valued logic: it is NULL if it is neither true nor false. It is never both.
struct Logical
{
    z3::expr is_true;
    z3::expr is_false;
};

class Translator
{
public:
    using Node = ActionsDAG::Node;

    Translator(z3::context & context_, z3::solver & solver_)
        : context(context_)
        , solver(solver_)
    {
    }

    /// The condition "the node is true".
    z3::expr getCondition(const Node & node) { return getLogical(node).is_true; }

private:
    z3::context & context;
    z3::solver & solver;

    UnorderedMapWithMemoryTracking<const Node *, std::optional<Numeric>> numerics;
    UnorderedMapWithMemoryTracking<const Node *, Logical> logicals;
    int num_variables = 0;

    z3::expr newVariable(const z3::sort & sort) { return context.constant(context.int_symbol(num_variables++), sort); }

    z3::expr getInteger(const Int256 & value)
    {
        if (value >= std::numeric_limits<Int64>::min() && value <= std::numeric_limits<Int64>::max())
            return context.int_val(static_cast<int64_t>(static_cast<Int64>(value)));
        if (value >= 0 && value <= std::numeric_limits<UInt64>::max())
            return context.int_val(static_cast<uint64_t>(static_cast<UInt64>(value)));
        return context.int_val(toString(value).c_str());
    }

    /// An integer that nothing is known about but the range of its type.
    Numeric newIntegerVariable(const IntegerType & type)
    {
        auto value = newVariable(context.int_sort());
        solver.add(value >= getInteger(type.min) && value <= getInteger(type.max));
        return Numeric{
            .value = value,
            .is_null = type.is_nullable ? newVariable(context.bool_sort()) : context.bool_val(false),
            .min = type.min,
            .max = type.max};
    }

    /// A condition that nothing is known about. `is_never_null`: it is true or false for every row.
    Logical newLogicalVariable(bool is_never_null)
    {
        auto is_true = newVariable(context.bool_sort());
        if (is_never_null)
            return Logical{.is_true = is_true, .is_false = !is_true};

        auto is_false = newVariable(context.bool_sort());
        solver.add(!(is_true && is_false));
        return Logical{.is_true = is_true, .is_false = is_false};
    }

    /// Returns nothing if the node is not a number that the solver is told about.
    const std::optional<Numeric> & getNumeric(const Node & node_or_alias)
    {
        const auto & node = *node_or_alias.getWithoutAlias();
        if (auto it = numerics.find(&node); it != numerics.end())
            return it->second;

        checkStackSize();
        auto numeric = translateNumeric(node);
        return numerics.emplace(&node, std::move(numeric)).first->second;
    }

    const Logical & getLogical(const Node & node_or_alias)
    {
        const auto & node = *node_or_alias.getWithoutAlias();
        if (auto it = logicals.find(&node); it != logicals.end())
            return it->second;

        checkStackSize();
        auto logical = translateLogical(node);
        return logicals.emplace(&node, std::move(logical)).first->second;
    }

    std::optional<Numeric> translateNumeric(const Node & node)
    {
        if (node.type == ActionsDAG::ActionType::COLUMN)
            return translateConstant(node);

        if (node.type == ActionsDAG::ActionType::FUNCTION)
        {
            const auto & name = node.function_base->getName();
            if (isCondition(name))
            {
                /// The result of a condition as a number: 1, 0 or NULL.
                const auto & logical = getLogical(node);
                return Numeric{
                    .value = z3::ite(logical.is_true, context.int_val(1), context.int_val(0)),
                    .is_null = !(logical.is_true || logical.is_false),
                    .min = 0,
                    .max = 1};
            }

            if (auto arithmetic = tryTranslateArithmetic(node, name))
                return arithmetic;
        }

        /// A column, or a function that the solver is not told about.
        if (const auto type = tryGetIntegerType(node.result_type))
            return newIntegerVariable(*type);
        return {};
    }

    std::optional<Numeric> translateConstant(const Node & node)
    {
        if (!node.column || !isColumnConst(*node.column))
            return {};

        const auto value = (*node.column)[0];
        if (value.isNull())
            return Numeric{.value = context.int_val(0), .is_null = context.bool_val(true), .is_constant = true};

        if (tryGetIntegerType(node.result_type))
        {
            std::optional<Int256> integer;
            if (value.getType() == Field::Types::UInt64)
                integer = value.safeGet<UInt64>();
            else if (value.getType() == Field::Types::Int64)
                integer = value.safeGet<Int64>();
            else if (value.getType() == Field::Types::Bool)
                integer = value.safeGet<bool>();

            if (!integer)
                return {};
            return Numeric{
                .value = getInteger(*integer), .is_null = context.bool_val(false), .min = *integer, .max = *integer, .is_constant = true};
        }

        const auto nested_type = removeNullable(removeLowCardinality(node.result_type));
        if (WhichDataType(nested_type).isNativeFloat() && !nested_type->hasCustomName() && value.getType() == Field::Types::Float64)
        {
            if (const auto fraction = tryGetExactFraction(value.safeGet<Float64>()))
                return Numeric{
                    .value = context.real_val(fraction->c_str()), .is_null = context.bool_val(false), .is_real = true, .is_constant = true};
        }
        return {};
    }

    static bool isComparison(const String & name)
    {
        return name == "equals" || name == "notEquals" || name == "less" || name == "greater" || name == "lessOrEquals"
            || name == "greaterOrEquals";
    }

    /// The functions that `translateLogical` knows. Each of them returns 1, 0 or NULL.
    static bool isCondition(const String & name)
    {
        return isComparison(name) || name == "and" || name == "or" || name == "not" || name == "isNull" || name == "isNotNull";
    }

    /// `plus`, `minus`, `negate` and `multiply` with a constant, of integers and with a result that is an integer.
    /// The functions calculate in the type of the result, so the exact result wraps around like this type does.
    std::optional<Numeric> tryTranslateArithmetic(const Node & node, const String & name)
    {
        const bool is_binary = name == "plus" || name == "minus" || name == "multiply";
        if (!(is_binary && node.children.size() == 2) && !(name == "negate" && node.children.size() == 1))
            return {};

        const auto type = tryGetIntegerType(node.result_type);
        if (!type)
            return {};

        VectorWithMemoryTracking<const Numeric *> arguments;
        for (const auto * child : node.children)
        {
            const auto & argument = getNumeric(*child);
            if (!argument || argument->is_real)
                return {};
            arguments.push_back(&*argument);
        }

        const auto & lhs = *arguments.front();
        const auto & rhs = *arguments.back();
        std::optional<z3::expr> exact;
        Int256 min = 0;
        Int256 max = 0;
        if (name == "plus")
        {
            exact = lhs.value + rhs.value;
            min = lhs.min + rhs.min;
            max = lhs.max + rhs.max;
        }
        else if (name == "minus")
        {
            exact = lhs.value - rhs.value;
            min = lhs.min - rhs.max;
            max = lhs.max - rhs.min;
        }
        else if (name == "negate")
        {
            exact = -lhs.value;
            min = -lhs.max;
            max = -lhs.min;
        }
        else
        {
            /// A product of two variables is not linear, and the solver can take long over it.
            if (!lhs.is_constant && !rhs.is_constant)
                return {};
            exact = lhs.value * rhs.value;
            const auto products = {lhs.min * rhs.min, lhs.min * rhs.max, lhs.max * rhs.min, lhs.max * rhs.max};
            min = std::min(products);
            max = std::max(products);
        }

        z3::expr is_null = context.bool_val(false);
        for (const auto * argument : arguments)
            is_null = is_null || argument->is_null;

        if (min >= type->min && max <= type->max)
            return Numeric{.value = *exact, .is_null = is_null, .min = min, .max = max};

        /// The result does not fit the type for some values: it is the exact result modulo the size of the type.
        const auto type_size = getInteger(type->max - type->min + 1);
        return Numeric{
            .value = z3::mod(*exact - getInteger(type->min), type_size) + getInteger(type->min),
            .is_null = is_null,
            .min = type->min,
            .max = type->max};
    }

    Logical fromNumeric(const Numeric & numeric)
    {
        const auto is_zero = numeric.value == (numeric.is_real ? context.real_val(0) : context.int_val(0));
        return Logical{.is_true = !numeric.is_null && !is_zero, .is_false = !numeric.is_null && is_zero};
    }

    /// A condition that nothing is known about, for a node that is not a number for the solver.
    Logical newLogicalVariableFor(const Node & node)
    {
        /// A value of a native number is zero or not; another type can hold a NULL, or is not a condition at all.
        const auto type = removeLowCardinality(node.result_type);
        return newLogicalVariable(isNativeNumber(type) && (!type->hasCustomName() || isBool(type)));
    }

    Logical translateLogical(const Node & node)
    {
        if (node.type == ActionsDAG::ActionType::FUNCTION)
        {
            const auto & name = node.function_base->getName();
            if (name == "and" || name == "or")
            {
                z3::expr_vector are_true(context);
                z3::expr_vector are_false(context);
                for (const auto * child : node.children)
                {
                    const auto & argument = getLogical(*child);
                    are_true.push_back(argument.is_true);
                    are_false.push_back(argument.is_false);
                }
                if (name == "and")
                    return Logical{.is_true = z3::mk_and(are_true), .is_false = z3::mk_or(are_false)};
                return Logical{.is_true = z3::mk_or(are_true), .is_false = z3::mk_and(are_false)};
            }

            if (name == "not" && node.children.size() == 1)
            {
                const auto & argument = getLogical(*node.children.front());
                return Logical{.is_true = argument.is_false, .is_false = argument.is_true};
            }

            if ((name == "isNull" || name == "isNotNull") && node.children.size() == 1)
            {
                if (const auto & argument = getNumeric(*node.children.front()))
                {
                    if (name == "isNull")
                        return Logical{.is_true = argument->is_null, .is_false = !argument->is_null};
                    return Logical{.is_true = !argument->is_null, .is_false = argument->is_null};
                }
            }

            if (isComparison(name) && node.children.size() == 2)
            {
                const auto & lhs = getNumeric(*node.children.front());
                const auto & rhs = getNumeric(*node.children.back());
                if (lhs && rhs)
                    return translateComparison(name, *lhs, *rhs);
            }

            /// A condition over something that the solver is not told about, such as a comparison of strings.
            /// The number of such a node is made of this very condition, so it is not asked for here.
            if (isCondition(name))
                return newLogicalVariableFor(node);
        }

        /// Another function, a column or a constant: a number is true if it is not zero.
        if (const auto & numeric = getNumeric(node))
            return fromNumeric(*numeric);

        return newLogicalVariableFor(node);
    }

    Logical translateComparison(const String & name, const Numeric & lhs, const Numeric & rhs)
    {
        /// An integer is compared with a float constant as the numbers they are.
        const bool is_real = lhs.is_real || rhs.is_real;
        const auto left = is_real && !lhs.is_real ? z3::to_real(lhs.value) : lhs.value;
        const auto right = is_real && !rhs.is_real ? z3::to_real(rhs.value) : rhs.value;

        std::optional<z3::expr> holds;
        if (name == "equals")
            holds = left == right;
        else if (name == "notEquals")
            holds = left != right;
        else if (name == "less")
            holds = left < right;
        else if (name == "greater")
            holds = left > right;
        else if (name == "lessOrEquals")
            holds = left <= right;
        else
            holds = left >= right;

        const auto is_not_null = !lhs.is_null && !rhs.is_null;
        return Logical{.is_true = is_not_null && *holds, .is_false = is_not_null && !*holds};
    }
};

/** Whether the solver is to be asked about the filter:
  * - there are not too many nodes, and every node is of a kind that the analysis can be right about;
  * - some value that is an integer for the solver, and is not a constant, is used in two places.
  *
  * A filter of conditions that have no value in common, such as `URL LIKE '%a%' AND CounterID = 62`, is never true only
  * if one of its conditions alone is never true, and such a condition is rare and is not what the solver is for.
  * Most filters are like that, and a walk over the DAG is far cheaper than the solver, so they cost nothing.
  */
bool isWorthAsking(const ActionsDAG::Node & output, UInt64 max_nodes)
{
    /// The number of the uses of a node by the nodes of the filter.
    UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, size_t> uses;
    VectorWithMemoryTracking<const ActionsDAG::Node *> nodes_to_process{output.getWithoutAlias()};
    bool has_shared_value = false;
    while (!nodes_to_process.empty())
    {
        const auto * node = nodes_to_process.back();
        nodes_to_process.pop_back();

        const auto num_uses = ++uses[node];
        if (num_uses == 2 && node->type != ActionsDAG::ActionType::COLUMN && tryGetIntegerType(node->result_type))
            has_shared_value = true;
        if (num_uses > 1)
            continue;

        if (uses.size() > max_nodes)
            return false;

        switch (node->type)
        {
            case ActionsDAG::ActionType::INPUT:
            case ActionsDAG::ActionType::COLUMN:
            case ActionsDAG::ActionType::ALIAS: /// Not met: the nodes are taken without their aliases.
                break;
            case ActionsDAG::ActionType::FUNCTION:
                /// Such a function has another value wherever a part of the filter is evaluated: before and after
                /// another step of the query, for another block of rows.
                if (!node->function_base || !node->function_base->isDeterministicInScopeOfQuery() || node->function_base->isStateful())
                    return false;
                break;
            case ActionsDAG::ActionType::ARRAY_JOIN:
            case ActionsDAG::ActionType::PLACEHOLDER:
                return false;
        }

        for (const auto * child : node->children)
            nodes_to_process.push_back(child->getWithoutAlias());
    }
    return has_shared_value;
}

}

bool isFilterNeverTrue(const ActionsDAG & filter_dag, const FilterSatisfiabilityLimits & limits)
{
    const auto & outputs = filter_dag.getOutputs();
    if (outputs.size() != 1 || limits.max_steps == 0 || !isWorthAsking(*outputs.front(), limits.max_nodes))
        return false;

    ProfileEvents::increment(ProfileEvents::SMTSolverChecks);
    Stopwatch watch;

    /// The code of Z3 is prepared for its own exceptions only. An exception of the memory tracker, thrown from
    /// an allocation inside the solver, would leave the solver in a state that it cannot even be destroyed in.
    /// The memory of one check is bounded by the limits.
    LockMemoryExceptionInThread lock_memory_exception(VariableContext::Global);

    z3::check_result answer = z3::unknown;
    try
    {
        SolverGuard guard;
        auto & solver_instance = guard.get();
        auto & solver = solver_instance.solver;
        ++solver_instance.uses;

        const auto max_steps = static_cast<unsigned>(std::min<UInt64>(limits.max_steps, std::numeric_limits<unsigned>::max()));
        if (solver_instance.max_steps != max_steps)
        {
            solver.set("rlimit", max_steps);
            solver_instance.max_steps = max_steps;
        }

        solver.push();
        {
            /// The expressions that the translator holds belong to the context. They are gone before the instance
            /// is returned to the pool: another thread uses it from then on, and it can be destroyed there.
            Translator translator(solver_instance.context, solver);
            solver.add(translator.getCondition(*outputs.front()));
        }
        /// `unknown` is the answer of a solver that has reached the limit of steps: the filter is read as usual then.
        answer = solver.check();
        solver.pop();

        guard.release();
    }
    catch (const z3::exception & e)
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The SMT solver has failed on a filter: {}", e.msg());
    }

    ProfileEvents::increment(ProfileEvents::SMTSolverMicroseconds, watch.elapsedMicroseconds());
    if (answer == z3::unsat)
        ProfileEvents::increment(ProfileEvents::SMTSolverUnsatisfiableFilters);
    else if (answer == z3::unknown)
        ProfileEvents::increment(ProfileEvents::SMTSolverLimitReached);
    return answer == z3::unsat;
}

}

#else

namespace DB
{

bool isFilterNeverTrue(const ActionsDAG &, const FilterSatisfiabilityLimits &)
{
    return false;
}

}

#endif
