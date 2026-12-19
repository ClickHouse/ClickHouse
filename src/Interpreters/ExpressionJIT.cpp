#include "config.h"
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

#if USE_EXPRESSION_JIT

#include <stack>

#include <Common/CacheBase.h>
#include <Common/logger_useful.h>
#include <base/sort.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnNullable.h>
#include <Common/typeid_cast.h>
#include <DataTypes/DataTypesNumber.h>

#include <Common/ProfileEvents.h>
#include <Common/Stopwatch.h>
#include <Interpreters/JIT/callJITFunction.h>
#include <Interpreters/JIT/ColumnData.h>
#include <Interpreters/JIT/CompileDAG.h>
#include <Interpreters/JIT/CompiledExpressionCache.h>

#if USE_EMBEDDED_COMPILER
#include <DataTypes/Native.h>
#include <Interpreters/JIT/CHJIT.h>
#include <Interpreters/JIT/compileFunction.h>
#endif

#if USE_ASMJIT
#include <Interpreters/JIT/AsmJITCompileDAG.h>
#endif
#include <Interpreters/ActionsDAG.h>

namespace ProfileEvents
{
    extern const Event CompileFunction;
    extern const Event CompileExpressionsMicroseconds;
    extern const Event CompileExpressionsBytes;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

static bool useAsmJIT()
{
#if USE_ASMJIT
    return AsmJIT::isEnabled();
#else
    return false;
#endif
}

namespace
{
#if USE_EMBEDDED_COMPILER
    std::mutex expression_jit_mutex;
    /// See `aggregator_jit_instance` in `Aggregator.cpp` for the rationale of `shared_ptr` ownership.
    std::shared_ptr<CHJIT> expression_jit_instance;
#endif

    /// How many times each expression was seen, so it is compiled only after `min_count_to_compile_expression` uses.
    /// SLRU: expressions seen once (e.g. with distinct literals) are evicted before the ones seen more often.
    using ExpressionCompileCounter = CacheBase<UInt128, std::atomic<UInt64>, UInt128Hash>;
    constexpr size_t MAX_EXPRESSION_COMPILE_COUNTER_ENTRIES = 10000;

    ExpressionCompileCounter & getExpressionCompileCounter()
    {
        static ExpressionCompileCounter counter(
            CurrentMetrics::end(), CurrentMetrics::end(), MAX_EXPRESSION_COMPILE_COUNTER_ENTRIES, MAX_EXPRESSION_COMPILE_COUNTER_ENTRIES);
        return counter;
    }
}

#if USE_EMBEDDED_COMPILER
static std::shared_ptr<CHJIT> getJITInstancePtr()
{
    std::lock_guard lock(expression_jit_mutex);
    if (!expression_jit_instance)
        expression_jit_instance = std::make_shared<CHJIT>();
    return expression_jit_instance;
}

void resetExpressionJITInstance()
{
    {
        std::lock_guard lock(expression_jit_mutex);
        expression_jit_instance.reset();
    }
    getExpressionCompileCounter().clear();
}
#endif

static LoggerPtr getLogger()
{
    return ::getLogger("ExpressionJIT");
}

class CompiledFunctionHolder : public CompiledExpressionCacheEntry
{
public:

#if USE_EMBEDDED_COMPILER
    explicit CompiledFunctionHolder(CompiledFunction compiled_function_, std::shared_ptr<CHJIT> jit_owner_)
        : CompiledExpressionCacheEntry(compiled_function_.compiled_module.size)
        , function(compiled_function_.compiled_function)
        , compiled_function(compiled_function_)
        , jit_owner(std::move(jit_owner_))
    {}
#endif

#if USE_ASMJIT
    explicit CompiledFunctionHolder(AsmJIT::CompiledExpression asmjit_expression_)
        : CompiledExpressionCacheEntry(asmjit_expression_.code_size)
        , function(asmjit_expression_.function)
        , asmjit_expression(asmjit_expression_)
    {}
#endif

    ~CompiledFunctionHolder() override
    {
        try
        {
#if USE_EMBEDDED_COMPILER
            /// Use the JIT instance that compiled this module (see `CompiledAggregateFunctionsHolder`).
            if (jit_owner)
                jit_owner->deleteCompiledModule(compiled_function.compiled_module);
#endif
#if USE_ASMJIT
            AsmJIT::release(asmjit_expression);
#endif
        }
        catch (...)
        {
            tryLogCurrentException(__PRETTY_FUNCTION__);
        }
    }

    JITCompiledFunction function = nullptr;

private:
#if USE_EMBEDDED_COMPILER
    CompiledFunction compiled_function;
    std::shared_ptr<CHJIT> jit_owner;
#endif
#if USE_ASMJIT
    AsmJIT::CompiledExpression asmjit_expression;
#endif
};

class LLVMExecutableFunction : public IExecutableFunction
{
public:

    explicit LLVMExecutableFunction(const std::string & name_, std::shared_ptr<CompiledFunctionHolder> compiled_function_holder_)
        : name(name_)
        , compiled_function_holder(compiled_function_holder_)
    {
    }

    [[nodiscard]] String getName() const override { return name; }

    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return false; }

    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
#if USE_EMBEDDED_COMPILER
        if (!canBeNativeType(*result_type))
            throw Exception(ErrorCodes::LOGICAL_ERROR, "LLVMExecutableFunction unexpected result type in: {}", result_type->getName());
#endif

        auto result_column = result_type->createUninitializedColumnWithSize(input_rows_count);

        if (input_rows_count)
        {
            std::vector<ColumnData> columns(arguments.size() + 1);
            Columns columns_backup;

            for (size_t i = 0; i < arguments.size(); ++i)
            {
                auto column = arguments[i].column->convertToFullColumnIfConst();
                columns_backup.emplace_back(column);
                columns[i] = getColumnData(column.get());
            }

            columns[arguments.size()] = getMutableColumnData(result_column.get());

            auto jit_compiled_function = compiled_function_holder->function;
            callJITFunction(jit_compiled_function, input_rows_count, columns.data());

            #if defined(MEMORY_SANITIZER)
            /// Memory sanitizer doesn't know about stores from JIT-ed code.
            /// But maybe we can generate this code with MSan instrumentation?

            if (const auto * nullable_column = typeid_cast<const ColumnNullable *>(result_column.get()))
            {
                const auto & nested_column = nullable_column->getNestedColumn();
                const auto & null_map_column = nullable_column->getNullMapColumn();

                auto nested_column_raw_data = nested_column.getRawData();
                __msan_unpoison(nested_column_raw_data.data(), nested_column_raw_data.size());

                auto null_map_column_raw_data = null_map_column.getRawData();
                __msan_unpoison(null_map_column_raw_data.data(), null_map_column_raw_data.size());
            }
            else
            {
                __msan_unpoison(result_column->getRawData().data(), result_column->getRawData().size());
            }

            #endif

            /// The null map was created for the compiled code to write to. Drop it if the result has no NULLs.
            if (auto * nullable_result = typeid_cast<ColumnNullable *>(result_column.get()))
                nullable_result->dropNullMapIfNoNulls();
        }

        return result_column;
    }

private:
    std::string name;
    std::shared_ptr<CompiledFunctionHolder> compiled_function_holder;
};

class LLVMFunction : public IFunctionBase
{
public:

    explicit LLVMFunction(const CompileDAG & dag_)
        : name(dag_.dump())
        , dag(dag_)
    {
        for (size_t i = 0; i < dag.getNodesCount(); ++i)
        {
            const auto & node = dag[i];

            if (node.type == CompileDAG::CompileType::FUNCTION)
                nested_functions.emplace_back(node.function);
            else if (node.type == CompileDAG::CompileType::INPUT)
                argument_types.emplace_back(node.result_type);
        }
    }

    void setCompiledFunction(std::shared_ptr<CompiledFunctionHolder> compiled_function_holder_)
    {
        compiled_function_holder = compiled_function_holder_;
    }

#if USE_EMBEDDED_COMPILER
    bool isCompilable() const override { return true; }

    llvm::Value * compile(llvm::IRBuilderBase & builder, const ValuesWithType & arguments) const override
    {
        return dag.compile(builder, arguments).value;
    }
#endif

    bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & arguments) const override
    {
        for (const auto & f : nested_functions)
            if (!f->isSuitableForShortCircuitArgumentsExecution(arguments))
                return false;

        return true;
    }

    String getName() const override { return name; }

    const DataTypes & getArgumentTypes() const override { return argument_types; }

    const DataTypePtr & getResultType() const override { return dag.back().result_type; }

    const std::vector<FunctionBasePtr> & getNestedFunctions() const { return nested_functions; }

    const CompileDAG & getCompileDAG() const { return dag; }

    ExecutableFunctionPtr prepare(const ColumnsWithTypeAndName &) const override
    {
        if (!compiled_function_holder)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Compiled function was not initialized {}", name);

        return std::make_unique<LLVMExecutableFunction>(name, compiled_function_holder);
    }

    bool isDeterministic() const override
    {
        for (const auto & f : nested_functions)
            if (!f->isDeterministic())
                return false;

        return true;
    }

    bool isDeterministicInScopeOfQuery() const override
    {
        for (const auto & f : nested_functions)
            if (!f->isDeterministicInScopeOfQuery())
                return false;

        return true;
    }

    bool isSuitableForConstantFolding() const override
    {
        for (const auto & f : nested_functions)
            if (!f->isSuitableForConstantFolding())
                return false;

        return true;
    }

    bool isInjective(const ColumnsWithTypeAndName & sample_block) const override
    {
        for (const auto & f : nested_functions)
            if (!f->isInjective(sample_block))
                return false;

        return true;
    }

    bool hasInformationAboutMonotonicity() const override
    {
        for (const auto & f : nested_functions)
            if (!f->hasInformationAboutMonotonicity())
                return false;

        return true;
    }

    Monotonicity getMonotonicityForRange(const IDataType & type, const Field & left, const Field & right) const override
    {
        const IDataType * type_ptr = &type;
        Field left_mut = left;
        Field right_mut = right;

        Monotonicity result = { .is_monotonic = true, .is_positive = true, .is_always_monotonic = true };

        /// monotonicity is only defined for unary functions, so the chain must describe a sequence of nested calls
        for (size_t i = 0; i < nested_functions.size(); ++i)
        {
            Monotonicity m = nested_functions[i]->getMonotonicityForRange(*type_ptr, left_mut, right_mut);
            if (!m.is_monotonic)
                return m;
            result.is_positive ^= !m.is_positive;
            result.is_always_monotonic &= m.is_always_monotonic;
            if (i + 1 < nested_functions.size())
            {
                if (left_mut != Field())
                    applyFunction(*nested_functions[i], left_mut);
                if (right_mut != Field())
                    applyFunction(*nested_functions[i], right_mut);
                if (!m.is_positive)
                    std::swap(left_mut, right_mut);
                type_ptr = nested_functions[i]->getResultType().get();
            }
        }
        return result;
    }

    static void applyFunction(const IFunctionBase & function, Field & value)
    {
        const auto & type = function.getArgumentTypes().at(0);
        ColumnsWithTypeAndName args{{type->createColumnConst(1, value), type, "x" }};
        auto col = function.execute(args, function.getResultType(), 1, /* dry_run = */ false);
        col->get(0, value);
    }

private:
    std::string name;
    CompileDAG dag;
    DataTypes argument_types;
    std::vector<FunctionBasePtr> nested_functions;
    std::shared_ptr<CompiledFunctionHolder> compiled_function_holder;
};

static FunctionBasePtr compile(
    const CompileDAG & dag,
    size_t min_count_to_compile_expression)
{
    auto hash_key = dag.hash();
    auto count = getExpressionCompileCounter().getOrSet(hash_key, [] { return std::make_shared<std::atomic<UInt64>>(0); }).first;
    if ((*count)++ < min_count_to_compile_expression)
        return nullptr;

    auto llvm_function = std::make_shared<LLVMFunction>(dag);

#if USE_ASMJIT
    if (useAsmJIT())
    {
        auto compile_with_asmjit = [&]
        {
            LOG_TRACE(getLogger(), "Compile expression {} with asmjit", llvm_function->getName());
            Stopwatch watch;
            auto expression = AsmJIT::compile(dag);
            ProfileEvents::increment(ProfileEvents::CompileExpressionsMicroseconds, watch.elapsedMicroseconds());
            ProfileEvents::increment(ProfileEvents::CompileExpressionsBytes, expression.code_size);
            ProfileEvents::increment(ProfileEvents::CompileFunction);
            return std::make_shared<CompiledFunctionHolder>(expression);
        };

        std::shared_ptr<CompiledFunctionHolder> holder;
        if (auto * compilation_cache = CompiledExpressionCacheFactory::instance().tryGetCache())
            holder = std::static_pointer_cast<CompiledFunctionHolder>(compilation_cache->getOrSet(hash_key, compile_with_asmjit).first);
        else
            holder = compile_with_asmjit();

        llvm_function->setCompiledFunction(std::move(holder));
        return llvm_function;
    }
#endif

#if USE_EMBEDDED_COMPILER
    if (auto * compilation_cache = CompiledExpressionCacheFactory::instance().tryGetCache())
    {
        auto [compiled_function_cache_entry, _] = compilation_cache->getOrSet(hash_key, [&] ()
        {
            LOG_TRACE(getLogger(), "Compile expression {}", llvm_function->getName());
            auto jit_owner = getJITInstancePtr();
            auto compiled_function = compileFunction(*jit_owner, *llvm_function);
            return std::make_shared<CompiledFunctionHolder>(compiled_function, std::move(jit_owner));
        });

        std::shared_ptr<CompiledFunctionHolder> compiled_function_holder = std::static_pointer_cast<CompiledFunctionHolder>(compiled_function_cache_entry);
        llvm_function->setCompiledFunction(std::move(compiled_function_holder));
    }
    else
    {
        auto jit_owner = getJITInstancePtr();
        auto compiled_function = compileFunction(*jit_owner, *llvm_function);
        auto compiled_function_holder = std::make_shared<CompiledFunctionHolder>(compiled_function, std::move(jit_owner));

        llvm_function->setCompiledFunction(std::move(compiled_function_holder));
    }

    return llvm_function;
#else
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Expression {} cannot be compiled without a JIT backend", llvm_function->getName());
#endif
}

static bool isCompilableConstant(const ActionsDAG::Node & node)
{
    if (!node.column)
        return false;
#if USE_ASMJIT
    if (useAsmJIT())
        return AsmJIT::isSupportedType(*node.result_type);
#endif
#if USE_EMBEDDED_COMPILER
    return canBeNativeType(*node.result_type);
#else
    return false;
#endif
}

/// The arguments of `function` that are constants which the compiled code does not use, such as the type of `CAST`.
static ColumnNumbers getArgumentsThatDontParticipateInCompilation(const IFunctionBase & function)
{
#if USE_ASMJIT
    if (useAsmJIT())
        return AsmJIT::getArgumentsThatDontParticipateInCompilation(function);
#endif
#if USE_EMBEDDED_COMPILER
    return function.getArgumentsThatDontParticipateInCompilation(function.getArgumentTypes());
#else
    return {};
#endif
}

static const ActionsDAG::Node * removeAliasIfNecessary(const ActionsDAG::Node * node)
{
    const ActionsDAG::Node * node_no_alias = node;

    while (node_no_alias->type == ActionsDAG::ActionType::ALIAS)
        node_no_alias = node_no_alias->children[0];

    return node_no_alias;
}

static bool isCompilableFunction(const ActionsDAG::Node & node, const UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> & lazy_executed_nodes)
{
    if (node.type != ActionsDAG::ActionType::FUNCTION)
        return false;

    const auto & function = *node.function_base;

    IFunction::ShortCircuitSettings settings;
    if (function.isShortCircuit(settings, node.children.size()))
    {
        for (const auto & child : node.children)
        {
            const ActionsDAG::Node * child_no_alias = removeAliasIfNecessary(child);

            if (lazy_executed_nodes.contains(child_no_alias))
                return false;
        }
    }

    const auto & argument_types = function.getArgumentTypes();
    auto skip_arguments = getArgumentsThatDontParticipateInCompilation(function);

#if USE_ASMJIT
    if (useAsmJIT())
    {
        if (!AsmJIT::isSupportedType(*node.result_type) || !AsmJIT::isSupportedFunction(function, argument_types))
            return false;
        /// The same for a conversion of the result to `Bool`, see `AsmJIT::isSupportedFunction`.
        if (AsmJIT::isConversionToBool(function.getResultType(), node.result_type))
            return false;
        /// Declared argument types can disagree with the children, see below.
        for (size_t i = 0; i < node.children.size(); ++i)
        {
            if (std::find(skip_arguments.begin(), skip_arguments.end(), i) != skip_arguments.end())
                continue;
            if (!AsmJIT::isSupportedType(*removeAliasIfNecessary(node.children[i])->result_type))
                return false;
        }
        return true;
    }
#endif

#if USE_EMBEDDED_COMPILER
    if (!canBeNativeType(*function.getResultType()))
    {
        return false;
    }

    for (size_t i = 0; i < argument_types.size(); ++i)
    {
        if (std::find(skip_arguments.begin(), skip_arguments.end(), i) != skip_arguments.end())
            continue;

        const auto & type = argument_types[i];
        if (!canBeNativeType(*type))
        {
            return false;
        }

        /// Declared argument types can disagree with the children: a DAG rewrite may repoint a child
        /// without updating `function_base`, and an alias carries its own copy of the type, which a
        /// rewrite can leave behind. Compilation lowers the type the argument actually holds.
        if (i < node.children.size() && !canBeNativeType(*removeAliasIfNecessary(node.children[i])->result_type))
        {
            return false;
        }
    }

    return function.isCompilable();
#else
    return false;
#endif
}

CompileDAG getCompilableDAG(
    const ActionsDAG::Node * root,
    ActionsDAG::NodeRawConstPtrs & children,
    const UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> & lazy_executed_nodes)
{
    /// Extract CompileDAG from root actions dag node.

    CompileDAG dag;

    std::unordered_map<const ActionsDAG::Node *, size_t> visited_node_to_compile_dag_position;

    struct Frame
    {
        const ActionsDAG::Node * node;
        size_t next_child_to_visit = 0;
        size_t skip_compile = false;
    };

    std::stack<Frame> stack;
    stack.emplace(Frame{.node = root});

    while (!stack.empty())
    {
        auto & frame = stack.top();
        const auto * node = frame.node;

        bool is_compilable_constant = isCompilableConstant(*node);
        bool is_compilable_function = isCompilableFunction(*node, lazy_executed_nodes);

        if (!is_compilable_function || is_compilable_constant || frame.skip_compile)
        {
            CompileDAG::Node compile_node;
            compile_node.function = node->function_base;
            compile_node.result_type = node->result_type;

            if (is_compilable_constant)
            {
                compile_node.type = CompileDAG::CompileType::CONSTANT;
                compile_node.column = node->column;
            }
            else if (frame.skip_compile)
            {
                compile_node.type = CompileDAG::CompileType::CONSTANT;
                compile_node.column = node->column;
                compile_node.skip_compile = true;
            }
            else
            {
                compile_node.type = CompileDAG::CompileType::INPUT;
                children.emplace_back(node);
            }

            visited_node_to_compile_dag_position[node] = dag.getNodesCount();
            dag.addNode(std::move(compile_node));
            stack.pop();
            continue;
        }

        const auto & function = *node->function_base;
        auto skip_arguments = getArgumentsThatDontParticipateInCompilation(function);
        while (frame.next_child_to_visit < node->children.size())
        {
            const auto & child = node->children[frame.next_child_to_visit];
            if (visited_node_to_compile_dag_position.contains(child))
            {
                ++frame.next_child_to_visit;
                continue;
            }

            bool skip_compile = std::find(skip_arguments.begin(), skip_arguments.end(), frame.next_child_to_visit) != skip_arguments.end();
            if (skip_compile && (!child->column || child->column->onlyNull()))
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Only constant nodes with non-null value could skip compilation");

            stack.emplace(Frame{.node = child, .skip_compile = skip_compile});
            break;
        }

        bool all_children_visited = frame.next_child_to_visit == node->children.size();

        if (!all_children_visited)
            continue;

        /// Here we process only functions that are not compiled constants

        CompileDAG::Node compile_node;
        compile_node.function = node->function_base;
        compile_node.result_type = node->result_type;
        compile_node.type = CompileDAG::CompileType::FUNCTION;

        for (const auto * child : node->children)
            compile_node.arguments.push_back(visited_node_to_compile_dag_position[child]);

        visited_node_to_compile_dag_position[node] = dag.getNodesCount();

        dag.addNode(std::move(compile_node));
        stack.pop();
    }

    return dag;
}

const std::vector<FunctionBasePtr> * ActionsDAG::getCompiledFunctions(const IFunctionBase & function)
{
    const auto * llvm_function = typeid_cast<const LLVMFunction *>(&function);
    return llvm_function ? &llvm_function->getNestedFunctions() : nullptr;
}

bool ActionsDAG::isCompiledAlwaysFalse(const Node & node, const std::function<bool(const Node *)> & is_always_false)
{
    if (!node.function_base)
        return false;

    const auto * llvm_function = typeid_cast<const LLVMFunction *>(node.function_base.get());
    if (!llvm_function)
        return false;

    const auto & dag = llvm_function->getCompileDAG();
    if (dag.getNodesCount() == 0 || dag.getInputNodesCount() != node.children.size())
        return false;

    /// Arguments precede their function in the compiled DAG, and its i-th INPUT is the i-th child of the node, see `compileFunctions`.
    /// `in` and its variants are never compiled (`FunctionIn` is not compilable and a `Set` argument has no native type), so their
    /// sets are inspected through `is_always_false` on the children. If `in` becomes compilable, this walk must handle it too.
    VectorWithMemoryTracking<bool> always_false(dag.getNodesCount());
    auto argument_is_always_false = [&](size_t argument) { return always_false[argument]; };
    for (size_t i = 0, next_child = 0; i < dag.getNodesCount(); ++i)
    {
        const auto & compiled = dag[i];
        if (compiled.type == CompileDAG::CompileType::INPUT)
            always_false[i] = is_always_false(node.children[next_child++]);
        else if (compiled.type == CompileDAG::CompileType::FUNCTION && compiled.function->getName() == "and")
            always_false[i] = std::ranges::any_of(compiled.arguments, argument_is_always_false);
        else if (compiled.type == CompileDAG::CompileType::FUNCTION && compiled.function->getName() == "or")
            always_false[i] = std::ranges::all_of(compiled.arguments, argument_is_always_false);
    }
    return always_false.back();
}

void ActionsDAG::compileFunctions(
    size_t min_count_to_compile_expression,
    const UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> & lazy_executed_nodes,
    std::shared_ptr<const ActionsDAG> * uncompiled_actions_dag)
{
    struct Data
    {
        bool is_compilable_in_isolation = false;
        bool all_parents_compilable = true;
        size_t compilable_children_size = 0;
        size_t children_size = 0;
    };

    std::unordered_map<const Node *, Data> node_to_data;

    /// Check which nodes can be compiled in isolation

    for (const auto & node : nodes)
    {
        bool node_is_compilable_in_isolation = isCompilableFunction(node, lazy_executed_nodes) && !isCompilableConstant(node);
        node_to_data[&node].is_compilable_in_isolation = node_is_compilable_in_isolation;
    }

    struct Frame
    {
        const Node * node;
        size_t next_child_to_visit = 0;
    };

    std::stack<Frame> stack;
    UnorderedSetWithMemoryTracking<const Node *> visited_nodes;

    /** Algorithm is to iterate over each node in ActionsDAG, and update node compilable_children_size.
      * After this procedure data for each node is initialized.
      */

    for (auto & node : nodes)
    {
        if (visited_nodes.contains(&node))
            continue;

        stack.emplace(Frame{.node = &node});

        while (!stack.empty())
        {
            auto & current_frame = stack.top();
            auto & current_node = current_frame.node;

            while (current_frame.next_child_to_visit < current_node->children.size())
            {
                const auto & child = current_node->children[current_frame.next_child_to_visit];

                if (visited_nodes.contains(child))
                {
                    ++current_frame.next_child_to_visit;
                    continue;
                }

                stack.emplace(Frame{.node=child});
                break;
            }

            bool all_children_visited = current_frame.next_child_to_visit == current_node->children.size();

            if (!all_children_visited)
                continue;

            auto & current_node_data = node_to_data[current_node];

            if (current_node_data.is_compilable_in_isolation)
            {
                for (const auto * child : current_node->children)
                {
                    auto & child_data = node_to_data[child];

                    if (child_data.is_compilable_in_isolation)
                    {
                        current_node_data.compilable_children_size += child_data.compilable_children_size;
                        current_node_data.compilable_children_size += 1;
                    }

                    current_node_data.children_size += node_to_data[child].children_size;
                }

                current_node_data.children_size += current_node->children.size();
            }

            visited_nodes.insert(current_node);
            stack.pop();
        }
    }

    for (const auto & node : nodes)
    {
        auto & node_data = node_to_data[&node];
        bool node_is_valid_for_compilation = node_data.is_compilable_in_isolation && node_data.compilable_children_size > 0;

        for (const auto & child : node.children)
            node_to_data[child].all_parents_compilable &= node_is_valid_for_compilation;
    }

    for (const auto & output_node : outputs)
    {
        /// Force output nodes to compile
        node_to_data[output_node].all_parents_compilable = false;
    }

    std::vector<Node *> nodes_to_compile;

    for (auto & node : nodes)
    {
        auto & node_data = node_to_data[&node];

        bool node_is_valid_for_compilation = node_data.is_compilable_in_isolation && node_data.compilable_children_size > 0;

        /// If all parents are compilable then this node should not be standalone compiled
        bool should_compile = node_is_valid_for_compilation && !node_data.all_parents_compilable;

        if (!should_compile)
            continue;

        nodes_to_compile.emplace_back(&node);
    }

    /** Sort nodes before compilation using their children size to avoid compiling subexpression before compile parent expression.
      * This is needed to avoid compiling expression more than once with different names because of compilation order.
      */
    ::sort(nodes_to_compile.begin(), nodes_to_compile.end(), [&](const Node * lhs, const Node * rhs)
    {
        return node_to_data[lhs].children_size > node_to_data[rhs].children_size;
    });

    for (auto & node : nodes_to_compile)
    {
        NodeRawConstPtrs new_children;
        auto dag = getCompilableDAG(node, new_children, lazy_executed_nodes);

        if (dag.getInputNodesCount() == 0)
            continue;

        if (auto fn = compile(dag, min_count_to_compile_expression))
        {
            ColumnsWithTypeAndName arguments;
            arguments.reserve(new_children.size());
            for (const auto * child : new_children)
                arguments.emplace_back(child->column, child->result_type, child->result_name);

            auto executable_function = fn->prepare(arguments);

            /// Taken before the first replacement, so it holds the DAG as built.
            if (uncompiled_actions_dag && !*uncompiled_actions_dag)
                *uncompiled_actions_dag = std::make_shared<ActionsDAG>(clone());

            node->type = ActionsDAG::ActionType::FUNCTION;
            node->function_base = fn;
            node->function = std::move(executable_function);
            node->children.swap(new_children);
            node->is_function_compiled = true;
            node->column = nullptr;
        }
    }
}

}

#endif
