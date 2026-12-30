#include <base/arithmeticOverflow.h>
#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <AggregateFunctions/FactoryHelpers.h>
#include <AggregateFunctions/IAggregateFunction.h>
#include <Access/ContextAccess.h>
#include <Common/CurrentThread.h>
#include <Common/HashTable/HashMap.h>
#include <Common/ThreadStatus.h>
#include <Common/SymbolIndex.h>
#include <Core/Settings.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <IO/Operators.h>
#include <Interpreters/Context.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/typeid_cast.h>

namespace DB
{
namespace Setting
{
    extern const SettingsBool allow_introspection_functions;
}


namespace ErrorCodes
{
    extern const int FUNCTION_NOT_ALLOWED;
    extern const int NOT_IMPLEMENTED;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
}

static ContextPtr tryGetCurrentQueryContext()
{
    return CurrentThread::isInitialized() ? CurrentThread::get().tryGetQueryContext() : nullptr;
}

static void checkIntrospectionAllowed(const ContextPtr & context)
{
    if (!context->getSettingsRef()[Setting::allow_introspection_functions])
        throw Exception(ErrorCodes::FUNCTION_NOT_ALLOWED,
        "Introspection functions are disabled, because setting 'allow_introspection_functions' is set to 0");
    context->getAccess()->checkAccess(AccessType::INTROSPECTION);
}

struct AggregateFunctionFlameGraphTree
{
    struct ListNode;

    struct TreeNode
    {
        TreeNode * parent = nullptr;
        ListNode * children = nullptr;
        UInt64 ptr = 0;
        size_t allocated = 0;
    };

    struct ListNode
    {
        ListNode * next = nullptr;
        TreeNode * child = nullptr;
    };

    TreeNode root;

    static ListNode * createChild(TreeNode * parent, UInt64 ptr, Arena * arena)
    {
        /// Aligned allocation is required: the arena is also used to intern
        /// arbitrary-sized strings for Array(String) traces, which can leave
        /// the bump pointer at an offset that is not aligned for these structs.
        ListNode * list_node = arena->alloc<ListNode>();
        TreeNode * tree_node = arena->alloc<TreeNode>();

        list_node->child = tree_node;
        list_node->next = nullptr;

        tree_node->parent =parent;
        tree_node->children = nullptr;
        tree_node->ptr = ptr;
        tree_node->allocated = 0;

        return list_node;
    }

    TreeNode * find(const UInt64 * stack, size_t stack_size, Arena * arena)
    {
        TreeNode * node = &root;
        for (size_t i = 0; i < stack_size; ++i)
        {
            UInt64 ptr = stack[i];
            /// A frame that is not published (outside the main executable). 0 is the root's id, so skip it.
            if (ptr == 0)
                continue;

            if (!node->children)
            {
                node->children = createChild(node, ptr, arena);
                node = node->children->child;
            }
            else
            {
                ListNode * list = node->children;
                while (list->child->ptr != ptr && list->next)
                    list = list->next;

                if (list->child->ptr != ptr)
                {
                    list->next = createChild(node, ptr, arena);
                    list = list->next;
                }

                node = list->child;
            }
        }

        return node;
    }

    static void append(PaddedPODArray<UInt64> & values, PaddedPODArray<UInt64> & offsets, VectorWithMemoryTracking<UInt64> & frame)
    {
        UInt64 prev = offsets.empty() ? 0 : offsets.back();
        offsets.push_back(prev + frame.size());
        for (UInt64 val : frame)
            values.push_back(val);
    }

    struct Trace
    {
        using Frames = VectorWithMemoryTracking<UInt64>;

        Frames frames;

        /// The total number of bytes allocated for traces with the same prefix.
        size_t allocated_total = 0;
        /// This counter is relevant in case we want to filter some traces with small amount of bytes.
        /// It shows the total number of bytes for *filtered* traces with the same prefix.
        /// This is the value which is used in flamegraph.
        size_t allocated_self = 0;
    };

    using Traces = VectorWithMemoryTracking<Trace>;

    [[nodiscard]] Traces dump(size_t max_depth, size_t min_bytes) const
    {
        Traces traces;
        Trace::Frames frames;
        VectorWithMemoryTracking<size_t> allocated_total;
        VectorWithMemoryTracking<size_t> allocated_self;
        VectorWithMemoryTracking<ListNode *> nodes;

        nodes.push_back(root.children);
        allocated_total.push_back(root.allocated);
        allocated_self.push_back(root.allocated);

        while (!nodes.empty())
        {
            if (nodes.back() == nullptr)
            {
                traces.push_back({frames, allocated_total.back(), allocated_self.back()});

                nodes.pop_back();
                allocated_total.pop_back();
                allocated_self.pop_back();

                /// We don't have root's frame so framers are empty in the end.
                if (!frames.empty())
                    frames.pop_back();

                continue;
            }

            TreeNode * current = nodes.back()->child;
            nodes.back() = nodes.back()->next;

            bool enough_bytes = current->allocated >= min_bytes;
            bool enough_depth = max_depth == 0 || nodes.size() < max_depth;

            if (enough_bytes)
            {
                frames.push_back(current->ptr);
                allocated_self.back() = common::subIgnoreOverflow(allocated_self.back(), current->allocated);

                if (enough_depth)
                {
                    allocated_total.push_back(current->allocated);
                    allocated_self.push_back(current->allocated);
                    nodes.push_back(current->children);
                }
                else
                {
                    traces.push_back({frames, current->allocated, current->allocated});
                    frames.pop_back();
                }
            }
        }

        return traces;
    }
};

static void insertData(PaddedPODArray<UInt8> & chars, PaddedPODArray<UInt64> & offsets, const char * pos, size_t length)
{
    const size_t old_size = chars.size();
    const size_t new_size = old_size + length;

    chars.resize(new_size);
    if (length)
        memcpy(chars.data() + old_size, pos, length);
    offsets.push_back(new_size);
}

/// Split str by line feed and write as separate row to ColumnString.
static void fillColumn(PaddedPODArray<UInt8> & chars, PaddedPODArray<UInt64> & offsets, const std::string & str)
{
    size_t start = 0;
    size_t end = 0;
    size_t size = str.size();

    while (end < size)
    {
        if (str[end] == '\n')
        {
            insertData(chars, offsets, str.data() + start, end - start);
            start = end + 1;
        }

        ++end;
    }

    if (start < end)
        insertData(chars, offsets, str.data() + start, end - start);
}

static void dumpFlameGraphImpl(
    const AggregateFunctionFlameGraphTree::Traces & traces,
    const VectorWithMemoryTracking<std::string_view> * id_to_string,
    PaddedPODArray<UInt8> & chars,
    PaddedPODArray<UInt64> & offsets)
{
    /// Checked here as well as on creation: a stored state reuses the function created with the table.
    if (!id_to_string)
    {
        const ContextPtr context = tryGetCurrentQueryContext();
        if (!context)
            throw Exception(ErrorCodes::FUNCTION_NOT_ALLOWED, "Function flameGraph cannot resolve symbols without a query context");
        checkIntrospectionAllowed(context);
    }

    WriteBufferFromOwnString out;

    UnorderedMapWithMemoryTracking<uintptr_t, size_t> mapping;

#if (defined(__ELF__) && !defined(OS_FREEBSD)) || defined(OS_DARWIN)
    const SymbolIndex & symbol_index = SymbolIndex::instance();
#endif

    for (const auto & trace : traces)
    {
        if (trace.allocated_self == 0)
            continue;

        for (size_t i = 0; i < trace.frames.size(); ++i)
        {
            if (i)
                out << ";";

            if (id_to_string)
            {
                /// trace.frames[i] is a 1-based id into id_to_string (0 is reserved for the root).
                writeString((*id_to_string)[trace.frames[i] - 1], out);
                continue;
            }

            const void * ptr = reinterpret_cast<const void *>(trace.frames[i]);

#if (defined(__ELF__) && !defined(OS_FREEBSD)) || defined(OS_DARWIN)
            if (const auto * symbol = symbol_index.findSymbol(ptr))
            {
                if (const char * symbol_name = symbol_index.getSymbolNameCString(*symbol); *symbol_name)
                    writeString(demangle(symbol_name), out);
                else
                    writePointerHex(ptr, out);
            }
            else
                writePointerHex(ptr, out);
#else
            writePointerHex(ptr, out);
#endif
        }

        out << ' ' << trace.allocated_self << "\n";
    }

    fillColumn(chars, offsets, out.str());
}

struct AggregateFunctionFlameGraphData
{
    struct Entry
    {
        AggregateFunctionFlameGraphTree::TreeNode * trace{};
        UInt64 size{};
        Entry * next = nullptr;
    };

    struct Pair
    {
        Entry * allocation = nullptr;
        Entry * deallocation = nullptr;
    };

    using Entries = HashMap<UInt64, Pair>;

    Entries entries;
    Entry * free_list = nullptr;
    AggregateFunctionFlameGraphTree tree;

    /// String interning support for Array(String) traces.
    /// When a trace is provided as Array(String), each unique symbol is interned to a 1-based id and
    /// the id (rather than a pointer) is stored in TreeNode::ptr. The id 0 stays reserved for the root,
    /// so `tree.find` skips it, and `dumpFlameGraphImpl` looks up the original string from
    /// `id_to_string` instead of running symbol resolution.
    bool is_string_mode = false;
    UnorderedMapWithMemoryTracking<std::string_view, UInt64> string_pool;
    VectorWithMemoryTracking<std::string_view> id_to_string;

    UInt64 internString(std::string_view s, Arena * arena)
    {
        if (auto it = string_pool.find(s); it != string_pool.end())
            return it->second;

        char * dest = arena->alloc(s.size());
        if (!s.empty())
            memcpy(dest, s.data(), s.size());
        std::string_view stable{dest, s.size()};

        UInt64 id = id_to_string.size() + 1;
        id_to_string.push_back(stable);
        string_pool.emplace(stable, id);
        return id;
    }

    Entry * alloc(Arena * arena)
    {
        if (free_list)
        {
            auto * res = free_list;
            free_list = free_list->next;
            return res;
        }

        return arena->alloc<Entry>();
    }

    void release(Entry * entry)
    {
        entry->next = free_list;
        free_list = entry;
    }

    /// The counters are sums modulo 2^64: `untrack` exactly reverts `track`, and the `self` size in the dump
    /// is the difference of such sums.
    static void track(Entry * allocation)
    {
        auto * node = allocation->trace;
        while (node)
        {
            node->allocated = common::addIgnoreOverflow(node->allocated, allocation->size);
            node = node->parent;
        }
    }

    static void untrack(Entry * allocation)
    {
        auto * node = allocation->trace;
        while (node)
        {
            node->allocated = common::subIgnoreOverflow(node->allocated, allocation->size);
            node = node->parent;
        }
    }

    static Entry * tryFindMatchAndRemove(Entry *& list, UInt64 size)
    {
        if (!list)
            return nullptr;

        if (list->size == size)
        {
            Entry * entry = list;
            list = list->next;
            return entry;
        }

        Entry * parent = list;
        while (parent->next && parent->next->size != size)
            parent = parent->next;

        if (parent->next && parent->next->size == size)
        {
            Entry * entry = parent->next;
            parent->next = entry->next;
            return entry;
        }

        return nullptr;
    }

    void add(UInt64 ptr, Int64 size, const UInt64 * stack, size_t stack_size, Arena * arena)
    {
        /// In case if argument is nullptr, only track allocations.
        if (ptr == 0)
        {
            if (size > 0)
            {
                auto * node = tree.find(stack, stack_size, arena);
                Entry entry{.trace = node, .size = UInt64(size)};
                track(&entry);
            }

            return;
        }

        auto & place = entries[ptr];
        if (size > 0)
        {
            if (auto * deallocation = tryFindMatchAndRemove(place.deallocation, size))
            {
                release(deallocation);
            }
            else
            {
                auto * node = tree.find(stack, stack_size, arena);

                auto * allocation = alloc(arena);
                allocation->size = UInt64(size);
                allocation->trace = node;

                track(allocation);

                allocation->next = place.allocation;
                place.allocation = allocation;
            }
        }
        else if (size < 0)
        {
            UInt64 abs_size = common::negateIgnoreOverflow(static_cast<UInt64>(size));
            if (auto * allocation = tryFindMatchAndRemove(place.allocation, abs_size))
            {
                untrack(allocation);
                release(allocation);
            }
            else
            {
                auto * deallocation = alloc(arena);
                deallocation->size = abs_size;

                deallocation->next = place.deallocation;
                place.deallocation = deallocation;
            }
        }
    }

    using TrackedBytes = UnorderedMapWithMemoryTracking<const AggregateFunctionFlameGraphTree::TreeNode *, UInt64>;

    void merge(const AggregateFunctionFlameGraphTree & other_tree,
               const TrackedBytes & tracked_bytes,
               const VectorWithMemoryTracking<std::string_view> * other_id_to_string, Arena * arena)
    {
        AggregateFunctionFlameGraphTree::Trace::Frames frames;
        VectorWithMemoryTracking<AggregateFunctionFlameGraphTree::ListNode *> nodes;

        nodes.push_back(other_tree.root.children);

        while (!nodes.empty())
        {
            if (nodes.back() == nullptr)
            {
                nodes.pop_back();

                /// We don't have root's frame so framers are empty in the end.
                if (!frames.empty())
                    frames.pop_back();

                continue;
            }

            const auto * current = nodes.back()->child;
            nodes.back() = nodes.back()->next;

            UInt64 ptr_value = current->ptr;
            if (other_id_to_string)
                ptr_value = internString((*other_id_to_string)[ptr_value - 1], arena);
            frames.push_back(ptr_value);

            if (current->children)
                nodes.push_back(current->children);
            else
            {
                /// Pointer-backed allocations have already been replayed. Only copy the remaining bytes.
                UInt64 bytes = current->allocated;
                if (auto it = tracked_bytes.find(current); it != tracked_bytes.end())
                    bytes = common::subIgnoreOverflow(bytes, it->second);
                if (bytes)
                    add(0, bytes, frames.data(), frames.size(), arena);

                frames.pop_back();
            }
        }
    }

    void merge(const AggregateFunctionFlameGraphData & other, Arena * arena)
    {
        is_string_mode = is_string_mode || other.is_string_mode;
        const auto * other_id_to_string = other.is_string_mode ? &other.id_to_string : nullptr;

        AggregateFunctionFlameGraphTree::Trace::Frames frames;
        /// The source state may be shared by multiple readers. Keep the adjustment local to this merge.
        TrackedBytes tracked_bytes;
        for (const auto & entry : other.entries)
        {
            for (auto * allocation = entry.value.second.allocation; allocation; allocation = allocation->next)
            {
                frames.clear();
                const auto * node = allocation->trace;
                while (node->ptr)
                {
                    UInt64 ptr_value = node->ptr;
                    if (other_id_to_string)
                        ptr_value = internString((*other_id_to_string)[ptr_value - 1], arena);
                    frames.push_back(ptr_value);
                    node = node->parent;
                }

                std::reverse(frames.begin(), frames.end());
                add(entry.value.first, allocation->size, frames.data(), frames.size(), arena);
                auto & bytes = tracked_bytes[allocation->trace];
                bytes = common::addIgnoreOverflow(bytes, allocation->size);
            }

            for (auto * deallocation = entry.value.second.deallocation; deallocation; deallocation = deallocation->next)
            {
                add(entry.value.first, static_cast<Int64>(common::negateIgnoreOverflow(deallocation->size)), nullptr, 0, arena);
            }
        }

        merge(other.tree, tracked_bytes, other_id_to_string, arena);
    }

    void dumpFlameGraph(
        PaddedPODArray<UInt8> & chars,
        PaddedPODArray<UInt64> & offsets,
        size_t max_depth, size_t min_bytes) const
    {
        dumpFlameGraphImpl(tree.dump(max_depth, min_bytes), is_string_mode ? &id_to_string : nullptr, chars, offsets);
    }
};

/// Aggregate function which builds a flamegraph using the list of stacktraces.
/// The output is an array of strings which can be used by flamegraph.pl util.
/// See https://github.com/brendangregg/FlameGraph
///
/// Syntax: flameGraph(traces, [size = 1], [ptr = 0])
/// - trace : Array(UInt64) or Array(String), a stacktrace. For Array(UInt64) the function
///           resolves symbols itself; for Array(String) the strings are written verbatim
///           (useful when symbolization is already done, e.g. arrayMap(addressToSymbol, trace)).
/// - size  : Int64, an allocation size (for memory profiling)
/// - ptr   : UInt64, an allocation address
/// In case if ptr != 0, a flameGraph will map allocations (size > 0) and deallocations (size < 0) with the same size and ptr.
/// Only allocations which were not freed are shown. Not mapped deallocations are ignored.
///
/// Usage:
///
/// * Build a flamegraph based on CPU query profiler
/// set query_profiler_cpu_time_period_ns=10000000;
/// SELECT SearchPhrase, COUNT(DISTINCT UserID) AS u FROM hits WHERE SearchPhrase <> '' GROUP BY SearchPhrase ORDER BY u DESC LIMIT 10;
/// clickhouse client --allow_introspection_functions=1
///     -q "select arrayJoin(flameGraph(arrayReverse(trace))) from system.trace_log where trace_type = 'CPU' and query_id = 'xxx'"
///     | ~/dev/FlameGraph/flamegraph.pl  > flame_cpu.svg
///
/// * Build a flamegraph based on memory query profiler, showing all allocations
/// set memory_profiler_sample_probability=1, max_untracked_memory=1;
/// SELECT SearchPhrase, COUNT(DISTINCT UserID) AS u FROM hits WHERE SearchPhrase <> '' GROUP BY SearchPhrase ORDER BY u DESC LIMIT 10;
/// clickhouse client --allow_introspection_functions=1
///     -q "select arrayJoin(flameGraph(trace, size)) from system.trace_log where trace_type = 'MemorySample' and query_id = 'xxx'"
///     | ~/dev/FlameGraph/flamegraph.pl --countname=bytes --color=mem > flame_mem.svg
///
/// * Build a flamegraph based on memory query profiler, showing allocations which were not deallocated in query context
/// set memory_profiler_sample_probability=1, max_untracked_memory=1, use_uncompressed_cache=1, merge_tree_max_rows_to_use_cache=100000000000, merge_tree_max_bytes_to_use_cache=1000000000000;
/// SELECT SearchPhrase, COUNT(DISTINCT UserID) AS u FROM hits WHERE SearchPhrase <> '' GROUP BY SearchPhrase ORDER BY u DESC LIMIT 10;
/// clickhouse client --allow_introspection_functions=1
///     -q "select arrayJoin(flameGraph(trace, size, ptr)) from system.trace_log where trace_type = 'MemorySample' and query_id = 'xxx'"
///     | ~/dev/FlameGraph/flamegraph.pl --countname=bytes --color=mem > flame_mem_untracked.svg
///
/// *  Build a flamegraph based on memory query profiler, showing active allocations at the fixed point of time
/// set memory_profiler_sample_probability=1, max_untracked_memory=1;
/// SELECT SearchPhrase, COUNT(DISTINCT UserID) AS u FROM hits WHERE SearchPhrase <> '' GROUP BY SearchPhrase ORDER BY u DESC LIMIT 10;
/// 1. Memory usage per second
/// select event_time, m, formatReadableSize(max(s) as m) from (select event_time, sum(size) over (order by event_time) as s from system.trace_log where query_id = 'xxx' and trace_type = 'MemorySample') group by event_time order by event_time;
/// 2. Find a time point with maximal memory usage
/// select argMax(event_time, s), max(s) from (select event_time, sum(size) over (order by event_time) as s from system.trace_log where query_id = 'xxx' and trace_type = 'MemorySample');
/// 3. Fix active allocations at fixed point of time
/// clickhouse client --allow_introspection_functions=1
///      -q "select arrayJoin(flameGraph(trace, size, ptr)) from (select * from system.trace_log where trace_type = 'MemorySample' and query_id = 'xxx' and event_time <= 'yyy' order by event_time)"
///      | ~/dev/FlameGraph/flamegraph.pl --countname=bytes --color=mem > flame_mem_time_point_pos.svg
/// 4. Find deallocations at fixed point of time
/// clickhouse client --allow_introspection_functions=1
///      -q "select arrayJoin(flameGraph(trace, -size, ptr)) from (select * from system.trace_log where trace_type = 'MemorySample' and query_id = 'xxx' and event_time > 'yyy' order by event_time desc)"
///      | ~/dev/FlameGraph/flamegraph.pl --countname=bytes --color=mem > flame_mem_time_point_neg.svg
class AggregateFunctionFlameGraph final : public IAggregateFunctionDataHelper<AggregateFunctionFlameGraphData, AggregateFunctionFlameGraph>
{
public:
    explicit AggregateFunctionFlameGraph(const DataTypes & argument_types_)
        : IAggregateFunctionDataHelper<AggregateFunctionFlameGraphData, AggregateFunctionFlameGraph>(argument_types_, {}, createResultType())
    {}

    String getName() const override { return "flameGraph"; }

    static DataTypePtr createResultType()
    {
        return make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>());
    }

    bool allocatesMemoryInArena() const override { return true; }

    void add(AggregateDataPtr __restrict place, const IColumn ** columns, size_t row_num, Arena * arena) const override
    {
        const auto & trace = assert_cast<const ColumnArray &>(*columns[0]);

        const auto & trace_offsets = trace.getOffsets();
        UInt64 prev_offset = 0;
        if (row_num)
            prev_offset = trace_offsets[static_cast<ssize_t>(row_num) - 1];
        UInt64 trace_size = trace_offsets[row_num] - prev_offset;

        Int64 allocated = 1;
        if (argument_types.size() >= 2)
        {
            const auto & sizes = assert_cast<const ColumnInt64 &>(*columns[1]).getData();
            allocated = sizes[row_num];
        }

        UInt64 ptr = 0;
        if (argument_types.size() >= 3)
        {
            const auto & ptrs = assert_cast<const ColumnUInt64 &>(*columns[2]).getData();
            ptr = ptrs[row_num];
        }

        if (const auto * trace_strings = typeid_cast<const ColumnString *>(&trace.getData()))
        {
            auto & d = data(place);
            d.is_string_mode = true;
            AggregateFunctionFlameGraphTree::Trace::Frames ids;
            ids.reserve(trace_size);
            for (UInt64 i = 0; i < trace_size; ++i)
                ids.push_back(d.internString(trace_strings->getDataAt(prev_offset + i), arena));
            d.add(ptr, allocated, ids.data(), ids.size(), arena);
            return;
        }

        const auto & trace_values = assert_cast<const ColumnUInt64 &>(trace.getData()).getData();
        data(place).add(ptr, allocated, trace_values.data() + prev_offset, trace_size, arena);
    }

    void addManyDefaults(
        AggregateDataPtr __restrict /*place*/,
        const IColumn ** /*columns*/,
        size_t /*length*/,
        Arena * /*arena*/) const override
    {
    }

    void mergeImpl(AggregateDataPtr __restrict place, ConstAggregateDataPtr rhs, Arena * arena) const override
    {
        data(place).merge(data(rhs), arena);
    }

    void serialize(ConstAggregateDataPtr __restrict, WriteBuffer &, std::optional<size_t> /* version */) const override
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Serialization for function flameGraph is not implemented.");
    }

    void deserialize(AggregateDataPtr __restrict, ReadBuffer &, std::optional<size_t> /* version */, Arena *) const override
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Deserialization for function flameGraph is not implemented.");
    }

    void insertResultInto(AggregateDataPtr __restrict place, IColumn & to, Arena *) const override
    {
        auto & array = assert_cast<ColumnArray &>(to);
        auto & str = assert_cast<ColumnString &>(array.getData());

        data(place).dumpFlameGraph(str.getChars(), str.getOffsets(), 0, 0);

        array.getOffsets().push_back(str.size());
    }
};

static void check(const std::string & name, const DataTypes & argument_types, const Array & params)
{
    assertNoParameters(name, params);

    if (argument_types.empty() || argument_types.size() > 3)
        throw Exception(
            ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
            "Aggregate function {} requires 1 to 3 arguments : trace, [size = 1], [ptr = 0]",
            name);

    auto ptr_type = make_intrusive<DataTypeUInt64>();
    auto trace_uint_type = make_intrusive<DataTypeArray>(ptr_type);
    auto trace_string_type = make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>());
    auto size_type = make_intrusive<DataTypeInt64>();

    if (!argument_types[0]->equals(*trace_uint_type) && !argument_types[0]->equals(*trace_string_type))
        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
            "First argument (trace) for function {} must be Array(UInt64) or Array(String), but it has type {}",
            name, argument_types[0]->getName());

    if (argument_types.size() >= 2 && !argument_types[1]->equals(*size_type))
        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
            "Second argument (size) for function {} must be Int64, but it has type {}",
            name, argument_types[1]->getName());

    if (argument_types.size() >= 3 && !argument_types[2]->equals(*ptr_type))
        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
            "Third argument (ptr) for function {} must be UInt64, but it has type {}",
            name, argument_types[2]->getName());
}

static AggregateFunctionPtr createAggregateFunctionFlameGraph(const std::string & name, const DataTypes & argument_types, const Array & params, const Settings *)
{
    /// Without a query context (e.g. attaching a table on startup) there is no principal to authorize.
    if (const ContextPtr context = tryGetCurrentQueryContext())
        checkIntrospectionAllowed(context);

    check(name, argument_types, params);
    return std::make_shared<AggregateFunctionFlameGraph>(argument_types);
}

void registerAggregateFunctionFlameGraph(AggregateFunctionFactory & factory);
void registerAggregateFunctionFlameGraph(AggregateFunctionFactory & factory)
{
    FunctionDocumentation::Description description = R"DOC(
Builds a [flamegraph](https://www.brendangregg.com/flamegraphs.html) using the list of stacktraces.
Outputs an array of strings which can be used by the [flamegraph.pl](https://github.com/brendangregg/FlameGraph) utility to render an SVG of the flamegraph.
Requires the `INTROSPECTION` grant and `allow_introspection_functions = 1`.

<Note>
In the case where `ptr != 0`, a flameGraph will map allocations (size > 0) and deallocations (size < 0) with the same size and ptr.
Only allocations which were not freed are shown.
Non mapped deallocations are ignored.
</Note>

**Recipes.**
The stacktraces come from `system.trace_log`, which the query profiler fills in, and the array of
strings the function returns is fed to `flamegraph.pl`. The recipes below are written for the
command line, so they are not run as examples.

**A flamegraph of the CPU time of a query.**

```sql
SET query_profiler_cpu_time_period_ns = 10000000;
SELECT SearchPhrase, COUNT(DISTINCT UserID) AS u FROM hits WHERE SearchPhrase <> '' GROUP BY SearchPhrase ORDER BY u DESC LIMIT 10;
```

```bash
clickhouse client --allow_introspection_functions=1 -q "SELECT arrayJoin(flameGraph(arrayReverse(trace))) FROM system.trace_log WHERE trace_type = 'CPU' AND query_id = 'xxx'" | ~/dev/FlameGraph/flamegraph.pl > flame_cpu.svg
```

**A flamegraph of every allocation of a query.**

```sql
SET memory_profiler_sample_probability = 1, max_untracked_memory = 1;
SELECT SearchPhrase, COUNT(DISTINCT UserID) AS u FROM hits WHERE SearchPhrase <> '' GROUP BY SearchPhrase ORDER BY u DESC LIMIT 10;
```

```bash
clickhouse client --allow_introspection_functions=1 -q "SELECT arrayJoin(flameGraph(trace, size)) FROM system.trace_log WHERE trace_type = 'MemorySample' AND query_id = 'xxx'" | ~/dev/FlameGraph/flamegraph.pl --countname=bytes --color=mem > flame_mem.svg
```

**A flamegraph of the allocations of a query that were not freed.**

```sql
SET memory_profiler_sample_probability = 1, max_untracked_memory = 1, use_uncompressed_cache = 1, merge_tree_max_rows_to_use_cache = 100000000000, merge_tree_max_bytes_to_use_cache = 1000000000000;
SELECT SearchPhrase, COUNT(DISTINCT UserID) AS u FROM hits WHERE SearchPhrase <> '' GROUP BY SearchPhrase ORDER BY u DESC LIMIT 10;
```

```bash
clickhouse client --allow_introspection_functions=1 -q "SELECT arrayJoin(flameGraph(trace, size, ptr)) FROM system.trace_log WHERE trace_type = 'MemorySample' AND query_id = 'xxx'" | ~/dev/FlameGraph/flamegraph.pl --countname=bytes --color=mem > flame_mem_untracked.svg
```

**A flamegraph of the allocations that were alive at the moment a query used the most memory.**

```sql
SET memory_profiler_sample_probability = 1, max_untracked_memory = 1;
SELECT SearchPhrase, COUNT(DISTINCT UserID) AS u FROM hits WHERE SearchPhrase <> '' GROUP BY SearchPhrase ORDER BY u DESC LIMIT 10;

-- 1. The memory usage per second.
SELECT event_time, m, formatReadableSize(max(s) AS m) FROM (SELECT event_time, sum(size) OVER (ORDER BY event_time) AS s FROM system.trace_log WHERE query_id = 'xxx' AND trace_type = 'MemorySample') GROUP BY event_time ORDER BY event_time;

-- 2. The moment of the maximal memory usage.
SELECT argMax(event_time, s), max(s) FROM (SELECT event_time, sum(size) OVER (ORDER BY event_time) AS s FROM system.trace_log WHERE query_id = 'xxx' AND trace_type = 'MemorySample');
```

```bash
# 3. The allocations that were alive at that moment.
clickhouse client --allow_introspection_functions=1 -q "SELECT arrayJoin(flameGraph(trace, size, ptr)) FROM (SELECT * FROM system.trace_log WHERE trace_type = 'MemorySample' AND query_id = 'xxx' AND event_time <= 'yyy' ORDER BY event_time)" | ~/dev/FlameGraph/flamegraph.pl --countname=bytes --color=mem > flame_mem_time_point_pos.svg

# 4. The deallocations that happened after that moment.
clickhouse client --allow_introspection_functions=1 -q "SELECT arrayJoin(flameGraph(trace, -size, ptr)) FROM (SELECT * FROM system.trace_log WHERE trace_type = 'MemorySample' AND query_id = 'xxx' AND event_time > 'yyy' ORDER BY event_time DESC)" | ~/dev/FlameGraph/flamegraph.pl --countname=bytes --color=mem > flame_mem_time_point_neg.svg
```
    )DOC";
    FunctionDocumentation::Syntax syntax = "flameGraph(traces[, size[, ptr]])";
    FunctionDocumentation::Arguments arguments = {
        {"traces", "A stacktrace, either as raw addresses or as already-symbolized strings (e.g. `arrayMap(addressToSymbol, trace)`).", {"Array(UInt64)", "Array(String)"}},
        {"size", "Optional. An allocation size for memory profiling (default 1).", {"UInt64"}},
        {"ptr", "Optional. An allocation address (default 0).", {"UInt64"}}
    };
    FunctionDocumentation::Parameters parameters = {};
    FunctionDocumentation::ReturnedValue returned_value = {"Returns an array of strings for use with flamegraph.pl utility.", {"Array(String)"}};
    FunctionDocumentation::Examples examples = {
    {
        "Usage example",
        R"(
-- The function reads raw addresses, so it needs the introspection functions.
SET allow_introspection_functions = 1;

-- Three stacktraces, made of made-up addresses: two of them share a prefix.
SELECT arrayJoin(flameGraph(trace)) AS f
FROM VALUES('trace Array(UInt64)', ([1, 2, 3]), ([1, 2, 4]), ([1, 5]));
        )",
        R"(
┌─f──────────────────────────────────────────────────────────┐
│ 0x0000000000000001;0x0000000000000002;0x0000000000000003 1 │
│ 0x0000000000000001;0x0000000000000002;0x0000000000000004 1 │
│ 0x0000000000000001;0x0000000000000005 1                    │
└────────────────────────────────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {23, 8};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::AggregateFunction;
    FunctionDocumentation documentation = {description, syntax, arguments, parameters, returned_value, examples, introduced_in, category};

    AggregateFunctionProperties properties = { .returns_default_when_only_null = true, .is_order_dependent = true };

    factory.registerFunction("flameGraph", { createAggregateFunctionFlameGraph, documentation, properties });
}

}
