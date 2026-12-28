#include <Common/StackWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Processors/Executors/Runtime/V1/ExecutingGraph.h>
#include <Processors/Executors/Runtime/V1/ExecutorTasks.h>
#include <Processors/QueryPlan/IQueryPlanStep.h>
#include <Processors/IProcessor.h>
#include <Processors/ISpillable.h>
#include <Processors/Port.h>
#include <Processors/QueryPlan/Profiling/Execution/StepProfiler.h>
#include <Interpreters/ProcessorsProfileLog.h>
#include <QueryPipeline/printPipeline.h>
#include <QueryPipeline/ReadProgressCallback.h>
#include <IO/Operators.h>
#include <IO/WriteBufferFromString.h>

#include <Common/FailPoint.h>
#include <Common/Scheduler/MemoryReservation.h>
#include <Common/ThreadStatus.h>

#include <Common/InlinedVector.h>

#include <algorithm>
#include <memory>
#include <shared_mutex>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int MEMORY_LIMIT_EXCEEDED;
}

namespace FailPoints
{
    extern const char executing_graph_add_node_fail[];
    extern const char executing_graph_build_fail[];
}

namespace Runtime::V1
{

ExecutingGraph::ExecutingGraph(
    std::shared_ptr<Processors> processors_, bool profile_processors_, MemoryReservation * memory_reservation_)
    : processors(std::move(processors_))
    , profile_processors(profile_processors_)
    , spill_state(nodes, memory_reservation_)
{
    /// Stands in for an allocation failure while the graph is built.
    fiu_do_on(FailPoints::executing_graph_build_fail,
    {
        throw Exception(ErrorCodes::MEMORY_LIMIT_EXCEEDED, "Failpoint {} is triggered", FailPoints::executing_graph_build_fail);
    });

    /// Create nodes for every processor and register their spillable components.
    for (auto it = processors->begin(); it != processors->end(); ++it)
        addNode(it);

    /// Create edges.
    for (auto & node : nodes)
        addEdges(node);
}

ExecutingGraph::~ExecutingGraph() = default;

void ExecutingGraph::detachSpillables()
{
    spill_state.detachSpillables();
}

void ExecutingGraph::scheduleSpills(Queue & queue, size_t thread_num)
{
    auto thread_nodes_mutex = nodes_mutex.forThread(thread_num);
    std::shared_lock nodes_lock(thread_nodes_mutex);
    spill_state.scheduleSpills(queue);
}

void ExecutingGraph::NodesMutex::init(size_t num_threads)
{
    thread_mutexes.reset();
    num_thread_mutexes = 0;

    if (num_threads <= 1)
        return;

    thread_mutexes = std::make_unique<ThreadMutex[]>(num_threads);
    num_thread_mutexes = num_threads;
}

ExecutingGraph::NodesMutex::ForThread ExecutingGraph::NodesMutex::forThread(size_t thread_num)
{
    if (!num_thread_mutexes)
        return ForThread(nullptr);

    chassert(thread_num < num_thread_mutexes);
    return ForThread(&thread_mutexes[thread_num].mutex);
}

void ExecutingGraph::NodesMutex::ForThread::lock_shared() TSA_NO_THREAD_SAFETY_ANALYSIS
{
    if (mutex)
        mutex->lock_shared();
}

void ExecutingGraph::NodesMutex::ForThread::unlock_shared() TSA_NO_THREAD_SAFETY_ANALYSIS
{
    if (mutex)
        mutex->unlock_shared();
}

void ExecutingGraph::NodesMutex::lock() TSA_NO_THREAD_SAFETY_ANALYSIS
{
    /// Always in the same order, so that two writers do not wait for each other.
    for (size_t i = 0; i < num_thread_mutexes; ++i)
        thread_mutexes[i].mutex.lock();
}

void ExecutingGraph::NodesMutex::unlock() TSA_NO_THREAD_SAFETY_ANALYSIS
{
    for (size_t i = num_thread_mutexes; i > 0; --i)
        thread_mutexes[i - 1].mutex.unlock();
}

std::unique_lock<std::mutex> ExecutingGraph::lockStatus(Node & node) const
{
    return multithreaded ? std::unique_lock(node.status_mutex) : std::unique_lock<std::mutex>();
}

ExecutingGraph::SpillState::SpillState(Nodes & nodes_, MemoryReservation * memory_reservation_)
    : nodes(nodes_)
    , memory_reservation(memory_reservation_)
{
}

ExecutingGraph::SpillState::~SpillState()
{
    detachSpillables();
}

void ExecutingGraph::SpillState::detachSpillables()
{
    for (auto & node : nodes)
        if (!node.registered_spillables.empty())
            unregisterSpillables(node);
    spillable_owners.clear();
    memory_reservation = nullptr;
}

void ExecutingGraph::SpillState::registerSpillables(Node & node)
{
    if (!memory_reservation)
        return;
    auto components = node.processor()->getSpillables();
    node.registered_spillables.reserve(components.size());
    for (auto * spillable : components)
    {
        chassert(spillable);
        memory_reservation->registerSpillable(spillable);
        node.registered_spillables.push_back(spillable);
        std::lock_guard lock(spillables_mutex);
        spillable_owners[spillable].push_back(&node);
    }
}

void ExecutingGraph::SpillState::unregisterSpillables(Node & node)
{
    std::lock_guard lock(spillables_mutex);
    while (!node.registered_spillables.empty())
    {
        auto * spillable = node.registered_spillables.back();
        node.registered_spillables.pop_back();
        memory_reservation->unregisterSpillable(spillable, node.processor());

        auto it = spillable_owners.find(spillable);
        if (it == spillable_owners.end())
            continue;
        auto & owners = it->second;
        owners.erase(std::remove(owners.begin(), owners.end(), &node), owners.end());
        if (it->second.empty())
            spillable_owners.erase(it);
    }
}

bool ExecutingGraph::SpillState::scheduleSpill(Node & node, ISpillable * spillable, Queue & queue) const
{
    /// Caller owns `status_mutex`, or it is the only thread that updates the graph.
    /// The owning status excludes both `prepare` and `work`.
    if (!memory_reservation || node.status != ExecStatus::Idle
        || !memory_reservation->scheduleSpill(spillable, node.processor()))
        return false;
    node.spill_target = spillable;
    node.status = ExecStatus::Executing;
    queue.push(&node);
    return true;
}

void ExecutingGraph::SpillState::scheduleSpills(Queue & queue)
{
    chassert(memory_reservation);

    /// Not tracked: this runs under memory pressure to free memory, so it must not fail at the memory limit.
    struct Candidate
    {
        ISpillable * spillable;
        Int64 bytes;
        InlinedVector<Node *, 2> owners; /// STYLE_CHECK_ALLOW_STD_CONTAINERS
    };
    InlinedVector<Candidate, 8> candidates; /// STYLE_CHECK_ALLOW_STD_CONTAINERS
    {
        std::lock_guard lock(spillables_mutex);
        for (const auto & [spillable, owners] : spillable_owners)
            if (auto bytes = memory_reservation->getSpillCandidateBytes(spillable); bytes > 0)
                candidates.push_back({spillable, bytes, {owners.begin(), owners.end()}});
    }
    std::ranges::sort(candidates, std::greater{}, &Candidate::bytes);
    for (const auto & candidate : candidates)
    {
        for (auto * node : candidate.owners)
        {
            /// Spills are rare, so the mutex is locked even if a single thread updates the graph.
            std::lock_guard lock(node->status_mutex);
            if (scheduleSpill(*node, candidate.spillable, queue))
                break;
        }
    }
}

ExecutingGraph::Node & ExecutingGraph::addNode(Processors::iterator processor_iter)
{
    IProcessor * processor = processor_iter->get();
    const uint64_t node_id = next_node_id;
    ++next_node_id;
    auto & new_node = nodes.emplace_back(processor_iter, node_id);
    new_node.self_iter = std::prev(nodes.end());

    const auto [_, inserted] = processors_map.emplace(processor, &new_node);
    if (!inserted)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Processor {} was already added to pipeline", processor->getName());

    spill_state.registerSpillables(new_node);
    return new_node;
}

ExecutingGraph::Node * ExecutingGraph::getNodeToRemove(const ProcessorPtr & processor) const
{
    auto node_it = processors_map.find(processor.get());
    if (node_it == processors_map.end())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Processor {} does not exist in pipeline", processor->getName());

    auto * node = node_it->second;
    if (!node->last_processor_status)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Trying to remove not finished processor {}", processor->getName());

    if (node->last_processor_status.value() != IProcessor::Status::Finished)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Trying to remove not finished processor {}", processor->getName());

    return node;
}

void ExecutingGraph::removeNode(Node & node)
{
    processors_map.erase(node.processor());
    processors->erase(node.processor_iter);
    nodes.erase(node.self_iter);
}

ExecutingGraph::Edge & ExecutingGraph::addEdge(Edges & edges, Edge edge, const Node & from, const IProcessor * to)
{
    auto it = processors_map.find(to);
    if (it == processors_map.end())
    {
        /// `printPipeline` numbers processors by their position in the list, not by `processors_id`.
        const auto dump_id = std::distance(processors->begin(), from.processor_iter);
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Processor {} is connected to an {} port of processor n{} {}, but it is not in the list of processors. "
            "See n{} in the pipeline dump",
            to->getUniqID(),
            edge.backward ? "input" : "output",
            dump_id,
            from.processor()->getUniqID(),
            dump_id);
    }

    edge.to = it->second;
    auto & added_edge = edges.emplace_back(std::move(edge));
    added_edge.update_info.id = &added_edge;
    return added_edge;
}

ExecutingGraph::NewEdges ExecutingGraph::addEdges(Node & node)
{
    IProcessor * from = node.processor();
    NewEdges result;

    /// Backward edges from input ports (input_port -> peer's output_port).
    for (auto & input : from->getInputs())
    {
        if (input.hasUpdateInfo() || !input.isConnected())
            continue;

        const IProcessor * to = &input.getOutputPort().getProcessor();
        Edge edge(nullptr, true, &input, &input.getOutputPort(), &node.post_updated_input_ports);
        auto & added_edge = addEdge(node.back_edges, std::move(edge), node, to);
        input.setUpdateInfo(&added_edge.update_info);
        result.back.push_back(&added_edge);
    }

    /// Direct edges from output ports (output_port -> peer's input_port).
    for (auto & output : from->getOutputs())
    {
        if (output.hasUpdateInfo() || !output.isConnected())
            continue;

        const IProcessor * to = &output.getInputPort().getProcessor();
        Edge edge(nullptr, false, &output.getInputPort(), &output, &node.post_updated_output_ports);
        auto & added_edge = addEdge(node.direct_edges, std::move(edge), node, to);
        output.setUpdateInfo(&added_edge.update_info);
        result.direct.push_back(&added_edge);
    }

    return result;
}

void ExecutingGraph::removeAffectedEdges(Node & node, const UnorderedSetWithMemoryTracking<Node *> & removed_nodes)
{
    auto is_removed_edge = [&](const Edge & edge) { return removed_nodes.contains(edge.to); };
    auto is_removed_id = [&](void * id) { return is_removed_edge(*static_cast<const Edge *>(id)); };

    std::erase_if(node.post_updated_input_ports, is_removed_id);
    std::erase_if(node.post_updated_output_ports, is_removed_id);
    std::erase_if(node.back_edges, is_removed_edge);
    std::erase_if(node.direct_edges, is_removed_edge);
}

ExecutingGraph::UpdateNodeStatus ExecutingGraph::updatePipeline(VectorWithMemoryTracking<Node *> & stack, Node & cur_node)
{
    /// The processor connects its ports to the new processors, and it appends each of them to `update.to_add`
    /// before connecting it. Both the processor and every step that records the new processors in the graph
    /// may throw (each allocates, and an allocation may fail on the memory limit), and a failure halfway leaves
    /// the nodes and edges inconsistent with the ports: the node of a recorded processor, or `cur_node` itself,
    /// is connected to a processor that is not in the graph. The exception cancels the executor, but a thread
    /// that is already expanding another node would still walk every node in `addEdges` and hit that
    /// connection as a logical error. Mark the graph instead, so that later expansions bail out, and keep the
    /// new processors alive because the ports of live nodes point at them.
    IProcessor::PipelineUpdate update;
    try
    {
        cur_node.processor()->updatePipeline(update);
        return updatePipelineImpl(stack, cur_node, update);
    }
    catch (...)
    {
        expansion_failed = true;
        /// The ports of the pipeline's processors point at the new processors, and the pipeline is read after the graph is gone.
        /// `to_add` is not empty only if the processor threw, before `updatePipelineImpl` spliced it into the pipeline.
        std::lock_guard guard(processors_mutex);
        processors->splice(processors->end(), update.to_add);
        throw;
    }
}

ExecutingGraph::UpdateNodeStatus ExecutingGraph::updatePipelineImpl(
    VectorWithMemoryTracking<Node *> & stack, Node & cur_node, IProcessor::PipelineUpdate & update)
{
    IProcessor::CancelReason cancel_reason_if_cancelled = IProcessor::CancelReason::NotCancelled;
    {
        std::lock_guard guard(processors_mutex);

        /// Record new processors in pipeline. Splicing transfers the list nodes without allocating, so every new
        /// processor stays owned by the pipeline even if recording one of them throws.
        const auto first_new = update.to_add.empty() ? processors->end() : update.to_add.begin();
        processors->splice(processors->end(), update.to_add);

        const IProcessor & parent = *cur_node.processor();
        std::shared_ptr<PendingRemovalGroup> parent_group;
        if (auto it = removed_processors.find(*cur_node.processor_iter); it != removed_processors.end())
            parent_group = it->second;

        for (auto it = first_new; it != processors->end(); ++it)
        {
            const auto & new_proc = *it;
            /// Runtime-added processors (lazy reads, external sort, ...) usually have no step,
            /// so `EXPLAIN ANALYZE` would drop their stats. Attribute them to the parent step.
            /// The guard is deliberate: processors that already carry a step keep it.
            /// New `updatePipeline` authors: tag processors of a different step explicitly.
            if (!new_proc->getQueryPlanStep())
                new_proc->inheritQueryPlanStepFromParent(parent, parent.getQueryPlanStepGroup());

            /// Stands in for an allocation failure while a processor is being recorded (see `updatePipeline`).
            fiu_do_on(FailPoints::executing_graph_add_node_fail,
            {
                throw Exception(ErrorCodes::MEMORY_LIMIT_EXCEEDED, "Failpoint {} is triggered", FailPoints::executing_graph_add_node_fail);
            });

            addNode(it).expanded_from = &cur_node;

            /// What a processor pending removal adds is removed with it.
            if (parent_group)
            {
                parent_group->processors.push_back(new_proc);
                parent_group->not_finished.fetch_add(1);
                removed_processors.emplace(new_proc, parent_group);
            }
        }

        /// Record removed processors in pending removal queue
        if (!update.to_remove.empty())
        {
            size_t not_finished = 0;
            for (const auto & removed_proc : update.to_remove)
                if (const auto * node = processors_map.at(removed_proc.get()))
                    if (node->last_processor_status != IProcessor::Status::Finished)
                        ++not_finished;

            auto group = std::make_shared<PendingRemovalGroup>();
            group->not_finished = not_finished;
            group->processors = std::move(update.to_remove);

            for (const auto & removed_proc : group->processors)
                removed_processors.emplace(removed_proc, group);

            /// What the removed processors added is removed with them. A node always follows the node that added it.
            for (const auto & node : nodes)
            {
                if (!node.expanded_from || removed_processors.contains(*node.processor_iter))
                    continue;
                auto it = removed_processors.find(*node.expanded_from->processor_iter);
                if (it == removed_processors.end() || it->second != group)
                    continue;
                removed_processors.emplace(*node.processor_iter, group);
                group->processors.push_back(*node.processor_iter);
                if (node.last_processor_status != IProcessor::Status::Finished)
                    group->not_finished.fetch_add(1);
            }
        }

        /// Propagate cancellation to newly added processors.
        if (cancel_reason != IProcessor::CancelReason::NotCancelled)
        {
            for (auto it = first_new; it != processors->end(); ++it)
                (*it)->cancel(cancel_reason);

            cancel_reason_if_cancelled = cancel_reason;
        }
    }

    /// Updated edges for every node.
    VectorWithMemoryTracking<std::pair<Node *, NewEdges>> added_edges;
    for (auto & node : nodes)
    {
        if (auto new_edges = addEdges(node); !new_edges.empty())
            added_edges.emplace_back(&node, std::move(new_edges));
    }

    /// Record updated ports for each newly added edge for each processor and schedule it for prepare if something changed.
    if (cancel_reason_if_cancelled == IProcessor::CancelReason::NotCancelled || cancel_reason_if_cancelled == IProcessor::CancelReason::PartialResult)
    {
        for (auto & [updated_node, new_edges] : added_edges)
        {
            for (auto * edge : new_edges.back)
                updated_node->updated_input_ports.emplace_back(edge->input_port);

            for (auto * edge : new_edges.direct)
                updated_node->updated_output_ports.emplace_back(edge->output_port);

            if (updated_node->status == ExecutingGraph::ExecStatus::Idle)
            {
                updated_node->status = ExecutingGraph::ExecStatus::Preparing;
                stack.push_back(updated_node);
            }
        }
    }

    /// If PartialResult was requested requested - continue normally
    if (cancel_reason_if_cancelled != IProcessor::CancelReason::NotCancelled && cancel_reason_if_cancelled != IProcessor::CancelReason::PartialResult)
        return UpdateNodeStatus::Cancelled;

    /// Add itself back to be prepared again.
    stack.push_back(&cur_node);

    return UpdateNodeStatus::Done;
}

void ExecutingGraph::removePendingGroup(PendingRemovalGroup & group, Processors & delayed_destruction)
{
    UnorderedSetWithMemoryTracking<Node *> removed_nodes;
    removed_nodes.reserve(group.processors.size());
    for (const auto & removed_proc : group.processors)
        removed_nodes.insert(getNodeToRemove(removed_proc));

    /// The readers of processor profiles run after the execution and see only the processors left in the
    /// pipeline, so the profiles of the removed ones are logged here, and the step profiler gets their time.
    /// It is done first, so that an allocation failure does not change the graph.
    if (profile_processors)
    {
        VectorWithMemoryTracking<ProcessorsProfileLogInfo> profiles;
        profiles.reserve(group.processors.size());
        for (const auto & removed_proc : group.processors)
            profiles.push_back(removed_proc->getProcessorsProfileLogInfo());

        logProcessorProfile(query_context, profiles);
    }

    if (step_profiler)
        step_profiler->addProcessors(group.processors);

    {
        std::lock_guard guard(processors_mutex);

        for (auto * node : removed_nodes)
            removeNode(*node);
    }

    for (const auto & removed_proc : group.processors)
        removed_processors.erase(removed_proc);

    for (auto & node : nodes)
        removeAffectedEdges(node, removed_nodes);

    /// Removed processors can hold the last strong reference to data.
    /// It is too expensive to destroy them under the nodes mutex.
    delayed_destruction.splice(delayed_destruction.end(), group.processors);
}

void ExecutingGraph::removeReadyGroups(Processors & delayed_destruction)
{
    while (auto group = findGroupReadyForRemoval())
        removePendingGroup(*group, delayed_destruction);
}

std::shared_ptr<ExecutingGraph::PendingRemovalGroup> ExecutingGraph::findGroupReadyForRemoval()
{
    for (const auto & [_, group] : removed_processors)
        if (group->not_finished.load() == 0)
            return group;

    return nullptr;
}

void ExecutingGraph::accountFinishedProcessorInGroup(const ProcessorPtr & processor)
{
    auto group_it = removed_processors.find(processor);
    if (group_it == removed_processors.end())
        return;

    group_it->second->not_finished.fetch_sub(1);
}

void ExecutingGraph::initializeExecution(
    Queue & queue, Queue & async_queue, size_t num_threads, ContextPtr query_context_, StepProfiler * step_profiler_)
{
    /// The threads are not started yet.
    multithreaded = num_threads > 1;
    nodes_mutex.init(num_threads);
    query_context = std::move(query_context_);
    step_profiler = step_profiler_;

    StackWithMemoryTracking<Node *> stack;
    UpdateNodeBuffers buffers;

    /// Add childless processors to stack.
    for (auto & node : nodes)
    {
        if (node.direct_edges.empty())
        {
            stack.push(&node);
            /// do not lock mutex, as this function is executed in single thread
            node.status = ExecutingGraph::ExecStatus::Preparing;
        }
    }

    while (!stack.empty())
    {
        Node * node = stack.top();
        stack.pop();

        updateNode(*node, queue, async_queue, buffers, 0);
    }
}

namespace
{

template <typename Container>
void resetBuffer(Container & container)
{
    if (container.capacity() > ExecutingGraph::UpdateNodeBuffers::max_kept_capacity)
        Container().swap(container);
    else
        container.clear();
}

}

void ExecutingGraph::UpdateNodeBuffers::reset()
{
    resetBuffer(updated_edges);
    resetBuffer(updated_processors);
    resetBuffer(pending_expansion);
}

ExecutingGraph::UpdateNodeStatus ExecutingGraph::updateNode(
    Node & initial, Queue & queue, Queue & async_queue, UpdateNodeBuffers & buffers, size_t thread_num)
{
    Processors delayed_destruction;
    auto & updated_edges = buffers.updated_edges;
    auto & updated_processors = buffers.updated_processors;
    auto & pending_expansion = buffers.pending_expansion;

    /// The buffers may be left non-empty by a previous call that exited early or threw.
    buffers.reset();

    auto thread_nodes_mutex = nodes_mutex.forThread(thread_num);
    std::shared_lock read_lock(thread_nodes_mutex);

    /// Traversal starts from the node of the updated processor.
    updated_processors.push_back(&initial);

    while (!updated_processors.empty() || !updated_edges.empty())
    {
        std::optional<std::unique_lock<std::mutex>> stack_top_lock;

        if (updated_processors.empty())
        {
            auto * edge = updated_edges.back();
            updated_edges.pop_back();

            /// Here we have ownership on edge, but node can be concurrently accessed.

            auto & node = *edge->to;

            auto lock = lockStatus(node);

            ExecutingGraph::ExecStatus status = node.status;

            if (status != ExecutingGraph::ExecStatus::Finished)
            {
                if (edge->backward)
                    node.updated_output_ports.push_back(edge->output_port);
                else
                    node.updated_input_ports.push_back(edge->input_port);

                if (status == ExecutingGraph::ExecStatus::Idle)
                {
                    node.status = ExecutingGraph::ExecStatus::Preparing;
                    updated_processors.push_back(edge->to);
                    stack_top_lock = std::move(lock);
                }
                else
                    edge->to->processor()->onUpdatePorts();
            }
        }

        if (!updated_processors.empty())
        {
            Node * current = updated_processors.back();
            updated_processors.pop_back();

            /// In this method we have ownership on node.
            auto & node = *current;

            bool need_update_pipeline = false;

            if (!stack_top_lock)
                stack_top_lock.emplace(lockStatus(node));

            {
                std::unique_lock<std::mutex> lock(std::move(*stack_top_lock));

                auto & processor = *node.processor();
                node.spill_target = nullptr;
                const auto last_status = node.last_processor_status;
                IProcessor::Status status = processor.prepare(node.updated_input_ports, node.updated_output_ports);
                node.last_processor_status = status;
                if (profile_processors)
                {
                    /// NeedData
                    if (last_status != IProcessor::Status::NeedData && status == IProcessor::Status::NeedData)
                    {
                        processor.input_wait_watch.restart();
                    }
                    else if (last_status == IProcessor::Status::NeedData && status != IProcessor::Status::NeedData)
                    {
                        processor.input_wait_elapsed_ns += processor.input_wait_watch.elapsedNanoseconds();
                    }

                    /// PortFull
                    if (last_status != IProcessor::Status::PortFull && status == IProcessor::Status::PortFull)
                    {
                        processor.output_wait_watch.restart();
                    }
                    else if (last_status == IProcessor::Status::PortFull && status != IProcessor::Status::PortFull)
                    {
                        processor.output_wait_elapsed_ns += processor.output_wait_watch.elapsedNanoseconds();
                    }
                }

                node.updated_input_ports.clear();
                node.updated_output_ports.clear();

                switch (*node.last_processor_status)
                {
                    case IProcessor::Status::NeedData:
                    case IProcessor::Status::PortFull:
                    {
                        node.status = ExecutingGraph::ExecStatus::Idle;
                        if (spill_state.memory_reservation)
                        {
                            /// A request may have arrived while this node was owned by normal execution.
                            for (auto * spillable : processor.getSpillables())
                                if (spill_state.scheduleSpill(node, spillable, queue))
                                    break;
                        }
                        break;
                    }
                    case IProcessor::Status::Finished:
                    {
                        node.status = ExecutingGraph::ExecStatus::Finished;
                        if (last_status != IProcessor::Status::Finished)
                            spill_state.unregisterSpillables(node);
                        accountFinishedProcessorInGroup(*node.processor_iter);
                        break;
                    }
                    case IProcessor::Status::Ready:
                    {
                        node.status = ExecutingGraph::ExecStatus::Executing;
                        queue.push(&node);
                        break;
                    }
                    case IProcessor::Status::Async:
                    {
                        node.status = ExecutingGraph::ExecStatus::Executing;
                        async_queue.push(&node);
                        break;
                    }
                    case IProcessor::Status::UpdatePipeline:
                    {
                        need_update_pipeline = true;
                        pending_expansion.push_back(current);
                        break;
                    }
                }

                if (!need_update_pipeline)
                {
                    /// If you wonder why edges are pushed in reverse order,
                    /// it is because updated_edges is a stack, and we prefer to get from stack
                    /// input ports firstly, and then outputs, both in-order.
                    ///
                    /// Actually, there should be no difference in which order we process edges.
                    /// However, some tests are sensitive to it (e.g. something like SELECT 1 UNION ALL 2).
                    /// Let's not break this behaviour so far.

                    for (auto it = node.post_updated_output_ports.rbegin(); it != node.post_updated_output_ports.rend(); ++it)
                    {
                        auto * edge = static_cast<ExecutingGraph::Edge *>(*it);
                        updated_edges.push_back(edge);
                        edge->update_info.trigger();
                    }

                    for (auto it = node.post_updated_input_ports.rbegin(); it != node.post_updated_input_ports.rend(); ++it)
                    {
                        auto * edge = static_cast<ExecutingGraph::Edge *>(*it);
                        updated_edges.push_back(edge);
                        edge->update_info.trigger();
                    }

                    node.post_updated_input_ports.clear();
                    node.post_updated_output_ports.clear();
                }
            }
        }

        if (updated_processors.empty() && updated_edges.empty())
        {
            /// The peek under the shared lock is only a hint.
            const bool has_ready_removal = !removed_processors.empty() && findGroupReadyForRemoval();
            if (pending_expansion.empty() && !has_ready_removal)
                break;

            // We do not need to upgrade lock atomically, so we can safely release shared_lock and acquire unique_lock
            read_lock.unlock();
            {
                std::unique_lock write_lock(nodes_mutex);

                /// An earlier expansion threw halfway (see `updatePipeline`); the graph no longer describes the
                /// ports, and that exception cancels the executor, though possibly not yet. Do not touch the graph.
                if (expansion_failed)
                    return UpdateNodeStatus::Cancelled;

                for (auto * node : pending_expansion)
                {
                    UpdateNodeStatus update_status = updatePipeline(updated_processors, *node);
                    if (update_status != UpdateNodeStatus::Done)
                    {
                        /// updatePipeline has already queued its removals, but this thread is leaving the graph forever.
                        removeReadyGroups(delayed_destruction);
                        return update_status;
                    }
                }
                pending_expansion.clear();

                removeReadyGroups(delayed_destruction);
            }
            read_lock.lock();
        }
    }

    return UpdateNodeStatus::Done;
}

void ExecutingGraph::publishTotalsBeforeExecution(ReadProgressCallback & read_progress_callback)
{
    /// getReadProgress() also drains the read counters, zero only until the first task.
    /// Not only sources: a seal-gated read has an input.
    for (auto & node : nodes)
    {
        if (auto read_progress = node.processor()->getReadProgress())
        {
            const auto & counters = read_progress->counters;
            node.total_rows_approx_before_execution = counters.total_rows_approx;
            node.total_bytes_before_execution = counters.total_bytes;
            read_progress_callback.addTotalsBeforeExecution(
                counters.client_total_rows_approx.value_or(counters.total_rows_approx), counters.total_bytes);
        }
    }

    read_progress_callback.publishTotals();
}

const Processors & ExecutingGraph::getProcessors() const
{
    return *processors;
}

bool ExecutingGraph::isAllFinished() const
{
    for (const auto & node : nodes)
        if (node.status != ExecStatus::Finished)
            return false;

    return true;
}

String ExecutingGraph::dump() const
{
    VectorWithMemoryTracking<std::optional<IProcessor::Status>> statuses;
    statuses.reserve(nodes.size());

    for (const auto & node : nodes)
    {
        WriteBufferFromOwnString buffer;
        buffer << "(" << node.processor()->getNumExecutedJobs() << " jobs)";
        node.processor()->setDescription(buffer.str());

        statuses.emplace_back(node.last_processor_status);
    }

    WriteBufferFromOwnString out;
    printPipeline(*processors, statuses, out);
    out.finalize();

    return out.str();
}

void ExecutingGraph::cancel(IProcessor::CancelReason reason)
{
    std::exception_ptr exception_ptr;

    {
        std::lock_guard guard(processors_mutex);

        if (cancel_reason == IProcessor::CancelReason::NotCancelled)
            cancel_reason = reason;
        else if (cancel_reason == IProcessor::CancelReason::PartialResult && reason != IProcessor::CancelReason::PartialResult)
            cancel_reason = reason;

        for (auto & processor : *processors)
        {
            try
            {
                processor->cancel(cancel_reason);
            }
            catch (...)
            {
                if (!exception_ptr)
                    exception_ptr = std::current_exception();

                /// Log any exception since:
                /// a) they are pretty rare (the only that I know is from
                ///    RemoteQueryExecutor)
                /// b) there can be exception during query execution, and in this
                ///    case, this exception can be ignored (not showed to the user).
                tryLogCurrentException("ExecutingGraph");
            }
        }
    }

    if (exception_ptr)
        std::rethrow_exception(exception_ptr);
}

}

}
