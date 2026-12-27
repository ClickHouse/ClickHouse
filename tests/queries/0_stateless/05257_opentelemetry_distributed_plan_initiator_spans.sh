#!/usr/bin/env bash
# Tags: no-fasttest, no-old-analyzer, distributed
# no-fasttest: the remote distributed plan needs the stateless worker configuration.
# no-old-analyzer: make_distributed_plan requires the analyzer.
#
# A distributed plan query (make_distributed_plan = 1) is a DAG of stages, each split into tasks.
# On the initiator, the execution of the plan is one span with the shape of the DAG in its
# attributes, and every stage is a span under it, from its start to the end of its last task:
#
#   query (initiator)
#   └── DistributedPlanExecutor::execute      clickhouse.distributed.{query_id,stages,tasks,stage_dependencies,...}
#       ├── DistributedPlanStage::execute     clickhouse.distributed.{stage,depends_on,tasks}, clickhouse.exchange.kind
#       │   └── (local tasks of the stage)
#       ├── StatelessWorkerClient::sendTaskBatch (for remote tasks, possibly from several stages)
#       ├── DistributedPlanStage::execute
#       └── ...
#
# The execution span ends OK with the last stage and ERROR with a task failure or a timeout; a stage that
# did not finish is left UNSET. Only lower bounds are asserted: the number of stages and tasks is an
# implementation detail of the planner.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

${CLICKHOUSE_CLIENT} -q "drop table if exists t_dp_otel_dag"
${CLICKHOUSE_CLIENT} -q "create table t_dp_otel_dag (x UInt64) engine = MergeTree order by tuple()"
${CLICKHOUSE_CLIENT} -q "insert into t_dp_otel_dag select number % 10 from numbers(10000)"

# $1 - execute_locally, $2 - query id, $3 - trace id, $4 - the query, without settings, $5... - extra client arguments.
# The test profile sets a global max_rows_to_group_by; distributed aggregation cannot enforce it
# once the aggregation is split per bucket and refuses the plan, so it is pinned to 0.
function run_traced_query
{
    local _execute_locally="$1"
    local _query_id="$2"
    local _trace_id="$3"
    local _query="$4"
    ${CLICKHOUSE_CLIENT} "${@:5}" \
        --opentelemetry-traceparent "00-$_trace_id-0000000000000073-01" \
        --query_id "$_query_id" \
        -q "$_query
            settings make_distributed_plan = 1, enable_parallel_replicas = 0,
                distributed_plan_execute_locally = $_execute_locally,
                distributed_plan_fallback_to_local_execution = 0,
                distributed_plan_default_shuffle_join_bucket_count = 2,
                distributed_plan_default_reader_bucket_count = 2,
                distributed_plan_max_rows_to_broadcast = 0, max_rows_to_group_by = 0" 2>/dev/null
}

# $1 - execute_locally, $2 - query id, $3 - trace id, $4 - the expression to aggregate, $5... - extra client arguments.
function run_query
{
    run_traced_query "$1" "$2" "$3" "select x, count($4) from t_dp_otel_dag group by x format Null" "${@:5}"
}

# 1 if an execution or stage span of the trace ends after the initiator's `query` span, which contains them,
# 0 if none does, -1 while the `query` span is not flushed yet. They end when the execution stops, not when
# the pipeline is destroyed, so it is 0.
function spans_ending_after_query_span
{
    local _trace_id="$1"
    local _query_id="$2"
    ${CLICKHOUSE_CLIENT} -q "
        with UUIDNumToString(toFixedString(unhex('$_trace_id'), 16)) as t,
            operation_name = 'query' and attribute['clickhouse.query_id'] = '$_query_id' as is_query_span
        select if(countIf(is_query_span) = 0, -1,
            toInt8(maxIf(finish_time_us, operation_name in ('DistributedPlanExecutor::execute', 'DistributedPlanStage::execute'))
                > maxIf(finish_time_us, is_query_span)))
        from system.opentelemetry_span_log
        where finish_date >= yesterday() and trace_id = t"
}

# The span ids of the `DistributedPlanExecutor::execute` spans of the trace, as a comma-separated
# list for an IN clause; `0` when there is none yet. Fetched separately: a scalar subquery would be
# evaluated differently in the distributed-plan test configuration.
function execution_span_ids
{
    local _trace_id="$1"
    local _ids
    _ids=$(${CLICKHOUSE_CLIENT} -q "
        with UUIDNumToString(toFixedString(unhex('$_trace_id'), 16)) as t
        select arrayStringConcat(groupArray(toString(span_id)), ', ')
        from system.opentelemetry_span_log
        where finish_date >= yesterday() and trace_id = t and operation_name = 'DistributedPlanExecutor::execute'")
    echo "${_ids:-0}"
}

# The spans of one trace, in the order asserted below:
# 1. `DistributedPlanExecutor::execute` spans with the DAG attributes and the given status;
# 2. `DistributedPlanStage::execute` spans with the stage attributes and one of the given statuses,
#    ending no earlier than they start, whose parent is an execution span;
# 3. `DistributedPlanStage::execute` spans of the trace that lack any of the above.
function span_counts_query
{
    local _trace_id="$1"
    local _query_id="$2"
    local _execute_locally="$3"
    local _execution_status="$4"
    local _stage_statuses="$5"
    echo "
        with UUIDNumToString(toFixedString(unhex('$_trace_id'), 16)) as t,
            operation_name = 'DistributedPlanStage::execute' and kind = 'INTERNAL'
                and attribute['clickhouse.distributed.stage'] != ''
                and toUInt64OrZero(attribute['clickhouse.distributed.tasks']) >= 1
                and attribute['clickhouse.initial_query_id'] = '$_query_id'
                and mapContains(attribute, 'clickhouse.distributed.depends_on')
                and mapContains(attribute, 'clickhouse.exchange.kind')
                and status_code in ($_stage_statuses)
                and finish_time_us >= start_time_us
                and parent_span_id in ($(execution_span_ids "$_trace_id")) as good_stage
        select
            countIf(operation_name = 'DistributedPlanExecutor::execute' and kind = 'INTERNAL'
                and attribute['clickhouse.distributed.query_id'] != ''
                and attribute['clickhouse.initial_query_id'] = '$_query_id'
                and toUInt64OrZero(attribute['clickhouse.distributed.stages']) >= 1
                and toUInt64OrZero(attribute['clickhouse.distributed.tasks']) >= 1
                and attribute['clickhouse.distributed.stage_dependencies'] like '[%'
                and attribute['clickhouse.distributed.final_result_stream'] != ''
                and attribute['clickhouse.distributed.execute_locally'] = '$_execute_locally'
                and status_code = '$_execution_status'),
            countIf(good_stage),
            countIf(operation_name = 'DistributedPlanStage::execute' and not good_stage)
        from system.opentelemetry_span_log
        where finish_date >= yesterday() and trace_id = t
    "
}

# Every `DistributedPlanExecutor::execute` span of the trace must reach the initiator's `query` span
# through the parent_span_id chain. The depth of the chain depends on the thread pool, so the links
# are fetched once and walked here (a recursive CTE has no plan serialization, which breaks the
# distributed-plan test configuration). Spans are flushed by independent background threads, so a
# missing ancestor is a not-yet-flushed one; the caller retries.
function check_execution_spans_under_initiator
{
    local _trace_id="$1"
    local _query_id="$2"
    local _edges
    _edges=$(${CLICKHOUSE_CLIENT} -q "
        with UUIDNumToString(toFixedString(unhex('$_trace_id'), 16)) as t
        select span_id, parent_span_id,
            operation_name = 'query' and attribute['clickhouse.query_id'] = '$_query_id',
            operation_name = 'DistributedPlanExecutor::execute'
        from system.opentelemetry_span_log
        where finish_date >= yesterday() and trace_id = t")
    [[ -z "$_edges" ]] && return 1

    local -A _parent=()
    local _initiator_span="" _execution_spans=()
    local _s _p _is_initiator _is_execution
    while read -r _s _p _is_initiator _is_execution; do
        _parent[$_s]=$_p
        [[ "$_is_initiator" == 1 ]] && _initiator_span=$_s
        [[ "$_is_execution" == 1 ]] && _execution_spans+=("$_s")
    done <<< "$_edges"
    [[ -z "$_initiator_span" || ${#_execution_spans[@]} -eq 0 ]] && return 1

    local _cur _step _reached
    for _cur in "${_execution_spans[@]}"; do
        _reached=0
        for _step in {1..64}; do
            _cur=${_parent[$_cur]:-0}
            [[ "$_cur" == "0" ]] && break
            if [[ "$_cur" == "$_initiator_span" ]]; then
                _reached=1
                break
            fi
        done
        [[ $_reached -eq 1 ]] || return 1
    done
    return 0
}

# The number of `DistributedPlanTask::execute` spans of the trace that end after the stage span they belong to.
# A stage span ends at the end of its last task, so it is 0. Without any task span under a stage span, it says so. The task spans are reached from their stage span
# through the parent_span_id chain, whose depth depends on the thread pool, so the links are walked here.
function tasks_ending_after_their_stage
{
    local _trace_id="$1"
    ${CLICKHOUSE_CLIENT} -q "
        with UUIDNumToString(toFixedString(unhex('$_trace_id'), 16)) as t
        select span_id, parent_span_id, operation_name, finish_time_us
        from system.opentelemetry_span_log
        where finish_date >= yesterday() and trace_id = t" \
    | awk -F'\t' '
        { parent[$1] = $2; operation[$1] = $3; finish[$1] = $4 }
        END {
            late = 0
            linked = 0
            for (span in operation)
            {
                if (operation[span] != "DistributedPlanTask::execute")
                    continue
                cur = span
                for (step = 0; step < 64 && cur in parent; ++step)
                {
                    cur = parent[cur]
                    if (operation[cur] == "DistributedPlanStage::execute")
                    {
                        ++linked
                        if (finish[span] + 0 > finish[cur] + 0)
                            ++late
                        break
                    }
                }
            }
            if (linked == 0)
                print "no task span under a stage span"
            else
                print late
        }'
}

# $1 - execute_locally, $2 - the expression to aggregate, $3 - expected status of the execution span,
# $4 - allowed statuses of the stage spans, $5 - expected minimum counts (see span_counts_query),
# $6 - label for the output, $7 - 1 to check the end of the stage spans against their in-process tasks, $8... - extra client arguments.
function run_check
{
    local _execute_locally="$1"
    local _expression="$2"
    local _execution_status="$3"
    local _stage_statuses="$4"
    local _expected
    read -ra _expected <<< "$5"
    local _label="$6"
    local _check_stage_ends="${7:-0}"

    local _query_id="$CLICKHOUSE_TEST_UNIQUE_NAME-${_label// /_}"
    local _trace_id
    _trace_id=$(${CLICKHOUSE_CLIENT} -q "select lower(hex(generateUUIDv4()))")
    run_query "$_execute_locally" "$_query_id" "$_trace_id" "$_expression" "${@:8}"

    local _counts=()
    local _counts_ok=0 _chain_ok=0
    for _retry in {1..30}; do
        ${CLICKHOUSE_CLIENT} -q "system flush logs opentelemetry_span_log"
        read -ra _counts <<< "$(${CLICKHOUSE_CLIENT} -q "$(span_counts_query "$_trace_id" "$_query_id" "$_execute_locally" "$_execution_status" "$_stage_statuses")" | tr '\t' ' ')"
        _counts_ok=1
        for _i in "${!_expected[@]}"; do
            [[ "${_counts[$_i]:-0}" -ge "${_expected[$_i]}" ]] || _counts_ok=0
        done
        if [[ $_counts_ok -eq 1 ]] && check_execution_spans_under_initiator "$_trace_id" "$_query_id"; then
            _chain_ok=1
            break
        fi
        sleep 1
    done

    if [[ $_counts_ok -eq 1 ]]; then
        echo "$_label: execution and stage spans: OK"
    else
        echo "$_label: execution and stage spans: FAIL, counts: ${_counts[*]}, expected at least: ${_expected[*]}"
    fi
    if [[ $_chain_ok -eq 1 ]]; then
        echo "$_label: execution spans descend from the initiator query span: OK"
    else
        echo "$_label: execution spans descend from the initiator query span: FAIL"
    fi
    # Every stage span of the trace must be a well-formed child of the execution span: exact.
    echo "$_label: stage spans outside the execution span: ${_counts[2]:-?}"
    echo "$_label: spans ending after the query span: $(spans_ending_after_query_span "$_trace_id" "$_query_id")"
    if [[ $_check_stage_ends -eq 1 ]]; then
        echo "$_label: task spans ending after their stage span: $(tasks_ending_after_their_stage "$_trace_id")"
    fi
}

run_check 0 "" "OK" "'OK'" "1 1" "stateless workers"
# In-process tasks are children of their stage span, so the end of a stage is checked against them.
run_check 1 "" "OK" "'OK'" "1 1" "local execution" 1
# A task fails: the execution span records the failure. The stages that finished before it are OK,
# the others are left UNSET: the failure is on the execution span, not on a stage.
run_check 0 "throwIf(x = 5, 'injected task failure')" "ERROR" "'OK', 'UNSET'" "1 1" "failing task"
# The query stops on its time limit while every stage still waits for the first one: no stage finished.
run_check 1 "sleep(3)" "ERROR" "'UNSET'" "1 1" "timeout" 0 --max_execution_time 2.5
run_check 0 "x" "OK" "'OK'" "1 1" "secondary query" 0 --query_kind secondary_query

# The last stage fails after `stage_0` has finished, while nobody looked at `stage_0` yet: its span is still OK,
# ending with its last task.
# $1 - execute_locally, $2 - label for the output.
function check_stage_finished_before_failure
{
    local _execute_locally="$1"
    local _label="$2"
    local _query_id="$CLICKHOUSE_TEST_UNIQUE_NAME-${_label// /_}"
    local _trace_id
    _trace_id=$(${CLICKHOUSE_CLIENT} -q "select lower(hex(generateUUIDv4()))")
    run_traced_query "$_execute_locally" "$_query_id" "$_trace_id" \
        "select throwIf(sum(x) > sleepEachRow(0.5), 'injected failure of the last stage') from t_dp_otel_dag format Null"

    local _status="" _late=""
    for _retry in {1..30}; do
        ${CLICKHOUSE_CLIENT} -q "system flush logs opentelemetry_span_log"
        _status=$(${CLICKHOUSE_CLIENT} -q "
            with UUIDNumToString(toFixedString(unhex('$_trace_id'), 16)) as t
            select status_code from system.opentelemetry_span_log
            where finish_date >= yesterday() and trace_id = t
                and operation_name = 'DistributedPlanStage::execute' and attribute['clickhouse.distributed.stage'] = 'stage_0'")
        _late=$(spans_ending_after_query_span "$_trace_id" "$_query_id")
        [[ -n "$_status" && "$_late" != "-1" ]] && break
        sleep 1
    done
    echo "$_label: stage_0: ${_status:-missing}"
    echo "$_label: spans ending after the query span: $_late"
}

check_stage_finished_before_failure 0 "failing last stage"
check_stage_finished_before_failure 1 "failing last stage, local execution"

# The result is complete after its first block, so the pipeline finishes while the tasks still run and the
# source of the plan has not reached the end of the execution, and the executor is destroyed only with the
# pipeline: the spans must still end before the `query` span. The table is large enough for the tasks to
# outlive the first block.
# $1 - execute_locally, $2 - label for the output.
function check_result_overflow_break
{
    local _execute_locally="$1"
    local _label="$2"
    local _query_id="$CLICKHOUSE_TEST_UNIQUE_NAME-${_label// /_}"
    local _trace_id
    _trace_id=$(${CLICKHOUSE_CLIENT} -q "select lower(hex(generateUUIDv4()))")
    run_traced_query "$_execute_locally" "$_query_id" "$_trace_id" "select x from t_dp_otel_break format Null" \
        --max_block_size 100 --max_result_rows 1 --result_overflow_mode break

    local _late=""
    for _retry in {1..30}; do
        ${CLICKHOUSE_CLIENT} -q "system flush logs opentelemetry_span_log"
        _late=$(spans_ending_after_query_span "$_trace_id" "$_query_id")
        [[ "$_late" != "-1" && "$(execution_span_ids "$_trace_id")" != "0" ]] && break
        sleep 1
    done
    echo "$_label: spans ending after the query span: $_late"
}

${CLICKHOUSE_CLIENT} -q "drop table if exists t_dp_otel_break"
${CLICKHOUSE_CLIENT} -q "create table t_dp_otel_break (x UInt64) engine = MergeTree order by tuple()"
${CLICKHOUSE_CLIENT} -q "insert into t_dp_otel_break select number from numbers(1000000)"
check_result_overflow_break 1 "result overflow break, local execution"
${CLICKHOUSE_CLIENT} -q "drop table t_dp_otel_break"

${CLICKHOUSE_CLIENT} -q "drop table t_dp_otel_dag"
