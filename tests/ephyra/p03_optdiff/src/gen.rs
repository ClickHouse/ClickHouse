//! Schema + data + query generator for the optimizer-toggle differential (valid and deterministic by
//! construction), renderer and shrinker.
//!
//! Determinism rules (each exists because two correct plans could otherwise legitimately differ):
//! - LIMIT / LIMIT BY / row-sensitive window functions (row_number, lagInFrame, leadInFrame, first_value,
//!   last_value, ROWS frames) only appear with an ORDER BY over every column of the row they act on, so
//!   ties are identical rows. The top-level ORDER BY covers every output column.
//! - Float64 values are multiples of 1/4 with a small magnitude, and float expressions use only + and -,
//!   so every sum is exact in any order. avg is a single division of exact values. No NaN, no -0.0.
//! - No `any`, `anyLast`, `groupArray` without `arraySort`, `topK`, `median`/`quantile` (sampling),
//!   argMin/argMax only with a tie-breaking tuple, no `rand`/`now`, no SEMI/ANTI right-side columns,
//!   no ANY/ASOF/PASTE joins.
//! - No throwing runtime expressions (no division by a column, no casts from strings).

use ephyra::Source;
use std::ops::ControlFlow;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ty {
    I,
    S,
    F,
    B,
    A,
    D,
}
use Ty::*;

impl Ty {
    fn simple(self) -> &'static str {
        match self {
            I => "0",
            S => "''",
            F => "0.",
            B => "1",
            A => "CAST([] AS Array(Int32))",
            D => "toDate('2026-01-01')",
        }
    }
    fn null(self) -> &'static str {
        match self {
            I => "CAST(NULL AS Nullable(Int32))",
            S => "CAST(NULL AS Nullable(String))",
            F => "CAST(NULL AS Nullable(Float64))",
            B => "CAST(NULL AS Nullable(UInt8))",
            A => "CAST([] AS Array(Int32))",
            D => "CAST(NULL AS Nullable(Date))",
        }
    }
}

/// column storage types
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CT {
    Int32,
    Int64,
    UInt8,
    NInt32,
    Str,
    LcStr,
    NStr,
    F64,
    NF64,
    ArrI,
    Date,
    NDate,
}

impl CT {
    pub fn sql(self) -> &'static str {
        match self {
            CT::Int32 => "Int32",
            CT::Int64 => "Int64",
            CT::UInt8 => "UInt8",
            CT::NInt32 => "Nullable(Int32)",
            CT::Str => "String",
            CT::LcStr => "LowCardinality(String)",
            CT::NStr => "Nullable(String)",
            CT::F64 => "Float64",
            CT::NF64 => "Nullable(Float64)",
            CT::ArrI => "Array(Int32)",
            CT::Date => "Date",
            CT::NDate => "Nullable(Date)",
        }
    }
    pub fn ty(self) -> Ty {
        match self {
            CT::Int32 | CT::Int64 | CT::UInt8 | CT::NInt32 => I,
            CT::Str | CT::LcStr | CT::NStr => S,
            CT::F64 | CT::NF64 => F,
            CT::ArrI => A,
            CT::Date | CT::NDate => D,
        }
    }
    fn nullable(self) -> bool {
        matches!(self, CT::NInt32 | CT::NStr | CT::NF64 | CT::NDate)
    }
}

#[derive(Clone, Debug)]
pub enum Engine {
    Memory,
    Log,
    /// sorting key column indexes, partition key column, index_granularity
    MT { order: Vec<usize>, part: Option<usize>, gran: u32, wide: bool },
    /// ReplacingMergeTree, always read with FINAL (reads without FINAL change when a merge runs)
    RMT { order: Vec<usize> },
}

#[derive(Clone, Debug)]
pub enum Fill {
    Rows(Vec<Vec<String>>),
    /// INSERT ... SELECT <exprs of number> FROM numbers(n)
    Range(u32, Vec<String>),
}

#[derive(Clone, Debug)]
pub struct Table {
    pub name: String,
    pub cols: Vec<CT>,
    pub engine: Engine,
    /// one INSERT (part) each
    pub fills: Vec<Fill>,
    /// projection definition body, e.g. `SELECT c1, sum(c0) GROUP BY c1`
    pub proj: Option<String>,
    /// skip index: column, type
    pub skip: Option<(usize, &'static str)>,
    /// statements after the fills (lightweight DELETE)
    pub post: Vec<String>,
    /// c0 is a unique Int64 row id (ORDER BY a1.c0 is a total order)
    pub id: bool,
}

// ---------------------------------------------------------------- expressions

#[derive(Clone, Debug)]
pub enum K {
    Lit(String),
    Col(String),
    /// template with $0.. placeholders
    Op(String, Vec<E>),
    Agg(String, Vec<E>),
    /// window function: template, args, OVER clause (already rendered, it only references columns)
    Win(String, Vec<E>, String),
    /// subquery expression: template with $q for the subquery and $0.. for args
    Sub(String, Vec<E>, Box<Query>),
}

#[derive(Clone, Debug)]
pub struct E {
    pub ty: Ty,
    pub k: K,
}

fn e(ty: Ty, k: K) -> E {
    E { ty, k }
}
fn op(ty: Ty, t: &str, args: Vec<E>) -> E {
    e(ty, K::Op(t.to_string(), args))
}

// ---------------------------------------------------------------- queries

#[derive(Clone, Debug)]
pub enum Src {
    Table(String),
    /// remote('127.0.0.{1,2}:<tcp>', p03.<t>): every row twice
    Remote(String),
    Sub(Box<Query>),
}

#[derive(Clone, Debug)]
pub struct FromItem {
    pub src: Src,
    pub alias: String,
    /// "" for the first item, else the join keyword ("INNER JOIN", "CROSS JOIN", ...)
    pub join: &'static str,
    pub on: Option<E>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum GroupMod {
    None,
    Totals,
    Rollup,
    Cube,
    RollupTotals,
    /// GROUPING SETS: each set is a list of indexes into the group keys
    Sets(Vec<Vec<usize>>),
}

#[derive(Clone, Debug)]
pub struct Select {
    pub distinct: bool,
    pub items: Vec<E>,
    pub from: Vec<FromItem>,
    /// ARRAY JOIN <expr> AS <alias> (left?)
    pub array_join: Option<(E, String, bool)>,
    pub where_: Option<E>,
    pub group: Vec<E>,
    pub group_mod: GroupMod,
    pub having: Option<E>,
    /// QUALIFY over a window output
    pub qualify: Option<E>,
    /// render WHERE as PREWHERE (single MergeTree source)
    pub prewhere: bool,
}

#[derive(Clone, Debug)]
pub enum Body {
    Sel(Box<Select>),
    Set(&'static str, Box<Body>, Box<Body>),
}

#[derive(Clone, Debug)]
pub struct Order {
    /// one direction per output column (all of them)
    pub dirs: Vec<&'static str>,
    pub limit: Option<(u32, u32)>,
    /// LIMIT n BY first output column
    pub limit_by: Option<u32>,
    /// ORDER BY a unique row id instead of the outputs (single-table SELECT over an id table)
    pub key: Option<String>,
    /// LIMIT n WITH TIES (ties are identical rows, or none with a unique key)
    pub ties: bool,
}

#[derive(Clone, Debug)]
pub struct Query {
    pub ctes: Vec<(String, Query)>,
    pub body: Body,
    pub order: Option<Order>,
}

// ---------------------------------------------------------------- variants

/// Settings that must not change results. (name, non-default values). Sources: `system.settings`
/// descriptions of optimization settings; each is a pure optimization / execution strategy switch.
pub const SETTINGS: &[(&str, &[&str])] = &[
    // query plan optimizations
    ("query_plan_enable_optimizations", &["0"]),
    ("query_plan_filter_push_down", &["0"]),
    ("query_plan_optimize_lazy_materialization", &["0"]),
    ("query_plan_join_swap_table", &["true", "false"]),
    ("query_plan_merge_expressions", &["0"]),
    ("query_plan_merge_filters", &["0"]),
    ("query_plan_remove_redundant_sorting", &["0"]),
    ("query_plan_remove_redundant_distinct", &["0"]),
    ("query_plan_reuse_storage_ordering_for_window_functions", &["0"]),
    ("query_plan_push_down_limit", &["0"]),
    ("query_plan_split_filter", &["0"]),
    ("query_plan_lift_up_array_join", &["0"]),
    ("query_plan_lift_up_union", &["0"]),
    ("query_plan_execute_functions_after_sorting", &["0"]),
    ("query_plan_read_in_order", &["0"]),
    ("query_plan_aggregation_in_order", &["0"]),
    ("query_plan_optimize_prewhere", &["0"]),
    ("query_plan_optimize_primary_key", &["0"]),
    ("query_plan_convert_outer_join_to_inner_join", &["0"]),
    ("query_plan_convert_outer_join_to_inner_join_transitively", &["0"]),
    // query_plan_convert_join_to_in: documented "May cause wrong results with non-ANY JOINs" (Settings.cpp)
    ("query_plan_convert_any_join_to_semi_or_anti_join", &["0"]),
    ("query_plan_merge_filter_into_join_condition", &["0"]),
    ("query_plan_merge_expression_into_join", &["0"]),
    ("query_plan_push_down_expressions_below_window", &["0"]),
    ("query_plan_propagate_predicate_across_join", &["0"]),
    ("query_plan_remove_unused_columns", &["0"]),
    ("query_plan_remove_unused_joins", &["0"]),
    ("query_plan_replace_always_true_filter", &["0"]),
    ("query_plan_top_k_through_join", &["0"]),
    ("query_plan_top_k_through_array_join", &["0"]),
    ("query_plan_fuse_filter_into_array_join", &["0"]),
    ("query_plan_lower_array_join_function", &["0"]),
    ("query_plan_push_limit_by_into_sort", &["0"]),
    ("query_plan_filter_push_down_below_limit_by", &["0"]),
    ("query_plan_push_down_limit_below_limit_by", &["0"]),
    ("query_plan_aggregation_having_prefilter", &["0"]),
    ("query_plan_aggregation_bucket_top_k", &["0"]),
    ("query_plan_short_circuit_constant_false_join", &["0"]),
    ("query_plan_join_order_use_interesting_orders", &["0"]),
    ("query_plan_optimize_join_order_randomize", &["1"]),
    ("query_plan_lazy_materialization_for_join", &["0"]),
    ("query_plan_use_new_logical_join_step", &["0"]),
    ("query_plan_enable_multithreading_after_window_functions", &["0"]),
    ("query_plan_push_down_volume_reducing_functions", &["0"]),
    ("query_plan_remove_unused_subcolumns", &["0"]),
    ("query_plan_join_multiway_merge", &["1"]),
    ("query_plan_max_limit_for_lazy_materialization", &["0"]),
    // AST/analyzer passes
    ("optimize_read_in_order", &["0"]),
    ("optimize_read_in_window_order", &["0"]),
    ("optimize_aggregation_in_order", &["1"]),
    ("optimize_distinct_in_order", &["0"]),
    ("optimize_move_to_prewhere", &["0"]),
    ("optimize_functions_to_subcolumns", &["0"]),
    ("optimize_syntax_fuse_functions", &["0"]),
    ("optimize_rewrite_sum_if_to_count_if", &["0"]),
    ("optimize_injective_functions_in_group_by", &["0"]),
    ("optimize_group_by_function_keys", &["0"]),
    ("optimize_group_by_constant_keys", &["0"]),
    ("optimize_trivial_count_query", &["0"]),
    ("optimize_trivial_min_max_query", &["0"]),
    ("optimize_trivial_group_by_limit_query", &["0"]),
    ("optimize_use_projections", &["0"]),
    ("optimize_use_implicit_projections", &["0"]),
    ("optimize_use_projection_filtering", &["0"]),
    ("optimize_aggregators_of_group_by_keys", &["0"]),
    ("optimize_and_compare_chain", &["0"]),
    ("optimize_arithmetic_operations_in_aggregate_functions", &["0"]),
    ("optimize_constant_columns_after_filter", &["0"]),
    ("optimize_empty_string_comparisons", &["0"]),
    ("optimize_extract_common_expressions", &["0"]),
    ("optimize_if_chain_to_multiif", &["1"]),
    ("optimize_multiif_to_if", &["0"]),
    ("optimize_injective_functions_inside_uniq", &["0"]),
    ("optimize_limit_by_function_keys", &["0"]),
    ("optimize_limit_by_in_order", &["0"]),
    ("optimize_injective_functions_in_limit_by", &["0"]),
    ("optimize_normalize_count_variants", &["0"]),
    ("optimize_or_like_chain", &["0"]),
    ("optimize_redundant_comparisons", &["0"]),
    ("optimize_redundant_distinct_in_aggregate_functions", &["0"]),
    ("optimize_redundant_functions_in_order_by", &["0"]),
    ("optimize_rewrite_aggregate_function_or_null", &["0"]),
    ("optimize_rewrite_aggregate_function_with_if", &["0"]),
    ("optimize_rewrite_array_exists_to_has", &["0"]),
    ("optimize_rewrite_array_filter_length_to_array_count", &["0"]),
    ("optimize_rewrite_has_to_in", &["0"]),
    ("optimize_rewrite_like_perfect_affix", &["0"]),
    ("optimize_rewrite_regexp_functions", &["0"]),
    ("optimize_sorting_by_input_stream_properties", &["0"]),
    ("optimize_truncate_order_by_after_group_by_keys", &["0"]),
    ("optimize_uniq_to_count", &["0"]),
    ("optimize_uniq_exact_radix_partitioning", &["0"]),
    ("optimize_prewhere_after_pushdown", &["1"]),
    ("optimize_time_filter_with_preimage", &["0"]),
    ("optimize_trivial_count_with_sparsity_filter", &["0"]),
    ("optimize_skip_merged_partitions", &["1"]),
    ("optimize_min_equality_disjunction_chain_length", &["1"]),
    ("optimize_min_inequality_conjunction_chain_length", &["1"]),
    ("optimize_or_like_chain_min_patterns", &["1"]),
    ("count_distinct_optimization", &["1"]),
    // analyzer and enable_* switches
    ("enable_analyzer", &["0"]),
    ("enable_early_constant_folding", &["0"]),
    ("enable_adaptive_aggregator", &["0"]),
    ("enable_fixed_and_packed_string_keys_in_aggregation", &["0"]),
    ("enable_packed_string_keys_in_aggregation", &["0"]),
    ("enable_group_by_top_k_optimization", &["0"]),
    ("enable_group_by_top_k_dynamic_filtering", &["0"]),
    ("enable_hash_join_row_store", &["0"]),
    ("enable_identifier_resolve_cache", &["0"]),
    ("enable_join_fixed_hash_table_conversion", &["0"]),
    ("enable_join_key_only_hash_tables", &["0"]),
    ("enable_join_runtime_filters", &["0"]),
    ("enable_join_transitive_predicates", &["0"]),
    ("enable_lazy_columns_replication", &["0"]),
    ("enable_multiple_prewhere_read_steps", &["0"]),
    ("enable_packed_string_keys_in_hash_join", &["0"]),
    ("enable_parallel_single_level_merge", &["0"]),
    ("enable_producing_buckets_out_of_order_in_aggregation", &["0"]),
    ("enable_scalar_subquery_optimization", &["0"]),
    ("enable_software_prefetch_in_aggregation", &["0"]),
    ("enable_software_prefetch_in_join", &["0"]),
    ("enable_memory_bound_merging_of_aggregation_results", &["0"]),
    ("enable_robin_hood_hash_for_joins", &["1"]),
    ("enable_function_early_short_circuit", &["1"]),
    ("enable_add_distinct_to_in_subqueries", &["1"]),
    ("enable_optimize_predicate_expression_to_final_subquery", &["0"]),
    ("enable_materialized_cte", &["1"]),
    ("enable_join_seal_gated_reading", &["1"]),
    // use_* / allow_*
    ("use_query_condition_cache", &["0"]),
    ("use_skip_indexes", &["0"]),
    ("use_primary_key", &["0"]),
    ("use_statistics", &["0"]),
    ("use_hash_table_stats_for_join_reordering", &["0"]),
    ("use_top_k_dynamic_filtering", &["0"]),
    ("use_top_k_dynamic_filtering_for_variable_length_types", &["1"]),
    ("use_skip_indexes_for_top_k", &["0"]),
    ("use_index_for_in_with_subqueries", &["0"]),
    ("use_join_disjunctions_push_down", &["0"]),
    ("use_skip_indexes_for_disjunctions", &["0"]),
    ("use_skip_indexes_on_data_read", &["0"]),
    ("use_constant_folding_in_index_analysis", &["1"]),
    ("use_uncompressed_cache", &["1"]),
    ("use_partition_minmax_for_primary_key_pruning", &["0"]),
    ("allow_aggregate_partitions_independently", &["0"]),
    ("allow_distinct_partitions_independently", &["0"]),
    ("allow_limit_by_partitions_independently", &["0"]),
    ("allow_window_partitions_independently", &["0"]),
    ("allow_creating_set_partitions_independently", &["0"]),
    ("allow_execute_multiif_columnar", &["0"]),
    ("allow_reorder_prewhere_conditions", &["0"]),
    ("allow_parallel_distinct", &["0"]),
    ("allow_preliminary_distinct_abandoning", &["0"]),
    ("allow_key_condition_coalesce_rewrite", &["0"]),
    ("allow_push_predicate_when_subquery_contains_with", &["0"]),
    ("allow_general_join_planning", &["0"]),
    ("allow_block_nested_loop_join", &["0"]),
    ("allow_experimental_join_right_table_sorting", &["1"]),
    // execution strategy
    ("max_threads", &["1", "8"]),
    ("max_block_size", &["1", "7", "128"]),
    ("group_by_two_level_threshold", &["1"]),
    ("group_by_two_level_threshold_bytes", &["1"]),
    ("join_algorithm", &["hash", "parallel_hash", "partial_merge", "grace_hash", "full_sorting_merge", "auto", "prefer_partial_merge"]),
    ("max_bytes_before_external_group_by", &["1"]),
    ("max_bytes_before_external_sort", &["1"]),
    ("min_count_to_compile_expression", &["0"]),
    ("min_count_to_compile_aggregate_expression", &["0"]),
    ("min_count_to_compile_sort_description", &["0"]),
    ("compile_expressions", &["0"]),
    ("read_in_order_two_level_merge_threshold", &["0"]),
    ("max_streams_to_max_threads_ratio", &["8"]),
    ("merge_tree_min_rows_for_concurrent_read", &["1"]),
    ("distributed_aggregation_memory_efficient", &["0"]),
    ("prefer_localhost_replica", &["0"]),
    ("parallel_hash_join_threshold", &["0"]),
    ("correlated_subqueries_default_join_kind", &["left"]),
    ("correlated_subqueries_substitute_equivalent_expressions", &["0"]),
    ("grace_hash_join_initial_buckets", &["4"]),
    ("max_rows_in_set_to_optimize_join", &["1"]),
    // round 4
    ("enable_cascades_optimizer", &["1"]),
    ("query_plan_optimize_lazy_final", &["1"]),
    ("enable_vertical_final", &["0"]),
    ("optimize_move_to_prewhere_if_final", &["0"]),
    ("split_parts_ranges_into_intersecting_and_non_intersecting_final", &["0"]),
    ("split_intersecting_parts_ranges_into_layers_final", &["0"]),
    // a bundle: `value;k=v;...` sets several settings (cluster one_shard_two_replicas = one shard, two replicas = this server, see srv.sh)
    ("enable_parallel_replicas", &["1;cluster_for_parallel_replicas=one_shard_two_replicas;parallel_replicas_for_non_replicated_merge_tree=1;max_parallel_replicas=2"]),
];

/// settings left out of the "many off" variant: slow on purpose, or not an optimization switch
const NOT_IN_MANY: &[&str] = &[
    "max_block_size", "max_bytes_before_external_group_by", "max_bytes_before_external_sort", "enable_analyzer", "join_algorithm",
    "max_threads", "enable_parallel_replicas", "query_plan_optimize_join_order_randomize", "enable_cascades_optimizer",
];

/// A variant: indexes into SETTINGS with the chosen value index.
pub type Variant = Vec<(usize, usize)>;

pub fn variant_settings(v: &Variant) -> Vec<(String, String)> {
    let mut out = vec![];
    for &(i, j) in v {
        let mut parts = SETTINGS[i].1[j].split(';');
        out.push((SETTINGS[i].0.to_string(), parts.next().unwrap().to_string()));
        for kv in parts {
            let (k, v) = kv.split_once('=').unwrap();
            out.push((k.to_string(), v.to_string()));
        }
    }
    out
}

/// Settings for both runs (they change semantics equally on both sides, or the execution context).
pub const BASES: &[(&str, &str)] = &[
    ("max_block_size", "7"),
    ("max_threads", "1"),
    ("max_threads", "8"),
    ("join_use_nulls", "1"),
    ("group_by_use_nulls", "1"),
    ("transform_null_in", "1"),
    ("aggregate_functions_null_for_empty", "1"),
    ("join_algorithm", "partial_merge"),
    ("join_algorithm", "grace_hash"),
    ("join_algorithm", "full_sorting_merge"),
    ("prefer_localhost_replica", "0"),
    ("enable_analyzer", "0"),
];

#[derive(Clone, Debug)]
pub struct Case {
    pub tables: Vec<Table>,
    pub query: Query,
    pub variant: Variant,
    /// indexes into BASES
    pub base: Vec<usize>,
}

// ---------------------------------------------------------------- generation

pub type Scope = Vec<(String, Ty)>;

pub struct Cx<'a> {
    pub g: &'a mut Source,
    pub tables: Vec<(String, Vec<Ty>, u64)>,
    pub ctes: Vec<(String, Vec<Ty>, u64)>,
    pub alias: usize,
    pub prod: u64,
    pub remote_ok: bool,
    pub meta: Vec<Table>,
    /// outer scope for a correlated subquery, consumed by the SELECT at the given query depth
    pub outer: Option<(Scope, u32)>,
}

const PROD_CAP: u64 = 300_000;

fn pick<T: Clone>(g: &mut Source, xs: &[T]) -> T {
    g.pick(xs).clone()
}

fn value(g: &mut Source, ct: CT) -> String {
    if ct.nullable() && g.bool_with(0.2) {
        return "NULL".into();
    }
    let s: &[&str] = match ct.ty() {
        I => &["0", "1", "2", "3", "-1", "7", "100"],
        S => &["''", "'a'", "'b'", "'ab'", "'A'", "'ba'", "'abc'"],
        F => &["0", "0.25", "1", "-1.5", "2.25", "0.5", "-0.75"],
        A => &["[]", "[1]", "[1,2]", "[2,2,3]", "[0,-1]", "[7]"],
        D => &["'2026-01-01'", "'2026-01-02'", "'2025-12-31'", "'2026-03-15'", "'2024-02-29'"],
        B => &["0", "1"],
    };
    let v = pick(g, s).to_string();
    if ct == CT::UInt8 && v.starts_with('-') {
        return "1".into();
    }
    v
}

fn range_expr(g: &mut Source, ct: CT) -> String {
    let a = pick(g, &[1u32, 3, 7]);
    let b = g.int(0u32..=4);
    let m = pick(g, &[2u32, 3, 5, 10, 100, 1000]);
    let base = format!("(number * {a} + {b}) % {m}");
    let v = match ct.ty() {
        I if ct == CT::UInt8 => base,
        I => format!("toInt64({base}) - 1"),
        S => format!("['a','b','ab','','A','abc'][({base}) % 6 + 1]"),
        F => format!("({base}) / 4 - 1"),
        A => format!("arrayMap(x -> toInt32(x), range(({base}) % 4))"),
        D => format!("toDate('2025-12-01') + ({base})"),
        B => base,
    };
    if ct.nullable() {
        let p = pick(g, &[3u32, 5, 11]);
        format!("if(number % {p} = 0, NULL, {v})")
    } else {
        v
    }
}

fn gen_tables(g: &mut Source) -> Vec<Table> {
    let n = *g.weighted(&[(3, 1usize), (5, 2), (3, 3)]);
    let mut big = false;
    let mut out = vec![];
    for t in 0..n {
        let ncols = g.int(2usize..=5);
        let id = g.bool_with(0.5);
        let mut cols = vec![if id { CT::Int64 } else { *g.pick(&[CT::Int32, CT::Int64, CT::UInt8]) }];
        for _ in 1..ncols {
            cols.push(*g.weighted(&[
                (4, CT::Int32),
                (2, CT::Int64),
                (2, CT::NInt32),
                (3, CT::Str),
                (2, CT::LcStr),
                (2, CT::NStr),
                (3, CT::F64),
                (1, CT::NF64),
                (2, CT::ArrI),
                (2, CT::Date),
                (1, CT::NDate),
            ]));
        }
        let engine = match *g.weighted(&[(7, 0u8), (2, 1), (1, 2), (2, 3)]) {
            3 => {
                let keyable: Vec<usize> = (0..cols.len()).filter(|&i| !cols[i].nullable() && cols[i] != CT::ArrI).collect();
                let k = *g.pick(&keyable);
                let mut order = vec![k];
                if g.bool_with(0.3) {
                    let k2 = *g.pick(&keyable);
                    if k2 != k {
                        order.push(k2);
                    }
                }
                Engine::RMT { order }
            }
            0 => {
                let keyable: Vec<usize> = (0..cols.len()).filter(|&i| !cols[i].nullable() && cols[i] != CT::ArrI).collect();
                let nk = g.int(0usize..=2.min(keyable.len()));
                let mut order = vec![];
                if id && g.bool_with(0.3) {
                    order.push(0);
                }
                for _ in 0..nk {
                    let c = *g.pick(&keyable);
                    if !order.contains(&c) {
                        order.push(c);
                    }
                }
                let partable: Vec<usize> = keyable.iter().copied().filter(|&i| cols[i].ty() != F).collect();
                let part = if g.bool_with(0.25) && !partable.is_empty() { Some(*g.pick(&partable)) } else { None };
                Engine::MT { order, part, gran: pick(g, &[1u32, 3, 8, 64, 8192]), wide: g.bool_with(0.3) }
            }
            1 => Engine::Memory,
            _ => Engine::Log,
        };
        let nfill = *g.weighted(&[(5, 1usize), (3, 2), (2, 3)]);
        let mut fills = vec![];
        for k in 0..nfill {
            let base = k as u64 * 1_000_000;
            if g.bool_with(0.4) {
                let mut sizes = vec![5u32, 50, 300];
                if !big {
                    sizes.extend([3000, 3000, 70000, 70000]);
                }
                let rows = pick(g, &sizes);
                big |= rows >= 1000;
                let mut ex: Vec<String> = cols.iter().map(|&c| range_expr(g, c)).collect();
                if id {
                    ex[0] = format!("toInt64(number) * {} + {base}", pick(g, &[1u32, 3, 7]));
                }
                fills.push(Fill::Range(rows, ex));
            } else {
                let rows = g.int(0usize..=10);
                let mut rs: Vec<Vec<String>> = (0..rows).map(|_| cols.iter().map(|&c| value(g, c)).collect()).collect();
                if id {
                    // one step per fill: a step drawn per row made ids collide (a test bug found in round 2)
                    let step = pick(g, &[1u64, 2, 5]);
                    for (i, r) in rs.iter_mut().enumerate() {
                        r[0] = (base + i as u64 * step).to_string();
                    }
                }
                fills.push(Fill::Rows(rs));
            }
        }
        // fine granularity only for small tables: 70000 marks make the setup dominate the run time
        let mut engine = engine;
        if fills.iter().any(|f| matches!(f, Fill::Range(n, _) if *n >= 3000)) {
            if let Engine::MT { gran, .. } = &mut engine {
                if *gran < 64 {
                    *gran = 64;
                }
            }
        }
        let is_mt = matches!(engine, Engine::MT { .. });
        let proj = if is_mt && g.bool_with(0.25) {
            let k = g.index(cols.len());
            let nums: Vec<usize> = (0..cols.len()).filter(|&i| matches!(cols[i].ty(), I | F)).collect();
            if g.bool_with(0.5) && !nums.is_empty() && cols[k] != CT::ArrI {
                let v = *g.pick(&nums);
                let agg = pick(g, &["sum", "min", "max", "count"]);
                Some(format!("SELECT c{k}, {agg}(c{v}) GROUP BY c{k}"))
            } else if cols[k] != CT::ArrI && !cols[k].nullable() {
                Some(format!("SELECT * ORDER BY c{k}"))
            } else {
                None
            }
        } else {
            None
        };
        let skip = if is_mt && g.bool_with(0.2) {
            let c = g.index(cols.len());
            let kind = match cols[c].ty() {
                S if !cols[c].nullable() => pick(g, &["minmax", "set(10)", "bloom_filter", "ngrambf_v1(2, 256, 2, 0)"]),
                A => "bloom_filter",
                _ => pick(g, &["minmax", "set(10)", "bloom_filter"]),
            };
            Some((c, kind))
        } else {
            None
        };
        let mut post = vec![];
        if is_mt && proj.is_none() && g.bool_with(0.1) {
            post.push(format!("DELETE FROM t{t} WHERE c0 = {}", g.int(0i32..=2)));
        }
        // lightweight UPDATE (patch parts), on a column outside the sorting/partition key and not the id
        if is_mt && proj.is_none() && g.bool_with(0.2) {
            let (order, part) = match &engine {
                Engine::MT { order, part, .. } => (order.clone(), *part),
                _ => (vec![], None),
            };
            let upd: Vec<usize> = (1..cols.len()).filter(|&i| !order.contains(&i) && part != Some(i)).collect();
            if !upd.is_empty() {
                let c = *g.pick(&upd);
                let v = value(g, cols[c]);
                let m = pick(g, &[2u32, 3, 5]);
                post.push(format!("UPDATE t{t} SET c{c} = {v} WHERE cityHash64(c0) % {m} = 0"));
            }
        }
        out.push(Table { name: format!("t{t}"), cols, engine, fills, proj, skip, post, id });
    }
    out
}

fn g_of<'a, 'b>(cx: &'b mut Cx<'a>) -> &'b mut Source {
    cx.g
}

/// setting-name fragments relevant to a construct in the query text
const RELEVANCE: &[(&str, &[&str])] = &[
    (" JOIN ", &["join", "propagate_predicate", "transitive", "outer_join", "swap"]),
    ("GROUP BY", &["aggregat", "group_by", "two_level", "having", "injective", "fuse", "external_group_by", "partitions_independently", "bucket"]),
    ("count(", &["count", "uniq", "trivial", "normalize"]),
    ("uniq", &["uniq", "count_distinct", "injective"]),
    ("sum", &["sum_if", "arithmetic", "fuse", "aggregate_function", "statistics"]),
    (" OVER (", &["window"]),
    (" ORDER BY ", &["sort", "order", "lazy", "top_k", "read_in_order", "limit", "external_sort"]),
    (" LIMIT ", &["limit", "top_k", "lazy"]),
    ("ARRAY JOIN", &["array_join", "array"]),
    ("arrayJoin(", &["array_join"]),
    ("DISTINCT", &["distinct"]),
    (" FINAL", &["final"]),
    (" WHERE ", &["prewhere", "filter", "primary_key", "skip_index", "condition", "and_compare", "or_like", "redundant_comparisons", "constant", "preimage", "common_expressions", "partition", "multiif", "short_circuit"]),
    (" IN (", &["in_subqueries", "has_to_in", "creating_set", "join_to_in", "add_distinct_to_in"]),
    ("UNION", &["union"]),
    ("remote(", &["distributed", "localhost", "lift_up"]),
    ("(SELECT", &["scalar_subquery", "correlated", "materialized_cte", "predicate"]),
    ("WITH ", &["materialized_cte", "push_predicate"]),
];

fn gen_variant(g: &mut Source, sql: &str) -> Variant {
    if g.bool_with(0.2) {
        // "many off": every optimization switch at its non-default value; the halving shrinker localizes
        // (the analogue of the DuckDB harness's enable_optimizer=false)
        return (0..SETTINGS.len()).filter(|&i| !NOT_IN_MANY.contains(&SETTINGS[i].0)).map(|i| (i, 0)).collect();
    }
    let n = *g.weighted(&[(5, 1usize), (3, 2), (2, 4), (2, 12)]);
    let mut relevant: Vec<usize> = vec![];
    for (kw, frags) in RELEVANCE {
        if sql.contains(kw) {
            for (i, s) in SETTINGS.iter().enumerate() {
                if frags.iter().any(|f| s.0.contains(f)) && !relevant.contains(&i) {
                    relevant.push(i);
                }
            }
        }
    }
    let mut v: Variant = vec![];
    for _ in 0..n {
        let i = if !relevant.is_empty() && g.bool_with(0.6) { *g.pick(&relevant) } else { g.index(SETTINGS.len()) };
        if v.iter().any(|x| x.0 == i) {
            continue;
        }
        let j = g.index(SETTINGS[i].1.len());
        v.push((i, j));
    }
    v.sort();
    v
}

pub fn gen_case(g: &mut Source, tcp: u32, remote_ok: bool) -> Case {
    let tables = gen_tables(g);
    let mut base = vec![];
    if g.bool_with(0.25) {
        let i = g.index(BASES.len());
        base.push(i);
    }
    let tinfo = tables
        .iter()
        .map(|t| {
            let rows: u64 = t.fills.iter().map(|f| match f {
                Fill::Range(n, _) => *n as u64,
                Fill::Rows(r) => r.len() as u64,
            }).sum();
            (t.name.clone(), t.cols.iter().map(|c| c.ty()).collect(), rows.max(1))
        })
        .collect();
    let _ = tcp;
    let mut cx = Cx { g, tables: tinfo, ctes: vec![], alias: 0, prod: 1, remote_ok, meta: tables.clone(), outer: None };
    let query = if cx.g.bool_with(0.3) {
        gen_shaped(&mut cx)
    } else {
        let (mut q, _) = gen_query(&mut cx, None, 0, true);
        key_order(&mut cx, &mut q);
        q
    };
    let hint = render_q(&query, tcp);
    let variant = gen_variant(g_of(&mut cx), &hint);
    Case { tables, query, variant, base }
}

fn lit(g: &mut Source, ty: Ty) -> E {
    let s: &[&str] = match ty {
        I => &["0", "1", "2", "3", "-1", "7"],
        S => &["''", "'a'", "'b'", "'ab'", "'A'"],
        F => &["0.", "1.", "-1.5", "0.25", "2.25"],
        B => &["1", "0"],
        A => &["[1, 2]", "CAST([] AS Array(Int32))", "[0, 7]"],
        D => &["toDate('2026-01-01')", "toDate('2026-01-02')", "toDate('2025-12-31')"],
    };
    let mut v = pick(g, s).to_string();
    if g.bool_with(0.05) {
        v = ty.null().to_string();
    }
    e(ty, K::Lit(v))
}

fn cols_of(scope: &Scope, ty: Ty) -> Vec<String> {
    scope.iter().filter(|c| c.1 == ty).map(|c| c.0.clone()).collect()
}

fn leaf(cx: &mut Cx, scope: &Scope, ty: Ty) -> E {
    let cs = cols_of(scope, ty);
    if !cs.is_empty() && cx.g.bool_with(0.8) {
        return e(ty, K::Col(pick(cx.g, &cs)));
    }
    if ty == B {
        // a comparison over a column is more useful than a constant
        if let Some(c) = scope.iter().find(|c| matches!(c.1, I | F | S | D)).cloned() {
            if cx.g.bool_with(0.7) {
                let rhs = lit(cx.g, c.1);
                let o = pick(cx.g, &["$0 = $1", "$0 < $1", "$0 >= $1", "$0 != $1"]);
                return op(B, o, vec![e(c.1, K::Col(c.0)), rhs]);
            }
        }
    }
    lit(cx.g, ty)
}

/// row-level expression
pub fn gen_expr(cx: &mut Cx, scope: &Scope, ty: Ty, depth: u32, qdepth: u32) -> E {
    if depth == 0 || cx.g.bool_with(0.35) {
        return leaf(cx, scope, ty);
    }
    let d = depth - 1;
    if qdepth < 2 && cx.g.bool_with(0.06) {
        if let Some(x) = gen_subexpr(cx, scope, ty, qdepth) {
            return x;
        }
    }
    let r = |cx: &mut Cx, t: Ty| gen_expr(cx, scope, t, d, qdepth);
    match ty {
        I => match cx.g.int(0u32..=16) {
            0 => op(I, "$0 + $1", vec![r(cx, I), r(cx, I)]),
            1 => op(I, "$0 - $1", vec![r(cx, I), r(cx, I)]),
            2 => op(I, "$0 * $1", vec![r(cx, I), lit(cx.g, I)]),
            3 => op(I, "$0 % 3", vec![r(cx, I)]),
            4 => op(I, "intDiv($0, 2)", vec![r(cx, I)]),
            5 => op(I, "abs($0)", vec![r(cx, I)]),
            6 => op(I, "toInt64(length($0))", vec![r(cx, S)]),
            7 => op(I, "if($0, $1, $2)", vec![r(cx, B), r(cx, I), r(cx, I)]),
            8 => op(I, "multiIf($0, $1, $2, $3, $4)", vec![r(cx, B), r(cx, I), r(cx, B), r(cx, I), r(cx, I)]),
            9 => op(I, "toInt64(floor($0))", vec![r(cx, F)]),
            10 => op(I, "coalesce($0, $1)", vec![r(cx, I), lit(cx.g, I)]),
            11 => op(I, "least($0, $1)", vec![r(cx, I), r(cx, I)]),
            12 => op(I, "arraySum($0)", vec![r(cx, A)]),
            13 => op(I, "toInt64(length($0))", vec![r(cx, A)]),
            14 => op(I, "toYear($0)", vec![r(cx, D)]),
            15 => op(I, "toInt64(cityHash64($0) % 5)", vec![r(cx, I)]),
            _ => op(I, "CASE WHEN $0 THEN $1 ELSE $2 END", vec![r(cx, B), r(cx, I), r(cx, I)]),
        },
        S => match cx.g.int(0u32..=8) {
            0 => op(S, "concat($0, $1)", vec![r(cx, S), r(cx, S)]),
            1 => op(S, "upper($0)", vec![r(cx, S)]),
            2 => op(S, "substring($0, 1, 1)", vec![r(cx, S)]),
            3 => op(S, "toString($0)", vec![r(cx, I)]),
            4 => op(S, "if($0, $1, $2)", vec![r(cx, B), r(cx, S), r(cx, S)]),
            5 => op(S, "lower($0)", vec![r(cx, S)]),
            6 => op(S, "coalesce($0, $1)", vec![r(cx, S), lit(cx.g, S)]),
            7 => op(S, "toString($0)", vec![r(cx, D)]),
            _ => op(S, "replaceAll($0, 'a', 'x')", vec![r(cx, S)]),
        },
        F => match cx.g.int(0u32..=6) {
            0 => op(F, "$0 + $1", vec![r(cx, F), r(cx, F)]),
            1 => op(F, "$0 - $1", vec![r(cx, F), r(cx, F)]),
            2 => op(F, "toFloat64($0)", vec![r(cx, I)]),
            3 => op(F, "if($0, $1, $2)", vec![r(cx, B), r(cx, F), r(cx, F)]),
            4 => op(F, "floor($0)", vec![r(cx, F)]),
            5 => op(F, "greatest($0, $1)", vec![r(cx, F), r(cx, F)]),
            _ => op(F, "coalesce($0, $1)", vec![r(cx, F), lit(cx.g, F)]),
        },
        D => match cx.g.int(0u32..=3) {
            0 => op(D, "$0 + 1", vec![r(cx, D)]),
            1 => op(D, "toStartOfMonth($0)", vec![r(cx, D)]),
            2 => op(D, "if($0, $1, $2)", vec![r(cx, B), r(cx, D), r(cx, D)]),
            _ => op(D, "addDays($0, $1 % 3)", vec![r(cx, D), r(cx, I)]),
        },
        A => match cx.g.int(0u32..=6) {
            0 => op(A, "arrayFilter(x -> x > $0, $1)", vec![lit(cx.g, I), r(cx, A)]),
            1 => op(A, "arraySort($0)", vec![r(cx, A)]),
            2 => op(A, "arrayDistinct($0)", vec![r(cx, A)]),
            3 => op(A, "arrayConcat($0, $1)", vec![r(cx, A), r(cx, A)]),
            4 => op(A, "[$0, $1]", vec![r(cx, I), r(cx, I)]),
            5 => op(A, "arrayMap(x -> x + 1, $0)", vec![r(cx, A)]),
            _ => op(A, "arraySlice($0, 1, 2)", vec![r(cx, A)]),
        },
        B => match cx.g.int(0u32..=19) {
            0 | 1 => {
                let t = pick(cx.g, &[I, I, S, F, D]);
                let o = pick(cx.g, &["$0 = $1", "$0 < $1", "$0 <= $1", "$0 > $1", "$0 != $1"]);
                op(B, o, vec![r(cx, t), r(cx, t)])
            }
            2 => op(B, "$0 AND $1", vec![r(cx, B), r(cx, B)]),
            3 => op(B, "$0 OR $1", vec![r(cx, B), r(cx, B)]),
            4 => op(B, "NOT $0", vec![r(cx, B)]),
            5 => op(B, "isNull($0)", vec![{ let t = pick(cx.g, &[I, S, F]); r(cx, t) }]),
            6 => op(B, "$0 IN (0, 1, 7)", vec![r(cx, I)]),
            7 => op(B, "$0 LIKE '%a%'", vec![r(cx, S)]),
            8 => op(B, "has($0, $1)", vec![r(cx, A), r(cx, I)]),
            9 => op(B, "$0 BETWEEN $1 AND $2", vec![r(cx, I), lit(cx.g, I), lit(cx.g, I)]),
            10 => op(B, "$0 = $1 OR $0 = $2 OR $0 = $3", vec![r(cx, I), lit(cx.g, I), lit(cx.g, I), lit(cx.g, I)]),
            11 => op(B, "$0 > $1 AND $0 > $2 AND $0 < $3", vec![r(cx, I), lit(cx.g, I), lit(cx.g, I), lit(cx.g, I)]),
            12 => op(B, "$0 = ''", vec![r(cx, S)]),
            13 => op(B, "toYear($0) = 2026", vec![r(cx, D)]),
            14 => op(B, "toYYYYMM($0) >= 202601", vec![r(cx, D)]),
            15 => op(B, "startsWith($0, 'a')", vec![r(cx, S)]),
            16 => op(B, "match($0, '^a')", vec![r(cx, S)]),
            17 => op(B, "arrayExists(x -> x = $0, $1)", vec![lit(cx.g, I), r(cx, A)]),
            18 => op(B, "notEmpty($0)", vec![r(cx, A)]),
            _ => op(B, "$0 LIKE 'a%' OR $0 LIKE '%b' OR $0 LIKE 'ab'", vec![r(cx, S)]),
        },
    }
}

fn gen_subexpr(cx: &mut Cx, scope: &Scope, ty: Ty, qdepth: u32) -> Option<E> {
    match ty {
        B => {
            let t = pick(cx.g, &[I, S]);
            if cx.g.bool_with(0.7) {
                let x = gen_expr(cx, scope, t, 1, qdepth + 1);
                let (q, _) = gen_query(cx, Some(vec![t]), qdepth + 1, false);
                let tmpl = pick(cx.g, &["$0 IN ($q)", "$0 NOT IN ($q)", "$0 GLOBAL IN ($q)"]);
                Some(e(B, K::Sub(tmpl.into(), vec![x], Box::new(q))))
            } else {
                if cx.g.bool_with(0.4) {
                    cx.outer = Some((scope.clone(), qdepth + 1));
                }
                let (q, _) = gen_query(cx, None, qdepth + 1, false);
                cx.outer = None;
                let t = pick(cx.g, &["EXISTS ($q)", "NOT EXISTS ($q)"]);
                Some(e(B, K::Sub(t.into(), vec![], Box::new(q))))
            }
        }
        I | F | S => {
            // scalar subquery: a global aggregate, always exactly one row
            if cx.g.bool_with(0.25) {
                cx.outer = Some((scope.clone(), qdepth + 1));
            }
            let (q, _) = gen_query_agg1(cx, ty, qdepth + 1);
            cx.outer = None;
            Some(e(ty, K::Sub("($q)".into(), vec![], Box::new(q))))
        }
        _ => None,
    }
}

fn gen_agg(cx: &mut Cx, scope: &Scope, ty: Ty, qdepth: u32) -> E {
    let r = |cx: &mut Cx, t: Ty| gen_expr(cx, scope, t, 2, qdepth);
    let a = |t: &str, args: Vec<E>, ty: Ty| e(ty, K::Agg(t.into(), args));
    match ty {
        I => match cx.g.int(0u32..=21) {
            0 => a(pick(cx.g, &["count()", "toInt64(count())"]), vec![], I),
            1 => a(pick(cx.g, &["count($0)", "toInt64(count($0))"]), vec![r(cx, I)], I),
            2 | 3 => a("sum($0)", vec![r(cx, I)], I),
            4 => a("min($0)", vec![r(cx, I)], I),
            5 => a("max($0)", vec![r(cx, I)], I),
            6 => a("toInt64(uniqExact($0))", vec![{ let t = pick(cx.g, &[I, S, F]); r(cx, t) }], I),
            7 => a(pick(cx.g, &["countIf($0)", "toInt64(countIf($0))"]), vec![r(cx, B)], I),
            8 => a("sumIf($0, $1)", vec![r(cx, I), r(cx, B)], I),
            9 => a("count(DISTINCT $0)", vec![{ let t = pick(cx.g, &[I, S]); r(cx, t) }], I),
            10 => a("sumDistinct($0)", vec![r(cx, I)], I),
            11 => a("argMin($0, ($1, $0))", vec![r(cx, I), r(cx, I)], I),
            12 => a("quantileExact(0.5)($0)", vec![r(cx, I)], I),
            13 => a("sumArray($0)", vec![r(cx, A)], I),
            14 => a("uniqExact($0, $1)", vec![r(cx, I), r(cx, S)], I),
            15 => a("groupBitXor($0)", vec![r(cx, I)], I),
            16 => a("sumOrNull($0)", vec![r(cx, I)], I),
            17 => a("maxOrDefault($0)", vec![r(cx, I)], I),
            18 => a("uniqExactIf($0, $1)", vec![r(cx, I), r(cx, B)], I),
            19 => a("finalizeAggregation(sumState($0))", vec![r(cx, I)], I),
            20 => a("minIf($0, $1)", vec![r(cx, I), r(cx, B)], I),
            _ => a("countDistinctIf($0, $1)", vec![r(cx, S), r(cx, B)], I),
        },
        F => match cx.g.int(0u32..=6) {
            6 => a("avgOrNull($0)", vec![r(cx, F)], F),
            0 => a("sum($0)", vec![r(cx, F)], F),
            1 => a("avg($0)", vec![{ let t = pick(cx.g, &[I, F]); r(cx, t) }], F),
            2 => a("min($0)", vec![r(cx, F)], F),
            3 => a("max($0)", vec![r(cx, F)], F),
            4 => a("sumIf($0, $1)", vec![r(cx, F), r(cx, B)], F),
            _ => a("avgIf($0, $1)", vec![r(cx, F), r(cx, B)], F),
        },
        S => match cx.g.int(0u32..=3) {
            0 => a("min($0)", vec![r(cx, S)], S),
            1 => a("max($0)", vec![r(cx, S)], S),
            2 => a("arrayStringConcat(arraySort(groupArray($0)), ',')", vec![r(cx, S)], S),
            _ => a("argMax($0, ($1, $0))", vec![r(cx, S), r(cx, I)], S),
        },
        A => match cx.g.int(0u32..=5) {
            0 => a("arraySort(groupArray($0))", vec![r(cx, I)], A),
            1 => a("arraySort(groupUniqArray($0))", vec![r(cx, I)], A),
            2 => a("sumForEach($0)", vec![r(cx, A)], A),
            3 => a("groupArraySorted(3)($0)", vec![r(cx, I)], A),
            4 => a("sumResample(0, 6, 2)($0, $1)", vec![r(cx, I), r(cx, I)], A),
            _ => a("arraySort(groupArrayArray($0))", vec![r(cx, A)], A),
        },
        D => match cx.g.int(0u32..=1) {
            0 => a("min($0)", vec![r(cx, D)], D),
            _ => a("max($0)", vec![r(cx, D)], D),
        },
        B => {
            let x = a("countIf($0)", vec![r(cx, B)], I);
            op(B, "$0 > 0", vec![x])
        }
    }
}

/// window function over `scope` (non-aggregating SELECT)
fn gen_window(cx: &mut Cx, scope: &Scope, ty: Ty, qdepth: u32) -> E {
    let part = if cx.g.bool_with(0.5) {
        let c = pick(cx.g, scope);
        format!("PARTITION BY {} ", c.0)
    } else {
        String::new()
    };
    // total: ORDER BY every column of the scope, so row-sensitive functions are deterministic
    let total = cx.g.bool_with(0.6);
    let order = if total {
        let cols: Vec<String> = scope.iter().map(|c| format!("{} {}", c.0, pick(cx.g, &["ASC", "DESC"]))).collect();
        format!("ORDER BY {}", cols.join(", "))
    } else if cx.g.bool_with(0.6) {
        let c = pick(cx.g, scope);
        format!("ORDER BY {} {}", c.0, pick(cx.g, &["ASC", "DESC"]))
    } else {
        String::new()
    };
    let over = format!("({part}{order})");
    let r = |cx: &mut Cx, t: Ty| gen_expr(cx, scope, t, 1, qdepth);
    let w = |t: &str, args: Vec<E>, ty: Ty, over: &str| e(ty, K::Win(t.into(), args, over.to_string()));
    if ty == I && total {
        let full = format!("({part}{order} ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)");
        let slide = format!("({part}{order} ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)");
        return match cx.g.int(0u32..=6) {
            0 => w("row_number()", vec![], I, &over),
            1 => w("lagInFrame($0, 1)", vec![r(cx, I)], I, &full),
            2 => w("leadInFrame($0, 1)", vec![r(cx, I)], I, &full),
            3 => w("first_value($0)", vec![r(cx, I)], I, &over),
            4 => w("sum($0)", vec![r(cx, I)], I, &slide),
            5 => w("ntile(2)", vec![], I, &over),
            _ => w("last_value($0)", vec![r(cx, I)], I, &full),
        };
    }
    match ty {
        I => match cx.g.int(0u32..=5) {
            0 if !order.is_empty() => w("rank()", vec![], I, &over),
            1 if !order.is_empty() => w("dense_rank()", vec![], I, &over),
            2 => w("count()", vec![], I, &over),
            3 => w("min($0)", vec![r(cx, I)], I, &over),
            4 => w("max($0)", vec![r(cx, I)], I, &over),
            _ => w("sum($0)", vec![r(cx, I)], I, &over),
        },
        F => w("sum($0)", vec![r(cx, F)], F, &over),
        S => w("max($0)", vec![r(cx, S)], S, &over),
        _ => leaf(cx, scope, ty),
    }
}

fn new_alias(cx: &mut Cx, p: &str) -> String {
    cx.alias += 1;
    format!("{p}{}", cx.alias)
}

fn gen_src(cx: &mut Cx, qdepth: u32) -> (Src, Vec<Ty>, u64) {
    if qdepth < 2 && cx.g.bool_with(0.2) {
        let saved = cx.prod;
        cx.prod = 1;
        let (q, tys) = gen_query(cx, None, qdepth + 1, false);
        let w = cx.prod.max(1);
        cx.prod = saved;
        return (Src::Sub(Box::new(q)), tys, w);
    }
    if !cx.ctes.is_empty() && cx.g.bool_with(0.4) {
        let (n, tys, w) = pick(cx.g, &cx.ctes.clone());
        return (Src::Table(n), tys, w);
    }
    let (n, tys, w) = pick(cx.g, &cx.tables.clone());
    let n = final_name(cx, &n);
    if cx.remote_ok && cx.g.bool_with(0.12) {
        return (Src::Remote(n), tys, w * 2);
    }
    (Src::Table(n), tys, w)
}

/// `t1#F` = t1 read with FINAL (a ReplacingMergeTree)
fn final_name(cx: &Cx, n: &str) -> String {
    if cx.meta.iter().any(|t| t.name == n && matches!(t.engine, Engine::RMT { .. })) { format!("{n}#F") } else { n.to_string() }
}

fn gen_from(cx: &mut Cx, qdepth: u32) -> (Vec<FromItem>, Scope) {
    let n = *cx.g.weighted(&[(5, 1usize), (4, 2), (1, 3)]);
    let mut items = vec![];
    let mut scope: Scope = vec![];
    for i in 0..n {
        let (mut src, mut tys, mut w) = gen_src(cx, qdepth);
        if i > 0 && cx.prod.saturating_mul(w) > PROD_CAP {
            // keep unoptimized plans fast: the smallest base table instead
            let small = cx.tables.iter().min_by_key(|t| t.2).cloned().unwrap();
            if cx.prod.saturating_mul(small.2) > PROD_CAP {
                break;
            }
            src = Src::Table(final_name(cx, &small.0));
            tys = small.1;
            w = small.2;
        }
        cx.prod = cx.prod.saturating_mul(w);
        let alias = new_alias(cx, "a");
        let names: Vec<String> = match &src {
            Src::Sub(_) => (0..tys.len()).map(|k| format!("o{k}")).collect(),
            Src::Table(n) if n.starts_with("cte") => (0..tys.len()).map(|k| format!("o{k}")).collect(),
            _ => (0..tys.len()).map(|k| format!("c{k}")).collect(),
        };
        let cols: Scope = names.iter().zip(&tys).map(|(c, t)| (format!("{alias}.{c}"), *t)).collect();
        if i == 0 {
            items.push(FromItem { src, alias, join: "", on: None });
            scope = cols;
            continue;
        }
        let join = *cx.g.weighted(&[
            (6, "INNER JOIN"),
            (4, "LEFT JOIN"),
            (2, "RIGHT JOIN"),
            (2, "FULL JOIN"),
            (2, "CROSS JOIN"),
            (1, "LEFT SEMI JOIN"),
            (1, "LEFT ANTI JOIN"),
            (1, "JOIN"),
        ]);
        let on = if join == "CROSS JOIN" {
            None
        } else {
            // an equality between same-typed columns of both sides, if any, plus extras
            let mut pairs = vec![];
            for l in &scope {
                for r in &cols {
                    if l.1 == r.1 && matches!(l.1, I | S | F | D) {
                        pairs.push((l.clone(), r.clone()));
                    }
                }
            }
            let mut c = if pairs.is_empty() {
                let both: Scope = scope.iter().chain(cols.iter()).cloned().collect();
                gen_expr(cx, &both, B, 1, qdepth)
            } else {
                let (l, r) = pick(cx.g, &pairs);
                op(B, pick(cx.g, &["$0 = $1", "$0 = $1", "$0 = $1", "$0 <=> $1", "isNotDistinctFrom($0, $1)"]), vec![e(l.1, K::Col(l.0)), e(r.1, K::Col(r.0))])
            };
            if !pairs.is_empty() && cx.g.bool_with(0.15) {
                let (l, r) = pick(cx.g, &pairs);
                c = op(B, "($0 OR $1)", vec![c, op(B, "$0 = $1", vec![e(l.1, K::Col(l.0)), e(r.1, K::Col(r.0))])]);
            }
            if cx.g.bool_with(0.25) {
                let side = if cx.g.bool() { cols.clone() } else { scope.clone() };
                let extra = gen_expr(cx, &side, B, 1, qdepth + 1);
                c = op(B, "$0 AND $1", vec![c, extra]);
            }
            Some(c)
        };
        items.push(FromItem { src, alias, join, on });
        if !join.contains("SEMI") && !join.contains("ANTI") {
            scope.extend(cols);
        }
    }
    (items, scope)
}

fn gen_select(cx: &mut Cx, want: Option<Vec<Ty>>, qdepth: u32, force_agg: bool) -> (Select, Vec<Ty>) {
    let (from, mut scope) = gen_from(cx, qdepth);
    let mut array_join = None;
    if cx.g.bool_with(0.12) {
        let arrs = cols_of(&scope, A);
        let arr = if !arrs.is_empty() && cx.g.bool_with(0.8) { e(A, K::Col(pick(cx.g, &arrs))) } else { gen_expr(cx, &scope, A, 1, qdepth) };
        let al = new_alias(cx, "aj");
        scope.push((al.clone(), I));
        array_join = Some((arr, al, cx.g.bool_with(0.3)));
        cx.prod = cx.prod.saturating_mul(3);
    }
    let mut where_ = if cx.g.bool_with(0.4) { Some(gen_expr(cx, &scope, B, 3, qdepth)) } else { None };
    if matches!(&cx.outer, Some((_, d)) if *d == qdepth) {
        // correlate: an inner column equals an outer one
        let (outer, _) = cx.outer.take().unwrap();
        let mut pairs = vec![];
        for o in &outer {
            for i in &scope {
                if o.1 == i.1 && matches!(o.1, I | S | D) {
                    pairs.push((o.clone(), i.clone()));
                }
            }
        }
        if !pairs.is_empty() {
            let (o, i) = pick(cx.g, &pairs);
            let c = op(B, pick(cx.g, &["$0 = $1", "$0 < $1", "$0 = $1"]), vec![e(i.1, K::Col(i.0)), e(o.1, K::Col(o.0))]);
            where_ = Some(match where_ {
                Some(w) => op(B, "$0 AND $1", vec![w, c]),
                None => c,
            });
        }
    }
    let n = want.as_ref().map(|w| w.len()).unwrap_or_else(|| cx.g.int(1usize..=4));
    let tys: Vec<Ty> = match &want {
        Some(w) => w.clone(),
        None => (0..n).map(|_| *cx.g.weighted(&[(5, I), (3, S), (3, F), (1, A), (1, D), (1, B)])).collect(),
    };
    let agg = force_agg || cx.g.bool_with(0.4);
    let prewhere_ok = from.len() == 1 && array_join.is_none() && matches!(&from[0].src, Src::Table(n) if cx.meta.iter().any(|t| t.name == n.trim_end_matches("#F") && matches!(t.engine, Engine::MT { .. })));
    let prewhere = prewhere_ok && where_.is_some() && cx.g.bool_with(0.3);
    let mut sel = Select { distinct: false, items: vec![], from, array_join, where_, group: vec![], group_mod: GroupMod::None, having: None, qualify: None, prewhere };
    if agg {
        let nk = if force_agg { 0 } else { *cx.g.weighted(&[(2, 0usize), (5, 1), (3, 2), (1, 3)]) };
        for _ in 0..nk {
            let t = pick(cx.g, &tys);
            let k = if cx.g.bool_with(0.7) { leaf(cx, &scope, t) } else { gen_expr(cx, &scope, t, 2, qdepth) };
            // a literal key would be a positional argument (enable_positional_arguments)
            if !matches!(k.k, K::Lit(_)) {
                sel.group.push(k);
            }
        }
        for &t in &tys {
            let keys: Vec<E> = sel.group.iter().filter(|k| k.ty == t).cloned().collect();
            if !keys.is_empty() && cx.g.bool_with(0.5) {
                sel.items.push(pick(cx.g, &keys));
            } else {
                sel.items.push(gen_agg(cx, &scope, t, qdepth));
            }
        }
        if !sel.group.is_empty() && !force_agg {
            sel.group_mod = match *cx.g.weighted(&[(10, 0u8), (2, 1), (2, 2), (1, 3), (1, 4), (1, 5)]) {
                0 => GroupMod::None,
                1 => GroupMod::Totals,
                2 => GroupMod::Rollup,
                3 => GroupMod::Cube,
                4 => GroupMod::RollupTotals,
                _ => {
                    let k = sel.group.len();
                    let mut sets = vec![vec![], (0..k).collect()];
                    sets.push(vec![cx.g.index(k)]);
                    GroupMod::Sets(sets)
                }
            };
            // totals rows are only produced at the top level; keep subqueries plain
            if qdepth > 0 && matches!(sel.group_mod, GroupMod::Totals | GroupMod::RollupTotals) {
                sel.group_mod = GroupMod::None;
            }
        }
        if !force_agg && cx.g.bool_with(0.3) {
            let a = gen_agg(cx, &scope, I, qdepth);
            let l = lit(cx.g, I);
            sel.having = Some(op(B, pick(cx.g, &["$0 > $1", "$0 >= $1", "$0 != $1"]), vec![a, l]));
        }
    } else {
        let win = cx.g.bool_with(0.25) && !scope.is_empty();
        for &t in &tys {
            if win && matches!(t, I | F | S) && cx.g.bool_with(0.6) {
                sel.items.push(gen_window(cx, &scope, t, qdepth));
            } else if t == I && cx.g.bool_with(0.05) {
                let a = gen_expr(cx, &scope, A, 1, qdepth);
                sel.items.push(op(I, "arrayJoin($0)", vec![a]));
            } else {
                sel.items.push(gen_expr(cx, &scope, t, 3, qdepth));
            }
        }
        sel.distinct = cx.g.bool_with(0.15);
        if let Some(i) = sel.items.iter().position(|x| x.ty == I && matches!(x.k, K::Win(..))) {
            if cx.g.bool_with(0.4) {
                let l = lit(cx.g, I);
                sel.qualify = Some(op(B, pick(cx.g, &["$0 <= $1", "$0 > $1", "$0 = $1"]), vec![e(I, K::Col(format!("o{i}"))), l]));
            }
        }
    }
    (sel, tys)
}

fn gen_query_agg1(cx: &mut Cx, ty: Ty, qdepth: u32) -> (Query, Vec<Ty>) {
    let saved = cx.prod;
    cx.prod = 1;
    let (s, t) = gen_select(cx, Some(vec![ty]), qdepth, true);
    cx.prod = saved;
    (Query { ctes: vec![], body: Body::Sel(Box::new(s)), order: None }, t)
}

fn gen_order(cx: &mut Cx, n: usize, top: bool) -> Order {
    let dirs = (0..n).map(|_| pick(cx.g, &["ASC", "DESC", "ASC NULLS FIRST", "DESC NULLS LAST"])).collect();
    let limit = if !top || cx.g.bool_with(0.5) { Some((pick(cx.g, &[0u32, 1, 2, 3, 10]), pick(cx.g, &[0u32, 0, 1, 2]))) } else { None };
    let limit_by = if cx.g.bool_with(0.1) { Some(pick(cx.g, &[1u32, 2])) } else { None };
    let ties = limit.is_some() && cx.g.bool_with(0.15);
    Order { dirs, limit, limit_by, key: None, ties }
}

fn gen_body(cx: &mut Cx, want: Option<Vec<Ty>>, qdepth: u32, sets: u32) -> (Body, Vec<Ty>) {
    if sets < 2 && qdepth < 3 && cx.g.bool_with(0.12) {
        let (l, tys) = gen_body(cx, want, qdepth, sets + 1);
        let (r, _) = gen_body(cx, Some(tys.clone()), qdepth, sets + 1);
        let o = *cx.g.weighted(&[(4, "UNION ALL"), (2, "UNION DISTINCT"), (1, "INTERSECT"), (1, "EXCEPT"), (1, "INTERSECT DISTINCT"), (1, "EXCEPT DISTINCT")]);
        return (Body::Set(o, Box::new(l), Box::new(r)), tys);
    }
    let (s, tys) = gen_select(cx, want, qdepth, false);
    (Body::Sel(Box::new(s)), tys)
}

pub fn gen_query(cx: &mut Cx, want: Option<Vec<Ty>>, qdepth: u32, top: bool) -> (Query, Vec<Ty>) {
    let mut ctes = vec![];
    let saved_ctes = cx.ctes.len();
    if qdepth == 0 && cx.g.bool_with(0.15) {
        let k = cx.g.int(1usize..=2);
        for _ in 0..k {
            let saved = cx.prod;
            cx.prod = 1;
            let (q, tys) = gen_query(cx, None, qdepth + 1, false);
            let w = cx.prod.max(1);
            cx.prod = saved;
            let name = format!("cte{}", cx.ctes.len());
            cx.ctes.push((name.clone(), tys, w));
            ctes.push((name, q));
        }
    }
    let (body, tys) = gen_body(cx, want, qdepth, 0);
    let order = if (top && cx.g.bool_with(0.5)) || (!top && cx.g.bool_with(0.15)) { Some(gen_order(cx, tys.len(), top)) } else { None };
    cx.ctes.truncate(saved_ctes);
    (Query { ctes, body, order }, tys)
}

/// a top-level single-table SELECT over an id table may be ordered by the id (a total order) instead of
/// its outputs: lazy materialization, top-k filtering and read-in-order need an ORDER BY over a key
/// that is not the whole row
fn key_order(cx: &mut Cx, q: &mut Query) {
    let Body::Sel(s) = &q.body else { return };
    if s.from.len() != 1 || s.array_join.is_some() || !s.group.is_empty() || s.distinct || s.having.is_some() {
        return;
    }
    if s.items.iter().any(|x| matches!(&x.k, K::Agg(..)) || render_e(x, 0).contains("arrayJoin")) {
        return;
    }
    let name = match &s.from[0].src {
        Src::Table(n) | Src::Remote(n) => n.trim_end_matches("#F").to_string(),
        Src::Sub(_) => return,
    };
    if !cx.meta.iter().any(|t| t.name == name && t.id) || !cx.g.bool_with(0.6) {
        return;
    }
    let dir = pick(cx.g, &["ASC", "DESC"]);
    let limit = Some((pick(cx.g, &[1u32, 3, 10, 100]), pick(cx.g, &[0u32, 0, 2])));
    q.order = Some(Order { dirs: vec![], limit, limit_by: None, key: Some(format!("{}.c0 {dir}", s.from[0].alias)), ties: false });
}

fn col(ty: Ty, a: &str, i: usize) -> E {
    e(ty, K::Col(format!("{a}.c{i}")))
}

fn agg(ty: Ty, t: &str, args: Vec<E>) -> E {
    e(ty, K::Agg(t.into(), args))
}

fn sel1(items: Vec<E>, from: Vec<FromItem>) -> Select {
    Select { distinct: false, items, from, array_join: None, where_: None, group: vec![], group_mod: GroupMod::None, having: None, qualify: None, prewhere: false }
}

fn q1(s: Select, order: Option<Order>) -> Query {
    Query { ctes: vec![], body: Body::Sel(Box::new(s)), order }
}

fn all_order(cx: &mut Cx, n: usize, limit: bool) -> Option<Order> {
    let mut o = gen_order(cx, n, true);
    if !limit {
        o.limit = None;
    }
    o.limit_by = None;
    Some(o)
}

/// Query shapes that the optimizations under test look for (they are rare in random queries):
/// trivial count, min/max of a key, projection-matching aggregation, uniq over DISTINCT, DISTINCT in
/// sorting-key order, IN over the key, window over the key, ORDER BY id LIMIT, GROUP BY key in order,
/// sum(if) / countIf rewrites.
fn gen_shaped(cx: &mut Cx) -> Query {
    let t = pick(cx.g, &cx.meta.clone());
    let a = new_alias(cx, "a");
    let scope: Scope = t.cols.iter().enumerate().map(|(i, c)| (format!("{a}.c{i}"), c.ty())).collect();
    let tn = final_name(cx, &t.name);
    let src = if cx.remote_ok && cx.g.bool_with(0.15) { Src::Remote(tn) } else { Src::Table(tn) };
    let from = vec![FromItem { src, alias: a.clone(), join: "", on: None }];
    let (key, part) = match &t.engine {
        Engine::MT { order, part, .. } => (order.clone(), *part),
        Engine::RMT { order } => (order.clone(), None),
        _ => (vec![], None),
    };
    let k0 = key.first().copied().unwrap_or(0);
    let kty = t.cols[k0].ty();
    let num: Vec<usize> = (0..t.cols.len()).filter(|&i| matches!(t.cols[i].ty(), I | F)).collect();
    let v = if num.is_empty() { 0 } else { pick(cx.g, &num) };
    let vty = t.cols[v].ty();
    let wh = |cx: &mut Cx, s: &mut Select| {
        if cx.g.bool_with(0.6) {
            // conditions on the sorting / partition key (primary key analysis, partition pruning)
            let c = if let Some(p) = part { if cx.g.bool() { p } else { k0 } } else { k0 };
            let cty = t.cols[c].ty();
            let rhs = lit(cx.g, cty);
            let o = pick(cx.g, &["$0 = $1", "$0 < $1", "$0 >= $1", "$0 != $1", "$0 IN ($1, $1)"]);
            let mut w = op(B, o, vec![col(cty, &a, c), rhs]);
            if cx.g.bool_with(0.3) {
                let extra = gen_expr(cx, &scope, B, 2, 1);
                w = op(B, pick(cx.g, &["$0 AND $1", "$0 OR $1"]), vec![w, extra]);
            }
            s.where_ = Some(w);
            s.prewhere = matches!(t.engine, Engine::MT { .. }) && cx.g.bool_with(0.3);
        }
    };
    match cx.g.int(0u32..=10) {
        0 => {
            let mut s = sel1(vec![agg(I, pick(cx.g, &["count()", "count(*)", "count(1)", "count($0)"]), vec![col(t.cols[0].ty(), &a, 0)])], from);
            wh(cx, &mut s);
            q1(s, None)
        }
        1 => {
            let c = if kty == A { 0 } else { k0 };
            let ty = t.cols[c].ty();
            let mut s = sel1(vec![agg(ty, "min($0)", vec![col(ty, &a, c)]), agg(ty, "max($0)", vec![col(ty, &a, c)]), agg(I, "count()", vec![])], from);
            if cx.g.bool_with(0.3) {
                wh(cx, &mut s);
            }
            q1(s, None)
        }
        2 => {
            // projection-matching aggregation (or the plain GROUP BY when there is no projection)
            let (gk, gv, f) = match &t.proj {
                Some(p) if p.contains("GROUP BY") => {
                    let ck: usize = p[8..].split(',').next().unwrap().trim().trim_start_matches('c').parse().unwrap_or(0);
                    let f = p.split(", ").nth(1).unwrap().split('(').next().unwrap().to_string();
                    let cv: usize = p.split('(').nth(1).unwrap().trim_start_matches('c').split(')').next().unwrap().parse().unwrap_or(0);
                    (ck, cv, f)
                }
                _ => (k0, v, pick(cx.g, &["sum", "min", "max", "count"]).to_string()),
            };
            let kty = t.cols[gk].ty();
            let vty2 = if f == "count" { I } else { t.cols[gv].ty() };
            let mut s = sel1(vec![col(kty, &a, gk), agg(vty2, &format!("{f}($0)"), vec![col(t.cols[gv].ty(), &a, gv)])], from);
            s.group = vec![col(kty, &a, gk)];
            if cx.g.bool_with(0.3) {
                wh(cx, &mut s);
            }
            if cx.g.bool_with(0.2) {
                s.group_mod = GroupMod::Totals;
            }
            let o = if cx.g.bool() { all_order(cx, 2, true) } else { None };
            q1(s, o)
        }
        3 => {
            // uniq over DISTINCT / GROUP BY (optimize_uniq_to_count, count_distinct_optimization)
            let c = pick(cx.g, &(0..t.cols.len()).filter(|&i| t.cols[i].ty() != A).collect::<Vec<_>>());
            let ty = t.cols[c].ty();
            let mut inner = sel1(vec![col(ty, &a, c)], from);
            if cx.g.bool() {
                inner.distinct = true;
            } else {
                inner.group = vec![col(ty, &a, c)];
            }
            let b = new_alias(cx, "a");
            // (no `uniq`: it is approximate above ~65k values, and optimize_uniq_to_count turns it into the
            // exact count: a test bug found in round 6)
            let f = pick(cx.g, &["uniqExact($0)", "count(DISTINCT $0)", "count()", "uniqExact($0)"]);
            let s = sel1(vec![agg(I, f, vec![e(ty, K::Col(format!("{b}.o0")))])], vec![FromItem { src: Src::Sub(Box::new(q1(inner, None))), alias: b, join: "", on: None }]);
            q1(s, None)
        }
        4 => {
            // DISTINCT over a sorting key prefix
            let mut items = vec![col(kty, &a, k0)];
            if key.len() > 1 {
                items.push(col(t.cols[key[1]].ty(), &a, key[1]));
            }
            let n = items.len();
            let mut s = sel1(items, from);
            s.distinct = true;
            wh(cx, &mut s);
            let o = all_order(cx, n, true);
            q1(s, o)
        }
        5 => {
            // IN over the key
            let n = cx.g.int(1usize..=3);
            let items: Vec<E> = (0..n).map(|_| { let c = cx.g.index(t.cols.len()); col(t.cols[c].ty(), &a, c) }).collect();
            let mut s = sel1(items, from);
            let (sq, _) = gen_query(cx, Some(vec![kty]), 1, false);
            let tmpl = pick(cx.g, &["$0 IN ($q)", "$0 NOT IN ($q)", "$0 GLOBAL IN ($q)"]);
            s.where_ = Some(e(B, K::Sub(tmpl.into(), vec![col(kty, &a, k0)], Box::new(sq))));
            q1(s, None)
        }
        6 => {
            // window partitioned / ordered by the sorting key
            let over = if t.id && cx.g.bool() {
                format!("(PARTITION BY {a}.c{k0} ORDER BY {a}.c0 ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)")
            } else {
                format!("(PARTITION BY {a}.c{k0})")
            };
            let f = pick(cx.g, &["sum($0)", "max($0)", "count($0)"]);
            let wty = if f.starts_with("count") { I } else { vty };
            let items = vec![col(kty, &a, k0), e(wty, K::Win(f.into(), vec![col(vty, &a, v)], over))];
            let mut s = sel1(items, from);
            wh(cx, &mut s);
            q1(s, None)
        }
        7 | 8 if t.id => {
            // ORDER BY id LIMIT: lazy materialization, top-k dynamic filtering, read in order
            let n = cx.g.int(1usize..=4);
            let items: Vec<E> = (0..n).map(|_| { let c = cx.g.index(t.cols.len()); col(t.cols[c].ty(), &a, c) }).collect();
            let mut s = sel1(items, from);
            wh(cx, &mut s);
            let dir = pick(cx.g, &["ASC", "DESC"]);
            let limit = Some((pick(cx.g, &[1u32, 3, 10, 100]), pick(cx.g, &[0u32, 0, 2])));
            q1(s, Some(Order { dirs: vec![], limit, limit_by: None, key: Some(format!("{a}.c0 {dir}")), ties: false }))
        }
        9 => {
            // GROUP BY the sorting key prefix with ORDER BY + LIMIT (aggregation in order)
            let x = gen_agg(cx, &scope, I, 1);
            let mut s = sel1(vec![col(kty, &a, k0), x], from);
            s.group = vec![col(kty, &a, k0)];
            if cx.g.bool_with(0.3) {
                s.group_mod = pick(cx.g, &[GroupMod::Rollup, GroupMod::Totals]);
            }
            let o = all_order(cx, 2, true);
            q1(s, o)
        }
        _ => {
            // sum(if) / countIf / sumIf rewrites
            let c1 = gen_expr(cx, &scope, B, 2, 1);
            let c2 = c1.clone();
            let items = vec![
                agg(I, pick(cx.g, &["sum(if($0, 1, 0))", "sum(if($0, 0, 1))", "sumIf(1, $0)", "countIf($0)", "count(if($0, 1, NULL))"]), vec![c1]),
                agg(vty, pick(cx.g, &["sumIf($0, $1)", "sum(if($1, $0, 0))", "avgIf($0, $1)", "maxIf($0, $1)"]), vec![col(vty, &a, v), c2]),
            ];
            let mut s = sel1(items, from);
            if cx.g.bool() {
                s.items.insert(0, col(kty, &a, k0));
                s.group = vec![col(kty, &a, k0)];
            }
            let n = s.items.len();
            let o = if cx.g.bool() { all_order(cx, n, false) } else { None };
            q1(s, o)
        }
    }
}

// ---------------------------------------------------------------- rendering

fn subst(t: &str, args: &[String]) -> String {
    let mut out = String::new();
    let b = t.as_bytes();
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'$' && i + 1 < b.len() && b[i + 1].is_ascii_digit() {
            let k = (b[i + 1] - b'0') as usize;
            out.push_str(&args[k]);
            i += 2;
        } else {
            out.push(b[i] as char);
            i += 1;
        }
    }
    out
}

pub fn render_e(x: &E, tcp: u32) -> String {
    match &x.k {
        K::Lit(s) | K::Col(s) => s.clone(),
        K::Op(t, a) | K::Agg(t, a) => {
            let args: Vec<String> = a.iter().map(|y| format!("({})", render_e(y, tcp))).collect();
            subst(t, &args)
        }
        K::Win(t, a, over) => {
            let args: Vec<String> = a.iter().map(|y| format!("({})", render_e(y, tcp))).collect();
            format!("{} OVER {}", subst(t, &args), over)
        }
        K::Sub(t, a, q) => {
            let args: Vec<String> = a.iter().map(|y| format!("({})", render_e(y, tcp))).collect();
            subst(t, &args).replace("$q", &render_q(q, tcp))
        }
    }
}

fn render_sel(s: &Select, tcp: u32) -> String {
    let mut o = String::from("SELECT ");
    if s.distinct {
        o.push_str("DISTINCT ");
    }
    let items: Vec<String> = s.items.iter().enumerate().map(|(i, x)| format!("{} AS o{i}", render_e(x, tcp))).collect();
    o.push_str(&items.join(", "));
    o.push_str(" FROM ");
    for f in &s.from {
        if !f.join.is_empty() {
            o.push(' ');
            o.push_str(f.join);
            o.push(' ');
        }
        let mut fin = false;
        match &f.src {
            Src::Table(n) => {
                fin = n.ends_with("#F");
                o.push_str(n.trim_end_matches("#F"))
            }
            Src::Remote(n) => {
                fin = n.ends_with("#F");
                o.push_str(&format!("remote('127.0.0.{{1,2}}:{tcp}', currentDatabase(), {})", n.trim_end_matches("#F")))
            }
            Src::Sub(q) => o.push_str(&format!("({})", render_q(q, tcp))),
        }
        o.push_str(" AS ");
        o.push_str(&f.alias);
        if fin {
            o.push_str(" FINAL");
        }
        if let Some(c) = &f.on {
            o.push_str(" ON ");
            o.push_str(&render_e(c, tcp));
        }
    }
    if let Some((a, al, left)) = &s.array_join {
        o.push_str(&format!(" {}ARRAY JOIN {} AS {al}", if *left { "LEFT " } else { "" }, render_e(a, tcp)));
    }
    if let Some(w) = &s.where_ {
        o.push_str(if s.prewhere { " PREWHERE " } else { " WHERE " });
        o.push_str(&render_e(w, tcp));
    }
    if !s.group.is_empty() {
        let keys: Vec<String> = s.group.iter().map(|k| render_e(k, tcp)).collect();
        match &s.group_mod {
            GroupMod::Sets(sets) => {
                let ss: Vec<String> = sets.iter().map(|st| format!("({})", st.iter().filter(|&&i| i < keys.len()).map(|&i| keys[i].clone()).collect::<Vec<_>>().join(", "))).collect();
                o.push_str(&format!(" GROUP BY GROUPING SETS ({})", ss.join(", ")));
            }
            m => {
                o.push_str(" GROUP BY ");
                o.push_str(&keys.join(", "));
                o.push_str(match m {
                    GroupMod::Totals => " WITH TOTALS",
                    GroupMod::Rollup => " WITH ROLLUP",
                    GroupMod::Cube => " WITH CUBE",
                    GroupMod::RollupTotals => " WITH ROLLUP WITH TOTALS",
                    _ => "",
                });
            }
        }
    }
    if let Some(h) = &s.having {
        o.push_str(" HAVING ");
        o.push_str(&render_e(h, tcp));
    }
    if let Some(h) = &s.qualify {
        o.push_str(" QUALIFY ");
        o.push_str(&render_e(h, tcp));
    }
    o
}

fn render_body(b: &Body, tcp: u32) -> String {
    match b {
        Body::Sel(s) => render_sel(s, tcp),
        Body::Set(op, l, r) => format!("({}) {op} ({})", render_body(l, tcp), render_body(r, tcp)),
    }
}

pub fn render_q(q: &Query, tcp: u32) -> String {
    let mut o = String::new();
    if !q.ctes.is_empty() {
        let cs: Vec<String> = q.ctes.iter().map(|(n, c)| format!("{n} AS ({})", render_q(c, tcp))).collect();
        o.push_str("WITH ");
        o.push_str(&cs.join(", "));
        o.push(' ');
    }
    let mut body = render_body(&q.body, tcp);
    if matches!(q.body, Body::Set(..)) && !q.ctes.is_empty() {
        // `WITH x AS (..) (SELECT ..) UNION (..)` does not parse
        body = format!("SELECT * FROM ({body})");
    }
    match &q.order {
        None => o.push_str(&body),
        Some(ord) => {
            // wrap: ORDER BY after a set operation would bind to its last SELECT only
            if matches!(q.body, Body::Set(..)) && q.ctes.is_empty() {
                o.push_str(&format!("SELECT * FROM ({body})"));
            } else {
                o.push_str(&body);
            }
            let cols: Vec<String> = ord.dirs.iter().enumerate().map(|(i, d)| format!("o{i} {d}")).collect();
            o.push_str(" ORDER BY ");
            match &ord.key {
                Some(k) => o.push_str(k),
                None => o.push_str(&cols.join(", ")),
            }
            if let Some(n) = ord.limit_by {
                o.push_str(&format!(" LIMIT {n} BY o0"));
            }
            if let Some((l, off)) = ord.limit {
                o.push_str(&format!(" LIMIT {l}"));
                if off > 0 {
                    o.push_str(&format!(" OFFSET {off}"));
                }
                if ord.ties {
                    o.push_str(" WITH TIES");
                }
            }
        }
    }
    o
}

pub fn render_setup(ts: &[Table]) -> Vec<String> {
    let mut out = vec![];
    for t in ts {
        // SYNC: Atomic databases otherwise keep every dropped table for 8 minutes (a restart then loads thousands)
        out.push(format!("DROP TABLE IF EXISTS {} SYNC", t.name));
        let mut cols: Vec<String> = t.cols.iter().enumerate().map(|(i, c)| format!("c{i} {}", c.sql())).collect();
        if let Some(p) = &t.proj {
            cols.push(format!("PROJECTION p0 ({p})"));
        }
        if let Some((c, k)) = &t.skip {
            cols.push(format!("INDEX i0 c{c} TYPE {k} GRANULARITY 1"));
        }
        let engine = match &t.engine {
            Engine::Memory => "Memory".to_string(),
            Engine::RMT { order } => format!(
                "ReplacingMergeTree ORDER BY ({}) SETTINGS index_granularity = 4",
                order.iter().map(|i| format!("c{i}")).collect::<Vec<_>>().join(", ")
            ),
            Engine::Log => "Log".to_string(),
            Engine::MT { order, part, gran, wide } => {
                let ob = if order.is_empty() { "tuple()".to_string() } else { format!("({})", order.iter().map(|i| format!("c{i}")).collect::<Vec<_>>().join(", ")) };
                let pb = part
                    .map(|p| match t.cols[p].ty() {
                        S => format!(" PARTITION BY length(c{p})"),
                        D => format!(" PARTITION BY toYYYYMM(c{p})"),
                        _ => format!(" PARTITION BY c{p} % 3"),
                    })
                    .unwrap_or_default();
                // (the number_of_free_entries_* settings only fit the small background pool of the test server)
                format!("MergeTree{pb} ORDER BY {ob} SETTINGS index_granularity = {gran}, min_bytes_for_wide_part = {}{}, number_of_free_entries_in_pool_to_execute_mutation = 2, number_of_free_entries_in_pool_to_lower_max_size_of_merge = 2, number_of_free_entries_in_pool_to_execute_optimize_entire_partition = 2", if *wide { "0" } else { "'10M'" }, if t.post.iter().any(|p| p.starts_with("UPDATE")) { ", enable_block_number_column = 1, enable_block_offset_column = 1" } else { "" })
            }
        };
        out.push(format!("CREATE TABLE {} ({}) ENGINE = {}", t.name, cols.join(", "), engine));
        for f in &t.fills {
            match f {
                Fill::Rows(rows) if rows.is_empty() => {}
                Fill::Rows(rows) => {
                    // values() instead of VALUES: the Values format takes ~60 ms per statement on
                    // negative numbers in arrays (template deduction), values() ~10 ms
                    let vs: Vec<String> = rows.iter().map(|r| format!("({})", r.join(", "))).collect();
                    let schema: Vec<String> = t.cols.iter().enumerate().map(|(i, c)| format!("c{i} {}", c.sql())).collect();
                    out.push(format!("INSERT INTO {} SELECT * FROM values('{}', {})", t.name, schema.join(", "), vs.join(", ")));
                }
                Fill::Range(n, ex) => out.push(format!("INSERT INTO {} SELECT {} FROM numbers({n})", t.name, ex.join(", "))),
            }
        }
        out.extend(t.post.iter().cloned());
    }
    out
}

// ---------------------------------------------------------------- shrinking

fn cands_e(x: &E) -> Vec<E> {
    let mut out = vec![];
    let simple = x.ty.simple();
    if !matches!(&x.k, K::Lit(l) if l == simple) && !matches!(x.k, K::Agg(..) | K::Win(..)) {
        out.push(e(x.ty, K::Lit(simple.into())));
    }
    let args: &[E] = match &x.k {
        K::Op(_, a) | K::Agg(_, a) | K::Win(_, a, _) | K::Sub(_, a, _) => a,
        _ => &[],
    };
    for a in args {
        if a.ty == x.ty && !matches!(x.k, K::Agg(..) | K::Win(..)) {
            out.push(a.clone());
        }
    }
    for (i, a) in args.iter().enumerate() {
        for c in cands_e(a) {
            let mut y = x.clone();
            match &mut y.k {
                K::Op(_, v) | K::Agg(_, v) | K::Win(_, v, _) | K::Sub(_, v, _) => v[i] = c,
                _ => unreachable!(),
            }
            out.push(y);
        }
    }
    if let K::Sub(t, a, q) = &x.k {
        for c in cands_q(q) {
            out.push(e(x.ty, K::Sub(t.clone(), a.clone(), Box::new(c))));
        }
    }
    out
}

fn cands_sel(s: &Select) -> Vec<Select> {
    let mut out = vec![];
    let mut push = |f: &dyn Fn(&mut Select)| {
        let mut y = s.clone();
        f(&mut y);
        out.push(y);
    };
    if s.distinct {
        push(&|y| y.distinct = false);
    }
    if s.where_.is_some() {
        push(&|y| y.where_ = None);
    }
    if s.having.is_some() {
        push(&|y| y.having = None);
    }
    if s.qualify.is_some() {
        push(&|y| y.qualify = None);
    }
    if s.prewhere {
        push(&|y| y.prewhere = false);
    }
    if s.array_join.is_some() {
        push(&|y| y.array_join = None);
    }
    if s.group_mod != GroupMod::None {
        push(&|y| y.group_mod = GroupMod::None);
    }
    if let GroupMod::Sets(st) = &s.group_mod {
        if st.len() > 1 {
            for i in 0..st.len() {
                push(&|y| {
                    if let GroupMod::Sets(v) = &mut y.group_mod {
                        v.remove(i);
                    }
                });
            }
        }
    }
    for i in 0..s.group.len() {
        if !matches!(s.group_mod, GroupMod::Sets(_)) {
            push(&|y| {
                y.group.remove(i);
            });
        }
    }
    for i in 1..s.from.len() {
        push(&|y| {
            y.from.remove(i);
        });
        if s.from[i].join != "INNER JOIN" && s.from[i].on.is_some() {
            push(&|y| y.from[i].join = "INNER JOIN");
        }
        if s.from[i].on.is_some() {
            push(&|y| {
                y.from[i].join = "CROSS JOIN";
                y.from[i].on = None;
            });
        }
    }
    if s.from.len() > 1 {
        push(&|y| {
            y.from.remove(0);
            y.from[0].join = "";
            y.from[0].on = None;
        });
    }
    for i in 0..s.from.len() {
        if let Src::Remote(n) = &s.from[i].src {
            // (keeps the FINAL marker)
            let n = n.clone();
            push(&|y| y.from[i].src = Src::Table(n.clone()));
        }
    }
    let mut each = |v: &[E], set: &dyn Fn(&mut Select, usize, E)| {
        for i in 0..v.len() {
            for c in cands_e(&v[i]) {
                let mut y = s.clone();
                set(&mut y, i, c);
                out.push(y);
            }
        }
    };
    each(&s.items, &|y, i, c| y.items[i] = c);
    each(&s.group, &|y, i, c| y.group[i] = c);
    if let Some(w) = &s.where_ {
        each(std::slice::from_ref(w), &|y, _, c| y.where_ = Some(c));
    }
    if let Some(w) = &s.having {
        each(std::slice::from_ref(w), &|y, _, c| y.having = Some(c));
    }
    for i in 0..s.from.len() {
        if let Some(w) = &s.from[i].on {
            for c in cands_e(w) {
                let mut y = s.clone();
                y.from[i].on = Some(c);
                out.push(y);
            }
        }
        if let Src::Sub(q) = &s.from[i].src {
            for c in cands_q(q) {
                let mut y = s.clone();
                y.from[i].src = Src::Sub(Box::new(c));
                out.push(y);
            }
        }
    }
    out
}

fn cands_body(b: &Body) -> Vec<Body> {
    match b {
        Body::Sel(s) => cands_sel(s).into_iter().map(|s| Body::Sel(Box::new(s))).collect(),
        Body::Set(o, l, r) => {
            let mut out = vec![(**l).clone(), (**r).clone()];
            if *o != "UNION ALL" {
                out.push(Body::Set("UNION ALL", l.clone(), r.clone()));
            }
            for c in cands_body(l) {
                out.push(Body::Set(o, Box::new(c), r.clone()));
            }
            for c in cands_body(r) {
                out.push(Body::Set(o, l.clone(), Box::new(c)));
            }
            out
        }
    }
}

fn cands_q(q: &Query) -> Vec<Query> {
    let mut out = vec![];
    if let Some(o) = &q.order {
        out.push(Query { order: None, ..q.clone() });
        if o.limit_by.is_some() {
            let mut y = q.clone();
            y.order.as_mut().unwrap().limit_by = None;
            out.push(y);
        }
        if let Some((l, off)) = o.limit {
            let mut y = q.clone();
            y.order.as_mut().unwrap().limit = None;
            out.push(y);
            if off > 0 {
                let mut y = q.clone();
                y.order.as_mut().unwrap().limit = Some((l, 0));
                out.push(y);
            }
        }
    }
    for i in 0..q.ctes.len() {
        for c in cands_q(&q.ctes[i].1) {
            let mut y = q.clone();
            y.ctes[i].1 = c;
            out.push(y);
        }
    }
    for b in cands_body(&q.body) {
        out.push(Query { body: b, ..q.clone() });
    }
    out
}

pub fn shrink_case(c: &Case, visit: &mut dyn FnMut(Case) -> ControlFlow<()>) -> ControlFlow<()> {
    // localize the setting: halves, then single settings
    if c.variant.len() > 1 {
        let h = c.variant.len() / 2;
        visit(Case { variant: c.variant[..h].to_vec(), ..c.clone() })?;
        visit(Case { variant: c.variant[h..].to_vec(), ..c.clone() })?;
        if c.variant.len() <= 4 {
            for v in &c.variant {
                visit(Case { variant: vec![*v], ..c.clone() })?;
            }
        }
    }
    if !c.base.is_empty() {
        visit(Case { base: vec![], ..c.clone() })?;
    }
    for (i, t) in c.tables.iter().enumerate() {
        let mut with = |f: &dyn Fn(&mut Table)| {
            let mut y = c.clone();
            f(&mut y.tables[i]);
            visit(y)
        };
        if !t.post.is_empty() {
            with(&|t| t.post.clear())?;
        }
        if t.proj.is_some() {
            with(&|t| t.proj = None)?;
        }
        if t.skip.is_some() {
            with(&|t| t.skip = None)?;
        }
        if t.fills.len() > 1 {
            for k in 0..t.fills.len() {
                with(&|t| {
                    t.fills.remove(k);
                })?;
            }
        }
        if let Engine::RMT { .. } = &t.engine {
            with(&|t| t.engine = Engine::MT { order: vec![], part: None, gran: 8192, wide: false })?;
        }
        if let Engine::MT { order, part, gran, wide } = &t.engine {
            let (o, p, g, w) = (order.clone(), *part, *gran, *wide);
            if p.is_some() {
                with(&|t| t.engine = Engine::MT { order: o.clone(), part: None, gran: g, wide: w })?;
            }
            if !o.is_empty() {
                with(&|t| t.engine = Engine::MT { order: vec![], part: p, gran: g, wide: w })?;
            }
            if g != 8192 {
                with(&|t| t.engine = Engine::MT { order: o.clone(), part: p, gran: 8192, wide: w })?;
            }
            if w {
                with(&|t| t.engine = Engine::MT { order: o.clone(), part: p, gran: g, wide: false })?;
            }
            with(&|t| t.engine = Engine::Memory)?;
        }
        for k in 0..t.fills.len() {
            match &t.fills[k] {
                Fill::Range(n, ex) if *n > 1 => {
                    let (n, ex) = (*n, ex.clone());
                    with(&|t| t.fills[k] = Fill::Range(n / 2, ex.clone()))?;
                    if n > 20 {
                        with(&|t| t.fills[k] = Fill::Range(n / 10, ex.clone()))?;
                    }
                }
                Fill::Rows(rows) if !rows.is_empty() => {
                    let rows = rows.clone();
                    if rows.len() > 1 {
                        let h = rows.len() / 2;
                        with(&|t| t.fills[k] = Fill::Rows(rows[..h].to_vec()))?;
                        with(&|t| t.fills[k] = Fill::Rows(rows[h..].to_vec()))?;
                    }
                    for r in 0..rows.len() {
                        with(&|t| {
                            let mut v = rows.clone();
                            v.remove(r);
                            t.fills[k] = Fill::Rows(v)
                        })?;
                    }
                }
                _ => {}
            }
        }
    }
    for q in cands_q(&c.query) {
        visit(Case { query: q, ..c.clone() })?;
    }
    ControlFlow::Continue(())
}
