#include <Client/BuzzHouse/Generator/QueryOracle.h>
#include <Common/ErrorCodes.h>
#include <Common/Exception.h>
#include <Common/checkStackSize.h>
#include <Common/re2.h>

namespace DB
{
namespace ErrorCodes
{
extern const int BUZZHOUSE_ORACLE;
}
}

namespace BuzzHouse
{

const DB::Strings QueryOracle::oracleFormats = {"CSV", "TabSeparated", "Values"};

static void setColumnRef(Expr * expr, const String & column)
{
    expr->mutable_comp_expr()->mutable_expr_stc()->mutable_col()->mutable_path()->mutable_col()->set_column(column);
}

/// Adds `count() AS alias` to the result columns
static void addCountColumn(SelectStatementCore * ssc, const String & alias)
{
    ExprColAlias * eca = ssc->add_result_columns()->mutable_eca();

    eca->mutable_expr()->mutable_comp_expr()->mutable_func_call()->mutable_func()->set_catalog_func("count");
    eca->mutable_col_alias()->set_column(alias);
}

/// Sets `expr` to `pred = TRUE` with a random WHERE predicate
void QueryOracle::generateTruePredicate(RandomGenerator & rg, StatementGenerator & gen, Expr * expr)
{
    BinaryExpr * bexpr = expr->mutable_comp_expr()->mutable_binary_expr();

    bexpr->set_op(BinaryOperator::BINOP_EQ);
    bexpr->mutable_rhs()->mutable_lit_val()->mutable_special_val()->set_val(SpecialVal_SpecialValEnum::SpecialVal_SpecialValEnum_VAL_TRUE);
    gen.generateWherePredicate(rg, bexpr->mutable_lhs());
}

static bool isSystemDatabase(const ExprSchemaTable & est)
{
    return est.has_database()
        && (est.database().value() == "system" || est.database().value() == "INFORMATION_SCHEMA"
            || est.database().value() == "information_schema");
}

/// Adds each column as result column `aN`, ordered by all of them in random directions
template <typename T, typename F>
static void addOrderedDumpColumns(RandomGenerator & rg, SelectStatementCore * ssc, const T & cols, F && set_column)
{
    uint32_t col_idx = 0;
    OrderByList * obs = ssc->mutable_orderby()->mutable_olist();

    for (const auto & col : cols)
    {
        ExprOrderingTerm * eot = col_idx == 0 ? obs->mutable_ord_term() : obs->add_extra_ord_terms();
        const String alias = "a" + std::to_string(col_idx);
        ++col_idx;
        ExprColAlias * eca = ssc->add_result_columns()->mutable_eca();

        set_column(col, eca->mutable_expr());
        eca->mutable_col_alias()->set_column(alias);
        setColumnRef(eot->mutable_expr(), alias);
        if (rg.nextBool())
        {
            eot->set_asc_desc(rg.nextBool() ? AscDesc::ASC : AscDesc::DESC);
        }
        if (rg.nextBool())
        {
            eot->set_nulls_order(
                rg.nextBool() ? ExprOrderingTerm_NullsOrder::ExprOrderingTerm_NullsOrder_FIRST
                              : ExprOrderingTerm_NullsOrder::ExprOrderingTerm_NullsOrder_LAST);
        }
    }
}

void QueryOracle::addOrderedTableDumpColumns(
    RandomGenerator & rg, StatementGenerator & gen, const std::unordered_map<String, SQLColumn> & cols, SelectStatementCore * ssc)
{
    gen.flatTableColumnPath(0, cols, [](const SQLColumn & c) { return c.canBeInserted(); });
    addOrderedDumpColumns(rg, ssc, gen.entries, [&gen](const ColumnPathChain & entry, Expr * expr) { gen.columnPathRef(entry, expr); });
    gen.entries.clear();
}

/// Deterministic generation with `FINAL` for an oracle, undone at exit. With `new_level` it starts
/// a fresh query level and clears levels and CTEs at exit; `engine_udf` is restored to allowed
class QueryOracle::OracleGenerationScope
{
private:
    StatementGenerator & gen;
    const bool new_level;
    const bool restore_engine_udf;

public:
    OracleGenerationScope(StatementGenerator & g, const bool nlevel, const std::optional<bool> engine_udf = std::nullopt)
        : gen(g)
        , new_level(nlevel)
        , restore_engine_udf(engine_udf.has_value())
    {
        if (engine_udf.has_value())
        {
            gen.setAllowEngineUDF(engine_udf.value());
        }
        gen.setAllowNotDetermistic(false);
        gen.enforceFinal(true);
        gen.resetAliasCounter();
        if (new_level)
        {
            gen.levels[gen.current_level] = QueryLevel(gen.current_level);
        }
    }

    ~OracleGenerationScope()
    {
        if (new_level)
        {
            gen.levels.clear();
            gen.ctes.clear();
        }
        gen.setAllowNotDetermistic(true);
        gen.enforceFinal(false);
        if (restore_engine_udf)
        {
            gen.setAllowEngineUDF(true);
        }
    }
};

/// Disables aggregate and window functions on the current level, restored at exit
class QueryOracle::NoAggregatesScope
{
private:
    StatementGenerator & gen;
    const bool prev_allow_aggregates;
    const bool prev_allow_window_funcs;

public:
    explicit NoAggregatesScope(StatementGenerator & g)
        : gen(g)
        , prev_allow_aggregates(g.levels[g.current_level].allow_aggregates)
        , prev_allow_window_funcs(g.levels[g.current_level].allow_window_funcs)
    {
        gen.levels[gen.current_level].allow_aggregates = gen.levels[gen.current_level].allow_window_funcs = false;
    }

    ~NoAggregatesScope()
    {
        gen.levels[gen.current_level].allow_aggregates = prev_allow_aggregates;
        gen.levels[gen.current_level].allow_window_funcs = prev_allow_window_funcs;
    }
};

void QueryOracle::setOracleOutFile(TopSelect * ts, const String & format) const
{
    ts->set_format(format);
    const auto err = std::filesystem::remove(qcfile);
    UNUSED(err);
    ts->mutable_intofile()->set_path(qcfile.generic_string());
    ts->mutable_intofile()->set_step(SelectIntoFile_SelectIntoFileStep::SelectIntoFile_SelectIntoFileStep_TRUNCATE);
}

void QueryOracle::finishSettings(SettingValues * svs)
{
    /// Wait for mutations to finish. Also reset lake time travel: a session-level
    /// `SET iceberg_snapshot_id/iceberg_timestamp_ms` (or the DeltaLake/Paimon version pins)
    /// makes every read see an old snapshot, so an oracle comparing counts before/after an
    /// INSERT gets a false mismatch (and the pinned id is unreplayable - snapshot ids are
    /// random per run). The Iceberg pins trigger on the setting's `changed` flag, so the
    /// reset must be the `DEFAULT` keyword - assigning the default value would keep the
    /// setting `changed` and pin a nonexistent snapshot. Delta/Paimon pins are value-based
    /// (-1 = latest), where `DEFAULT` works as well.
    /// `engine_file_truncate_on_insert` keeps the `file()` dump idempotent: without it a
    /// re-run appends a second copy of the rows and the digest comparison gets a false mismatch.
    /// `ast_fuzzer_runs` stops the server-side AST fuzzer from running fuzzed copies of an oracle step, e.g. of a
    /// re-insert, which would change the data between the compared steps.
    static const std::unordered_map<String, String> toSet
        = {{"alter_sync", "2"},
           {"apply_deleted_mask", "1"},
           {"apply_patch_parts", "1"},
           {"ast_fuzzer_runs", "0"},
           {"delta_lake_snapshot_end_version", "DEFAULT"},
           {"delta_lake_snapshot_start_version", "DEFAULT"},
           {"delta_lake_snapshot_version", "DEFAULT"},
           {"engine_file_truncate_on_insert", "1"},
           {"iceberg_snapshot_id", "DEFAULT"},
           {"iceberg_timestamp_ms", "DEFAULT"},
           {"lightweight_deletes_sync", "2"},
           {"mutations_sync", "2"},
           {"paimon_target_snapshot_id", "DEFAULT"}};
    for (const auto & [key, val] : toSet)
    {
        StatementGenerator::appendSetting(svs, key, val);
    }
}

void QueryOracle::reattachSteps(
    RandomGenerator & rg,
    StatementGenerator & gen,
    const SQLBase & obj,
    const SQLObject sobject,
    std::vector<SQLQuery> & intermediate_queries)
{
    SQLQuery next;
    SQLQuery next2;
    const std::optional<String> & cluster = obj.getCluster();
    Detach * det = next.mutable_single_query()->mutable_explain()->mutable_inner_query()->mutable_detach();
    Attach * att = next2.mutable_single_query()->mutable_explain()->mutable_inner_query()->mutable_attach();

    det->set_sobject(sobject);
    att->set_sobject(sobject);
    obj.setName(det->mutable_object()->mutable_est(), false);
    obj.setName(att->mutable_object()->mutable_est(), false);

    det->set_permanently(rg.nextBool());
    det->set_sync(true);
    if (cluster.has_value())
    {
        det->mutable_cluster()->set_cluster(cluster.value());
        att->mutable_cluster()->set_cluster(cluster.value());
    }
    if (rg.nextSmallNumber() < 4)
    {
        gen.generateSettingValues(rg, formatSettings, det->mutable_setting_values());
    }
    if (rg.nextSmallNumber() < 4)
    {
        gen.generateSettingValues(rg, formatSettings, att->mutable_setting_values());
    }
    /// A session `SET` of the change data feed versions makes every object storage engine refuse to attach
    finishSettings(att->mutable_setting_values());
    intermediate_queries.emplace_back(next);
    intermediate_queries.emplace_back(next2);
}

void QueryOracle::backupRestoreSteps(
    RandomGenerator & rg,
    StatementGenerator & gen,
    FuzzConfig & fc,
    const SQLBase & obj,
    const SQLObject sobject,
    std::vector<SQLQuery> & intermediate_queries)
{
    SQLQuery next;
    SQLQuery next3;
    const std::optional<String> & cluster = obj.getCluster();
    std::optional<String> bcluster;
    BackupRestore * bac = next.mutable_single_query()->mutable_explain()->mutable_inner_query()->mutable_backup_restore();
    BackupRestore * res = next3.mutable_single_query()->mutable_explain()->mutable_inner_query()->mutable_backup_restore();
    BackupRestoreObject * baco = bac->mutable_backup_element()->mutable_bobject();
    const String dname = obj.getDatabaseName();
    const String tname = obj.getBaseName();
    const bool has_partitions = obj.isMergeTreeFamily() && fc.tableHasPartitions(false, dname, tname);

    fc.logRestorePlan(rg, obj, sobject);

    bac->set_command(BackupRestore_BackupCommand_BACKUP);
    res->set_command(BackupRestore_BackupCommand_RESTORE);

    obj.setName(baco->mutable_object()->mutable_est(), false);
    bcluster = gen.backupOrRestoreObject(baco, sobject, obj);
    if (bcluster.has_value())
    {
        bac->mutable_cluster()->set_cluster(bcluster.value());
        res->mutable_cluster()->set_cluster(bcluster.value());
    }
    if (has_partitions && rg.nextSmallNumber() < 4)
    {
        baco->add_partitions()->set_partition_id(fc.tableGetRandomPartitionOrPart(rg.nextInFullRange(), false, true, dname, tname));
    }

    gen.setBackupOut(rg, bac->mutable_out());
    res->mutable_out()->CopyFrom(bac->out());
    res->mutable_backup_element()->mutable_bobject()->CopyFrom(bac->backup_element().bobject());

    bac->set_sync(BackupRestore_SyncOrAsync_SYNC);
    res->set_sync(BackupRestore_SyncOrAsync_SYNC);
    auto maybeAddSettings = [&](BackupRestore * br, const std::unordered_map<String, CHSetting> & settings)
    {
        if (rg.nextSmallNumber() < 4)
        {
            gen.generateSettingValues(rg, settings, br->mutable_setting_values());
            StatementGenerator::appendSetting(br->mutable_setting_values(), "structure_only", "0");
        }
        if (rg.nextSmallNumber() < 4)
        {
            gen.generateSettingValues(rg, formatSettings, br->mutable_setting_values());
        }
    };
    maybeAddSettings(bac, backupSettings);
    gen.maybeUsePackedBackup(rg, bac);
    maybeAddSettings(res, restoreSettings);

    intermediate_queries.emplace_back(next);
    if (sobject == SQLObject::TABLE)
    {
        if (baco->partitions_size() == 0)
        {
            SQLQuery next2;
            Truncate * trunc = next2.mutable_single_query()->mutable_explain()->mutable_inner_query()->mutable_trunc();

            obj.setName(trunc->mutable_est(), false);
            if (cluster.has_value())
            {
                trunc->mutable_cluster()->set_cluster(cluster.value());
            }
            intermediate_queries.emplace_back(next2);
        }
    }
    else
    {
        SQLQuery next2;
        Drop * drp = next2.mutable_single_query()->mutable_explain()->mutable_inner_query()->mutable_drop();

        drp->set_sobject(sobject);
        obj.setName(drp->mutable_object()->mutable_est(), false);
        drp->set_sync(true);
        if (cluster.has_value())
        {
            drp->mutable_cluster()->set_cluster(cluster.value());
        }
        intermediate_queries.emplace_back(next2);
    }
    intermediate_queries.emplace_back(next3);
}

/// Correctness query oracle
/// WHERE_ONLY:       SELECT count() FROM T WHERE pred = TRUE
/// HAVING_ONLY:      SELECT ifNull(SUM(cnt),0) FROM (SELECT count() AS cnt FROM T GROUP BY g HAVING pred(g) = TRUE) sub
/// WHERE_AND_HAVING: SELECT ifNull(SUM(cnt),0) FROM (SELECT count() AS cnt FROM T WHERE pred1 = TRUE GROUP BY g HAVING pred2(g) = TRUE) sub
void QueryOracle::generateCorrectnessTestFirstQuery(RandomGenerator & rg, StatementGenerator & gen, SQLQuery & sq1)
{
    TopSelect * ts = sq1.mutable_single_query()->mutable_explain()->mutable_inner_query()->mutable_select();
    Select * sel = ts->mutable_sel();
    SelectStatementCore * ssc = sel->mutable_select_core();
    FromStatement temp_from;

    oracle_combination = static_cast<OracleCombination>(rg.randomInt<uint32_t>(0, 2));
    can_test_oracle_result = fc.compare_success_results && rg.nextBool();
    const OracleGenerationScope scope(gen, true, !can_test_oracle_result);
    gen.generateFromStatement(rg, std::numeric_limits<uint32_t>::max(), &temp_from);

    const NoAggregatesScope no_aggregates(gen);

    if (oracle_combination != OracleCombination::WHERE_ONLY)
    {
        bool has_available_cols = false;
        for (const auto & entry : gen.levels[gen.current_level].rels)
        {
            if (!entry.cols.empty())
            {
                has_available_cols = true;
                break;
            }
        }
        if (!has_available_cols)
            oracle_combination = OracleCombination::WHERE_ONLY;
    }

    /// In the GROUP BY/HAVING combinations the first query references the GROUP BY
    /// key columns while the second (flat) rewrite references only the predicate
    /// columns. So a column that fails analysis only in the first query (e.g. a
    /// group key that cannot be resolved) makes the two queries differ in success
    /// without any result divergence - a false positive. Only the result is
    /// comparable here, not the success status. WHERE_ONLY keeps the same column
    /// footprint in both queries, so its success comparison stays meaningful.
    can_test_success &= oracle_combination == OracleCombination::WHERE_ONLY;

    if (oracle_combination == OracleCombination::WHERE_ONLY)
    {
        /// WHERE-only path: SELECT count() AS s0 FROM T WHERE pred = TRUE
        ssc->mutable_from()->Swap(&temp_from);
        generateTruePredicate(rg, gen, ssc->mutable_where()->mutable_expr()->mutable_expr());
        addCountColumn(ssc, "s0");
    }
    else
    {
        /// GROUP BY HAVING path: wrap inner SELECT in a subquery
        JoinedTableOrFunction * jtf = ssc->mutable_from()->mutable_tos()->mutable_join_clause()->mutable_tos()->mutable_joined_table();
        Select * inner_sel = jtf->mutable_tof()->mutable_select()->mutable_inner_query()->mutable_select()->mutable_sel();
        SelectStatementCore * inner_ssc = inner_sel->mutable_select_core();
        jtf->mutable_table_alias()->set_value("sub");

        inner_ssc->mutable_from()->Swap(&temp_from);

        if (oracle_combination == OracleCombination::WHERE_AND_HAVING)
        {
            generateTruePredicate(rg, gen, inner_ssc->mutable_where()->mutable_expr()->mutable_expr());
        }

        gen.generateGroupBy(rg, 1, false, false, inner_ssc);
        generateTruePredicate(rg, gen, inner_ssc->mutable_groupby()->mutable_having_expr()->mutable_expr()->mutable_expr());

        /// Inner result: count() AS cnt
        addCountColumn(inner_ssc, "cnt");

        /// Outer result: ifNull(SUM(cnt), 0) AS s0
        ExprColAlias * eca = ssc->add_result_columns()->mutable_eca();
        SQLFuncCall * ifnull_func = eca->mutable_expr()->mutable_comp_expr()->mutable_func_call();
        ifnull_func->mutable_func()->set_catalog_func("ifNull");
        SQLFuncCall * sum_func = ifnull_func->add_args()->mutable_expr()->mutable_comp_expr()->mutable_func_call();
        sum_func->mutable_func()->set_catalog_func("sum");
        setColumnRef(sum_func->add_args()->mutable_expr(), "cnt");
        ifnull_func->add_args()->mutable_expr()->mutable_lit_val()->mutable_special_val()->set_val(
            SpecialVal_SpecialValEnum::SpecialVal_SpecialValEnum_VAL_ZERO);
        eca->mutable_col_alias()->set_column("s0");
    }

    finishSettings(sel->mutable_setting_values());
    setOracleOutFile(ts, "CSV");
}

/// WHERE_ONLY:       SELECT ifNull(SUM(pred = TRUE), 0) FROM T
/// HAVING_ONLY:      SELECT ifNull(SUM(having_pred = TRUE), 0) FROM T
/// WHERE_AND_HAVING: SELECT ifNull(SUM(having_pred = TRUE), 0) FROM T WHERE where_pred = TRUE
void QueryOracle::generateCorrectnessTestSecondQuery(SQLQuery & sq1, SQLQuery & sq2)
{
    TopSelect * ts = sq2.mutable_single_query()->mutable_explain()->mutable_inner_query()->mutable_select();
    Select * sel2 = ts->mutable_sel();
    SelectStatementCore * ssc2 = sel2->mutable_select_core();
    ExprColAlias * eca = ssc2->add_result_columns()->mutable_eca();
    SQLFuncCall * sfc1 = eca->mutable_expr()->mutable_comp_expr()->mutable_func_call();
    SQLFuncCall * sfc2 = sfc1->add_args()->mutable_expr()->mutable_comp_expr()->mutable_func_call();

    eca->mutable_col_alias()->set_column("s0");
    sfc1->mutable_func()->set_catalog_func("ifNull");
    sfc1->add_args()->mutable_expr()->mutable_lit_val()->mutable_special_val()->set_val(
        SpecialVal_SpecialValEnum::SpecialVal_SpecialValEnum_VAL_ZERO);
    sfc2->mutable_func()->set_catalog_func("sum");

    if (oracle_combination == OracleCombination::WHERE_ONLY)
    {
        /// WHERE-only: extract pred and FROM from sq1's SSC
        Select & sel1 = *sq1.mutable_single_query()->mutable_explain()->mutable_inner_query()->mutable_select()->mutable_sel();
        SelectStatementCore & ssc1 = *sel1.mutable_select_core();

        ssc2->set_allocated_from(ssc1.release_from());
        sfc2->add_args()->set_allocated_expr(ssc1.mutable_where()->mutable_expr()->release_expr());
        sel2->set_allocated_setting_values(sel1.release_setting_values());
    }
    else
    {
        /// GROUP BY HAVING: extract FROM, WHERE, and HAVING pred from the inner subquery
        SelectStatementCore & inner_ssc = *sq1.mutable_single_query()
                                               ->mutable_explain()
                                               ->mutable_inner_query()
                                               ->mutable_select()
                                               ->mutable_sel()
                                               ->mutable_select_core()
                                               ->mutable_from()
                                               ->mutable_tos()
                                               ->mutable_join_clause()
                                               ->mutable_tos()
                                               ->mutable_joined_table()
                                               ->mutable_tof()
                                               ->mutable_select()
                                               ->mutable_inner_query()
                                               ->mutable_select()
                                               ->mutable_sel()
                                               ->mutable_select_core();
        ssc2->set_allocated_from(inner_ssc.release_from());
        sfc2->add_args()->set_allocated_expr(inner_ssc.mutable_groupby()->mutable_having_expr()->mutable_expr()->release_expr());
        if (inner_ssc.has_where())
            ssc2->set_allocated_where(inner_ssc.release_where());

        Select & sel1 = *sq1.mutable_single_query()->mutable_explain()->mutable_inner_query()->mutable_select()->mutable_sel();
        sel2->set_allocated_setting_values(sel1.release_setting_values());
    }
    setOracleOutFile(ts, sq1.single_query().explain().inner_query().select().format());
}

/// Roundtrip oracle
/// Query 1: SELECT count() FROM <from_clause> WHERE col IS NOT NULL  (baseline: non-null rows)
/// Query 2: SELECT count() FROM <from_clause> WHERE roundtrip(col) = col  (must equal query 1)
///
/// Detects bugs where an encoding/encryption function fails to preserve data through a
/// round-trip: if roundtrip(col) != col for any non-null row the counts diverge.
///
/// Roundtrip predicates evaluate to NULL when col IS NULL (NULL = x is NULL, not TRUE),
/// so sq2's WHERE naturally excludes NULL rows just like sq1's IS NOT NULL filter.
/// This makes the oracle correct for Nullable columns without special-casing.
///
/// For non-String types the predicate wraps the value in `toString` so that hex/base64
/// functions always receive a String argument. When the column type is unknown (subquery
/// columns have tp == nullptr), `toString` is applied unconditionally.
void QueryOracle::generateRoundtripOracleQueries(RandomGenerator & rg, StatementGenerator & gen, SQLQuery & sq1, SQLQuery & sq2)
{
    can_test_oracle_result = fc.compare_success_results;
    can_test_success = false; /// Don't compare query success, queries are different

    TopSelect * ts1 = sq1.mutable_single_query()->mutable_explain()->mutable_inner_query()->mutable_select();
    Select * sel1 = ts1->mutable_sel();
    SelectStatementCore * ssc1 = sel1->mutable_select_core();
    /// Generate a random expression and serialize it to SQL
    Expr rand_expr;

    {
        const OracleGenerationScope scope(gen, true);
        const auto u = gen.generateFromStatement(rg, std::numeric_limits<uint32_t>::max(), ssc1->mutable_from());
        UNUSED(u);

        const NoAggregatesScope no_aggregates(gen);
        gen.generateExpression(rg, &rand_expr);
    }

    String col_ref;
    SQLExprToString(col_ref, rand_expr);
    const String val = fmt::format("toString({})", col_ref);

    /// Choose roundtrip function pair
    String roundtrip_pred;
    switch (rg.randomInt<uint32_t>(0, 4))
    {
        case 0:
            /// hex/unhex
            roundtrip_pred = fmt::format("unhex(hex({0})) = {0}", val);
            break;
        case 1:
            /// bin/unbin
            roundtrip_pred = fmt::format("unbin(bin({0})) = {0}", val);
            break;
        case 2:
            /// baseEncode/Decode
            {
                static const std::vector<String> base_variants = {"32", "58", "64"};
                roundtrip_pred = fmt::format("base{0}Decode(base{0}Encode({1})) = {1}", rg.pickRandomly(base_variants), val);
            }
            break;
        case 3:
            /// reverse
            roundtrip_pred = fmt::format("reverse(reverse({0})) = {0}", val);
            break;
        default: {
            /// AES encrypt/decrypt — exercises all cipher modes, key sizes, and IV requirements
            struct CipherSpec
            {
                const char * name;
                uint32_t key_bytes; /// 16 = aes-128, 24 = aes-192, 32 = aes-256
                uint32_t iv_bytes; /// 0 = ECB (no IV), 16 = CBC/CFB128/OFB, 12 = GCM
            };
            static const std::vector<CipherSpec> ciphers = {
                {"aes-128-ecb", 16, 0},
                {"aes-192-ecb", 24, 0},
                {"aes-256-ecb", 32, 0},
                {"aes-128-cbc", 16, 16},
                {"aes-192-cbc", 24, 16},
                {"aes-256-cbc", 32, 16},
                {"aes-128-cfb128", 16, 16},
                {"aes-192-cfb128", 24, 16},
                {"aes-256-cfb128", 32, 16},
                {"aes-128-ofb", 16, 16},
                {"aes-192-ofb", 24, 16},
                {"aes-256-ofb", 32, 16},
                {"aes-128-gcm", 16, 12},
                {"aes-192-gcm", 24, 12},
                {"aes-256-gcm", 32, 12},
            };
            const CipherSpec & spec = rg.pickRandomly(ciphers);

            auto gen_hex = [&](uint32_t bytes) -> String
            {
                String hex;
                for (uint32_t i = 0; i < bytes; i++)
                    hex += fmt::format("{:02x}", rg.randomInt<uint8_t>(0, 255));
                return hex;
            };
            const String key_hex = gen_hex(spec.key_bytes);

            if (spec.iv_bytes == 0)
            {
                roundtrip_pred
                    = fmt::format("decrypt('{2}', encrypt('{2}', {0}, unhex('{1}')), unhex('{1}')) = {0}", val, key_hex, spec.name);
            }
            else
            {
                const String iv_hex = gen_hex(spec.iv_bytes);
                roundtrip_pred = fmt::format(
                    "decrypt('{3}', encrypt('{3}', {0}, unhex('{1}'), unhex('{2}')), unhex('{1}'), unhex('{2}')) = {0}",
                    val,
                    key_hex,
                    iv_hex,
                    spec.name);
            }
            break;
        }
    }

    /// Build sq1: SELECT count() AS c0 FROM <from_clause> WHERE col IS NOT NULL (baseline)
    addCountColumn(ssc1, "s0");
    ssc1->mutable_where()->mutable_expr()->mutable_expr()->mutable_lit_val()->set_no_quote_str(fmt::format("{} IS NOT NULL", col_ref));
    finishSettings(sel1->mutable_setting_values());
    setOracleOutFile(ts1, "CSV");

    /// Build sq2: SELECT count() FROM <from_clause> WHERE col IS NOT NULL AND roundtrip(col) = col
    /// The explicit IS NOT NULL guard is necessary because for Dynamic columns toString(NULL) returns ''
    /// rather than NULL, so the roundtrip predicate would evaluate to TRUE for NULL rows and diverge
    /// from sq1's IS NOT NULL baseline.  For Nullable columns this guard is redundant but harmless.
    /// CopyFrom clones the FROM clause, format, and output file from sq1.
    sq2.CopyFrom(sq1);
    {
        SelectStatementCore * ssc
            = sq2.mutable_single_query()->mutable_explain()->mutable_inner_query()->mutable_select()->mutable_sel()->mutable_select_core();
        ssc->mutable_where()->mutable_expr()->mutable_expr()->mutable_lit_val()->set_no_quote_str(
            fmt::format("{} IS NOT NULL AND {}", col_ref, roundtrip_pred));
    }
}

/// ARRAY JOIN oracle: compares the ARRAY JOIN clause with the `arrayJoin` function.
///
/// Query 1 (sq1):
///   SELECT s0 FROM <from_clause> [PREWHERE pred] [WHERE pred]
///   ARRAY JOIN expr AS s0 [GROUP BY s0] ORDER BY ALL INTO OUTFILE ... FORMAT CSV
///
/// Query 2 (sq2):
///   SELECT arrayJoin(expr) AS s0 FROM <from_clause> [PREWHERE pred] [WHERE pred]
///   [GROUP BY s0] ORDER BY ALL INTO OUTFILE ... FORMAT CSV
///
/// Both must produce identical sorted result sets.
void QueryOracle::generateArrayJoinOracleQueries(RandomGenerator & rg, StatementGenerator & gen, SQLQuery & sq1, SQLQuery & sq2)
{
    can_test_oracle_result = fc.compare_success_results;
    can_test_success = false;

    TopSelect * ts1 = sq1.mutable_single_query()->mutable_explain()->mutable_inner_query()->mutable_select();
    Select * sel1 = ts1->mutable_sel();
    SelectStatementCore * ssc1 = sel1->mutable_select_core();
    Expr * arr_expr = nullptr;

    {
        const OracleGenerationScope scope(gen, true);
        const auto u = gen.generateFromStatement(rg, std::numeric_limits<uint32_t>::max(), ssc1->mutable_from());
        UNUSED(u);

        /// Generate a random expression for the ARRAY JOIN operand
        JoinClauseCore * jcc = ssc1->mutable_from()->mutable_tos()->mutable_join_clause()->add_clauses();
        ArrayJoin * aj = jcc->mutable_arr();
        aj->set_left(false);
        ExprColAlias * aj_eca = aj->mutable_constraint();
        aj_eca->mutable_col_alias()->set_column("s0");
        arr_expr = aj_eca->mutable_expr();
        {
            const NoAggregatesScope no_aggregates(gen);
            gen.generateExpression(rg, arr_expr);
        }

        SQLRelation rel("");
        rel.cols.emplace_back(SQLRelationCol("", {"s0"}));
        gen.levels[gen.current_level].rels.emplace_back(rel);

        /// Optionally add PREWHERE / WHERE (must be generated while relations are still available)
        if (rg.nextSmallNumber() < 4)
            gen.generateWherePredicate(rg, ssc1->mutable_pre_where()->mutable_expr()->mutable_expr());
        if (rg.nextSmallNumber() < 4)
            gen.generateWherePredicate(rg, ssc1->mutable_where()->mutable_expr()->mutable_expr());
        if (rg.nextSmallNumber() < 3)
            gen.generateGroupBy(rg, 1, rg.nextSmallNumber() < 4, true, ssc1);
    }

    ssc1->mutable_orderby()->set_oall(true);
    setColumnRef(ssc1->add_result_columns()->mutable_eca()->mutable_expr(), "s0");

    finishSettings(sel1->mutable_setting_values());
    setOracleOutFile(ts1, "CSV");

    /// Build sq2: SELECT arrayJoin(col_ref) AS s0 FROM <from_clause> ORDER BY ALL
    sq2.CopyFrom(sq1);
    {
        SelectStatementCore * ssc2
            = sq2.mutable_single_query()->mutable_explain()->mutable_inner_query()->mutable_select()->mutable_sel()->mutable_select_core();

        /// Replace SELECT s0 with SELECT arrayJoin(expr) AS s0
        ExprColAlias * eca2 = ssc2->mutable_result_columns(0)->mutable_eca();
        SQLFuncCall * aj_func = eca2->mutable_expr()->mutable_comp_expr()->mutable_func_call();
        aj_func->mutable_func()->set_catalog_func("arrayJoin");
        aj_func->add_args()->mutable_expr()->CopyFrom(*arr_expr);
        eca2->mutable_col_alias()->set_column("s0");

        /// Remove only the ARRAY JOIN clause (the last one we appended) from sq2
        ssc2->mutable_from()->mutable_tos()->mutable_join_clause()->mutable_clauses()->RemoveLast();
    }
}

/// Row policy correctness oracle.
///
/// Picks an existing catalog row policy (with a stored USING predicate) on a suitable table.
///
/// Query 1 (sq1):
///   SELECT count() FROM db.t [FINAL] INTO OUTFILE qcfile TRUNCATE FORMAT CSV
///   Run after "EXECUTE AS oracleUser" → row policy active → filtered count.
///
/// Query 2 (sq2):
///   SELECT count() FROM db.t [FINAL] WHERE pred INTO OUTFILE qcfile TRUNCATE FORMAT CSV
///   Run as admin (after reconnect) → explicit WHERE equivalent to policy filter.
///
/// The two counts must be equal: the policy USING pred must be semantically identical to
/// an explicit WHERE pred.  No setup or teardown — the policy already exists in the catalog.
void QueryOracle::generateRowPolicyOracleQueries(RandomGenerator & rg, StatementGenerator & gen, SQLQuery & sq1, SQLQuery & sq2)
{
    can_test_oracle_result = fc.compare_success_results;
    /// Don't compare error codes: EXECUTE AS may introduce different failure modes
    can_test_success = false;

    const OracleGenerationScope scope(gen, false);

    // ---- Build sq2: SELECT count() FROM db.t [FINAL] WHERE pred INTO OUTFILE ----
    // (run as admin with explicit WHERE predicate matching the policy's USING clause)
    TopSelect * ts2 = sq2.mutable_single_query()->mutable_explain()->mutable_inner_query()->mutable_select();
    Select * sel2 = ts2->mutable_sel();
    SelectStatementCore * ssc2 = sel2->mutable_select_core();
    // FROM db.t [FINAL]
    JoinedTableOrFunction * jtf2 = ssc2->mutable_from()->mutable_tos()->mutable_join_clause()->mutable_tos()->mutable_joined_table();
    /// Pick an existing row policy with a USING predicate on a suitable table
    const SQLPolicy & policy
        = rg.pickRandomly(gen.filterCollection<SQLPolicy>([&gen](const SQLPolicy & p) { return gen.rowPolicyForOracle(p); }));
    if (gen.hasTable(policy.table_key))
    {
        const SQLTable & t = gen.lookupTable(policy.table_key);

        t.setName(jtf2->mutable_tof()->mutable_est(), false);
        jtf2->set_final(t.supportsFinal(true));
    }
    else
    {
        /// The policy's table is gone — this can happen if the policy is detached but not dropped, or if the table was dropped without detaching the policy.
        /// In either case we can't generate a valid oracle query, so we build a dummy query that selects from system.one with a constant WHERE to produce a predictable result (1 row).
        jtf2->mutable_tof()->mutable_est()->mutable_database()->set_value("system");
        jtf2->mutable_tof()->mutable_est()->mutable_table()->set_value("one");
    }
    // count() result column
    addCountColumn(ssc2, "s0");
    // WHERE pred — copied from the stored USING predicate of the catalog policy.
    // In the fallback path (table gone, querying system.one) we cannot reuse column references
    // from the original table; use a constant TRUE predicate instead so the result is always 1.
    if (gen.hasTable(policy.table_key))
        ssc2->mutable_where()->CopyFrom(policy.where_expr.value());
    else
        ssc2->mutable_where()->mutable_expr()->mutable_expr()->mutable_lit_val()->mutable_special_val()->set_val(
            SpecialVal_SpecialValEnum::SpecialVal_SpecialValEnum_VAL_ONE);

    finishSettings(sel2->mutable_setting_values());
    /// The randomized session value 0 filters sq1 before `FINAL`, while sq2's WHERE always runs after it.
    /// The `CopyFrom` below gives sq1 the same setting.
    StatementGenerator::appendSetting(sel2->mutable_setting_values(), "apply_row_policy_after_final", "1");
    setOracleOutFile(ts2, "CSV");

    // ---- Build sq1: EXECUTE AS oracleUser; SELECT count() FROM db.t [FINAL] INTO OUTFILE ----
    // so the session switches to the oracle user before the SELECT runs (row policy applies).
    sq1.CopyFrom(sq2);
    sq1.mutable_single_query()
        ->mutable_explain()
        ->mutable_inner_query()
        ->mutable_select()
        ->mutable_sel()
        ->mutable_select_core()
        ->clear_where();
}

/// ifNull(COUNT(DISTINCT expr), 0) consistency oracle — first query
/// SELECT ifNull(COUNT(DISTINCT expr), 0) FROM <from_clause>
void QueryOracle::generateCountDistinctFirstQuery(RandomGenerator & rg, StatementGenerator & gen, SQLQuery & sq)
{
    TopSelect * ts = sq.mutable_single_query()->mutable_explain()->mutable_inner_query()->mutable_select();
    Select * sel = ts->mutable_sel();
    SelectStatementCore * ssc = sel->mutable_select_core();

    can_test_oracle_result = fc.compare_success_results && rg.nextBool();
    can_test_success = false;
    {
        const OracleGenerationScope scope(gen, true, !can_test_oracle_result);
        const auto u = gen.generateFromStatement(rg, std::numeric_limits<uint32_t>::max(), ssc->mutable_from());
        UNUSED(u);

        /// Disable aggregates to avoid nested aggregation inside ifNull(COUNT(DISTINCT <expr>), 0)
        const NoAggregatesScope no_aggregates(gen);
        ExprColAlias * eca = ssc->add_result_columns()->mutable_eca();
        SQLFuncCall * sfc1 = eca->mutable_expr()->mutable_comp_expr()->mutable_func_call();
        SQLFuncCall * sfc2 = sfc1->add_args()->mutable_expr()->mutable_comp_expr()->mutable_func_call();
        eca->mutable_col_alias()->set_column("s0");
        sfc1->mutable_func()->set_catalog_func("ifNull");
        sfc1->add_args()->mutable_expr()->mutable_lit_val()->mutable_special_val()->set_val(
            SpecialVal_SpecialValEnum::SpecialVal_SpecialValEnum_VAL_ZERO);
        sfc2->mutable_func()->set_catalog_func("count");
        sfc2->set_distinct(true);
        gen.generateExpression(rg, sfc2->add_args()->mutable_expr());
    }

    SettingValues * svs = sel->mutable_setting_values();
    /// Use exact count distinct implementation to avoid discrepancies between different implementations (e.g. HyperLogLog gives an approximation)
    StatementGenerator::appendSetting(svs, "count_distinct_implementation", "'uniqExact'");
    finishSettings(svs);
    setOracleOutFile(ts, "CSV");
}

/// ifNull(COUNT(DISTINCT expr), 0) consistency oracle — second query
/// SELECT COUNT(*) FROM (SELECT DISTINCT expr FROM <from_clause> WHERE isNotNull(expr)) AS sub
///
/// COUNT(DISTINCT expr) skips NULLs, so the inner DISTINCT subquery filters them out
/// with WHERE isNotNull(expr) to keep the outer COUNT(*) equivalent.
/// Moves the FROM clause and expression out of sq1 to build sq2,
/// mirroring the pattern used by `generateCorrectnessTestSecondQuery`.
void QueryOracle::generateCountDistinctSecondQuery(SQLQuery & sq1, SQLQuery & sq2)
{
    SelectStatementCore & ssc1
        = *sq1.mutable_single_query()->mutable_explain()->mutable_inner_query()->mutable_select()->mutable_sel()->mutable_select_core();
    TopSelect * ts2 = sq2.mutable_single_query()->mutable_explain()->mutable_inner_query()->mutable_select();
    Select * sel2 = ts2->mutable_sel();
    SelectStatementCore * outer_ssc = sel2->mutable_select_core();

    addCountColumn(outer_ssc, "s0");
    JoinedTableOrFunction * outer_jtf
        = outer_ssc->mutable_from()->mutable_tos()->mutable_join_clause()->mutable_tos()->mutable_joined_table();

    ExplainQuery * inner_explain = outer_jtf->mutable_tof()->mutable_select();
    SelectStatementCore * inner_ssc = inner_explain->mutable_inner_query()->mutable_select()->mutable_sel()->mutable_select_core();
    inner_ssc->set_s_or_d(AllOrDistinct::DISTINCT);
    inner_ssc->set_allocated_from(ssc1.release_from());
    Expr * arg_expr = ssc1.mutable_result_columns(0)
                          ->mutable_eca()
                          ->mutable_expr()
                          ->mutable_comp_expr()
                          ->mutable_func_call()
                          ->mutable_args(0)
                          ->mutable_expr()
                          ->mutable_comp_expr()
                          ->mutable_func_call()
                          ->mutable_args(0)
                          ->release_expr();
    ExprColAlias * eca2 = inner_ssc->add_result_columns()->mutable_eca();
    eca2->set_allocated_expr(arg_expr);
    eca2->mutable_col_alias()->set_column("cx");

    /// ifNull(COUNT(DISTINCT expr), 0) skips NULLs; filter them from the inner DISTINCT subquery
    /// to keep COUNT(*) equivalent:  WHERE isNotNull(expr)
    ExprTruthTests * null_test
        = inner_ssc->mutable_where()->mutable_expr()->mutable_expr()->mutable_comp_expr()->mutable_expr_truth_tests();
    setColumnRef(null_test->mutable_expr(), "cx");
    null_test->set_not_(true);

    outer_jtf->mutable_table_alias()->set_value("sub");
    finishSettings(sel2->mutable_setting_values());
    setOracleOutFile(ts2, sq1.single_query().explain().inner_query().select().format());
}

void QueryOracle::insertOnTableOrCluster(
    RandomGenerator & rg, StatementGenerator & gen, const SQLTable & t, const bool peer, TableOrFunction * tof) const
{
    const std::optional<String> & cluster = t.getCluster();
    const bool replaceable = !peer && !cluster.has_value() && t.isEngineReplaceable() && rg.nextBool();

    if (peer || cluster.has_value() || replaceable || rg.nextMediumNumber() < 16)
    {
        const TableFunctionUsage usage = peer
            ? TableFunctionUsage::PeerTable
            : (cluster.has_value() ? TableFunctionUsage::ClusterCall
                                   : (replaceable ? TableFunctionUsage::EngineReplace : TableFunctionUsage::RemoteCall));

        gen.setAllowNotDetermistic(false);
        gen.setTableFunction(rg, usage, t, tof->mutable_tfunc());
        gen.setAllowNotDetermistic(true);
    }
    else
    {
        /// Use insert into table
        t.setName(tof->mutable_est(), false);
    }
}

void QueryOracle::selectFromTableOrMerge(RandomGenerator & rg, StatementGenerator & gen, const SQLTable & t, TableOrFunction * tof) const
{
    /// Read through `merge` on the table alone, so the query runs through `StorageMerge`
    if (!t.getCluster().has_value() && t.getLakeCatalog() == LakeCatalog::None && rg.nextMediumNumber() < 11)
    {
        MergeFunc * mdf = tof->mutable_tfunc()->mutable_merge();

        /// Quote the names, so ones like `1.1` or `$0` match only themselves
        if (t.db)
        {
            mdf->set_mdatabase("^" + RE2::QuoteMeta(t.getDatabaseName()) + "$");
        }
        mdf->set_mtable("^" + RE2::QuoteMeta(t.getBaseName(false)) + "$");
    }
    else
    {
        insertOnTableOrCluster(rg, gen, t, false, tof);
    }
}

/// Dump and read table oracle
void QueryOracle::dumpTableContent(
    RandomGenerator & rg,
    StatementGenerator & gen,
    const DumpOracleStrategy strategy,
    const bool test_content,
    const SQLTable & t,
    SQLQuery & sq1,
    SQLQuery & sq2)
{
    TopSelect * ts = sq1.mutable_single_query()->mutable_explain()->mutable_inner_query()->mutable_select();
    Select * sel = ts->mutable_sel();
    SelectStatementCore * ssc = sel->mutable_select_core();
    JoinedTableOrFunction * jtf = ssc->mutable_from()->mutable_tos()->mutable_join_clause()->mutable_tos()->mutable_joined_table();

    selectFromTableOrMerge(rg, gen, t, jtf->mutable_tof());
    jtf->set_final(t.supportsFinal(true));
    switch (strategy)
    {
        case DumpOracleStrategy::REINSERT_TABLE:
        case DumpOracleStrategy::OPTIMIZE:
        case DumpOracleStrategy::REATTACH:
        case DumpOracleStrategy::BACKUP_RESTORE:
        case DumpOracleStrategy::RENAME_BACK:
        case DumpOracleStrategy::FREEZE_UNFREEZE:
        case DumpOracleStrategy::MOVE_PARTITION:
        case DumpOracleStrategy::REPLACE_PARTITION:
        case DumpOracleStrategy::ALTER_COLUMN:
        case DumpOracleStrategy::ALTER_TABLE: {
            /// Dump entire table and compare contents
            addOrderedTableDumpColumns(rg, gen, t.cols, ssc);
        }
        break;
        case DumpOracleStrategy::ALTER_UPDATE:
        case DumpOracleStrategy::MUTATION_BURST: {
            /// Just match the count
            addCountColumn(ssc, "s0");
        }
        break;
        case DumpOracleStrategy::TRUNCATE_COUNT: {
            /// After truncation or deletion, count should be 0
            ExprColAlias * eca = ssc->add_result_columns()->mutable_eca();
            BinaryExpr * bexpr = eca->mutable_expr()->mutable_comp_expr()->mutable_binary_expr();

            bexpr->set_op(BinaryOperator::BINOP_STAR);
            bexpr->mutable_lhs()->mutable_comp_expr()->mutable_func_call()->mutable_func()->set_catalog_func("count");
            bexpr->mutable_rhs()->mutable_lit_val()->mutable_int_lit()->set_uint_lit(0);
            eca->mutable_col_alias()->set_column("s0");
        }
        break;
        case DumpOracleStrategy::INSERT_COUNT: {
            /// On the first step get the current count plus the rows to be inserted
            ExprColAlias * eca = ssc->add_result_columns()->mutable_eca();
            BinaryExpr * bexpr = eca->mutable_expr()->mutable_comp_expr()->mutable_binary_expr();

            nrows = rows_dist(rg.generator);
            bexpr->set_op(BinaryOperator::BINOP_PLUS);
            bexpr->mutable_lhs()->mutable_comp_expr()->mutable_func_call()->mutable_func()->set_catalog_func("count");
            bexpr->mutable_rhs()->mutable_lit_val()->mutable_int_lit()->set_uint_lit(nrows);
            eca->mutable_col_alias()->set_column("s0");
        }
        break;
        case DumpOracleStrategy::DO_NOTHING: break;
    }
    if (test_content)
    {
        finishSettings(sel->mutable_setting_values());
    }
    setOracleOutFile(ts, rg.pickRandomly(QueryOracle::oracleFormats));
    /// Prepare second query
    switch (strategy)
    {
        case DumpOracleStrategy::REINSERT_TABLE:
        case DumpOracleStrategy::OPTIMIZE:
        case DumpOracleStrategy::REATTACH:
        case DumpOracleStrategy::BACKUP_RESTORE:
        case DumpOracleStrategy::RENAME_BACK:
        case DumpOracleStrategy::FREEZE_UNFREEZE:
        case DumpOracleStrategy::MOVE_PARTITION:
        case DumpOracleStrategy::REPLACE_PARTITION:
        case DumpOracleStrategy::ALTER_COLUMN:
        case DumpOracleStrategy::ALTER_TABLE:
            /// Second step equal as the first one, sometimes flipping reading in order, which must not change the content
            sq2.CopyFrom(sq1);
            if (test_content && rg.nextSmallNumber() < 4)
            {
                const bool in_order = rg.nextBool();

                StatementGenerator::appendSetting(sel->mutable_setting_values(), "optimize_read_in_order", in_order ? "1" : "0");
                StatementGenerator::appendSetting(
                    sq2.mutable_single_query()->mutable_explain()->mutable_inner_query()->mutable_select()->mutable_sel()->mutable_setting_values(),
                    "optimize_read_in_order",
                    in_order ? "0" : "1");
            }
            break;
        case DumpOracleStrategy::ALTER_UPDATE:
        case DumpOracleStrategy::MUTATION_BURST:
        case DumpOracleStrategy::TRUNCATE_COUNT:
        case DumpOracleStrategy::INSERT_COUNT: {
            /// In the second step, just get the total count
            sq2.CopyFrom(sq1);
            SelectStatementCore & scc = *sq2.mutable_single_query()
                                             ->mutable_explain()
                                             ->mutable_inner_query()
                                             ->mutable_select()
                                             ->mutable_sel()
                                             ->mutable_select_core();
            scc.clear_result_columns();
            addCountColumn(&scc, "s0");
        }
        break;
        case DumpOracleStrategy::DO_NOTHING: break;
    }
}

void QueryOracle::generateExportQuery(
    RandomGenerator & rg, StatementGenerator & gen, const bool test_content, const SQLTable & t, SQLQuery & sq2)
{
    SettingValues * svs = nullptr;
    Insert * ins = sq2.mutable_single_query()->mutable_explain()->mutable_inner_query()->mutable_insert();
    FileFunc * ff = ins->mutable_tof()->mutable_tfunc()->mutable_file();
    Expr * expr = ff->mutable_structure();
    SelectParen * sparen = ins->mutable_select();
    SelectStatementCore * sel = sparen->mutable_select()->mutable_select_core();
    const std::filesystem::path & cnfile = fc.client_file_path / "table.data";
    const std::filesystem::path & snfile = fc.server_file_path / "table.data";

    can_test_oracle_result &= test_content;
    /// Remove the file if exists
    const auto err = std::filesystem::remove(cnfile);
    UNUSED(err);
    ff->set_path(snfile.generic_string());
    ff->set_fname(FileFunc_FName::FileFunc_FName_file);

    gen.flatTableColumnPath(skip_nested_node | flat_nested, t.cols, [](const SQLColumn & c) { return c.canBeInserted(); });
    if (!can_test_oracle_result && rg.nextSmallNumber() < 3)
    {
        /// Sometimes generate a not matching structure
        gen.addRandomRelation(rg, std::nullopt, static_cast<uint32_t>(gen.entries.size()), expr);
    }
    else
    {
        String buf;
        bool first = true;

        for (const auto & entry : gen.entries)
        {
            buf += fmt::format(
                "{}{} {}{}{}{}",
                first ? "" : ", ",
                entry.columnPathRef(),
                entry.path.size() > 1 ? "Array(" : "",
                entry.getBottomType()->typeName(false, false),
                entry.path.size() > 1 ? ")" : "",
                (entry.path.size() == 1 && entry.nullable.has_value()) ? (entry.nullable.value() ? " NULL" : " NOT NULL") : "");
            first = false;
        }
        expr->mutable_lit_val()->set_string_lit(std::move(buf));
    }
    for (const auto & entry : gen.entries)
    {
        gen.columnPathRef(entry, sel->add_result_columns()->mutable_etc()->mutable_col()->mutable_path());
    }
    gen.entries.clear();
    ff->set_format(can_test_oracle_result ? rg.pickRandomly(QueryOracle::oracleFormats) : fc.pickFormat(rg, fc.out_formats));
    if (rg.nextSmallNumber() < 4)
    {
        ff->set_fcomp(rg.pickRandomly(compressionMethods));
    }
    if (rg.nextSmallNumber() < 10)
    {
        const auto & settings = can_test_oracle_result ? serverSettings : formatSettings;

        svs = ins->mutable_setting_values();
        gen.generateSettingValues(rg, settings, svs);
        for (int i = 0; i < (svs->other_values_size() + 1) && can_test_oracle_result; i++)
        {
            const SetValue & osv = i == 0 ? svs->set_value() : svs->other_values(i - 1);
            const CHSetting & ochs = settings.at(osv.property());

            can_test_oracle_result &= !ochs.changes_behavior;
        }
    }
    if (can_test_oracle_result)
    {
        /// Ensure deleted mask and patch parts are applied
        svs = svs ? svs : ins->mutable_setting_values();
        finishSettings(svs);
        /// `iso` keeps the instant (UTC with `Z`): `simple` loses it in a DST fold, and no input format reads
        /// back a short `unix_timestamp`. The import copies these settings, and only `best_effort` parses `iso`.
        StatementGenerator::appendSetting(svs, "date_time_output_format", "'iso'");
        StatementGenerator::appendSetting(svs, "date_time_input_format", "'best_effort'");
    }
    /// Set the table on select
    JoinedTableOrFunction * jtf = sel->mutable_from()->mutable_tos()->mutable_join_clause()->mutable_tos()->mutable_joined_table();

    selectFromTableOrMerge(rg, gen, t, jtf->mutable_tof());
    jtf->set_final(t.supportsFinal(true));
}

void QueryOracle::dumpOracleIntermediateSteps(
    RandomGenerator & rg,
    StatementGenerator & gen,
    SQLTable & t,
    const DumpOracleStrategy strategy,
    const bool test_content,
    std::vector<SQLQuery> & intermediate_queries)
{
    SQLQuery next;
    const std::optional<String> & cluster = t.getCluster();

    intermediate_queries.clear();
    gen.setAllowNotDetermistic(false);

    auto maybeSetClusterAndSettings = [&](auto * msg)
    {
        if (cluster.has_value())
            msg->mutable_cluster()->set_cluster(cluster.value());
        if (rg.nextSmallNumber() < 3)
            gen.generateSettingValues(rg, formatSettings, msg->mutable_setting_values());
        /// Fuzzed copies of a step from the server-side AST fuzzer, e.g. an `UPDATE` turned into a `DELETE`, change the data
        StatementGenerator::appendSetting(msg->mutable_setting_values(), "ast_fuzzer_runs", "0");
    };
    auto dumpTableSteps = [&](const SQLTable & tbl)
    {
        SQLQuery sq_export;
        SQLQuery sq_trunc;
        SQLQuery sq_import;

        /// Empty `t` only when it is reimported, the format test imports into another table
        const bool reimport = &tbl == &t;

        generateExportQuery(rg, gen, test_content, t, sq_export);
        if (reimport)
        {
            Truncate * trunc = sq_trunc.mutable_single_query()->mutable_explain()->mutable_inner_query()->mutable_trunc();
            t.setName(trunc->mutable_est(), false);
            maybeSetClusterAndSettings(trunc);
        }
        generateImportQuery(rg, gen, tbl, sq_export, sq_import);

        intermediate_queries.emplace_back(sq_export);
        if (reimport)
        {
            intermediate_queries.emplace_back(sq_trunc);
        }
        intermediate_queries.emplace_back(sq_import);
    };

    switch (strategy)
    {
        case DumpOracleStrategy::REINSERT_TABLE: {
            const auto & t2
                = test_content ? t : rg.pickRandomly(gen.filterCollection<BuzzHouse::SQLTable>(gen.attached_tables_to_test_format)).get();
            dumpTableSteps(t2);
        }
        break;
        case DumpOracleStrategy::OPTIMIZE: {
            OptimizeTable * ot = next.mutable_single_query()->mutable_explain()->mutable_inner_query()->mutable_opt();

            gen.generateNextOptimizeTableInternal(rg, t, true, ot);
            maybeSetClusterAndSettings(ot);
            intermediate_queries.emplace_back(next);
        }
        break;
        case DumpOracleStrategy::REATTACH: reattachSteps(rg, gen, t, SQLObject::TABLE, intermediate_queries); break;
        case DumpOracleStrategy::BACKUP_RESTORE: backupRestoreSteps(rg, gen, fc, t, SQLObject::TABLE, intermediate_queries); break;
        case DumpOracleStrategy::ALTER_TABLE: {
            Alter * at = next.mutable_single_query()->mutable_explain()->mutable_inner_query()->mutable_alter();

            gen.alterSingleTable(rg, t, 1, false, false, at);
            maybeSetClusterAndSettings(at);
            intermediate_queries.emplace_back(next);
        }
        break;
        case DumpOracleStrategy::ALTER_UPDATE: {
            if (rg.nextBool())
            {
                /// UPDATE t SET ... WHERE ...
                LightUpdate * upt = next.mutable_single_query()->mutable_explain()->mutable_inner_query()->mutable_upt();
                gen.generateNextUpdateOrDeleteOnTable<LightUpdate>(rg, t, upt, true);
                maybeSetClusterAndSettings(upt);
            }
            else
            {
                /// ALTER TABLE t UPDATE ... WHERE ...
                Alter * at = next.mutable_single_query()->mutable_explain()->mutable_inner_query()->mutable_alter();
                at->set_is_temp(t.is_temp);
                at->set_sobject(SQLObject::TABLE);
                t.setName(at->mutable_object()->mutable_est(), false);
                gen.generateNextUpdate(rg, t, at->mutable_alter()->mutable_update(), true);
                maybeSetClusterAndSettings(at);
            }
            intermediate_queries.emplace_back(next);
        }
        break;
        case DumpOracleStrategy::MUTATION_BURST: {
            /// Queue mutations before any finishes, maybe each delayed by the fail point. The last one waits for all of them
            const uint32_t nmutations = rg.randomInt<uint32_t>(2, 5);
            const bool delay = fc.enable_failpoints && rg.nextBool();
            static const String delay_failpoint = "mutate_task_random_sleep_in_prepare";

            if (delay)
            {
                SQLQuery enable;

                enable.mutable_single_query()->mutable_explain()->mutable_inner_query()->mutable_system_cmd()->set_enable_failpoint(
                    delay_failpoint);
                intermediate_queries.emplace_back(enable);
            }
            for (uint32_t i = 0; i < nmutations; i++)
            {
                SQLQuery mut;
                Alter * at = mut.mutable_single_query()->mutable_explain()->mutable_inner_query()->mutable_alter();

                at->set_is_temp(t.is_temp);
                at->set_sobject(SQLObject::TABLE);
                t.setName(at->mutable_object()->mutable_est(), false);
                gen.generateNextUpdate(rg, t, at->mutable_alter()->mutable_update(), true);
                maybeSetClusterAndSettings(at);
                if (i == nmutations - 1)
                {
                    finishSettings(at->mutable_setting_values());
                }
                else
                {
                    StatementGenerator::appendSetting(at->mutable_setting_values(), "mutations_sync", "0");
                }
                intermediate_queries.emplace_back(mut);
            }
            if (delay)
            {
                SQLQuery disable;

                disable.mutable_single_query()->mutable_explain()->mutable_inner_query()->mutable_system_cmd()->set_disable_failpoint(
                    delay_failpoint);
                intermediate_queries.emplace_back(disable);
            }
        }
        break;
        case DumpOracleStrategy::INSERT_COUNT: {
            SQLQuery next2;
            Insert * ins = next.mutable_single_query()->mutable_explain()->mutable_inner_query()->mutable_insert();

            chassert(nrows);
            next2.mutable_single_query()->mutable_explain()->mutable_inner_query()->mutable_system_cmd()->set_flush_async_insert_queue(
                true);
            gen.generateInsertToTable(rg, t, false, nrows, ins);
            /// A block equal to an earlier one is dropped by insert deduplication, and the count would not grow
            StatementGenerator::appendSetting(ins->mutable_setting_values(), "deduplicate_insert", "'disable'");
            StatementGenerator::appendSetting(ins->mutable_setting_values(), "deduplicate_insert_select", "'disable'");
            /// Fuzzed copies of the insert from the server-side AST fuzzer would add more rows
            StatementGenerator::appendSetting(ins->mutable_setting_values(), "ast_fuzzer_runs", "0");
            intermediate_queries.emplace_back(next);
            intermediate_queries.emplace_back(next2);
        }
        break;
        case DumpOracleStrategy::RENAME_BACK: {
            SQLQuery next2;
            Rename * ren1 = next.mutable_single_query()->mutable_explain()->mutable_inner_query()->mutable_rename();
            Rename * ren2 = next2.mutable_single_query()->mutable_explain()->mutable_inner_query()->mutable_rename();
            const String tmp_name = "buzzhouse_oracle_tmp_" + std::to_string(gen.table_counter);
            ++gen.table_counter;

            ren1->set_sobject(SQLObject::TABLE);
            t.setName(ren1->mutable_old_object()->mutable_est(), true);
            SQLBase::setName(ren1->mutable_new_object()->mutable_est(), tmp_name, true, t.db);
            maybeSetClusterAndSettings(ren1);

            ren2->set_sobject(SQLObject::TABLE);
            SQLBase::setName(ren2->mutable_old_object()->mutable_est(), tmp_name, true, t.db);
            t.setName(ren2->mutable_new_object()->mutable_est(), true);
            maybeSetClusterAndSettings(ren2);

            intermediate_queries.emplace_back(next);
            intermediate_queries.emplace_back(next2);
        }
        break;
        case DumpOracleStrategy::FREEZE_UNFREEZE: {
            SQLQuery next2;
            Alter * alt1 = next.mutable_single_query()->mutable_explain()->mutable_inner_query()->mutable_alter();
            Alter * alt2 = next2.mutable_single_query()->mutable_explain()->mutable_inner_query()->mutable_alter();
            const String fname = rg.nextIdentifier("f", gen.freeze_counter, false);
            ++gen.freeze_counter;

            alt1->set_sobject(SQLObject::TABLE);
            t.setName(alt1->mutable_object()->mutable_est(), false);
            alt1->mutable_alter()->mutable_freeze_partition()->set_fname(fname);
            maybeSetClusterAndSettings(alt1);

            alt2->set_sobject(SQLObject::TABLE);
            t.setName(alt2->mutable_object()->mutable_est(), false);
            alt2->mutable_alter()->mutable_unfreeze_partition()->set_fname(fname);
            maybeSetClusterAndSettings(alt2);

            intermediate_queries.emplace_back(next);
            intermediate_queries.emplace_back(next2);
        }
        break;
        case DumpOracleStrategy::MOVE_PARTITION: {
            const String dname = t.getDatabaseName();
            const String tname = t.getBaseName();

            if (t.isMergeTreeFamily(true) && fc.tableHasPartitions(false, dname, tname))
            {
                SQLQuery next2;
                const String part_name = fc.tableGetRandomPartitionOrPart(rg.nextInFullRange(), false, false, dname, tname);

                /// ALTER TABLE t DETACH PART part_name
                Alter * alt1 = next.mutable_single_query()->mutable_explain()->mutable_inner_query()->mutable_alter();
                alt1->set_sobject(SQLObject::TABLE);
                t.setName(alt1->mutable_object()->mutable_est(), false);
                alt1->mutable_alter()->mutable_detach_partition()->mutable_partition()->set_part(part_name);
                maybeSetClusterAndSettings(alt1);

                /// ALTER TABLE t ATTACH PART part_name
                Alter * alt2 = next2.mutable_single_query()->mutable_explain()->mutable_inner_query()->mutable_alter();
                alt2->set_sobject(SQLObject::TABLE);
                t.setName(alt2->mutable_object()->mutable_est(), false);
                alt2->mutable_alter()->mutable_attach_partition()->mutable_partition()->set_part(part_name);
                maybeSetClusterAndSettings(alt2);

                intermediate_queries.emplace_back(next);
                intermediate_queries.emplace_back(next2);
            }
            else
            {
                dumpTableSteps(t);
            }
        }
        break;
        case DumpOracleStrategy::REPLACE_PARTITION: {
            const String dname = t.getDatabaseName();
            const String tname = t.getBaseName();

            if (t.isMergeTreeFamily(true) && fc.tableHasPartitions(false, dname, tname))
            {
                const String partition_id = fc.tableGetRandomPartitionOrPart(rg.nextInFullRange(), false, true, dname, tname);

                /// ALTER TABLE t REWRITE PARTS IN PARTITION partition_id
                Alter * alt = next.mutable_single_query()->mutable_explain()->mutable_inner_query()->mutable_alter();
                alt->set_sobject(SQLObject::TABLE);
                t.setName(alt->mutable_object()->mutable_est(), false);
                alt->mutable_alter()->mutable_rewrite_parts()->mutable_single_partition()->mutable_partition()->set_partition_id(
                    partition_id);
                maybeSetClusterAndSettings(alt);

                intermediate_queries.emplace_back(next);
            }
            else
            {
                dumpTableSteps(t);
            }
        }
        break;
        case DumpOracleStrategy::ALTER_COLUMN: {
            SQLQuery next2;
            const String col_name = "buzzhouse_oracle_col_" + std::to_string(t.col_counter);
            ++t.col_counter;

            /// ALTER TABLE t ADD COLUMN col_name UInt8 DEFAULT 0
            Alter * alt1 = next.mutable_single_query()->mutable_explain()->mutable_inner_query()->mutable_alter();
            alt1->set_sobject(SQLObject::TABLE);
            t.setName(alt1->mutable_object()->mutable_est(), false);
            ColumnDef * def = alt1->mutable_alter()->mutable_add_column()->mutable_new_col();
            def->mutable_col()->mutable_col()->set_column(col_name);
            def->mutable_type()->mutable_type()->mutable_non_nullable()->set_integers(Integers::UInt8);
            maybeSetClusterAndSettings(alt1);

            /// ALTER TABLE t DROP COLUMN col_name
            Alter * alt2 = next2.mutable_single_query()->mutable_explain()->mutable_inner_query()->mutable_alter();
            alt2->set_sobject(SQLObject::TABLE);
            t.setName(alt2->mutable_object()->mutable_est(), false);
            alt2->mutable_alter()->mutable_drop_column()->mutable_col()->set_column(col_name);
            maybeSetClusterAndSettings(alt2);

            intermediate_queries.emplace_back(next);
            intermediate_queries.emplace_back(next2);
        }
        break;
        case DumpOracleStrategy::TRUNCATE_COUNT: {
            const uint32_t choice = rg.randomInt<uint32_t>(0, 2);

            if (choice == 0)
            {
                /// TRUNCATE TABLE t
                Truncate * trunc = next.mutable_single_query()->mutable_explain()->mutable_inner_query()->mutable_trunc();
                t.setName(trunc->mutable_est(), false);
                maybeSetClusterAndSettings(trunc);
                finishSettings(trunc->mutable_setting_values());
            }
            else if (choice == 1)
            {
                /// DELETE FROM t WHERE true
                LightDelete * del = next.mutable_single_query()->mutable_explain()->mutable_inner_query()->mutable_del();
                gen.generateNextUpdateOrDeleteOnTable<LightDelete>(rg, t, del);
                del->mutable_del()->clear_single_partition();
                del->mutable_del()->mutable_where()->mutable_expr()->mutable_expr()->mutable_lit_val()->mutable_special_val()->set_val(
                    SpecialVal_SpecialValEnum::SpecialVal_SpecialValEnum_VAL_TRUE);
                maybeSetClusterAndSettings(del);
                finishSettings(del->mutable_setting_values());
            }
            else
            {
                /// ALTER TABLE t DELETE WHERE true
                Alter * at = next.mutable_single_query()->mutable_explain()->mutable_inner_query()->mutable_alter();
                at->set_is_temp(t.is_temp);
                at->set_sobject(SQLObject::TABLE);
                t.setName(at->mutable_object()->mutable_est(), false);
                Delete * del = at->mutable_alter()->mutable_del();
                gen.generateNextDelete(rg, t, del);
                del->clear_single_partition();
                del->mutable_where()->mutable_expr()->mutable_expr()->mutable_lit_val()->mutable_special_val()->set_val(
                    SpecialVal_SpecialValEnum::SpecialVal_SpecialValEnum_VAL_TRUE);
                maybeSetClusterAndSettings(at);
                finishSettings(at->mutable_setting_values());
            }
            intermediate_queries.emplace_back(next);
        }
        break;
        case DumpOracleStrategy::DO_NOTHING: break;
    }
    gen.setAllowNotDetermistic(true);
}

/// Dictionary oracle: dump all columns, compare full content
void QueryOracle::dumpDictionaryContent(
    RandomGenerator & rg, StatementGenerator & gen, const SQLDictionary & d, SQLQuery & reload, SQLQuery & sq1, SQLQuery & sq2)
{
    SystemCommand * sc = reload.mutable_single_query()->mutable_explain()->mutable_inner_query()->mutable_system_cmd();
    d.setName(sc->mutable_reload_dictionary(), false);
    const std::optional<String> & cluster = d.getCluster();
    if (cluster.has_value())
        sc->mutable_cluster()->set_cluster(cluster.value());

    TopSelect * ts = sq1.mutable_single_query()->mutable_explain()->mutable_inner_query()->mutable_select();
    Select * sel = ts->mutable_sel();
    SelectStatementCore * ssc = sel->mutable_select_core();
    JoinedTableOrFunction * jtf = ssc->mutable_from()->mutable_tos()->mutable_join_clause()->mutable_tos()->mutable_joined_table();

    d.setName(jtf->mutable_tof()->mutable_est(), false);
    jtf->set_final(d.supportsFinal());
    addOrderedTableDumpColumns(rg, gen, d.cols, ssc);

    finishSettings(sel->mutable_setting_values());
    setOracleOutFile(ts, rg.pickRandomly(QueryOracle::oracleFormats));
    sq2.CopyFrom(sq1);
}

void QueryOracle::dumpObjectIntermediateSteps(
    RandomGenerator & rg,
    StatementGenerator & gen,
    const SQLBase & obj,
    const SQLObject sobject,
    const DumpOracleStrategy strategy,
    std::vector<SQLQuery> & intermediate_queries)
{
    intermediate_queries.clear();
    gen.setAllowNotDetermistic(false);
    switch (strategy)
    {
        case DumpOracleStrategy::REATTACH: reattachSteps(rg, gen, obj, sobject, intermediate_queries); break;
        case DumpOracleStrategy::BACKUP_RESTORE: backupRestoreSteps(rg, gen, fc, obj, sobject, intermediate_queries); break;
        default: UNREACHABLE();
    }
    gen.setAllowNotDetermistic(true);
}

/// View oracle: dump all columns with explicit ORDER BY
void QueryOracle::dumpViewContent(RandomGenerator & rg, const SQLView & v, SQLQuery & sq1, SQLQuery & sq2)
{
    TopSelect * ts = sq1.mutable_single_query()->mutable_explain()->mutable_inner_query()->mutable_select();
    Select * sel = ts->mutable_sel();
    SelectStatementCore * ssc = sel->mutable_select_core();
    JoinedTableOrFunction * jtf = ssc->mutable_from()->mutable_tos()->mutable_join_clause()->mutable_tos()->mutable_joined_table();

    v.setName(jtf->mutable_tof()->mutable_est(), false);
    jtf->set_final(v.supportsFinal());
    addOrderedDumpColumns(rg, ssc, v.cols, [](const String & col, Expr * expr) { setColumnRef(expr, col); });

    finishSettings(sel->mutable_setting_values());
    setOracleOutFile(ts, rg.pickRandomly(QueryOracle::oracleFormats));
    sq2.CopyFrom(sq1);
}

/// A column of a scalar type, the only kind a literal of its type compares with
static bool isComparableColumn(const SQLColumn & col)
{
    const SQLType * tp = col.tp.get();

    while (tp && (tp->getTypeClass() == SQLTypeClass::NULLABLE || tp->getTypeClass() == SQLTypeClass::LOWCARDINALITY))
    {
        tp = tp->getTypeClass() == SQLTypeClass::NULLABLE ? dynamic_cast<const Nullable &>(*tp).subtype.get()
                                                          : dynamic_cast<const LowCardinality &>(*tp).subtype.get();
    }
    if (!tp)
    {
        return false;
    }
    switch (tp->getTypeClass())
    {
        case SQLTypeClass::BOOL:
        case SQLTypeClass::INT:
        case SQLTypeClass::FLOAT:
        case SQLTypeClass::DATE:
        case SQLTypeClass::TIME:
        case SQLTypeClass::DATETIME:
        case SQLTypeClass::DECIMAL:
        case SQLTypeClass::STRING:
        case SQLTypeClass::UUID:
        case SQLTypeClass::ENUM:
        case SQLTypeClass::IPV4:
        case SQLTypeClass::IPV6: return true;
        default: return false;
    }
}

/// Sets `expr` to one to three comparisons of a column of `t` with a literal of its type. Most random predicates fail
/// on the types of their arguments, and a round of the concurrent write oracle needs three statements to succeed.
/// Returns false when `t` has no column to compare.
/// A limit with an overflow mode other than `throw` cuts a statement short and still reports success: a read returns part
/// of its rows, and a write leaves part of its rows written
static const std::array<String, 11> overflow_modes
    = {"read_overflow_mode",
       "read_overflow_mode_leaf",
       "group_by_overflow_mode",
       "sort_overflow_mode",
       "result_overflow_mode",
       "timeout_overflow_mode",
       "timeout_overflow_mode_leaf",
       "set_overflow_mode",
       "join_overflow_mode",
       "transfer_overflow_mode",
       "distinct_overflow_mode"};

static bool setColumnLiteralPredicate(RandomGenerator & rg, StatementGenerator & gen, const SQLTable & t, Expr * expr)
{
    std::vector<const SQLColumn *> cols;

    for (const auto & [_, col] : t.cols)
    {
        if (isComparableColumn(col))
        {
            cols.push_back(&col);
        }
    }
    if (cols.empty())
    {
        return false;
    }
    static const auto comparisons
        = {BinaryOperator::BINOP_LE,
           BinaryOperator::BINOP_LEQ,
           BinaryOperator::BINOP_GR,
           BinaryOperator::BINOP_GREQ,
           BinaryOperator::BINOP_EQ,
           BinaryOperator::BINOP_NOTEQ};
    const uint32_t nclauses = rg.randomInt<uint32_t>(1, 3);
    Expr * next = expr;

    for (uint32_t i = 0; i < nclauses; i++)
    {
        Expr * clause = next;

        if (i + 1 < nclauses)
        {
            BinaryExpr * connector = next->mutable_comp_expr()->mutable_binary_expr();

            connector->set_op(rg.nextBool() ? BinaryOperator::BINOP_AND : BinaryOperator::BINOP_OR);
            clause = connector->mutable_lhs();
            next = connector->mutable_rhs();
        }
        const SQLColumn & col = *rg.pickRandomly(cols);
        BinaryExpr * comparison = clause->mutable_comp_expr()->mutable_binary_expr();

        /// Not `<=>` or `IS DISTINCT FROM`: they do not convert a string literal to the type of the column
        comparison->set_op(rg.pickRandomly(comparisons));
        setColumnRef(comparison->mutable_lhs(), col.cname);
        comparison->mutable_rhs()->mutable_lit_val()->set_no_quote_str(col.tp->appendRandomRawValue(rg, gen));
    }
    return true;
}

/// Concurrent write oracle
/// Before:     INSERT INTO TABLE FUNCTION file(...) SELECT <columns or count()> FROM t [FINAL] [WHERE pred] ORDER BY ...
/// Concurrent: <write to t> PARALLEL WITH <the same read>
/// After:      <the same read>
/// The concurrent read has to see `t` as one of the other two did. `PARALLEL WITH` rejects a statement that returns a
/// result set, so every read writes its rows to the server's `file()` instead of `INTO OUTFILE`. Only rounds whose
/// write becomes visible at once, and whose read takes one snapshot, are compared; the others only run.
void QueryOracle::generateConcurrentWriteQueries(
    RandomGenerator & rg, StatementGenerator & gen, SQLTable & t, SQLQuery & read, SQLQuery & concurrent)
{
    Insert * ins = read.mutable_single_query()->mutable_explain()->mutable_inner_query()->mutable_insert();
    FileFunc * ff = ins->mutable_tof()->mutable_tfunc()->mutable_file();
    Select * sel = ins->mutable_select()->mutable_select();
    SelectStatementCore * ssc = sel->mutable_select_core();
    JoinedTableOrFunction * jtf = ssc->mutable_from()->mutable_tos()->mutable_join_clause()->mutable_tos()->mutable_joined_table();
    SQLQueryInner * write = concurrent.mutable_single_query()->mutable_explain()->mutable_inner_query();
    SettingValues * write_settings = nullptr;

    /// A merge drops all-zero `SummingMergeTree` rows that `FINAL` keeps, so background merges change the read. The engines
    /// that aggregate in merges also sum floating-point values in the order the merges take, which `FINAL` sees
    /// Cleanup, by `OPTIMIZE ... CLEANUP` or by a merge, drops the deleted rows of a `ReplacingMergeTree` partition by partition,
    /// so `FINAL` across partitions sees older versions in between
    compare_concurrent_write = fc.use_concurrent_write_oracle > 1 && !t.isSummingMergeTree(true)
        && !t.hasEngine(TableEngineValues::AggregatingMergeTree, true) && !t.hasEngine(TableEngineValues::GraphiteMergeTree, true)
        && !(t.hasEngine(TableEngineValues::ReplacingMergeTree, true)
             && std::ranges::any_of(t.cols, [](const auto & entry) { return entry.second.special == ColumnSpecial::IS_DELETED; }));
    /// Other writers to the table, also during the write: a materialized view whenever its source gets rows or on every
    /// refresh, a `Buffer` or `Distributed` table whenever it flushes or sends, and any of them through tables and views
    /// that forward their writes, such as `Alias`. Compare only a table no other table or view targets, as the last one
    /// in such a chain does
    const String tname = t.getBaseName(false);
    const auto has_target = [&](const auto & entry) { return entry.second.target_table == tname; };
    compare_concurrent_write &= std::ranges::none_of(gen.tables, has_target) && std::ranges::none_of(gen.views, has_target)
        && !gen.untracked_write_targets.contains(tname);
    /// Another replica of a replicated table fetches its rows and merges from the others in the background
    compare_concurrent_write &= !t.isReplicatedOrSharedMergeTree(true);

    const auto err = std::filesystem::remove(qcfile);
    UNUSED(err);
    ff->set_path(qsfile.generic_string());
    ff->set_format(rg.pickRandomly(QueryOracle::oracleFormats));
    ff->set_fname(FileFunc_FName::FileFunc_FName_file);

    gen.setAllowNotDetermistic(false);
    /// The table itself, not through `cluster` or `remote`: the write is made on this server only
    t.setName(jtf->mutable_tof()->mutable_est(), false);
    jtf->set_final(t.supportsFinal(true));
    if (rg.nextBool())
    {
        addOrderedTableDumpColumns(rg, gen, t.cols, ssc);
    }
    else
    {
        addCountColumn(ssc, "s0");
    }
    if (rg.nextBool())
    {
        /// The index analysis of a filter is made on the snapshot of the table the read takes. Virtual columns are left
        /// out: the names and offsets of the parts change with every merge, with or without the write.
        Expr * where = ssc->mutable_where()->mutable_expr()->mutable_expr();

        if (compare_concurrent_write)
        {
            /// Only a filter on the row itself: a subquery in it can read the table on a snapshot of its own, taken on
            /// the other side of the write
            if (!setColumnLiteralPredicate(rg, gen, t, where))
            {
                ssc->clear_where();
            }
        }
        else if (rg.nextSmallNumber() < 3 || !setColumnLiteralPredicate(rg, gen, t, where))
        {
            gen.levels[gen.current_level] = QueryLevel(gen.current_level);
            gen.addTableRelation(rg, false, "", t);
            generateTruePredicate(rg, gen, where);
            gen.levels.clear();
        }
    }
    SettingValues * svs = sel->mutable_setting_values();
    finishSettings(svs);
    /// Session settings the fuzzer sets that make most reads fail, none of which changes what the read returns
    StatementGenerator::appendSetting(svs, "make_distributed_plan", "0");
    StatementGenerator::appendSetting(svs, "force_optimize_projection", "0");
    StatementGenerator::appendSetting(svs, "force_optimize_projection_name", "''");
    StatementGenerator::appendSetting(svs, "force_primary_key", "0");
    StatementGenerator::appendSetting(svs, "force_index_by_date", "0");
    /// A read without `ORDER BY` is not stable, which throws with `deduplicate_insert_select = 'force_enable'`
    StatementGenerator::appendSetting(svs, "deduplicate_insert_select", "'disable'");
    /// A mutation is executed part by part, and a read that does not apply it on the fly can see it half done
    StatementGenerator::appendSetting(svs, "apply_mutations_on_fly", "1");
    /// The rows go to the `file` of this server, which a distributed `INSERT SELECT` would leave to other ones
    StatementGenerator::appendSetting(svs, "parallel_distributed_insert_select", "0");
    /// Session settings that return part of the rows as a complete result
    for (const auto & mode : overflow_modes)
    {
        StatementGenerator::appendSetting(svs, mode, "'throw'");
    }
    StatementGenerator::appendSetting(svs, "limit", "0");
    StatementGenerator::appendSetting(svs, "offset", "0");

    /// Most of the time the write gets the simple predicate as well, and always when the round is compared
    const auto maybe_simple_where = [&](Expr * where)
    {
        if (compare_concurrent_write || rg.nextSmallNumber() < 8)
        {
            Expr simple;

            if (setColumnLiteralPredicate(rg, gen, t, &simple))
            {
                where->Swap(&simple);
                return;
            }
        }
        /// A read that applies the write on the fly evaluates its filter, and a subquery in it, on its own snapshot
        compare_concurrent_write = false;
    };
    /// A lightweight write throws on a table with projections, with the default `lightweight_mutation_projection_mode`
    const uint32_t lightweight = t.proj_counter == 0 ? 1 : 0;
    /// Settings that keep a compared write a single mutation, which a read applies on the fly or not at all
    std::vector<std::pair<String, String>> atomic_write_settings;

    /// Only writes that change the table at once: an `INSERT` commits its blocks one by one. A lightweight `UPDATE`
    /// needs the table to have `_block_number`, which few have. None is sent `ON CLUSTER`, which returns a status table
    /// that `PARALLEL WITH` rejects, and would change other servers than the one the read is made on.
    rg.pickWeighted(
        {{10 * lightweight,
          [&]()
          {
              LightUpdate * upt = write->mutable_upt();
              gen.generateNextUpdateOrDeleteOnTable<LightUpdate>(rg, t, upt);
              upt->clear_cluster();
              maybe_simple_where(upt->mutable_upt()->mutable_where()->mutable_expr()->mutable_expr());
              write_settings = upt->mutable_setting_values();
              /// Each partition gets a patch part of its own, which is visible as soon as it is committed
              compare_concurrent_write = false;
          }},
         {20 * lightweight,
          [&]()
          {
              LightDelete * del = write->mutable_del();
              gen.generateNextUpdateOrDeleteOnTable<LightDelete>(rg, t, del);
              del->clear_cluster();
              maybe_simple_where(del->mutable_del()->mutable_where()->mutable_expr()->mutable_expr());
              write_settings = del->mutable_setting_values();
              /// Done as an `ALTER UPDATE`, which `alter_update_mode` can make a lightweight one again
              atomic_write_settings.emplace_back("lightweight_delete_mode", "'alter_update'");
              atomic_write_settings.emplace_back("alter_update_mode", "'heavy'");
              /// Only the read applies a mutation on the fly, but the documentation asks for the setting on the mutation too
              atomic_write_settings.emplace_back("apply_mutations_on_fly", "1");
          }},
         {30,
          [&]()
          {
              Alter * at = write->mutable_alter();
              at->set_is_temp(t.is_temp);
              at->set_sobject(SQLObject::TABLE);
              t.setName(at->mutable_object()->mutable_est(), false);
              if (rg.nextBool())
              {
                  Update * upt = at->mutable_alter()->mutable_update();
                  gen.generateNextUpdate(rg, t, upt);
                  maybe_simple_where(upt->mutable_where()->mutable_expr()->mutable_expr());
                  atomic_write_settings.emplace_back("alter_update_mode", "'heavy'");
                  /// The same holds for the new values, which only a literal keeps off the table
                  compare_concurrent_write &= upt->update().expr().has_lit_val()
                      && std::ranges::all_of(upt->other_updates(), [](const UpdateSet & uset) { return uset.expr().has_lit_val(); });
              }
              else
              {
                  Delete * del = at->mutable_alter()->mutable_del();
                  gen.generateNextDelete(rg, t, del);
                  maybe_simple_where(del->mutable_where()->mutable_expr()->mutable_expr());
              }
              atomic_write_settings.emplace_back("apply_mutations_on_fly", "1");
              write_settings = at->mutable_setting_values();
          }},
         {10,
          [&]()
          {
              OptimizeTable * ot = write->mutable_opt();
              gen.generateNextOptimizeTableInternal(rg, t, false, ot);
              ot->clear_cluster();
              write_settings = ot->mutable_setting_values();
              /// Each partition is merged and committed on its own, which only `DEDUPLICATE` and `CLEANUP` make visible
              compare_concurrent_write &= !ot->has_dedup() && !ot->cleanup();
          }},
         {10,
          [&]()
          {
              Truncate * trunc = write->mutable_trunc();
              t.setName(trunc->mutable_est(), false);
              write_settings = trunc->mutable_setting_values();
              /// A replicated table drops its partitions one by one
              compare_concurrent_write
                  &= !t.isReplicatedOrSharedMergeTree(true) && (!t.db || !t.db->isReplicatedOrSharedDatabase());
          }}});
    gen.setAllowNotDetermistic(true);
    /// The write returns once it is done, so that the read after it sees all of it
    finishSettings(write_settings);
    /// In a `Replicated` database the write goes through the DDL log and returns a status table, which `PARALLEL WITH`
    /// rejects
    StatementGenerator::appendSetting(write_settings, "distributed_ddl_output_mode", "'none'");
    for (const auto & mode : overflow_modes)
    {
        StatementGenerator::appendSetting(write_settings, mode, "'throw'");
    }
    if (compare_concurrent_write)
    {
        for (const auto & [name, value] : atomic_write_settings)
        {
            StatementGenerator::appendSetting(write_settings, name, value);
        }
    }

    SingleSQLQuery * parallel_read = concurrent.add_parallel_queries();
    parallel_read->CopyFrom(read.single_query());
    if (rg.nextBool())
    {
        concurrent.mutable_single_query()->Swap(parallel_read);
    }
    other_steps_success = true;
}

void QueryOracle::processConcurrentWriteResult(const uint32_t step, const bool success)
{
    /// Without a result from each of the three runs there is nothing to compare: a failed write leaves the table as
    /// it was, but the read in parallel with it fails the whole `PARALLEL WITH` too. A run that failed in the client,
    /// such as on a timeout, has no error code, so it is told by its success.
    other_steps_success &= success;
    /// After a receive timeout the client can take the answer to an earlier query for the answer to the next one, and
    /// report a read done that never ran. Its file is then missing, or still the one of the step before, which can only
    /// make the results agree.
    other_steps_success &= std::filesystem::exists(qcfile);
    if (!other_steps_success || !compare_concurrent_write)
    {
        return;
    }
    switch (step)
    {
        case 0: md5_hash1.hashFile(qcfile.generic_string(), first_digest); break;
        case 1: md5_hash1.hashFile(qcfile.generic_string(), concurrent_digest); break;
        default:
            md5_hash2.hashFile(qcfile.generic_string(), second_digest);
            if (concurrent_digest != first_digest && concurrent_digest != second_digest)
            {
                throw DB::Exception(
                    DB::ErrorCodes::BUZZHOUSE_ORACLE,
                    "Concurrent write oracle: the read in parallel with the write saw the table neither as it was before the write "
                    "nor as it was after it");
            }
    }
}

void QueryOracle::generateImportQuery(
    RandomGenerator & rg, StatementGenerator & gen, const SQLTable & t, const SQLQuery & sq2, SQLQuery & sq4) const
{
    Insert * nins = sq4.mutable_single_query()->mutable_explain()->mutable_inner_query()->mutable_insert();
    InsertFromFile * iff = nins->mutable_insert_file();
    const Insert & oins = sq2.single_query().explain().inner_query().insert();
    const FileFunc & ff = oins.tof().tfunc().file();
    const std::optional<String> read_back = fc.formatToRead(ff.format());
    const String inf = !read_back.has_value() || (!can_test_oracle_result && rg.nextSmallNumber() < 4) ? rg.pickRandomly(fc.in_formats)
                                                                                                       : read_back.value();

    insertOnTableOrCluster(rg, gen, t, false, nins->mutable_tof());
    gen.flatTableColumnPath(skip_nested_node | flat_nested, t.cols, [](const SQLColumn & c) { return c.canBeInserted(); });
    for (const auto & entry : gen.entries)
    {
        gen.columnPathRef(entry, nins->add_cols());
    }
    gen.entries.clear();
    const std::string & base_filename = ff.path().substr(ff.path().find_last_of(std::filesystem::path::preferred_separator) + 1);
    const std::filesystem::path & ifile = fc.client_file_path / base_filename;
    iff->set_path(ifile.generic_string());
    iff->set_format(inf);
    if (ff.has_fcomp())
    {
        iff->set_fcomp(ff.fcomp());
    }

    if (!can_test_oracle_result && rg.nextSmallNumber() < 10)
    {
        /// If can't test success, swap settings sometimes
        gen.generateSettingValues(rg, formatSettings, nins->mutable_setting_values());
    }
    else if (oins.has_setting_values())
    {
        SettingValues * svs = nins->mutable_setting_values();

        svs->CopyFrom(oins.setting_values());
    }
    if (can_test_oracle_result && inf == "CSV")
    {
        /// The oracle expects to read all the lines from the file
        StatementGenerator::appendSetting(nins->mutable_setting_values(), "input_format_csv_detect_header", "0");
    }
    if (can_test_oracle_result)
    {
        /// Ensure deleted mask and patch parts are applied
        SettingValues * svs = nins->mutable_setting_values();
        finishSettings(svs);
        /// `SELECT ... FINAL` keeps all-zero `SummingMergeTree` rows that a merge on insert would drop,
        /// so reload exactly the dumped rows.
        StatementGenerator::appendSetting(svs, "optimize_on_insert", "0");
    }
}

/// Run query with different settings oracle
bool QueryOracle::generateFirstSetting(RandomGenerator & rg, SQLQuery & sq1)
{
    const bool use_settings = rg.nextMediumNumber() < 86;

    /// Most of the times use SET command, other times SYSTEM
    if (use_settings)
    {
        std::uniform_int_distribution<uint32_t> settings_range(1, 40);
        const uint32_t nsets = settings_range(rg.generator);
        SettingValues * sv = sq1.mutable_single_query()->mutable_explain()->mutable_inner_query()->mutable_setting_values();

        nsettings.clear();
        for (uint32_t i = 0; i < nsets; i++)
        {
            const auto & toPickFrom = (hotSettings.empty() || rg.nextMediumNumber() < 94) ? queryOracleSettings : hotSettings;
            const String & setting = rg.pickRandomly(toPickFrom);
            const CHSetting & chs = queryOracleSettings.at(setting);
            SetValue * setv = i == 0 ? sv->mutable_set_value() : sv->add_other_values();

            setv->set_property(setting);
            if (chs.oracle_values.size() == 2)
            {
                if (rg.nextBool())
                {
                    setv->set_value(*chs.oracle_values.begin());
                    nsettings.push_back(*std::next(chs.oracle_values.begin(), 1));
                }
                else
                {
                    setv->set_value(*std::next(chs.oracle_values.begin(), 1));
                    nsettings.push_back(*(chs.oracle_values.begin()));
                }
            }
            else
            {
                const String & fvalue = rg.pickRandomly(chs.oracle_values);
                String svalue = rg.pickRandomly(chs.oracle_values);

                for (uint32_t j = 0; j < 4 && fvalue == svalue; j++)
                {
                    /// Pick another value until they are different
                    svalue = rg.pickRandomly(chs.oracle_values);
                }
                setv->set_value(fvalue);
                nsettings.push_back(svalue);
            }
            can_test_oracle_result &= !chs.changes_behavior;
        }
    }
    return use_settings;
}

void QueryOracle::generateSecondSetting(
    RandomGenerator & rg, StatementGenerator & gen, const bool use_settings, const SQLQuery & sq1, SQLQuery & sq3)
{
    SQLQueryInner * sq = sq3.mutable_single_query()->mutable_explain()->mutable_inner_query();

    if (use_settings)
    {
        const SettingValues & osv = sq1.single_query().explain().inner_query().setting_values();
        SettingValues * sv = sq->mutable_setting_values();

        for (size_t i = 0; i < nsettings.size(); i++)
        {
            const SetValue & osetv = i == 0 ? osv.set_value() : osv.other_values(static_cast<int>(i - 1));
            SetValue * setv = i == 0 ? sv->mutable_set_value() : sv->add_other_values();

            setv->set_property(osetv.property());
            setv->set_value(nsettings[i]);
        }
    }
    else
    {
        gen.generateNextSystemStatement(rg, false, sq->mutable_system_cmd());
    }
}

void QueryOracle::generateOracleSelectQuery(RandomGenerator & rg, const PeerQuery pq, StatementGenerator & gen, SQLQuery & sq2)
{
    bool indexes = false;
    Select * sel = nullptr;
    Select * query = nullptr;
    SelectParen * sparen = nullptr;
    const uint32_t ncols = rg.randomInt<uint32_t>(1, 5);

    peer_query = pq;
    if (peer_query == PeerQuery::ClickHouseOnly && (fc.measure_performance || fc.compare_explains) && rg.nextBool())
    {
        const bool next_opt = rg.nextBool();

        measure_performance = fc.measure_performance && (!fc.compare_explains || next_opt);
        compare_explain = fc.compare_explains && (!fc.measure_performance || !next_opt);
    }
    const bool global_aggregate = !measure_performance && !compare_explain && rg.nextSmallNumber() < 4;

    if (measure_performance)
    {
        /// When measuring performance, don't insert into file
        sel = query = sq2.mutable_single_query()->mutable_explain()->mutable_inner_query()->mutable_select()->mutable_sel();
    }
    else
    {
        Insert * ins = sq2.mutable_single_query()->mutable_explain()->mutable_inner_query()->mutable_insert();
        sparen = ins->mutable_select();
        FileFunc * ff = ins->mutable_tof()->mutable_tfunc()->mutable_file();
        const String & outf = rg.pickRandomly(QueryOracle::oracleFormats);

        const auto err = std::filesystem::remove(qcfile);
        UNUSED(err);
        ff->set_path(qsfile.generic_string());
        ff->set_format(outf);
        ff->set_fname(FileFunc_FName::FileFunc_FName_file);
        sel = query = sparen->mutable_select();
    }

    gen.setAllowNotDetermistic(false);
    gen.enforceFinal(true);
    gen.generatingPeerQuery(pq);
    gen.setAllowEngineUDF(peer_query != PeerQuery::ClickHouseOnly);
    if (compare_explain)
    {
        /// INSERT INTO FILE EXPLAIN SELECT is not supported, so run
        /// INSERT INTO FILE SELECT * FROM (EXPLAIN SELECT);
        SelectStatementCore * nsel = query->mutable_select_core();
        JoinedTableOrFunction * jtf = nsel->mutable_from()->mutable_tos()->mutable_join_clause()->mutable_tos()->mutable_joined_table();
        ExplainQuery * eq = jtf->mutable_tof()->mutable_select();

        if (rg.nextBool())
        {
            ExplainOption * eopt = eq->add_opts();

            eopt->set_opt(ExplainOption_ExplainOpt::ExplainOption_ExplainOpt_indexes);
            eopt->set_val(1);
            indexes = true;
        }
        if (rg.nextBool())
        {
            ExplainOption * eopt = eq->add_opts();

            eopt->set_opt(ExplainOption_ExplainOpt::ExplainOption_ExplainOpt_actions);
            eopt->set_val(1);
        }
        eq->set_is_explain(true);
        /// Remove `__set_` words
        /// regexp_replace(line, '__set_[0-9]+', '')
        ExprColAlias * eca = nsel->add_result_columns()->mutable_eca();
        SQLFuncCall * fcall = eca->mutable_expr()->mutable_comp_expr()->mutable_func_call();

        eca->mutable_col_alias()->set_column("explain");
        fcall->mutable_func()->set_catalog_func("REGEXP_REPLACE");
        setColumnRef(fcall->add_args()->mutable_expr(), "explain");
        fcall->add_args()->mutable_expr()->mutable_lit_val()->set_no_quote_str("'__set_[0-9]+'");
        fcall->add_args()->mutable_expr()->mutable_lit_val()->set_no_quote_str("''");

        /// Filter out granules and parts read, because rows are being inserted all at once.
        /// WHERE NOT match(explain, '^\ *(Parts|Granules|Ranges):')
        UnaryExpr * uexpr = nsel->mutable_where()->mutable_expr()->mutable_expr()->mutable_comp_expr()->mutable_unary_expr();
        SQLFuncCall * fcall2 = uexpr->mutable_expr()->mutable_comp_expr()->mutable_func_call();

        uexpr->set_unary_op(UnaryOperator::UNOP_NOT);
        fcall2->mutable_func()->set_catalog_func("match");
        setColumnRef(fcall2->add_args()->mutable_expr(), "explain");
        fcall2->add_args()->mutable_expr()->mutable_lit_val()->set_no_quote_str("'^\\ *(Parts|Granules|Ranges):'");
        jtf->mutable_table_alias()->set_value("ex");
        jtf->add_col_aliases()->set_column("explain");

        query = eq->mutable_inner_query()->mutable_select()->mutable_sel();
    }
    gen.resetAliasCounter();
    gen.generateSelect(rg, true, global_aggregate, ncols, std::numeric_limits<uint32_t>::max(), std::nullopt, query);
    gen.setAllowNotDetermistic(true);
    gen.enforceFinal(false);
    gen.generatingPeerQuery(PeerQuery::None);
    gen.setAllowEngineUDF(true);

    if (!measure_performance && !compare_explain && !global_aggregate)
    {
        /// If not global aggregate, use ORDER BY clause
        Select * osel = sparen->release_select();
        sel = sparen->mutable_select();
        SelectStatementCore * nsel = sel->mutable_select_core();
        nsel->mutable_from()
            ->mutable_tos()
            ->mutable_join_clause()
            ->mutable_tos()
            ->mutable_joined_table()
            ->mutable_tof()
            ->mutable_select()
            ->mutable_inner_query()
            ->mutable_select()
            ->set_allocated_sel(osel);
        nsel->mutable_orderby()->set_oall(true);
    }
    SettingValues * svs = sel->mutable_setting_values();

    finishSettings(svs);
    if (peer_query == PeerQuery::None)
    {
        /// `maybeUpdateOracleSelectQuery` may replace a table with a remote or table function call,
        /// whose virtual columns (`_table`, `_path` etc.) differ, so keep them out of `SELECT *`.
        StatementGenerator::appendSetting(svs, "asterisk_include_virtual_columns", "0");
    }
    if (measure_performance)
    {
        /// Add tag to find query later on
        StatementGenerator::appendSetting(svs, "log_comment", "'measure_performance'");
    }
    else if (indexes)
    {
        /// These settings are relevant to show index information
        StatementGenerator::appendSetting(svs, "use_query_condition_cache", "0");
        StatementGenerator::appendSetting(svs, "use_skip_indexes_on_data_read", "0");
    }
}

void QueryOracle::iterateQuery(google::protobuf::Message & message, const std::vector<MatchHandler> & rules)
{
    bool handled = false;
    const google::protobuf::Descriptor * desc = message.GetDescriptor();
    const google::protobuf::Reflection * refl = message.GetReflection();

    checkStackSize();
    for (const auto & rh : rules)
    {
        if (rh.predicate(message))
        {
            /// If this message itself is the target type, mutate it.
            /// If the handler returns true, it consumed the node — skip recursion into children
            /// to avoid double-replacing nested sub-messages created by the handler itself.
            handled |= rh.handler(message);
        }
    }
    if (handled)
    {
        return;
    }
    const int field_count = desc->field_count();
    for (int i = 0; i < field_count; ++i)
    {
        const google::protobuf::FieldDescriptor * field = desc->field(i);

        if (field->is_repeated())
        {
            if (field->cpp_type() == google::protobuf::FieldDescriptor::CPPTYPE_MESSAGE)
            {
                const int n = refl->FieldSize(message, field);
                for (int idx = 0; idx < n; ++idx)
                {
                    google::protobuf::Message * sub = refl->MutableRepeatedMessage(&message, field, idx);
                    iterateQuery(*sub, rules);
                }
            }
        }
        else if (field->cpp_type() == google::protobuf::FieldDescriptor::CPPTYPE_MESSAGE)
        {
            if (!refl->HasField(message, field))
            {
                continue;
            }
            google::protobuf::Message * sub = refl->MutableMessage(&message, field);
            iterateQuery(*sub, rules);
        }
    }
}

void QueryOracle::maybeUpdateOracleSelectQuery(RandomGenerator & rg, StatementGenerator & gen, const SQLQuery & sq1, SQLQuery & sq2)
{
    sq2.CopyFrom(sq1);
    chassert(!compare_explain);
    if (rg.nextBool())
    {
        /// Swap query parts
        std::vector<MatchHandler> rules;
        SQLQueryInner * sq2inner = sq2.mutable_single_query()->mutable_explain()->mutable_inner_query();
        Select & nsel
            = *(measure_performance ? sq2inner->mutable_select()->mutable_sel()
                                    : sq2inner->mutable_insert()->mutable_select()->mutable_select());

        rules.push_back(
            MatchHandler{
                .predicate
                = [](const google::protobuf::Message & m) { return m.GetDescriptor()->full_name() == "BuzzHouse.TableOrFunction"; },
                .handler = [&](google::protobuf::Message & message) -> bool
                {
                    TableOrFunction * tf = dynamic_cast<TableOrFunction *>(&message);

                    chassert(tf);
                    if (tf && tf->has_est() && !compare_explain)
                    {
                        const ExprSchemaTable & est = tf->est();

                        if (!isSystemDatabase(est))
                        {
                            const String tkey = StatementGenerator::getNameFromProto(est.table().value());

                            if (gen.tables.contains(tkey))
                            {
                                /// Replace table with table function call
                                const SQLTable & t = gen.tables.at(tkey);

                                /// The table function's `structure` lists the columns in arbitrary order, which `SELECT *`
                                /// would expose, so only swap a table whose structure has a single entry.
                                gen.flatTableColumnPath(to_remote_entries, t.cols, [](const SQLColumn &) { return true; });
                                const bool single_structure_entry = gen.remote_entries.size() <= 1;
                                gen.remote_entries.clear();

                                gen.setAllowNotDetermistic(false);
                                if (single_structure_entry && t.isEngineReplaceable() && rg.nextSmallNumber() < 5)
                                {
                                    gen.setTableFunction(rg, TableFunctionUsage::EngineReplace, t, tf->mutable_tfunc());
                                }
                                else if (rg.nextSmallNumber() < 3)
                                {
                                    gen.setTableFunction(rg, TableFunctionUsage::RemoteCall, t, tf->mutable_tfunc());
                                }
                                gen.setAllowNotDetermistic(true);
                                /// Stop recursion: the replacement created a new inner tof->est that
                                /// would otherwise be visited and replaced again (producing nested remote calls).
                                return true;
                            }
                        }
                    }
                    return false;
                }});
        iterateQuery(nsel, rules);
    }
}

void QueryOracle::truncatePeerTables(const StatementGenerator & gen)
{
    for (const auto & entry : found_tables)
    {
        /// First truncate tables
        other_steps_success &= gen.connections.truncatePeerTableOnRemote(gen.tables.at(entry));
    }
}

void QueryOracle::optimizePeerTables(const StatementGenerator & gen)
{
    for (const auto & entry : found_tables)
    {
        /// Lastly optimize tables
        const auto & ntable = gen.tables.at(entry);

        other_steps_success &= gen.connections.optimizeTableForOracle(PeerTableDatabase::ClickHouse, ntable);
        if (measure_performance)
        {
            other_steps_success &= gen.connections.optimizeTableForOracle(PeerTableDatabase::None, ntable);
        }
    }
}

void QueryOracle::replaceQueryWithTablePeers(
    RandomGenerator & rg, const SQLQuery & sq1, StatementGenerator & gen, std::vector<SQLQuery> & peer_queries, SQLQuery & sq2)
{
    std::vector<MatchHandler> rules;
    found_tables.clear();
    peer_queries.clear();

    sq2.CopyFrom(sq1);
    SQLQueryInner * sq2inner = sq2.mutable_single_query()->mutable_explain()->mutable_inner_query();
    Select & nsel = *(
        measure_performance ? sq2inner->mutable_select()->mutable_sel() : sq2inner->mutable_insert()->mutable_select()->mutable_select());

    /// Replace references
    rules.push_back(
        MatchHandler{
            .predicate = [](const google::protobuf::Message & m) { return m.GetDescriptor()->full_name() == "BuzzHouse.TableOrSubquery"; },
            .handler = [&](google::protobuf::Message & message) -> bool
            {
                TableOrSubquery * tos = dynamic_cast<TableOrSubquery *>(&message);

                chassert(tos);
                if (tos && tos->has_joined_table())
                {
                    bool res = false;
                    JoinedTableOrFunction & jtf = *tos->mutable_joined_table();
                    TableOrFunction & tf = *jtf.mutable_tof();

                    if (tf.has_est())
                    {
                        const ExprSchemaTable & est = tf.est();

                        if (!isSystemDatabase(est))
                        {
                            const String tkey = StatementGenerator::getNameFromProto(est.table().value());

                            if (gen.tables.contains(tkey))
                            {
                                const SQLTable & t = gen.tables.at(tkey);

                                if (t.hasDatabasePeer())
                                {
                                    if (peer_query != PeerQuery::ClickHouseOnly)
                                    {
                                        insertOnTableOrCluster(rg, gen, t, true, &tf);
                                    }
                                    found_tables.insert(tkey);
                                    res = !t.hasClickHousePeer();
                                    can_test_oracle_result &= t.hasClickHousePeer();
                                }
                            }
                        }
                    }
                    /// Remove final for MySQL and PostgreSQL calls
                    jtf.set_final(jtf.final() && !res);
                }
                return false;
            }});
    iterateQuery(nsel, rules);

    if (peer_query == PeerQuery::ClickHouseOnly && !measure_performance)
    {
        /// Use a different file for the peer database
        FileFunc & ff = *sq2.mutable_single_query()
                             ->mutable_explain()
                             ->mutable_inner_query()
                             ->mutable_insert()
                             ->mutable_tof()
                             ->mutable_tfunc()
                             ->mutable_file();

        const auto err = std::filesystem::remove(qfile_peer);
        UNUSED(err);
        ff.set_path(qfile_peer.generic_string());
    }
    for (const auto & entry : found_tables)
    {
        SQLQuery next2;
        const SQLTable & t = gen.tables.at(entry);
        Insert * ins = next2.mutable_single_query()->mutable_explain()->mutable_inner_query()->mutable_insert();
        SelectStatementCore * sel = ins->mutable_select()->mutable_select()->mutable_select_core();

        if (t.isMergeTreeFamily(true) && t.can_run_merges)
        {
            /// Apply delete mask
            SQLQuery next;
            const std::optional<String> & cluster = t.getCluster();
            Alter * alter = next.mutable_single_query()->mutable_explain()->mutable_inner_query()->mutable_alter();

            alter->set_sobject(SQLObject::TABLE);
            t.setName(alter->mutable_object()->mutable_est(), false);
            if (cluster.has_value())
            {
                alter->mutable_cluster()->set_cluster(cluster.value());
            }
            alter->mutable_alter()->mutable_delete_mask();
            peer_queries.emplace_back(next);
        }
        /// Then insert the data
        insertOnTableOrCluster(rg, gen, t, true, ins->mutable_tof());
        JoinedTableOrFunction * jtf = sel->mutable_from()->mutable_tos()->mutable_join_clause()->mutable_tos()->mutable_joined_table();
        selectFromTableOrMerge(rg, gen, t, jtf->mutable_tof());
        jtf->set_final(t.supportsFinal(true));
        gen.flatTableColumnPath(skip_nested_node | flat_nested, t.cols, [](const SQLColumn & c) { return c.canBeInserted(); });
        for (const auto & colRef : gen.entries)
        {
            gen.columnPathRef(colRef, ins->add_cols());
            gen.columnPathRef(colRef, sel->add_result_columns()->mutable_etc()->mutable_col()->mutable_path());
        }
        gen.entries.clear();
        /// Store exactly the `FINAL` rows: a merge on insert would drop all-zero `SummingMergeTree` rows
        StatementGenerator::appendSetting(ins->mutable_setting_values(), "optimize_on_insert", "0");
        peer_queries.emplace_back(next2);
    }
}

void QueryOracle::resetOracleValues()
{
    peer_query = PeerQuery::AllPeers;
    compare_explain = false;
    compare_concurrent_write = false;
    measure_performance = false;
    first_errcode = 0;
    other_steps_success = true;
    oracle_combination = OracleCombination::WHERE_ONLY;
    can_test_oracle_result = can_test_success = fc.compare_success_results;
    nrows = 0;
    res1 = PerformanceResult();
    res2 = PerformanceResult();
}

void QueryOracle::setIntermediateStepSuccess(const bool success)
{
    other_steps_success &= success;
}

void QueryOracle::processFirstOracleQueryResult(const int errcode, ExternalIntegrations & ei)
{
    if (can_test_oracle_result)
    {
        if (!errcode)
        {
            if (measure_performance)
            {
                other_steps_success &= ei.getPerformanceMetricsForLastQuery(PeerTableDatabase::None, this->res1);
            }
            else
            {
                md5_hash1.hashFile(qcfile.generic_string(), first_digest);
            }
        }
        first_errcode = errcode;
    }
}

void QueryOracle::processSecondOracleQueryResult(const int errcode, ExternalIntegrations & ei, const String & oracle_name)
{
    if (other_steps_success && can_test_oracle_result)
    {
        if (can_test_success && ((first_errcode && !errcode) || (!first_errcode && errcode))
            && !fc.oracle_ignore_error_codes.contains(static_cast<uint32_t>(first_errcode ? first_errcode : errcode)))
        {
            throw DB::Exception(
                DB::ErrorCodes::BUZZHOUSE_ORACLE,
                "{}: failed with different success results: {} vs {}",
                oracle_name,
                DB::ErrorCodes::getName(first_errcode),
                DB::ErrorCodes::getName(errcode));
        }
        if (!first_errcode && !errcode)
        {
            if (measure_performance)
            {
                if (ei.getPerformanceMetricsForLastQuery(PeerTableDatabase::ClickHouse, this->res2))
                {
                    fc.comparePerformanceResults(oracle_name, this->res1, this->res2);
                }
            }
            else
            {
                md5_hash2.hashFile((peer_query == PeerQuery::ClickHouseOnly ? qfile_peer : qcfile).generic_string(), second_digest);
                if (first_digest != second_digest)
                {
                    throw DB::Exception(DB::ErrorCodes::BUZZHOUSE_ORACLE, "{}: failed with different result sets", oracle_name);
                }
            }
        }
    }
}

}
