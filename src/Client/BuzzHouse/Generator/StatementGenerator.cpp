#include <Client/BuzzHouse/Generator/RandomSettings.h>
#include <Client/BuzzHouse/Generator/SQLCatalog.h>
#include <Client/BuzzHouse/Generator/SQLTypes.h>
#include <Client/BuzzHouse/Generator/StatementGenerator.h>


namespace BuzzHouse
{

const std::unordered_map<JoinType, std::vector<JoinConst>> StatementGenerator::joinMappings
    = {{J_LEFT, {J_ANY, J_ALL, J_SEMI, J_ANTI, J_ASOF, J_NATURAL}},
       {J_INNER, {J_ANY, J_ALL, J_ASOF, J_NATURAL}},
       {J_RIGHT, {J_ANY, J_ALL, J_SEMI, J_ANTI, J_NATURAL}},
       {J_FULL, {J_ANY, J_ALL, J_NATURAL}},
       {J_PASTE, {}},
       {J_CROSS, {}},
       {J_COMMA, {}}};

bool StatementGenerator::rowPolicyForOracle(const SQLPolicy & p) const
{
    if (!(p.is_row && p.where_expr.has_value() && p.targets_oracle_role))
        return false;
    size_t siblings_targeting_oracle = 0;
    for (const auto & [_, other] : policies)
    {
        if (other.is_row && other.targets_oracle_role && other.table_key == p.table_key)
        {
            ++siblings_targeting_oracle;
            if (siblings_targeting_oracle > 1)
                return false;
        }
    }
    return siblings_targeting_oracle == 1;
}

StatementGenerator::StatementGenerator(
    RandomGenerator & rg, FuzzConfig & fuzzc, ExternalIntegrations & conn, const bool supports_cloud_features_)
    : fc(fuzzc)
    , next_type_mask(fc.type_mask)
    , connections(conn)
    , supports_cloud_features(supports_cloud_features_)
    , det_funcs(fc.det_funcs)
    , nondet_funcs(fc.nondet_funcs)
    , common_funcs(fc.common_funcs)
    , det_aggrs(fc.det_aggrs)
    , simple_det_aggrs(fc.simple_det_aggrs)
    , nondet_aggrs(fc.nondet_aggrs)
    , SQLGen(ProbabilityGenerator(
          static_cast<ProbabilityStrategy>(rg.randomInt<uint32_t>(0, 2)),
          rg.nextInFullRange(),
          {{
              {0.05, 0.20}, /// CreateTable
              {0.05, 0.25}, /// CreateView
              {0.01, 0.05}, /// Drop
              {0.15, 0.35}, /// Insert
              {0.01, 0.08}, /// LightDelete
              {0.01, 0.03}, /// Truncate
              {0.01, 0.08}, /// OptimizeTable
              {0.01, 0.05}, /// CheckTable
              {0.01, 0.03}, /// DescTable
              {0.01, 0.10}, /// Exchange
              {0.03, 0.25}, /// Alter
              {0.06, 0.25}, /// SetValues
              {0.03, 0.10}, /// Attach
              {0.01, 0.06}, /// Detach
              {0.02, 0.08}, /// CreateDatabase
              {0.02, 0.08}, /// CreateFunction
              {0.05, 0.20}, /// SystemStmt
              {0.01, 0.15}, /// BackupOrRestore
              {0.05, 0.15}, /// CreateDictionary
              {0.01, 0.10}, /// Rename
              {0.01, 0.10}, /// LightUpdate
              {0.30, 0.90}, /// SelectQuery
              {0.01, 0.10}, /// Kill
              {0.01, 0.08}, /// ShowStatement
              {0.02, 0.08}, /// CreatePolicy
              {0.01, 0.15}, /// SnapshotQuery
              {0.01, 0.08}, /// CreateHypotheticalIndex
              {0.01, 0.08} /// CreateHypotheticalProjection
          }},
          "SQL statements"))
    , litGen(ProbabilityGenerator(
          static_cast<ProbabilityStrategy>(rg.randomInt<uint32_t>(0, 2)),
          rg.nextInFullRange(),
          {{
              {0.01, 0.10}, /// LitHugeInt
              {0.01, 0.10}, /// LitUHugeInt
              {0.01, 0.35}, /// LitInt
              {0.01, 0.35}, /// LitUInt
              {0.01, 0.10}, /// LitTime
              {0.01, 0.10}, /// LitDate
              {0.01, 0.10}, /// LitDateTime
              {0.01, 0.15}, /// LitDecimal
              {0.01, 0.30}, /// LitRandStr
              {0.01, 0.05}, /// LitUUID
              {0.01, 0.05}, /// LitIPv4
              {0.01, 0.05}, /// LitIPv6
              {0.01, 0.10}, /// LitGeo
              {0.01, 0.30}, /// LitStr
              {0.01, 0.25}, /// LitSpecial
              {0.01, 0.10}, /// LitJSON
              {0.01, 0.15}, /// LitNULLVal
              {0.01, 0.10}, /// LitFraction
          }},
          "SQL expression literals"))
    , expGen(ProbabilityGenerator(
          static_cast<ProbabilityStrategy>(rg.randomInt<uint32_t>(0, 2)),
          rg.nextInFullRange(),
          {{
              {0.01, 0.40}, /// Literal
              {0.01, 0.60}, /// ColumnRef
              {0.01, 0.25}, /// Predicate
              {0.01, 0.10}, /// CastExpr
              {0.01, 0.15}, /// UnaryExpr
              {0.01, 0.05}, /// IntervalExpr
              {0.01, 0.03}, /// ColumnsExpr
              {0.01, 0.20}, /// CondExpr
              {0.01, 0.20}, /// CaseExpr
              {0.01, 0.10}, /// SubqueryExpr
              {0.01, 0.20}, /// BinaryExpr
              {0.01, 0.30}, /// ArrayTupleExpr
              {0.01, 0.60}, /// FuncExpr
              {0.01, 0.25}, /// WindowFuncExpr
              {0.01, 0.10}, /// TableStarExpr
              {0.01, 0.05}, /// LambdaExpr
              {0.01, 0.05}, /// ProjectionExpr
              {0.01, 0.15}, /// DictExpr
              {0.01, 0.15}, /// JoinExpr
              {0.01, 0.15}, /// StarExpr
              {0.005, 0.005}, /// LitAggrState
              {0.005, 0.005}, /// LitReinterpret
              {0.005, 0.005} /// LitAccurateCast
          }},
          "SQL expressions"))
    , predGen(ProbabilityGenerator(
          static_cast<ProbabilityStrategy>(rg.randomInt<uint32_t>(0, 2)),
          rg.nextInFullRange(),
          {{
              {0.03, 0.30}, /// UnaryExpr
              {0.10, 0.50}, /// BinaryExpr
              {0.05, 0.20}, /// BetweenExpr
              {0.02, 0.15}, /// InExpr
              {0.02, 0.15}, /// AnyExpr
              {0.05, 0.20}, /// IsNullExpr
              {0.02, 0.15}, /// ExistsExpr
              {0.03, 0.20}, /// LikeExpr
              {0.10, 0.35}, /// SearchExpr
              {0.03, 0.05} /// OtherExpr
          }},
          "SQL predicates"))
    , queryGen(ProbabilityGenerator(
          static_cast<ProbabilityStrategy>(rg.randomInt<uint32_t>(0, 2)),
          rg.nextInFullRange(),
          {{
              {0.15, 0.70}, /// DerivatedTable
              {0.10, 0.20}, /// CTE
              {0.15, 0.80}, /// Table
              {0.10, 0.40}, /// View
              {0.05, 0.15}, /// RemoteUDF
              {0.02, 0.20}, /// NumbersUDF
              {0.02, 0.05}, /// SystemTable
              {0.01, 0.05}, /// MergeUDF
              {0.05, 0.15}, /// ClusterUDF
              {0.01, 0.05}, /// LoopUDF
              {0.03, 0.10}, /// ValuesUDF
              {0.01, 0.05}, /// RandomDataUDF
              {0.10, 0.30}, /// Dictionary
              {0.02, 0.10}, /// URLEncodedTable
              {0.10, 0.50}, /// TableEngineUDF
              {0.01, 0.05}, /// RandomTableUDF
              {0.01, 0.03}, /// MergeIndexUDF
              {0.01, 0.03}, /// MergeProjectionUDF
              {0.01, 0.03}, /// MergeTextIndexUDF
              {0.01, 0.03}, /// MergeIndexAnalyzeUDF
              {0.01, 0.03}, /// MergeCodecBlockCountsUDF
              {0.005, 0.02}, /// FilesystemUDF (filesystem reads files, gate behind allow_not_deterministic)
              {0.005, 0.02} /// ObfuscateUDF (an infinite source, gate behind allow_infinite_tables)
          }},
          "SQL queries"))
    , SQLMask(static_cast<size_t>(SQLOp::CreateHypotheticalProjection) + 1, true)
    , litMask(static_cast<size_t>(LitOp::LitFraction) + 1, true)
    , expMask(static_cast<size_t>(ExpOp::LitAccurateCast) + 1, true)
    , predMask(static_cast<size_t>(PredOp::OtherExpr) + 1, true)
    , queryMask(static_cast<size_t>(QueryOp::ObfuscateUDF) + 1, true)
{
    chassert(enum8_ids.size() > enum_values.size() && enum16_ids.size() > enum_values.size());

    /// Add single argument functions for non sargable predicates
    for (const auto & entry : det_funcs)
    {
        if (entry.lambda_kind == LambdaKind::None && entry.min_args == 1)
        {
            one_arg_funcs.push_back(entry);
        }
    }
    for (const auto & entry : common_funcs)
    {
        if (entry.lambda_kind == LambdaKind::None && entry.min_args == 1)
        {
            one_arg_funcs.push_back(entry);
        }
    }
    /* Deterministic engines */
    likeEngsDeterministic = {MergeTree};
    if ((fc.engine_mask & allow_replacing_mergetree) != 0)
    {
        likeEngsDeterministic.emplace_back(ReplacingMergeTree);
    }
    if ((fc.engine_mask & allow_coalescing_mergetree) != 0)
    {
        likeEngsDeterministic.emplace_back(CoalescingMergeTree);
    }
    if ((fc.engine_mask & allow_summing_mergetree) != 0)
    {
        likeEngsDeterministic.emplace_back(SummingMergeTree);
    }
    if ((fc.engine_mask & allow_aggregating_mergetree) != 0)
    {
        likeEngsDeterministic.emplace_back(AggregatingMergeTree);
    }
    if ((fc.engine_mask & allow_file) != 0)
    {
        likeEngsDeterministic.emplace_back(File);
    }
    if ((fc.engine_mask & allow_null) != 0)
    {
        likeEngsDeterministic.emplace_back(Null);
    }
    if ((fc.engine_mask & allow_setengine) != 0)
    {
        likeEngsDeterministic.emplace_back(Set);
    }
    if ((fc.engine_mask & allow_join) != 0)
    {
        likeEngsDeterministic.emplace_back(Join);
    }
    if ((fc.engine_mask & allow_stripelog) != 0)
    {
        likeEngsDeterministic.emplace_back(StripeLog);
    }
    if ((fc.engine_mask & allow_log) != 0)
    {
        likeEngsDeterministic.emplace_back(Log);
    }
    if ((fc.engine_mask & allow_tinylog) != 0)
    {
        likeEngsDeterministic.emplace_back(TinyLog);
    }
    if ((fc.engine_mask & allow_embedded_rocksdb) != 0)
    {
        likeEngsDeterministic.emplace_back(EmbeddedRocksDB);
    }
    if (fc.allow_memory_tables && (fc.engine_mask & allow_memory) != 0)
    {
        likeEngsDeterministic.emplace_back(Memory);
    }
    if (!fc.keeper_map_path_prefix.empty() && (fc.engine_mask & allow_keepermap) != 0)
    {
        likeEngsDeterministic.emplace_back(KeeperMap);
    }
    likeEngsNotDeterministic.insert(likeEngsNotDeterministic.end(), likeEngsDeterministic.begin(), likeEngsDeterministic.end());
    /* Not deterministic engines */
    if ((fc.engine_mask & allow_merge) != 0)
    {
        likeEngsNotDeterministic.emplace_back(Merge);
    }
    likeEngsInfinite.insert(likeEngsInfinite.end(), likeEngsNotDeterministic.begin(), likeEngsNotDeterministic.end());
    if (fc.allow_infinite_tables && (fc.engine_mask & allow_generaterandom) != 0)
    {
        likeEngsInfinite.emplace_back(GenerateRandom);
    }
    /// Number of arguments after the dictionary name, and the attribute name if the function takes one
    dictFuncs = {
        {"dictGet", 1},
        {"dictGetAll", 1},
        {"dictGetChildren", 1},
        {"dictGetDescendants", 2},
        {"dictGetHierarchy", 1},
        {"dictGetInt32", 1},
        {"dictGetInt32OrDefault", 2},
        {"dictGetKeys", 1},
        {"dictGetOrDefault", 2},
        {"dictGetOrNull", 1},
        {"dictGetRoot", 1},
        {"dictHas", 1},
        {"dictIsIn", 2},
    };
    if ((fc.type_mask & allow_int8))
    {
        dictFuncs.insert({{"dictGetInt8", 1}, {"dictGetInt8OrDefault", 2}});
    }
    if ((fc.type_mask & allow_int16))
    {
        dictFuncs.insert({{"dictGetInt16", 1}, {"dictGetInt16OrDefault", 2}});
    }
    if ((fc.type_mask & allow_int64))
    {
        dictFuncs.insert({{"dictGetInt64", 1}, {"dictGetInt64OrDefault", 2}});
    }
    if ((fc.type_mask & allow_unsigned_int) != 0)
    {
        if ((fc.type_mask & allow_int8))
        {
            dictFuncs.insert({{"dictGetUInt8", 1}, {"dictGetUInt8OrDefault", 2}});
        }
        if ((fc.type_mask & allow_int16))
        {
            dictFuncs.insert({{"dictGetUInt16", 1}, {"dictGetUInt16OrDefault", 2}});
        }
        dictFuncs.insert({{"dictGetUInt32", 1}, {"dictGetUInt32OrDefault", 2}});
        if ((fc.type_mask & allow_int64))
        {
            dictFuncs.insert({{"dictGetUInt64", 1}, {"dictGetUInt64OrDefault", 2}});
        }
    }
    if (fc.fuzz_floating_points && (fc.type_mask & allow_float32) != 0)
    {
        dictFuncs.insert({{"dictGetFloat32", 1}, {"dictGetFloat32OrDefault", 2}});
    }
    if (fc.fuzz_floating_points && (fc.type_mask & allow_float64) != 0)
    {
        dictFuncs.insert({{"dictGetFloat64", 1}, {"dictGetFloat64OrDefault", 2}});
    }
    if ((fc.type_mask & allow_dates) != 0)
    {
        dictFuncs.insert({{"dictGetDate", 1}, {"dictGetDateOrDefault", 2}});
    }
    if ((fc.type_mask & allow_datetimes) != 0)
    {
        dictFuncs.insert({{"dictGetDateTime", 1}, {"dictGetDateTimeOrDefault", 2}});
    }
    if ((fc.type_mask & allow_uuid) != 0)
    {
        dictFuncs.insert({{"dictGetUUID", 1}, {"dictGetUUIDOrDefault", 2}});
    }
    if ((fc.type_mask & allow_strings) != 0)
    {
        dictFuncs.insert({{"dictGetString", 1}, {"dictGetStringOrDefault", 2}});
    }
    if ((fc.type_mask & allow_ipv4) != 0)
    {
        dictFuncs.insert({{"dictGetIPv4", 1}, {"dictGetIPv4OrDefault", 2}});
    }
    if ((fc.type_mask & allow_ipv6) != 0)
    {
        dictFuncs.insert({{"dictGetIPv6", 1}, {"dictGetIPv6OrDefault", 2}});
    }
}


void StatementGenerator::generateStorage(RandomGenerator & rg, Storage * store) const
{
    /// `TO VOLUME` takes a volume name, fall back to `TO DISK` when none was loaded
    if (!fc.volumes.empty() && rg.nextBool())
    {
        store->set_storage(Storage_DataStorage_VOLUME);
        store->set_storage_name(rg.pickRandomly(fc.volumes));
    }
    else
    {
        store->set_storage(Storage_DataStorage_DISK);
        store->set_storage_name(rg.pickRandomly(fc.disks).name);
    }
}

void StatementGenerator::setClusterClause(
    RandomGenerator & rg, const std::optional<String> & cluster, Cluster * clu, const bool force) const
{
    if ((cluster.has_value() && (!this->allow_not_deterministic || rg.nextSmallNumber() < 9))
        || (!fc.clusters.empty() && (force || rg.nextMediumNumber() < 19)))
    {
        clu->set_cluster(
            (cluster.has_value() && (!this->allow_not_deterministic || fc.clusters.empty() || rg.nextSmallNumber() < 7))
                ? cluster.value()
                : rg.pickRandomly(fc.clusters));
    }
}

void StatementGenerator::setDatabaseClusterClause(RandomGenerator & rg, const std::shared_ptr<SQLDatabase> & db, Cluster * clu) const
{
    /// A `Replicated` or `Shared` database is also a cluster named after it, a pass-through for DDL on its objects
    if (db && db->isReplicatedOrSharedDatabase() && rg.nextSmallNumber() < 4)
    {
        clu->set_cluster(db->getName());
    }
}

void StatementGenerator::generateHotTableSettingsValues(RandomGenerator & rg, const bool create, SettingValues * vals)
{
    std::uniform_int_distribution<size_t> settings_range(1, fc.hot_table_settings.size());
    const size_t nsets = settings_range(rg.generator);

    /// Add hot table settings
    chassert(this->ids.empty());
    for (size_t i = 0; i < fc.hot_table_settings.size(); i++)
    {
        this->ids.emplace_back(i);
    }
    std::shuffle(this->ids.begin(), this->ids.end(), rg.generator);

    for (size_t i = 0; i < nsets; i++)
    {
        /// During table creating enable settings if so
        const String & next = fc.hot_table_settings[this->ids[i]];
        SetValue * sv = vals->has_set_value() ? vals->add_other_values() : vals->mutable_set_value();
        const auto & sett = allTableSettings.at(MergeTree).at(next);
        const auto & ov = sett.oracle_values;

        sv->set_property(next);
        sv->set_value(
            (create && ov.size() == 2 && ov.contains("0") && ov.contains("1"))
                ? "1"
                : ((ov.empty() || rg.nextSmallNumber() < 4) ? sett.random_func(rg, fc) : rg.pickRandomly(ov)));
    }
    this->ids.clear();
}

void StatementGenerator::generateSettingValues(
    RandomGenerator & rg, const std::unordered_map<String, CHSetting> & settings, const size_t nvalues, SettingValues * vals)
{
    for (size_t i = 0; i < nvalues; i++)
    {
        const String & setting = rg.pickRandomly(settings);
        SetValue * set = vals->has_set_value() ? vals->add_other_values() : vals->mutable_set_value();

        set->set_property(setting);
        set->set_value(settings.at(setting).random_func(rg, fc));
    }
}

void StatementGenerator::generateSettingValues(
    RandomGenerator & rg, const std::unordered_map<String, CHSetting> & settings, SettingValues * vals)
{
    std::uniform_int_distribution<size_t> settings_range(1, std::min<size_t>(settings.size(), 40));

    generateSettingValues(rg, settings, settings_range(rg.generator), vals);
}

void StatementGenerator::generateHotTableSettingList(RandomGenerator & rg, SettingList * sl)
{
    std::uniform_int_distribution<size_t> settings_range(1, std::min<size_t>(fc.hot_table_settings.size(), 3));
    const size_t nvalues = settings_range(rg.generator);

    chassert(this->ids.empty());
    for (size_t i = 0; i < fc.hot_table_settings.size(); i++)
    {
        this->ids.emplace_back(i);
    }
    std::shuffle(this->ids.begin(), this->ids.end(), rg.generator);
    for (size_t i = 0; i < nvalues; i++)
    {
        const String & next = fc.hot_table_settings[this->ids[i]];

        if (sl->has_setting())
        {
            sl->add_other_settings(next);
        }
        else
        {
            sl->set_setting(next);
        }
    }
    this->ids.clear();
}

void StatementGenerator::generateSettingList(RandomGenerator & rg, const std::unordered_map<String, CHSetting> & settings, SettingList * sl)
{
    std::uniform_int_distribution<size_t> settings_range(1, std::min<size_t>(settings.size(), 5));
    const size_t nvalues = settings_range(rg.generator);

    for (size_t i = 0; i < nvalues; i++)
    {
        const String & next = rg.pickRandomly(settings);

        if (sl->has_setting())
        {
            sl->add_other_settings(next);
        }
        else
        {
            sl->set_setting(next);
        }
    }
}

void StatementGenerator::generateNextCreateFunction(RandomGenerator & rg, CreateFunction * cf)
{
    SQLFunction next;
    const bool replace = !functions.empty() && rg.nextMediumNumber() < 16;
    const bool prev_enforce_final = this->enforce_final;
    const bool prev_allow_not_deterministic = this->allow_not_deterministic;
    /// REPLACE FUNCTION syntax is not yet supported
    cf->set_create_opt(replace ? CreateReplaceOption::CreateOrReplace : CreateReplaceOption::Create);
    if (replace)
    {
        next.name = rg.pickRandomly(this->functions);
    }
    else
    {
        next.name = rg.nextIdentifier("f", this->function_counter, fc.allow_nasty_identifiers);
        ++this->function_counter;
    }
    next.nargs = std::min(this->remainingWidth(), rg.randomInt<uint32_t>(1, fc.max_columns));
    next.is_deterministic = rg.nextBool();
    /// If this function is later called by an oracle, then don't call it
    this->allow_not_deterministic = !next.is_deterministic;
    this->enforce_final = next.is_deterministic;
    generateLambdaCall(rg, next.nargs, cf->mutable_lexpr());
    this->levels.clear();
    this->enforce_final = prev_enforce_final;
    this->allow_not_deterministic = prev_allow_not_deterministic;
    if (!fc.clusters.empty() && rg.nextSmallNumber() < 4)
    {
        next.cluster = rg.pickRandomly(fc.clusters);
        setClusterClause(rg, next.cluster, cf->mutable_cluster());
    }
    next.setName(cf->mutable_function());
    const String fkey = next.name;
    this->staged_functions[fkey] = std::move(next);
}

static void SetViewInterval(RandomGenerator & rg, RefreshInterval * ri)
{
    std::uniform_int_distribution<uint32_t> next_dist(1, 10);
    std::uniform_int_distribution<uint32_t> i_range(1, static_cast<uint32_t>(RefreshInterval_RefreshUnit_MINUTE));

    ri->set_interval(next_dist(rg.generator));
    ri->set_unit(static_cast<RefreshInterval_RefreshUnit>(i_range(rg.generator)));
}

void StatementGenerator::generateNextRefreshableView(RandomGenerator & rg, const bool allow_incremental, RefreshableView * rv)
{
    const RefreshableView_RefreshPolicy pol = rg.nextBool() ? RefreshableView_RefreshPolicy::RefreshableView_RefreshPolicy_EVERY
                                                            : RefreshableView_RefreshPolicy::RefreshableView_RefreshPolicy_AFTER;

    rv->set_policy(pol);
    SetViewInterval(rg, rv->mutable_interval());
    if (pol == RefreshableView_RefreshPolicy::RefreshableView_RefreshPolicy_EVERY && rg.nextBool())
    {
        SetViewInterval(rg, rv->mutable_offset());
    }
    const bool has_tables = collectionHas<SQLTable>(attached_tables);
    const bool has_views = collectionHas<SQLView>(attached_views);
    const bool has_dictionaries = collectionHas<SQLDictionary>(attached_dictionaries);

    if (pol == RefreshableView_RefreshPolicy::RefreshableView_RefreshPolicy_EVERY
        && (has_tables || !systemTables.empty() || has_views || has_dictionaries) && rg.nextBool())
    {
        const uint32_t depend_table = 20 * static_cast<uint32_t>(has_tables);
        const uint32_t depend_system_table = 3 * static_cast<uint32_t>(!systemTables.empty());
        const uint32_t depend_view = 10 * static_cast<uint32_t>(has_views);
        const uint32_t depend_dictionary = 10 * static_cast<uint32_t>(has_dictionaries);

        rg.pickWeighted(
            {{depend_table,
              [&]
              {
                  const SQLTable & t = rg.pickRandomly(filterCollection<SQLTable>(attached_tables));

                  t.setName(rv->mutable_depends()->mutable_est(), false);
              }},
             {depend_system_table,
              [&]
              {
                  const auto & ntable = rg.pickRandomly(systemTables);

                  ntable.setName(rv->mutable_depends()->mutable_est());
              }},
             {depend_view,
              [&]
              {
                  const SQLView & v = rg.pickRandomly(filterCollection<SQLView>(attached_views));

                  v.setName(rv->mutable_depends()->mutable_est(), false);
              }},
             {depend_dictionary,
              [&]
              {
                  const SQLDictionary & d = rg.pickRandomly(filterCollection<SQLDictionary>(attached_dictionaries));

                  d.setName(rv->mutable_depends()->mutable_est(), false);
              }}});
    }
    if (rg.nextBool())
    {
        SetViewInterval(rg, rv->mutable_randomize());
    }
    rv->set_append(rg.nextBool());
    /// `INCREMENTAL` only parses after `APPEND`. The server also requires a single plain streaming
    /// source, which is only known once the SELECT is generated, so many draws are still rejected.
    if (rv->append() && allow_incremental && rg.nextSmallNumber() < 4)
    {
        rv->set_incremental(true);
    }
    if (rg.nextSmallNumber() < 4)
    {
        generateSettingValues(rg, refreshSettings, rv->mutable_setting_values());
    }
}

static void matchQueryAliases(const SQLView & v, Select * osel, Select * nsel)
{
    /// Make sure aliases match
    SelectStatementCore * ssc = nsel->mutable_select_core();
    JoinedTableOrFunction * jtf = ssc->mutable_from()->mutable_tos()->mutable_join_clause()->mutable_tos()->mutable_joined_table();

    for (const auto & entry : v.cols)
    {
        ssc->add_result_columns()
            ->mutable_eca()
            ->mutable_expr()
            ->mutable_comp_expr()
            ->mutable_expr_stc()
            ->mutable_col()
            ->mutable_path()
            ->mutable_col()
            ->set_column(entry);
        jtf->add_col_aliases()->set_column(entry);
    }
    jtf->mutable_tof()->mutable_select()->mutable_inner_query()->mutable_select()->set_allocated_sel(osel);
}

void StatementGenerator::generateNextCreateView(RandomGenerator & rg, CreateView * cv)
{
    SQLView next;
    uint32_t view_ncols = rg.randomInt<uint32_t>(1, fc.max_columns);
    const bool alltables = rg.nextMediumNumber() < 26;
    const bool prev_enforce_final = this->enforce_final;
    const bool prev_allow_not_deterministic = this->allow_not_deterministic;
    SelectParen * sparen = cv->mutable_select();

    SQLBase::setDeterministic(fc, rg, next);
    this->allow_not_deterministic = !next.isDeterministic();
    this->enforce_final = next.isDeterministic();
    next.is_temp = fc.allow_memory_tables && rg.nextMediumNumber() < 11;
    cv->set_is_temp(next.is_temp);
    const auto replaceViewLambda
        = [&next](const SQLView & v) { return v.isAttached() && (v.isDeterministic() || !next.isDeterministic()); };
    const bool replace = collectionCount<SQLView>(replaceViewLambda) > 3 && rg.nextMediumNumber() < 16;
    if (replace)
    {
        const SQLView & v = rg.pickRandomly(filterCollection<SQLView>(replaceViewLambda));

        next.db = v.db;
        next.name = v.getBaseName();
        next.counter = v.counter;
    }
    else
    {
        if ((!next.is_temp || alltables) && collectionHas<std::shared_ptr<SQLDatabase>>(attached_databases) && rg.nextSmallNumber() < 9)
        {
            next.db = rg.pickRandomly(filterCollection<std::shared_ptr<SQLDatabase>>(attached_databases));
        }
        next.counter = this->table_counter;
        ++this->table_counter;
        next.name = rg.nextIdentifier("v", next.counter, fc.allow_nasty_identifiers);
    }
    cv->set_create_opt(
        replace ? (rg.nextBool() ? CreateReplaceOption::CreateOrReplace : CreateReplaceOption::Replace) : CreateReplaceOption::Create);
    next.is_materialized = !next.is_temp && rg.nextBool();
    cv->set_materialized(next.is_materialized);
    next.setName(cv->mutable_est(), false);
    if (next.is_materialized)
    {
        const auto & table_to_lambda = [&view_ncols, &next](const SQLTable & t)
        { return t.isAttached() && t.cols.size() >= view_ncols && (t.isDeterministic() || !next.isDeterministic()); };
        next.has_with_cols = collectionHas<SQLTable>(table_to_lambda);
        const bool has_tables = collectionHas<SQLTable>(attached_tables);
        const bool has_to = (next.has_with_cols || has_tables) && rg.nextSmallNumber() < 7;

        next.engine.value = MergeTree;
        if (!has_to)
        {
            TableEngine * te = cv->mutable_engine();

            if (rg.nextSmallNumber() < 4)
            {
                getNextTableEngine(rg, false, next);
                te->set_engine(next.engine.value);
            }
            chassert(this->entries.empty());
            for (uint32_t i = 0; i < view_ncols; i++)
            {
                std::vector<ColumnPathChainEntry> path = {ColumnPathChainEntry("c" + std::to_string(i), nullptr)};
                entries.emplace_back(ColumnPathChain(std::nullopt, ColumnSpecial::NONE, std::nullopt, std::move(path)));
            }
            for (uint32_t i = 0; i < view_ncols; i++)
            {
                next.cols.insert("c" + std::to_string(i));
            }
            generateEngineDetails(rg, createViewRelation("", next), next, true, te);
            if ((next.isMergeTreeFamily() || rg.nextLargeNumber() < 8) && !next.isDeterministic() && rg.nextMediumNumber() < 26)
            {
                generateNextTTL(rg, std::nullopt, te, te->mutable_ttl_expr());
            }
            this->entries.clear();
        }
        else
        {
            CreateMatViewTo * cmvt = cv->mutable_to();
            SQLTable & t = rg.pickRandomly(filterCollection<SQLTable>(next.has_with_cols ? table_to_lambda : attached_tables));
            std::vector<String> nids;
            const bool allCols = rg.nextBool();
            const bool newdef = rg.nextSmallNumber() < 4;

            t.setName(cmvt->mutable_est(), false);
            next.target_table = t.getBaseName(false);
            for (const auto & [key, val] : t.cols)
            {
                if (allCols || val.canBeInserted())
                {
                    nids.push_back(key);
                }
            }
            if (nids.empty())
            {
                nids.push_back(rg.pickRandomly(t.cols));
            }
            else if (rg.nextBool())
            {
                std::shuffle(nids.begin(), nids.end(), rg.generator);
            }
            /// The view's columns have to exist in the target table, and the SELECT has to project
            /// exactly as many. Otherwise the view is created broken: too many columns and every read
            /// is NOT_FOUND_COLUMN_IN_BLOCK, too few and the alias list is rejected as BAD_ARGUMENTS.
            view_ncols = std::min(view_ncols, static_cast<uint32_t>(nids.size()));
            next.has_with_cols = true;

            chassert(view_ncols > 0);
            for (uint32_t i = 0; i < view_ncols; i++)
            {
                SQLColumn col = t.cols.at(nids[i]);

                if (newdef)
                {
                    addTableColumnInternal(rg, t, false, false, ColumnSpecial::NONE, col, cmvt->add_col_list());
                }
                next.cols.insert(col.getColumnName());
            }
        }
        /// An incremental view starts from a fresh cursor, so a replacement would replay the source
        /// into the target it shares with the view it replaces, and is refused outright.
        if (!next.isDeterministic())
        {
            next.is_refreshable = rg.nextBool();
        }
        if (next.is_refreshable)
        {
            generateNextRefreshableView(rg, cv->create_opt() == CreateReplaceOption::Create, cv->mutable_refresh());
            cv->set_empty(rg.nextBool());
        }
        else
        {
            cv->set_populate(!has_to && rg.nextSmallNumber() < 4);
        }
    }
    if (next.cols.empty())
    {
        for (uint32_t i = 0; i < view_ncols; i++)
        {
            next.cols.insert("c" + std::to_string(i));
        }
    }
    if (!next.isShared() && (!next.db || !next.db->isSharedDatabase()) && (next.db || !supports_cloud_features) && rg.nextSmallNumber() < 2)
    {
        cv->set_uuid(rg.nextUUID());
    }
    setClusterInfo(rg, next);
    setClusterClause(rg, next.cluster, cv->mutable_cluster());
    sparen->set_paren(rg.nextSmallNumber() < 9);
    /// ~30% chance to chain MV source from an existing view (MV-to-MV pattern)
    this->chain_views = next.is_materialized && rg.nextSmallNumber() < 4;
    this->levels[this->current_level] = QueryLevel(this->current_level);
    this->allow_in_expression_alias = rg.nextSmallNumber() < 3;
    generateSelect(
        rg,
        false,
        false,
        view_ncols,
        next.is_materialized && rg.nextBool() ? (~allow_prewhere) : std::numeric_limits<uint32_t>::max(),
        std::nullopt,
        sparen->mutable_select());
    this->levels.clear();
    this->chain_views = false; /// Safety clear: in case no view was available in FROM
    this->allow_in_expression_alias = true;
    this->enforce_final = prev_enforce_final;
    this->allow_not_deterministic = prev_allow_not_deterministic;
    matchQueryAliases(next, sparen->release_select(), sparen->mutable_select());
    if (!next.isDeterministic() && rg.nextMediumNumber() < 6)
    {
        addResultFilter(rg, createViewRelation("", next), sparen->mutable_select()->mutable_setting_values());
    }
    if (rg.nextSmallNumber() < 3)
    {
        setSQLSecurity(rg, !next.is_materialized, true, cv->mutable_sql_security());
    }
    if (rg.nextSmallNumber() < 3)
    {
        cv->set_comment(nextComment(rg));
    }
    const String vkey = next.name;
    this->staged_views[vkey] = std::move(next);
}

void StatementGenerator::setSQLSecurity(RandomGenerator & rg, const bool allow_invoker, const bool allow_none, SQLSecurityClause * ssc)
{
    /// The printer falls back to `DEFINER = CURRENT_USER` when neither is set
    if (rg.nextSmallNumber() < 5)
    {
        ssc->set_definer(rg.nextSmallNumber() < 8 ? "CURRENT_USER" : "default");
    }
    if (rg.nextSmallNumber() < 8)
    {
        const uint32_t noption = rg.nextSmallNumber();

        ssc->set_security(
            allow_invoker && noption < 4 ? SQLSecurityClause::INVOKER
                                         : (allow_none && noption > 7 ? SQLSecurityClause::NONE : SQLSecurityClause::DEFINER));
    }
}

/// `DROP HYPOTHETICAL INDEX|PROJECTION name ON table` and its `DROP ALL HYPOTHETICAL INDEXES|PROJECTIONS`
/// form. Both kinds are session scoped on the server, so the names tracked in the catalog are best
/// effort: the object may already be gone there, hence the `IF EXISTS` most of the time.
void StatementGenerator::dropHypotheticalObject(RandomGenerator & rg, const SQLObject sobject, Drop * dp)
{
    const bool is_projection = sobject == SQLObject::HYPOTHETICAL_PROJECTION;

    chassert(is_projection || sobject == SQLObject::HYPOTHETICAL_INDEX);
    const auto & drop_filter
        = is_projection ? attached_tables_for_drop_hypothetical_projection : attached_tables_for_drop_hypothetical_index;
    SQLObjectName * sot = dp->mutable_object();
    /// Picks which branch of the `SQLObjectName` oneof holds the name; every path below sets it
    SQLIdentifier * object_name = is_projection ? sot->mutable_projection() : sot->mutable_index();

    dp->set_sobject(sobject);
    if (!collectionHas<SQLTable>(drop_filter) || rg.nextMediumNumber() < 8)
    {
        /// The `object` field is required by the proto, but `DROP ALL` names none, so it is not rendered
        dp->set_all(true);
        object_name->set_value(is_projection ? "hp0" : "hi0");
    }
    else
    {
        const SQLTable & t = rg.pickRandomly(filterCollection<SQLTable>(drop_filter));

        dp->set_if_exists(rg.nextSmallNumber() < 7);
        object_name->set_value(rg.pickRandomly(is_projection ? t.hypothetical_projections : t.hypothetical_indexes));
        t.setName(dp->mutable_target(), false);
    }
}

/// The SQL object kind of a catalog type
template <typename T>
static constexpr SQLObject sqlObjectOf()
{
    if constexpr (std::is_same_v<T, SQLTable>)
    {
        return SQLObject::TABLE;
    }
    else if constexpr (std::is_same_v<T, SQLView>)
    {
        return SQLObject::VIEW;
    }
    else if constexpr (std::is_same_v<T, SQLDictionary>)
    {
        return SQLObject::DICTIONARY;
    }
    else
    {
        return SQLObject::DATABASE;
    }
}

template <typename T>
using ObjectFilter = std::function<bool(const T &)>;

/// Picks an object of type `T` accepted by `filter`, sets its kind on `stmt`, names it in `sot` and returns its cluster in `cluster`
template <typename T, typename S>
static const T & pickNamedObject(
    StatementGenerator & gen,
    RandomGenerator & rg,
    const ObjectFilter<T> & filter,
    S * stmt,
    SQLObjectName * sot,
    std::optional<String> & cluster,
    const bool setdbname = false)
{
    const T & obj = rg.pickRandomly(gen.filterCollection<T>(filter)).get();

    stmt->set_sobject(sqlObjectOf<T>());
    if constexpr (std::is_same_v<T, std::shared_ptr<SQLDatabase>>)
    {
        cluster = obj->getCluster();
        obj->setName(sot->mutable_database());
    }
    else
    {
        cluster = obj.getCluster();
        obj.setName(sot->mutable_est(), setdbname);
    }
    return obj;
}

/// Sometimes drops more objects of the same kind in the statement, `DROP TABLE t1, t2`. The server drops them in
/// order and stops at the first failure, so they share the first one's cluster and TEMPORARY flag to rarely fail
template <typename T>
static void addOtherDropObjects(StatementGenerator & gen, RandomGenerator & rg, const ObjectFilter<T> & filter, const T & first, Drop * dp)
{
    if (rg.nextSmallNumber() > 2)
    {
        return;
    }
    auto & others = gen.filterCollection<T>(
        [&](const T & obj) { return &obj != &first && filter(obj) && obj.is_temp == first.is_temp && obj.getCluster() == first.getCluster(); });
    const uint32_t nothers = std::min<uint32_t>(rg.randomInt<uint32_t>(1, 3), static_cast<uint32_t>(others.size()));

    std::shuffle(others.begin(), others.end(), rg.generator);
    for (uint32_t i = 0; i < nothers; i++)
    {
        others[i].get().setName(dp->add_other_objects()->mutable_est(), false);
    }
}

void StatementGenerator::generateNextDrop(RandomGenerator & rg, Drop * dp)
{
    SQLObjectName * sot = dp->mutable_object();
    const uint32_t drop_table = 10 * static_cast<uint32_t>(collectionCount<SQLTable>(attached_tables) > 3);
    const uint32_t drop_view = 10 * static_cast<uint32_t>(collectionCount<SQLView>(attached_views) > 3);
    const uint32_t drop_dictionary = 10 * static_cast<uint32_t>(collectionCount<SQLDictionary>(attached_dictionaries) > 3);
    const uint32_t drop_database = 2 * static_cast<uint32_t>(collectionCount<std::shared_ptr<SQLDatabase>>(attached_databases) > 3);
    const uint32_t drop_function = 1 * static_cast<uint32_t>(functions.size() > 3);
    const uint32_t drop_policy = 1 * static_cast<uint32_t>(policies.size() > 3);
    /// Need something to not abort
    const uint32_t drop_hypothetical_index = 2 * static_cast<uint32_t>(totalHypotheticalIndexes() > 0);
    const uint32_t drop_hypothetical_projection = 2 * static_cast<uint32_t>(totalHypotheticalProjections() > 0);
    std::optional<String> cluster;

    rg.pickWeighted(
        {{drop_table,
          [&]
          {
              const SQLTable & t = pickNamedObject<SQLTable>(*this, rg, attached_tables, dp, sot, cluster);

              dp->set_is_temp(t.is_temp);
              dp->set_if_empty(rg.nextSmallNumber() < 4);
              /// `IF EMPTY` fails at the first non-empty table, after dropping the ones before it
              if (!dp->if_empty())
              {
                  addOtherDropObjects<SQLTable>(*this, rg, attached_tables, t, dp);
              }
          }},
         {drop_view,
          [&]
          {
              const SQLView & v = pickNamedObject<SQLView>(*this, rg, attached_views, dp, sot, cluster);

              dp->set_is_temp(v.is_temp);
              addOtherDropObjects<SQLView>(*this, rg, attached_views, v, dp);
          }},
         {drop_dictionary,
          [&]
          {
              addOtherDropObjects<SQLDictionary>(
                  *this,
                  rg,
                  attached_dictionaries,
                  pickNamedObject<SQLDictionary>(*this, rg, attached_dictionaries, dp, sot, cluster),
                  dp);
          }},
         {drop_database, [&] { pickNamedObject<std::shared_ptr<SQLDatabase>>(*this, rg, attached_databases, dp, sot, cluster); }},
         {drop_function,
          [&]
          {
              const SQLFunction & f = rg.pickValueRandomlyFromMap(this->functions);

              cluster = f.getCluster();
              dp->set_sobject(SQLObject::FUNCTION);
              f.setName(sot->mutable_function());
          }},
         {drop_policy,
          [&]
          {
              const SQLPolicy & rp = rg.pickValueRandomlyFromMap(this->policies);

              cluster = rp.getCluster();
              dp->set_sobject(rp.is_row ? SQLObject::ROW_POLICY : SQLObject::MASKING_POLICY);
              rp.setName(sot->mutable_policy());
              /// Reconstruct the target table ExprSchemaTable from the stored table key
              if (this->tables.contains(rp.table_key))
              {
                  this->tables.at(rp.table_key).setName(dp->mutable_target(), true);
              }
              else
              {
                  dp->mutable_target()->mutable_table()->set_value(rp.table_key);
              }
          }},
         {drop_hypothetical_index, [&] { dropHypotheticalObject(rg, SQLObject::HYPOTHETICAL_INDEX, dp); }},
         {drop_hypothetical_projection, [&] { dropHypotheticalObject(rg, SQLObject::HYPOTHETICAL_PROJECTION, dp); }}});
    const bool is_hypothetical
        = dp->sobject() == SQLObject::HYPOTHETICAL_INDEX || dp->sobject() == SQLObject::HYPOTHETICAL_PROJECTION;
    if (!is_hypothetical)
    {
        setClusterClause(rg, cluster, dp->mutable_cluster());
    }
    if (dp->sobject() != SQLObject::FUNCTION && dp->sobject() != SQLObject::ROW_POLICY && dp->sobject() != SQLObject::MASKING_POLICY
        && !is_hypothetical)
    {
        dp->set_sync(rg.nextSmallNumber() < 3);
        if (rg.nextSmallNumber() < 3)
        {
            generateSettingValues(rg, formatSettings, dp->mutable_setting_values());
        }
    }
}

void StatementGenerator::generateNextTablePartition(
    RandomGenerator & rg,
    const uint32_t allow_parts,
    const bool detached,
    const bool supports_all,
    const SQLTable & t,
    PartitionExpr * pexpr)
{
    /// allow_parts = 0 no parts, = 1 allows parts, = 2 only parts allowed
    bool table_has_partitions = false;

    if (t.isMergeTreeFamily(true))
    {
        if (rg.nextMediumNumber() < 4)
        {
            if (allow_parts == 2 || (allow_parts == 1 && rg.nextBool()))
            {
                pexpr->set_part(FuzzConfig::getRandomFuzzedPartName(rg.nextInFullRange()));
            }
            else if (rg.nextBool())
            {
                pexpr->set_partition(FuzzConfig::getRandomFuzzedPartitionValue(rg.nextInFullRange()));
            }
            else
            {
                pexpr->set_partition_id(FuzzConfig::getRandomFuzzedPartitionId(rg.nextInFullRange()));
            }
            return;
        }

        const String dname = t.getDatabaseName();
        const String tname = t.getBaseName();

        table_has_partitions = (allow_parts == 2 || rg.nextMediumNumber() < 76) && fc.tableHasPartitions(detached, dname, tname);
        if (table_has_partitions)
        {
            String pval;

            if (allow_parts == 2 || (allow_parts == 1 && rg.nextBool()))
            {
                pexpr->set_part(fc.tableGetRandomPartitionOrPart(rg.nextInFullRange(), detached, false, dname, tname));
            }
            else
            {
                if (!detached && rg.nextBool())
                {
                    pval = fc.tableGetRandomPartitionValue(rg.nextInFullRange(), dname, tname);
                }
                if (!pval.empty())
                {
                    /// Partition key value form, e.g. `DROP PARTITION 202101` / `DROP PARTITION (202101, 'x')`
                    pexpr->set_partition(pval);
                }
                else
                {
                    pexpr->set_partition_id(fc.tableGetRandomPartitionOrPart(rg.nextInFullRange(), detached, true, dname, tname));
                }
            }
        }
    }
    else if (t.isAnyIcebergEngine() && t.iceberg_partition_key.has_value() && !detached && rg.nextMediumNumber() < 81)
    {
        /// An existing partition of an Iceberg table, or a made-up one, which DROP PARTITION skips
        const String pval = rg.nextMediumNumber() < 86
            ? fc.tableGetRandomKeyValue(t.getDatabaseName(), t.getBaseName(), t.iceberg_partition_key.value())
            : FuzzConfig::getRandomFuzzedPartitionValue(rg.nextInFullRange());

        if ((table_has_partitions = !pval.empty()))
        {
            pexpr->set_partition(pval);
        }
    }
    if (!table_has_partitions && supports_all && rg.nextBool())
    {
        pexpr->set_all(true);
    }
    else if (!table_has_partitions)
    {
        pexpr->set_tuple(true);
    }
}

/// Sometimes a FORMAT for the output, always `Null` with `truncate_output`
template <typename T>
static void setOutputFormat(RandomGenerator & rg, const FuzzConfig & fc, T * stmt)
{
    if (fc.truncate_output || rg.nextSmallNumber() < 3)
    {
        stmt->set_format(fc.truncate_output ? "Null" : rg.pickRandomly(fc.out_formats));
    }
}

/// Sometimes adds a boolean `property` setting to `vals`
static void maybeAddBoolSetting(RandomGenerator & rg, const String & property, SettingValues * vals)
{
    if (rg.nextSmallNumber() < 3)
    {
        SetValue * sv = vals->add_other_values();

        sv->set_property(property);
        sv->set_value(rg.nextBool() ? "1" : "0");
    }
}

void StatementGenerator::generateNextOptimizeTableInternal(RandomGenerator & rg, const SQLTable & t, bool strict, OptimizeTable * ot)
{
    /// MANIFEST is manifest-only compaction for Iceberg tables. It is incompatible with
    /// FINAL/PARTITION/DEDUPLICATE/CLEANUP/DRY RUN, so when chosen it is emitted on its own.
    const bool manifest = rg.nextMediumNumber() < (t.isAnyLakeEngine() ? 31 : 6);
    const bool has_final = !manifest && t.can_run_merges
        && (t.supportsFinal(true) || t.isMergeTreeFamily(true) || rg.nextMediumNumber() < 21) && (strict || rg.nextSmallNumber() < 4);
    const bool has_partition = !manifest && rg.nextBool();

    t.setName(ot->mutable_est(), false);
    if (has_partition)
    {
        generateNextTablePartition(rg, 0, rg.nextSmallNumber() < 3, false, t, ot->mutable_single_partition()->mutable_partition());
    }
    if (manifest)
    {
        ot->set_manifest(true);
    }
    else
        ot->set_cleanup(rg.nextSmallNumber() < 3);
    if (!manifest && !strict && rg.nextSmallNumber() < 4)
    {
        const uint32_t noption = rg.nextMediumNumber();
        DeduplicateExpr * dde = ot->mutable_dedup();

        if (noption < 51)
        {
            ColumnPathList * clist = noption < 26 ? dde->mutable_col_list() : dde->mutable_ded_star_except();
            flatTableColumnPath(flat_tuple | flat_nested | skip_nested_node, t.cols, [](const SQLColumn &) { return true; });
            const uint32_t ocols
                = (rg.nextLargeNumber() % std::min<uint32_t>(static_cast<uint32_t>(this->entries.size()), UINT32_C(4))) + 1;
            std::shuffle(entries.begin(), entries.end(), rg.generator);
            for (uint32_t i = 0; i < ocols; i++)
            {
                columnPathRef(entries[i], i == 0 ? clist->mutable_col() : clist->add_other_cols());
            }
            entries.clear();
        }
        else if (noption < 76)
        {
            dde->set_ded_star(true);
        }
    }
    if (!manifest && !strict && ((!has_final && !has_partition) || rg.nextLargeNumber() < 6) && rg.nextSmallNumber() < 4)
    {
        const bool detached = rg.nextSmallNumber() < 3;
        const String dname = t.getDatabaseName();
        const String tname = t.getBaseName();

        if (fc.tableHasPartitions(detached, dname, tname))
        {
            generateNextTablePartition(rg, 2, detached, false, t, ot->add_dry_run_parts());
        }
    }
    setClusterClause(rg, t.getCluster(), ot->mutable_cluster());
    ot->set_final(has_final);
    ot->set_use_force(rg.nextBool());
    setOutputFormat(rg, fc, ot);
}

void StatementGenerator::generateNextOptimizeTable(RandomGenerator & rg, OptimizeTable * ot)
{
    if (systemTables.empty() || rg.nextMediumNumber() < 91)
    {
        generateNextOptimizeTableInternal(rg, rg.pickRandomly(filterCollection<SQLTable>(attached_tables)), false, ot);
    }
    else
    {
        /// Optimize system table
        rg.pickRandomly(systemTables).setName(ot->mutable_est());
        ot->set_final(rg.nextBool());
        ot->set_use_force(rg.nextBool());
        if (rg.nextBool())
        {
            DeduplicateExpr * dde = ot->mutable_dedup();

            if (rg.nextBool())
            {
                dde->set_ded_star(true);
            }
        }
        if (rg.nextSmallNumber() < 3)
        {
            generateSettingValues(rg, formatSettings, ot->mutable_setting_values());
        }
    }
}

void StatementGenerator::generateNextCheckTable(RandomGenerator & rg, CheckTable * ct)
{
    SQLObjectName * cot = ct->mutable_object();
    const uint32_t check_table = 10 * static_cast<uint32_t>(collectionHas<SQLTable>(attached_tables));
    const uint32_t check_system_table = 1 * static_cast<uint32_t>(!systemTables.empty());
    const uint32_t check_database = 2 * static_cast<uint32_t>(collectionHas<std::shared_ptr<SQLDatabase>>(attached_databases));

    rg.pickWeighted(
        {{check_table,
          [&]
          {
              const SQLTable & t = rg.pickRandomly(filterCollection<SQLTable>(attached_tables));

              ct->set_sobject(SQLObject::TABLE);
              t.setName(cot->mutable_est(), false);
              if (rg.nextBool())
              {
                  generateNextTablePartition(
                      rg, 1, rg.nextSmallNumber() < 3, false, t, ct->mutable_single_partition()->mutable_partition());
              }
          }},
         {check_system_table,
          [&]
          {
              /// Check system table
              ct->set_sobject(SQLObject::TABLE);
              rg.pickRandomly(systemTables).setName(cot->mutable_est());
          }},
         {check_database,
          [&]
          {
              const std::shared_ptr<SQLDatabase> & d = rg.pickRandomly(filterCollection<std::shared_ptr<SQLDatabase>>(attached_databases));

              ct->set_sobject(SQLObject::DATABASE);
              d->setName(cot->mutable_database());
          }}});
    if (rg.nextSmallNumber() < 3)
    {
        SettingValues * vals = ct->mutable_setting_values();

        generateSettingValues(rg, formatSettings, vals);
        maybeAddBoolSetting(rg, "check_query_single_value_result", vals);
    }
    setOutputFormat(rg, fc, ct);
}

/// Returns true if URL table function is used
/// Sets entries list without clearing
bool StatementGenerator::tableOrFunctionRef(
    RandomGenerator & rg, const SQLTable & t, const bool allow_remote_cluster, TableOrFunction * tof)
{
    bool is_url = false;
    bool cluster_or_remote = false;
    const std::optional<String> & cluster = t.getCluster();
    const uint32_t cluster_func = 5 * static_cast<uint32_t>(allow_remote_cluster && (cluster.has_value() || !fc.clusters.empty()));
    const uint32_t remote_func = 5 * static_cast<uint32_t>(allow_remote_cluster);
    const uint32_t no_remote_or_cluster = 90;
    const bool allCols = rg.nextMediumNumber() < 4;

    flatTableColumnPath(skip_nested_node | flat_nested, t.cols, [&](const SQLColumn & c) { return allCols || c.canBeInserted(); });
    if (this->entries.empty())
    {
        /// The model may have no insertable columns, e.g. a lake table whose only column kept a default
        /// modifier the external catalog can't express, so the server-side column is plain. An empty
        /// column list generates degenerate inserts like `SELECT  FROM numbers(8)`, so use all columns
        flatTableColumnPath(skip_nested_node | flat_nested, t.cols, [](const SQLColumn &) { return true; });
    }
    std::shuffle(this->entries.begin(), this->entries.end(), rg.generator);
    rg.pickWeighted(
        {{cluster_func,
          [&]
          {
              setTableFunction(rg, TableFunctionUsage::ClusterCall, t, tof->mutable_tfunc());
              tof = tof->mutable_tfunc()->mutable_cluster()->mutable_tof();
              cluster_or_remote = true;
          }},
         {remote_func,
          [&]
          {
              setTableFunction(rg, TableFunctionUsage::RemoteCall, t, tof->mutable_tfunc());
              tof = tof->mutable_tfunc()->mutable_remote()->mutable_tof();
              cluster_or_remote = true;
          }},
         {no_remote_or_cluster, [&] {}}});

    /// Only schema, table declarations are allowed inside cluster and remote functions
    const uint32_t engine_func
        = (10 + (170 * static_cast<uint32_t>(t.isAnyQueueEngine()))) * static_cast<uint32_t>(t.isEngineReplaceable() && !cluster_or_remote);
    const uint32_t url_func = 5 * static_cast<uint32_t>(!cluster_or_remote);
    const uint32_t simple_est = 85;

    rg.pickWeighted(
        {{engine_func,
          [&]
          {
              /// Use engine-replace table function
              setTableFunction(rg, TableFunctionUsage::EngineReplace, t, tof->mutable_tfunc());
          }},
         {url_func,
          [&]
          {
              /// Use URL table function
              is_url = true;
              String url;
              String buf;

              TableFunction * tf = tof->mutable_tfunc();
              URLFunc * ufunc = tf->mutable_url();
              const String outf = fc.pickFormat(rg, (!this->allow_not_deterministic || rg.nextBool()) ? fc.in_out_formats : fc.out_formats);
              const std::optional<String> read_back = fc.formatToRead(outf);
              const String iinf = (read_back.has_value() && (!this->allow_not_deterministic || rg.nextBool()))
                  ? read_back.value()
                  : rg.pickRandomly(fc.in_formats);

              setClusterOrPlainFunc(rg, cluster, URLFunc_FName::URLFunc_FName_urlCluster, URLFunc_FName::URLFunc_FName_url, ufunc);
              String sql = "INSERT INTO `" + escapeSQLString(t.getDatabaseName(), '`') + "`.`" + escapeSQLString(t.name, '`') + "`";
              if (!this->entries.empty())
              {
                  bool first = true;

                  sql += " (";
                  for (const auto & entry : this->entries)
                  {
                      sql += fmt::format("{}{}", first ? "" : ",", entry.columnPathRef());
                      /// The type of a nested column is wrapped in an array
                      const bool nested = entry.path.size() > 1;
                      const String bottom_name = entry.getBottomType()->typeName(false, false);
                      const String type_name = nested ? ("Array(" + bottom_name + ")") : bottom_name;

                      buf += fmt::format(
                          "{}{} {}",
                          first ? "" : ", ",
                          entry.getBottomNameSQL(),
                          nextStructureColumnType(rg, entry.getBottomType(), type_name, &t, nested, false));
                      first = false;
                  }
                  sql += ")";
              }
              if (rg.nextMediumNumber() < 91)
              {
                  sql += " FORMAT " + iinf;
              }
              url += getNextHTTPURL(rg, rg.nextSmallNumber() < 4) + "query=" + urlEncodeQueryParam(sql);
              ufunc->set_uurl(std::move(url));
              if (rg.nextMediumNumber() < 91)
              {
                  ufunc->set_format(outf);
              }
              ufunc->mutable_structure()->mutable_lit_val()->set_string_lit(std::move(buf));
              addRandomHTTPHeaders(rg, true, tf);
          }},
         {simple_est,
          [&]
          {
              /// Use simple schema.table call
              t.setName(tof->mutable_est(), false);
          }}});
    return is_url;
}

void StatementGenerator::generateNextDescTable(RandomGenerator & rg, DescribeStatement * dt)
{
    const uint32_t desc_table = 10 * static_cast<uint32_t>(collectionHas<SQLTable>(attached_tables));
    const uint32_t desc_view = 10 * static_cast<uint32_t>(collectionHas<SQLView>(attached_views));
    const uint32_t desc_dict = 10 * static_cast<uint32_t>(collectionHas<SQLDictionary>(attached_dictionaries));
    const uint32_t desc_query = 5;
    const uint32_t desc_function = 5;
    const uint32_t desc_system_table = 3 * static_cast<uint32_t>(!systemTables.empty());

    dt->set_paren(rg.nextBool());
    rg.pickWeighted(
        {{desc_table,
          [&]
          {
              const auto & t = rg.pickRandomly(filterCollection<SQLTable>(attached_tables));
              const auto is_url = tableOrFunctionRef(rg, t, true, dt->mutable_tof());
              UNUSED(is_url);
              this->entries.clear();
              /// TEMPORARY is only valid for plain table names, not table functions
              dt->set_temporary(dt->tof().has_est() && t.get().is_temp && rg.nextBool());
          }},
         {desc_view,
          [&]
          {
              const SQLView & v = rg.pickRandomly(filterCollection<SQLView>(attached_views));

              v.setName(dt->mutable_tof()->mutable_est(), false);
          }},
         {desc_dict,
          [&]
          {
              const SQLDictionary & d = rg.pickRandomly(filterCollection<SQLDictionary>(attached_dictionaries));

              d.setName(dt->mutable_tof()->mutable_est(), false);
          }},
         {desc_query,
          [&]
          {
              ExplainQuery * eq = dt->mutable_sel();

              if (rg.nextMediumNumber() < 6)
              {
                  prepareNextExplain(rg, eq);
              }
              else
              {
                  this->levels[this->current_level] = QueryLevel(this->current_level);
                  generateSelect(
                      rg,
                      rg.nextBool(),
                      false,
                      rg.randomInt<uint32_t>(1, 5),
                      std::numeric_limits<uint32_t>::max(),
                      std::nullopt,
                      eq->mutable_inner_query()->mutable_select()->mutable_sel());
              }
              this->levels.clear();
          }},
         {desc_function,
          [&]
          {
              generateTableFuncCall(rg, dt->mutable_stf());
              this->levels.clear();
          }},
         {desc_system_table, [&] { rg.pickRandomly(systemTables).setName(dt->mutable_tof()->mutable_est()); }}});
    if (rg.nextSmallNumber() < 3)
    {
        SettingValues * vals = dt->mutable_setting_values();

        generateSettingValues(rg, formatSettings, vals);
        maybeAddBoolSetting(rg, "describe_include_subcolumns", vals);
    }
    setOutputFormat(rg, fc, dt);
}

void StatementGenerator::generateInsertToTable(
    RandomGenerator & rg, const SQLTable & t, const bool in_parallel, std::optional<uint64_t> rows, Insert * ins)
{
    String buf;
    const uint32_t hardcoded_insert = 70 * static_cast<uint32_t>(fc.allow_hardcoded_inserts && !in_parallel);
    const uint32_t random_values = 5 * static_cast<uint32_t>(!rows.has_value() && !in_parallel);
    const uint32_t generate_random = 30;
    const uint32_t number_func = 30;
    const uint32_t insert_select = 10 * static_cast<uint32_t>(!rows.has_value());
    std::uniform_int_distribution<uint64_t> rows_dist(fc.min_insert_rows, fc.max_insert_rows);
    std::uniform_int_distribution<uint64_t> string_length_dist(fc.min_string_length, fc.max_string_length);
    std::uniform_int_distribution<uint64_t> nested_rows_dist(fc.min_nested_rows, fc.max_nested_rows);
    const bool is_url = tableOrFunctionRef(rg, t, !rows.has_value(), ins->mutable_tof());
    const uint64_t nrows = rows.has_value() ? rows.value() : rows_dist(rg.generator);

    if (!is_url)
    {
        for (const auto & entry : this->entries)
        {
            columnPathRef(entry, ins->add_cols());
        }
    }
    rg.pickWeighted(
        {{hardcoded_insert,
          [&]
          {
              /// Use hardcoded VALUES
              ValuesStatement * vs = ins->mutable_values();
              const bool allow_cast = rg.nextSmallNumber() < 3;

              if (!this->entries.empty() && rg.nextLargeNumber() < 6)
              {
                  /// Shuffle again for chaos
                  std::shuffle(this->entries.begin(), this->entries.end(), rg.generator);
              }
              for (uint64_t i = 0; i < nrows; i++)
              {
                  ExprList * elist = i == 0 ? vs->mutable_expr_list() : vs->add_extra_expr_lists();
                  bool first = true;

                  for (const auto & entry : this->entries)
                  {
                      String val;

                      if (entry.special == ColumnSpecial::SIGN || entry.special == ColumnSpecial::IS_DELETED)
                      {
                          const String second = entry.special == ColumnSpecial::SIGN ? "-1" : "0";

                          val = rg.nextBool() ? "1" : second;
                      }
                      else
                      {
                          val = strAppendAnyValue(rg, allow_cast, entry.getBottomType());
                      }
                      (first ? elist->mutable_expr() : elist->add_extra_exprs())->mutable_lit_val()->set_no_quote_str(std::move(val));
                      first = false;
                  }
              }
          }},
         {random_values,
          [&]
          {
              /// Use random value expressions
              ValuesStatement * vs = ins->mutable_values();

              this->levels[this->current_level] = QueryLevel(this->current_level);
              this->levels[this->current_level].allow_aggregates = false;
              this->levels[this->current_level].allow_window_funcs = false;
              addTableRelation(rg, true, "", t);
              for (uint64_t i = 0; i < nrows; i++)
              {
                  ExprList * elist = i == 0 ? vs->mutable_expr_list() : vs->add_extra_expr_lists();
                  bool first = true;

                  for (size_t j = 0; j < this->entries.size(); j++)
                  {
                      UNUSED(j);
                      generateExpression(rg, first ? elist->mutable_expr() : elist->add_extra_exprs());
                      first = false;
                  }
              }
              this->levels.clear();
          }},
         {generate_random,
          [&]
          {
              /// Use generateRandom
              bool first = true;
              SelectParen * sparen = ins->mutable_select();
              Select * sel = sparen->mutable_select();
              SelectStatementCore * ssc = sel->mutable_select_core();
              GenerateRandomFunc * grf = ssc->mutable_from()
                                             ->mutable_tos()
                                             ->mutable_join_clause()
                                             ->mutable_tos()
                                             ->mutable_joined_table()
                                             ->mutable_tof()
                                             ->mutable_tfunc()
                                             ->mutable_grandom();

              for (const auto & entry : this->entries)
              {
                  buf += fmt::format(
                      "{}{} {}{}{}",
                      first ? "" : ", ",
                      entry.getBottomNameSQL(),
                      entry.path.size() > 1 ? "Array(" : "",
                      entry.getBottomType()->typeName(false, false),
                      entry.path.size() > 1 ? ")" : "");
                  if (entry.special == ColumnSpecial::SIGN || entry.special == ColumnSpecial::IS_DELETED)
                  {
                      const int32_t second = entry.special == ColumnSpecial::SIGN ? -1 : 0;

                      ssc->add_result_columns()->mutable_eca()->mutable_expr()->mutable_lit_val()->set_no_quote_str(
                          fmt::format("if({} % 2 = 0, {}, 1)", entry.getBottomNameSQL(), second));
                  }
                  else
                  {
                      ssc->add_result_columns()->mutable_etc()->mutable_col()->mutable_path()->mutable_col()->set_column(
                          entry.getBottomName());
                  }
                  first = false;
              }
              grf->mutable_structure()->mutable_lit_val()->set_string_lit(std::move(buf));
              grf->set_random_seed(rg.nextInFullRange());
              grf->set_max_string_length(static_cast<uint32_t>(string_length_dist(rg.generator)));
              grf->set_max_array_length(nested_rows_dist(rg.generator));
              ssc->mutable_limit()->mutable_limit()->mutable_lit_val()->mutable_int_lit()->set_uint_lit(nrows);
          }},
         {number_func,
          [&]
          {
              /// Use numbers function
              bool first = true;
              bool has_aggr = false;
              SelectParen * sparen = ins->mutable_select();
              Select * sel = sparen->mutable_select();
              SelectStatementCore * ssc = sel->mutable_select_core();
              NumbersFunc * gsf = ssc->mutable_from()
                                      ->mutable_tos()
                                      ->mutable_join_clause()
                                      ->mutable_tos()
                                      ->mutable_joined_table()
                                      ->mutable_tof()
                                      ->mutable_tfunc()
                                      ->mutable_numbers();
              const uint32_t nested_nrows = static_cast<uint32_t>(nested_rows_dist(rg.generator));

              for (const auto & entry : this->entries)
              {
                  String nval;

                  if (entry.special == ColumnSpecial::SIGN || entry.special == ColumnSpecial::IS_DELETED)
                  {
                      const uint32_t modulo = rg.randomInt<uint32_t>(2, 31);
                      const bool swap = rg.nextBool();
                      const int32_t second = entry.special == ColumnSpecial::SIGN ? -1 : 0;

                      nval = rg.nextBool() ? fmt::format("if(number % {} = 0, {}, {})", modulo, swap ? second : 1, swap ? 1 : second)
                                           : (rg.nextBool() ? "1" : std::to_string(second));
                  }
                  else
                  {
                      nval = entry.getBottomType()->insertNumberEntry(
                          rg, *this, static_cast<uint32_t>(string_length_dist(rg.generator)), static_cast<uint32_t>(nested_nrows));
                  }
                  buf += fmt::format(
                      "{}{}{}{}",
                      first ? "" : ", ",
                      entry.path.size() > 1 ? "arrayResize([" : "",
                      nval,
                      entry.path.size() > 1 ? ("], " + std::to_string(nested_nrows) + ", " + nval + ")") : "");
                  first = false;
                  has_aggr |= entry.getBottomType()->getTypeClass() == SQLTypeClass::AGGREGATEFUNCTION;
              }
              ssc->add_result_columns()->mutable_eca()->mutable_expr()->mutable_lit_val()->set_no_quote_str(std::move(buf));
              gsf->set_fname(NumbersFunc_NumbersName::NumbersFunc_NumbersName_numbers);
              gsf->mutable_expr1()->mutable_lit_val()->mutable_int_lit()->set_uint_lit(nrows);
              if (has_aggr || rg.nextMediumNumber() < 21)
              {
                  /// Add GROUP BY for AggregateFunction type
                  ssc->mutable_groupby()
                      ->mutable_glist()
                      ->mutable_exprs()
                      ->mutable_expr()
                      ->mutable_comp_expr()
                      ->mutable_expr_stc()
                      ->mutable_col()
                      ->mutable_path()
                      ->mutable_col()
                      ->set_column("number");
              }
          }},
         {insert_select,
          [&]
          {
              /// Use insert select combination
              SelectParen * sparen = ins->mutable_select();
              Select * sel = sparen->mutable_select();

              sparen->set_paren(rg.nextSmallNumber() < 4);
              this->levels[this->current_level] = QueryLevel(this->current_level);
              if (rg.nextMediumNumber() < 13)
              {
                  this->addCTEs(rg, std::numeric_limits<uint32_t>::max(), ins->mutable_ctes());
              }
              generateSelect(
                  rg,
                  true,
                  false,
                  std::max<uint32_t>(1, static_cast<uint32_t>(this->entries.size())),
                  std::numeric_limits<uint32_t>::max(),
                  std::nullopt,
                  sel);
              this->levels.clear();
          }}});
    this->entries.clear();
    if (rg.nextSmallNumber() < 3)
    {
        generateSettingValues(rg, formatSettings, ins->mutable_setting_values());
    }
}

void StatementGenerator::generateNextInsert(RandomGenerator & rg, const bool in_parallel, Insert * ins)
{
    /// A few times pick any table, to keep the failing paths covered
    const bool insertable = rg.nextMediumNumber() > 5 && collectionHas<SQLTable>(insertable_tables);
    const SQLTable & t = rg.pickRandomly(filterCollection<SQLTable>(insertable ? insertable_tables : attached_tables));

    generateInsertToTable(rg, t, in_parallel, std::nullopt, ins);
    if (ins->tof().has_tfunc() && rg.nextSmallNumber() < 4)
    {
        TableFunction & tf = *ins->mutable_tof()->mutable_tfunc();
        /// Object storage tables with `PARTITION BY` already have the wildcard or the hive strategy in their parameters
        const bool object_storage = tf.has_object_func() && t.has_partition_by && (t.isS3Engine() || t.isAzureEngine());

        /// Other table functions reject the clause
        if (tf.has_file() || tf.has_url() || object_storage || rg.nextLargeNumber() < 3)
        {
            /// Without the wildcard `file` and `url` ignore the clause. Skip globs and `url` calls with a query
            String * path = tf.has_file() ? tf.mutable_file()->mutable_path() : (tf.has_url() ? tf.mutable_url()->mutable_uurl() : nullptr);

            if (path && !path->contains(PARTITION_STR) && path->find_first_of("*?{") == String::npos && rg.nextSmallNumber() < 8)
            {
                const size_t slash = path->rfind('/');
                const size_t dot = path->rfind('.');

                path->insert((dot != String::npos && (slash == String::npos || dot > slash)) ? dot : path->size(), "_" + PARTITION_STR);
            }
            /// Same key generator as the table `PARTITION BY`
            flatTableColumnPath(flat_tuple | flat_nested | flat_json | skip_nested_node, t.cols, [](const SQLColumn &) { return true; });
            generateTableKey(rg, createTableRelation(rg, false, "", t), t, false, ins->mutable_partition_by());
            this->entries.clear();
        }
    }
    if (rg.nextSmallNumber() < 3)
    {
        /// `RETURNING (SELECT ...)` runs a query on top of the inserted blocks, read through the table name in FROM.
        /// Without FROM it reads them implicitly, the only way for a table function target
        const bool implicit = !ins->tof().has_est() || rg.nextBool();

        this->levels[this->current_level] = QueryLevel(this->current_level);
        if (implicit)
        {
            addTableRelation(rg, false, "", t);
        }
        generateSelect(
            rg,
            true,
            false,
            rg.randomInt<uint32_t>(1, 5),
            implicit ? (std::numeric_limits<uint32_t>::max() & ~allow_from) : std::numeric_limits<uint32_t>::max(),
            std::nullopt,
            ins->mutable_returning());
        this->levels.clear();
    }
}

void StatementGenerator::generateUptDelWhere(RandomGenerator & rg, const SQLTable & t, Expr * expr)
{
    if (rg.nextSmallNumber() < 10)
    {
        addTableRelation(rg, true, "", t);
        this->levels[this->current_level].allow_aggregates = rg.nextMediumNumber() < 11;
        this->levels[this->current_level].allow_window_funcs = rg.nextMediumNumber() < 11;
        generateWherePredicate(rg, expr);
        this->levels.clear();
    }
    else
    {
        expr->mutable_lit_val()->mutable_special_val()->set_val(SpecialVal_SpecialValEnum::SpecialVal_SpecialValEnum_VAL_TRUE);
    }
}

void StatementGenerator::generateUpdateSets(
    RandomGenerator & rg, const SQLTable & t, UpdateSet * first, std::function<UpdateSet *()> add_next, const bool keep_count)
{
    flatTableColumnPath(
        flat_tuple | flat_nested, t.cols, [&](const SQLColumn & c) { return !keep_count || c.special == ColumnSpecial::NONE; });
    if (this->entries.empty())
    {
        first->mutable_col()->mutable_col()->set_column("c0");
        first->mutable_expr()->mutable_lit_val()->mutable_int_lit()->set_int_lit(0);
    }
    else
    {
        const uint32_t nupdates = (rg.nextLargeNumber() % std::min<uint32_t>(static_cast<uint32_t>(this->entries.size()), UINT32_C(4))) + 1;
        const bool allow_cast = rg.nextSmallNumber() < 3;

        std::shuffle(this->entries.begin(), this->entries.end(), rg.generator);
        for (uint32_t j = 0; j < nupdates; j++)
        {
            const ColumnPathChain & entry = this->entries[j];
            UpdateSet * uset = j == 0 ? first : add_next();

            columnPathRef(entry, uset->mutable_col());
            Expr * expr = uset->mutable_expr();
            const bool is_special = entry.special == ColumnSpecial::SIGN || entry.special == ColumnSpecial::IS_DELETED;

            if (is_special || rg.nextBool())
            {
                /// Set constant value
                String buf;
                LiteralValue * lv = expr->mutable_lit_val();

                if (is_special)
                {
                    const String second = entry.special == ColumnSpecial::SIGN ? "-1" : "0";

                    buf += rg.nextBool() ? "1" : second;
                }
                else if (
                    (entry.dmod.has_value() && entry.dmod.value() == DModifier::DEF_DEFAULT && rg.nextMediumNumber() < 6)
                    || (entry.path.size() == 1 && rg.nextLargeNumber() < 2))
                {
                    buf = "DEFAULT";
                }
                else
                {
                    buf = strAppendAnyValue(rg, allow_cast, entry.getBottomType());
                }
                lv->set_no_quote_str(buf);
            }
            else
            {
                addTableRelation(rg, true, "", t);
                this->levels[this->current_level].allow_aggregates = rg.nextMediumNumber() < 11;
                this->levels[this->current_level].allow_window_funcs = rg.nextMediumNumber() < 11;
                generateExpression(rg, expr);
                this->levels.clear();
            }
        }
        this->entries.clear();
    }
}

template <typename T>
void StatementGenerator::maybeSinglePartition(RandomGenerator & rg, const SQLTable & t, T * stmt)
{
    if (rg.nextBool())
    {
        generateNextTablePartition(rg, 0, rg.nextSmallNumber() < 3, false, t, stmt->mutable_single_partition()->mutable_partition());
        /// `IN PARTITION p1, p2, ...`
        if constexpr (requires { stmt->add_other_partitions(); })
        {
            if (rg.nextSmallNumber() < 3)
            {
                const uint32_t nparts = rg.randomInt<uint32_t>(1, 3);

                for (uint32_t i = 0; i < nparts; i++)
                    generateNextTablePartition(rg, 0, rg.nextSmallNumber() < 3, false, t, stmt->add_other_partitions());
            }
        }
    }
}

void StatementGenerator::generateNextUpdate(RandomGenerator & rg, const SQLTable & t, Update * upt, const bool keep_count)
{
    maybeSinglePartition(rg, t, upt);
    generateUpdateSets(rg, t, upt->mutable_update(), [&]() { return upt->add_other_updates(); }, keep_count);
    generateUptDelWhere(rg, t, upt->mutable_where()->mutable_expr()->mutable_expr());
}

void StatementGenerator::generateNextDelete(RandomGenerator & rg, const SQLTable & t, Delete * del)
{
    maybeSinglePartition(rg, t, del);
    generateUptDelWhere(rg, t, del->mutable_where()->mutable_expr()->mutable_expr());
}

template <typename T>
void StatementGenerator::generateNextUpdateOrDeleteOnTable(RandomGenerator & rg, const SQLTable & t, T * st, const bool keep_count)
{
    t.setName(st->mutable_est(), false);
    setClusterClause(rg, t.getCluster(), st->mutable_cluster());
    if constexpr (std::is_same_v<T, LightDelete>)
    {
        generateNextDelete(rg, t, st->mutable_del());
    }
    else
    {
        generateNextUpdate(rg, t, st->mutable_upt(), keep_count);
    }
    if (rg.nextSmallNumber() < 3)
    {
        generateSettingValues(rg, formatSettings, st->mutable_setting_values());
    }
}

template <typename T>
void StatementGenerator::generateNextUpdateOrDelete(RandomGenerator & rg, T * st)
{
    generateNextUpdateOrDeleteOnTable<T>(rg, rg.pickRandomly(filterCollection<SQLTable>(has_mergeable_tables)), st);
}

void StatementGenerator::generateNextTruncate(RandomGenerator & rg, Truncate * trunc)
{
    const bool trunc_database = collectionHas<std::shared_ptr<SQLDatabase>>(attached_databases);
    const uint32_t trunc_table = 950 * static_cast<uint32_t>(collectionHas<SQLTable>(attached_tables));
    const uint32_t trunc_db_tables = 15 * static_cast<uint32_t>(trunc_database);
    const uint32_t trunc_db = 5 * static_cast<uint32_t>(trunc_database);
    const uint32_t trunc_system_table = 30 * static_cast<uint32_t>(!systemTables.empty());
    std::optional<String> cluster;

    rg.pickWeighted(
        {{trunc_table,
          [&]
          {
              const SQLTable & t = rg.pickRandomly(filterCollection<SQLTable>(attached_tables));

              cluster = t.getCluster();
              t.setName(trunc->mutable_est(), false);
          }},
         {trunc_db_tables,
          [&]
          {
              const std::shared_ptr<SQLDatabase> & d = rg.pickRandomly(filterCollection<std::shared_ptr<SQLDatabase>>(attached_databases));

              cluster = d->getCluster();
              d->setName(trunc->mutable_all_tables());
          }},
         {trunc_db,
          [&]
          {
              const std::shared_ptr<SQLDatabase> & d = rg.pickRandomly(filterCollection<std::shared_ptr<SQLDatabase>>(attached_databases));

              cluster = d->getCluster();
              d->setName(trunc->mutable_database());
          }},
         {trunc_system_table, [&] { rg.pickRandomly(systemTables).setName(trunc->mutable_est()); }}});
    setClusterClause(rg, cluster, trunc->mutable_cluster());
    trunc->set_sync(rg.nextSmallNumber() < 4);
    if (rg.nextSmallNumber() < 3)
    {
        generateSettingValues(rg, formatSettings, trunc->mutable_setting_values());
    }
}

static const std::function<bool(const SQLTable &)> exchange_table_lambda = [](const SQLTable & t)
{
    /// I would need to track the table clusters to do this correctly, ie ensure tables to be exchanged are on same cluster
    return t.isAttached() && !t.isDeterministic() && !t.hasDatabasePeer();
};

void StatementGenerator::generateNextExchange(RandomGenerator & rg, Exchange * exc)
{
    ExprSchemaTable * est1 = exc->mutable_object1()->mutable_est();
    ExprSchemaTable * est2 = exc->mutable_object2()->mutable_est();
    const uint32_t exchange_table = 10 * static_cast<uint32_t>(collectionCount<SQLTable>(exchange_table_lambda) > 1);
    const uint32_t exchange_view = 10 * static_cast<uint32_t>(collectionCount<SQLView>(attached_views) > 1);
    const uint32_t exchange_dictionary = 10 * static_cast<uint32_t>(collectionCount<SQLDictionary>(attached_dictionaries) > 1);
    std::optional<String> cluster1;
    std::optional<String> cluster2;
    std::shared_ptr<SQLDatabase> db1;
    std::shared_ptr<SQLDatabase> db2;

    /// Two distinct objects of the same kind
    const auto exchange = [&]<typename T>(const std::function<bool(const T &)> & filter)
    {
        auto & input = filterCollection<T>(filter);

        exc->set_sobject(sqlObjectOf<T>());
        std::shuffle(input.begin(), input.end(), rg.generator);
        const T & o1 = input[0].get();
        const T & o2 = input[1].get();

        cluster1 = o1.cluster;
        cluster2 = o2.cluster;
        db1 = o1.db;
        db2 = o2.db;
        o1.setName(est1, false);
        o2.setName(est2, false);
    };

    rg.pickWeighted(
        {{exchange_table, [&] { exchange(exchange_table_lambda); }},
         {exchange_view, [&] { exchange(attached_views); }},
         {exchange_dictionary, [&] { exchange(attached_dictionaries); }}});
    if (cluster1.has_value() && cluster2.has_value() && cluster1 == cluster2)
    {
        setClusterClause(rg, cluster1, exc->mutable_cluster());
    }
    setDatabaseClusterClause(rg, db1 == db2 ? db1 : nullptr, exc->mutable_cluster());
    if (rg.nextSmallNumber() < 3)
    {
        generateSettingValues(rg, formatSettings, exc->mutable_setting_values());
    }
}


static const auto has_merge_tree_func = [](const SQLTable & t) { return t.isAttached() && t.isMergeTreeFamily(true); };

std::optional<String> StatementGenerator::alterSingleTable(
    RandomGenerator & rg, SQLTable & t, const uint32_t nalters, const bool no_oracle, const bool in_parallel, Alter * at)
{
    const bool prev_enforce_final = this->enforce_final;
    const bool prev_allow_not_deterministic = this->allow_not_deterministic;

    this->allow_not_deterministic = !t.isDeterministic();
    this->enforce_final = t.isDeterministic();
    at->set_is_temp(t.is_temp);
    at->set_sobject(SQLObject::TABLE);
    t.setName(at->mutable_object()->mutable_est(), false);
    for (uint32_t i = 0; i < nalters; i++)
    {
        AlterItem * ati = i == 0 ? at->mutable_alter() : at->add_other_alters();
        ati->set_paren(rg.nextSmallNumber() < 9);

        const bool is_mt = t.isMergeTreeFamily(true);
        const bool no_peer = !t.hasDatabasePeer();
        const bool can_merge = t.can_run_merges;
        const String dname_idx = t.getDatabaseName();
        const String tname_idx = t.getBaseName();
        const uint32_t nidxs = is_mt ? fc.tableCountIndexes(dname_idx, tname_idx) : 0;
        const uint32_t nprojs = is_mt ? fc.tableCountProjections(dname_idx, tname_idx) : 0;
        const uint32_t nconstrs = fc.tableCountConstraints(dname_idx, tname_idx);
        const bool has_idxs = nidxs > 0;
        const bool has_projs = nprojs > 0;
        const bool has_constrs = nconstrs > 0;
        const bool has_col_settings = !allColumnSettings.at(t.engine.value).empty();
        bool has_enum_col = false;

        for (const auto & [_, val] : t.cols)
        {
            if (getColumnEnumType(val.tp.get()))
            {
                has_enum_col = true;
                break;
            }
        }
        /// A random column or nested subcolumn of the table
        const auto pick_column_path = [&](ColumnPath * cp, const uint32_t flags = flat_nested)
        {
            flatTableColumnPath(flags, t.cols, [](const SQLColumn &) { return true; });
            columnPathRef(rg.pickRandomly(this->entries), cp);
            this->entries.clear();
        };
        /// A partition of `pt`, for the commands that require one
        const auto single_partition = [&](const SQLTable & pt, const bool supports_all, auto * stmt)
        {
            generateNextTablePartition(
                rg, 0, rg.nextSmallNumber() < 3, supports_all, pt, stmt->mutable_single_partition()->mutable_partition());
        };
        /// MATERIALIZE and CLEAR of a column, an index or a projection, sometimes IN PARTITION
        const auto column_in_partition = [&](ColInPartition * cip)
        {
            pick_column_path(cip->mutable_col());
            maybeSinglePartition(rg, t, cip);
        };
        const auto index_in_partition = [&](IdxInPartition * iip)
        {
            iip->mutable_idx()->set_value(fc.tableGetRandomIndex(rg.nextInFullRange(), dname_idx, tname_idx));
            maybeSinglePartition(rg, t, iip);
        };
        const auto projection_in_partition = [&](ProjectionInPartition * pip)
        {
            pip->mutable_proj()->set_value(fc.tableGetRandomProjection(rg.nextInFullRange(), dname_idx, tname_idx));
            maybeSinglePartition(rg, t, pip);
        };
        /// FIRST or AFTER an existing column for ADD and MODIFY COLUMN. When the ALTER runs alone,
        /// sometimes fills `nested_ids` to put the column into a Nested one, which then can't be Nested itself
        const auto column_position = [&](AddColumn * add_col, std::vector<String> & nested_ids)
        {
            const uint32_t next_option = rg.nextSmallNumber();

            if (next_option < 4)
            {
                pick_column_path(add_col->mutable_add_where()->mutable_col());
            }
            else if (next_option < 8)
            {
                add_col->mutable_add_where()->set_first(true);
            }
            if (!in_parallel && nalters == 1 && rg.nextSmallNumber() < 4)
            {
                for (const auto & [key, val] : t.cols)
                {
                    if (val.tp->getTypeClass() == SQLTypeClass::NESTED)
                        nested_ids.emplace_back(key);
                }
                this->next_type_mask = fc.type_mask & ~allow_nested;
            }
        };

        rg.pickWeighted({
            /// Order by
            {3 * static_cast<uint32_t>(is_mt),
             [&]
             {
                 TableKey * tkey = ati->mutable_order();
                 if (rg.nextSmallNumber() < 6)
                 {
                     flatTableColumnPath(
                         flat_tuple | flat_nested | flat_json | skip_nested_node, t.cols, [](const SQLColumn &) { return true; });
                     generateTableKey(rg, createTableRelation(rg, true, "", t), t, true, tkey);
                     this->entries.clear();
                 }
             }},
            /// Heavy delete
            {30 * static_cast<uint32_t>(no_oracle && can_merge), [&] { generateNextDelete(rg, t, ati->mutable_del()); }},
            /// Heavy update
            {40 * static_cast<uint32_t>(no_oracle && can_merge), [&] { generateNextUpdate(rg, t, ati->mutable_update()); }},
            /// Add column
            {2 * static_cast<uint32_t>(no_oracle && no_peer && t.cols.size() < fc.max_columns),
             [&]
             {
                 const uint32_t ncname = t.col_counter;
                 ++t.col_counter;
                 AddColumn * add_col = ati->mutable_add_column();
                 ColumnDef * def = add_col->mutable_new_col();
                 const uint64_t type_mask_backup = this->next_type_mask;
                 std::vector<String> nested_ids;

                 column_position(add_col, nested_ids);
                 const String ncname_key = addTableColumn(rg, t, ncname, true, false, rg.nextMediumNumber() < 6, ColumnSpecial::NONE, def);
                 this->next_type_mask = type_mask_backup;

                 if (!nested_ids.empty())
                 {
                     std::unordered_map<String, SQLColumn> nested_cols;
                     SQLColumn ncol = std::move(t.staged_cols[ncname_key]);
                     const String nested_key = rg.pickRandomly(nested_ids);
                     SQLColumn & nested_col = t.cols.at(nested_key);
                     NestedType * ntp = dynamic_cast<NestedType *>(nested_col.tp.get());

                     chassert(ntp && ncol.tp);
                     ntp->subtypes.emplace_back(NestedSubType(ncname_key, std::move(ncol.tp)));
                     ncol.tp = nullptr;
                     nested_cols[nested_key] = nested_col;
                     flatTableColumnPath(flat_nested, nested_cols, [](const SQLColumn &) { return true; });
                     columnPathRef(this->entries.back(), def->mutable_col());
                     this->entries.clear();
                     t.staged_cols.erase(ncname_key);
                 }
             }},
            /// Materialize column
            {2 * static_cast<uint32_t>(no_oracle && can_merge),
             [&] { column_in_partition(ati->mutable_materialize_column()); }},
            /// Drop column
            {2 * static_cast<uint32_t>(no_oracle && no_peer && !t.cols.empty()),
             [&] { pick_column_path(ati->mutable_drop_column()); }},
            /// Rename column
            {2 * static_cast<uint32_t>(no_oracle && no_peer),
             [&]
             {
                 RenameCol * rcol = ati->mutable_rename_column();
                 pick_column_path(rcol->mutable_old_name());
                 rcol->mutable_new_name()->CopyFrom(rcol->old_name());
                 const uint32_t size = rcol->new_name().sub_cols_size();
                 Column & ncol = *(size ? rcol->mutable_new_name()->mutable_sub_cols(size - 1) : rcol->mutable_new_name()->mutable_col());
                 ncol.set_column(rg.nextIdentifier("c", t.col_counter, fc.allow_nasty_identifiers));
                 ++t.col_counter;
             }},
            /// Clear column
            {2 * static_cast<uint32_t>(no_oracle && can_merge),
             [&] { column_in_partition(ati->mutable_clear_column()); }},
            /// Modify column
            {2 * static_cast<uint32_t>(no_oracle && no_peer && can_merge),
             [&]
             {
                 AddColumn * add_col = ati->mutable_modify_column();
                 ColumnDef * def = add_col->mutable_new_col();
                 const uint64_t type_mask_backup = this->next_type_mask;
                 std::vector<String> nested_ids;

                 column_position(add_col, nested_ids);
                 const uint32_t ncname = t.col_counter;
                 ++t.col_counter;
                 const String ncol_key
                     = addTableColumn(rg, t, ncname, true, true, rg.nextMediumNumber() < 6, ColumnSpecial::NONE, def);
                 this->next_type_mask = type_mask_backup;

                 if (nested_ids.empty())
                 {
                     /// Non-nested MODIFY COLUMN: retarget to an existing top-level column so that
                     /// generator state (staged_cols key + proto column ref) agree on the same name.
                     std::vector<String> candidate_keys;
                     for (const auto & [key, val] : t.cols)
                     {
                         if (val.tp->getTypeClass() != SQLTypeClass::NESTED)
                             candidate_keys.emplace_back(key);
                     }
                     if (!candidate_keys.empty())
                     {
                         const String & target_key = rg.pickRandomly(candidate_keys);
                         def->mutable_col()->mutable_col()->set_column(target_key);
                         if (target_key != ncol_key)
                         {
                             t.staged_cols[target_key] = std::move(t.staged_cols[ncol_key]);
                             t.staged_cols[target_key].cname = target_key;
                             t.staged_cols.erase(ncol_key);
                         }
                     }
                 }
                 else
                 {
                     std::unordered_map<String, SQLColumn> nested_cols;
                     const String nested_key = rg.pickRandomly(nested_ids);
                     const SQLColumn & nested_col = t.cols.at(nested_key);
                     nested_cols[nested_key] = nested_col;
                     flatTableColumnPath(flat_nested, nested_cols, [](const SQLColumn &) { return true; });
                     const auto & entry = rg.pickRandomly(this->entries);
                     columnPathRef(entry, def->mutable_col());
                     const String refcol = entry.getBottomName();
                     this->entries.clear();
                     t.staged_cols[refcol] = std::move(t.staged_cols[ncol_key]);
                     t.staged_cols.erase(ncol_key);
                 }
             }},
            /// Comment column
            {2,
             [&]
             {
                 CommentColumn * ccol = ati->mutable_comment_column();
                 pick_column_path(ccol->mutable_col());
                 ccol->set_comment(nextComment(rg));
             }},
            /// Delete mask
            {8 * static_cast<uint32_t>(no_oracle && can_merge),
             [&] { maybeSinglePartition(rg, t, ati->mutable_delete_mask()); }},
            /// Statistics
            {3 * static_cast<uint32_t>(is_mt),
             [&]
             {
                 AddStatistics * ads = ati->mutable_add_stats();
                 pickUpNextCols(rg, t, ads->mutable_cols());
                 generateNextStatistics(rg, ads->mutable_stats());
             }},
            {3 * static_cast<uint32_t>(is_mt && can_merge),
             [&]
             {
                 AddStatistics * ads = ati->mutable_mod_stats();
                 pickUpNextCols(rg, t, ads->mutable_cols());
                 generateNextStatistics(rg, ads->mutable_stats());
             }},
            {3 * static_cast<uint32_t>(is_mt && can_merge), [&] { pickUpNextCols(rg, t, ati->mutable_drop_stats()); }},
            {3 * static_cast<uint32_t>(is_mt && can_merge), [&] { pickUpNextCols(rg, t, ati->mutable_clear_stats()); }},
            {3 * static_cast<uint32_t>(is_mt && can_merge),
             [&]
             {
                 MaterializeStatistics * ms = ati->mutable_mat_stats();
                 if (rg.nextSmallNumber() < 4)
                     ms->set_all(true);
                 else
                     pickUpNextCols(rg, t, ms->mutable_cols());
             }},
            /// Indexes
            {2 * static_cast<uint32_t>(no_oracle && nidxs < 8),
             [&]
             {
                 AddIndex * add_index = ati->mutable_add_index();
                 addTableIndex(rg, t, IndexUsage::TableIndex, add_index->mutable_new_idx());
                 if (has_idxs)
                 {
                     const uint32_t next_option = rg.nextSmallNumber();
                     if (next_option < 4)
                         add_index->mutable_add_where()->mutable_idx()->set_value(
                             fc.tableGetRandomIndex(rg.nextInFullRange(), dname_idx, tname_idx));
                     else if (next_option < 8)
                         add_index->mutable_add_where()->set_first(true);
                 }
             }},
            {2 * static_cast<uint32_t>(can_merge && has_idxs),
             [&] { index_in_partition(ati->mutable_materialize_index()); }},
            {2 * static_cast<uint32_t>(can_merge && has_idxs),
             [&] { index_in_partition(ati->mutable_clear_index()); }},
            {2 * static_cast<uint32_t>(no_oracle && has_idxs),
             [&] { ati->mutable_drop_index()->set_value(fc.tableGetRandomIndex(rg.nextInFullRange(), dname_idx, tname_idx)); }},
            {4 * static_cast<uint32_t>(no_oracle && no_peer && has_enum_col),
             [&]
             {
                 std::vector<String> enum_keys;
                 for (const auto & [key, val] : t.cols)
                 {
                     if (getColumnEnumType(val.tp.get()))
                         enum_keys.emplace_back(key);
                 }
                 const String & ekey = rg.pickRandomly(enum_keys);
                 /// Match the column's width so numbers land in range more often (not value tracking).
                 const bool bits16 = getColumnEnumType(t.cols.at(ekey).tp.get())->size == 16;
                 AddEnumValues * aev = ati->mutable_add_enum_values();

                 aev->mutable_col()->mutable_col()->set_column(ekey);
                 setRandomEnumValues(rg, bits16, aev->mutable_new_values());
             }},
            /// Column properties/settings
            {2,
             [&]
             {
                 RemoveColumnProperty * rcs = ati->mutable_column_remove_property();
                 std::uniform_int_distribution<uint32_t> prop_range(1, static_cast<uint32_t>(RemoveColumnProperty::ColumnProperties_MAX));
                 rcs->set_property(static_cast<RemoveColumnProperty_ColumnProperties>(prop_range(rg.generator)));
                 /// Any column or subcolumn of a MergeTree table can have its codec removed, declared or not
                 const bool sub_codec = is_mt && rcs->property() == RemoveColumnProperty_ColumnProperties_CODEC;
                 pick_column_path(rcs->mutable_col(), sub_codec ? codec_paths : flat_nested);
             }},
            /// Not in the dump oracle: a lossy codec such as `SZ3` lets a merge change the values between the dumps
            {3 * static_cast<uint32_t>(no_oracle && is_mt),
             [&]
             {
                 addTableCodec(rg, t, ati->mutable_column_modify_codec());
             }},
            {2 * static_cast<uint32_t>(has_col_settings),
             [&]
             {
                 ModifyColumnSetting * mcp = ati->mutable_column_modify_setting();
                 const auto & csettings = allColumnSettings.at(t.engine.value);
                 pick_column_path(mcp->mutable_col());
                 generateSettingValues(rg, csettings, mcp->mutable_setting_values());
             }},
            {2 * static_cast<uint32_t>(has_col_settings),
             [&]
             {
                 RemoveColumnSetting * rcp = ati->mutable_column_remove_setting();
                 const auto & csettings = allColumnSettings.at(t.engine.value);
                 pick_column_path(rcp->mutable_col());
                 generateSettingList(rg, csettings, rcp->mutable_setting_values());
             }},
            /// Table settings
            {15,
             [&]
             {
                 SettingValues * svs = ati->mutable_table_modify_setting();
                 const auto & engineSettings = (t.isDeterministic() ? oracleTableSettings : allTableSettings).at(t.engine.value);
                 /// Data lake tables reject any setting not of their own
                 const bool is_lake = t.isAnyLakeEngine();
                 if (!engineSettings.empty() && (is_lake || rg.nextSmallNumber() < 9))
                     generateSettingValues(rg, engineSettings, svs);
                 if (is_mt && !fc.hot_table_settings.empty() && rg.nextBool())
                     generateHotTableSettingsValues(rg, false, svs);
                 if (!svs->has_set_value() || (!is_lake && rg.nextSmallNumber() < 4))
                     generateSettingValues(rg, formatSettings, svs);
             }},
            {5,
             [&]
             {
                 SettingList * sl = ati->mutable_table_remove_setting();
                 const auto & engineSettings = allTableSettings.at(t.engine.value);
                 const bool is_lake = t.isAnyLakeEngine();
                 if (!engineSettings.empty() && (is_lake || rg.nextSmallNumber() < 9))
                     generateSettingList(rg, engineSettings, sl);
                 if (is_mt && !fc.hot_table_settings.empty() && rg.nextBool())
                     generateHotTableSettingList(rg, sl);
                 if (!sl->has_setting() || (!is_lake && rg.nextSmallNumber() < 4))
                     generateSettingList(rg, formatSettings, sl);
             }},
            /// Projections
            {2 * static_cast<uint32_t>(no_oracle && is_mt && nprojs < 8),
             [&] { addTableProjection(rg, t, ProjectionUsage::TableProjection, ati->mutable_add_projection()); }},
            {2 * static_cast<uint32_t>(no_oracle && is_mt && has_projs),
             [&] { ati->mutable_remove_projection()->set_value(fc.tableGetRandomProjection(rg.nextInFullRange(), dname_idx, tname_idx)); }},
            {2 * static_cast<uint32_t>(no_oracle && is_mt && has_projs),
             [&]
             {
                 /// Generate a new definition for an existing projection
                 ModifyProjection * mp = ati->mutable_modify_projection();

                 addTableProjection(rg, t, ProjectionUsage::TableProjection, mp->mutable_def());
                 mp->mutable_def()->mutable_proj()->set_value(fc.tableGetRandomProjection(rg.nextInFullRange(), dname_idx, tname_idx));
                 if (rg.nextSmallNumber() < 3)
                     mp->set_if_exists(true);
             }},
            {2 * static_cast<uint32_t>(is_mt && can_merge && has_projs),
             [&] { projection_in_partition(ati->mutable_materialize_projection()); }},
            {2 * static_cast<uint32_t>(is_mt && has_projs && can_merge),
             [&] { projection_in_partition(ati->mutable_clear_projection()); }},
            /// Constraints
            {2 * static_cast<uint32_t>(no_oracle && nconstrs < 4), [&] { addTableConstraint(rg, t, ati->mutable_add_constraint()); }},
            {2 * static_cast<uint32_t>(no_oracle && has_constrs),
             [&] { ati->mutable_remove_constraint()->set_value(fc.tableGetRandomConstraint(rg.nextInFullRange(), dname_idx, tname_idx)); }},
            {2 * static_cast<uint32_t>(no_oracle && has_constrs),
             [&]
             {
                 /// Generate a new predicate for an existing constraint
                 ConstraintDef * cdef = ati->mutable_modify_constraint();

                 addTableConstraint(rg, t, cdef);
                 cdef->mutable_constr()->set_value(fc.tableGetRandomConstraint(rg.nextInFullRange(), dname_idx, tname_idx));
             }},
            /// Partition operations
            {5 * static_cast<uint32_t>(no_oracle && is_mt),
             [&]
             {
                 generateNextTablePartition(rg, 1, rg.nextSmallNumber() < 3, true, t, ati->mutable_detach_partition()->mutable_partition());
             }},
            {5 * static_cast<uint32_t>(no_oracle && (is_mt || t.isAnyIcebergEngine())),
             [&]
             { generateNextTablePartition(rg, 1, rg.nextSmallNumber() < 3, true, t, ati->mutable_drop_partition()->mutable_partition()); }},
            {5 * static_cast<uint32_t>(is_mt),
             [&]
             {
                 generateNextTablePartition(
                     rg, 1, rg.nextSmallNumber() < 9, true, t, ati->mutable_drop_detached_partition()->mutable_partition());
             }},
            {3 * static_cast<uint32_t>(is_mt),
             [&]
             {
                 static const DB::Strings patterns = {"%", R"(%\_0)", R"(%\_1\_1\_%)", "all%", "broken%", R"(all\_1\_1\__)"};

                 ati->set_drop_detached_part_like(rg.pickRandomly(patterns));
             }},
            {5 * static_cast<uint32_t>(no_oracle && is_mt),
             [&]
             {
                 generateNextTablePartition(rg, 1, rg.nextSmallNumber() < 9, true, t, ati->mutable_attach_partition()->mutable_partition());
             }},
            {5 * static_cast<uint32_t>(no_oracle && is_mt),
             [&]
             {
                 AttachPartitionFrom * apf = ati->mutable_move_partition_to();
                 const SQLTable & t2 = rg.pickRandomly(filterCollection<SQLTable>(has_merge_tree_func));
                 single_partition(t, false, apf);
                 t2.setName(apf->mutable_est(), false);
             }},
            {5 * static_cast<uint32_t>(no_oracle && is_mt),
             [&]
             {
                 ClearColumnInPartition * ccip = ati->mutable_clear_column_partition();
                 single_partition(t, false, ccip);
                 pick_column_path(ccip->mutable_col());
             }},
            {5 * static_cast<uint32_t>(is_mt),
             [&]
             {
                 FreezePartition * fp = ati->mutable_freeze_partition();
                 if (rg.nextSmallNumber() < 9)
                     single_partition(t, false, fp);
                 fp->set_fname(rg.nextIdentifier("f", freeze_counter, fc.allow_nasty_identifiers));
                 ++freeze_counter;
             }},
            {7 * static_cast<uint32_t>(!t.frozen_partitions.empty()),
             [&]
             {
                 FreezePartition * fp = ati->mutable_unfreeze_partition();
                 const String fname = rg.pickRandomly(t.frozen_partitions);
                 const String & partition_id = t.frozen_partitions.at(fname);
                 if (!partition_id.empty())
                     fp->mutable_single_partition()->mutable_partition()->set_partition_id(partition_id);
                 fp->set_fname(fname);
             }},
            {5 * static_cast<uint32_t>(is_mt && has_idxs),
             [&]
             {
                 ClearIndexInPartition * ccip = ati->mutable_clear_index_partition();
                 single_partition(t, false, ccip);
                 ccip->mutable_idx()->set_value(fc.tableGetRandomIndex(rg.nextInFullRange(), dname_idx, tname_idx));
             }},
            {5 * static_cast<uint32_t>(no_oracle && is_mt && !fc.disks.empty()),
             [&]
             {
                 MovePartition * mp = ati->mutable_move_partition();
                 generateNextTablePartition(rg, 1, rg.nextSmallNumber() < 3, false, t, mp->mutable_single_partition()->mutable_partition());
                 generateStorage(rg, mp->mutable_storage());
             }},
            /// TTL
            {5 * static_cast<uint32_t>(no_oracle && !t.isDeterministic() && can_merge),
             [&]
             {
                 flatTableColumnPath(flat_tuple | flat_nested, t.cols, [](const SQLColumn &) { return true; });
                 generateNextTTL(rg, std::make_optional<SQLTable>(t), nullptr, ati->mutable_modify_ttl());
                 this->entries.clear();
             }},
            {2 * static_cast<uint32_t>(no_oracle && !t.isDeterministic()), [&] { ati->set_remove_ttl(true); }},
            {2 * static_cast<uint32_t>(no_oracle && is_mt && can_merge),
             [&] { maybeSinglePartition(rg, t, ati->mutable_materialize_ttl()); }},
            /// Sample by
            {2 * static_cast<uint32_t>(no_oracle && is_mt),
             [&]
             {
                 flatTableColumnPath(flat_tuple | flat_nested | flat_json | skip_nested_node, t.cols, [](const SQLColumn &) { return true; });
                 generateTableKey(rg, createTableRelation(rg, true, "", t), t, true, ati->mutable_modify_sample_by());
                 this->entries.clear();
             }},
            {1 * static_cast<uint32_t>(no_oracle && is_mt), [&] { ati->set_remove_sample_by(true); }},
            /// Fetch partition or part from the Keeper path of a replicated table, into the detached directory
            {3 * static_cast<uint32_t>(no_oracle && t.isReplicatedMergeTree()),
             [&]
             {
                 FetchPartition * fp = ati->mutable_fetch_partition();
                 DB::Strings paths;

                 for (const auto & [_, t2] : this->tables)
                 {
                     /// Paths with macros are not expanded in FETCH
                     if (t2.isReplicatedMergeTree() && !t2.keeper_path.empty() && !t2.keeper_path.contains('{'))
                         paths.emplace_back(t2.keeper_path);
                 }
                 generateNextTablePartition(rg, 1, false, false, t, fp->mutable_single_partition()->mutable_partition());
                 fp->set_from(paths.empty() ? "/clickhouse/tables/nonexistent" : rg.pickRandomly(paths));
             }},
            /// Attach/replace partition from
            {5 * static_cast<uint32_t>(no_oracle && is_mt),
             [&]
             {
                 AttachPartitionFrom * apf = ati->mutable_attach_partition_from();
                 const SQLTable & t2 = rg.pickRandomly(filterCollection<SQLTable>(has_merge_tree_func));
                 single_partition(t2, true, apf);
                 t2.setName(apf->mutable_est(), false);
             }},
            {5 * static_cast<uint32_t>(no_oracle && is_mt),
             [&]
             {
                 AttachPartitionFrom * apf = ati->mutable_replace_partition_from();
                 const SQLTable & t2 = rg.pickRandomly(filterCollection<SQLTable>(has_merge_tree_func));
                 single_partition(t2, false, apf);
                 t2.setName(apf->mutable_est(), false);
             }},
            /// Comment table
            {2, [&] { ati->set_comment(nextComment(rg)); }},
            /// The streaming engines reject `SQL SECURITY NONE`
            {8 * static_cast<uint32_t>(t.supportsSQLSecurity()),
             [&] { setSQLSecurity(rg, true, false, ati->mutable_modify_sql_security()); }},
            /// Rewrite parts
            {3,
             [&] { maybeSinglePartition(rg, t, ati->mutable_rewrite_parts()); }},
            /// Apply patches
            {3 * static_cast<uint32_t>(no_oracle),
             [&] { maybeSinglePartition(rg, t, ati->mutable_apply_patches()); }},
            /// Expire snapshots (Iceberg-specific)
            {4 * static_cast<uint32_t>(t.isAnyIcebergEngine()),
             [&]
             {
                 ExpireSnapshots * es = ati->mutable_execute_command()->mutable_expire_snapshots();
                 static const DB::Strings periods = {"1s", "15s", "1m", "1h", "1d", "7d"};

                 if (rg.nextSmallNumber() < 4)
                     es->set_positional_timestamp(getNextIcebergExpireTimestamp(rg, fc));
                 if (rg.nextSmallNumber() < 4)
                     es->set_expire_before(getNextIcebergExpireTimestamp(rg, fc));
                 if (rg.nextSmallNumber() < 4)
                     es->set_retention_period(rg.pickRandomly(periods));
                 if (rg.nextSmallNumber() < 4)
                     es->set_retain_last(rg.randomInt<uint32_t>(0, 10));
                 if (rg.nextSmallNumber() < 4)
                     for (uint32_t j = 0, cnt = rg.randomInt<uint32_t>(0, 3); j < cnt; j++)
                         es->add_snapshot_ids(fc.getRandomIcebergHistoryValue("\"snapshot_id\""));
                 if (rg.nextSmallNumber() < 4)
                     es->set_dry_run(rg.nextBool());
             }},
            /// Remove orphan files (Iceberg-specific)
            {4 * static_cast<uint32_t>(t.isAnyIcebergEngine()),
             [&]
             {
                 RemoveOrphanFiles * ro = ati->mutable_execute_command()->mutable_remove_orphan_files();

                 if (rg.nextSmallNumber() < 4)
                     ro->set_older_than(getNextIcebergExpireTimestamp(rg, fc));
                 if (rg.nextSmallNumber() < 4)
                 {
                     String loc = t.getTablePath(rg, this->allow_not_deterministic);

                     while (!loc.empty() && loc.back() == '/')
                         loc.pop_back();
                     ro->set_location(loc);
                 }
                 if (rg.nextSmallNumber() < 4)
                     ro->set_dry_run(rg.nextBool());
             }},
        });
    }

    this->enforce_final = prev_enforce_final;
    this->allow_not_deterministic = prev_allow_not_deterministic;
    return t.getCluster();
}

void StatementGenerator::generateAlter(RandomGenerator & rg, const bool in_parallel, Alter * at)
{
    const uint32_t alter_view = 5 * static_cast<uint32_t>(collectionHas<SQLView>(attached_views));
    const uint32_t alter_table = 25 * static_cast<uint32_t>(collectionHas<SQLTable>(attached_tables));
    const uint32_t alter_database = 2 * static_cast<uint32_t>(collectionHas<std::shared_ptr<SQLDatabase>>(attached_databases));
    const uint32_t alter_policy = 2 * static_cast<uint32_t>(!in_parallel && !policies.empty());
    const uint32_t alter_dictionary = 2 * static_cast<uint32_t>(collectionHas<SQLDictionary>(attached_dictionaries));
    std::optional<String> cluster;
    const uint32_t nalters = rg.randomInt<uint32_t>(1, fc.max_number_alters);

    rg.pickWeighted(
        {{alter_view,
          [&]
          {
              const bool prev_enforce_final = this->enforce_final;
              const bool prev_allow_not_deterministic = this->allow_not_deterministic;
              SQLView & v = rg.pickRandomly(filterCollection<SQLView>(attached_views));

              this->allow_not_deterministic = !v.isDeterministic();
              this->enforce_final = v.isDeterministic();
              cluster = v.getCluster();
              at->set_is_temp(v.is_temp);
              at->set_sobject(SQLObject::VIEW);
              v.setName(at->mutable_object()->mutable_est(), false);
              for (uint32_t i = 0; i < nalters; i++)
              {
                  /// Only refreshable views take MODIFY REFRESH, and only materialized ones MODIFY QUERY
                  const uint32_t alter_refresh = 1 * static_cast<uint32_t>(v.is_refreshable);
                  const uint32_t alter_query = 3 * static_cast<uint32_t>(v.is_materialized);
                  const uint32_t comment_view = 2;
                  const uint32_t sql_security_view = 1;
                  AlterItem * ati = i == 0 ? at->mutable_alter() : at->add_other_alters();

                  ati->set_paren(rg.nextSmallNumber() < 9);
                  /// `checkAlterIsPossible` refuses any change of mode, so an ALTER can never
                  /// introduce `INCREMENTAL` on a view that was not created with it.
                  rg.pickWeighted(
                      {{alter_refresh, [&] { generateNextRefreshableView(rg, false, ati->mutable_refresh()); }},
                       {alter_query,
                        [&]
                        {
                            SelectParen * sparen = ati->mutable_modify_query();

                            v.staged_ncols
                                = v.has_with_cols ? static_cast<uint32_t>(v.cols.size()) : rg.randomInt<uint32_t>(1, fc.max_columns);
                            sparen->set_paren(rg.nextSmallNumber() < 9);
                            this->levels[this->current_level] = QueryLevel(this->current_level);
                            this->allow_in_expression_alias = rg.nextSmallNumber() < 3;
                            generateSelect(
                                rg,
                                false,
                                false,
                                v.staged_ncols,
                                v.is_materialized && rg.nextBool() ? (~allow_prewhere) : std::numeric_limits<uint32_t>::max(),
                                std::nullopt,
                                sparen->mutable_select());
                            this->levels.clear();
                            this->allow_in_expression_alias = true;
                            matchQueryAliases(v, sparen->release_select(), sparen->mutable_select());
                            if (!v.isDeterministic() && rg.nextMediumNumber() < 6)
                            {
                                addResultFilter(rg, createViewRelation("", v), sparen->mutable_select()->mutable_setting_values());
                            }
                        }},
                       {comment_view, [&] { ati->set_comment(nextComment(rg)); }},
                       {sql_security_view,
                        [&]
                        {
                            /// Materialized views reject `SQL SECURITY INVOKER`
                            setSQLSecurity(rg, !v.is_materialized, true, ati->mutable_modify_sql_security());
                        }}});
              }
              this->enforce_final = prev_enforce_final;
              this->allow_not_deterministic = prev_allow_not_deterministic;
          }},
         {alter_table,
          [&]
          {
              SQLTable & t = rg.pickRandomly(filterCollection<SQLTable>(attached_tables));

              /// Iceberg runs `MODIFY SETTING` and `RESET SETTING` only as the single command of an ALTER
              cluster = this->alterSingleTable(rg, t, (t.isAnyIcebergEngine() && rg.nextBool()) ? 1 : nalters, true, in_parallel, at);
          }},
         {alter_database,
          [&]
          {
              const std::shared_ptr<SQLDatabase> & d = rg.pickRandomly(filterCollection<std::shared_ptr<SQLDatabase>>(attached_databases));

              cluster = d->getCluster();
              at->set_sobject(SQLObject::DATABASE);
              d->setName(at->mutable_object()->mutable_database());
              for (uint32_t i = 0; i < nalters; i++)
              {
                  AlterItem * ati = i == 0 ? at->mutable_alter() : at->add_other_alters();

                  ati->set_paren(rg.nextSmallNumber() < 9);
                  const auto & dsettings = (d->isReplicatedDatabase() && !replicatedDatabaseSettings.empty() && rg.nextBool())
                      ? replicatedDatabaseSettings
                      : allDatabaseSettings;

                  if (!dsettings.empty() && rg.nextBool())
                      generateSettingValues(rg, dsettings, ati->mutable_table_modify_setting());
                  else
                      ati->set_comment(nextComment(rg));
              }
          }},
         {alter_dictionary,
          [&]
          {
              /// `MODIFY COMMENT` is the only ALTER a dictionary accepts
              const SQLDictionary & d = rg.pickRandomly(filterCollection<SQLDictionary>(attached_dictionaries));

              cluster = d.getCluster();
              at->set_sobject(SQLObject::DICTIONARY);
              d.setName(at->mutable_object()->mutable_est(), false);
              for (uint32_t i = 0; i < nalters; i++)
              {
                  AlterItem * ati = i == 0 ? at->mutable_alter() : at->add_other_alters();

                  ati->set_paren(rg.nextSmallNumber() < 9);
                  ati->set_comment(nextComment(rg));
              }
          }},
         {alter_policy,
          [&]
          {
              AlterPolicyContent * apc = at->mutable_alter()->mutable_alter_policy();
              const SQLPolicy & rp = rg.pickValueRandomlyFromMap(this->policies);

              cluster = rp.getCluster();
              at->set_sobject(rp.is_row ? SQLObject::ROW_POLICY : SQLObject::MASKING_POLICY);
              rp.setName(at->mutable_object()->mutable_policy());
              /// Reconstruct the target table ExprSchemaTable from the stored table key
              if (this->tables.contains(rp.table_key))
              {
                  const auto & t = this->tables.at(rp.table_key);

                  t.setName(apc->mutable_target(), true);
                  if (rg.nextSmallNumber() < 8)
                  {
                      generateUptDelWhere(rg, t, apc->mutable_where_expr()->mutable_expr()->mutable_expr());
                  }
              }
              else
              {
                  /// Try something default
                  apc->mutable_target()->mutable_table()->set_value(rp.table_key);
              }
              if (rp.is_row)
              {
                  CreateRowPolicy * crp = apc->mutable_row();

                  if (rg.nextSmallNumber() < 3)
                  {
                      crp->set_is_restrictive(rg.nextBool());
                  }
                  crp->set_for_select(rg.nextSmallNumber() < 3);
              }
              else
              {
                  CreateMaskingPolicy * cmp = apc->mutable_masking();

                  if (this->tables.contains(rp.table_key) && rg.nextSmallNumber() < 6)
                  {
                      generateUpdateSets(
                          rg, this->tables.at(rp.table_key), cmp->mutable_first_update(), [&]() { return cmp->add_other_updates(); });
                  }
                  if (rg.nextSmallNumber() < 4)
                  {
                      cmp->set_priority(static_cast<int32_t>(rg.randomInt<uint32_t>(0, 100)));
                  }
              }
              if (rp.targets_oracle_role)
              {
                  apc->mutable_role()->set_value(FuzzConfig::oracleRole);
              }
              if (rg.nextSmallNumber() < 3)
              {
                  SQLPolicy renamed(rp);

                  renamed.name = rg.nextIdentifier("p", this->policy_counter, fc.allow_nasty_identifiers);
                  ++this->policy_counter;
                  renamed.setName(apc->mutable_rename_to());
                  this->staged_policies[renamed.name] = renamed;
              }
          }}});
    setClusterClause(rg, cluster, at->mutable_cluster());
    if (rg.nextSmallNumber() < 3)
    {
        generateSettingValues(rg, formatSettings, at->mutable_setting_values());
    }
}

template <typename S>
std::optional<String> StatementGenerator::pickAttachOrDetachObject(RandomGenerator & rg, const bool attach, S * stmt)
{
    SQLObjectName * sot = stmt->mutable_object();
    std::optional<String> cluster;
    const auto weight = [&]<typename T>(const uint32_t w, const ObjectFilter<T> & det, const ObjectFilter<T> & att)
    {
        return w * static_cast<uint32_t>(attach ? collectionHas<T>(det) : (collectionCount<T>(att) > 3));
    };
    const auto pick = [&]<typename T>(const ObjectFilter<T> & det, const ObjectFilter<T> & att)
    { pickNamedObject<T>(*this, rg, attach ? det : att, stmt, sot, cluster); };

    rg.pickWeighted(
        {{weight(10, detached_tables, attached_tables), [&] { pick(detached_tables, attached_tables); }},
         {weight(10, detached_views, attached_views), [&] { pick(detached_views, attached_views); }},
         {weight(10, detached_dictionaries, attached_dictionaries), [&] { pick(detached_dictionaries, attached_dictionaries); }},
         {weight(2, detached_databases, attached_databases), [&] { pick(detached_databases, attached_databases); }}});
    return cluster;
}

void StatementGenerator::generateAttach(RandomGenerator & rg, Attach * att)
{
    /// Sometimes target an attached object, `IF NOT EXISTS` makes it a no-op
    const bool pick_attached = SQLMask[static_cast<size_t>(SQLOp::Detach)] && rg.nextSmallNumber() < 2;
    const std::optional<String> cluster = pickAttachOrDetachObject(rg, !pick_attached, att);

    att->set_if_not_exists(pick_attached || rg.nextSmallNumber() < 3);
    setClusterClause(rg, cluster, att->mutable_cluster());
    /* Not generating AS REPLICATED because it's not well supported
    if (att->sobject() != SQLObject::DATABASE && rg.nextSmallNumber() < 3)
    {
        att->set_as_replicated(rg.nextBool());
    }*/
    if (rg.nextMediumNumber() < 6)
    {
        generateSettingValues(rg, formatSettings, att->mutable_setting_values());
    }
}

void StatementGenerator::generateDetach(RandomGenerator & rg, Detach * det)
{
    setClusterClause(rg, pickAttachOrDetachObject(rg, false, det), det->mutable_cluster());
    det->set_permanently(det->sobject() != SQLObject::DATABASE && rg.nextSmallNumber() < 4);
    det->set_sync(rg.nextSmallNumber() < 4);
    det->set_if_exists(rg.nextSmallNumber() < 3);
    if (rg.nextMediumNumber() < 6)
    {
        generateSettingValues(rg, formatSettings, det->mutable_setting_values());
    }
}

static const auto has_mergeable_mt_func
    = [](const SQLTable & t) { return t.isAttached() && t.isMergeTreeFamily(true) && t.can_run_merges && !t.hasDatabasePeer(); };

static const auto has_non_mergeable_mt_func
    = [](const SQLTable & t) { return t.isAttached() && t.isMergeTreeFamily(true) && !t.can_run_merges; };

static const auto has_refreshable_view_func = [](const SQLView & v) { return v.isAttached() && v.is_refreshable; };

/// Replicated or Shared MergeTree tables, MergeTree tables of Replicated and Shared databases are converted to them
static const auto has_replicated_mt_func = [](const SQLTable & t)
{
    return t.isAttached()
        && (t.isReplicatedOrSharedMergeTree(true) || (t.isMergeTreeFamily(true) && t.db && t.db->isReplicatedOrSharedDatabase()));
};

static const auto has_replicated_db_engine_func
    = [](const std::shared_ptr<SQLDatabase> & d) { return d->isAttached() && d->isReplicatedOrSharedDatabase(); };

static const std::function<bool(const std::shared_ptr<SQLDatabase> &)> db_has_replicas
    = [](const std::shared_ptr<SQLDatabase> & db) { return db->isAttached() && db->replica_counter > 0; };

static const std::function<bool(const SQLTable &)> table_has_replicas
    = [](const SQLTable & t) { return t.isAttached() && t.replica_counter > 0; };

static const auto has_queue_func = [](const SQLTable & t) { return t.isAttached() && t.isAnyQueueEngine(); };

static const auto has_time_series_func = [](const SQLTable & t) { return t.isAttached() && t.isTimeSeriesEngine(); };

static const auto has_filelog_func = [](const SQLTable & t) { return t.isAttached() && t.isFileLogEngine(); };

static const auto has_streaming_table_func
    = [](const SQLTable & t) { return t.isAttached() && (t.isAnyQueueEngine() || t.isAnyStreamingEngine()); };

void StatementGenerator::generateNextSystemStatement(RandomGenerator & rg, const bool allow_table_statements, SystemCommand * sc)
{
    const uint32_t has_merge_tree = static_cast<uint32_t>(allow_table_statements && collectionHas<SQLTable>(has_merge_tree_func));
    const uint32_t has_mergeable_mt = static_cast<uint32_t>(allow_table_statements && collectionHas<SQLTable>(has_mergeable_mt_func));
    const uint32_t has_non_mergeable_mt
        = static_cast<uint32_t>(allow_table_statements && collectionHas<SQLTable>(has_non_mergeable_mt_func));
    const uint32_t has_refreshable_view
        = static_cast<uint32_t>(allow_table_statements && collectionHas<SQLView>(has_refreshable_view_func));
    const uint32_t has_table = static_cast<uint32_t>(allow_table_statements && collectionHas<SQLTable>(attached_tables));
    const uint32_t has_replicated_table = static_cast<uint32_t>(allow_table_statements && collectionHas<SQLTable>(table_has_replicas));
    const uint32_t has_queue_table = static_cast<uint32_t>(allow_table_statements && collectionHas<SQLTable>(has_queue_func));
    const uint32_t has_time_series_table
        = static_cast<uint32_t>(allow_table_statements && collectionHas<SQLTable>(has_time_series_func));
    const uint32_t has_streaming_table = static_cast<uint32_t>(allow_table_statements && collectionHas<SQLTable>(has_streaming_table_func));
    const uint32_t has_filelog_table = static_cast<uint32_t>(allow_table_statements && collectionHas<SQLTable>(has_filelog_func));
    /// The background controls accept a streaming table or a refreshable view interchangeably
    const uint32_t has_background_target = has_streaming_table | has_refreshable_view;
    const uint32_t has_replicated_database
        = static_cast<uint32_t>(allow_table_statements && collectionHas<std::shared_ptr<SQLDatabase>>(db_has_replicas));
    const uint32_t has_replicated_mt = static_cast<uint32_t>(allow_table_statements && collectionHas<SQLTable>(has_replicated_mt_func));
    const uint32_t has_replicated_db_engine
        = static_cast<uint32_t>(allow_table_statements && collectionHas<std::shared_ptr<SQLDatabase>>(has_replicated_db_engine_func));

    std::optional<String> cluster;

    /// Leaves `cluster` unset on purpose, these commands don't support `ON CLUSTER`
    const auto set_background_target = [&](ExprSchemaTable * est)
    {
        if (has_streaming_table && (!has_refreshable_view || rg.nextBool()))
        {
            rg.pickRandomly(filterCollection<SQLTable>(has_streaming_table_func)).get().setName(est, false);
        }
        else
        {
            rg.pickRandomly(filterCollection<SQLView>(has_refreshable_view_func)).get().setName(est, false);
        }
    };

    rg.pickWeighted({
        {1, [&] { sc->set_reload_embedded_dictionaries(true); }},
        {1, [&] { sc->set_reload_dictionaries(true); }},
        {3, [&] { sc->set_reload_functions(true); }},
        {1 * static_cast<uint32_t>(!functions.empty()),
         [&]
         {
             const SQLFunction & f = rg.pickValueRandomlyFromMap(this->functions);
             f.setName(sc->mutable_reload_function());
             cluster = f.getCluster();
         }},
        {3, [&] { sc->set_reload_asynchronous_metrics(true); }},
        {3, [&] { sc->set_drop_dns_cache(true); }},
        {3, [&] { sc->set_drop_mark_cache(true); }},
        {9, [&] { sc->set_drop_uncompressed_cache(true); }},
        {3, [&] { sc->set_drop_compiled_expression_cache(true); }},
        {3, [&] { sc->set_drop_query_cache(true); }},
        {3, [&] { sc->set_drop_format_schema_cache(rg.nextBool()); }},
        {1, [&] { sc->set_flush_logs(true); }},
        {3, [&] { sc->set_reload_config(true); }},
        {3, [&] { sc->set_reload_users(true); }},
        /// MergeTree operations
        {30 * has_mergeable_mt, [&] { cluster = setTableSystemStatement<SQLTable>(rg, has_mergeable_mt_func, sc->mutable_stop_merges()); }},
        {40 * has_non_mergeable_mt,
         [&] { cluster = setTableSystemStatement<SQLTable>(rg, has_non_mergeable_mt_func, sc->mutable_start_merges()); }},
        {30 * has_merge_tree, [&] { cluster = setTableSystemStatement<SQLTable>(rg, has_merge_tree_func, sc->mutable_stop_ttl_merges()); }},
        {40 * has_merge_tree,
         [&] { cluster = setTableSystemStatement<SQLTable>(rg, has_merge_tree_func, sc->mutable_start_ttl_merges()); }},
        {8 * has_merge_tree, [&] { cluster = setTableSystemStatement<SQLTable>(rg, has_merge_tree_func, sc->mutable_stop_moves()); }},
        {8 * has_merge_tree, [&] { cluster = setTableSystemStatement<SQLTable>(rg, has_merge_tree_func, sc->mutable_start_moves()); }},
        {8 * has_merge_tree,
         [&] { cluster = setTableSystemStatement<SQLTable>(rg, has_merge_tree_func, sc->mutable_wait_loading_parts()); }},
        {4 * static_cast<uint32_t>(!fc.disks.empty()), [&] { sc->set_wait_blobs_cleanup(rg.pickRandomly(fc.disks).name); }},
        {4 * static_cast<uint32_t>(!fc.disks.empty()), [&] { sc->set_restart_disk(rg.pickRandomly(fc.disks).name); }},
        {4 * has_merge_tree * static_cast<uint32_t>(supports_cloud_features),
         [&] { cluster = setTableSystemStatement<SQLTable>(rg, has_merge_tree_func, sc->mutable_stop_virtual_parts_update()); }},
        {4 * has_merge_tree * static_cast<uint32_t>(supports_cloud_features),
         [&] { cluster = setTableSystemStatement<SQLTable>(rg, has_merge_tree_func, sc->mutable_start_virtual_parts_update()); }},
        {4 * has_merge_tree * static_cast<uint32_t>(supports_cloud_features),
         [&] { cluster = setTableSystemStatement<SQLTable>(rg, has_merge_tree_func, sc->mutable_stop_reduce_blocking_parts()); }},
        {4 * has_merge_tree * static_cast<uint32_t>(supports_cloud_features),
         [&] { cluster = setTableSystemStatement<SQLTable>(rg, has_merge_tree_func, sc->mutable_start_reduce_blocking_parts()); }},
        /// Replicated MergeTree
        {8 * has_merge_tree, [&] { cluster = setTableSystemStatement<SQLTable>(rg, has_merge_tree_func, sc->mutable_stop_fetches()); }},
        {8 * has_merge_tree, [&] { cluster = setTableSystemStatement<SQLTable>(rg, has_merge_tree_func, sc->mutable_start_fetches()); }},
        {8 * has_merge_tree,
         [&] { cluster = setTableSystemStatement<SQLTable>(rg, has_merge_tree_func, sc->mutable_stop_replicated_sends()); }},
        {8 * has_merge_tree,
         [&] { cluster = setTableSystemStatement<SQLTable>(rg, has_merge_tree_func, sc->mutable_start_replicated_sends()); }},
        {8 * has_replicated_mt,
         [&]
         {
             const uint32_t nopt2 = rg.nextSmallNumber();
             SyncReplica * srep = sc->mutable_sync_replica();
             const SQLTable & t = rg.pickRandomly(filterCollection<SQLTable>(has_replicated_mt_func));
             cluster = t.getCluster();
             t.setName(srep->mutable_est(), false);
             if (nopt2 < 4)
                 srep->set_strict(true);
             else if (nopt2 < 8)
             {
                 LightweightSyncReplica * lsrep = srep->mutable_lightweight();
                 if (t.replica_counter > 0)
                     lsrep->add_replicas("r" + std::to_string(rg.randomInt<uint32_t>(0, t.replica_counter - 1)));
             }
             else
                 srep->set_pull(true);
         }},
        {8 * has_replicated_db_engine,
         [&]
         {
             const std::shared_ptr<SQLDatabase> & d
                 = rg.pickRandomly(filterCollection<std::shared_ptr<SQLDatabase>>(has_replicated_db_engine_func));
             d->setName(sc->mutable_sync_replicated_database());
             cluster = d->getCluster();
         }},
        {8 * has_replicated_mt,
         [&] { cluster = setTableSystemStatement<SQLTable>(rg, has_replicated_mt_func, sc->mutable_restart_replica()); }},
        {8 * has_replicated_mt,
         [&] { cluster = setTableSystemStatement<SQLTable>(rg, has_replicated_mt_func, sc->mutable_restore_replica()); }},
        {3, [&] { sc->set_restart_replicas(true); }},
        {3, [&] { sc->set_drop_filesystem_cache(true); }},
        {3, [&] { sc->set_load_pks(true); }},
        {8 * has_table, [&] { cluster = setTableSystemStatement<SQLTable>(rg, attached_tables, sc->mutable_load_pk()); }},
        {3, [&] { sc->set_unload_pks(true); }},
        {8 * has_table, [&] { cluster = setTableSystemStatement<SQLTable>(rg, attached_tables, sc->mutable_unload_pk()); }},
        /// Refreshable views
        {8 * has_refreshable_view,
         [&] { cluster = setTableSystemStatement<SQLView>(rg, has_refreshable_view_func, sc->mutable_refresh_view()); }},
        {3, [&] { sc->set_stop_views(true); }},
        {8 * has_refreshable_view,
         [&] { cluster = setTableSystemStatement<SQLView>(rg, has_refreshable_view_func, sc->mutable_stop_view()); }},
        {3, [&] { sc->set_start_views(true); }},
        {8 * has_refreshable_view,
         [&] { cluster = setTableSystemStatement<SQLView>(rg, has_refreshable_view_func, sc->mutable_start_view()); }},
        {3, [&] { sc->set_pause_views(true); }},
        {8 * has_refreshable_view,
         [&] { cluster = setTableSystemStatement<SQLView>(rg, has_refreshable_view_func, sc->mutable_pause_view()); }},
        {8 * has_refreshable_view,
         [&] { cluster = setTableSystemStatement<SQLView>(rg, has_refreshable_view_func, sc->mutable_cancel_view()); }},
        {8 * has_refreshable_view,
         [&] { cluster = setTableSystemStatement<SQLView>(rg, has_refreshable_view_func, sc->mutable_wait_view()); }},
        /// Background controls, shared by streaming engines and refreshable views
        {8 * has_background_target, [&] { set_background_target(sc->mutable_stop_background()); }},
        {8 * has_background_target, [&] { set_background_target(sc->mutable_start_background()); }},
        {8 * has_background_target, [&] { set_background_target(sc->mutable_pause_background()); }},
        {8 * has_background_target, [&] { set_background_target(sc->mutable_cancel_background()); }},
        {8 * has_background_target, [&] { set_background_target(sc->mutable_refresh_background()); }},
        {3, [&] { sc->set_stop_all_background(true); }},
        {3, [&] { sc->set_start_all_background(true); }},
        {3, [&] { sc->set_pause_all_background(true); }},
        {3, [&] { sc->set_cancel_all_background(true); }},
        {3, [&] { sc->set_refresh_all_background(true); }},
        {8 * has_table, [&] { cluster = setTableSystemStatement<SQLTable>(rg, attached_tables, sc->mutable_prewarm_cache()); }},
        {8 * has_time_series_table,
         [&] { cluster = setTableSystemStatement<SQLTable>(rg, has_time_series_func, sc->mutable_drop_time_series_caches()); }},
        {8 * has_table,
         [&] { cluster = setTableSystemStatement<SQLTable>(rg, attached_tables, sc->mutable_prewarm_primary_index_cache()); }},
        {8 * has_merge_tree,
         [&]
         {
             PrewarmVectorSimilarityIndexCache * pvc = sc->mutable_prewarm_vector_similarity_index_cache();
             const SQLTable & t = rg.pickRandomly(filterCollection<SQLTable>(has_merge_tree_func));
             const String dname = t.getDatabaseName();
             const String tname = t.getBaseName();

             cluster = t.getCluster();
             t.setName(pvc->mutable_est(), false);
             if (rg.nextSmallNumber() < 4 && fc.tableCountIndexes(dname, tname) > 0)
             {
                 pvc->mutable_idx()->set_value(fc.tableGetRandomIndex(rg.nextInFullRange(), dname, tname));
             }
         }},
        /// Drop caches
        {3, [&] { sc->set_drop_connections_cache(true); }},
        {3, [&] { sc->set_drop_primary_index_cache(true); }},
        {3, [&] { sc->set_drop_index_mark_cache(true); }},
        {3, [&] { sc->set_drop_index_uncompressed_cache(true); }},
        {3, [&] { sc->set_drop_mmap_cache(true); }},
        {3, [&] { sc->set_drop_page_cache(true); }},
        {3,
         [&]
         {
             sc->set_drop_schema_cache(true);
             if (rg.nextBool())
             {
                 std::uniform_int_distribution<uint32_t> storage_range(1, static_cast<uint32_t>(SystemCommand::SchemaCacheStorage_MAX));

                 sc->set_schema_cache_storage(static_cast<SystemCommand_SchemaCacheStorage>(storage_range(rg.generator)));
             }
         }},
        {3, [&] { sc->set_drop_s3_client_cache(true); }},
        {3, [&] { sc->set_flush_async_insert_queue(true); }},
        {3, [&] { sc->set_sync_filesystem_cache(true); }},
        {3, [&] { sc->set_drop_vector_similarity_index_cache(true); }},
        /// Dictionaries
        {1 * static_cast<uint32_t>(collectionHas<SQLDictionary>(attached_dictionaries)),
         [&] { cluster = setTableSystemStatement<SQLDictionary>(rg, attached_dictionaries, sc->mutable_reload_dictionary()); }},
        {1 * static_cast<uint32_t>(collectionHas<SQLDictionary>(attached_dictionaries)),
         [&] { cluster = setTableSystemStatement<SQLDictionary>(rg, attached_dictionaries, sc->mutable_unload_dictionary()); }},
        {1, [&] { sc->set_unload_dictionaries(true); }},
        /// Distributed
        {3 * has_table, [&] { cluster = setTableSystemStatement<SQLTable>(rg, attached_tables, sc->mutable_flush_distributed()); }},
        /// Object storage queue
        {3 * has_queue_table,
         [&]
         {
             auto * foq = sc->mutable_flush_object_storage_queue();
             const SQLTable & t = rg.pickRandomly(filterCollection<SQLTable>(has_queue_func));
             t.setName(foq->mutable_table(), false);
             foq->set_path(t.getTablePath(rg, this->allow_not_deterministic));
         }},
        /// FileLog
        {3 * has_filelog_table,
         [&]
         {
             ResetFileLog * rfl = sc->mutable_reset_filelog();

             cluster = setTableSystemStatement<SQLTable>(rg, has_filelog_func, rfl->mutable_table());
             if (rg.nextBool())
             {
                 /// `File` tables name their files `t<counter>` or after the table
                 rfl->set_file("t" + std::to_string(rg.randomInt<uint32_t>(0, 20)));
                 if (rg.nextBool())
                 {
                     rfl->set_offset(rg.nextBool() ? 0 : rg.randomInt<uint64_t>(0, 1000));
                 }
                 else if (rg.nextBool())
                 {
                     rfl->set_to_end(true);
                 }
             }
         }},
        {3 * has_table, [&] { cluster = setTableSystemStatement<SQLTable>(rg, attached_tables, sc->mutable_stop_distributed_sends()); }},
        {3 * has_table, [&] { cluster = setTableSystemStatement<SQLTable>(rg, attached_tables, sc->mutable_start_distributed_sends()); }},
        {3, [&] { sc->set_drop_query_condition_cache(true); }},
        /// Failpoints
        {20 * static_cast<uint32_t>(!fc.failpoints.empty()), [&] { sc->set_enable_failpoint(rg.pickRandomly(fc.failpoints)); }},
        {5 * static_cast<uint32_t>(!fc.failpoints.empty()), [&] { sc->set_disable_failpoint(rg.pickRandomly(fc.failpoints)); }},
        {2 * static_cast<uint32_t>(!fc.failpoints.empty()), [&] { sc->set_disable_all_failpoints(true); }},
        {5, [&] { sc->set_reconnect_keeper(true); }},
        /// Text index caches
        {3, [&] { sc->set_drop_text_index_tokens_cache(true); }},
        {3, [&] { sc->set_drop_text_index_header_cache(true); }},
        {3, [&] { sc->set_drop_text_index_postings_cache(true); }},
        {3, [&] { sc->set_drop_text_index_caches(true); }},
        {3, [&] { sc->set_iceberg_metadata_cache(true); }},
        {3, [&] { sc->set_reset_ddl_worker(true); }},
        {1 * static_cast<uint32_t>(!fc.failpoints.empty()), [&] { sc->set_wait_failpoint(rg.pickRandomly(fc.failpoints)); }},
        {2 * static_cast<uint32_t>(!fc.failpoints.empty()), [&] { sc->set_notify_failpoint(rg.pickRandomly(fc.failpoints)); }},
        {3,
         [&]
         {
             std::uniform_int_distribution<uint32_t> t_range(1, static_cast<uint32_t>(DeltaKernelTraceLevel_MAX));
             sc->set_reload_delta_kernel_tracing(static_cast<DeltaKernelTraceLevel>(t_range(rg.generator)));
         }},
        {8 * has_replicated_db_engine,
         [&]
         {
             const std::shared_ptr<SQLDatabase> & d
                 = rg.pickRandomly(filterCollection<std::shared_ptr<SQLDatabase>>(has_replicated_db_engine_func));
             d->setName(sc->mutable_restore_database_replica());
             cluster = d->getCluster();
         }},
        {8 * has_refreshable_view,
         [&] { cluster = setTableSystemStatement<SQLView>(rg, has_refreshable_view_func, sc->mutable_stop_replicated_view()); }},
        {8 * has_refreshable_view,
         [&] { cluster = setTableSystemStatement<SQLView>(rg, has_refreshable_view_func, sc->mutable_start_replicated_view()); }},
        {3 * static_cast<uint32_t>(!freeze_names.empty()), [&] { sc->set_unfreeze(rg.pickRandomly(freeze_names)); }},
        {3 * has_replicated_table,
         [&]
         {
             const uint32_t nopt2 = rg.nextSmallNumber();
             DropReplica * dr = sc->mutable_drop_replica();
             const SQLTable & t = rg.pickRandomly(filterCollection<SQLTable>(table_has_replicas));
             dr->set_replica("r" + std::to_string(rg.randomInt<uint32_t>(0, t.replica_counter - 1)));
             if (nopt2 < 4)
                 t.setName(dr->mutable_est(), false);
             else if (nopt2 < 7 && t.db)
                 t.db->setName(dr->mutable_database());
         }},
        {3 * has_replicated_database,
         [&]
         {
             DropDatabaseReplica * dr = sc->mutable_drop_database_replica();
             const std::shared_ptr<SQLDatabase> & d = rg.pickRandomly(filterCollection<std::shared_ptr<SQLDatabase>>(db_has_replicas));
             dr->set_replica("r" + std::to_string(rg.randomInt<uint32_t>(0, d->replica_counter - 1)));
             if (d->shard_counter > 0 && rg.nextBool())
                 dr->set_shard("s" + std::to_string(rg.randomInt<uint32_t>(0, d->shard_counter - 1)));
             if (rg.nextSmallNumber() < 4)
                 d->setName(dr->mutable_database());
         }},
        /// Replicated DDL
        {3 * static_cast<uint32_t>(supports_cloud_features), [&] { sc->set_stop_replicated_ddl_queries(true); }},
        {3 * static_cast<uint32_t>(supports_cloud_features), [&] { sc->set_start_replicated_ddl_queries(true); }},
        /// Jemalloc
        {1, [&] { sc->set_jemalloc_purge(true); }},
        {1, [&] { sc->set_jemalloc_enable_profile(true); }},
        {1, [&] { sc->set_jemalloc_disable_profile(true); }},
        {1, [&] { sc->set_jemalloc_flush_profile(true); }},
        /// Misc global
        {3, [&] { sc->set_sync_transaction_log(true); }},
        {3, [&] { sc->set_start_thread_fuzzer(true); }},
        {3, [&] { sc->set_stop_thread_fuzzer(true); }},
        {3, [&] { sc->set_drop_parquet_metadata_cache(true); }},
        {3, [&] { sc->set_drop_vortex_metadata_cache(true); }},
        {3, [&] { sc->set_drop_statistics_cache(true); }},
        {3, [&] { sc->set_drop_columns_cache(true); }},
        {3, [&] { sc->set_drop_encryption_headers_cache(true); }},
        {3, [&] { sc->set_drop_paimon_metadata_cache(true); }},
        {3, [&] { sc->set_drop_point_in_polygon_cache(true); }},
        {3, [&] { sc->set_drop_avro_schema_cache(true); }},
        {3, [&] { sc->set_drop_ai_call_result_cache(true); }},
        {3, [&] { sc->set_drop_automatic_parallel_replicas_caches(true); }},
        {3 * static_cast<uint32_t>(!fc.disks.empty()), [&] { sc->set_drop_disk_metadata_cache(rg.pickRandomly(fc.disks).name); }},
        {3 * static_cast<uint32_t>(supports_cloud_features || fc.has_distributed_cache),
         [&]
         {
             DropDistributedCache * ddc = sc->mutable_drop_distributed_cache();
             const uint32_t nopt = rg.nextSmallNumber();

             if (nopt < 3)
             {
                 ddc->set_connections(true);
             }
             else if (nopt < 6)
             {
                 /// A registered server, or a made-up one
                 const String server = rg.nextSmallNumber() < 9 ? fc.getRandomDistributedCacheServer(rg.nextInFullRange()) : "";
                 ddc->set_server_id(server.empty() ? ("server" + std::to_string(rg.nextSmallNumber())) : server);
             }
         }},
        {3 * static_cast<uint32_t>(supports_cloud_features && !freeze_names.empty()),
         [&]
         {
             UnlockSnapshot * us = sc->mutable_unlock_snapshot();

             us->set_name(rg.pickRandomly(freeze_names));
             if (!snapshots.empty() && rg.nextSmallNumber() < 4)
             {
                 us->mutable_from()->CopyFrom(rg.pickValueRandomlyFromMap(snapshots).bout);
             }
         }},
    });
    /// Set cluster option when that's the case
    setClusterClause(rg, cluster, sc->mutable_cluster());
}

void StatementGenerator::generateNextShowStatement(RandomGenerator & rg, ShowStatement * st)
{
    const uint32_t has_table = static_cast<uint32_t>(collectionHas<SQLTable>(attached_tables));
    const uint32_t has_system_table = static_cast<uint32_t>(!systemTables.empty());
    const uint32_t has_view = static_cast<uint32_t>(collectionHas<SQLView>(attached_views));
    const uint32_t has_dictionary = static_cast<uint32_t>(collectionHas<SQLDictionary>(attached_dictionaries));
    const uint32_t has_database = static_cast<uint32_t>(collectionHas<std::shared_ptr<SQLDatabase>>(attached_databases));

    rg.pickWeighted({
        {15 * has_table,
         [&]
         {
             ShowObject * so = st->mutable_object();
             const SQLTable & t = rg.pickRandomly(filterCollection<SQLTable>(attached_tables));
             so->set_is_temp(t.is_temp);
             so->set_create(rg.nextBool());
             so->set_sobject(SQLObject::TABLE);
             t.setName(so->mutable_object()->mutable_est(), false);
         }},
        {8 * has_system_table,
         [&]
         {
             ShowObject * so = st->mutable_object();
             const auto & ntable = rg.pickRandomly(systemTables);
             so->set_is_temp(rg.nextLargeNumber() < 4);
             so->set_create(rg.nextBool());
             so->set_sobject(SQLObject::TABLE);
             ntable.setName(so->mutable_object()->mutable_est());
         }},
        {15 * has_view,
         [&]
         {
             ShowObject * so = st->mutable_object();
             const SQLView & v = rg.pickRandomly(filterCollection<SQLView>(attached_views));
             so->set_create(rg.nextBool());
             so->set_sobject(SQLObject::VIEW);
             v.setName(so->mutable_object()->mutable_est(), false);
         }},
        {15 * has_dictionary,
         [&]
         {
             ShowObject * so = st->mutable_object();
             const SQLDictionary & d = rg.pickRandomly(filterCollection<SQLDictionary>(attached_dictionaries));
             so->set_create(rg.nextBool());
             so->set_sobject(SQLObject::DICTIONARY);
             d.setName(so->mutable_object()->mutable_est(), false);
         }},
        {15 * has_database,
         [&]
         {
             ShowObject * so = st->mutable_object();
             const std::shared_ptr<SQLDatabase> & d = rg.pickRandomly(filterCollection<std::shared_ptr<SQLDatabase>>(attached_databases));
             so->set_create(rg.nextBool());
             so->set_sobject(SQLObject::DATABASE);
             d->setName(so->mutable_object()->mutable_database());
         }},
        {3, [&] { st->set_databases(rg.nextBool()); }},
        {8 * has_database,
         [&]
         {
             ShowDictionaries * sd = st->mutable_dictionaries();
             const std::shared_ptr<SQLDatabase> & d = rg.pickRandomly(filterCollection<std::shared_ptr<SQLDatabase>>(attached_databases));
             d->setName(sd->mutable_database());
         }},
        {3,
         [&]
         {
             auto * const u = st->mutable_dictionaries();
             UNUSED(u);
         }},
        {8,
         [&]
         {
             ShowViews * sv = st->mutable_views();
             sv->set_full(rg.nextBool());
             sv->set_materialized(rg.nextBool());
             if (has_database && rg.nextSmallNumber() < 9)
             {
                 const std::shared_ptr<SQLDatabase> & d
                     = rg.pickRandomly(filterCollection<std::shared_ptr<SQLDatabase>>(attached_databases));
                 d->setName(sv->mutable_database());
             }
         }},
        {6 * has_table,
         [&]
         {
             ShowColumns * sc = st->mutable_columns();
             const SQLTable & t = rg.pickRandomly(filterCollection<SQLTable>(attached_tables));
             sc->set_extended(rg.nextBool());
             sc->set_full(rg.nextBool());
             t.setName(sc->mutable_est(), false);
         }},
        {3 * has_system_table,
         [&]
         {
             ShowColumns * sc = st->mutable_columns();
             sc->set_extended(rg.nextBool());
             sc->set_full(rg.nextBool());
             rg.pickRandomly(systemTables).setName(sc->mutable_est());
         }},
        {6 * has_table,
         [&]
         {
             ShowIndex * si = st->mutable_indexes();
             const SQLTable & t = rg.pickRandomly(filterCollection<SQLTable>(attached_tables));
             std::uniform_int_distribution<uint32_t> i_range(1, static_cast<uint32_t>(ShowIndex::IndexShow_MAX));
             si->set_extended(rg.nextBool());
             si->set_key(static_cast<ShowIndex_IndexShow>(i_range(rg.generator)));
             t.setName(si->mutable_est(), false);
         }},
        {3 * has_system_table,
         [&]
         {
             ShowIndex * si = st->mutable_indexes();
             std::uniform_int_distribution<uint32_t> i_range(1, static_cast<uint32_t>(ShowIndex::IndexShow_MAX));
             si->set_extended(rg.nextBool());
             si->set_key(static_cast<ShowIndex_IndexShow>(i_range(rg.generator)));
             rg.pickRandomly(systemTables).setName(si->mutable_est());
         }},
        {6 * has_table,
         [&]
         {
             const SQLTable & t = rg.pickRandomly(filterCollection<SQLTable>(attached_tables));
             t.setName(st->mutable_policies(), false);
         }},
        {3 * has_system_table, [&] { rg.pickRandomly(systemTables).setName(st->mutable_policies()); }},
        {3, [&] { st->set_processlist(rg.nextBool()); }},
        {3, [&] { st->set_grants(rg.nextBool()); }},
        {3, [&] { st->set_users(rg.nextBool()); }},
        {3, [&] { st->set_roles(rg.nextBool()); }},
        {3, [&] { st->set_profiles(rg.nextBool()); }},
        {3, [&] { st->set_quotas(rg.nextBool()); }},
        {3, [&] { st->set_quota(rg.nextBool()); }},
        {3, [&] { st->set_access(rg.nextBool()); }},
        {3 * static_cast<uint32_t>(!fc.clusters.empty()), [&] { st->mutable_cluster()->set_cluster(rg.pickRandomly(fc.clusters)); }},
        {3, [&] { st->set_clusters(rg.nextBool()); }},
        {3, [&] { st->set_settings(rg.nextBool()); }},
        {3, [&] { st->set_filesystem_caches(rg.nextBool()); }},
        {3, [&] { st->set_engines(rg.nextBool()); }},
        {3, [&] { st->set_functions(rg.nextBool()); }},
        {3, [&] { st->set_merges(rg.nextBool()); }},
    });

    if (rg.nextSmallNumber() < 3)
    {
        generateSettingValues(rg, formatSettings, st->mutable_setting_values());
    }
    if (rg.nextMediumNumber() < 6)
    {
        /// Most of them return a `name` column
        SQLRelation rel("");

        rel.cols.emplace_back(SQLRelationCol("", {"name"}));
        addResultFilter(rg, std::move(rel), st->mutable_setting_values());
    }
}

std::optional<String> StatementGenerator::backupOrRestoreObject(BackupRestoreObject * bro, const SQLObject obj, const SQLBase & b)
{
    bro->set_is_temp(b.is_temp);
    bro->set_sobject(obj);
    return b.getCluster();
}

static void backupOrRestoreSystemTable(BackupRestoreObject * bro, const String & nschema, const String & ntable)
{
    ExprSchemaTable * est = bro->mutable_object()->mutable_est();

    bro->set_sobject(SQLObject::TABLE);
    est->mutable_database()->set_value(nschema);
    est->mutable_table()->set_value(ntable);
}

static std::optional<String> backupOrRestoreDatabase(BackupRestoreObject * bro, const std::shared_ptr<SQLDatabase> & d)
{
    bro->set_sobject(SQLObject::DATABASE);
    d->setName(bro->mutable_object()->mutable_database());
    return d->getCluster();
}

void StatementGenerator::setBackupOut(RandomGenerator & rg, BackupOut * bout)
{
    const uint32_t out_to_disk = 10 * static_cast<uint32_t>(!fc.disks.empty());
    const uint32_t out_to_file = 10;
    const uint32_t out_to_s3 = 10 * static_cast<uint32_t>(connections.hasMinIOConnection());
    const uint32_t out_to_azure = 10 * static_cast<uint32_t>(connections.hasAzuriteConnection());
    const uint32_t out_to_memory = 5;
    const uint32_t out_to_null = 3;
    String backup_file = "backup";
    BackupOut_BackupOutput outf = BackupOut_BackupOutput_Null;

    /// Set backup file
    bout->set_backup_number(backup_counter);
    ++backup_counter;
    backup_file += std::to_string(bout->backup_number());
    if (rg.nextSmallNumber() < 8)
    {
        static const DB::Strings backupFormats = {"tar", "zip", "zipx", "tzst", "tgz"};
        const String & nsuffix = rg.pickRandomly(backupFormats);

        bout->set_is_archive(true);
        backup_file += ".";
        backup_file += nsuffix;
        if (nsuffix == "tar" && rg.nextBool())
        {
            static const DB::Strings tarSuffixes = {"gz", "bz2", "lzma", "zst", "xz"};

            backup_file += ".";
            backup_file += rg.pickRandomly(tarSuffixes);
        }
    }
    rg.pickWeighted(
        {{out_to_disk,
          [&]
          {
              outf = BackupOut_BackupOutput_Disk;
              bout->add_out_params()->set_svalue(rg.pickRandomly(fc.disks).name);
              bout->add_out_params()->set_svalue(std::move(backup_file));
          }},
         {out_to_file,
          [&]
          {
              outf = BackupOut_BackupOutput_File;
              bout->add_out_params()->set_svalue((fc.server_file_path / std::move(backup_file)).generic_string());
          }},
         {out_to_s3,
          [&]
          {
              outf = BackupOut_BackupOutput_S3;
              connections.setBackupDetails(IntegrationCall::MinIO, backup_file, bout);
          }},
         {out_to_azure,
          [&]
          {
              outf = BackupOut_BackupOutput_AzureBlobStorage;
              connections.setBackupDetails(IntegrationCall::Azurite, backup_file, bout);
          }},
         {out_to_memory,
          [&]
          {
              outf = BackupOut_BackupOutput_Memory;
              bout->add_out_params()->set_svalue(std::move(backup_file));
          }},
         {out_to_null, [&] { outf = BackupOut_BackupOutput_Null; }}});
    bout->set_out(outf);
}

/// Small files stored together in packs. Rejected for an archive, ON CLUSTER and BACKUP FROM SNAPSHOT, and with these
/// two settings, so call it after the random settings are set. A pack must be able to hold the largest packed file.
void StatementGenerator::maybeUsePackedBackup(RandomGenerator & rg, BackupRestore * br)
{
    if (!br->out().is_archive() && !br->has_from_snapshot() && !br->cluster().has_cluster() && rg.nextBool())
    {
        static const std::vector<uint64_t> pack_sizes = {1, 1024, 65536, 1048576, 33554432};
        const uint64_t pack_size = rg.pickRandomly(pack_sizes);
        SettingValues * svs = br->mutable_setting_values();

        appendSetting(svs, "backup_use_packed_format", "1");
        appendSetting(svs, "backup_pack_size", std::to_string(pack_size));
        appendSetting(svs, "backup_pack_min_size", std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.4, 0, pack_size)));
        appendSetting(svs, "deduplicate_files", "1");
        appendSetting(svs, "experimental_lightweight_snapshot", "0");
    }
}

void StatementGenerator::generateNextBackup(RandomGenerator & rg, BackupRestore * br)
{
    const uint32_t backup_table = 10 * static_cast<uint32_t>(collectionHas<SQLTable>(attached_tables));
    const uint32_t backup_system_table = 3 * static_cast<uint32_t>(!systemTables.empty());
    const uint32_t backup_view = 10 * static_cast<uint32_t>(collectionHas<SQLView>(attached_views));
    const uint32_t backup_dictionary = 10 * static_cast<uint32_t>(collectionHas<SQLDictionary>(attached_dictionaries));
    const uint32_t backup_database = 10 * static_cast<uint32_t>(collectionHas<std::shared_ptr<SQLDatabase>>(attached_databases));
    const uint32_t everything = 1;
    BackupRestoreElement * bre = br->mutable_backup_element();
    std::optional<String> cluster;

    /// Names `b` as the single object of the element
    const auto set_object = [&](const SQLBase & b, const SQLObject obj)
    {
        BackupRestoreObject * bro = bre->mutable_bobject();

        b.setName(bro->mutable_object()->mutable_est(), false);
        cluster = backupOrRestoreObject(bro, obj, b);
        return bro;
    };

    br->set_command(BackupRestore_BackupCommand_BACKUP);
    rg.pickWeighted(
        {{backup_table,
          [&]
          {
              const SQLTable & t = rg.pickRandomly(filterCollection<SQLTable>(attached_tables));
              const String dname = t.getDatabaseName();
              const String tname = t.getBaseName();
              const bool table_has_partitions = t.isMergeTreeFamily(true) && fc.tableHasPartitions(false, dname, tname);
              BackupRestoreObject * bro = set_object(t, SQLObject::TABLE);

              if (table_has_partitions && rg.nextSmallNumber() < 4)
              {
                  bro->add_partitions()->set_partition_id(
                      fc.tableGetRandomPartitionOrPart(rg.nextInFullRange(), false, true, dname, tname));
              }
          }},
         {backup_system_table,
          [&]
          {
              const auto & ntable = rg.pickRandomly(systemTables);

              backupOrRestoreSystemTable(bre->mutable_bobject(), ntable.schema_name, ntable.table_name);
          }},
         {backup_view, [&] { set_object(rg.pickRandomly(filterCollection<SQLView>(attached_views)).get(), SQLObject::VIEW); }},
         {backup_dictionary,
          [&] { set_object(rg.pickRandomly(filterCollection<SQLDictionary>(attached_dictionaries)).get(), SQLObject::DICTIONARY); }},
         {backup_database,
          [&]
          {
              cluster = backupOrRestoreDatabase(
                  bre->mutable_bobject(), rg.pickRandomly(filterCollection<std::shared_ptr<SQLDatabase>>(attached_databases)));
          }},
         {everything, [&] { bre->set_all(true); }}});
    if (rg.nextSmallNumber() < 3)
    {
        /// EXCEPT DATA FROM TABLE[S]: back up table definitions without their rows
        if (bre->has_bobject() && bre->bobject().sobject() != SQLObject::DATABASE)
        {
            /// A single-object element can only name its own object
            bre->add_except_data_tables()->CopyFrom(bre->bobject().object().est());
        }
        else
        {
            /// A DATABASE element can name its own tables, ALL can name any
            const std::optional<String> dname
                = bre->has_bobject() ? std::make_optional(bre->bobject().object().database().value()) : std::nullopt;
            const auto in_scope = [&](const SQLTable & t) { return t.isAttached() && (!dname || t.getDatabaseName() == dname.value()); };

            if (collectionHas<SQLTable>(in_scope))
            {
                const uint32_t ntables = rg.randomInt<uint32_t>(1, 3);

                for (uint32_t i = 0; i < ntables; i++)
                {
                    rg.pickRandomly(filterCollection<SQLTable>(in_scope)).get().setName(bre->add_except_data_tables(), rg.nextBool());
                }
            }
        }
        bre->set_except_data_plural(rg.nextBool());
    }
    setClusterClause(rg, cluster, br->mutable_cluster());
    setBackupOut(rg, br->mutable_out());

    if (rg.nextBool())
    {
        /// Most of the times, use formats that can be read later
        br->set_format(fc.pickFormat(rg, rg.nextMediumNumber() < 91 ? fc.in_out_formats : fc.out_formats));
    }
}

void StatementGenerator::generateNextRestore(RandomGenerator & rg, BackupRestore * br)
{
    const CatalogBackup & backup = rg.pickValueRandomlyFromMap(backups);
    BackupRestoreElement * bre = br->mutable_backup_element();
    std::optional<String> cluster;

    /// Names `b` as the single object of the element
    const auto set_object = [&](const SQLBase & b, const SQLObject obj)
    {
        BackupRestoreObject * bro = bre->mutable_bobject();

        b.setName(bro->mutable_object()->mutable_est(), false);
        cluster = backupOrRestoreObject(bro, obj, b);
        return bro;
    };

    br->set_command(BackupRestore_BackupCommand_RESTORE);
    if (backup.everything)
    {
        bre->set_all(true);
    }
    else
    {
        const uint32_t restore_table = 10 * static_cast<uint32_t>(!backup.tables.empty());
        const uint32_t restore_system_table
            = 3 * static_cast<uint32_t>(backup.system_table_schema.has_value() && backup.system_table_name.has_value());
        const uint32_t restore_view = 10 * static_cast<uint32_t>(!backup.views.empty());
        const uint32_t restore_dictionary = 10 * static_cast<uint32_t>(!backup.dictionaries.empty());
        const uint32_t restore_database = 10 * static_cast<uint32_t>(!backup.databases.empty());

        rg.pickWeighted(
            {{restore_table,
              [&]
              {
                  BackupRestoreObject * bro = set_object(rg.pickValueRandomlyFromMap(backup.tables), SQLObject::TABLE);

                  if (backup.partition_id.has_value() && rg.nextSmallNumber() < 4)
                  {
                      bro->add_partitions()->set_partition_id(backup.partition_id.value());
                  }
              }},
             {restore_system_table,
              [&]
              {
                  backupOrRestoreSystemTable(bre->mutable_bobject(), backup.system_table_schema.value(), backup.system_table_name.value());
              }},
             {restore_view, [&] { set_object(rg.pickValueRandomlyFromMap(backup.views), SQLObject::VIEW); }},
             {restore_dictionary, [&] { set_object(rg.pickValueRandomlyFromMap(backup.dictionaries), SQLObject::DICTIONARY); }},
             {restore_database,
              [&] { cluster = backupOrRestoreDatabase(bre->mutable_bobject(), rg.pickValueRandomlyFromMap(backup.databases)); }}});
    }
    /// No EXCEPT DATA FROM TABLE[S] here: it is BACKUP only, RESTORE rejects it with BAD_ARGUMENTS
    setClusterClause(rg, cluster, br->mutable_cluster());
    br->mutable_out()->CopyFrom(backup.bout);
    if (backup.out_format.has_value())
    {
        const std::optional<String> read_back = fc.formatToRead(backup.out_format.value());

        br->set_format(read_back.has_value() && rg.nextBool() ? read_back.value() : rg.pickRandomly(fc.in_formats));
    }
}

void StatementGenerator::generateNextBackupOrRestore(RandomGenerator & rg, BackupRestore * br)
{
    const bool from_snapshot = !snapshots.empty() && rg.nextSmallNumber() < 4;
    const bool isBackup = from_snapshot || backups.empty() || rg.nextBool();

    if (from_snapshot)
    {
        br->set_command(BackupRestore_BackupCommand_BACKUP);
        br->mutable_from_snapshot()->CopyFrom(rg.pickValueRandomlyFromMap(snapshots).bout);
        setBackupOut(rg, br->mutable_out());
    }
    else if (isBackup)
    {
        generateNextBackup(rg, br);
    }
    else
    {
        generateNextRestore(rg, br);
    }
    if (rg.nextSmallNumber() < 4)
    {
        generateSettingValues(rg, isBackup ? backupSettings : restoreSettings, br->mutable_setting_values());
    }
    if (isBackup)
    {
        maybeUsePackedBackup(rg, br);
    }
    if (!from_snapshot && isBackup && !backups.empty() && rg.nextBool())
    {
        /// Do an incremental backup
        String info;
        SettingValues * vals = br->mutable_setting_values();
        SetValue * sv = vals->has_set_value() ? vals->add_other_values() : vals->mutable_set_value();
        const CatalogBackup & backup = rg.pickValueRandomlyFromMap(backups);

        sv->set_property("base_backup");
        BackupOutToString(info, backup.bout);
        sv->set_value(std::move(info));
    }
    if (rg.nextSmallNumber() < 4)
    {
        br->set_sync(rg.nextSmallNumber() < 7 ? BackupRestore_SyncOrAsync_ASYNC : BackupRestore_SyncOrAsync_SYNC);
    }
    if (rg.nextSmallNumber() < 4)
    {
        generateSettingValues(rg, formatSettings, br->mutable_setting_values());
    }
}

void StatementGenerator::generateNextSnapshot(RandomGenerator & rg, SnapshotQuery * sq)
{
    const bool has_tables = collectionHas<SQLTable>(attached_tables);
    const bool use_all = !has_tables || rg.nextSmallNumber() < 3;
    BackupRestoreElement * bre = sq->mutable_element();

    if (use_all)
    {
        bre->set_all(true);
    }
    else
    {
        BackupRestoreObject * bro = bre->mutable_bobject();
        const SQLTable & t = rg.pickRandomly(filterCollection<SQLTable>(attached_tables));

        t.setName(bro->mutable_object()->mutable_est(), false);
        bro->set_sobject(SQLObject::TABLE);
    }
    setBackupOut(rg, sq->mutable_out());
}

void StatementGenerator::generateNextRename(RandomGenerator & rg, Rename * ren)
{
    SQLObjectName * oldn = ren->mutable_old_object();
    SQLObjectName * newn = ren->mutable_new_object();
    const bool has_database = collectionHas<std::shared_ptr<SQLDatabase>>(attached_databases);
    const uint32_t rename_table = 10 * static_cast<uint32_t>(collectionHas<SQLTable>(exchange_table_lambda));
    const uint32_t rename_view = 10 * static_cast<uint32_t>(collectionHas<SQLView>(attached_views));
    const uint32_t rename_dictionary = 10 * static_cast<uint32_t>(collectionHas<SQLDictionary>(attached_dictionaries));
    const uint32_t rename_database = 10 * static_cast<uint32_t>(has_database);
    std::optional<String> cluster;
    std::shared_ptr<SQLDatabase> object_db;

    rg.pickWeighted(
        {{rename_table,
          [&]
          {
              const SQLTable & t = pickNamedObject<SQLTable>(*this, rg, exchange_table_lambda, ren, oldn, cluster, true);

              object_db = t.db;
              SQLTable::setName(newn->mutable_est(), rg.nextIdentifier("t", this->table_counter, fc.allow_nasty_identifiers), true, t.db);
              ++this->table_counter;
          }},
         {rename_view,
          [&]
          {
              const SQLView & v = pickNamedObject<SQLView>(*this, rg, attached_views, ren, oldn, cluster, true);

              object_db = v.db;
              SQLView::setName(newn->mutable_est(), rg.nextIdentifier("v", this->table_counter, fc.allow_nasty_identifiers), true, v.db);
              ++this->table_counter;
          }},
         {rename_dictionary,
          [&]
          {
              const SQLDictionary & d = pickNamedObject<SQLDictionary>(*this, rg, attached_dictionaries, ren, oldn, cluster, true);

              object_db = d.db;
              SQLDictionary::setName(
                  newn->mutable_est(), rg.nextIdentifier("d", this->table_counter, fc.allow_nasty_identifiers), true, d.db);
              ++this->table_counter;
          }},
         {rename_database,
          [&]
          {
              pickNamedObject<std::shared_ptr<SQLDatabase>>(*this, rg, attached_databases, ren, oldn, cluster);
              SQLDatabase::setName(newn->mutable_database(), rg.nextIdentifier("d", this->database_counter, fc.allow_nasty_identifiers));
              ++this->database_counter;
          }}});
    if (newn->has_est() && rg.nextBool())
    {
        /// Change database
        SQLIdentifier * db = newn->mutable_est()->mutable_database();

        if (!has_database || rg.nextSmallNumber() < 4)
        {
            db->set_value("default");
        }
        else
        {
            const std::shared_ptr<SQLDatabase> & d = rg.pickRandomly(filterCollection<std::shared_ptr<SQLDatabase>>(attached_databases));

            d->setName(db);
        }
    }
    setClusterClause(rg, cluster, ren->mutable_cluster());
    setDatabaseClusterClause(rg, object_db, ren->mutable_cluster());
    if (rg.nextSmallNumber() < 3)
    {
        generateSettingValues(rg, formatSettings, ren->mutable_setting_values());
    }
}

void StatementGenerator::generateNextKill(RandomGenerator & rg, Kill * kil)
{
    BinaryExpr * bexpr = kil->mutable_where()->mutable_expr()->mutable_expr()->mutable_comp_expr()->mutable_binary_expr();

    bexpr->set_op(BinaryOperator::BINOP_EQ);
    if (rg.nextSmallNumber() < 4)
    {
        /// Roll back every running transaction, the session's own too, or look up an unknown one
        const bool running = rg.nextBool();

        bexpr->mutable_lhs()->mutable_comp_expr()->mutable_expr_stc()->mutable_col()->mutable_path()->mutable_col()->set_column(
            running ? "state" : "tid_hash");
        if (running)
        {
            bexpr->mutable_rhs()->mutable_lit_val()->set_string_lit("RUNNING");
        }
        else
        {
            bexpr->mutable_rhs()->mutable_lit_val()->mutable_int_lit()->set_uint_lit(rg.nextRandomUInt64());
        }
        kil->set_command(Kill_KillEnum_TRANSACTION);
    }
    else
    {
        bexpr->mutable_lhs()->mutable_comp_expr()->mutable_expr_stc()->mutable_col()->mutable_path()->mutable_col()->set_column(
            "mutation_id");
        bexpr->mutable_rhs()->mutable_lit_val()->set_string_lit(fc.getRandomMutation(rg.nextInFullRange()));
        kil->set_command(Kill_KillEnum_MUTATION);
    }
    if (rg.nextSmallNumber() < 3)
    {
        std::uniform_int_distribution<uint32_t> opt_range(1, static_cast<uint32_t>(Kill::KillOption_MAX));

        kil->set_option(static_cast<Kill_KillOption>(opt_range(rg.generator)));
    }
    if (!fc.clusters.empty() && rg.nextSmallNumber() < 4)
    {
        setClusterClause(rg, std::nullopt, kil->mutable_cluster(), true);
    }
    if (rg.nextSmallNumber() < 3)
    {
        generateSettingValues(rg, formatSettings, kil->mutable_setting_values());
    }
    if (rg.nextMediumNumber() < 6)
    {
        SQLRelation rel("");

        rel.cols.emplace_back(SQLRelationCol("", {kil->command() == Kill_KillEnum_MUTATION ? "mutation_id" : "tid_hash"}));
        addResultFilter(rg, std::move(rel), kil->mutable_setting_values());
    }
}

void StatementGenerator::generateNextQuery(RandomGenerator & rg, const bool in_parallel, SQLQueryInner * sq)
{
    const bool has_databases = collectionHas<std::shared_ptr<SQLDatabase>>(attached_databases);
    const bool has_tables = collectionHas<SQLTable>(attached_tables);
    const bool has_mergeable_mt = collectionHas<SQLTable>(has_mergeable_tables);
    const bool has_views = collectionHas<SQLView>(attached_views);
    const bool has_dictionaries = collectionHas<SQLDictionary>(attached_dictionaries);

    SQLMask[static_cast<size_t>(SQLOp::CreateTable)] = static_cast<uint32_t>(tables.size()) < this->fc.max_tables;
    SQLMask[static_cast<size_t>(SQLOp::CreateView)] = static_cast<uint32_t>(views.size()) < this->fc.max_views;
    SQLMask[static_cast<size_t>(SQLOp::Drop)] = !in_parallel
        && (collectionCount<SQLTable>(attached_tables) > 3 || collectionCount<SQLView>(attached_views) > 3
            || collectionCount<SQLDictionary>(attached_dictionaries) > 3
            || collectionCount<std::shared_ptr<SQLDatabase>>(attached_databases) > 3 || functions.size() > 3 || policies.size() > 3
            || totalHypotheticalIndexes() > 0 || totalHypotheticalProjections() > 0);
    SQLMask[static_cast<size_t>(SQLOp::Insert)] = has_tables;
    SQLMask[static_cast<size_t>(SQLOp::LightDelete)] = has_mergeable_mt;
    SQLMask[static_cast<size_t>(SQLOp::Truncate)] = has_databases || has_tables;
    SQLMask[static_cast<size_t>(SQLOp::OptimizeTable)] = has_tables;
    SQLMask[static_cast<size_t>(SQLOp::CheckTable)] = has_databases || has_tables;
    SQLMask[static_cast<size_t>(SQLOp::DescTable)] = !in_parallel;
    SQLMask[static_cast<size_t>(SQLOp::Exchange)] = this->fc.enable_renames && !in_parallel
        && (collectionCount<SQLTable>(exchange_table_lambda) > 1 || collectionCount<SQLView>(attached_views) > 1
            || collectionCount<SQLDictionary>(attached_dictionaries) > 1);
    SQLMask[static_cast<size_t>(SQLOp::Alter)] = has_tables || has_views || has_databases;
    /// SQLMask[static_cast<size_t>(SQLOp::SetValues)] = true;
    SQLMask[static_cast<size_t>(SQLOp::Attach)] = !in_parallel
        && (collectionHas<SQLTable>(detached_tables) || collectionHas<SQLView>(detached_views)
            || collectionHas<SQLDictionary>(detached_dictionaries) || collectionHas<std::shared_ptr<SQLDatabase>>(detached_databases));
    SQLMask[static_cast<size_t>(SQLOp::Detach)] = !in_parallel
        && (collectionCount<SQLTable>(attached_tables) > 3 || collectionCount<SQLView>(attached_views) > 3
            || collectionCount<SQLDictionary>(attached_dictionaries) > 3
            || collectionCount<std::shared_ptr<SQLDatabase>>(attached_databases) > 3);
    SQLMask[static_cast<size_t>(SQLOp::CreateDatabase)] = static_cast<uint32_t>(databases.size()) < this->fc.max_databases;
    SQLMask[static_cast<size_t>(SQLOp::CreateFunction)] = static_cast<uint32_t>(functions.size()) < this->fc.max_functions;
    /// SQLMask[static_cast<size_t>(SQLOp::SystemStmt)] = true;
    SQLMask[static_cast<size_t>(SQLOp::BackupOrRestore)] = this->fc.enable_backups;
    SQLMask[static_cast<size_t>(SQLOp::SnapshotQuery)] = this->fc.enable_backups;
    SQLMask[static_cast<size_t>(SQLOp::CreateDictionary)] = static_cast<uint32_t>(dictionaries.size()) < this->fc.max_dictionaries;
    SQLMask[static_cast<size_t>(SQLOp::Rename)] = this->fc.enable_renames && !in_parallel
        && (collectionHas<SQLTable>(exchange_table_lambda) || has_views || has_dictionaries || has_databases);
    SQLMask[static_cast<size_t>(SQLOp::LightUpdate)] = has_mergeable_mt;
    SQLMask[static_cast<size_t>(SQLOp::SelectQuery)] = !in_parallel;
    /// SQLMask[static_cast<size_t>(SQLOp::Kill)] = true;
    SQLMask[static_cast<size_t>(SQLOp::ShowStatement)] = !in_parallel;
    SQLMask[static_cast<size_t>(SQLOp::CreatePolicy)]
        = !in_parallel && static_cast<uint32_t>(policies.size()) < this->fc.max_policies && collectionHas<SQLTable>(attached_tables);
    SQLMask[static_cast<size_t>(SQLOp::CreateHypotheticalIndex)] = totalHypotheticalIndexes() < this->fc.max_hypothetical_indexes
        && collectionHas<SQLTable>(attached_tables_for_create_hypotheticals);
    SQLMask[static_cast<size_t>(SQLOp::CreateHypotheticalProjection)]
        = totalHypotheticalProjections() < this->fc.max_hypothetical_projections
        && collectionHas<SQLTable>(attached_tables_for_create_hypotheticals);
    SQLGen.setEnabled(SQLMask);

    switch (static_cast<SQLOp>(SQLGen.nextOp())) /// drifts over time
    {
        case SQLOp::CreateTable: generateNextCreateTable(rg, in_parallel, sq->mutable_create_table()); break;
        case SQLOp::CreateView: generateNextCreateView(rg, sq->mutable_create_view()); break;
        case SQLOp::Drop: generateNextDrop(rg, sq->mutable_drop()); break;
        case SQLOp::Insert: generateNextInsert(rg, in_parallel, sq->mutable_insert()); break;
        case SQLOp::LightDelete: generateNextUpdateOrDelete<LightDelete>(rg, sq->mutable_del()); break;
        case SQLOp::Truncate: generateNextTruncate(rg, sq->mutable_trunc()); break;
        case SQLOp::OptimizeTable: generateNextOptimizeTable(rg, sq->mutable_opt()); break;
        case SQLOp::CheckTable: generateNextCheckTable(rg, sq->mutable_check()); break;
        case SQLOp::DescTable: generateNextDescTable(rg, sq->mutable_desc()); break;
        case SQLOp::Exchange: generateNextExchange(rg, sq->mutable_exchange()); break;
        case SQLOp::Alter: generateAlter(rg, in_parallel, sq->mutable_alter()); break;
        case SQLOp::SetValues:
            generateSettingValues(rg, fc.allow_query_oracles ? serverSettings : formatSettings, sq->mutable_setting_values());
            break;
        case SQLOp::Attach: generateAttach(rg, sq->mutable_attach()); break;
        case SQLOp::Detach: generateDetach(rg, sq->mutable_detach()); break;
        case SQLOp::CreateDatabase: generateNextCreateDatabase(rg, sq->mutable_create_database()); break;
        case SQLOp::CreateFunction: generateNextCreateFunction(rg, sq->mutable_create_function()); break;
        case SQLOp::SystemStmt: generateNextSystemStatement(rg, true, sq->mutable_system_cmd()); break;
        case SQLOp::BackupOrRestore: generateNextBackupOrRestore(rg, sq->mutable_backup_restore()); break;
        case SQLOp::CreateDictionary: generateNextCreateDictionary(rg, sq->mutable_create_dictionary()); break;
        case SQLOp::Rename: generateNextRename(rg, sq->mutable_rename()); break;
        case SQLOp::LightUpdate: generateNextUpdateOrDelete<LightUpdate>(rg, sq->mutable_upt()); break;
        case SQLOp::SelectQuery: generateTopSelect(rg, false, std::numeric_limits<uint32_t>::max(), sq->mutable_select()); break;
        case SQLOp::Kill: generateNextKill(rg, sq->mutable_kill()); break;
        case SQLOp::ShowStatement: generateNextShowStatement(rg, sq->mutable_show()); break;
        case SQLOp::CreatePolicy:
            generateNextCreatePolicy(rg, !supports_cloud_features || rg.nextBool(), sq->mutable_create_policy());
            break;
        case SQLOp::SnapshotQuery: generateNextSnapshot(rg, sq->mutable_snapshot_query()); break;
        case SQLOp::CreateHypotheticalIndex: generateNextCreateHypotheticalIndex(rg, sq->mutable_create_hypo_index()); break;
        case SQLOp::CreateHypotheticalProjection:
            generateNextCreateHypotheticalProjection(rg, sq->mutable_create_hypo_projection());
            break;
    }
}

struct ExplainOptValues
{
    const ExplainOption_ExplainOpt opt;
    const std::function<uint32_t(RandomGenerator &)> random_func;

    ExplainOptValues(const ExplainOption_ExplainOpt & e, const std::function<uint32_t(RandomGenerator &)> & rf)
        : opt(e)
        , random_func(rf)
    {
    }
};

static const std::function<uint32_t(RandomGenerator &)> trueOrFalseInt = [](RandomGenerator & rg) { return rg.nextBool() ? 1 : 0; };

/// Row budgets of EXPLAIN WHATIF: 0 is no limit, small ones make the estimates sample granules
static uint32_t whatIfScanBudget(RandomGenerator & rg)
{
    if (rg.nextSmallNumber() < 3)
        return 0;
    return rg.nextBool() ? rg.randomInt<uint32_t>(1, 100) : rg.randomInt<uint32_t>(1, 100000);
}

static const std::vector<ExplainOptValues> explainSettings{
    ExplainOptValues(ExplainOption_ExplainOpt::ExplainOption_ExplainOpt_graph, trueOrFalseInt),
    ExplainOptValues(ExplainOption_ExplainOpt::ExplainOption_ExplainOpt_optimize, trueOrFalseInt),
    ExplainOptValues(ExplainOption_ExplainOpt::ExplainOption_ExplainOpt_oneline, trueOrFalseInt),
    ExplainOptValues(ExplainOption_ExplainOpt::ExplainOption_ExplainOpt_dump_ast, trueOrFalseInt),
    ExplainOptValues(ExplainOption_ExplainOpt::ExplainOption_ExplainOpt_dump_passes, trueOrFalseInt),
    ExplainOptValues(ExplainOption_ExplainOpt::ExplainOption_ExplainOpt_dump_tree, trueOrFalseInt),
    ExplainOptValues(ExplainOption_ExplainOpt::ExplainOption_ExplainOpt_run_passes, trueOrFalseInt),
    ExplainOptValues(
        ExplainOption_ExplainOpt::ExplainOption_ExplainOpt_passes, [](RandomGenerator & rg) { return rg.randomInt<uint32_t>(0, 32); }),
    ExplainOptValues(ExplainOption_ExplainOpt::ExplainOption_ExplainOpt_distributed, trueOrFalseInt),
    ExplainOptValues(ExplainOption_ExplainOpt::ExplainOption_ExplainOpt_sorting, trueOrFalseInt),
    ExplainOptValues(ExplainOption_ExplainOpt::ExplainOption_ExplainOpt_json, trueOrFalseInt),
    ExplainOptValues(ExplainOption_ExplainOpt::ExplainOption_ExplainOpt_description, trueOrFalseInt),
    ExplainOptValues(ExplainOption_ExplainOpt::ExplainOption_ExplainOpt_indexes, trueOrFalseInt),
    ExplainOptValues(ExplainOption_ExplainOpt::ExplainOption_ExplainOpt_keep_logical_steps, trueOrFalseInt),
    ExplainOptValues(ExplainOption_ExplainOpt::ExplainOption_ExplainOpt_actions, trueOrFalseInt),
    ExplainOptValues(ExplainOption_ExplainOpt::ExplainOption_ExplainOpt_header, trueOrFalseInt),
    ExplainOptValues(ExplainOption_ExplainOpt::ExplainOption_ExplainOpt_compact, trueOrFalseInt),
    ExplainOptValues(ExplainOption_ExplainOpt::ExplainOption_ExplainOpt_run_query_tree_passes, trueOrFalseInt),
    ExplainOptValues(
        ExplainOption_ExplainOpt::ExplainOption_ExplainOpt_query_tree_passes,
        [](RandomGenerator & rg) { return rg.randomInt<uint32_t>(0, 32); }),
    ExplainOptValues(ExplainOption_ExplainOpt::ExplainOption_ExplainOpt_projections, trueOrFalseInt),
    ExplainOptValues(ExplainOption_ExplainOpt::ExplainOption_ExplainOpt_input_headers, trueOrFalseInt),
    ExplainOptValues(ExplainOption_ExplainOpt::ExplainOption_ExplainOpt_column_structure, trueOrFalseInt),
    ExplainOptValues(ExplainOption_ExplainOpt::ExplainOption_ExplainOpt_pretty, trueOrFalseInt),
    ExplainOptValues(ExplainOption_ExplainOpt::ExplainOption_ExplainOpt_empirical, trueOrFalseInt),
    ExplainOptValues(ExplainOption_ExplainOpt::ExplainOption_ExplainOpt_compact_repeated_processor_chains, trueOrFalseInt),
    ExplainOptValues(ExplainOption_ExplainOpt::ExplainOption_ExplainOpt_processors, trueOrFalseInt),
    ExplainOptValues(ExplainOption_ExplainOpt::ExplainOption_ExplainOpt_single_record, trueOrFalseInt),
    ExplainOptValues(ExplainOption_ExplainOpt::ExplainOption_ExplainOpt_fragments, trueOrFalseInt),
    ExplainOptValues(ExplainOption_ExplainOpt::ExplainOption_ExplainOpt_projection_scan_budget_rows, whatIfScanBudget),
    ExplainOptValues(ExplainOption_ExplainOpt::ExplainOption_ExplainOpt_index_scan_budget_rows, whatIfScanBudget),
    ExplainOptValues(ExplainOption_ExplainOpt::ExplainOption_ExplainOpt_matches, trueOrFalseInt),
    ExplainOptValues(ExplainOption_ExplainOpt::ExplainOption_ExplainOpt_time, trueOrFalseInt),
    ExplainOptValues(ExplainOption_ExplainOpt::ExplainOption_ExplainOpt_estimates, trueOrFalseInt)};

void StatementGenerator::generateNextCreateHypotheticalIndex(RandomGenerator & rg, CreateHypotheticalIndex * hi)
{
    /// The drop counterparts are generated by `generateNextDrop`
    SQLTable & t = rg.pickRandomly(filterCollection<SQLTable>(attached_tables_for_create_hypotheticals));
    IndexDef * idef = hi->mutable_create_def();

    addTableIndex(rg, t, IndexUsage::HypotheticalIndex, idef);
    hi->set_if_not_exists(rg.nextSmallNumber() < 4);
    t.setName(hi->mutable_est(), false);
}

void StatementGenerator::generateNextCreateHypotheticalProjection(RandomGenerator & rg, CreateHypotheticalProjection * hp)
{
    /// The drop counterparts are generated by `generateNextDrop`
    SQLTable & t = rg.pickRandomly(filterCollection<SQLTable>(attached_tables_for_create_hypotheticals));
    ProjectionDef * pdef = hp->mutable_create_def();

    addTableProjection(rg, t, ProjectionUsage::HypotheticalProjection, pdef);
    hp->set_if_not_exists(rg.nextSmallNumber() < 4);
    t.setName(hp->mutable_est(), false);
}

void StatementGenerator::generateNextExplain(RandomGenerator & rg, bool in_parallel, ExplainQuery * eq)
{
    std::optional<ExplainQuery_ExplainValues> val;

    eq->set_is_explain(true);
    if (rg.nextSmallNumber() < 9)
    {
        std::uniform_int_distribution<uint32_t> exp_range(1, static_cast<uint32_t>(ExplainQuery::ExplainValues_MAX));

        val = std::optional<ExplainQuery_ExplainValues>(static_cast<ExplainQuery_ExplainValues>(exp_range(rg.generator)));
        eq->set_expl(val.value());
    }
    if (rg.nextBool())
    {
        chassert(this->ids.empty());
        /// Without a kind, EXPLAIN is EXPLAIN PLAN
        switch (val.value_or(ExplainQuery_ExplainValues::ExplainQuery_ExplainValues_PLAN))
        {
            case ExplainQuery_ExplainValues::ExplainQuery_ExplainValues_AST: this->ids.insert(this->ids.end(), {0, 1}); break;
            case ExplainQuery_ExplainValues::ExplainQuery_ExplainValues_SYNTAX:
                this->ids.insert(this->ids.end(), {2, 17, 18, 26});
                break;
            case ExplainQuery_ExplainValues::ExplainQuery_ExplainValues_QUERY_TREE:
                this->ids.insert(this->ids.end(), {3, 4, 5, 6, 7});
                break;
            case ExplainQuery_ExplainValues::ExplainQuery_ExplainValues_PLAN:
                this->ids.insert(this->ids.end(), {1, 8, 9, 10, 11, 12, 13, 14, 15, 16, 19, 20, 21, 22, 27, 32});
                break;
            case ExplainQuery_ExplainValues::ExplainQuery_ExplainValues_ESTIMATE:
                this->ids.insert(this->ids.end(), {1, 8, 9, 10, 11, 12, 13, 14, 15, 16, 19, 20, 21, 22});
                break;
            case ExplainQuery_ExplainValues::ExplainQuery_ExplainValues_PIPELINE:
                this->ids.insert(this->ids.end(), {0, 8, 15, 16, 24});
                break;
            case ExplainQuery_ExplainValues::ExplainQuery_ExplainValues_ANALYZE:
                this->ids.insert(this->ids.end(), {9, 11, 12, 14, 15, 16, 19, 20, 21, 22, 25, 30, 31});
                break;
            case ExplainQuery_ExplainValues::ExplainQuery_ExplainValues_WHATIF:
                /// `empirical`, `projection_scan_budget_rows` and `index_scan_budget_rows`
                this->ids.insert(this->ids.end(), {23, 28, 29});
                break;
            /// No options are supported
            case ExplainQuery_ExplainValues::ExplainQuery_ExplainValues_CURRENT_TRANSACTION:
            case ExplainQuery_ExplainValues::ExplainQuery_ExplainValues_SUBSTRAIT: break;
            default: break;
        }
        if (!this->ids.empty())
        {
            const size_t noptions = rg.randomInt<size_t>(1, this->ids.size());
            std::shuffle(ids.begin(), ids.end(), rg.generator);

            for (size_t i = 0; i < noptions; i++)
            {
                const auto & nopt = explainSettings[this->ids[i]];
                ExplainOption * eopt = eq->add_opts();

                eopt->set_opt(nopt.opt);
                eopt->set_val(nopt.random_func(rg));
            }
            this->ids.clear();
        }
    }
    if (val.has_value()
        && (val.value() == ExplainQuery_ExplainValues::ExplainQuery_ExplainValues_WHATIF
            || val.value() == ExplainQuery_ExplainValues::ExplainQuery_ExplainValues_ANALYZE
            || val.value() == ExplainQuery_ExplainValues::ExplainQuery_ExplainValues_SUBSTRAIT))
    {
        /// Only SELECT is supported for EXPLAIN WHATIF and SUBSTRAIT. EXPLAIN ANALYZE executes the query do the same
        generateTopSelect(rg, false, std::numeric_limits<uint32_t>::max(), eq->mutable_inner_query()->mutable_select());
    }
    else
    {
        generateNextQuery(rg, in_parallel, eq->mutable_inner_query());
    }
}

void StatementGenerator::generateNextStatement(RandomGenerator & rg, SQLQuery & sq)
{
    const uint32_t nqueries = rg.randomInt<uint32_t>(1, fc.max_parallel_queries);
    const uint32_t start_transaction = 2 * static_cast<uint32_t>(fc.allow_transactions && nqueries == 1 && !this->in_transaction);
    const uint32_t commit = 50 * static_cast<uint32_t>(fc.allow_transactions && nqueries == 1 && this->in_transaction);
    const uint32_t explain_query = 10;
    const uint32_t run_query = 120;
    for (uint32_t i = 0; i < nqueries; i++)
    {
        SingleSQLQuery * ssq = i == 0 ? sq.mutable_single_query() : sq.add_parallel_queries();

        this->aliases_counter = 0;
        chassert(this->levels.empty());
        rg.pickWeighted(
            {{start_transaction, [&] { ssq->set_start_trans(true); }},
             {commit,
              [&]
              {
                  if (rg.nextSmallNumber() < 7)
                  {
                      ssq->set_commit_trans(true);
                  }
                  else
                  {
                      ssq->set_rollback_trans(true);
                  }
              }},
             {explain_query, [&] { generateNextExplain(rg, nqueries > 1, ssq->mutable_explain()); }},
             {run_query, [&] { generateNextQuery(rg, nqueries > 1, ssq->mutable_explain()->mutable_inner_query()); }}});
    }
}

/// Calls `f(key, object)` on the objects of `maps` that `pred` accepts
template <typename Pred, typename F, typename... Maps>
static void forEachCatalogObject(Pred pred, F f, const Maps &... maps)
{
    const auto visit = [&](const auto & map)
    {
        for (const auto & [key, val] : map)
        {
            if (pred(val))
            {
                f(key, val);
            }
        }
    };
    (visit(maps), ...);
}

/// The map of a backup holding objects of type `T`
template <typename T>
static auto & backupCollection(CatalogBackup & backup)
{
    if constexpr (std::is_same_v<T, SQLTable>)
    {
        return backup.tables;
    }
    else if constexpr (std::is_same_v<T, SQLView>)
    {
        return backup.views;
    }
    else
    {
        return backup.dictionaries;
    }
}

void StatementGenerator::dropTable(const bool staged, bool drop_peer, const String & tkey)
{
    auto & map_to_delete = staged ? this->staged_tables : this->tables;

    if (map_to_delete.contains(tkey))
    {
        if (drop_peer)
        {
            connections.dropPeerTableOnRemote(map_to_delete[tkey]);
        }
        for (const auto & [fname, _] : map_to_delete[tkey].frozen_partitions)
        {
            freeze_names.erase(fname);
        }
        map_to_delete.erase(tkey);
    }
}

void StatementGenerator::dropTemporaryObjects()
{
    /// Temporary tables never have a peer table
    for (const bool staged : {false, true})
    {
        auto & map = staged ? this->staged_tables : this->tables;
        for (auto it = map.cbegin(), next_it = it; it != map.cend(); it = next_it)
        {
            ++next_it;
            if (it->second.is_temp)
            {
                dropTable(staged, false, it->first);
            }
        }
    }
    const auto is_temp = [](const auto & entry) { return entry.second.is_temp; };
    std::erase_if(this->views, is_temp);
    std::erase_if(this->staged_views, is_temp);
}

void StatementGenerator::dropDatabase(const String & dbkey, const bool all)
{
    const auto in_database = [&](const auto & entry) { return entry.second.db && entry.second.db->name == dbkey; };

    for (auto it = this->tables.cbegin(), next_it = it; it != this->tables.cend(); it = next_it)
    {
        ++next_it;
        if (in_database(*it))
        {
            dropTable(false, true, it->first);
        }
    }
    for (auto it = this->staged_tables.cbegin(), next_it = it; it != this->staged_tables.cend(); it = next_it)
    {
        ++next_it;
        if (in_database(*it))
        {
            dropTable(true, false, it->first);
        }
    }
    std::erase_if(this->views, in_database);
    std::erase_if(this->staged_views, in_database);
    std::erase_if(this->dictionaries, in_database);
    std::erase_if(this->staged_dictionaries, in_database);
    if (all)
    {
        this->databases.erase(dbkey);
    }
}

template <typename T>
void StatementGenerator::exchangeObjects(const String & tkey1, const String & tkey2)
{
    auto & container = getNextCollection<T>();
    if (container.contains(tkey1) && container.contains(tkey2))
    {
        T obj1 = std::move(container.at(tkey1));
        T obj2 = std::move(container.at(tkey2));
        std::swap(obj1.db, obj2.db);
        if constexpr (std::is_same_v<T, std::shared_ptr<SQLDatabase>>)
        {
            obj1->name = tkey2;
            obj2->name = tkey1;
        }
        else
        {
            obj1.name = tkey2;
            obj2.name = tkey1;
            std::swap(obj1.counter, obj2.counter);
        }
        container[tkey2] = std::move(obj1);
        container[tkey1] = std::move(obj2);
    }
}

template <typename T>
void StatementGenerator::renameObjects(const String & old_key, const String & new_key, const std::optional<String> & new_db)
{
    auto & container = getNextCollection<T>();
    if (!container.contains(old_key))
        return;
    if constexpr (!std::is_same_v<T, std::shared_ptr<SQLDatabase>>)
    {
        if (new_db.has_value() && !this->databases.contains(new_db.value()))
            return;
    }
    T obj = std::move(container.at(old_key));

    if constexpr (std::is_same_v<T, std::shared_ptr<SQLDatabase>>)
    {
        obj->name = new_key;
        UNUSED(new_db);
    }
    else
    {
        obj.name = new_key;
        obj.db = new_db.has_value() ? this->databases.at(new_db.value()) : nullptr;
    }
    container[new_key] = std::move(obj);
    container.erase(old_key);
}

template <typename T>
void StatementGenerator::attachOrDetachObject(const String & tkey, const DetachStatus status)
{
    auto & container = getNextCollection<T>();

    if (container.contains(tkey))
    {
        T & obj = container.at(tkey);

        if constexpr (std::is_same_v<T, std::shared_ptr<SQLDatabase>>)
        {
            if (status == DetachStatus::ATTACHED && obj->isAttached())
            {
                /// A no-op `ATTACH DATABASE IF NOT EXISTS`, it must not reattach the tables detached inside
                return;
            }
            obj->attached = status;
            for (auto & [_, table] : this->tables)
            {
                if (table.db && table.db->name == tkey
                    && (status == DetachStatus::PERM_DETACHED || table.attached != DetachStatus::PERM_DETACHED))
                {
                    table.attached = status;
                }
            }
            for (auto & [_, view] : this->views)
            {
                if (view.db && view.db->name == tkey
                    && (status == DetachStatus::PERM_DETACHED || view.attached != DetachStatus::PERM_DETACHED))
                {
                    view.attached = status;
                }
            }
            for (auto & [_, dictionary] : this->dictionaries)
            {
                if (dictionary.db && dictionary.db->name == tkey
                    && (status == DetachStatus::PERM_DETACHED || dictionary.attached != DetachStatus::PERM_DETACHED))
                {
                    dictionary.attached = status;
                }
            }
        }
        else
        {
            obj.attached = status;
        }
    }
}

void StatementGenerator::updateGeneratorFromSingleQuery(const SingleSQLQuery & ssq, ExternalIntegrations & ei, bool success)
{
    const SQLQueryInner & query = ssq.explain().inner_query();

    success &= (!ei.getRequiresExternalCallCheck() || ei.getNextExternalCallSucceeded());

    if (ssq.has_explain() && query.has_create_table())
    {
        const String tkey = getNameFromProto(query.create_table().est().table().value());

        if (!ssq.explain().is_explain() && success)
        {
            if (query.create_table().create_opt() != CreateReplaceOption::Create)
            {
                dropTable(false, true, tkey);
            }
            if (!this->staged_tables[tkey].random_engine)
            {
                chassert(!this->staged_tables[tkey].cols.empty());
                this->tables[tkey] = std::move(this->staged_tables[tkey]);
            }
            else if (this->staged_tables[tkey].target_table.has_value())
            {
                this->untracked_write_targets.insert(this->staged_tables[tkey].target_table.value());
            }
        }
        dropTable(true, !success, tkey);
    }
    else if (ssq.has_explain() && query.has_create_view())
    {
        const String tkey = getNameFromProto(query.create_view().est().table().value());

        if (!ssq.explain().is_explain() && success)
        {
            if (query.create_view().create_opt() != CreateReplaceOption::Create)
            {
                this->views.erase(tkey);
            }
            if (!this->staged_views[tkey].random_engine)
            {
                this->views[tkey] = std::move(this->staged_views[tkey]);
            }
            else if (this->staged_views[tkey].target_table.has_value())
            {
                this->untracked_write_targets.insert(this->staged_views[tkey].target_table.value());
            }
        }
        this->staged_views.erase(tkey);
    }
    else if (ssq.has_explain() && query.has_create_dictionary())
    {
        const String dkey = getNameFromProto(query.create_dictionary().est().table().value());

        if (!ssq.explain().is_explain() && success)
        {
            if (query.create_dictionary().create_opt() != CreateReplaceOption::Create)
            {
                this->dictionaries.erase(dkey);
            }
            if (!this->staged_dictionaries[dkey].random_engine)
            {
                this->dictionaries[dkey] = std::move(this->staged_dictionaries[dkey]);
            }
        }
        this->staged_dictionaries.erase(dkey);
    }
    else if (ssq.has_explain() && !ssq.explain().is_explain() && query.has_drop())
    {
        const Drop & drp = query.drop();
        /// A failed DROP can still drop objects, e.g. `DROP TABLE t1, t2` drops `t1` before throwing on `t2`, so check the server.
        /// A timed out `ON CLUSTER` DROP keeps running in the DDL queue, a check can't tell, so forget the objects.
        /// `IF EMPTY` always runs locally.
        const bool dropped = success || (drp.has_cluster() && !drp.if_empty());
        const auto gone = [&](const String & system_table, const std::vector<std::pair<String, String>> & filters)
        { return dropped || !fc.systemTableHasRow(system_table, filters); };
        /// `system.tables` doesn't list detached objects. Temporary tables have an empty database there
        const auto table_gone = [&](const SQLBase & b)
        { return b.isAttached() ? gone("tables", {{"database", b.is_temp ? "" : b.getDatabaseName()}, {"name", b.getBaseName()}}) : dropped; };
        /// Temporary tables show up with internal names in the hypothetical system tables, keep their objects
        const auto hypothetical_gone = [&](const String & system_table, const String & tkey, const String & name)
        {
            const SQLTable & t = this->tables.at(tkey);

            return (success || !t.is_temp) && gone(system_table, {{"database", t.getDatabaseName()}, {"table", t.getBaseName()}, {"name", name}});
        };

        if (drp.sobject() == SQLObject::TABLE || drp.sobject() == SQLObject::VIEW || drp.sobject() == SQLObject::DICTIONARY)
        {
            /// The server drops the list in order and stops at the first failure, so the objects after a surviving one
            /// were never dropped
            bool found_survivor = false;
            const auto drop_object = [&](const SQLObjectName & obj)
            {
                const String key = getNameFromProto(obj.est().table().value());
                const SQLBase * b = nullptr;

                if (drp.sobject() == SQLObject::TABLE && this->tables.contains(key))
                {
                    b = &this->tables.at(key);
                }
                else if (drp.sobject() == SQLObject::VIEW && this->views.contains(key))
                {
                    b = &this->views.at(key);
                }
                else if (drp.sobject() == SQLObject::DICTIONARY && this->dictionaries.contains(key))
                {
                    b = &this->dictionaries.at(key);
                }

                found_survivor = found_survivor || (b && !table_gone(*b));
                if (found_survivor)
                {
                    return;
                }
                if (drp.sobject() == SQLObject::TABLE)
                {
                    dropTable(false, true, key);
                }
                else if (drp.sobject() == SQLObject::VIEW)
                {
                    this->views.erase(key);
                }
                else
                {
                    this->dictionaries.erase(key);
                }
            };

            drop_object(drp.object());
            for (const auto & other : drp.other_objects())
            {
                drop_object(other);
            }
        }
        else if (drp.sobject() == SQLObject::DATABASE)
        {
            const String dbkey = getNameFromProto(drp.object().database().value());

            if (gone("databases", {{"name", dbkey}}))
            {
                dropDatabase(dbkey, true);
            }
            else
            {
                /// The database is dropped after its objects, a failure in between drops only some of them
                const auto in_database_and_gone
                    = [&](const auto & entry) { return entry.second.db && entry.second.db->name == dbkey && table_gone(entry.second); };
                std::vector<String> gone_tables;

                for (const auto & entry : this->tables)
                {
                    if (in_database_and_gone(entry))
                    {
                        gone_tables.emplace_back(entry.first);
                    }
                }
                for (const auto & tkey : gone_tables)
                {
                    dropTable(false, true, tkey);
                }
                std::erase_if(this->views, in_database_and_gone);
                std::erase_if(this->dictionaries, in_database_and_gone);
            }
        }
        else if (drp.sobject() == SQLObject::FUNCTION)
        {
            if (gone("functions", {{"name", drp.object().function().value()}}))
            {
                this->functions.erase(drp.object().function().value());
            }
        }
        else if (drp.sobject() == SQLObject::ROW_POLICY || drp.sobject() == SQLObject::MASKING_POLICY)
        {
            if (gone(drp.sobject() == SQLObject::ROW_POLICY ? "row_policies" : "masking_policies", {{"short_name", drp.object().policy().value()}}))
            {
                this->policies.erase(drp.object().policy().value());
            }
        }
        else if (drp.sobject() == SQLObject::HYPOTHETICAL_INDEX)
        {
            if (drp.all())
            {
                if (gone("hypothetical_indexes", {}))
                {
                    clearHypotheticalIndexes();
                }
            }
            else
            {
                const String tkey = getNameFromProto(drp.target().table().value());

                if (this->tables.contains(tkey) && hypothetical_gone("hypothetical_indexes", tkey, drp.object().index().value()))
                {
                    this->tables.at(tkey).hypothetical_indexes.erase(drp.object().index().value());
                }
            }
        }
        else if (drp.sobject() == SQLObject::HYPOTHETICAL_PROJECTION)
        {
            if (drp.all())
            {
                if (gone("hypothetical_projections", {}))
                {
                    clearHypotheticalProjections();
                }
            }
            else
            {
                const String tkey = getNameFromProto(drp.target().table().value());

                if (this->tables.contains(tkey) && hypothetical_gone("hypothetical_projections", tkey, drp.object().projection().value()))
                {
                    this->tables.at(tkey).hypothetical_projections.erase(drp.object().projection().value());
                }
            }
        }
        else
        {
            UNREACHABLE();
        }
    }
    else if (ssq.has_explain() && !ssq.explain().is_explain() && query.has_create_hypo_index() && success)
    {
        const String tkey = getNameFromProto(query.create_hypo_index().est().table().value());

        if (this->tables.contains(tkey))
        {
            this->tables.at(tkey).hypothetical_indexes.insert(query.create_hypo_index().create_def().idx().value());
        }
    }
    else if (ssq.has_explain() && !ssq.explain().is_explain() && query.has_create_hypo_projection() && success)
    {
        const String tkey = getNameFromProto(query.create_hypo_projection().est().table().value());

        if (this->tables.contains(tkey))
        {
            this->tables.at(tkey).hypothetical_projections.insert(query.create_hypo_projection().create_def().proj().value());
        }
    }
    else if (ssq.has_explain() && !ssq.explain().is_explain() && query.has_exchange() && success)
    {
        const Exchange & ex = query.exchange();
        const SQLObjectName & obj1 = ex.object1();
        const String tkey1 = getNameFromProto(obj1.est().table().value());
        const String tkey2 = getNameFromProto(query.exchange().object2().est().table().value());

        if (ex.sobject() == SQLObject::TABLE)
        {
            this->exchangeObjects<SQLTable>(tkey1, tkey2);
        }
        else if (ex.sobject() == SQLObject::VIEW)
        {
            this->exchangeObjects<SQLView>(tkey1, tkey2);
        }
        else if (ex.sobject() == SQLObject::DICTIONARY)
        {
            this->exchangeObjects<SQLDictionary>(tkey1, tkey2);
        }
        else
        {
            UNREACHABLE();
        }
    }
    else if (ssq.has_explain() && !ssq.explain().is_explain() && query.has_rename() && success)
    {
        const Rename & ren = query.rename();
        const SQLObjectName & oobj = ren.old_object();
        const SQLObjectName & nobj = ren.new_object();
        const bool isdatabase = ren.sobject() == SQLObject::DATABASE;
        const String old_key = getNameFromProto(isdatabase ? oobj.database().value() : oobj.est().table().value());
        const String new_key = getNameFromProto(isdatabase ? nobj.database().value() : nobj.est().table().value());
        std::optional<String> new_db;

        if (!isdatabase && nobj.est().database().value() != "default")
        {
            new_db = getNameFromProto(nobj.est().database().value());
        }
        if (ren.sobject() == SQLObject::TABLE)
        {
            this->renameObjects<SQLTable>(old_key, new_key, new_db);
        }
        else if (ren.sobject() == SQLObject::VIEW)
        {
            this->renameObjects<SQLView>(old_key, new_key, new_db);
        }
        else if (ren.sobject() == SQLObject::DICTIONARY)
        {
            this->renameObjects<SQLDictionary>(old_key, new_key, new_db);
        }
        else if (isdatabase)
        {
            this->renameObjects<std::shared_ptr<SQLDatabase>>(old_key, new_key, new_db);
        }
        else
        {
            UNREACHABLE();
        }
    }
    else if (ssq.has_explain() && !ssq.explain().is_explain() && query.has_alter())
    {
        const Alter & at = query.alter();

        if (at.sobject() == SQLObject::VIEW)
        {
            SQLView & v = this->views[getNameFromProto(at.object().est().table().value())];

            for (int i = 0; i < at.other_alters_size() + 1; i++)
            {
                const AlterItem & ati = i == 0 ? at.alter() : at.other_alters(i - 1);

                if (success && ati.has_modify_query() && !v.has_with_cols)
                {
                    v.cols.clear();
                    for (uint32_t j = 0; j < v.staged_ncols; j++)
                    {
                        v.cols.insert("c" + std::to_string(j));
                    }
                }
            }
        }
        else if (at.sobject() == SQLObject::TABLE)
        {
            SQLTable & t = this->tables[getNameFromProto(at.object().est().table().value())];

            for (int i = 0; i < at.other_alters_size() + 1; i++)
            {
                const AlterItem & ati = i == 0 ? at.alter() : at.other_alters(i - 1);

                chassert(!ati.has_modify_query() && !ati.has_refresh());
                if (ati.has_add_column())
                {
                    const bool is_nested = ati.add_column().new_col().col().sub_cols_size() > 0;
                    const Column & cstr = is_nested
                        ? ati.add_column().new_col().col().sub_cols(ati.add_column().new_col().col().sub_cols_size() - 1)
                        : ati.add_column().new_col().col().col();
                    const String & cname = cstr.column();

                    if (is_nested && !success)
                    {
                        const String & top_col = ati.add_column().new_col().col().col().column();

                        if (t.cols.contains(top_col))
                        {
                            NestedType * ntp = dynamic_cast<NestedType *>(t.cols.at(top_col).tp.get());

                            if (ntp)
                            {
                                ntp->subtypes.pop_back();
                            }
                        }
                    }
                    else if (!is_nested && t.staged_cols.contains(cname))
                    {
                        if (success)
                        {
                            t.cols[cname] = std::move(t.staged_cols[cname]);
                        }
                        t.staged_cols.erase(cname);
                    }
                }
                else if (ati.has_drop_column() && success && t.cols.size() > 1)
                {
                    /// If this is the last column in the table and the statement succeeded, don't drop it
                    const ColumnPath & path = ati.drop_column();
                    const String & cname = path.col().column();

                    if (path.sub_cols_size() == 0)
                    {
                        t.cols.erase(cname);
                    }
                    else
                    {
                        SQLColumn & col = t.cols.at(cname);
                        auto * ntp = dynamic_cast<NestedType *>(col.tp.get());

                        chassert(path.sub_cols_size() == 1);
                        if (ntp && ntp->subtypes.size() > 1)
                        {
                            const String & ncname = path.sub_cols(0).column();

                            for (auto it = ntp->subtypes.cbegin(), next_it = it; it != ntp->subtypes.cend(); it = next_it)
                            {
                                ++next_it;
                                if (it->cname == ncname)
                                {
                                    ntp->subtypes.erase(it);
                                    break;
                                }
                            }
                            if (ntp->subtypes.empty())
                            {
                                t.cols.erase(cname);
                            }
                        }
                    }
                }
                else if (ati.has_rename_column() && success)
                {
                    const ColumnPath & path = ati.rename_column().old_name();
                    const String & old_cname = path.col().column();

                    if (path.sub_cols_size() == 0)
                    {
                        if (t.cols.contains(old_cname))
                        {
                            const String & new_cname = ati.rename_column().new_name().col().column();

                            t.cols[new_cname] = std::move(t.cols[old_cname]);
                            t.cols[new_cname].cname = new_cname;
                            t.cols.erase(old_cname);
                        }
                    }
                    else
                    {
                        SQLColumn & col = t.cols.at(old_cname);

                        chassert(path.sub_cols_size() == 1);
                        if (auto * ntp = dynamic_cast<NestedType *>(col.tp.get()))
                        {
                            const String & nocname = path.sub_cols(0).column();

                            for (auto it = ntp->subtypes.begin(), next_it = it; it != ntp->subtypes.end(); it = next_it)
                            {
                                ++next_it;
                                if (it->cname == nocname)
                                {
                                    it->cname = ati.rename_column().new_name().sub_cols(0).column();
                                    break;
                                }
                            }
                        }
                    }
                }
                else if (ati.has_modify_column())
                {
                    const bool is_nested = ati.modify_column().new_col().col().sub_cols_size() > 0;
                    const Column & cstr = is_nested
                        ? ati.modify_column().new_col().col().sub_cols(ati.modify_column().new_col().col().sub_cols_size() - 1)
                        : ati.modify_column().new_col().col().col();
                    const String & cname = cstr.column();

                    if (is_nested)
                    {
                        const String & top_col = ati.modify_column().new_col().col().col().column();

                        if (success && t.staged_cols.contains(cname) && t.cols.contains(top_col))
                        {
                            NestedType * ntp = dynamic_cast<NestedType *>(t.cols.at(top_col).tp.get());

                            if (ntp)
                            {
                                for (auto & entry : ntp->subtypes)
                                {
                                    if (entry.cname == cname)
                                    {
                                        SQLColumn & ncol = t.staged_cols.at(cname);
                                        chassert(ncol.tp);
                                        entry.subtype = std::move(ncol.tp);
                                        break;
                                    }
                                }
                            }
                        }
                    }
                    else if (success && t.staged_cols.contains(cname))
                    {
                        t.cols.erase(cname);
                        t.cols[cname] = std::move(t.staged_cols[cname]);
                    }
                    t.staged_cols.erase(cname);
                }
                else if (
                    ati.has_column_remove_property() && success
                    && ati.column_remove_property().property() < RemoveColumnProperty_ColumnProperties_CODEC)
                {
                    const ColumnPath & path = ati.column_remove_property().col();
                    const String & cname = path.col().column();

                    if (path.sub_cols_size() == 0)
                    {
                        t.cols.at(cname).dmod = std::nullopt;
                    }
                }
                else if (ati.has_freeze_partition() && success)
                {
                    const FreezePartition & fp = ati.freeze_partition();

                    t.frozen_partitions[fp.fname()] = fp.has_single_partition() ? fp.single_partition().partition().partition_id() : "";
                    freeze_names.insert(fp.fname());
                }
                else if (ati.has_unfreeze_partition() && success)
                {
                    const String & fname = ati.unfreeze_partition().fname();

                    t.frozen_partitions.erase(fname);
                    freeze_names.erase(fname);
                }
            }
        }
        else if (at.sobject() == SQLObject::ROW_POLICY || at.sobject() == SQLObject::MASKING_POLICY)
        {
            const String & old_id = at.object().policy().value();
            const String & new_id = at.alter().alter_policy().has_rename_to() ? at.alter().alter_policy().rename_to().value() : old_id;

            if (success && this->policies.contains(old_id))
            {
                if (new_id != old_id && this->staged_policies.contains(new_id))
                {
                    this->policies.erase(old_id);
                    this->policies[new_id] = this->staged_policies[new_id];
                }
                SQLPolicy & p = this->policies[new_id];
                if (at.alter().alter_policy().has_where_expr())
                    p.where_expr = at.alter().alter_policy().where_expr();
                else
                    p.where_expr.reset();
            }
            if (new_id != old_id)
                this->staged_policies.erase(new_id);
        }
    }
    else if (ssq.has_explain() && !ssq.explain().is_explain() && (query.has_attach() || query.has_detach()) && success)
    {
        const SQLObject & ob = query.has_attach() ? query.attach().sobject() : query.detach().sobject();
        const SQLObjectName & oobj = query.has_attach() ? query.attach().object() : query.detach().object();
        const DetachStatus status = query.has_attach()
            ? DetachStatus::ATTACHED
            : (query.detach().permanently() ? DetachStatus::PERM_DETACHED : DetachStatus::DETACHED);

        if (ob == SQLObject::TABLE)
        {
            this->attachOrDetachObject<SQLTable>(getNameFromProto(oobj.est().table().value()), status);
        }
        else if (ob == SQLObject::VIEW)
        {
            this->attachOrDetachObject<SQLView>(getNameFromProto(oobj.est().table().value()), status);
        }
        else if (ob == SQLObject::DICTIONARY)
        {
            this->attachOrDetachObject<SQLDictionary>(getNameFromProto(oobj.est().table().value()), status);
        }
        else if (ob == SQLObject::DATABASE)
        {
            this->attachOrDetachObject<std::shared_ptr<SQLDatabase>>(getNameFromProto(oobj.database().value()), status);
        }
        else
        {
            UNREACHABLE();
        }
    }
    else if (ssq.has_explain() && query.has_create_database())
    {
        const String dbkey = getNameFromProto(query.create_database().database().value());

        if (!ssq.explain().is_explain() && success && !this->staged_databases[dbkey]->random_engine)
        {
            this->databases[dbkey] = std::move(this->staged_databases[dbkey]);
            auto & d = this->databases[dbkey];
            if (d->isBackupDatabase() && backups.contains(d->backup_number))
            {
                /// Copy all backup tables, views and dictionaries back
                const CatalogBackup & backup = backups.at(d->backup_number);
                const String & odname = query.create_database().dengine().params(0).svalue();

                if (!backup.partition_id.has_value())
                {
                    /// TODO at the moment, this is going to overwrite existing tables/views/dictionaries with the same name
                    forEachCatalogObject(
                        [&](const SQLBase & b) { return b.db && b.db->getName() == odname; },
                        [&]<typename T>(const String & key, const T & val)
                        {
                            T nval = val;

                            nval.db = d;
                            if constexpr (std::is_same_v<T, SQLTable>)
                            {
                                dropTable(false, true, key);
                            }
                            this->getNextCollection<T>()[key] = std::move(nval);
                        },
                        backup.tables,
                        backup.views,
                        backup.dictionaries);
                }
            }
        }
        this->staged_databases.erase(dbkey);
    }
    else if (ssq.has_explain() && query.has_create_function())
    {
        const String & fname = query.create_function().function().value();

        if (!ssq.explain().is_explain() && success)
        {
            if (query.create_function().create_opt() != CreateReplaceOption::Create)
            {
                this->functions.erase(fname);
            }
            this->functions[fname] = std::move(this->staged_functions[fname]);
        }
        this->staged_functions.erase(fname);
    }
    else if (ssq.has_explain() && query.has_create_policy())
    {
        const String & policy_id = query.create_policy().policy().value();

        if (!ssq.explain().is_explain() && success)
        {
            if (query.create_policy().create_opt() != CreateReplaceOption::Create)
            {
                this->policies.erase(policy_id);
            }
            this->policies[policy_id] = this->staged_policies[policy_id];
        }
        this->staged_policies.erase(policy_id);
    }
    else if (ssq.has_explain() && !ssq.explain().is_explain() && success && query.has_trunc() && query.trunc().has_database())
    {
        dropDatabase(getNameFromProto(query.trunc().database().value()), false);
    }
    else if (ssq.has_explain() && !ssq.explain().is_explain() && success && query.has_system_cmd())
    {
        const SystemCommand & scmd = query.system_cmd();

        if (scmd.has_start_merges() || scmd.has_stop_merges())
        {
            const ExprSchemaTable & est = scmd.has_start_merges() ? scmd.start_merges() : scmd.stop_merges();
            const String tkey = getNameFromProto(est.table().value());

            if (this->tables.contains(tkey))
            {
                this->tables[tkey].can_run_merges = scmd.has_start_merges();
            }
        }
        else if (scmd.has_unlock_snapshot() && scmd.unlock_snapshot().has_from())
        {
            this->snapshots.erase(scmd.unlock_snapshot().from().backup_number());
        }
    }
    else if (ssq.has_explain() && query.has_backup_restore() && !ssq.explain().is_explain() && success)
    {
        const BackupRestore & br = query.backup_restore();
        const uint32_t backup_number = br.out().backup_number();

        if (br.command() == BackupRestore_BackupCommand_BACKUP && br.has_from_snapshot())
        {
            /// BACKUP FROM SNAPSHOT produces a real backup usable for RESTORE and incremental backups.
            /// Clone the source snapshot's catalog metadata so the scope is accurate.
            const uint32_t snap_number = br.from_snapshot().backup_number();

            if (this->snapshots.contains(snap_number))
            {
                CatalogBackup newb = this->snapshots.at(snap_number);

                newb.bout.CopyFrom(br.out());
                if (br.has_format())
                {
                    newb.out_format = br.format();
                }
                this->backups[backup_number] = std::move(newb);
            }
        }
        else if (br.command() == BackupRestore_BackupCommand_BACKUP)
        {
            CatalogBackup newb;
            const BackupRestoreElement & bre = br.backup_element();

            newb.bout.CopyFrom(br.out());
            if (br.has_format())
            {
                newb.out_format = br.format();
            }
            if (bre.has_all())
            {
                newb.tables = this->tables;
                newb.views = this->views;
                newb.databases = this->databases;
                newb.dictionaries = this->dictionaries;
                newb.everything = true;
            }
            else if (bre.has_bobject() && bre.bobject().sobject() == SQLObject::TABLE)
            {
                const BackupRestoreObject & bro = bre.bobject();
                const ExprSchemaTable & est = bro.object().est();

                if (!est.has_database()
                    || (est.database().value() != "system" && est.database().value() != "INFORMATION_SCHEMA"
                        && est.database().value() != "information_schema"))
                {
                    const String tkey = getNameFromProto(est.table().value());

                    if (this->tables.contains(tkey))
                    {
                        newb.tables[tkey] = this->tables[tkey];
                        if (bro.partitions_size())
                        {
                            newb.partition_id = bro.partitions(0).partition_id();
                        }
                    }
                }
                else
                {
                    newb.system_table_schema = est.database().value();
                    newb.system_table_name = est.table().value();
                }
            }
            else if (bre.has_bobject() && bre.bobject().sobject() == SQLObject::VIEW)
            {
                const String vkey = getNameFromProto(bre.bobject().object().est().table().value());

                if (this->views.contains(vkey))
                {
                    newb.views[vkey] = this->views[vkey];
                }
            }
            else if (bre.has_bobject() && bre.bobject().sobject() == SQLObject::DICTIONARY)
            {
                const String dkey = getNameFromProto(bre.bobject().object().est().table().value());

                if (this->dictionaries.contains(dkey))
                {
                    newb.dictionaries[dkey] = this->dictionaries[dkey];
                }
            }
            else if (bre.has_bobject() && bre.bobject().sobject() == SQLObject::DATABASE)
            {
                const String dbkey = getNameFromProto(bre.bobject().object().database().value());

                if (this->databases.contains(dbkey))
                {
                    forEachCatalogObject(
                        [&](const SQLBase & b) { return b.db && b.db->name == dbkey; },
                        [&]<typename T>(const String & key, const T & val) { backupCollection<T>(newb)[key] = val; },
                        this->tables,
                        this->views,
                        this->dictionaries);
                    newb.databases[dbkey] = this->databases[dbkey];
                }
            }
            else
            {
                UNREACHABLE();
            }
            if (!newb.databases.empty() || !newb.tables.empty() || !newb.views.empty() || !newb.dictionaries.empty()
                || newb.system_table_schema.has_value())
            {
                this->backups[backup_number] = std::move(newb);
            }
        }
        else if (backups.contains(backup_number))
        {
            const CatalogBackup & backup = backups.at(backup_number);

            if (!backup.partition_id.has_value())
            {
                for (const auto & [_, val] : backup.databases)
                {
                    this->databases[val->name] = val;
                }
                forEachCatalogObject(
                    [&](const SQLBase & b) { return !b.db || this->databases.contains(b.db->name); },
                    [&]<typename T>(const String & key, const T & val) { this->getNextCollection<T>()[key] = val; },
                    backup.tables,
                    backup.views,
                    backup.dictionaries);
            }
        }
    }
    else if (ssq.has_explain() && query.has_snapshot_query() && !ssq.explain().is_explain() && success)
    {
        const SnapshotQuery & sq = query.snapshot_query();
        const BackupRestoreElement & bre = sq.element();
        CatalogBackup newsnap;

        newsnap.bout.CopyFrom(sq.out());
        if (bre.has_all())
        {
            newsnap.tables = this->tables;
            newsnap.views = this->views;
            newsnap.databases = this->databases;
            newsnap.dictionaries = this->dictionaries;
            newsnap.everything = true;
        }
        else if (bre.has_bobject() && bre.bobject().sobject() == SQLObject::TABLE)
        {
            const String tkey = getNameFromProto(bre.bobject().object().est().table().value());

            if (this->tables.contains(tkey))
            {
                newsnap.tables[tkey] = this->tables[tkey];
            }
        }
        if (!newsnap.databases.empty() || !newsnap.tables.empty() || !newsnap.views.empty() || !newsnap.dictionaries.empty()
            || newsnap.everything)
        {
            this->snapshots[sq.out().backup_number()] = std::move(newsnap);
        }
    }
    else if (ssq.has_start_trans() && success)
    {
        this->in_transaction = true;
    }
    else if ((ssq.has_commit_trans() || ssq.has_rollback_trans()) && success)
    {
        this->in_transaction = false;
    }

    ei.resetExternalStatus();
}

void StatementGenerator::updateGenerator(const SQLQuery & sq, ExternalIntegrations & ei, bool success)
{
    updateGeneratorFromSingleQuery(sq.single_query(), ei, success);
    for (int i = 0; i < sq.parallel_queries_size(); i++)
    {
        updateGeneratorFromSingleQuery(sq.parallel_queries(i), ei, success);
    }
}

}
