#pragma once

#include <Client/BuzzHouse/Generator/ExternalIntegrations.h>
#include <Client/BuzzHouse/Generator/ProbabilityGenerator.h>
#include <Client/BuzzHouse/Generator/RandomGenerator.h>
#include <Client/BuzzHouse/Generator/RandomSettings.h>
#include <Client/BuzzHouse/Generator/SQLCatalog.h>
#include <Client/BuzzHouse/Generator/SQLFuncs.h>
#include <Common/isValidUTF8.h>

namespace BuzzHouse
{

class QueryOracle;

class SQLRelationCol
{
public:
    String rel_name;
    DB::Strings path;
    SQLType * tp = nullptr; /// Non-owning; nullptr when type is unknown (subqueries, CTEs, virtual columns)
    ColumnSpecial special = ColumnSpecial::NONE;

    SQLRelationCol() = default;

    SQLRelationCol(const String & rname, const DB::Strings & names)
        : rel_name(rname)
        , path(names)
    {
    }

    SQLRelationCol(const String & rname, const DB::Strings & names, SQLType * t)
        : rel_name(rname)
        , path(names)
        , tp(t)
    {
    }

    SQLRelationCol(const String & rname, const DB::Strings & names, SQLType * t, const ColumnSpecial sp)
        : rel_name(rname)
        , path(names)
        , tp(t)
        , special(sp)
    {
    }

    void AddRef(ColumnPath * cp) const
    {
        for (size_t i = 0; i < path.size(); i++)
        {
            Column * col = i == 0 ? cp->mutable_col() : cp->add_sub_cols();

            col->set_column(path[i]);
        }
    }
    void AddRef(ExprColumn * expr) const { AddRef(expr->mutable_path()); }
};

class SQLRelation
{
public:
    String name;
    std::vector<SQLRelationCol> cols;

    SQLRelation() = default;

    explicit SQLRelation(const String & n)
        : name(n)
    {
    }
};

class GroupCol
{
public:
    std::optional<SQLRelationCol> col;
    const Expr * gexpr = nullptr;

    GroupCol() = default;
    GroupCol(std::optional<SQLRelationCol> c, Expr * g)
        : col(c)
        , gexpr(g)
    {
    }

    [[nodiscard]] SQLType * getType() const { return col.has_value() ? col->tp : nullptr; }

    [[nodiscard]] ColumnSpecial getSpecial() const { return col.has_value() ? col->special : ColumnSpecial::NONE; }
};

class QueryLevel
{
public:
    bool global_aggregate = false;
    bool inside_aggregate = false;
    bool allow_aggregates = true;
    bool allow_window_funcs = true;
    bool group_by_all = false;
    uint32_t level = 0;
    uint32_t cte_counter = 0;
    uint32_t window_counter = 0;
    std::vector<GroupCol> gcols;
    std::vector<SQLRelation> rels;
    DB::Strings projections;

    QueryLevel() = default;

    explicit QueryLevel(const uint32_t n)
        : level(n)
    {
    }
};

const constexpr uint32_t allow_set = (1 << 0), allow_cte = (1 << 1), allow_distinct = (1 << 2), allow_from = (1 << 3),
                         allow_prewhere = (1 << 4), allow_where = (1 << 5), allow_groupby = (1 << 6), allow_global_aggregate = (1 << 7),
                         allow_groupby_settings = (1 << 8), allow_orderby = (1 << 9), allow_orderby_settings = (1 << 10),
                         allow_limitby = (1 << 11), allow_limit = (1 << 12), allow_offset = (1 << 13), allow_window_clause = (1 << 14),
                         allow_qualify = (1 << 15);

const constexpr uint32_t collect_generated = (1 << 0), flat_tuple = (1 << 1), flat_nested = (1 << 2), flat_json = (1 << 3),
                         skip_tuple_node = (1 << 4), skip_nested_node = (1 << 5), to_table_entries = (1 << 6), to_remote_entries = (1 << 7);

void collectColumnPaths(String cname, SQLType * tp, uint32_t flags, ColumnPathChain & next, std::vector<ColumnPathChain> & paths);
/// Paths that can get a codec: the columns and their subcolumns
const constexpr uint32_t codec_paths = flat_tuple | flat_nested | skip_nested_node | collect_generated;

/// A comparison, rarely any binary operator. `==` and `<>` come only from the latter: they parse like `=` and `!=`
static inline BinaryOperator randomComparison(RandomGenerator & rg)
{
    static const auto comparisons
        = {BinaryOperator::BINOP_LE,
           BinaryOperator::BINOP_LEQ,
           BinaryOperator::BINOP_GR,
           BinaryOperator::BINOP_GREQ,
           BinaryOperator::BINOP_EQ,
           BinaryOperator::BINOP_NOTEQ,
           BinaryOperator::BINOP_LEEQGR};

    return rg.nextMediumNumber() < 98 ? rg.pickRandomly(comparisons)
                                      : static_cast<BinaryOperator>(rg.randomInt<uint32_t>(1, static_cast<uint32_t>(BinaryOperator_MAX)));
}

class CatalogBackup
{
public:
    BackupOut bout;
    bool everything = false;
    std::optional<String> out_format;
    std::unordered_map<String, std::shared_ptr<SQLDatabase>> databases;
    std::unordered_map<String, SQLTable> tables;
    std::unordered_map<String, SQLView> views;
    std::unordered_map<String, SQLDictionary> dictionaries;
    /// Backup a system table
    std::optional<String> system_table_schema;
    std::optional<String> system_table_name;
    std::optional<String> partition_id;

    CatalogBackup() = default;
};

enum class TableFunctionUsage
{
    PeerTable = 1,
    EngineReplace = 2,
    RemoteCall = 3,
    ClusterCall = 4,
};

enum class TableRequirement
{
    NoRequirement = 0,
    RequireMergeTree = 1,
    RequireReplaceable = 2
};

enum class IndexUsage
{
    TableIndex = 1,
    ProjectionIndex = 2,
    HypotheticalIndex = 3,
};

enum class ProjectionUsage
{
    TableProjection = 1,
    HypotheticalProjection = 2,
};

class StatementGenerator
{
public:
    static const std::unordered_map<JoinType, std::vector<JoinConst>> joinMappings;

    FuzzConfig & fc;
    uint64_t next_type_mask = std::numeric_limits<uint64_t>::max();

private:
    std::vector<TableEngineValues> likeEngsDeterministic;
    std::vector<TableEngineValues> likeEngsNotDeterministic;
    std::vector<TableEngineValues> likeEngsInfinite;
    std::unordered_map<std::string, uint32_t> dictFuncs;
    ExternalIntegrations & connections;
    const bool supports_cloud_features;
    const std::vector<CHFunction> & det_funcs;
    const std::vector<CHFunction> & nondet_funcs;
    const std::vector<CHFunction> & common_funcs;
    const std::vector<CHAggregate> & det_aggrs;
    const std::vector<CHAggregate> & simple_det_aggrs;
    const std::vector<CHAggregate> & nondet_aggrs;
    PeerQuery peer_query = PeerQuery::None;

    bool in_transaction = false;
    /// Set by a `SET implicit_transaction`, which runs every statement of the session in a transaction of its own.
    /// The client keeps the settings of `SET` across reconnects, so a reconnect does not clear it
    bool implicit_transaction = false;
    bool inside_projection = false;
    bool allow_not_deterministic = true;
    bool allow_in_expression_alias = true;
    bool allow_subqueries = true;
    bool enforce_final = false;
    bool allow_engine_udf = true;
    bool chain_views = false; ///< When set, next joinedTableOrFunction call picks a view (for MV chaining)
    /// The state of the distributed shapes, see DistributedShapes.cpp
    struct DistributedShapesState
    {
        /// The top query being generated gets the shapes that make a distributed plan diverge from the local one
        bool enabled = false;
        /// The last statement must run twice, so that automatic parallel replicas can decide on collected statistics
        bool repeat_statement = false;
        /// Tables read by the query being generated with the shapes, to read them again for self-joins
        std::vector<const SQLTable *> tables;
        /// Set once the tables of the shapes are created and filled, unset after any of their setup statements fails
        bool tables_created = false;
        /// The shaped query generated last writes its rows to its result file, and its two runs must return the same rows
        bool compare_runs = false;
    };
    DistributedShapesState shapes;

    uint32_t depth = 0;
    uint32_t width = 0;
    uint32_t database_counter = 0;
    uint32_t table_counter = 0;
    uint32_t function_counter = 0;
    uint32_t current_level = 0;
    uint32_t backup_counter = 0;
    uint32_t cache_counter = 0;
    uint32_t policy_counter = 0;
    uint32_t aliases_counter = 0;
    uint32_t id_counter = 0;
    uint32_t freeze_counter = 0;
    std::unordered_set<String> freeze_names;

    std::unordered_map<String, std::shared_ptr<SQLDatabase>> staged_databases;
    std::unordered_map<String, std::shared_ptr<SQLDatabase>> databases;
    std::unordered_map<String, SQLTable> staged_tables;
    std::unordered_map<String, SQLTable> tables;
    std::unordered_map<String, SQLView> staged_views;
    std::unordered_map<String, SQLView> views;
    std::unordered_map<String, SQLDictionary> staged_dictionaries;
    std::unordered_map<String, SQLDictionary> dictionaries;
    std::unordered_map<String, SQLFunction> staged_functions;
    std::unordered_map<String, SQLFunction> functions;
    std::unordered_map<uint32_t, CatalogBackup> backups;
    std::unordered_map<uint32_t, CatalogBackup> snapshots;
    std::unordered_map<String, SQLPolicy> staged_policies;
    std::unordered_map<String, SQLPolicy> policies;

    DB::Strings enum_values
        = {"'-1'",    "'0'",       "'1'",    "'10'",   "'1000'", "'is'",     "'was'",      "'are'",  "'be'",       "'have'", "'had'",
           "'were'",  "'can'",     "'said'", "'use'",  "','",    "'😀'",     "'😀😀😀😀'", "'名字'", "'兄弟姐妹'", "''",     "'\\n'",
           "x'c328'", "x'e28228'", "x'ff'",  "b'101'", "b'100'", "b'10001'", "' '",        "'c0'",   "'c1'",       "'11'"};
    std::vector<int8_t> enum8_ids
        = {-1,  -2,  -3,  -4,  -5,  -6,  -7,  -8,   -9,   -10,  -11, -12, -13, -14, -15, -16, -17, -18, -19, -20, -21,
           -22, -23, -24, -25, -26, -27, -28, -29,  -30,  -31,  -32, -33, -34, -35, -36, -37, -38, -39, -40, -41, -42,
           -43, -44, -45, -46, -47, -48, -49, -126, -127, -128, 0,   1,   2,   3,   4,   5,   6,   7,   8,   9,   10,
           11,  12,  13,  14,  15,  16,  17,  18,   19,   20,   21,  22,  23,  24,  25,  26,  27,  28,  29,  30,  31,
           32,  33,  34,  35,  36,  37,  38,  39,   40,   41,   42,  43,  44,  45,  46,  47,  48,  49,  125, 126, 127};
    std::vector<int16_t> enum16_ids
        = {-1,  -2,   -3,   -4,   -5,   -6,     -7,     -8,     -9,  -10, -11, -12, -13, -14, -15, -16,   -17,  -18, -19, -20, -21,
           -22, -23,  -24,  -25,  -26,  -27,    -28,    -29,    -30, -31, -32, -33, -34, -35, -36, -37,   -38,  -39, -40, -41, -42,
           -43, -126, -127, -128, -129, -32766, -32767, -32768, 0,   1,   2,   3,   4,   5,   6,   7,     8,    9,   10,  11,  12,
           13,  14,   15,   16,   17,   18,     19,     20,     21,  22,  23,  24,  25,  26,  27,  28,    29,   30,  31,  32,  33,
           34,  35,   36,   37,   38,   39,     40,     41,     42,  43,  44,  126, 127, 128, 129, 32766, 32767};

    std::vector<uint32_t> ids;
    std::vector<CHFunction> one_arg_funcs;
    std::vector<ColumnPathChain> entries;
    std::vector<ColumnPathChain> table_entries;
    std::vector<ColumnPathChain> remote_entries;
    std::vector<std::reference_wrapper<const ColumnPathChain>> filtered_entries;
    std::vector<std::reference_wrapper<SQLTable>> filtered_tables;
    std::vector<std::reference_wrapper<SQLView>> filtered_views;
    std::vector<std::reference_wrapper<SQLDictionary>> filtered_dictionaries;
    std::vector<std::reference_wrapper<std::shared_ptr<SQLDatabase>>> filtered_databases;
    std::vector<std::reference_wrapper<SQLFunction>> filtered_functions;
    std::vector<std::reference_wrapper<SQLPolicy>> filtered_policies;
    std::vector<std::reference_wrapper<const SQLRelation>> filtered_relations;

    std::unordered_map<uint32_t, std::unordered_map<String, SQLRelation>> ctes;
    std::unordered_map<uint32_t, QueryLevel> levels;

    void setAllowNotDetermistic(const bool value) { allow_not_deterministic = value; }
    void enforceFinal(const bool value) { enforce_final = value; }
    void generatingPeerQuery(const PeerQuery value) { peer_query = value; }
    void setAllowEngineUDF(const bool value) { allow_engine_udf = value; }
    void resetAliasCounter() { aliases_counter = 0; }

    enum class SQLOp
    {
        CreateTable = 0,
        CreateView,
        Drop,
        Insert,
        LightDelete,
        Truncate,
        OptimizeTable,
        CheckTable,
        DescTable,
        Exchange,
        Alter,
        SetValues,
        Attach,
        Detach,
        CreateDatabase,
        CreateFunction,
        SystemStmt,
        BackupOrRestore,
        CreateDictionary,
        Rename,
        LightUpdate,
        SelectQuery,
        Kill,
        ShowStatement,
        CreatePolicy,
        SnapshotQuery,
        CreateHypotheticalIndex,
        CreateHypotheticalProjection
    };

    enum class LitOp
    {
        LitHugeInt = 0,
        LitUHugeInt,
        LitInt,
        LitUInt,
        LitTime,
        LitDate,
        LitDateTime,
        LitDecimal,
        LitRandStr,
        LitUUID,
        LitIPv4,
        LitIPv6,
        LitGeo,
        LitStr,
        LitSpecial,
        LitJSON,
        LitNULLVal,
        LitFraction
    };

    enum class ExpOp
    {
        Literal = 0,
        ColumnRef,
        Predicate,
        CastExpr,
        UnaryExpr,
        IntervalExpr,
        ColumnsExpr,
        CondExpr,
        CaseExpr,
        SubqueryExpr,
        BinaryExpr,
        ArrayTupleExpr,
        FuncExpr,
        WindowFuncExpr,
        TableStarExpr,
        LambdaExpr,
        ProjectionExpr,
        DictExpr,
        JoinExpr,
        StarExpr,
        LitAggrState,
        LitReinterpret,
        LitAccurateCast
    };

    enum class PredOp
    {
        UnaryExpr = 0,
        BinaryExpr,
        BetweenExpr,
        InExpr,
        AnyExpr,
        IsTruthExpr,
        ExistsExpr,
        LikeExpr,
        SearchExpr,
        OtherExpr
    };

    enum class QueryOp
    {
        DerivatedTable = 0,
        CTE,
        Table,
        View,
        RemoteUDF,
        NumbersUDF,
        SystemTable,
        MergeUDF,
        ClusterUDF,
        LoopUDF,
        ValuesUDF,
        RandomDataUDF,
        Dictionary,
        URLEncodedTable,
        TableEngineUDF,
        RandomTableUDF,
        MergeIndexUDF,
        MergeProjectionUDF,
        MergeTextIndexUDF,
        MergeIndexAnalyzeUDF,
        MergeCodecBlockCountsUDF,
        FilesystemUDF,
        ObfuscateUDF
    };

    ProbabilityGenerator SQLGen;
    ProbabilityGenerator litGen;
    ProbabilityGenerator expGen;
    ProbabilityGenerator predGen;
    ProbabilityGenerator queryGen;
    std::vector<bool> SQLMask;
    std::vector<bool> litMask;
    std::vector<bool> expMask;
    std::vector<bool> predMask;
    std::vector<bool> queryMask;

    template <typename T>
    String setMergeTableParameter(RandomGenerator & rg, const String & initial);

    template <typename T>
    auto & getNextCollection()
    {
        if constexpr (std::is_same_v<T, SQLTable>)
        {
            return tables;
        }
        else if constexpr (std::is_same_v<T, SQLView>)
        {
            return views;
        }
        else if constexpr (std::is_same_v<T, SQLDictionary>)
        {
            return dictionaries;
        }
        else if constexpr (std::is_same_v<T, SQLFunction>)
        {
            return functions;
        }
        else if constexpr (std::is_same_v<T, SQLPolicy>)
        {
            return policies;
        }
        else
        {
            return databases;
        }
    }

public:
    template <typename T>
    bool collectionHas(const std::function<bool(const T &)> func)
    {
        auto & input = getNextCollection<T>();

        for (const auto & entry : input)
        {
            if (func(entry.second))
            {
                return true;
            }
        }
        return false;
    }

private:
    template <typename T>
    uint32_t collectionCount(const std::function<bool(const T &)> func)
    {
        uint32_t res = 0;
        auto & input = getNextCollection<T>();

        for (const auto & entry : input)
        {
            res += func(entry.second) ? 1 : 0;
        }
        return res;
    }

    template <typename T>
    std::vector<std::reference_wrapper<T>> & getNextCollectionResult()
    {
        if constexpr (std::is_same_v<T, SQLTable>)
        {
            return filtered_tables;
        }
        else if constexpr (std::is_same_v<T, SQLView>)
        {
            return filtered_views;
        }
        else if constexpr (std::is_same_v<T, SQLDictionary>)
        {
            return filtered_dictionaries;
        }
        else if constexpr (std::is_same_v<T, SQLFunction>)
        {
            return filtered_functions;
        }
        else if constexpr (std::is_same_v<T, SQLPolicy>)
        {
            return filtered_policies;
        }
        else
        {
            return filtered_databases;
        }
    }

    template <typename T>
    std::optional<String> setTableSystemStatement(RandomGenerator & rg, const std::function<bool(const T &)> & f, ExprSchemaTable * est)
    {
        const T & t = rg.pickRandomly(filterCollection<T>(f));

        t.setName(est, false);
        return t.getCluster();
    }

    uint32_t totalHypotheticalIndexes() const
    {
        uint32_t res = 0;

        for (const auto & [_, t] : tables)
        {
            res += static_cast<uint32_t>(t.hypothetical_indexes.size());
        }
        return res;
    }

    uint32_t totalHypotheticalProjections() const
    {
        uint32_t res = 0;

        for (const auto & [_, t] : tables)
        {
            res += static_cast<uint32_t>(t.hypothetical_projections.size());
        }
        return res;
    }

public:
    template <typename T>
    std::vector<std::reference_wrapper<T>> & filterCollection(std::function<bool(T &)> func)
    {
        auto & input = getNextCollection<T>();
        auto & res = getNextCollectionResult<T>();

        res.clear();
        for (auto & entry : input)
        {
            if (func(entry.second))
            {
                res.emplace_back(std::ref<T>(entry.second));
            }
        }
        return res;
    }

private:
    static String getNameFromProto(const String & name)
    {
        /// Strip the LakeCatalog "test." prefix if present, return the name which is the map key.
        return startsWith(name, "test.") ? name.substr(5) : name;
    }

    /// Appends the setting `prop` with value `val` to `svs`
    static SetValue * appendSetting(SettingValues * svs, const String & prop, const String & val)
    {
        SetValue * sv = svs->has_set_value() ? svs->add_other_values() : svs->mutable_set_value();

        sv->set_property(prop);
        sv->set_value(val);
        return sv;
    }

    static bool hasSetting(const SettingValues & svs, const String & name)
    {
        return (svs.has_set_value() && svs.set_value().property() == name)
            || std::any_of(
                   svs.other_values().begin(), svs.other_values().end(), [&](const SetValue & sv) { return sv.property() == name; });
    }

    String getNextAlias(RandomGenerator & rg);
    void columnPathRef(const ColumnPathChain & entry, Expr * expr) const;
    void columnPathRef(const ColumnPathChain & entry, ColumnPath * cp) const;
    void entryOrConstant(RandomGenerator & rg, const ColumnPathChain & entry, Expr * expr);
    void colRefOrExpression(RandomGenerator & rg, const SQLRelation & rel, const SQLBase & b, const ColumnPathChain & entry, Expr * expr);
    String nextComment(RandomGenerator & rg) const;
    SQLRelation createTableRelation(RandomGenerator & rg, bool allow_internal_cols, const String & rel_name, const SQLTable & t);
    void addTableRelation(RandomGenerator & rg, bool allow_internal_cols, const String & rel_name, const SQLTable & t);
    SQLRelation createViewRelation(const String & rel_name, const SQLView & v);
    void addViewRelation(const String & rel_name, const SQLView & v);
    void addDictionaryRelation(const String & rel_name, const SQLDictionary & d);
    String strAppendAnyValue(RandomGenerator & rg, bool allow_cast, SQLType * tp);
    void flatTableColumnPath(
        uint32_t flags, const std::unordered_map<String, SQLColumn> & cols, std::function<bool(const SQLColumn & c)> col_filter);
    void flatColumnPath(uint32_t flags, const std::unordered_map<uint32_t, std::unique_ptr<SQLType>> & centries);
    void addRandomRelation(RandomGenerator & rg, std::optional<String> rel_name, uint32_t ncols, Expr * expr);
    void generateStorage(RandomGenerator & rg, Storage * store) const;
    void generateTableExpression(RandomGenerator & rg, std::optional<SQLRelation> & rel, bool use_global_agg, bool pred, Expr * expr);
    /// Runs `gen` in a fresh query level over `rel`, `allow_subqueries` is redrawn only when `draw_subqueries`
    void generateTableExpressionWith(
        RandomGenerator & rg, std::optional<SQLRelation> & rel, bool use_global_agg, bool draw_subqueries, const std::function<void()> & gen);
    void generateTTLExpression(RandomGenerator & rg, const std::optional<SQLTable> & t, Expr * ttl_expr);
    void generateNextTTL(RandomGenerator & rg, const std::optional<SQLTable> & t, const TableEngine * te, TTLExpr * ttl_expr);
    void generateNextStatistics(RandomGenerator & rg, ColumnStatistics * cstats);
    void pickUpNextCols(RandomGenerator & rg, const SQLTable & t, ColumnPathList * clist);
    void addTableColumnInternal(
        RandomGenerator & rg, SQLTable & t, bool modify, bool is_pk, ColumnSpecial special, SQLColumn & col, ColumnDef * cd);
    String addTableColumn(
        RandomGenerator & rg, SQLTable & t, uint32_t cname, bool staged, bool modify, bool is_pk, ColumnSpecial special, ColumnDef * cd);
    void addTableIndex(RandomGenerator & rg, SQLTable & t, IndexUsage usage, IndexDef * idef);
    void addTableProjection(RandomGenerator & rg, SQLTable & t, ProjectionUsage usage, ProjectionDef * pdef);
    void addTableConstraint(RandomGenerator & rg, SQLTable & t, ConstraintDef * cdef);
    void addTableCodec(RandomGenerator & rg, const SQLTable & t, ColumnCodec * cc);
    void addTimeSeriesColumn(RandomGenerator & rg, SQLTable & t, const String & name, ColumnDef * cd);
    void addTimeSeriesInnerColumns(RandomGenerator & rg, TimeSeriesTarget target, TableDef * tdef);
    void generateTableKey(RandomGenerator & rg, const SQLRelation & rel, const SQLBase & b, bool allow_asc_desc, TableKey * tkey);
    void setClusterClause(RandomGenerator & rg, const std::optional<String> & cluster, Cluster * clu, bool force = false) const;
    void setDatabaseClusterClause(RandomGenerator & rg, const std::shared_ptr<SQLDatabase> & db, Cluster * clu) const;
    void setClusterInfo(RandomGenerator & rg, SQLBase & b) const;
    template <typename T>
    void randomEngineParams(RandomGenerator & rg, std::optional<SQLRelation> & rel, T * te);
    void generateMergeTreeEngineDetails(
        RandomGenerator & rg, const SQLRelation & rel, SQLBase & b, bool add_pkey, const std::optional<String> & inline_pkey, TableEngine * te);
    /// Returns true when the columns of the model were copied from a target table
    bool generateEngineDetails(
        RandomGenerator & rg,
        const SQLRelation & rel,
        SQLBase & b,
        bool add_pkey,
        TableEngine * te,
        const std::optional<String> & inline_pkey = std::nullopt);

    DatabaseEngineValues getNextDatabaseEngine(RandomGenerator & rg, const SQLDatabase & d);
    void generateDatabaseEngineDetails(RandomGenerator & rg, SQLDatabase & d, DatabaseEngine * de);
    void getNextTableEngine(RandomGenerator & rg, bool use_external_integrations, SQLBase & b);
    void setRandomShardKey(RandomGenerator & rg, const std::optional<SQLTable> & t, Expr * expr);
    void getNextPeerTableDatabase(RandomGenerator & rg, SQLBase & b);

    void generateNextRefreshableView(RandomGenerator & rg, bool allow_incremental, RefreshableView * rv);
    void generateNextCreateView(RandomGenerator & rg, CreateView * cv);
    void generateNextCreateDictionary(RandomGenerator & rg, CreateDictionary * cd);
    void generateNextCreatePolicy(RandomGenerator & rg, bool row, CreatePolicy * crp);
    bool hasTable(const String & tkey) const { return tables.contains(tkey); }
    const SQLTable & lookupTable(const String & tkey) const { return tables.at(tkey); }
    void dropHypotheticalObject(RandomGenerator & rg, SQLObject sobject, Drop * dp);
    void generateNextDrop(RandomGenerator & rg, Drop * dp);
    void generateInsertToTable(RandomGenerator & rg, const SQLTable & t, bool in_parallel, std::optional<uint64_t> rows, Insert * ins);
    void generateNextInsert(RandomGenerator & rg, bool in_parallel, Insert * ins);
    /// `keep_count` skips special columns such as `is_deleted` or a TTL one, so `count` with `FINAL` does not change
    void generateNextUpdate(RandomGenerator & rg, const SQLTable & t, Update * upt, bool keep_count = false);
    void generateNextDelete(RandomGenerator & rg, const SQLTable & t, Delete * del);
    template <typename T>
    void generateNextUpdateOrDeleteOnTable(RandomGenerator & rg, const SQLTable & t, T * st, bool keep_count = false);
    template <typename T>
    void generateNextUpdateOrDelete(RandomGenerator & rg, T * st);
    void generateNextTruncate(RandomGenerator & rg, Truncate * trunc);
    void generateNextOptimizeTableInternal(RandomGenerator & rg, const SQLTable & t, bool strict, OptimizeTable * ot);
    void generateNextOptimizeTable(RandomGenerator & rg, OptimizeTable * ot);
    void generateNextCheckTable(RandomGenerator & rg, CheckTable * ct);
    bool tableOrFunctionRef(RandomGenerator & rg, const SQLTable & t, bool allow_remote_cluster, TableOrFunction * tof);
    void generateNextDescTable(RandomGenerator & rg, DescribeStatement * dt);
    void generateNextRename(RandomGenerator & rg, Rename * ren);
    void generateNextExchange(RandomGenerator & rg, Exchange * exc);
    void generateNextKill(RandomGenerator & rg, Kill * kil);
    void generateUptDelWhere(RandomGenerator & rg, const SQLTable & t, Expr * expr);
    void generateUpdateSets(
        RandomGenerator & rg, const SQLTable & t, UpdateSet * first, std::function<UpdateSet *()> add_next, bool keep_count = false);
    std::optional<String>
    alterSingleTable(RandomGenerator & rg, SQLTable & t, uint32_t nalters, bool no_oracle, bool in_parallel, Alter * at);
    void generateAlter(RandomGenerator & rg, bool in_parallel, Alter * at);
    void generateHotTableSettingsValues(RandomGenerator & rg, bool create, SettingValues * vals);
    void generateSettingValues(RandomGenerator & rg, const std::unordered_map<String, CHSetting> & settings, SettingValues * vals);
    void generateSettingValues(
        RandomGenerator & rg, const std::unordered_map<String, CHSetting> & settings, size_t nvalues, SettingValues * vals);
    void generateHotTableSettingList(RandomGenerator & rg, SettingList * sl);
    void generateSettingList(RandomGenerator & rg, const std::unordered_map<String, CHSetting> & settings, SettingList * sl);
    void generateAttach(RandomGenerator & rg, Attach * att);
    void generateDetach(RandomGenerator & rg, Detach * det);
    /// ATTACH takes a detached object, DETACH one of a kind with more than 3 attached. Returns its cluster
    template <typename S>
    std::optional<String> pickAttachOrDetachObject(RandomGenerator & rg, bool attach, S * stmt);
    void generateNextCreateFunction(RandomGenerator & rg, CreateFunction * cf);
    void generateNextSystemStatement(RandomGenerator & rg, bool allow_table_statements, SystemCommand * sc);
    void generateNextShowStatement(RandomGenerator & rg, ShowStatement * st);

    void generateLikeExpr(RandomGenerator & rg, Expr * expr);
    static String generateLikeEscape(RandomGenerator & rg);
    Expr * generatePartialSearchExpr(RandomGenerator & rg, Expr * expr) const;
    void addFieldAccess(RandomGenerator & rg, Expr * expr, uint32_t nested_prob);
    void addColNestedAccess(RandomGenerator & rg, ExprColumn * expr, uint32_t nested_prob);
    void addSargableColRef(RandomGenerator & rg, const SQLRelationCol & rel_col, Expr * expr);
    void refColumn(RandomGenerator & rg, const GroupCol & gcol, Expr * expr);
    void generateSubquery(RandomGenerator & rg, ExplainQuery * eq);
    void generateColRef(RandomGenerator & rg, Expr * expr);
    void generateLiteralValueInternal(RandomGenerator & rg, bool complex, Expr * expr);
    void generateLiteralValue(RandomGenerator & rg, bool complex, Expr * expr);
    void generatePredicate(RandomGenerator & rg, Expr * expr);
    void generateFrameBound(RandomGenerator & rg, Expr * expr);
    void generateWindowDefinition(RandomGenerator & rg, WindowDefn * wdef);
    void generateExpression(RandomGenerator & rg, Expr * expr);
    void generateLambdaCall(RandomGenerator & rg, uint32_t nparams, LambdaExpr * lexpr);
    void generateFuncComposition(RandomGenerator & rg, uint32_t nparams, FuncComposition * comp);
    void generateFuncCall(RandomGenerator & rg, bool allow_funcs, bool allow_aggr, SQLFuncCall * func_call);
    uint32_t generateArgList(RandomGenerator & rg, uint32_t min_args, uint32_t max_args, const std::function<Expr *()> & next_arg);
    void generateTableFuncCall(RandomGenerator & rg, SQLTableFuncCall * tfunc_call);
    /// Width left before `fc.max_width`, 0 once it is reached or exceeded
    uint32_t remainingWidth() const { return width < fc.max_width ? fc.max_width - width : 0; }
    void prepareNextExplain(RandomGenerator & rg, ExplainQuery * eq);
    void generateOrderBy(RandomGenerator & rg, uint32_t ncols, bool allow_settings, bool is_window, OrderByStatement * ob);
    void generateLimitExpr(RandomGenerator & rg, Expr * expr);
    void generateLimitBy(RandomGenerator & rg, LimitByStatement * ls);
    void generateLimit(RandomGenerator & rg, bool has_order_by, LimitStatement * lim);
    void generateOffset(RandomGenerator & rg, bool has_order_by, bool has_limit, OffsetStatement * off);
    void generateGroupByExpr(
        RandomGenerator & rg,
        bool enforce_having,
        uint32_t offset,
        uint32_t ncols,
        const std::vector<SQLRelationCol> & available_cols,
        std::vector<GroupCol> & gcols,
        Expr * expr);
    bool generateGroupBy(RandomGenerator & rg, uint32_t ncols, bool enforce_having, bool allow_settings, SelectStatementCore * ssc);
    void addWhereSide(RandomGenerator & rg, const std::vector<GroupCol> & available_cols, SQLType * tp, ColumnSpecial special, Expr * expr);
    void generateWherePredicate(RandomGenerator & rg, Expr * expr);
    void addJoinClause(RandomGenerator & rg, Expr * expr);
    void generateArrayJoin(RandomGenerator & rg, ArrayJoin * aj);
    void withoutScratchLists(const std::function<void()> & fn);
    void generateDefaultExpression(RandomGenerator & rg, const SQLTable & t, bool allow_internal_cols, Expr * expr);
    void generateDefaultModifier(RandomGenerator & rg, DModifier dmod, DefaultModifier * def_value, const std::function<void(Expr *)> & gen);
    String nextStructureColumnType(
        RandomGenerator & rg, SQLType * tp, const String & type_name, const SQLTable * t, bool nested, bool any_modifier);
    String getTableStructure(RandomGenerator & rg, const SQLTable & t, const String & path, bool escape);
    void setTableFunction(RandomGenerator & rg, TableFunctionUsage usage, const SQLTable & t, TableFunction * tfunc);
    String getNextTestingAddress(RandomGenerator & rg, bool secure) const;
    String getNextRandomServerAddresses(RandomGenerator & rg, bool secure);
    String getNextHTTPURL(RandomGenerator & rg, bool secure);
    template <typename T>
    void addRandomHTTPHeaders(RandomGenerator & rg, const bool is_write, T * func)
    {
        static const std::array<const char *, 5> encodings = {"gzip", "zstd", "br", "deflate", "lz4"};
        static const std::array<const char *, 4> user_agents = {"BuzzHouse", "curl/8.5.0", "Mozilla/5.0", ""};
        static const std::array<const char *, 4> origins = {"http://localhost", "https://example.com", "null", ""};
        /// Mostly a valid W3C `traceparent`, which starts an OpenTelemetry trace, otherwise a malformed one
        const String traceparent = fmt::format(
            "{}-{}-{}-0{}",
            rg.nextSmallNumber() < 9 ? "00" : "ff",
            rg.nextHexBytes(rg.nextSmallNumber() < 9 ? 16 : 8),
            rg.nextHexBytes(8),
            rg.nextBool() ? "1" : "0");
        std::vector<std::pair<const char *, String>> candidates = {
            {"Accept-Encoding", String(rg.pickRandomly(encodings))},
            {"X-ClickHouse-Quota", "q" + std::to_string(rg.nextSmallNumber())},
            {"X-ClickHouse-Database",
             collectionHas<std::shared_ptr<SQLDatabase>>(attached_databases)
                 ? rg.pickRandomly(filterCollection<std::shared_ptr<SQLDatabase>>(attached_databases)).get()->getName()
                 : "default"},
            {"traceparent", traceparent},
            {"tracestate", "buzzhouse=" + rg.nextHexBytes(4)},
            {"User-Agent", String(rg.pickRandomly(user_agents))},
            {"Referer", rg.nextBool() ? "http://localhost:8123/play" : "https://example.com/"},
            {"Origin", String(rg.pickRandomly(origins))},
        };
        /// A custom `Content-Encoding` does not compress the request body, so the receiver fails to decode a write
        if (!is_write)
        {
            candidates.emplace_back("Content-Encoding", String(rg.pickRandomly(encodings)));
        }
        std::shuffle(candidates.begin(), candidates.end(), rg.generator);
        for (const auto & [name, value] : candidates)
        {
            if (rg.nextSmallNumber() < 4)
            {
                auto * hdr = func->add_http_headers();
                hdr->set_name(name);
                hdr->set_value(value);
            }
        }
    }
    struct FromSourceInfo
    {
        bool supports_final = false;
        bool supports_sample = false;
    };
    FromSourceInfo joinedTableOrFunction(
        RandomGenerator & rg, const String & rel_name, uint32_t allowed_clauses, bool under_remote, TableOrFunction * tof);
    void generateFromElement(RandomGenerator & rg, uint32_t allowed_clauses, TableOrSubquery * tos);
    void generateJoinConstraint(RandomGenerator & rg, JoinConstraint * jc);
    /// Runs `fn` with the query levels and CTEs of the outer query out of scope, then restores them
    void withoutOuterScope(const std::function<void()> & fn);
    /// Names `func` `cluster_name` with its cluster clause for a table on a cluster, otherwise `plain_name`
    template <typename T, typename N>
    void setClusterOrPlainFunc(RandomGenerator & rg, const std::optional<String> & cluster, const N cluster_name, const N plain_name, T * func) const
    {
        const bool on_cluster = cluster.has_value() && (!this->allow_not_deterministic || rg.nextSmallNumber() < 7);

        func->set_fname(on_cluster ? cluster_name : plain_name);
        if (on_cluster)
        {
            setClusterClause(rg, cluster, func->mutable_cluster(), true);
        }
    }
    void generateDerivedTable(
        RandomGenerator & rg,
        SQLRelation & rel,
        uint32_t allowed_clauses,
        uint32_t ncols,
        bool backup,
        std::optional<String> recursive,
        Select * sel);
    /* Returns the number of from elements generated */
    uint32_t generateFromStatement(RandomGenerator & rg, uint32_t allowed_clauses, FromStatement * ft);
    void addCTEs(RandomGenerator & rg, uint32_t allowed_clauses, CTEs * qctes);
    void addWindowDefs(RandomGenerator & rg, SelectStatementCore * ssc);
    bool generateStarSelect(RandomGenerator & rg, uint32_t ncols, uint32_t allowed_clauses, Select * sel);
    void generateSelect(
        RandomGenerator & rg,
        bool top,
        bool force_global_agg,
        uint32_t ncols,
        uint32_t allowed_clauses,
        std::optional<String> recursive,
        Select * sel);
    void generateExprIn(RandomGenerator & rg, bool allow_empty, ExprInType * expr);

    void generateTopSelect(RandomGenerator & rg, bool force_global_agg, uint32_t allowed_clauses, TopSelect * ts);
    /// A copy of the mask of an op generator with only the given ops left enabled. The masks are not changed in place:
    /// some of their entries are never reset, and others are read elsewhere
    template <typename Op>
    static std::vector<bool> maskOnly(const std::vector<bool> & mask, const std::initializer_list<Op> ops)
    {
        std::vector<bool> res(mask.size(), false);

        for (const Op op : ops)
        {
            const auto i = static_cast<size_t>(op);

            res[i] = mask[i];
        }
        return res;
    }
    /// Rules that target the differences between local and distributed execution, see DistributedShapes.cpp
    void injectDistributedShapes(RandomGenerator & rg, google::protobuf::Message & message, bool in_subquery);
    void addParallelReplicasSettings(RandomGenerator & rg, SettingValues * svs);
    std::vector<std::pair<String, String>> parallelReplicasSettings(RandomGenerator & rg);
    void generateNextExplain(RandomGenerator & rg, bool in_parallel, ExplainQuery * eq);
    void generateNextQuery(RandomGenerator & rg, bool in_parallel, SQLQueryInner * sq);

    std::tuple<std::unique_ptr<SQLType>, Integers> randomIntType(RandomGenerator & rg, uint64_t allowed_types);
    std::tuple<std::unique_ptr<SQLType>, FloatingPoints> randomFloatType(RandomGenerator & rg, uint64_t allowed_types);
    std::tuple<std::unique_ptr<SQLType>, Dates> randomDateType(RandomGenerator & rg, uint64_t allowed_types) const;
    /// An integer, date or date-time type, as a version column or a dictionary range needs
    std::unique_ptr<SQLType> randomIntOrDateType(RandomGenerator & rg, uint64_t allowed_types, BottomTypeName * tp);
    std::unique_ptr<SQLType> randomTimeType(RandomGenerator & rg, uint64_t allowed_types, TimeTp * dt) const;
    std::unique_ptr<SQLType> randomDateTimeType(RandomGenerator & rg, uint64_t allowed_types, DateTimeTp * dt) const;
    std::unique_ptr<SQLType> randomDecimalType(RandomGenerator & rg, uint64_t allowed_types, BottomTypeName * tp) const;
    std::unique_ptr<SQLType> randomAggregateType(RandomGenerator & rg, bool simple, BottomTypeName * tp);
    std::unique_ptr<SQLType> bottomType(RandomGenerator & rg, uint64_t allowed_types, bool low_card, BottomTypeName * tp);
    std::vector<EnumValue> setRandomEnumValues(RandomGenerator & rg, bool bits16, EnumDef * edef);

    void dropTable(bool staged, bool drop_peer, const String & tkey);
    void dropDatabase(const String & dbkey, bool all);

    void generateNextTablePartition(
        RandomGenerator & rg, uint32_t allow_parts, bool detached, bool supports_all, const SQLTable & t, PartitionExpr * pexpr);
    /// Half of the times restricts `stmt` to a partition, UPDATE and DELETE sometimes to a list of them
    template <typename T>
    void maybeSinglePartition(RandomGenerator & rg, const SQLTable & t, T * stmt);

    void setBackupOut(RandomGenerator & rg, BackupOut * bout);
    void generateNextBackup(RandomGenerator & rg, BackupRestore * br);
    void generateNextRestore(RandomGenerator & rg, BackupRestore * br);
    void generateNextBackupOrRestore(RandomGenerator & rg, BackupRestore * br);
    void generateNextSnapshot(RandomGenerator & rg, SnapshotQuery * sq);
    void generateNextCreateHypotheticalIndex(RandomGenerator & rg, CreateHypotheticalIndex * hi);
    void generateNextCreateHypotheticalProjection(RandomGenerator & rg, CreateHypotheticalProjection * hp);
    void updateGeneratorFromSingleQuery(const SingleSQLQuery & sq, ExternalIntegrations & ei, bool success);

    template <typename T>
    void exchangeObjects(const String & tkey1, const String & tkey2);
    template <typename T>
    void renameObjects(const String & old_key, const String & new_key, const std::optional<String> & new_db);
    template <typename T>
    void attachOrDetachObject(const String & tkey, DetachStatus status);

    template <typename T, typename U>
    void setObjectStoreParams(RandomGenerator & rg, const T & b, U * source)
    {
        uint32_t added_path = 0;
        uint32_t added_format = 0;
        uint32_t added_compression = 0;
        uint32_t added_partition_strategy = 0;
        uint32_t added_partition_columns_in_data_file = 0;
        uint32_t added_structure = 0;
        uint32_t added_storage_class_name = 0;
        const uint32_t toadd_path = 1;
        const uint32_t toadd_format = (b.file_format.has_value() && !this->allow_not_deterministic)
            || (this->allow_not_deterministic && rg.nextMediumNumber() < 91);
        const uint32_t toadd_compression
            = (b.file_comp.has_value() && !this->allow_not_deterministic) || (this->allow_not_deterministic && rg.nextMediumNumber() < 51);
        const uint32_t toadd_partition_strategy = (b.partition_strategy.has_value() && !this->allow_not_deterministic)
            || ((b.isS3Engine() || b.isAzureEngine()) && this->allow_not_deterministic && rg.nextMediumNumber() < 21);
        const uint32_t toadd_partition_columns_in_data_file
            = (b.partition_columns_in_data_file.has_value() && !this->allow_not_deterministic)
            || ((b.isS3Engine() || b.isAzureEngine()) && this->allow_not_deterministic && rg.nextMediumNumber() < 21);
        const uint32_t toadd_storage_class_name = (b.storage_class_name.has_value() && !this->allow_not_deterministic)
            || (b.isS3Engine() && this->allow_not_deterministic && rg.nextMediumNumber() < 21);
        const uint32_t toadd_structure = !std::is_same_v<U, TableEngine> && (!this->allow_not_deterministic || rg.nextMediumNumber() < 91);
        const uint32_t total_to_add = toadd_path + toadd_format + toadd_compression + toadd_partition_strategy
            + toadd_partition_columns_in_data_file + toadd_storage_class_name + toadd_structure;
        /// Picked first, so the structure can declare the partition keys of a hive path
        const String path = b.getTablePath(rg, this->allow_not_deterministic);

        for (uint32_t i = 0; i < total_to_add; i++)
        {
            KeyValuePair * next = nullptr;
            const uint32_t add_path = 4 * static_cast<uint32_t>(added_path < toadd_path);
            const uint32_t add_format = 4 * static_cast<uint32_t>(added_format < toadd_format);
            const uint32_t add_compression = 4 * static_cast<uint32_t>(added_compression < toadd_compression);
            const uint32_t add_partition_strategy = 2 * static_cast<uint32_t>(added_partition_strategy < toadd_partition_strategy);
            const uint32_t add_partition_columns_in_data_file
                = 2 * static_cast<uint32_t>(added_partition_columns_in_data_file < toadd_partition_columns_in_data_file);
            const uint32_t add_storage_class_name = 2 * static_cast<uint32_t>(added_storage_class_name < toadd_storage_class_name);
            const uint32_t add_structure = 4 * static_cast<uint32_t>(added_structure < toadd_structure);

            if constexpr (std::is_same_v<U, TableEngine>)
            {
                next = source->add_params()->mutable_kvalue();
            }
            else
            {
                next = source->add_params();
            }
            rg.pickWeighted(
                {{add_path,
                  [&]
                  {
                      /// Path to the bucket
                      next->set_key(
                          b.isOnS3() ? (b.getLakeCatalog() == LakeCatalog::None ? "filename" : "url")
                                     : (b.isOnAzure() ? "blob_path" : "path"));
                      next->set_value(path);
                      added_path++;
                  }},
                 {add_format,
                  [&]
                  {
                      /// Format
                      const String next_format
                          = (b.file_format.has_value() && (!this->allow_not_deterministic || rg.nextMediumNumber() < 81))
                          ? b.file_format.value()
                          : rg.pickRandomly(fc.in_out_formats);

                      next->set_key("format");
                      next->set_value(next_format);
                      added_format++;
                  }},
                 {add_compression,
                  [&]
                  {
                      /// Compression
                      const String next_compression
                          = (b.file_comp.has_value() && (!this->allow_not_deterministic || rg.nextMediumNumber() < 81))
                          ? b.file_comp.value()
                          : rg.pickRandomly(compressionMethods);

                      next->set_key("compression");
                      next->set_value(next_compression);
                      added_compression++;
                  }},
                 {add_partition_strategy,
                  [&]
                  {
                      /// Partition strategy
                      const String next_ps
                          = (b.partition_strategy.has_value() && (!this->allow_not_deterministic || rg.nextMediumNumber() < 81))
                          ? b.partition_strategy.value()
                          : (rg.nextBool() ? "wildcard" : "hive");

                      next->set_key("partition_strategy");
                      next->set_value(next_ps);
                      added_partition_strategy++;
                  }},
                 {add_partition_columns_in_data_file,
                  [&]
                  {
                      /// Partition columns in data file
                      const String next_pcdf
                          = (b.partition_columns_in_data_file.has_value() && (!this->allow_not_deterministic || rg.nextMediumNumber() < 81))
                          ? b.partition_columns_in_data_file.value()
                          : (rg.nextBool() ? "1" : "0");

                      next->set_key("partition_columns_in_data_file");
                      next->set_value(next_pcdf);
                      added_partition_columns_in_data_file++;
                  }},
                 {add_storage_class_name,
                  [&]
                  {
                      /// Storage class name in S3
                      const String next_scn
                          = (b.storage_class_name.has_value() && (!this->allow_not_deterministic || rg.nextMediumNumber() < 81))
                          ? b.storage_class_name.value()
                          : (rg.nextBool() ? "STANDARD" : "INTELLIGENT_TIERING");

                      next->set_key("storage_class_name");
                      next->set_value(next_scn);
                      added_storage_class_name++;
                  }},
                 {add_structure,
                  [&]
                  {
                      /// Structure for table function
                      next->set_key("structure");
                      if constexpr (std::is_same_v<U, TableEngine>)
                      {
                          UNREACHABLE();
                      }
                      else
                      {
                          next->set_value(getTableStructure(rg, b, path, false));
                      }
                      added_structure++;
                  }}});
        }
    }

public:
    void addWhereFilter(RandomGenerator & rg, const std::vector<GroupCol> & available_cols, Expr * expr);

    std::unique_ptr<SQLType> randomNextType(RandomGenerator & rg, uint64_t allowed_types, uint32_t & col_counter, TopTypeName * tp);
    /// `randomNextType` with `next_type_mask` set to `mask` during the call
    std::unique_ptr<SQLType> randomNextTypeWithMask(RandomGenerator & rg, uint64_t mask, TopTypeName * tp);

    const std::function<bool(const std::shared_ptr<SQLDatabase> &)> attached_databases
        = [](const std::shared_ptr<SQLDatabase> & d) { return d->isAttached(); };
    const std::function<bool(const SQLTable &)> attached_tables = [](const SQLTable & t) { return t.isAttached(); };
    const std::function<bool(const SQLTable &)> insertable_tables
        = [](const SQLTable & t) { return t.isAttached() && !t.isNotWritableEngine(); };
    const std::function<bool(const SQLView &)> attached_views = [](const SQLView & v) { return v.isAttached(); };
    const std::function<bool(const SQLDictionary &)> attached_dictionaries = [](const SQLDictionary & d) { return d.isAttached(); };
    const std::function<bool(const SQLTable &)> has_mergeable_tables
        = [](const SQLTable & t) { return t.isAttached() && t.isMergeTreeFamily(true) && t.can_run_merges; };
    /// The tables of the fuzzer a shaped query may read. The runs that read them are not compared, so they need not be
    /// deterministic. The replicas do not see the temporary tables of the session
    const std::function<bool(const SQLTable &)> attached_shape_tables
        = [](const SQLTable & t) { return t.isAttached() && t.isMergeTreeFamily(true) && !t.is_temp; };
    /// Hypothetical (WHAT-IF) indexes and projections are only supported on MergeTree family tables
    /// whose `StorageID` resolves to a non-nil UUID: tables in `Ordinary` and `Shared` databases
    /// (including the default database on cloud runs) have none, and the interpreter rejects
    /// them with `NOT_IMPLEMENTED`
    const std::function<bool(const SQLTable &)> attached_tables_for_create_hypotheticals
        = [&cloud = this->supports_cloud_features](const SQLTable & t)
    {
        const bool has_table_uuid = t.db ? (!t.db->isOrdinaryDatabase() && !t.db->isSharedDatabase()) : !cloud;

        return t.isAttached() && t.isMergeTreeFamily(true) && has_table_uuid;
    };
    const std::function<bool(const SQLTable &)> attached_tables_for_drop_hypothetical_index
        = [](const SQLTable & t) { return t.isAttached() && !t.hypothetical_indexes.empty(); };
    const std::function<bool(const SQLTable &)> attached_tables_for_drop_hypothetical_projection
        = [](const SQLTable & t) { return t.isAttached() && !t.hypothetical_projections.empty(); };

    void clearHypotheticalIndexes()
    {
        for (auto & [_, t] : tables)
        {
            t.hypothetical_indexes.clear();
        }
    }

    void clearHypotheticalProjections()
    {
        for (auto & [_, t] : tables)
        {
            t.hypothetical_projections.clear();
        }
    }

    /// Hypothetical objects are session scoped on the server, so they are all gone after a reconnect
    void clearHypotheticals()
    {
        clearHypotheticalIndexes();
        clearHypotheticalProjections();
    }

    /// Temporary tables and views are session scoped on the server too, so they are all gone after a reconnect
    void dropTemporaryObjects();

    const std::function<bool(const SQLTable &)> attached_tables_to_test_format = [](const SQLTable & t)
    { return t.isAttached() && !t.isNotTruncableEngine() && t.engine.value != TableEngineValues::GenerateRandom; };
    const std::function<bool(const SQLTable &)> attached_tables_to_compare_content = [](const SQLTable & t)
    {
        /// Collapsing FINAL depends on the merge order of arbitrary signs, also behind an Alias
        return t.isAttached() && !t.hasEngine(TableEngineValues::CollapsingMergeTree, true)
            && !t.hasEngine(TableEngineValues::VersionedCollapsingMergeTree, true) && t.isDeterministic();
    };
    const std::function<bool(const SQLTable &)> attached_tables_for_table_peer_oracle
        = [](const SQLTable & t) { return t.isAttached() && !t.isNotTruncableEngine() && t.isDeterministic(); };
    const std::function<bool(const SQLTable &)> attached_tables_for_clickhouse_table_peer_oracle
        = [](const SQLTable & t) { return t.isAttached() && !t.isNotTruncableEngine() && t.hasClickHousePeer(); };
    /// The names are sent in a JSON body to the harness, which only accepts valid UTF-8. A table can get
    /// a nasty identifier with invalid UTF-8 after a `RENAME`, so skip it instead of failing the external call.
    /// The harness also doesn't follow a `RENAME` or an `EXCHANGE`: it fails to find a lake or a file table
    /// under a name other than the one the table was registered with, so skip such a table as well.
    const std::function<bool(const SQLTable &)> attached_tables_for_external_call = [](const SQLTable & t)
    {
        const auto is_valid_utf8
            = [](const String & s) { return DB::UTF8::isValidUTF8(reinterpret_cast<const ::UInt8 *>(s.data()), s.size()) != 0; };
        return t.isAttached() && t.integration == IntegrationCall::Dolor && is_valid_utf8(t.getBaseName(false))
            && is_valid_utf8(t.getDatabaseName()) && t.isKnownToDolorByCurrentName();
    };
    const std::function<bool(const SQLDictionary &)> attached_dictionaries_to_compare_content
        = [](const SQLDictionary & d) { return d.isAttached() && d.isDeterministic(); };
    const std::function<bool(const SQLView &)> attached_views_to_compare_content
        = [](const SQLView & v) { return v.isAttached() && v.isDeterministic(); };
    bool rowPolicyForOracle(const SQLPolicy & p) const;

    const std::function<bool(const std::shared_ptr<SQLDatabase> &)> detached_databases
        = [](const std::shared_ptr<SQLDatabase> & d) { return d->isDettached(); };
    const std::function<bool(const SQLTable &)> detached_tables = [](const SQLTable & t) { return t.isDettached(); };
    const std::function<bool(const SQLView &)> detached_views = [](const SQLView & v) { return v.isDettached(); };
    const std::function<bool(const SQLDictionary &)> detached_dictionaries = [](const SQLDictionary & d) { return d.isDettached(); };
    const std::function<bool(const std::shared_ptr<SQLDatabase> &)> replicated_databases
        = [](const std::shared_ptr<SQLDatabase> & db) { return db->isAttached() && (db->shard_counter > 0 || db->replica_counter > 0); };
    const std::function<bool(const SQLTable &)> replicated_tables
        = [](const SQLTable & t) { return t.isAttached() && (t.shard_counter > 0 || t.replica_counter > 0); };

    template <typename T>
    std::function<bool(const T &)> hasTableOrView(const SQLBase & b) const
    {
        const bool b_is_deterministic = b.isDeterministic();
        return [b_is_deterministic](const T & t) { return t.isAttached() && (t.isDeterministic() || !b_is_deterministic); };
    }

    template <TableRequirement req>
    auto getQueryTableLambda();

    StatementGenerator(RandomGenerator & rg, FuzzConfig & fuzzc, ExternalIntegrations & conn, bool supports_cloud_features_);

    std::optional<String> backupOrRestoreObject(BackupRestoreObject * bro, SQLObject obj, const SQLBase & b);

    void generateNextCreateTable(RandomGenerator & rg, bool in_parallel, CreateTable * ct);
    void generateNextCreateDatabase(RandomGenerator & rg, CreateDatabase * cd);
    void generateNextStatement(RandomGenerator & rg, SQLQuery & sq);
    /// Whether the statement generated last must run twice, resets the request
    bool takeRepeatStatement() { return std::exchange(shapes.repeat_statement, false); }
    /// The statements that create and fill the tables of the shapes when needed, or change their parts now and then.
    /// They create the tables from scratch until `setShapeTablesCreated` reports that all statements succeeded
    DB::Strings generateShapeSetup(RandomGenerator & rg) const;
    void setShapeTablesCreated(const bool success) { shapes.tables_created = success; }
    /// A small valid query over `MergeTree` tables in one of the shapes that run differently on parallel replicas.
    /// A query whose runs are compared writes its rows to `result_file`
    String generateShapedQuery(RandomGenerator & rg, const std::filesystem::path & result_file);
    /// Whether the two runs of the shaped query generated last must return the same rows, resets the request
    bool takeCompareShapeRuns() { return std::exchange(shapes.compare_runs, false); }

    void updateGenerator(const SQLQuery & sq, ExternalIntegrations & ei, bool success);
    void setInTransaction(const bool value) { in_transaction = value; }
    [[nodiscard]] bool isInTransaction() const { return in_transaction || implicit_transaction; }
    bool getAllowNotDetermistic() const { return allow_not_deterministic; }

    friend class QueryOracle;
};

}
