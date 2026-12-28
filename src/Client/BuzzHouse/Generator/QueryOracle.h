#pragma once

#include <Client/BuzzHouse/Generator/RandomGenerator.h>
#include <Client/BuzzHouse/Generator/StatementGenerator.h>
#include <Client/BuzzHouse/Utils/MD5Impl.h>

namespace BuzzHouse
{

enum class DumpOracleStrategy
{
    DO_NOTHING = 0,
    REINSERT_TABLE = 1,
    OPTIMIZE = 2,
    REATTACH = 3,
    BACKUP_RESTORE = 4,
    ALTER_UPDATE = 5,
    INSERT_COUNT = 6,
    RENAME_BACK = 7,
    FREEZE_UNFREEZE = 8,
    MOVE_PARTITION = 9,
    REPLACE_PARTITION = 10,
    ALTER_COLUMN = 11,
    ALTER_TABLE = 12,
    TRUNCATE_COUNT = 13,
    MUTATION_BURST = 14
};

enum class OracleCombination
{
    WHERE_ONLY = 0,
    HAVING_ONLY = 1,
    WHERE_AND_HAVING = 2
};

struct MatchHandler
{
    /// predicate: returns true if this message should be handled
    std::function<bool(const google::protobuf::Message &)> predicate;
    /// handler: mutates or processes the message
    /// returns true if the message was consumed and recursion into its children should stop
    std::function<bool(google::protobuf::Message &)> handler;
};

class QueryOracle
{
private:
    static const DB::Strings oracleFormats;
    FuzzConfig & fc;
    const std::filesystem::path qcfile;
    const std::filesystem::path qsfile;
    const std::filesystem::path qfile_peer;

    MD5Impl md5_hash1;
    MD5Impl md5_hash2;
    DB::MD5Hasher::Digest first_digest{};
    DB::MD5Hasher::Digest second_digest{};
    PerformanceResult res1;
    PerformanceResult res2;

    PeerQuery peer_query = PeerQuery::AllPeers;
    int first_errcode = 0;
    uint64_t nrows = 0;
    std::uniform_int_distribution<uint64_t> rows_dist;
    bool other_steps_success = true;
    OracleCombination oracle_combination = OracleCombination::WHERE_ONLY;
    bool can_test_oracle_result;
    bool can_test_success;
    bool measure_performance;
    bool compare_explain = false;

    std::unordered_set<String> found_tables;
    DB::Strings nsettings;
    /// The rows of the first run of a shaped query, when its runs are compared
    DB::Strings shape_first_rows;

    /// Generator state guards for the oracles, nested to get the `StatementGenerator` friendship
    class OracleGenerationScope;
    class NoAggregatesScope;

    static void finishSettings(SettingValues * svs);
    static void generateTruePredicate(RandomGenerator & rg, StatementGenerator & gen, Expr * expr);
    static void addOrderedTableDumpColumns(
        RandomGenerator & rg, StatementGenerator & gen, const std::unordered_map<String, SQLColumn> & cols, SelectStatementCore * ssc);
    /// Sets the format and the truncated `qcfile` output, removing any previous file
    void setOracleOutFile(TopSelect * ts, const String & format) const;
    void iterateQuery(google::protobuf::Message & message, const std::vector<MatchHandler> & rules);
    void insertOnTableOrCluster(RandomGenerator & rg, StatementGenerator & gen, const SQLTable & t, bool peer, TableOrFunction * tof) const;
    void selectFromTableOrMerge(RandomGenerator & rg, StatementGenerator & gen, const SQLTable & t, TableOrFunction * tof) const;
    void generateExportQuery(RandomGenerator & rg, StatementGenerator & gen, bool test_content, const SQLTable & t, SQLQuery & sq2);
    void
    generateImportQuery(RandomGenerator & rg, StatementGenerator & gen, const SQLTable & t, const SQLQuery & sq2, SQLQuery & sq4) const;

    static void reattachSteps(
        RandomGenerator & rg,
        StatementGenerator & gen,
        const SQLBase & obj,
        SQLObject sobject,
        std::vector<SQLQuery> & intermediate_queries);
    static void backupRestoreSteps(
        RandomGenerator & rg,
        StatementGenerator & gen,
        FuzzConfig & fc,
        const SQLBase & obj,
        SQLObject sobject,
        std::vector<SQLQuery> & intermediate_queries);

public:
    explicit QueryOracle(FuzzConfig & ffc)
        : fc(ffc)
        , qcfile(ffc.client_file_path / "query.data")
        , qsfile(ffc.server_file_path / "query.data")
        , qfile_peer(
              ffc.clickhouse_server.has_value() ? (ffc.clickhouse_server.value().user_files_dir / "peer.data")
                                                : std::filesystem::temp_directory_path())
        , rows_dist(fc.min_insert_rows, fc.max_insert_rows)
        , can_test_oracle_result(fc.compare_success_results)
        , can_test_success(fc.compare_success_results)
        , measure_performance(fc.measure_performance)
    {
    }

    void resetOracleValues();
    void setIntermediateStepSuccess(bool success);
    void processFirstOracleQueryResult(int errcode, ExternalIntegrations & ei);
    void processSecondOracleQueryResult(int errcode, ExternalIntegrations & ei, const String & oracle_name);

    /// Correctness query oracle
    void generateCorrectnessTestFirstQuery(RandomGenerator & rg, StatementGenerator & gen, SQLQuery & sq);
    void generateCorrectnessTestSecondQuery(SQLQuery & sq1, SQLQuery & sq2);

    /// Roundtrip oracle: verifies that encoding/encryption functions compose correctly.
    /// Query 1: SELECT count() FROM <from_clause> WHERE col IS NOT NULL  (baseline)
    /// Query 2: SELECT count() FROM <from_clause> WHERE roundtrip(col) = col
    /// Both queries must return the same value, catching any roundtrip failures.
    void generateRoundtripOracleQueries(RandomGenerator & rg, StatementGenerator & gen, SQLQuery & sq1, SQLQuery & sq2);

    /// ARRAY JOIN oracle: ARRAY JOIN clause vs arrayJoin function.
    /// Query 1: SELECT s0 FROM <from_clause> ARRAY JOIN expr AS s0 [GROUP BY s0] ORDER BY ALL
    /// Query 2: SELECT arrayJoin(expr) AS s0 FROM <from_clause> [GROUP BY s0] ORDER BY ALL
    /// Both must produce identical sorted result sets.
    void generateArrayJoinOracleQueries(RandomGenerator & rg, StatementGenerator & gen, SQLQuery & sq1, SQLQuery & sq2);

    /// COUNT(DISTINCT expr) consistency oracle
    /// Query 1: SELECT COUNT(DISTINCT expr) FROM <from_clause>
    /// Query 2: SELECT COUNT(*) FROM (SELECT DISTINCT expr FROM <from_clause>) AS sub
    /// Both forms must return the same integer (different code paths: uniqExact vs DISTINCT + COUNT).
    void generateCountDistinctFirstQuery(RandomGenerator & rg, StatementGenerator & gen, SQLQuery & sq);
    void generateCountDistinctSecondQuery(SQLQuery & sq1, SQLQuery & sq2);

    /// Row policy correctness oracle.
    /// Picks an existing catalog row policy (with a stored USING predicate) on a suitable table.
    /// Query 1 (sq1):  SELECT count() FROM db.t [FINAL] INTO OUTFILE ...
    ///                  (FuzzLoop sends "EXECUTE AS buzzhouse_oracle_user" first → policy active)
    /// Query 2 (sq2):  SELECT count() FROM db.t [FINAL] WHERE pred INTO OUTFILE ...
    ///                  (run as admin after reconnect → explicit WHERE equivalent to policy filter)
    /// Both counts must be equal.  No setup or teardown needed — the policy already exists.
    void generateRowPolicyOracleQueries(RandomGenerator & rg, StatementGenerator & gen, SQLQuery & sq1, SQLQuery & sq2);

    /// Distributed shapes oracle: a small query over `MergeTree` tables in one of the shapes that run differently on
    /// parallel replicas, after the statements that create or change the tables of the shapes when needed. Returns whether
    /// the query runs twice: automatic parallel replicas decides the second run on the statistics the first one collected,
    /// and the two runs of some of them must return the same rows
    bool generateDistributedShapeQueries(RandomGenerator & rg, StatementGenerator & gen, DB::Strings & setup, String & query);
    void processDistributedShapeSetupResult(StatementGenerator & gen, bool had_setup) const;
    void processFirstDistributedShapeResult(const StatementGenerator & gen);
    void processSecondDistributedShapeResult(const StatementGenerator & gen, bool success);

    /// Dump and read table oracle
    void dumpTableContent(
        RandomGenerator & rg,
        StatementGenerator & gen,
        DumpOracleStrategy strategy,
        bool test_content,
        const SQLTable & t,
        SQLQuery & sq1,
        SQLQuery & sq2);
    void dumpOracleIntermediateSteps(
        RandomGenerator & rg,
        StatementGenerator & gen,
        SQLTable & t,
        DumpOracleStrategy strategy,
        bool test_content,
        std::vector<SQLQuery> & intermediate_queries);

    /// Dump and read dictionary/view oracle (REATTACH / BACKUP_RESTORE)
    void dumpDictionaryContent(
        RandomGenerator & rg, StatementGenerator & gen, const SQLDictionary & d, SQLQuery & reload, SQLQuery & sq1, SQLQuery & sq2);
    void dumpViewContent(RandomGenerator & rg, const SQLView & v, SQLQuery & sq1, SQLQuery & sq2);
    void dumpObjectIntermediateSteps(
        RandomGenerator & rg,
        StatementGenerator & gen,
        const SQLBase & obj,
        SQLObject sobject,
        DumpOracleStrategy strategy,
        std::vector<SQLQuery> & intermediate_queries);

    /// Run query with different settings oracle
    bool generateFirstSetting(RandomGenerator & rg, SQLQuery & sq1);
    void generateOracleSelectQuery(RandomGenerator & rg, PeerQuery pq, StatementGenerator & gen, SQLQuery & sq2);
    void generateSecondSetting(RandomGenerator & rg, StatementGenerator & gen, bool use_settings, const SQLQuery & sq1, SQLQuery & sq3);
    void maybeUpdateOracleSelectQuery(RandomGenerator & rg, StatementGenerator & gen, const SQLQuery & sq1, SQLQuery & sq2);

    /// Replace query with peer tables
    void truncatePeerTables(const StatementGenerator & gen);
    void optimizePeerTables(const StatementGenerator & gen);
    void replaceQueryWithTablePeers(
        RandomGenerator & rg, const SQLQuery & sq1, StatementGenerator & gen, std::vector<SQLQuery> & peer_queries, SQLQuery & sq2);
};

}
