#pragma once

#include <Interpreters/QueryOracles/OracleExec.h>
#include <Interpreters/Context_fwd.h>

#include <boost/noncopyable.hpp>

#include <optional>

#include <string>
#include <string_view>
#include <unordered_set>
#include <vector>

namespace DB
{

/// RAII owner of the tables an oracle creates for a self-seeded / DDL-based check. Scratch mode:
/// it allocates names no other live fixture of the server uses (see `allocName`) and creates nothing
/// until the oracle issues CREATE via `execute`; on destruction it drops every table it created
/// (DROP TABLE IF EXISTS ... SYNC, in reverse order) unless `preserve()` was called to keep the
/// broken state for triage.
///
/// All statements run under `OracleExec` (i.e. `makeOracleContext`), whose pins keep the statements
/// single-threaded, free of recursive fuzzing and outside implicit transactions. `valid()` is false when
/// the environment cannot host fixtures (read-only session, `allow_ddl = 0`, system or Replicated
/// database, ...); the oracle must skip in that case.
class OracleFixture : private boost::noncopyable
{
public:
    /// The fixture statements run as the caller's user, but with default settings (see
    /// `makeFixtureContext` in OracleFixture.cpp), not with the caller's settings.
    OracleFixture(std::string_view feature, const ContextMutablePtr & caller_context);
    ~OracleFixture();

    [[nodiscard]] bool valid() const { return valid_; }

    /// The context of the fixture statements; oracles read the fixture tables through OracleExec
    /// with it, so the reads run under the same settings as the writes.
    [[nodiscard]] const ContextMutablePtr & context() const { return base_context; }

    /// Allocate a table name: `__oracle_fx_<feature>_<tag>_<n>[_<suffix>]`, where `tag` is derived
    /// from the id of the query the checks run for (see `ScopedOracleFixtureNaming`) and `n` counts
    /// the names this fixture allocated, skipping a name another live fixture holds. So the names
    /// of the probes of a query are known to whoever knows its id (a test), and depend on nothing
    /// else on the server. A CREATE naming it runs via `execute` only while the name is free (no
    /// table and no temporary table of the caller's session has it), and that CREATE arms its DROP,
    /// so this instance never drops a table it did not create. `suffix` is cosmetic.
    std::string allocName(std::string_view suffix = {});

    /// Run a CREATE / INSERT / ALTER / OPTIMIZE / SYSTEM statement. Fail-close: false on any error.
    /// A CREATE also fails when a row policy filters the reads of a table it made, since reads of
    /// fixture tables are compared with each other.
    /// A CREATE naming an allocated table runs only if the name is free and the caller may also drop
    /// that table, so a fixture never creates a table its destructor cannot clean up.
    bool execute(const std::string & sql, const SettingsOverlay & overlay = {});

    /// As `execute`, but reports the error of a statement that ran and failed.
    OracleExec::StatementOutcome tryExecute(const std::string & sql, const SettingsOverlay & overlay = {});

    /// Create an auxiliary object whose lifetime is bound to this fixture but which is not a table
    /// (a row policy, dictionary, view, etc.): `create_sql` runs now and, only if it succeeds,
    /// `drop_sql` is queued for teardown. All teardown (tables and auxiliaries) runs in reverse
    /// creation order on destruction, so an auxiliary created after its backing table is dropped
    /// first. Fail-close: returns false and queues nothing if the create fails, and creates nothing
    /// unless the caller may run `drop_sql`, which must be a DROP of a view, a dictionary or a row
    /// policy: an object the teardown could not drop would outlive the fixture. A view or a dictionary
    /// is created only while its name is free (no table and no temporary table of the caller's session
    /// has it), and its teardown names its database, so it cannot drop a temporary table instead.
    bool createAuxiliary(const std::string & create_sql, const std::string & drop_sql);

    /// Disarm all drops so the created tables survive for reproduction after a mismatch.
    void preserve() { preserved = true; }

private:
    ContextMutablePtr base_context;
    std::string feature;
    std::string name_tag;
    size_t next_name_number = 0;
    std::vector<std::string> teardown;  /// full DROP statements, executed in reverse creation order
    std::vector<std::string> allocated;          /// names handed out by allocName
    std::unordered_set<std::string> armed;       /// allocated names whose CREATE succeeded
    bool valid_ = false;
    bool preserved = false;

    /// If `sql` is a CREATE statement, arm the DROP of every allocated name it mentions; returns
    /// the names armed now.
    std::vector<std::string> armDropsForCreate(const std::string & sql);

    /// False if `sql` is a CREATE naming an allocated table that already resolves to a table or that
    /// the caller is not allowed to drop.
    [[nodiscard]] bool canCreateTables(const std::string & sql) const;

    /// The teardown of an auxiliary object to queue for `drop_sql`: the same statement, with the database
    /// of a view or a dictionary named. Empty if the caller may not run it or the name of the object is taken.
    [[nodiscard]] std::optional<std::string> prepareTeardown(const std::string & drop_sql) const;
};

/// Whether `table_name` is a name a live fixture of this server holds (see `OracleFixture::allocName`).
bool isLiveFixtureTableName(const std::string & table_name);

/// Names the fixtures created on this thread during its lifetime after `query_id`, the id of the
/// query whose fuzzed variants the oracles check (see `OracleFixture::allocName`). Without one, a
/// fixture is named after the id of the query it runs in.
class ScopedOracleFixtureNaming : private boost::noncopyable
{
public:
    explicit ScopedOracleFixtureNaming(const std::string & query_id);
    ~ScopedOracleFixtureNaming();

private:
    std::string previous_tag;
};

}
