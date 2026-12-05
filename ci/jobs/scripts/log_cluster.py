import time
import traceback
from dataclasses import dataclass

import requests

from ci.praktika.info import Info
from ci.praktika.secret import Secret
from ci.praktika.utils import Utils

# The build profile collect and diff jobs
BUILD_PROFILE_USER = "ci_build_profiler"


@dataclass(frozen=True)
class MetaColumn:
    """One CI metadata column prepended to every row exported to LogCluster.

    `cast` renders the value where the destination column is created from this
    very definition (the `system.*_log` export), `literal` where the
    destination table already declares the type.
    """

    name: str
    type: str
    cast: str = "'{}'"
    literal: str = "'{}'"
    index: str = ""


class LogClusterError(Exception):
    """A query that did not produce a result."""


class LogClusterUnavailable(LogClusterError):
    """The cluster never answered about this query.

    The endpoint or its credentials could not be resolved, every POST failed at
    the transport level or the readiness probe timed out after connecting, the
    answer did not come from the server at all (a gateway, a proxy, a closed
    connection), or the server reported one of the exception codes that
    describe its own load rather than the query - the shared cluster goes
    through minutes-long server-wide memory-pressure windows that fail every
    query with Code 241. For an INSERT, no readiness probe got any answer.
    Nothing was read or written, so this says nothing about the caller or
    about the commit it reports on.
    """


class LogClusterQueryError(LogClusterError):
    """The cluster answered by rejecting the query.

    Bad SQL, a missing table, denied access, a limit the query itself exceeded,
    a timeout or a socket timeout on a query the server accepted: a defect no
    retry can fix, and one that must stay visible. Note that the status alone
    does not identify it - the server reports several of its own verdicts on a
    query, among them 164, 158, 241 and 395, as a 500 - which is why the
    classification keys on the exception code instead.
    """


class LogClusterNotReady(LogClusterError):
    """The endpoint never became ready.

    A readiness probe without a secret, without a connection or rejected by
    the server is indistinguishable from a rotated password, a deleted SSM
    parameter or a wrong endpoint, and completing green on that would blank
    the check fleet-wide for as long as the condition lasts.
    """


class LogCluster:
    URL_SECRET = "clickhouse_ci_logs_host"
    PASSWD_SECRET = "clickhouse_ci_logs_password"
    # A read-only sub-service of the same cluster: it serves the same data with
    # the same user and password, but its own compute. Every read-only query
    # from the CI goes there, so that reporting queries and the log and build
    # profile uploads of the whole CI fleet do not compete for one endpoint.
    # Not a secret, unlike the writer endpoint, hence no AWS SSM parameter.
    READONLY_URL = "https://t6h0zvqlgy.us-east-2.aws.clickhouse-staging.com"

    # The CI metadata every export to this cluster carries, defined once so
    # that the DDL of the destination table, the INSERT column list and the
    # values cannot disagree in name, order or type.
    #
    # A new column reaches the `system.*_log` tables on its own: their names
    # embed a hash of the structure, so the next job creates fresh ones. The
    # tables of LogClusterBuildProfileQueries are hand-made, so add the column
    # there with `ALTER TABLE` before merging, otherwise every upload fails.
    META_COLUMNS = (
        MetaColumn(
            name="repo",
            type="LowCardinality(String)",
            cast="toLowCardinality('{}')",
            index="INDEX ix_repo (repo) TYPE set(100)",
        ),
        MetaColumn(
            name="pull_request_number",
            type="UInt32",
            cast="CAST({} AS UInt32)",
            literal="{}",
            index="INDEX ix_pr (pull_request_number) TYPE set(100)",
        ),
        MetaColumn(
            name="commit_sha",
            type="String",
            index="INDEX ix_commit (commit_sha) TYPE set(100)",
        ),
        MetaColumn(
            name="check_start_time",
            type="DateTime('UTC')",
            cast="toDateTime('{}', 'UTC')",
            index="INDEX ix_check_time (check_start_time) TYPE minmax",
        ),
        MetaColumn(
            name="check_name",
            type="LowCardinality(String)",
            cast="toLowCardinality('{}')",
        ),
        MetaColumn(
            name="instance_type",
            type="LowCardinality(String)",
            cast="toLowCardinality('{}')",
        ),
        MetaColumn(name="instance_id", type="String"),
        MetaColumn(
            name="workflow_start_time",
            type="DateTime('UTC')",
            cast="toDateTime('{}', 'UTC')",
        ),
    )

    # The columns that tell apart the servers of one check: the integration
    # tests run many servers per check and fill these in per instance (see
    # tests/integration/helpers/ci_logs_export.py), every other job exports one
    # server and leaves them empty. They belong to the `system.*_log` export
    # only - the hand-made tables of LogClusterBuildProfileQueries do not have
    # them - so they extend META_COLUMNS in `log_export_columns` rather than
    # being a part of it.
    PER_SERVER_COLUMNS = (
        MetaColumn(
            name="test_name",
            type="LowCardinality(String)",
            cast="toLowCardinality('{}')",
            index="INDEX ix_test (test_name) TYPE set(100)",
        ),
        MetaColumn(
            name="node_name",
            type="LowCardinality(String)",
            cast="toLowCardinality('{}')",
        ),
    )

    # The META_COLUMNS column the per-server columns follow.
    PER_SERVER_COLUMNS_AFTER = "check_name"

    @classmethod
    def meta_columns(cls):
        return cls.META_COLUMNS

    @classmethod
    def log_export_columns(cls):
        """The columns of the `system.*_log` export: META_COLUMNS with
        PER_SERVER_COLUMNS spliced in after PER_SERVER_COLUMNS_AFTER."""
        columns = []
        for column in cls.META_COLUMNS:
            columns.append(column)
            if column.name == cls.PER_SERVER_COLUMNS_AFTER:
                columns.extend(cls.PER_SERVER_COLUMNS)
        return tuple(columns)

    @classmethod
    def workflow_start_time(cls):
        """Start of the workflow this job belongs to, as a UTC datetime string.

        `Info().workflow_start_time` is a Unix timestamp resolved by the config
        job: the same value for every job of the run, and a rerun keeps it.
        Grouping rows by it therefore reconstructs one workflow run.
        """
        return Utils.timestamp_to_str(Info().workflow_start_time)

    @classmethod
    def meta_values(cls, check_start_time, check_name="", commit_sha=""):
        """Value of every metadata column for the current job.

        `check_start_time` is a UTC datetime string. `check_name` overrides the
        job name where one job uploads on behalf of several checks, as the
        build profile hook does for each build variant. `commit_sha` overrides
        the job's own sha where a job exports on behalf of another commit.
        """
        info = Info()
        return {
            "repo": info.repo_name,
            "pull_request_number": info.pr_number,
            "commit_sha": commit_sha or info.sha,
            "check_start_time": check_start_time,
            "check_name": check_name or info.job_name,
            "instance_type": info.instance_type,
            "instance_id": info.instance_id,
            "workflow_start_time": cls.workflow_start_time(),
        }

    @classmethod
    def extra_columns_ddl(cls):
        """`EXTRA_COLUMNS` for setup_log_cluster.sh: the column definitions
        followed by their skip indexes. The trailing separator belongs to it,
        the script splices the fragment right after the opening parenthesis of
        a `SHOW CREATE TABLE` output."""
        columns = cls.log_export_columns()
        return "".join(
            [f"{c.name} {c.type}, " for c in columns]
            + [f"{c.index}, " for c in columns if c.index]
        )

    @classmethod
    def _expression(cls, columns, values):
        return ", ".join(
            f"{c.cast.format(values[c.name])} AS {c.name}" for c in columns
        )

    @classmethod
    def log_export_values(
        cls, check_start_time, check_name="", commit_sha="", test_name="", node_name=""
    ):
        """Value of every column of the `system.*_log` export."""
        values = cls.meta_values(check_start_time, check_name, commit_sha)
        values["test_name"] = test_name
        values["node_name"] = node_name
        return values

    @classmethod
    def extra_columns_expression(
        cls, check_start_time, check_name="", commit_sha="", test_name="", node_name=""
    ):
        """`EXTRA_COLUMNS_EXPRESSION` for setup_log_cluster.sh: the same
        columns as SELECT expressions, in the same order as the DDL above."""
        return cls._expression(
            cls.log_export_columns(),
            cls.log_export_values(
                check_start_time, check_name, commit_sha, test_name, node_name
            ),
        )

    @classmethod
    def extra_columns_expression_head(
        cls, check_start_time, check_name="", commit_sha=""
    ):
        """The part of `extra_columns_expression` before the per-server columns.

        A job that runs more than one server per check - the integration tests -
        gets the expression in two parts and fills the per-server columns in
        itself, for every server it starts."""
        columns = cls.log_export_columns()
        head = columns[: columns.index(cls.PER_SERVER_COLUMNS[0])]
        return cls._expression(
            head, cls.meta_values(check_start_time, check_name, commit_sha)
        )

    @classmethod
    def extra_columns_expression_tail(cls):
        """The part of `extra_columns_expression` after the per-server columns.

        None of these columns depends on the check, so it takes no arguments."""
        columns = cls.log_export_columns()
        tail = columns[columns.index(cls.PER_SERVER_COLUMNS[-1]) + 1 :]
        return cls._expression(tail, cls.meta_values(""))

    @classmethod
    def meta_column_names(cls):
        return [c.name for c in cls.meta_columns()]

    @classmethod
    def meta_column_literals(cls, check_start_time, check_name=""):
        values = cls.meta_values(check_start_time, check_name)
        return [c.literal.format(values[c.name]) for c in cls.meta_columns()]

    def __init__(self, user, url="", password=None, readonly=False, read_budget_s=None):
        # Explicit url/user/password skip the AWS SSM secret lookup - used for
        # running the consumers locally against the cluster.
        self.user = user
        self.readonly = readonly
        self.url = url or (self.READONLY_URL if readonly else "")
        self._session = None
        self._auth = None
        if password is not None:
            self._auth = {
                "X-ClickHouse-User": self.user,
                "X-ClickHouse-Key": password,
            }
        self._read_budget_s = read_budget_s
        self._read_deadline = (
            None if read_budget_s is None else time.monotonic() + read_budget_s
        )
        # Why the last `is_ready` probe failed, when the server itself answered
        # it with an exception, classified like a `select` answer: a
        # LogClusterUnavailable for the codes about its own load, a
        # LogClusterQueryError otherwise (e.g. Code 516 for a rotated
        # password). A LogClusterUnavailable as well when the probe connected
        # and its answer timed out. None when the probe succeeded, had no
        # secret, could not connect, or got a gateway answer.
        self.probe_error = None
        # The exception of the last `is_ready` probe that got no response at
        # all, not even the headers of a redirect. None otherwise.
        self._probe_transport_error = None

    def close_session(self):
        if self._session:
            self._session.close()
            self._session = None

    def is_ready(self):
        self.probe_error = None
        self._probe_transport_error = None
        if not self.url:
            url = Secret.Config(
                name=self.URL_SECRET,
                type=Secret.Type.AWS_SSM_PARAMETER,
            ).get_value()
            self.url = "https://" + url.removeprefix("https://")
        if not self.url:
            print("ERROR: failed to retrive url for LogCluster")
            return False
        if self._auth is None:
            passwd = Secret.Config(
                name=self.PASSWD_SECRET,
                type=Secret.Type.AWS_SSM_PARAMETER,
            ).get_value()
            if not passwd:
                print("ERROR: failed to retrive password for LogCluster")
                return False
            self._auth = {
                "X-ClickHouse-User": self.user,
                "X-ClickHouse-Key": passwd,
            }
        params = {
            "query": "SELECT 1",
        }
        answers = []
        try:
            response = requests.post(
                url=self.url,
                params=params,
                data="",
                headers=self._auth,
                timeout=3,
                # Runs when the headers of a response arrived, a redirect
                # included, before its body is read.
                hooks={"response": lambda r, **kwargs: answers.append(r)},
            )
        except Exception as ex:
            print(f"ERROR: LogCluster connection failed with exception [{ex}]")
            if not answers:
                self._probe_transport_error = ex
            # A read timeout means the name resolved and the connection was accepted:
            # an outage of the cluster, not a wrong endpoint, which fails to resolve or connect.
            if isinstance(ex, requests.exceptions.ReadTimeout):
                self.probe_error = LogClusterUnavailable(f"the readiness probe timed out: {ex}")
            return False
        if not response.ok:
            print(
                f"ERROR: No connection to LogCluster: code {response.status_code}:"
                f" {response.text.strip()[:512]}"
            )
            # Only an answer of the server itself is classified: no connection
            # or a gateway answer is also what a wrong or deleted endpoint in
            # the AWS SSM parameter looks like, and stays fail-closed.
            if self.EXCEPTION_CODE_HEADER in response.headers:
                self.probe_error = self._classify(response)
            return False
        try:
            answer = response.json()
        except ValueError:
            answer = None
        if answer != 1:
            print("ERROR: LogCluster failure 1 != 1")
            return False
        return True

    def do_query(self, query, data, db_name="", retries=1, timeout=5):
        # The INSERT transport: the read-only endpoint cannot serve it, and
        # silently sending data there would lose it.
        assert not self.readonly, "LogCluster: writes need the writer endpoint"

        params = {
            "query": query,
            "date_time_input_format": "best_effort",
            "send_logs_level": "warning",
            # Override the per-user memory limit from the cluster's default
            # profile, which otherwise aborts large INSERTs with
            # "User memory limit exceeded" via the OvercommitTracker.
            "max_memory_usage_for_user": 0,
            # Parse the input on a single thread: parallel parsing buffers many
            # chunks at once, and that peak is what crosses the shared cluster's
            # per-user memory limit when all Build variants upload at once.
            "input_format_parallel_parsing": 0,
        }
        if db_name:
            params["database"] = db_name

        response = None
        post_attempted = False
        unanswered_probes = 0
        for retry in range(retries):
            # is_ready is a cheap `SELECT 1` against the same writer endpoint,
            # so it fails during the same pressure spikes as the INSERT itself.
            # Probing it once outside the loop would defeat the retries: a
            # single transient Code 241 on the probe would drop the upload
            # before any POST is attempted. Retry it on the same schedule as
            # `select` below does.
            if not self.is_ready():
                if isinstance(
                    self._probe_transport_error,
                    (requests.exceptions.ConnectionError, requests.exceptions.Timeout),
                ):
                    unanswered_probes += 1
                print("WARNING: LogCluster not ready")
                time.sleep(5 * (retry + 1))
                continue
            if not self._session:
                self._session = requests.Session()
            # A retry re-sends the whole body. requests consumes a file-like
            # body on the first attempt, and re-posting the exhausted stream
            # would run an INSERT with an empty body: it succeeds and the
            # telemetry is silently lost. Rewind it before every attempt.
            if hasattr(data, "seek"):
                data.seek(0)
            try:
                post_attempted = True
                response = self._session.post(
                    url=self.url,
                    params=params,
                    data=data,
                    headers=self._auth,
                    timeout=timeout,
                )
                if response.ok:
                    return True
                else:
                    print(
                        f"WARNING: LogCluster query failed with code {response.status_code}"
                    )
                if response.status_code >= 500:
                    # A retryable error: the shared cluster goes through
                    # minutes-long server-wide memory-pressure spikes (Code 241
                    # for every query), the same ones `select` below rides out
                    # on this schedule.
                    time.sleep(5 * (retry + 1))
                    continue
                else:
                    break
            except Exception:
                print("WARNING: LogCluster query failed with exception")
                traceback.print_exc()
                time.sleep(5 * (retry + 1))
        if response is not None:
            print(
                f"ERROR: Failed to query LogCluster, query:\n {query}\n    reason:\n {response.text}"
            )
        elif post_attempted:
            # The endpoint was ready but every POST raised before returning a
            # response (timeout, connection reset, ...). Blaming readiness here
            # would point the incident at the wrong subsystem; the tracebacks
            # of the attempts are already in the log above.
            print("ERROR: Every LogCluster POST attempt failed with an exception")
        else:
            # Every attempt gave up before its POST: the endpoint never became
            # ready. Say so, otherwise the caller's fail-close assert reports a
            # lost upload with no reason in the log.
            print("ERROR: LogCluster not ready")
            if unanswered_probes and unanswered_probes == retries:
                # Not even the constant `SELECT 1` got an answer (no HTTP
                # response at all), so nothing about this data was rejected.
                raise LogClusterUnavailable(
                    f"no readiness probe got an answer, the last one failed with [{self._probe_transport_error}]"
                )
        return False

    EXCEPTION_CODE_HEADER = "X-ClickHouse-Exception-Code"
    # Codes the shared cluster returns about its own load rather than about the
    # query: 202 for too many simultaneous queries, 241 for the server-wide
    # memory-pressure windows. Anything else is its verdict on this very query
    # - including the codes that merely look load-shaped, 159
    # (`TIMEOUT_EXCEEDED`) and 209 (`SOCKET_TIMEOUT`), which the server reports
    # about a query it accepted and would let a reporting `SELECT` that
    # regressed into a timeout report the check green. Fail closed on all of
    # them: an outage never answers at all, and that path does not reach here.
    TRANSIENT_EXCEPTION_CODES = frozenset({202, 241})

    def _classify(self, response):
        """Tell an outage of the shared cluster from its verdict on the query.

        The status is not the discriminator: the server reports several of its
        own verdicts as a 500 (164 on a readonly profile, 158 for
        `max_rows_to_read`, 241 for the memory limit, 395 for a `throwIf` after
        the result started), so `status >= 500` would let a real defect in one
        of these reads report the check green. The exception code header is
        present on every answer the server produced and absent when the answer
        did not come from it, whatever the status.
        """
        reason = f"code {response.status_code}: {response.text.strip()[:512]}"
        code = response.headers.get(self.EXCEPTION_CODE_HEADER)
        if code is None:
            # Not the server answering: a gateway, a proxy, a closed connection.
            return LogClusterUnavailable(reason)
        try:
            transient = int(code) in self.TRANSIENT_EXCEPTION_CODES
        except ValueError:
            transient = False
        reason = f"exception {code}, {reason}"
        return (LogClusterUnavailable if transient else LogClusterQueryError)(reason)

    def _read_budget_spent(self):
        return self._read_deadline is not None and time.monotonic() >= self._read_deadline

    def select(self, query, retries=8, timeout=60):
        """Run a read-only query and return the response body.

        Unlike do_query (INSERT transport, discards the body), this returns the
        result text. Retries transient (connection-level, and the exception
        codes the cluster reports about its own load) errors with a growing
        backoff: the shared cluster goes through minutes-long server-wide
        memory-pressure spikes (Code 241 for every query). A read budget (see
        `read_budget_s`) stops the POST retries when the caller's share of the
        job's wall clock is spent; the first attempt is always made, so the
        classification below is unchanged.

        Raises LogClusterQueryError if the cluster rejected the query and
        LogClusterUnavailable if it never answered it. The two are different
        incidents - the first is a defect in the caller, the second is an
        outage of a shared service - and a caller that reports a CI check has
        to tell them apart rather than see one opaque "no result".
        """
        # The query goes in the body: queries with long IN lists exceed the
        # server's URI length limit as a parameter.
        # Nothing is sent along with it against the read-only endpoint: a
        # read-only profile rejects a query that changes any setting, and none
        # of the settings here is needed to read.
        params = {} if self.readonly else {"send_logs_level": "warning"}

        response = None
        post_attempted = False
        budget_spent = False
        for retry in range(retries):
            # Only POST retries are cut: attempt 0 is always made, and a read
            # that has not reached its POST yet still owes the readiness
            # schedule below its full count, or a single transient probe failure
            # would leave the loop with nothing attempted and classify as
            # LogClusterNotReady while the cluster was answering.
            if retry and post_attempted and self._read_budget_spent():
                print(
                    f"WARNING: LogCluster read budget of {self._read_budget_s} s spent,"
                    " not retrying"
                )
                budget_spent = True
                break
            # is_ready is a cheap `SELECT 1` and fails during the same pressure
            # spikes as the query itself, so it is retried on the same schedule.
            # It raises rather than returns False when the AWS SSM lookup of
            # the endpoint or the password fails - another way of not reaching
            # the cluster, and one that is transient too (SSM rate limiting),
            # so it joins the same retry schedule instead of escaping as an
            # exception of its own that the caller cannot classify.
            try:
                ready = self.is_ready()
            except Exception:
                print("WARNING: LogCluster readiness check failed with exception")
                traceback.print_exc()
                ready = False
            if not ready:
                print("WARNING: LogCluster not ready")
                time.sleep(5 * (retry + 1))
                continue
            if not self._session:
                self._session = requests.Session()
            try:
                post_attempted = True
                response = self._session.post(
                    url=self.url,
                    params=params,
                    data=query.encode(),
                    headers=self._auth,
                    timeout=timeout,
                )
                if response.ok:
                    return response.text
                print(
                    f"WARNING: LogCluster select failed with code {response.status_code}"
                )
                error = self._classify(response)
                if isinstance(error, LogClusterQueryError):
                    raise error  # the same verdict on every retry
                time.sleep(5 * (retry + 1))
                continue
            except LogClusterError:
                # The verdict raised just above, not a transport failure: it
                # has to leave the loop rather than be retried by the handler
                # below, which cannot tell the two apart.
                raise
            except Exception:
                print("WARNING: LogCluster select failed with exception")
                traceback.print_exc()
                time.sleep(5 * (retry + 1))
        if response is not None:
            print(
                f"ERROR: Failed to select from LogCluster, query:\n {query}\n    reason:\n {response.text}"
            )
            raise self._classify(response)
        if post_attempted:
            # The endpoint was ready but every POST raised before returning a
            # response (timeout, connection reset, ...). Blaming readiness here
            # would point the incident at the wrong subsystem; the tracebacks
            # of the attempts are already in the log above.
            reason = "every POST attempt failed with an exception"
            if budget_spent:
                reason += f"; stopped retrying after the {self._read_budget_s} s read budget"
            raise LogClusterUnavailable(reason)
        # Every attempt gave up before its POST: `is_ready()` was false for all
        # of them (no secret, or `SELECT 1` never succeeded). When the last
        # probe was answered by the server rejecting even `SELECT 1` about its
        # own load (a replica stuck above its memory limit answers Code 241 to
        # every query, for days), or connected and then timed out waiting for
        # the answer, it is the same outage `select` reports green after a
        # POST, and the endpoint is not in question: it resolved and accepted
        # the connection. A missing secret, no connection, a gateway answer or a
        # probe the server rejected (Code 516 for a rotated password) stay
        # fail-closed.
        if isinstance(self.probe_error, LogClusterUnavailable):
            raise LogClusterUnavailable(
                f"the endpoint never became ready: {self.probe_error}"
            )
        raise LogClusterNotReady("the endpoint never became ready")


class LogClusterBuildProfileQueries:

    # Event kinds kept in a reduced time-trace upload (PR builds): per-TU
    # compile phases, per-entity frontend events, and the top-level and
    # per-function link/ThinLTO events. This is what the "Build profile diff"
    # check (ci/jobs/build_profile_diff_job.py) consumes. Everything else -
    # notably the millions of per-pass LLVM events of a ThinLTO link - is
    # dropped. Aggregate 'Total *' events are kept unconditionally.
    REDUCED_PROFILE_EVENTS = (
        "ExecuteCompiler",
        "Frontend",
        "Backend",
        "ExecuteLinker",
        "Link",
        "LTO",
        "Thin Link",
        "OptModule",
        "OptFunction",
        "CodeGen Function",
        "InstantiateFunction",
        "InstantiateClass",
        "ParseClass",
        "ParseTemplate",
        "Source",
        "PerformPendingInstantiations",
    )

    def __init__(self, user):
        self._info = Info()
        self._log_cluster = LogCluster(user=user)

    def _columns(self, table_columns):
        names = LogCluster.meta_column_names() + list(table_columns)
        return ",\n".join(f"        {name}" for name in names)

    def _values(self, build_name, start_time):
        return ", ".join(
            LogCluster.meta_column_literals(start_time, check_name=build_name)
        )

    def insert_profile_data(self, build_name, start_time, file, reduced=False):
        query = self._profile_query(build_name, start_time, reduced=reduced)
        with open(file, "rb") as data_fd:
            assert self._log_cluster.do_query(
                query, data=data_fd, retries=8, timeout=50
            )

    def insert_build_size_data(self, build_name, start_time, file):
        query = self._build_size_query(build_name, start_time)
        with open(file, "rb") as data_fd:
            assert self._log_cluster.do_query(
                query, data=data_fd, retries=8, timeout=50
            )

    def insert_binary_symbol_data(self, build_name, start_time, file):
        query = self._binary_symbol_query(build_name, start_time)
        with open(file, "rb") as data_fd:
            assert self._log_cluster.do_query(
                query, data=data_fd, retries=8, timeout=50
            )

    def _profile_query(self, build_name, start_time, reduced=False):
        where = ""
        if reduced:
            names = ", ".join(f"'{name}'" for name in self.REDUCED_PROFILE_EVENTS)
            where = f"\n    WHERE name IN ({names}) OR name LIKE 'Total %'"
        columns = self._columns(
            (
                "file",
                "library",
                "time",
                "pid",
                "tid",
                "ph",
                "ts",
                "dur",
                "cat",
                "name",
                "detail",
                "count",
                "avgMs",
                "args_name",
            )
        )
        return f"""INSERT INTO build_time_trace
    (
{columns}
    )
    SELECT {self._values(build_name, start_time)}, *
    FROM input('
        file String,
        library String,
        time DateTime64(6),
        pid UInt32,
        tid UInt32,
        ph String,
        ts UInt64,
        dur UInt64,
        cat String,
        name String,
        detail String,
        count UInt64,
        avgMs UInt64,
        args_name String'){where}
    FORMAT JSONCompactEachRow"""

    def _build_size_query(self, build_name, start_time):
        columns = self._columns(("file", "size"))
        return f"""INSERT INTO binary_sizes
    (
{columns}
    )
    SELECT {self._values(build_name, start_time)}, file, size
    FROM input('size UInt64, file String')
    SETTINGS format_regexp = '^\\s*(\\d+) (.+)$'
    FORMAT Regexp"""

    def _binary_symbol_query(self, build_name, start_time):
        columns = self._columns(("file", "address", "size", "type", "symbol"))
        return f"""INSERT INTO binary_symbols
    (
{columns}
    )
    SELECT {self._values(build_name, start_time)},
    file, reinterpretAsUInt64(reverse(unhex(address))), reinterpretAsUInt64(reverse(unhex(size))), type, symbol
    FROM input('file String, address String, size String, type String, symbol String')
    SETTINGS format_regexp = '^([^ ]+) ([0-9a-fA-F]+)(?: ([0-9a-fA-F]+))? (.) (.+)$'
    FORMAT Regexp"""
