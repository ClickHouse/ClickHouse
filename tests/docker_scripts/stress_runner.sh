#!/bin/bash
# shellcheck disable=SC2094
# shellcheck disable=SC2086
# shellcheck disable=SC2024

set -ex

# Avoid overlaps with previous runs
dmesg --clear

ln -s /repo/tests/clickhouse-test /usr/bin/clickhouse-test

# shellcheck source=../stateless/stress_tests.lib
source /repo/tests/docker_scripts/stress_tests.lib


install_binary /package_folder/clickhouse

# Thread Fuzzer allows to check more permutations of possible thread scheduling
# and find more potential issues.
export THREAD_FUZZER_CPU_TIME_PERIOD_US=1000
export THREAD_FUZZER_SLEEP_PROBABILITY=0.01
export THREAD_FUZZER_SLEEP_TIME_US_MAX=100000

# Not 1: the mutexes of jemalloc are fuzzed too, and with per-CPU arenas a thread moves its cache to
# the arena of the new CPU after every migration, which takes more mutexes.
export THREAD_FUZZER_pthread_mutex_lock_BEFORE_MIGRATE_PROBABILITY=0.1
export THREAD_FUZZER_pthread_mutex_lock_AFTER_MIGRATE_PROBABILITY=0.1
export THREAD_FUZZER_pthread_mutex_unlock_BEFORE_MIGRATE_PROBABILITY=0.1
export THREAD_FUZZER_pthread_mutex_unlock_AFTER_MIGRATE_PROBABILITY=0.1

export THREAD_FUZZER_pthread_mutex_lock_BEFORE_SLEEP_PROBABILITY=0.001
export THREAD_FUZZER_pthread_mutex_lock_AFTER_SLEEP_PROBABILITY=0.001
export THREAD_FUZZER_pthread_mutex_unlock_BEFORE_SLEEP_PROBABILITY=0.001
export THREAD_FUZZER_pthread_mutex_unlock_AFTER_SLEEP_PROBABILITY=0.001
export THREAD_FUZZER_pthread_mutex_lock_BEFORE_SLEEP_TIME_US_MAX=10000

export THREAD_FUZZER_pthread_mutex_lock_AFTER_SLEEP_TIME_US_MAX=10000
export THREAD_FUZZER_pthread_mutex_unlock_BEFORE_SLEEP_TIME_US_MAX=10000
export THREAD_FUZZER_pthread_mutex_unlock_AFTER_SLEEP_TIME_US_MAX=10000

export THREAD_FUZZER_EXPLICIT_SLEEP_PROBABILITY=0.001
export THREAD_FUZZER_EXPLICIT_MEMORY_EXCEPTION_PROBABILITY=0.001

export USE_ENCRYPTED_STORAGE=$((RANDOM % 2))

export ZOOKEEPER_FAULT_INJECTION=1
# Initial run without S3 to create system.*_log on local file system to make it
# available for dump via clickhouse-local
configure

# run before start_seaweedfs to have valid aws creds
cd /repo && python3 /repo/ci/jobs/scripts/clickhouse_proc.py logs_export_config

cd /repo && python3 /repo/ci/jobs/scripts/clickhouse_proc.py start_seaweedfs stateless || { echo "Failed to start seaweedfs"; exit 1; }
# A stress run cancels many of its writes (killed queries, stopped merges, restarts), and a cancelled
# multi-block upload to Azure leaves its staged blocks behind. Azure drops them a week after the last
# `Put Block` on the blob, and so does azurite-rs by default. It keeps them in memory, so they pile up
# until the end of the run: about 34 GiB in one run, and the server, which shares the memory of the
# container with it, rejects queries with `MEMORY_LIMIT_EXCEEDED`
# (https://github.com/ClickHouse/ClickHouse/pull/107667#issuecomment-7453524159).
# Drop them after five minutes instead: a quarter of the stress phase of a regular run
# (`--global-time-limit` below). The price: an upload that stays idle for longer between two blocks,
# or between the last block and the commit, fails with `InvalidBlockList`.
cd /repo && python3 /repo/ci/jobs/scripts/clickhouse_proc.py start_azurite --uncommitted-block-ttl 300 || { echo "Failed to start azurite"; exit 1; }

# Start Redpanda (Kafka-compatible broker) so that Kafka engine tests work and
# do not leave behind broken StorageKafka tables whose background threads cause
# the server to freeze under sanitizers during the post-stress restart. Fail fast
# if the broker cannot be started: continuing without it would reintroduce the
# very failure mode this mitigation is here to prevent.
bash /repo/ci/jobs/scripts/functional_tests/setup_kafka.sh || { echo "Failed to start Kafka (Redpanda)"; exit 1; }

start_server || { echo "Failed to start server"; exit 1; }

cd /repo && python3 /repo/ci/jobs/scripts/clickhouse_proc.py logs_export_start || echo "ERROR: Failed to start log exports"

clickhouse-client --query "CREATE DATABASE datasets"
clickhouse-client < /repo/tests/docker_scripts/create.sql
bash /repo/tests/docker_scripts/create_tpcds.sh
bash /repo/tests/docker_scripts/create_tpch.sh
clickhouse-client --query "SHOW TABLES FROM datasets"
clickhouse-client --query "SHOW TABLES FROM tpcds"
clickhouse-client --query "SHOW TABLES FROM tpch"

clickhouse-client --query "CREATE DATABASE IF NOT EXISTS test"

stop_server
mv /var/log/clickhouse-server/clickhouse-server.log /var/log/clickhouse-server/clickhouse-server.initial.log

# Randomize the mark and uncompressed cache policy (cache_policy.xml) across LRU, SLRU and SIEVE
# to exercise all eviction policies. SIEVE is only implemented for the CacheBase-backed caches,
# so it is not applied to the filesystem cache (storage_conf, backed by FileCachePolicy).
cache_policy=""
case $((RANDOM % 3)) in
    0) cache_policy="SLRU" ;;
    1) cache_policy="SIEVE" ;;
    *) cache_policy="LRU" ;;
esac

echo "Using mark/uncompressed cache policy: $cache_policy"

# The filesystem cache (storage_conf) is backed by a separate policy enum without SIEVE,
# so it keeps its own LRU/SLRU randomization.
file_cache_policy=""
if [ $((RANDOM % 2)) -eq 1 ]; then
    file_cache_policy="SLRU"
else
    file_cache_policy="LRU"
fi

echo "Using filesystem cache policy: $file_cache_policy"

if [ "$file_cache_policy" = "SLRU" ]; then
    sed -i.tmp "s|<cache_policy>LRU</cache_policy>|<cache_policy>SLRU</cache_policy>|" /etc/clickhouse-server/config.d/storage_conf*.xml
fi

# The mark and uncompressed caches default to SLRU (in cache_policy.xml).
if [ "$cache_policy" != "SLRU" ]; then
    sed -i.tmp -e "s|<mark_cache_policy>SLRU</mark_cache_policy>|<mark_cache_policy>$cache_policy</mark_cache_policy>|" -e "s|<uncompressed_cache_policy>SLRU</uncompressed_cache_policy>|<uncompressed_cache_policy>$cache_policy</uncompressed_cache_policy>|" /etc/clickhouse-server/config.d/cache_policy.xml
fi

# Randomize use_real_disk_size in cache
use_real_disk_size=$((RANDOM % 2))

echo "use_real_disk_size: $use_real_disk_size"
sudo cat /etc/clickhouse-server/config.d/storage_conf.xml \
| sed "s|<use_real_disk_size>[^<]*</use_real_disk_size>|<use_real_disk_size>$use_real_disk_size</use_real_disk_size>|" \
> /etc/clickhouse-server/config.d/storage_conf.xml.tmp
mv /etc/clickhouse-server/config.d/storage_conf.xml.tmp /etc/clickhouse-server/config.d/storage_conf.xml

start_server || { echo "Failed to start server"; exit 1; }

clickhouse-client --query "SYSTEM STOP THREAD FUZZER"

clickhouse-client --query "SHOW TABLES FROM datasets"
clickhouse-client --query "SHOW TABLES FROM tpcds"
clickhouse-client --query "SHOW TABLES FROM tpch"
clickhouse-client --query "SHOW TABLES FROM test"

if [[ "$USE_S3_STORAGE_FOR_MERGE_TREE" == "1" ]]; then
    TEMP_POLICY="s3_cache"
elif [[ "$USE_AZURE_STORAGE_FOR_MERGE_TREE" == "1" ]]; then
    TEMP_POLICY="azure_cache"
else
    random=$((RANDOM % 3))
    if [[ $random -eq 0 ]]; then
        TEMP_POLICY="default"
        echo "Using local storage policy"
    elif [[ $random -eq 1 ]]; then
        TEMP_POLICY="s3_cache"
        export USE_S3_STORAGE_FOR_MERGE_TREE=1
        echo "Using s3 storage policy"
    elif [[ $random -eq 2 ]]; then
        TEMP_POLICY="azure_cache"
        export USE_AZURE_STORAGE_FOR_MERGE_TREE=1
        echo "Using azure storage policy"
    fi
fi


clickhouse-client --query "CREATE TABLE test.hits_s3 (WatchID UInt64,  JavaEnable UInt8,  Title String,  GoodEvent Int16,
    EventTime DateTime,  EventDate Date,  CounterID UInt32,  ClientIP UInt32,  ClientIP6 FixedString(16),  RegionID UInt32,
    UserID UInt64,  CounterClass Int8,  OS UInt8,  UserAgent UInt8,  URL String,  Referer String,  URLDomain String,  RefererDomain String,
    Refresh UInt8,  IsRobot UInt8,  RefererCategories Array(UInt16),  URLCategories Array(UInt16), URLRegions Array(UInt32),
    RefererRegions Array(UInt32),  ResolutionWidth UInt16,  ResolutionHeight UInt16,  ResolutionDepth UInt8,  FlashMajor UInt8,
    FlashMinor UInt8,  FlashMinor2 String,  NetMajor UInt8,  NetMinor UInt8, UserAgentMajor UInt16,  UserAgentMinor FixedString(2),
    CookieEnable UInt8, JavascriptEnable UInt8,  IsMobile UInt8,  MobilePhone UInt8,  MobilePhoneModel String,  Params String,
    IPNetworkID UInt32,  TraficSourceID Int8, SearchEngineID UInt16,  SearchPhrase String,  AdvEngineID UInt8,  IsArtifical UInt8,
    WindowClientWidth UInt16,  WindowClientHeight UInt16,  ClientTimeZone Int16,  ClientEventTime DateTime,  SilverlightVersion1 UInt8,
    SilverlightVersion2 UInt8,  SilverlightVersion3 UInt32,  SilverlightVersion4 UInt16,  PageCharset String,  CodeVersion UInt32,
    IsLink UInt8,  IsDownload UInt8,  IsNotBounce UInt8,  FUniqID UInt64,  HID UInt32,  IsOldCounter UInt8, IsEvent UInt8,
    IsParameter UInt8,  DontCountHits UInt8,  WithHash UInt8, HitColor FixedString(1),  UTCEventTime DateTime,  Age UInt8,
    Sex UInt8,  Income UInt8,  Interests UInt16,  Robotness UInt8,  GeneralInterests Array(UInt16), RemoteIP UInt32,
    RemoteIP6 FixedString(16),  WindowName Int32,  OpenerName Int32,  HistoryLength Int16,  BrowserLanguage FixedString(2),
    BrowserCountry FixedString(2),  SocialNetwork String,  SocialAction String,  HTTPError UInt16, SendTiming Int32,
    DNSTiming Int32,  ConnectTiming Int32,  ResponseStartTiming Int32,  ResponseEndTiming Int32,  FetchTiming Int32,
    RedirectTiming Int32, DOMInteractiveTiming Int32,  DOMContentLoadedTiming Int32,  DOMCompleteTiming Int32,
    LoadEventStartTiming Int32,  LoadEventEndTiming Int32, NSToDOMContentLoadedTiming Int32,  FirstPaintTiming Int32,
    RedirectCount Int8, SocialSourceNetworkID UInt8,  SocialSourcePage String,  ParamPrice Int64, ParamOrderID String,
    ParamCurrency FixedString(3),  ParamCurrencyID UInt16, GoalsReached Array(UInt32),  OpenstatServiceName String,
    OpenstatCampaignID String,  OpenstatAdID String,  OpenstatSourceID String,  UTMSource String, UTMMedium String,
    UTMCampaign String,  UTMContent String,  UTMTerm String, FromTag String,  HasGCLID UInt8,  RefererHash UInt64,
    URLHash UInt64,  CLID UInt32,  YCLID UInt64,  ShareService String,  ShareURL String,  ShareTitle String,
    ParsedParams Nested(Key1 String,  Key2 String, Key3 String, Key4 String, Key5 String,  ValueDouble Float64),
    IslandID FixedString(16),  RequestNum UInt32,  RequestTry UInt8) ENGINE = MergeTree() PARTITION BY toYYYYMM(EventDate)
    ORDER BY (CounterID, EventDate, intHash32(UserID)) SAMPLE BY intHash32(UserID) SETTINGS index_granularity = 8192, storage_policy='$TEMP_POLICY'"
clickhouse-client --query "CREATE TABLE test.hits (WatchID UInt64,  JavaEnable UInt8,  Title String,  GoodEvent Int16,
    EventTime DateTime,  EventDate Date,  CounterID UInt32,  ClientIP UInt32,  ClientIP6 FixedString(16),  RegionID UInt32,
    UserID UInt64,  CounterClass Int8,  OS UInt8,  UserAgent UInt8,  URL String,  Referer String,  URLDomain String,
    RefererDomain String,  Refresh UInt8,  IsRobot UInt8,  RefererCategories Array(UInt16),  URLCategories Array(UInt16),
    URLRegions Array(UInt32),  RefererRegions Array(UInt32),  ResolutionWidth UInt16,  ResolutionHeight UInt16,  ResolutionDepth UInt8,
    FlashMajor UInt8, FlashMinor UInt8,  FlashMinor2 String,  NetMajor UInt8,  NetMinor UInt8, UserAgentMajor UInt16,
    UserAgentMinor FixedString(2),  CookieEnable UInt8, JavascriptEnable UInt8,  IsMobile UInt8,  MobilePhone UInt8,
    MobilePhoneModel String,  Params String,  IPNetworkID UInt32,  TraficSourceID Int8, SearchEngineID UInt16,
    SearchPhrase String,  AdvEngineID UInt8,  IsArtifical UInt8,  WindowClientWidth UInt16,  WindowClientHeight UInt16,
    ClientTimeZone Int16,  ClientEventTime DateTime,  SilverlightVersion1 UInt8, SilverlightVersion2 UInt8,  SilverlightVersion3 UInt32,
    SilverlightVersion4 UInt16,  PageCharset String,  CodeVersion UInt32,  IsLink UInt8,  IsDownload UInt8,  IsNotBounce UInt8,
    FUniqID UInt64,  HID UInt32,  IsOldCounter UInt8, IsEvent UInt8,  IsParameter UInt8,  DontCountHits UInt8,  WithHash UInt8,
    HitColor FixedString(1),  UTCEventTime DateTime,  Age UInt8,  Sex UInt8,  Income UInt8,  Interests UInt16,  Robotness UInt8,
    GeneralInterests Array(UInt16), RemoteIP UInt32,  RemoteIP6 FixedString(16),  WindowName Int32,  OpenerName Int32,
    HistoryLength Int16,  BrowserLanguage FixedString(2),  BrowserCountry FixedString(2),  SocialNetwork String,  SocialAction String,
    HTTPError UInt16, SendTiming Int32,  DNSTiming Int32,  ConnectTiming Int32,  ResponseStartTiming Int32,  ResponseEndTiming Int32,
    FetchTiming Int32,  RedirectTiming Int32, DOMInteractiveTiming Int32,  DOMContentLoadedTiming Int32,  DOMCompleteTiming Int32,
    LoadEventStartTiming Int32,  LoadEventEndTiming Int32, NSToDOMContentLoadedTiming Int32,  FirstPaintTiming Int32,
    RedirectCount Int8, SocialSourceNetworkID UInt8,  SocialSourcePage String,  ParamPrice Int64, ParamOrderID String,
    ParamCurrency FixedString(3),  ParamCurrencyID UInt16, GoalsReached Array(UInt32),  OpenstatServiceName String,
    OpenstatCampaignID String,  OpenstatAdID String,  OpenstatSourceID String,  UTMSource String, UTMMedium String,
    UTMCampaign String,  UTMContent String,  UTMTerm String, FromTag String,  HasGCLID UInt8,  RefererHash UInt64,
    URLHash UInt64,  CLID UInt32,  YCLID UInt64,  ShareService String,  ShareURL String,  ShareTitle String,
    ParsedParams Nested(Key1 String,  Key2 String, Key3 String, Key4 String, Key5 String,  ValueDouble Float64),
    IslandID FixedString(16),  RequestNum UInt32,  RequestTry UInt8) ENGINE = MergeTree() PARTITION BY toYYYYMM(EventDate)
    ORDER BY (CounterID, EventDate, intHash32(UserID)) SAMPLE BY intHash32(UserID) SETTINGS index_granularity = 8192, storage_policy='$TEMP_POLICY'"
clickhouse-client --query "CREATE TABLE test.visits (CounterID UInt32,  StartDate Date,  Sign Int8,  IsNew UInt8,
    VisitID UInt64,  UserID UInt64,  StartTime DateTime,  Duration UInt32,  UTCStartTime DateTime,  PageViews Int32,
    Hits Int32,  IsBounce UInt8,  Referer String,  StartURL String,  RefererDomain String,  StartURLDomain String,
    EndURL String,  LinkURL String,  IsDownload UInt8,  TraficSourceID Int8,  SearchEngineID UInt16,  SearchPhrase String,
    AdvEngineID UInt8,  PlaceID Int32,  RefererCategories Array(UInt16),  URLCategories Array(UInt16),  URLRegions Array(UInt32),
    RefererRegions Array(UInt32),  IsYandex UInt8,  GoalReachesDepth Int32,  GoalReachesURL Int32,  GoalReachesAny Int32,
    SocialSourceNetworkID UInt8,  SocialSourcePage String,  MobilePhoneModel String,  ClientEventTime DateTime,  RegionID UInt32,
    ClientIP UInt32,  ClientIP6 FixedString(16),  RemoteIP UInt32,  RemoteIP6 FixedString(16),  IPNetworkID UInt32,
    SilverlightVersion3 UInt32,  CodeVersion UInt32,  ResolutionWidth UInt16,  ResolutionHeight UInt16,  UserAgentMajor UInt16,
    UserAgentMinor UInt16,  WindowClientWidth UInt16,  WindowClientHeight UInt16,  SilverlightVersion2 UInt8,  SilverlightVersion4 UInt16,
    FlashVersion3 UInt16,  FlashVersion4 UInt16,  ClientTimeZone Int16,  OS UInt8,  UserAgent UInt8,  ResolutionDepth UInt8,
    FlashMajor UInt8,  FlashMinor UInt8,  NetMajor UInt8,  NetMinor UInt8,  MobilePhone UInt8,  SilverlightVersion1 UInt8,
    Age UInt8,  Sex UInt8,  Income UInt8,  JavaEnable UInt8,  CookieEnable UInt8,  JavascriptEnable UInt8,  IsMobile UInt8,
    BrowserLanguage UInt16,  BrowserCountry UInt16,  Interests UInt16,  Robotness UInt8,  GeneralInterests Array(UInt16),
    Params Array(String),  Goals Nested(ID UInt32, Serial UInt32, EventTime DateTime,  Price Int64,  OrderID String, CurrencyID UInt32),
    WatchIDs Array(UInt64),  ParamSumPrice Int64,  ParamCurrency FixedString(3),  ParamCurrencyID UInt16,  ClickLogID UInt64,
    ClickEventID Int32,  ClickGoodEvent Int32,  ClickEventTime DateTime,  ClickPriorityID Int32,  ClickPhraseID Int32,  ClickPageID Int32,
    ClickPlaceID Int32,  ClickTypeID Int32,  ClickResourceID Int32,  ClickCost UInt32,  ClickClientIP UInt32,  ClickDomainID UInt32,
    ClickURL String,  ClickAttempt UInt8,  ClickOrderID UInt32,  ClickBannerID UInt32,  ClickMarketCategoryID UInt32,  ClickMarketPP UInt32,
    ClickMarketCategoryName String,  ClickMarketPPName String,  ClickAWAPSCampaignName String,  ClickPageName String,  ClickTargetType UInt16,
    ClickTargetPhraseID UInt64,  ClickContextType UInt8,  ClickSelectType Int8,  ClickOptions String,  ClickGroupBannerID Int32,
    OpenstatServiceName String,  OpenstatCampaignID String,  OpenstatAdID String,  OpenstatSourceID String,  UTMSource String,
    UTMMedium String,  UTMCampaign String,  UTMContent String,  UTMTerm String,  FromTag String,  HasGCLID UInt8,  FirstVisit DateTime,
    PredLastVisit Date,  LastVisit Date,  TotalVisits UInt32,  TraficSource    Nested(ID Int8,  SearchEngineID UInt16, AdvEngineID UInt8,
    PlaceID UInt16, SocialSourceNetworkID UInt8, Domain String, SearchPhrase String, SocialSourcePage String),  Attendance FixedString(16),
    CLID UInt32,  YCLID UInt64,  NormalizedRefererHash UInt64,  SearchPhraseHash UInt64,  RefererDomainHash UInt64,  NormalizedStartURLHash UInt64,
    StartURLDomainHash UInt64,  NormalizedEndURLHash UInt64,  TopLevelDomain UInt64,  URLScheme UInt64,  OpenstatServiceNameHash UInt64,
    OpenstatCampaignIDHash UInt64,  OpenstatAdIDHash UInt64,  OpenstatSourceIDHash UInt64,  UTMSourceHash UInt64,  UTMMediumHash UInt64,
    UTMCampaignHash UInt64,  UTMContentHash UInt64,  UTMTermHash UInt64,  FromHash UInt64,  WebVisorEnabled UInt8,  WebVisorActivity UInt32,
    ParsedParams    Nested(Key1 String,  Key2 String,  Key3 String,  Key4 String, Key5 String, ValueDouble    Float64),
    Market Nested(Type UInt8, GoalID UInt32, OrderID String,  OrderPrice Int64,  PP UInt32,  DirectPlaceID UInt32,  DirectOrderID  UInt32,
    DirectBannerID UInt32,  GoodID String, GoodName String, GoodQuantity Int32,  GoodPrice Int64),  IslandID FixedString(16))
    ENGINE = CollapsingMergeTree(Sign) PARTITION BY toYYYYMM(StartDate) ORDER BY (CounterID, StartDate, intHash32(UserID), VisitID)
    SAMPLE BY intHash32(UserID) SETTINGS index_granularity = 8192, storage_policy='$TEMP_POLICY'"

# `--max_execution_time` is enforced cooperatively: the deadline is raised out of band and ends the
# query only where its threads observe it, so it does not bound a statement parked in blocking I/O.
# Bound each INSERT in wall-clock time instead.
PREP_MAX_EXECUTION_TIME=600
PREP_STATEMENT_TIMEOUT=$((PREP_MAX_EXECUTION_TIME + 300))
PREP_STDERR=/tmp/prep_statement.err

function run_prep_statement()
{
    local rc=0
    LC_ALL=C timeout --verbose --signal=TERM --kill-after=60 "$PREP_STATEMENT_TIMEOUT" "$@" \
        2> "$PREP_STDERR" || rc=$?
    cat "$PREP_STDERR" >&2

    # An expiry is 124 with the TERM diagnostic, or 137 with the KILL one. Neither half identifies it
    # alone: `clickhouse-client` exits with the server's error code, and a signal the wrapper merely
    # forwarded exits 143 after printing the same TERM line.
    case "$rc" in
        124) grep -qF "sending signal TERM to command" "$PREP_STDERR" || return $rc ;;
        137) grep -qF "sending signal KILL to command" "$PREP_STDERR" || return $rc ;;
        *) return $rc ;;
    esac

    echo -e "Stateful data preparation statement exceeded ${PREP_STATEMENT_TIMEOUT}s (see gdb.log)$FAIL" >> /test_output/test_results.tsv
    echo "thread apply all backtrace (on stateful prep bound)" >> /test_output/gdb.log
    timeout --verbose --signal=TERM --kill-after=60 30m gdb -batch -ex 'thread apply all backtrace' -p "$(serving_server_pid)" | ts '%Y-%m-%d %H:%M:%S' >> /test_output/gdb.log
    kill_server
    exit 1
}

# Might fail in sanitizer runs, not very important
set +e
run_prep_statement clickhouse-client --max_execution_time "$PREP_MAX_EXECUTION_TIME" --max_memory_usage 30G --max_memory_usage_for_user 30G --query "INSERT INTO test.hits_s3 SELECT * FROM datasets.hits_v1 SETTINGS enable_filesystem_cache_on_write_operations=0, max_insert_threads=16"
run_prep_statement clickhouse-client --max_execution_time "$PREP_MAX_EXECUTION_TIME" --max_memory_usage 30G --max_memory_usage_for_user 30G --query "INSERT INTO test.hits SELECT * FROM datasets.hits_v1 SETTINGS enable_filesystem_cache_on_write_operations=0, max_insert_threads=16"
run_prep_statement clickhouse-client --max_execution_time "$PREP_MAX_EXECUTION_TIME" --max_memory_usage 30G --max_memory_usage_for_user 30G --query "INSERT INTO test.visits SELECT * FROM datasets.visits_v1 SETTINGS enable_filesystem_cache_on_write_operations=0, max_insert_threads=16"

clickhouse-client --query "DROP TABLE datasets.visits_v1 SYNC"
clickhouse-client --query "DROP TABLE datasets.hits_v1 SYNC"
# Drop `tpch` before the storage policy switch below. Its tables live on the `default` disk which becomes unavailable under
# `azure_cache`/`s3_cache`, preventing the server from starting. `tpcds` is not dropped because web disk survives policy changes.
clickhouse-client --query "DROP DATABASE IF EXISTS tpch SYNC"

clickhouse-client --query "SHOW TABLES FROM test"
set -e


stop_server

# Let's enable S3 storage by default
export RANDOMIZE_OBJECT_KEY_TYPE=1
export ZOOKEEPER_FAULT_INJECTION=1
# THREAD_POOL_FAULT_INJECTION is not exported here: if `cannot_allocate_thread_injection.xml`
# is installed before the server starts, the smoke-check `CREATE DATABASE ... ON CLUSTER`
# can hit `CANNOT_SCHEDULE_TASK` and break the HTTP response. `stress.py` installs the
# config and `SYSTEM RELOAD CONFIG`s the server after the smoke check passes.
export CLICKHOUSE_FAILPOINTS_INJECTION=1
configure
configure_limits

if [[ "$USE_S3_STORAGE_FOR_MERGE_TREE" == "1" || "$USE_AZURE_STORAGE_FOR_MERGE_TREE" == "1" ]]; then
    # But we still need default disk because some tables loaded only into it
    if [[ $USE_S3_STORAGE_FOR_MERGE_TREE == "1" ]]; then
        if [[ $USE_ENCRYPTED_STORAGE == "1" ]]; then
            file=/etc/clickhouse-server/config.d/s3_encrypted_storage_policy_for_merge_tree_by_default.xml
        else
            file=/etc/clickhouse-server/config.d/s3_storage_policy_by_default.xml
        fi
    elif [[ "$USE_AZURE_STORAGE_FOR_MERGE_TREE" == "1" ]]; then
        if [[ $USE_ENCRYPTED_STORAGE == "1" ]]; then
            file=/etc/clickhouse-server/config.d/azure_encrypted_storage_policy_by_default.xml
        else
            file=/etc/clickhouse-server/config.d/azure_storage_policy_by_default.xml
        fi
    else
        echo "ERROR: Failed to find azure storage policy by default file"
        exit 1
    fi

    sed -i.tmp "s|<main><disk>cached_azure</disk></main>|<main><disk>cached_azure</disk></main><default><disk>default</disk></default>|" "$file"

    sudo chown clickhouse "$file"
    sudo chgrp clickhouse "$file"
fi


# Disable experimental transactions support.
# TODO: Enable back after the issue with `assertHasValidVersionMetadata` will be fixed:
# https://play.clickhouse.com/play?user=play&run=1#U0VMRUNUIGNoZWNrX3N0YXJ0X3RpbWUsIGNoZWNrX25hbWUsIHRlc3RfbmFtZSwgcmVwb3J0X3VybApGUk9NIGNoZWNrcwpXSEVSRSAxCiAgICBBTkQgY2hlY2tfc3RhcnRfdGltZSA+PSBub3coKSAtIElOVEVSVkFMIDEwIERBWQogICAgQU5EIChoZWFkX3JlZiA9ICdtYXN0ZXInIEFORCBzdGFydHNXaXRoKGhlYWRfcmVwbywgJ0NsaWNrSG91c2UvJykpCiAgICBBTkQgdGVzdF9zdGF0dXMgIT0gJ1NLSVBQRUQnCiAgICBBTkQgKHRlc3Rfc3RhdHVzIExJS0UgJ0YlJyBPUiB0ZXN0X3N0YXR1cyBMSUtFICdFJScpCiAgICBBTkQgY2hlY2tfc3RhdHVzICE9ICdzdWNjZXNzJwogICAgQU5EIGNoZWNrX25hbWUgTk9UIExJS0UgJ2xpYkZ1enplciUnCiAgICBBTkQgY2hlY2tfbmFtZSAhPSAnQ2xpY2tIb3VzZSBLZWVwZXIgSmVwc2VuJwogICAgQU5EIHRlc3RfbmFtZSBMSUtFICclYXNzZXJ0SGFzVmFsaWRWZXJzaW9uTWV0YWRhdGElJwpPUkRFUiBCWSBjaGVja19zdGFydF90aW1lIERFU0M=
rm -f /etc/clickhouse-server/config.d/transactions.xml

sed -i.tmp "s|<level>trace</level>|<level>test</level>|" /etc/clickhouse-server/config.d/logger_trace.xml

if [ "$file_cache_policy" = "SLRU" ]; then
    sed -i.tmp "s|<cache_policy>LRU</cache_policy>|<cache_policy>SLRU</cache_policy>|" /etc/clickhouse-server/config.d/storage_conf*.xml
fi

# The mark and uncompressed caches default to SLRU (in cache_policy.xml).
if [ "$cache_policy" != "SLRU" ]; then
    sed -i.tmp -e "s|<mark_cache_policy>SLRU</mark_cache_policy>|<mark_cache_policy>$cache_policy</mark_cache_policy>|" -e "s|<uncompressed_cache_policy>SLRU</uncompressed_cache_policy>|<uncompressed_cache_policy>$cache_policy</uncompressed_cache_policy>|" /etc/clickhouse-server/config.d/cache_policy.xml
fi

# Randomize async_load_databases
if [ $((RANDOM % 2)) -eq 0 ]; then
    echo "<clickhouse><async_load_databases>false</async_load_databases></clickhouse>" \
        | sudo tee /etc/clickhouse-server/config.d/enable_async_load_databases.xml > /dev/null
fi

# Randomize concurrent_threads_scheduler (default is max_min_fair)
if [ $((RANDOM % 2)) -eq 1 ]; then
    echo "<clickhouse><concurrent_threads_scheduler>fair_round_robin</concurrent_threads_scheduler></clickhouse>" \
        | sudo tee /etc/clickhouse-server/config.d/enable_max_min_fair_scheduler.xml > /dev/null
fi

# Cap the recursion-controlling parser/AST settings. The stress test ignores `no-*` build
# tags and runs the query fuzzer over every query, so deeply nested expressions (e.g. test
# 04412's formatQuery of a 20000-deep array literal) would otherwise build huge queries that
# hang the server under sanitizers and trip the hung check.
cp -av --dereference /repo/ci/jobs/scripts/fuzzer/limit-recursion-settings.xml /etc/clickhouse-server/users.d/

# Randomize Keeper fault injection for `S3Queue`. It is read from the settings of the global context,
# which take the default profile only at startup, so it cannot be a query or a reloaded setting.
# Use `tee` to write as root: a plain `>` redirect runs in the current shell, which `sudo` does not elevate.
if [ $((RANDOM % 2)) -eq 0 ]; then
    echo "<clickhouse><profiles><default><s3queue_keeper_fault_injection_probability>0.01</s3queue_keeper_fault_injection_probability></default></profiles></clickhouse>" \
        | sudo tee /etc/clickhouse-server/users.d/s3queue_keeper_fault_injection.xml > /dev/null
fi

# Randomize allocation failures inside merges and mutations. Their thread groups take the settings of the
# background profile (see `background_profile.xml`), built only at startup, so client options never reach them.
if [ $((RANDOM % 3)) -eq 0 ]; then
    echo "<clickhouse><profiles><background><memory_tracker_fault_probability>0.001</memory_tracker_fault_probability></background></profiles></clickhouse>" \
        | sudo tee /etc/clickhouse-server/users.d/background_memory_fault_injection.xml > /dev/null
fi

# Randomize Keeper fault injection around a `ReplicatedMergeTree` part commit, to exercise the commit
# retry path. These are `MergeTree` settings, read only by `StorageReplicatedMergeTree`, so they go in
# the default `<merge_tree>` config and affect replicated tables only.
if [ $((RANDOM % 2)) -eq 0 ]; then
    echo "<clickhouse><merge_tree><fault_probability_before_part_commit>0.01</fault_probability_before_part_commit><fault_probability_after_part_commit>0.01</fault_probability_after_part_commit></merge_tree></clickhouse>" \
        | sudo tee /etc/clickhouse-server/config.d/replicated_part_commit_fault_injection.xml > /dev/null
fi

start_server || { echo "Failed to start server"; exit 1; }

# clickhouse-test must know which storage backend the server actually uses, or its storage skip
# tags are inert and incompatible tests run on an unsupported backend. Both variables are already
# final here: the policy choice above, including its RANDOM % 3 fallback, exports them.
test_cmd_opts=""
if [[ "$USE_S3_STORAGE_FOR_MERGE_TREE" == "1" ]]; then
    test_cmd_opts=" --s3-storage"
elif [[ "$USE_AZURE_STORAGE_FOR_MERGE_TREE" == "1" ]]; then
    test_cmd_opts=" --azure-blob-storage"
fi

cd /repo/tests/ || exit 1  # clickhouse-test can find queries dir from there
# The capture path stays outside /test_output, which is uploaded wholesale.
run_capturing_output /tmp/stress_script.log \
    python3 /repo/ci/jobs/scripts/stress/stress.py --test-cmd="/usr/bin/clickhouse-test${test_cmd_opts}" --hung-check --drop-databases --output-folder /test_output --skip-func-tests "$SKIP_TESTS_OPTION" --global-time-limit "${STRESS_GLOBAL_TIME_LIMIT:-1200}" --encrypted-storage "$USE_ENCRYPTED_STORAGE"
stress_script_exit_code=$?
set -e
append_script_result_row /test_output/test_results.tsv "$stress_script_exit_code" \
    /tmp/stress_script.log

stop_server
mv /var/log/clickhouse-server/clickhouse-server.log /var/log/clickhouse-server/clickhouse-server.stress.log

# NOTE Disable thread fuzzer before server start with data after stress test.
# In debug build it can take a lot of time.
unset "${!THREAD_@}"
# Disable cannot_allocate_thread_fault_injection_probability so the post-stress
# restart can load tables asynchronously. `-f` covers the case where the smoke
# check aborted before stress.py installed the symlink.
rm -f /etc/clickhouse-server/config.d/cannot_allocate_thread_injection.xml
rm -f /etc/clickhouse-server/config.d/fail_points_active.xml
# Async load jobs run after ZooKeeper faults arm, so an injected `Session expired` would fail check_async_load_databases.
rm -f /etc/clickhouse-server/config.d/zookeeper_fault_injection.xml

# Use a larger timeout for the post-stress restart: under sanitizers with
# async_load_databases=false the server may need minutes to load all tables.
if ! start_server 10 600; then
    echo "Failed to start server"
    check_logs_for_critical_errors ||:
    exit 1
fi

check_server_start

# The listener opens before tables finish loading, so a broken table fails in the background loader, not at startup.
check_async_load_databases

stop_server

[ -f /var/log/clickhouse-server/clickhouse-server.log ] || echo -e "Server log does not exist\tFAIL"
[ -f /var/log/clickhouse-server/stderr.log ] || echo -e "Stderr log does not exist\tFAIL"

mv /var/log/clickhouse-server/clickhouse-server.log /var/log/clickhouse-server/clickhouse-server.final.log

# Grep logs for sanitizer asserts, crashes and other critical errors
check_logs_for_critical_errors

tar -chf /test_output/coordination.tar /var/lib/clickhouse/coordination ||:

collect_query_and_trace_logs
collect_jemalloc_profiles /var/log/clickhouse-server/clickhouse-server*.log

mv /var/log/clickhouse-server/stderr.log /test_output/
