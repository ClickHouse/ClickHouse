import pytest
from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)

# This test validates that background operations can use a dedicated 'background' user profile when it's configured.
# The feature and behavior is described at #93905
# We leverage 'sleepEachRow' for mutate queries to trigger operation timeout:
# - in cases where 'default' is used - mutations are expected to fail
# - in cases where the new 'background' profile is used - mutations will succeed, as the timeout will be increased

# We spin up a node with unique configuration for each scnenario to be checked
# 1. [EXPECTED FAILURE] Default configuration only, operation timeout is 3s and implicitly applied via 'default' profile
node1 = cluster.add_instance("node1")
# 2. [EXPECTED SUCCESS] 'background' profile sets timeout to 5s and mutations are using it
node2 = cluster.add_instance("node2", user_configs=['configs/background_profile.xml'])
# 3. [EXPECTED FAILURE] Default configuration only, operation timeout is set to 0.3s and we check that mutation are using it via 'default' profile
node3 = cluster.add_instance("node3", user_configs=['configs/tightened_default_profile.xml'])
# 4. [EXPECTED SUCCESS] 'background' profile sets timeout to 0.5s and mutations are using it
node4 = cluster.add_instance("node4", user_configs=["configs/tightened_background_profile.xml"])
# 5. [EXPECTED SUCCESS] 'custom' profile is set to be used by background operations, it sets timeout to 0.5s and mutations are using it
node5 = cluster.add_instance(
    "node5",
    main_configs=["configs/custom_server_config.xml"],
    user_configs=["configs/tightened_custom_profile.xml"]
)
# 6. [EXPECTED FAILURE] with default, then [EXPECTED SUCCESS] after creating a new 'background' profile, without a server restart and after one
node6 = cluster.add_instance("node6", stay_alive=True)
# 7. [EXPECTED FAILURE] when trying to ALTER a pre-configured profile on fly via SQL
node7 = cluster.add_instance("node7", user_configs=["configs/empty_background_profile.xml"])
# 8. A change of the background profile 'bg' in users.d applies to merges and mutations after SYSTEM RELOAD CONFIG
node8 = cluster.add_instance(
    "node8",
    main_configs=["configs/bg_background_profile.xml"],
    user_configs=["configs/bg_profile.xml"],
)
# 9. CREATE / ALTER / DROP SETTINGS PROFILE of the 'background' profile, or of a profile it inherits from, applies to merges and mutations
node9 = cluster.add_instance("node9")
# 10. 'background' profile sets session_timezone, and an INSERT computes the sorting key in it, as merges do
node10 = cluster.add_instance("node10", user_configs=["configs/timezone_background_profile.xml"])


@pytest.fixture(scope="module", autouse=True)
def started_cluster():
  try:
      cluster.start()
      yield cluster
  finally:
      cluster.shutdown()

def get_table_name(instance):
    table_name = "test_table"
    return f"{table_name}_{instance.name}"


def prepare_data(instance):
  table_name = get_table_name(instance)

  instance.query(f"DROP TABLE IF EXISTS {table_name} SYNC")

  instance.query(f"""
    CREATE TABLE IF NOT EXISTS {table_name} (
      v1 UInt16
    ) ENGINE = MergeTree()
  """)

  instance.query(f"INSERT INTO {table_name} VALUES (1), (2), (3), (4)")

def assert_mutate_blocking(instance, sleep_sec_per_row, expected_failure=False):
  query = f"""
    ALTER TABLE {get_table_name(instance)} UPDATE v1 = (v1 + 1)
    WHERE sleepEachRow({sleep_sec_per_row})==0
    SETTINGS mutations_sync=1
  """

  if expected_failure:
    instance.query_and_get_error(query)
  else:
    instance.query(query)


def test_excpected_failure_with_default_profile(started_cluster):
  # this case is kinda redundant, it's destined to fire if the default for <function_sleep_max_microseconds_per_block> ever changes
  # and we'll have to adjust timeout expectations for this test
  prepare_data(instance=node1)
  assert_mutate_blocking(instance=node1, sleep_sec_per_row=1, expected_failure=True)
  print("Check 1: background operation failed as expected with all defaults")

def test_background_profile_configured_with_all_defaults(started_cluster):
  prepare_data(instance=node2)
  assert_mutate_blocking(instance=node2, sleep_sec_per_row=1)
  print("Check 2: background operation succeeds with 'background' profile minimally configured")

def test_excpected_failure_with_tightened_default_profile(started_cluster):
  prepare_data(instance=node3)
  assert_mutate_blocking(instance=node3, sleep_sec_per_row=0.1, expected_failure=True)
  print("Check 3: background operation failed as expected with a tighter query timeout")

def test_background_profile_configured(started_cluster):
  prepare_data(instance=node4)
  assert_mutate_blocking(instance=node4, sleep_sec_per_row=0.1)
  print("Check 4: background operation succeeds with 'background' profile configured")

def test_custom_background_profile_configured(started_cluster):
  prepare_data(instance=node5)
  assert_mutate_blocking(instance=node5, sleep_sec_per_row=0.1)
  print("Check 5: background operation succeeds with a custom background profile configured")

def test_switching_to_background_profile_in_flight(started_cluster):
  prepare_data(instance=node6)
  assert_mutate_blocking(instance=node6, sleep_sec_per_row=1, expected_failure=True)
  # Clean up the failed mutation, the next mutations would wait for it
  node6.query(f"KILL MUTATION WHERE table = '{get_table_name(node6)}'")

  # Attempt to modify 'background' profile without having it created first should fail
  node6.query_and_get_error("ALTER SETTINGS PROFILE background SETTINGS function_sleep_max_microseconds_per_block=5000000")
  # Now it'll work
  node6.query("CREATE SETTINGS PROFILE background")
  node6.query("ALTER SETTINGS PROFILE background SETTINGS function_sleep_max_microseconds_per_block=5000000")
  # The newly created profile applies to background operations without a server restart
  assert_mutate_blocking(instance=node6, sleep_sec_per_row=1)

  node6.restart_clickhouse()
  # And after a restart too
  assert_mutate_blocking(instance=node6, sleep_sec_per_row=1)
  print("Check 6: background created in flight")

def test_changing_profile_in_flight(started_cluster):
  prepare_data(instance=node7)
  assert_mutate_blocking(instance=node7, sleep_sec_per_row=1, expected_failure=True)

  node7.query_and_get_error("ALTER SETTINGS PROFILE background SETTINGS function_sleep_max_microseconds_per_block=5000000")
  
  print("Check 7: background can't be created in config and modified via SQL")


def mutation_marker(instance):
  # The marker and the current database that a mutation runs with
  table_name = f"t_mutation_marker_{instance.name}"
  instance.query(f"DROP TABLE IF EXISTS {table_name} SYNC")
  instance.query(f"CREATE TABLE {table_name} (k UInt8, s String, d String) ENGINE = MergeTree ORDER BY k")
  instance.query(f"INSERT INTO {table_name} VALUES (1, '', '')")
  instance.query(f"""
    ALTER TABLE {table_name} UPDATE s = toString(getSettingOrDefault('custom_bg_marker', 'none')), d = currentDatabase()
    WHERE 1
    SETTINGS mutations_sync = 1
  """)
  marker, database = instance.query(f"SELECT s, d FROM {table_name}").rstrip("\n").split("\t")
  instance.query(f"DROP TABLE {table_name} SYNC")
  return marker, database


def merge_marker(instance):
  # A merge that can remove rows rebuilds the aggregate projection with its own settings
  table_name = f"t_merge_marker_{instance.name}"
  instance.query(f"DROP TABLE IF EXISTS {table_name} SYNC")
  instance.query(f"""
    CREATE TABLE {table_name}
    (
      x UInt64,
      v UInt64,
      PROJECTION p (SELECT x, max(concat(toString(getSettingOrDefault('custom_bg_marker', 'none')), '_', toString(v))) GROUP BY x)
    )
    ENGINE = ReplacingMergeTree(v) ORDER BY x
    SETTINGS deduplicate_merge_projection_mode = 'rebuild'
  """)
  instance.query(f"INSERT INTO {table_name} VALUES (1, 1)")
  instance.query(f"INSERT INTO {table_name} VALUES (1, 2)")
  instance.query(f"OPTIMIZE TABLE {table_name} FINAL")
  result = instance.query(
    f"SELECT finalizeAggregation(COLUMNS('^max')) FROM mergeTreeProjection(currentDatabase(), {table_name}, p)"
  ).strip()
  instance.query(f"DROP TABLE {table_name} SYNC")
  assert result.endswith("_2"), result
  return result[: -len("_2")]


def assert_background_marker(instance, expected_marker, expected_database):
  assert mutation_marker(instance) == (expected_marker, expected_database)
  assert merge_marker(instance) == expected_marker


BG_PROFILE_PATH = "/etc/clickhouse-server/users.d/bg_profile.xml"


def set_bg_profile(instance, marker):
  # Rewrites the users.d file with profile 'bg' (none if `marker` is None) and reloads the config
  profile = "" if marker is None else f"<bg><custom_bg_marker>'{marker}'</custom_bg_marker></bg>"
  content = f"<clickhouse><profiles>{profile}</profiles></clickhouse>"
  instance.exec_in_container(["bash", "-c", f"cat > {BG_PROFILE_PATH} <<'EOF'\n{content}\nEOF"])
  instance.query("SYSTEM RELOAD CONFIG")


def test_background_profile_reloaded_from_users_config(started_cluster):
  database = mutation_marker(node8)[1]
  assert_background_marker(node8, "v1", database)

  set_bg_profile(node8, "v2")
  assert_background_marker(node8, "v2", database)

  # A background profile that cannot be applied keeps the previous settings
  set_bg_profile(node8, None)
  assert node8.contains_in_log("Cannot apply the changes of the background profile")
  assert_background_marker(node8, "v2", database)

  set_bg_profile(node8, "v3")
  assert_background_marker(node8, "v3", database)
  print("Check 8: the background profile is reloaded from users.d")


def test_background_profile_changed_by_sql(started_cluster):
  database = mutation_marker(node9)[1]
  assert_background_marker(node9, "none", database)

  node9.query("CREATE SETTINGS PROFILE background SETTINGS custom_bg_marker = 'c1'")
  assert_background_marker(node9, "c1", database)

  node9.query("ALTER SETTINGS PROFILE background SETTINGS custom_bg_marker = 'a1'")
  assert_background_marker(node9, "a1", database)

  # A change of a profile that the background profile inherits from
  node9.query("CREATE SETTINGS PROFILE p_parent SETTINGS custom_bg_marker = 'p1'")
  node9.query("ALTER SETTINGS PROFILE background SETTINGS INHERIT 'p_parent'")
  assert_background_marker(node9, "p1", database)

  node9.query("ALTER SETTINGS PROFILE p_parent SETTINGS custom_bg_marker = 'p2'")
  assert_background_marker(node9, "p2", database)

  # Without the 'background' profile background operations use the system profile again
  node9.query("DROP SETTINGS PROFILE background")
  assert_background_marker(node9, "none", database)

  node9.query("DROP SETTINGS PROFILE p_parent")
  print("Check 9: the background profile is changed by SQL")


def test_insert_computes_sorting_key_in_background_profile_timezone(started_cluster):
  table_name = get_table_name(node10)
  assert node10.query("SELECT serverTimezone() != 'Asia/Tokyo'") == "1\n"

  node10.query(f"DROP TABLE IF EXISTS {table_name} SYNC")
  # `toDate` of an `Int64` reads the time zone when it runs, so merges compute it in the zone of the 'background' profile.
  node10.query(f"CREATE TABLE {table_name} (ts Int64, id UInt32) ENGINE = MergeTree ORDER BY (toDate(ts), id) SETTINGS index_granularity = 4")
  for session_timezone in ["", "Asia/Tokyo", "America/Los_Angeles"]:
    node10.query(
      f"INSERT INTO {table_name} SELECT 1704067200 + number * 3600, 1000 - number FROM numbers(72) SETTINGS session_timezone = '{session_timezone}'"
    )

  # Parts whose rows are not sorted by the sorting key computed in the zone of the 'background' profile.
  unsorted_parts = f"""
    SELECT countIf(part_keys != arraySort(part_keys)) FROM (
      SELECT arrayMap(x -> (x.1, x.2), arraySort(x -> x.3, groupArray((toDate(ts), id, _part_offset)))) AS part_keys
      FROM {table_name} GROUP BY _part)
    SETTINGS session_timezone = 'Asia/Tokyo'
  """
  assert node10.query(unsorted_parts) == "0\n"
  node10.query(f"OPTIMIZE TABLE {table_name} FINAL")
  assert node10.query(unsorted_parts) == "0\n"
  assert node10.query(f"SELECT count() FROM {table_name}") == "216\n"
  print("Check 10: an INSERT computes the sorting key in the session_timezone of the 'background' profile")
