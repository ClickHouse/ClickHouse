-- Tags: no-parallel
-- Tag no-parallel: CREATE RESOURCE claims the system-global MASTER THREAD, WORKER THREAD, QUERY and
--   MEMORY RESERVATION roles; only one resource per role may exist server-wide.
--
-- How workload settings are resolved: docs/concepts/features/configuration/server-config/workload-scheduling.mdx
--   - the setting list under "To customize workload the following settings could be used",
--   - the `SETTINGS x = y FOR <resource>` form just below it,
--   - the `inflight_limit` / `bandwidth_limit` / `limit` node options under "types and options",
--     which is what `system.scheduler` reports back.
-- Each node sits at `<workload>/<node>`, so `splitByChar('/', path)[-2]` names the owning workload
-- and the shape of the tree above it does not matter.

CREATE RESOURCE 06018_io (WRITE DISK 06018_disk);
CREATE RESOURCE 06018_cpu (MASTER THREAD, WORKER THREAD);
CREATE RESOURCE 06018_q (QUERY);
CREATE RESOURCE 06018_mem (MEMORY RESERVATION);
CREATE WORKLOAD 06018_all;

-- A Float64 setting may be given as a string, which is read with a size suffix (docs: `max_bytes_per_second = '1Mi'`).
CREATE WORKLOAD 06018_w01 IN 06018_all SETTINGS max_bytes_per_second = '1Mi';

-- A UInt64 above the `Int64` range saturates to `Int64` max, which is the unlimited value of a
-- semaphore. `max_requests` and `max_cost` are the backward-compatible names of `max_io_requests`
-- and `max_bytes_inflight`.
CREATE WORKLOAD 06018_w02 IN 06018_all SETTINGS max_requests = 18446744073709551615, max_cost = 50;

-- Zero also means unlimited, and a `FOR <resource>` value is the one used for that resource.
CREATE WORKLOAD 06018_w03 IN 06018_all SETTINGS max_requests = 0 FOR 06018_io, max_cost = 50 FOR 06018_io;

-- `max_memory_to_spill_ratio` is a ratio and must be in [0, 1].
CREATE WORKLOAD 06018_w04 IN 06018_all SETTINGS max_memory_to_spill_ratio = 1.5; -- { serverError BAD_ARGUMENTS }

-- CPU limits: `max_cpu_share` is normalized to the core count, `max_cpus` is absolute, and when
-- both are given the smaller of the two wins. 06018_w00 is the all-cores yardstick.
CREATE WORKLOAD 06018_w00 IN 06018_all SETTINGS max_cpu_share = 1;
CREATE WORKLOAD 06018_w05 IN 06018_all SETTINGS max_cpu_share = 0.25 FOR 06018_cpu;
CREATE WORKLOAD 06018_w05r IN 06018_all SETTINGS max_cpu_share = 0.25;
CREATE WORKLOAD 06018_w06 IN 06018_all SETTINGS max_cpus = 0.5, max_cpu_share = 1;
CREATE WORKLOAD 06018_w07 IN 06018_all SETTINGS max_cpus = 1000000000, max_cpu_share = 1;

-- Query rate limit, an `allocation_rate_limit` node of the QUERY resource.
CREATE WORKLOAD 06018_w08 IN 06018_all SETTINGS max_queries_per_second = 100;

-- A `max_concurrent_threads` that saturates to the unlimited value limits nothing, so no semaphore
-- node is built at all; 06018_w09r is the largest value that still builds one.
CREATE WORKLOAD 06018_w09 IN 06018_all SETTINGS max_concurrent_threads = 18446744073709551615;
CREATE WORKLOAD 06018_w09r IN 06018_all SETTINGS max_concurrent_threads = 9223372036854775806;

-- The same saturation for `max_memory`: unlimited is no finite base for a ratio, so the spill ratio
-- is dropped and the absolute `max_memory_before_spill` stays (06018_w10). With a finite
-- `max_memory` the ratio applies and the smaller of the two thresholds wins (06018_w10r).
CREATE WORKLOAD 06018_w10 IN 06018_all SETTINGS max_memory = 18446744073709551615, max_memory_before_spill = 9000000000000000000, max_memory_to_spill_ratio = 0.5;
CREATE WORKLOAD 06018_w10r IN 06018_all SETTINGS max_memory = 9223372036854775806, max_memory_before_spill = 9000000000000000000, max_memory_to_spill_ratio = 0.5;

-- A `max_memory_ratio` so small that it is less than one byte of the server memory is dropped too,
-- which leaves no limit node.
CREATE WORKLOAD 06018_w11 IN 06018_all SETTINGS max_memory_ratio = 1e-30;

-- The soft limit stays unlimited when the ratio reaches the whole of `max_memory` (06018_w12), when
-- it is below one byte (06018_w13), and when the absolute value saturates (06018_w14).
CREATE WORKLOAD 06018_w12 IN 06018_all SETTINGS max_memory = 9223372036854775806, max_memory_to_spill_ratio = 1;
CREATE WORKLOAD 06018_w13 IN 06018_all SETTINGS max_memory = 100, max_memory_to_spill_ratio = 0.001;
CREATE WORKLOAD 06018_w14 IN 06018_all SETTINGS max_memory = 1000, max_memory_before_spill = 18446744073709551615;

-- The resolved limits. 9223372036854775807 is the unlimited value. The root workload (empty name) is skipped:
-- its limits come from the server configuration.
SELECT splitByChar('/', path)[-2] AS workload, resource, type, max_requests, max_cost, max_speed, max_burst, soft_limit
FROM system.scheduler
WHERE resource IN ('06018_io', '06018_cpu', '06018_q', '06018_mem')
  AND (type IN ('inflight_limit', 'allocation_limit', 'allocation_rate_limit') OR (type = 'bandwidth_limit' AND resource != '06018_cpu'))
  AND workload != ''
ORDER BY workload, resource;

-- The core count is not visible from SQL, so the share-derived CPU limits are reported as a share of
-- 06018_w00. `max_speed` of a CPU resource is in CPU nanoseconds per second, i.e. cores * 1e9.
SELECT splitByChar('/', path)[-2] AS workload,
       max_speed / (SELECT max_speed FROM system.scheduler WHERE resource = '06018_cpu' AND type = 'bandwidth_limit' AND path LIKE '%/06018_w00/%') AS share_of_all_cores
FROM system.scheduler
WHERE resource = '06018_cpu' AND type = 'bandwidth_limit' AND workload NOT IN ('06018_w00', '06018_w06')
ORDER BY workload;

-- 0.5 cores is smaller than the share limit of 06018_w06 (at least one core), so it wins.
SELECT max_speed AS w06_max_speed FROM system.scheduler
WHERE resource = '06018_cpu' AND type = 'bandwidth_limit' AND path LIKE '%/06018_w06/%';

-- A limit that saturates, or a ratio below one unit, builds no constraint node.
SELECT countIf(type = 'inflight_limit') AS w09_semaphores, countIf(type = 'allocation_limit') AS w11_limits
FROM system.scheduler WHERE path LIKE '%/06018_w09/%' OR path LIKE '%/06018_w11/%';

DROP WORKLOAD IF EXISTS 06018_w14; DROP WORKLOAD IF EXISTS 06018_w13; DROP WORKLOAD IF EXISTS 06018_w12;
DROP WORKLOAD IF EXISTS 06018_w11; DROP WORKLOAD IF EXISTS 06018_w10r; DROP WORKLOAD IF EXISTS 06018_w10;
DROP WORKLOAD IF EXISTS 06018_w09r; DROP WORKLOAD IF EXISTS 06018_w09; DROP WORKLOAD IF EXISTS 06018_w08;
DROP WORKLOAD IF EXISTS 06018_w07; DROP WORKLOAD IF EXISTS 06018_w06; DROP WORKLOAD IF EXISTS 06018_w05r;
DROP WORKLOAD IF EXISTS 06018_w05; DROP WORKLOAD IF EXISTS 06018_w00; DROP WORKLOAD IF EXISTS 06018_w03;
DROP WORKLOAD IF EXISTS 06018_w02; DROP WORKLOAD IF EXISTS 06018_w01; DROP WORKLOAD IF EXISTS 06018_all;
DROP RESOURCE IF EXISTS 06018_mem; DROP RESOURCE IF EXISTS 06018_q;
DROP RESOURCE IF EXISTS 06018_cpu; DROP RESOURCE IF EXISTS 06018_io;
