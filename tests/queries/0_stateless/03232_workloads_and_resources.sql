-- Tags: no-parallel
-- Do not run this test in parallel because `all` workload might affect other queries execution process

-- Test simple resource and workload hierarchy creation
create resource 03232_write (write disk 03232_fake_disk);
create resource 03232_read (read disk 03232_fake_disk);
create resource 03232_invalid_mix (read disk 03232_another_fake_disk, master thread); -- {clientError BAD_ARGUMENTS}
create workload all settings max_io_requests = 100 for 03232_write, max_io_requests = 200 for 03232_read;
create workload admin in all settings priority = 0;
create workload production in all settings priority = 1, weight = 9;
create workload development in all settings priority = 1, weight = 1;

-- Test that illegal actions are not allowed
-- Multiple root workloads (a forest) are allowed; see 03588_multiple_root_workloads for coverage.
create workload self_ref in self_ref; -- {serverError BAD_ARGUMENTS}
drop workload all; -- {serverError BAD_ARGUMENTS}
create workload invalid in 03232_write; -- {serverError BAD_ARGUMENTS}
create workload invalid in all settings priority = 0 for all; -- {serverError BAD_ARGUMENTS}
create workload invalid in all settings priority = 'invalid_value'; -- {serverError BAD_GET}
create workload invalid in all settings weight = 0; -- {serverError INVALID_SCHEDULER_NODE}
create workload invalid in all settings weight = -1; -- {serverError BAD_ARGUMENTS}
create workload invalid in all settings max_speed = -1; -- {serverError BAD_ARGUMENTS}
create workload invalid in all settings max_bytes_inflight = -1; -- {serverError BAD_ARGUMENTS}
create workload invalid in all settings unknown_setting = 42; -- {serverError BAD_ARGUMENTS}
create workload invalid in all settings max_io_requests = -1; -- {serverError BAD_ARGUMENTS}
create workload invalid in all settings max_io_requests = 1.5; -- {serverError BAD_GET}
create or replace workload all in production; -- {serverError BAD_ARGUMENTS}

-- Test CREATE OR REPLACE WORKLOAD
create or replace workload all settings max_io_requests = 200 for 03232_write, max_io_requests = 100 for 03232_read, max_concurrent_threads = 16, max_concurrent_threads_ratio_to_cores = 2.5, max_memory = '1Gi', max_memory_ratio = 0.5;
create or replace workload admin in all settings priority = 1;
create or replace workload admin in all settings priority = 2;
create or replace workload admin in all settings priority = 0;
create or replace workload production in all settings priority = 1, weight = 90;
create or replace workload production in all settings priority = 0, weight = 9;
create or replace workload production in all settings priority = 2, weight = 9;
create or replace workload development in all settings priority = 1;
create or replace workload development in all settings priority = 0;
create or replace workload development in all settings priority = 2;

-- Test CREATE OR REPLACE RESOURCE
create or replace resource 03232_write (write disk 03232_fake_disk_2);
create or replace resource 03232_read (read disk 03232_fake_disk_2);

-- CREATE OR REPLACE RESOURCE clears role-name fields when operations change.
-- Without the fix, after the OR REPLACE below `master_thread_resource` would still point to
-- `03232_role_a`, so `03232_role_b` could not claim MASTER THREAD.
create resource 03232_role_a (master thread);
create or replace resource 03232_role_a (worker thread);
create resource 03232_role_b (master thread);
drop resource 03232_role_a;
drop resource 03232_role_b;

-- CREATE OR REPLACE RESOURCE cannot change the cost unit — drop and recreate instead.
create resource 03232_unit_change (query);
create or replace resource 03232_unit_change (memory reservation); -- {serverError BAD_ARGUMENTS}
drop resource 03232_unit_change;

-- Test update settings with CREATE OR REPLACE WORKLOAD
create or replace workload production in all settings priority = 1, weight = 9, max_io_requests = 100;
create or replace workload development in all settings priority = 1, weight = 1, max_io_requests = 10;
create or replace workload production in all settings priority = 1, weight = 9, max_bytes_inflight = 100000;
create or replace workload development in all settings priority = 1, weight = 1, max_bytes_inflight = 10000;
create or replace workload production in all settings priority = 1, weight = 9, max_speed = 1000000;
create or replace workload development in all settings priority = 1, weight = 1, max_speed = 100000;
create or replace workload production in all settings priority = 1, weight = 9, max_speed = 1000000, max_burst = 10000000;
create or replace workload development in all settings priority = 1, weight = 1, max_speed = 100000, max_burst = 1000000;
create or replace workload all settings max_bytes_inflight = 1000000, max_speed = 100000 for 03232_write, max_speed = 200000 for 03232_read;
create or replace workload all settings max_io_requests = 100 for 03232_write, max_io_requests = 200 for 03232_read;
create or replace workload production in all settings priority = 1, weight = 9;
create or replace workload development in all settings priority = 1, weight = 1;

-- Test change parent with CREATE OR REPLACE WORKLOAD
create or replace workload development in production settings priority = 1, weight = 1;
create or replace workload development in admin settings priority = 1, weight = 1;
create or replace workload development in all settings priority = 1, weight = 1;

-- `scheduler` applies only to time-shared CPU/IO leaves; a `FOR <resource>` clause targeting a
-- non-CPU/IO resource (QUERY / MEMORY RESERVATION) is silently ignored (the leaf falls back to
-- fifo), while targeting a CPU/IO resource is honored.
create resource 03232_sched_query (query);
create resource 03232_sched_memory (memory reservation);
create workload sched_q in all settings scheduler = 'fair' for 03232_sched_query;
create workload sched_m in all settings scheduler = 'las' for 03232_sched_memory;
create workload sched_ok in all settings scheduler = 'fair' for 03232_write;
-- Verify the effective algorithm exposed by system.scheduler, not just the workload setting.
select distinct scheduler from system.scheduler
where resource = '03232_write' and type = 'request_queue' and has(splitByChar('/', path), 'sched_ok');
select distinct scheduler from system.scheduler
where resource = '03232_sched_query' and type = 'request_queue' and has(splitByChar('/', path), 'sched_q');
select distinct scheduler from system.scheduler
where resource = '03232_write' and type != 'request_queue'
order by scheduler;

drop workload sched_q;
drop workload sched_m;
drop workload sched_ok;
drop resource 03232_sched_query;
drop resource 03232_sched_memory;

-- Clean up
drop workload if exists production;
drop workload if exists development;
drop workload if exists admin;
drop workload if exists all;
drop resource if exists 03232_write;
drop resource if exists 03232_read;
