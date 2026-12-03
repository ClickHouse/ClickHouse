-- Takes no argument, and no `ON CLUSTER` - like every other `SYSTEM ... FAILPOINT` statement.
SELECT formatQuerySingleLine('SYSTEM DISABLE ALL FAILPOINTS');
SELECT formatQuerySingleLine('SYSTEM DISABLE ALL FAILPOINTS dummy_failpoint'); -- { serverError SYNTAX_ERROR }
SELECT formatQuerySingleLine('SYSTEM DISABLE ALL FAILPOINTS ON CLUSTER test_shard_localhost'); -- { serverError SYNTAX_ERROR }
