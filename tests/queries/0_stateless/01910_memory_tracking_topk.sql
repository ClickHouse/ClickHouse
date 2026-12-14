-- Tags: no-replicated-database

-- Insert enough distinct keys to exceed the limit even when the state allocates counters on demand.
SET max_memory_usage = '100M';
SELECT length(topK(1000000, 1)(tuple(number))) FROM numbers(2000000); -- { serverError MEMORY_LIMIT_EXCEEDED }
