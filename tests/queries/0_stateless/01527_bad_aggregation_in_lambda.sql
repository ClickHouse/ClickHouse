SELECT arrayMap(x -> x * sum(x), range(10)); -- { serverError NOT_IMPLEMENTED }
