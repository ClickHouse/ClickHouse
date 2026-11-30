#pragma once

#include <base/types.h>


namespace DB
{

/// Checks a query_exemplars expression like the Prometheus parser does. Returns false if it has no selector.
/// Throws if the expression is malformed.
bool validateExemplarsQuery(const String & query_text);

}
