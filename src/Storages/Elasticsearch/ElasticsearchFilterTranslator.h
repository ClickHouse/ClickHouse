#pragma once

#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Context_fwd.h>
#include <Storages/Elasticsearch/ElasticsearchFieldCatalog.h>
#include <Poco/JSON/Array.h>

namespace DB
{

Poco::JSON::Array::Ptr translateFilter(const ActionsDAG & dag, const ElasticsearchFieldCatalog & catalog, const ContextPtr & context);

}
