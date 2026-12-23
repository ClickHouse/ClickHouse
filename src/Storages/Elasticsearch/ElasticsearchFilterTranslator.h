#pragma once

#include <Core/NamesAndTypes.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Context_fwd.h>
#include <Storages/Elasticsearch/ElasticsearchFieldCatalog.h>
#include <Poco/JSON/Object.h>

namespace DB
{

Poco::JSON::Object::Ptr translateFilter(
    const ActionsDAG & filter_actions_dag, const ElasticsearchFieldCatalog & catalog, const NamesAndTypesList & requested_columns, const ContextPtr & context);

}
