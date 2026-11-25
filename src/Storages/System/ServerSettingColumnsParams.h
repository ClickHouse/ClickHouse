#pragma once

#include <Interpreters/Context_fwd.h>
#include <Columns/IColumn_fwd.h>

namespace DB
{

struct ServerSettingColumnsParams
{
    MutableColumns & res_columns;
    ContextPtr context;

    ServerSettingColumnsParams(MutableColumns & res_columns_, ContextPtr context_)
        : res_columns(res_columns_), context(context_)
    {
    }
};
}
