#pragma once

#include <Core/NamesAndAliases.h>
#include <Core/UUID.h>
#include <Interpreters/SystemLog.h>
#include <Storages/ColumnsDescription.h>

namespace DB
{

struct LineageLogElement
{
    enum class EventType : int8_t
    {
        Complete = 1,
        Fail = 2,
    };

    std::chrono::system_clock::time_point event_time;
    EventType event_type = EventType::Complete;
    UUID run_id;
    String query_id;
    UInt64 normalized_query_hash = 0;
    Array inputs;
    Array outputs;
    Int32 exception_code = 0;
    String exception;

    static std::string name() { return "LineageLog"; }
    static ColumnsDescription getColumnsDescription();
    static NamesAndAliases getNamesAndAliases() { return {}; }
    void appendToBlock(MutableColumns & columns) const;
};

class LineageLog : public SystemLog<LineageLogElement>
{
    using SystemLog<LineageLogElement>::SystemLog;
};

}
