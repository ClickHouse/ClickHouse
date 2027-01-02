#pragma once

#include <Interpreters/SystemLog.h>
#include <Common/OpenTelemetrySpanExporter.h>
#include <Common/OpenTelemetryTraceContext.h>
#include <Core/NamesAndAliases.h>
#include <Storages/ColumnsDescription.h>

namespace DB
{

struct OpenTelemetrySpanLogElement
{
    OpenTelemetry::Span span;

    static std::string name() { return "OpenTelemetrySpanLog"; }

    static ColumnsDescription getColumnsDescription();
    static NamesAndAliases getNamesAndAliases();
    void appendToBlock(MutableColumns & columns) const;
};

// OpenTelemetry standardizes some Log data as well, so it's not just
// OpenTelemetryLog to avoid confusion.
class OpenTelemetrySpanLog : public SystemLog<OpenTelemetrySpanLogElement>
{
public:
    using SystemLog<OpenTelemetrySpanLogElement>::SystemLog;

    static const char * getDefaultOrderBy() { return "event_date, finish_time_us"; }

    /// Also passes the span to the exporter, if there is one.
    template <typename FillElement>
    requires std::is_invocable_r_v<void, FillElement, OpenTelemetrySpanLogElement &>
    void add(FillElement && fill)
    {
        if (!exporter)
        {
            SystemLog<OpenTelemetrySpanLogElement>::add(std::forward<FillElement>(fill));
            return;
        }

        SystemLog<OpenTelemetrySpanLogElement>::add([&](OpenTelemetrySpanLogElement & destination)
        {
            fill(destination);
            /// A failure of the exporter must not lose the span from the table.
            try
            {
                exporter->add(destination.span);
            }
            catch (...)
            {
                tryLogCurrentException(__PRETTY_FUNCTION__);
            }
        });
    }

    std::shared_ptr<OpenTelemetrySpanExporter> exporter;
};

}
