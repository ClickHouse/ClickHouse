#include <Parsers/ASTViewTargets.h>
#include <Parsers/ASTJSONHelpers.h>
#include <Parsers/ASTJSONReadHelpers.h>
#include <Parsers/ASTFromJSON.h>

#include <Common/quoteString.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/CommonParsers.h>
#include <Parsers/Prometheus/TimeSeriesVersion.h>
#include <IO/WriteHelpers.h>
#include <IO/ReadHelpers.h>
#include <base/EnumReflection.h>
#include <Core/UUID.h>

#include <Poco/String.h>

#include <unordered_set>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

namespace
{
    Keyword getKeyword(ViewTarget::Kind kind, std::optional<UInt64> time_series_version = {})
    {
        if ((kind == ViewTarget::MetricFamilies) && time_series_version && (*time_series_version < TimeSeriesVersion::MIN_WITH_METRIC_FAMILIES_TARGET_NAME))
            return Keyword::METRICS;

        switch (kind)
        {
            case ViewTarget::To:      return Keyword::TO;      /// TO mydb.mysamples
            case ViewTarget::Inner:   return Keyword::INNER;   /// INNER ENGINE = MergeTree()
            case ViewTarget::Samples: return Keyword::SAMPLES; /// SAMPLES mydb.mysamples
            case ViewTarget::RecentSamples: return Keyword::RECENT_SAMPLES; /// RECENT SAMPLES mydb.myrecentsamples
            case ViewTarget::Tags:    return Keyword::TAGS;    /// TAGS mydb.mytags
            case ViewTarget::TimeRanges: return Keyword::TIME_RANGES; /// TIME RANGES mydb.mytimeranges
            case ViewTarget::MetricFamilies: return Keyword::METRIC_FAMILIES; /// METRIC FAMILIES mydb.mymetricfamilies
            case ViewTarget::Exemplars: return Keyword::EXEMPLARS; /// EXEMPLARS mydb.myexemplars
        }
        UNREACHABLE();
    }

    /// A target table without a database and with one of these names is parsed back as the beginning of an inner engine.
    /// `tryParseViewTarget` in `ParserViewTargets.cpp` tries an inner target before a table name: `INNER UUID`,
    /// `INNER COLUMNS`, and an optional `INNER` followed by a storage definition of `ParserStorage`, which can start
    /// with `ENGINE`, `TTL` or `SETTINGS`. Its other clauses (`ORDER BY`, `PRIMARY KEY`, ...) take two words, and the
    /// formatter never writes `BY` or `KEY` after a target. Keep this list in sync with those parsers.
    bool isInnerEngineKeyword(const String & table_name)
    {
        String upper_name = Poco::toUpper(table_name);
        return upper_name == toStringView(Keyword::INNER) || upper_name == toStringView(Keyword::ENGINE)
            || upper_name == toStringView(Keyword::TTL) || upper_name == toStringView(Keyword::SETTINGS);
    }
}

ViewTarget::~ViewTarget() = default;
ViewTarget::ViewTarget() = default;
ViewTarget::ViewTarget(const ViewTarget & other) = default;
ViewTarget & ViewTarget::operator=(const ViewTarget & other) = default;

ViewTarget::ViewTarget(Kind kind_) : kind(kind_) {}

VectorWithMemoryTracking<ViewTarget::Kind> ASTViewTargets::getKinds() const
{
    VectorWithMemoryTracking<ViewTarget::Kind> kinds;
    kinds.reserve(targets.size());
    for (const auto & target : targets)
        kinds.push_back(target.kind);
    return kinds;
}

void ASTViewTargets::setTableID(ViewTarget::Kind kind, const StorageID & table_id_)
{
    for (auto & target : targets)
    {
        if (target.kind == kind)
        {
            target.table_id = table_id_;
            return;
        }
    }
    if (table_id_)
        targets.emplace_back(kind).table_id = table_id_;
}

StorageID ASTViewTargets::getTableID(ViewTarget::Kind kind) const
{
    if (const auto * target = tryGetTarget(kind))
        return target->table_id;
    return StorageID::createEmpty();
}

bool ASTViewTargets::hasTableID(ViewTarget::Kind kind) const
{
    if (const auto * target = tryGetTarget(kind))
        return !target->table_id.empty();
    return false;
}

void ASTViewTargets::setCurrentDatabase(const String & current_database)
{
    for (auto & target : targets)
    {
        auto & table_id = target.table_id;
        if (!table_id.table_name.empty() && table_id.database_name.empty())
            table_id.database_name = current_database;
    }
}

void ASTViewTargets::setInnerUUID(ViewTarget::Kind kind, const UUID & inner_uuid_)
{
    for (auto & target : targets)
    {
        if (target.kind == kind)
        {
            target.inner_uuid = inner_uuid_;
            return;
        }
    }
    if (inner_uuid_ != UUIDHelpers::Nil)
        targets.emplace_back(kind).inner_uuid = inner_uuid_;
}

UUID ASTViewTargets::getInnerUUID(ViewTarget::Kind kind) const
{
    if (const auto * target = tryGetTarget(kind))
        return target->inner_uuid;
    return UUIDHelpers::Nil;
}

bool ASTViewTargets::hasInnerUUID(ViewTarget::Kind kind) const
{
    return getInnerUUID(kind) != UUIDHelpers::Nil;
}

void ASTViewTargets::resetInnerUUIDs()
{
    for (auto & target : targets)
        target.inner_uuid = UUIDHelpers::Nil;
}

bool ASTViewTargets::hasInnerUUIDs() const
{
    for (const auto & target : targets)
    {
        if (target.inner_uuid != UUIDHelpers::Nil)
            return true;
    }
    return false;
}

void ASTViewTargets::setInnerEngine(ViewTarget::Kind kind, ASTPtr new_inner_engine)
{
    for (auto & target : targets)
    {
        if (target.kind == kind)
        {
            if (target.inner_engine == new_inner_engine)
                return;
            if (new_inner_engine)
                setOrReplace(target.inner_engine, std::move(new_inner_engine));
            else
                reset(target.inner_engine);
            normalizeChildrenOrder();
            return;
        }
    }

    if (new_inner_engine)
    {
        auto & new_target = targets.emplace_back(kind);
        set(new_target.inner_engine, std::move(new_inner_engine));
        normalizeChildrenOrder();
    }
}

ASTStorage * ASTViewTargets::getInnerEngine(ViewTarget::Kind kind) const
{
    if (const auto * target = tryGetTarget(kind); target && target->inner_engine)
        return target->inner_engine->as<ASTStorage>();
    return nullptr;
}

VectorWithMemoryTracking<ASTStorage *> ASTViewTargets::getInnerEngines() const
{
    VectorWithMemoryTracking<ASTStorage *> res;
    res.reserve(targets.size());
    for (const auto & target : targets)
    {
        if (target.inner_engine)
            res.push_back(target.inner_engine->as<ASTStorage>());
    }
    return res;
}

void ASTViewTargets::setInnerColumns(ViewTarget::Kind kind, ASTPtr new_inner_columns)
{
    for (auto & target : targets)
    {
        if (target.kind == kind)
        {
            if (target.inner_columns == new_inner_columns)
                return;
            if (new_inner_columns)
                setOrReplace(target.inner_columns, std::move(new_inner_columns));
            else
                reset(target.inner_columns);
            normalizeChildrenOrder();
            return;
        }
    }

    if (new_inner_columns)
    {
        auto & new_target = targets.emplace_back(kind);
        set(new_target.inner_columns, std::move(new_inner_columns));
        normalizeChildrenOrder();
    }
}

ASTColumns * ASTViewTargets::getInnerColumns(ViewTarget::Kind kind) const
{
    if (const auto * target = tryGetTarget(kind); target && target->inner_columns)
        return target->inner_columns->as<ASTColumns>();
    return nullptr;
}

const ViewTarget * ASTViewTargets::tryGetTarget(ViewTarget::Kind kind) const
{
    for (const auto & target : targets)
    {
        if (target.kind == kind)
            return &target;
    }
    return nullptr;
}

void ASTViewTargets::removeTarget(ViewTarget::Kind kind)
{
    for (auto it = targets.begin(); it != targets.end(); ++it)
    {
        if (it->kind == kind)
        {
            /// Detach the target's ASTs from `children` before erasing the target.
            reset(it->inner_engine);
            reset(it->inner_columns);
            reset(it->table_ast);
            targets.erase(it);
            return;
        }
    }
}

void ASTViewTargets::normalizeChildrenOrder()
{
    children.clear();
    for (const auto & target : targets)
    {
        if (target.table_ast)
            children.push_back(target.table_ast);
        if (target.inner_columns)
            children.push_back(target.inner_columns);
        if (target.inner_engine)
            children.push_back(target.inner_engine);
    }
}

ASTPtr ASTViewTargets::clone() const
{
    auto res = make_intrusive<ASTViewTargets>(*this);
    for (auto & target : res->targets)
    {
        if (target.inner_engine)
            target.inner_engine = target.inner_engine->clone();
        if (target.inner_columns)
            target.inner_columns = target.inner_columns->clone();
        if (target.table_ast)
            target.table_ast = target.table_ast->clone();
    }
    res->normalizeChildrenOrder();
    return res;
}

void ASTViewTargets::formatImpl(WriteBuffer & ostr, const FormatSettings & s, FormatState & state, FormatStateStacked frame) const
{
    for (const auto & target : targets)
        formatTarget(target, ostr, s, state, frame);
}

void ASTViewTargets::formatTarget(ViewTarget::Kind kind, WriteBuffer & ostr, const FormatSettings & s, FormatState & state, const FormatStateStacked & frame, std::optional<UInt64> time_series_version) const
{
    for (const auto & target : targets)
    {
        if (target.kind == kind)
            formatTarget(target, ostr, s, state, frame, time_series_version);
    }
}

void ASTViewTargets::formatTarget(const ViewTarget & target, WriteBuffer & ostr, const FormatSettings & s, FormatState & state, const FormatStateStacked & frame, std::optional<UInt64> time_series_version)
{
    if (target.table_id)
    {
        const auto & database_name = target.table_id.database_name;
        const auto & table_name = target.table_id.table_name;
        /// Only the `TimeSeries` targets are parsed back by `ParserViewTargets`, which can read such a name as an inner
        /// engine. A `TO` target is parsed elsewhere and keeps its name as it is.
        const bool parsed_by_view_targets_parser = target.kind != ViewTarget::To && target.kind != ViewTarget::Inner;
        const bool needs_back_quotes = parsed_by_view_targets_parser && database_name.empty() && isInnerEngineKeyword(table_name);
        ostr << s.nl_or_ws << toStringView(getKeyword(target.kind, time_series_version)) << " "
             << (!database_name.empty() ? backQuoteIfNeed(database_name) + "." : "")
             << (needs_back_quotes ? backQuote(table_name) : backQuoteIfNeed(table_name));
    }

    if (target.inner_uuid != UUIDHelpers::Nil)
    {
        ostr << s.nl_or_ws;
        /// Skip the "kind" prefix for ViewTarget::Inner to avoid producing "INNER INNER UUID".
        if (target.kind != ViewTarget::Inner)
            ostr << toStringView(getKeyword(target.kind, time_series_version)) << " ";
        ostr << "INNER UUID " << quoteString(toString(target.inner_uuid));
    }

    if (target.inner_columns)
    {
        ostr << s.nl_or_ws;
        if (target.kind != ViewTarget::Inner)
            ostr << toStringView(getKeyword(target.kind, time_series_version)) << " ";
        ostr << "INNER COLUMNS" << s.nl_or_ws << "(";
        auto inner_frame = frame;
        inner_frame.expression_list_always_start_on_new_line = true;
        target.inner_columns->format(ostr, s, state, inner_frame);
        if (!s.one_line)
            ostr << "\n";
        ostr << ")";
    }

    if (target.inner_engine)
    {
        /// Skip both the "kind" and "INNER" prefixes for ViewTarget::To to produce just "ENGINE" (and not "TO INNER ENGINE").
        if (target.kind != ViewTarget::To)
        {
            ostr << s.nl_or_ws;
            /// Skip the "kind" prefix for ViewTarget::Inner to avoid producing "INNER INNER ENGINE".
            if (target.kind != ViewTarget::Inner)
                ostr << toStringView(getKeyword(target.kind, time_series_version)) << " ";
            ostr << "INNER";
        }
        target.inner_engine->format(ostr, s, state, frame);
    }
}

void ASTViewTargets::forEachPointerToChild(std::function<void(IAST **, boost::intrusive_ptr<IAST> *)> f)
{
    for (auto & target : targets)
    {
        f(nullptr, &target.table_ast);
        f(nullptr, &target.inner_engine);
        f(nullptr, &target.inner_columns);
    }
}

void ASTViewTargets::setTableASTWithQueryParams(ViewTarget::Kind kind, ASTPtr new_table_ast)
{
    for (auto & target : targets)
    {
        if (target.kind == kind)
        {
            if (target.table_ast == new_table_ast)
                return;
            if (new_table_ast)
                setOrReplace(target.table_ast, std::move(new_table_ast));
            else
                reset(target.table_ast);
            normalizeChildrenOrder();
            return;
        }
    }

    if (new_table_ast)
    {
        auto & new_target = targets.emplace_back(kind);
        set(new_target.table_ast, std::move(new_table_ast));
        normalizeChildrenOrder();
    }
}

bool ASTViewTargets::hasTableASTWithQueryParams(ViewTarget::Kind kind) const
{
    for (const auto & target : targets)
        if (target.kind == kind)
            return target.table_ast != nullptr;
    return false;
}

ASTPtr ASTViewTargets::getTableASTWithQueryParams(ViewTarget::Kind kind)
{
    for (const auto & target : targets)
        if (target.kind == kind)
            return target.table_ast;
    return nullptr;
}

void ASTViewTargets::readJSON(const Poco::JSON::Object & json)
{
    JSONObjectReader r(json);
    auto arr = r.getArray("targets");
    if (!arr)
        return;
    /// The SQL parser builds `targets` through setters (`setTableID`, `setInnerEngine`, `setInnerColumns`, ...) that
    /// merge by `ViewTarget::Kind`, so it can never produce two targets of the same kind. JSON input could append
    /// duplicates, which would make formatting (`tryGetTarget` sees only the first match) disagree with execution and
    /// access checks (which iterate every entry in `targets`). Reject duplicates to match the parser-produced shape.
    UnorderedSetWithMemoryTracking<ViewTarget::Kind> seen_kinds;
    for (unsigned int i = 0; i < arr->size(); ++i)
    {
        /// Each view target is a non-AST struct; count it against `max_ast_elements`.
        countJSONDeserializationElement();
        auto target_obj = arr->getObject(i);
        if (!target_obj)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Null element at index {} in 'targets' array during AST JSON deserialization", i);
        ViewTarget target;
        /// Read scalar fields through `JSONObjectReader` so a wrong JSON scalar type is rejected with
        /// `BAD_ARGUMENTS` instead of being coerced (e.g. a number stringified into a table name).
        JSONObjectReader target_reader(*target_obj);
        String kind_str = target_reader.getString("kind");
        auto kind_opt = magic_enum::enum_cast<ViewTarget::Kind>(kind_str);
        /// The old name of the `MetricFamilies` kind.
        if (!kind_opt && (kind_str == "Metrics"))
            kind_opt = ViewTarget::MetricFamilies;
        if (!kind_opt)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown ViewTarget kind '{}' at index {} in 'targets' array during AST JSON deserialization", kind_str, i);
        target.kind = *kind_opt;
        if (!seen_kinds.insert(target.kind).second)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Duplicate ViewTarget kind '{}' at index {} in 'targets' array during AST JSON deserialization; each kind may appear at most once", kind_str, i);
        /// `ViewTarget::Inner` is kept only so that the UUID mappings of old DDL log entries still parse
        /// (`CreateQueryUUIDs`); no `CREATE` syntax produces an `Inner` target any more, because `WINDOW VIEW`
        /// - the only form with an `INNER ENGINE` / separately-specified inner table - was removed. Formatting
        /// such a target back to SQL is lossy in both directions: `ASTCreateQuery::formatQueryImpl` emits an
        /// `INNER ENGINE ...` clause the SQL parser no longer accepts, and drops everything else the target
        /// carries. Reject it here instead of round-tripping it.
        if (target.kind == ViewTarget::Inner)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "ASTViewTargets JSON must not carry an 'Inner' target (at index {} in 'targets' array) during "
                "AST JSON deserialization: `WINDOW VIEW` was removed and no `CREATE` query has an inner target",
                i);
        if (target_obj->has("table_name"))
        {
            /// Restore the `StorageID` parts separately (see `writeJSON`); the database may be empty
            /// (`TO dst`) and names may contain dots, so do not reconstruct by splitting a full name.
            const String database = target_reader.getString("table_database");
            /// Unlike `inner_uuid` (emitted as `INNER UUID '...'`), `formatTarget` prints only `db.table` for a
            /// `table_id` target, so a `table_uuid` would be dropped by `formatQueryFromJSON` while the JSON AST
            /// still resolves the `StorageID` by `UUID`. Reject it at the boundary (fail closed) instead of hiding
            /// semantic state behind a lossy round trip.
            if (target_obj->has("table_uuid"))
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "ASTViewTargets JSON must not carry a 'table_uuid': a `TO` target with a UUID cannot be "
                    "formatted back to SQL faithfully during AST JSON deserialization");
            target.table_id = StorageID(database, target_reader.getString("table_name"), UUIDHelpers::Nil);
        }
        if (target_obj->has("inner_uuid"))
        {
            String uuid_str = target_reader.getString("inner_uuid");
            target.inner_uuid = parseFromString<UUID>(uuid_str);
        }
        if (target_obj->has("inner_engine"))
        {
            auto engine_obj = target_obj->getObject("inner_engine");
            if (!engine_obj)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "'inner_engine' is not an object at index {} in 'targets' array during AST JSON deserialization", i);
            target.inner_engine = IAST::createFromJSON(*engine_obj);
            if (!target.inner_engine->as<ASTStorage>())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "'inner_engine' is not a storage definition at index {} in 'targets' array during AST JSON deserialization", i);
        }
        if (target_obj->has("inner_columns"))
        {
            auto columns_obj = target_obj->getObject("inner_columns");
            if (!columns_obj)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "'inner_columns' is not an object at index {} in 'targets' array during AST JSON deserialization", i);
            target.inner_columns = IAST::createFromJSON(*columns_obj);
            if (!target.inner_columns->as<ASTColumns>())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "'inner_columns' is not a columns definition at index {} in 'targets' array during AST JSON deserialization", i);
        }
        if (target_obj->has("table_ast"))
        {
            auto table_ast_obj = target_obj->getObject("table_ast");
            if (!table_ast_obj)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "'table_ast' is not an object at index {} in 'targets' array during AST JSON deserialization", i);
            target.table_ast = IAST::createFromJSON(*table_ast_obj);
            if (!target.table_ast->as<ASTTableIdentifier>())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "'table_ast' is not a table identifier at index {} in 'targets' array during AST JSON deserialization", i);
        }
        targets.push_back(std::move(target));
    }
    normalizeChildrenOrder();
}

void ASTViewTargets::writeJSON(WriteBuffer & out) const
{
    writeJSON(out, /* time_series_version = */ {});
}

void ASTViewTargets::writeJSON(WriteBuffer & out, std::optional<UInt64> time_series_version) const
{
    JSONObjectWriter w(out, "ViewTargets");
    if (!targets.empty())
    {
        w.writeKey("targets");
        out << '[';
        for (size_t i = 0; i < targets.size(); ++i)
        {
            if (i > 0)
                out << ',';
            const auto & target = targets[i];
            out << '{';
            out << "\"kind\":";
            /// The "metric families" target keeps its old name "Metrics" in the older versions (see readJSON).
            String kind_name = toString(target.kind);
            if ((target.kind == ViewTarget::MetricFamilies) && time_series_version
                && (*time_series_version < TimeSeriesVersion::MIN_WITH_METRIC_FAMILIES_TARGET_NAME))
                kind_name = "Metrics";
            writeJSONString(kind_name, out, w.getFormatSettings());
            if (!target.table_id.empty())
            {
                /// Serialize the `StorageID` parts separately instead of `getFullTableName()`: the
                /// latter throws for a database-less target (`TO dst`) and a `db.table` join is
                /// ambiguous for identifiers that themselves contain dots.
                out << ",\"table_database\":";
                writeJSONString(target.table_id.database_name, out, w.getFormatSettings());
                out << ",\"table_name\":";
                writeJSONString(target.table_id.table_name, out, w.getFormatSettings());
                if (target.table_id.uuid != UUIDHelpers::Nil)
                {
                    /// `formatTarget` prints only `db.table` for a `table_id` target, so a `table_uuid` would be dropped
                    /// by `formatQueryFromJSON` while the JSON AST still resolves the target by UUID. `readJSON` rejects
                    /// a `table_uuid` for exactly this reason (see the paired guard there), so emitting it here would
                    /// produce JSON that cannot be read back. Fail closed at serialization instead, honouring the
                    /// contract that `parseQueryToJSON` rejects unsupported shapes rather than emitting unreadable JSON.
                    /// (Unlike `inner_uuid`, which is emitted as `INNER UUID '...'` and does round-trip.)
                    throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "A `TO` target with a UUID cannot be represented as AST JSON: it cannot be formatted back to SQL "
                        "faithfully during AST JSON serialization");
                }
            }
            if (target.inner_uuid != UUIDHelpers::Nil)
            {
                out << R"(,"inner_uuid":")";
                writeUUIDText(target.inner_uuid, out);
                out << '"';
            }
            if (target.inner_engine)
            {
                out << ",\"inner_engine\":";
                target.inner_engine->writeJSON(out);
            }
            if (target.inner_columns)
            {
                out << ",\"inner_columns\":";
                target.inner_columns->writeJSON(out);
            }
            if (target.table_ast)
            {
                out << ",\"table_ast\":";
                target.table_ast->writeJSON(out);
            }
            out << '}';
        }
        out << ']';
    }
}

}
