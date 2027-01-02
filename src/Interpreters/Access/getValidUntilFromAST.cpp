#include <Interpreters/Access/getValidUntilFromAST.h>
#include <Columns/ColumnTuple.h>
#include <Core/ConstantValue.h>
#include <Functions/DateTimeTransforms.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <IO/parseDateTimeBestEffort.h>
#include <IO/ReadHelpers.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Storages/checkAndGetLiteralArgument.h>
#include <DataTypes/DataTypeInterval.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/IDataType.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTFunction.h>
#include <Common/DateLUT.h>
#include <Common/ErrnoException.h>
#include <Common/StringUtils.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/assert_cast.h>

#include <algorithm>
#include <ctime>

namespace DB
{
    namespace ErrorCodes
    {
        extern const int BAD_ARGUMENTS;
        extern const int CANNOT_CLOCK_GETTIME;
    }

    time_t getCurrentTime()
    {
        timespec spec{};
        if (clock_gettime(CLOCK_REALTIME, &spec))
            throw ErrnoException(ErrorCodes::CANNOT_CLOCK_GETTIME, "Cannot clock_gettime");
        return spec.tv_sec;
    }

    String formatValidUntilInUTC(time_t valid_until)
    {
        WriteBufferFromOwnString out;
        writeDateTimeText(valid_until, out, DateLUT::instance("UTC"));
        writeCString(" UTC", out);
        return out.str();
    }

    time_t getValidUntilFromAST(const ASTPtr & valid_until, ContextPtr context, bool is_interval, std::optional<time_t> now)
    {
        /// The input AST is never modified: `evaluateConstantExpression*` folds a clone, and the
        /// rewrites below only build new nodes around this local copy of the pointer.
        ASTPtr ast = valid_until;

        if (is_interval)
        {
            /// `VALID FOR <interval>` is a shortcut for `VALID UNTIL now + <interval>`. We compute the
            /// deadline here, at query execution time.
            /// The current time is injected as a literal instead of using `now`, because `now` is
            /// non-deterministic and would not be folded to a constant by `evaluateConstantExpression`.
            /// `toDateTime64` (rather than `toDateTime`) is used so that large intervals do not overflow
            /// the year-2106 boundary of `DateTime` and instead saturate at the `DateTime64` bounds.
            if (!context)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "VALID FOR requires a query context to evaluate the interval");

            /// `VALID FOR` accepts only interval expressions (e.g. `INTERVAL 1 DAY` or
            /// `INTERVAL 1 DAY + INTERVAL 2 HOUR`), because the deadline is computed as `now` plus this value.
            /// The parser accepts an arbitrary expression, so a bare number such as `VALID FOR 365` would
            /// otherwise be resolved by `plus(DateTime64, Number)` as `addSeconds`, silently setting a
            /// 365-second lifetime instead of failing. Reject anything whose folded type is neither
            /// an `Interval` nor a tuple of `Interval`s. The tuple form appears because the type system
            /// has no single type for a sum of intervals of different kinds, so `FunctionBinaryArithmetic`
            /// folds e.g. `INTERVAL 1 DAY + INTERVAL 2 HOUR` into `Tuple(IntervalDay, IntervalHour)`
            /// (a sum of intervals of the same kind stays a plain `Interval`).
            const auto interval = evaluateConstantExpressionAsColumn(ast, context);
            const auto & interval_type = interval.getType();
            DataTypes interval_types;
            VectorWithMemoryTracking<Int64> interval_counts;
            if (WhichDataType(*interval_type).isInterval())
            {
                interval_types.push_back(interval_type);
                interval_counts.push_back(interval.getInt());
            }
            else if (WhichDataType(*interval_type).isTuple())
            {
                const auto & elements = assert_cast<const DataTypeTuple &>(*interval_type).getElements();
                if (!elements.empty()
                    && std::all_of(elements.begin(), elements.end(), [](const auto & element) { return WhichDataType(*element).isInterval(); }))
                {
                    interval_types = elements;
                    const auto & tuple_column = assert_cast<const ColumnTuple &>(interval.getColumn()->getDataColumn());
                    for (size_t i = 0; i < elements.size(); ++i)
                        interval_counts.push_back(tuple_column.getColumn(i).getInt(0));
                }
            }
            if (interval_types.empty())
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "VALID FOR expects an interval expression (for example, INTERVAL 1 DAY), but got an expression of type {}. "
                    "Use VALID UNTIL to specify an absolute point in time",
                    interval_type->getName());

            /// The deadline is sampled (`getCurrentTime` returns whole seconds), stored (`time_t` in
            /// `AuthenticationData`) and enforced (the authentication check compares whole seconds)
            /// with second precision, so a sub-second interval cannot take effect as requested:
            /// `VALID FOR INTERVAL 1 MILLISECOND` would keep the credential usable until the next
            /// whole second. Reject sub-second interval kinds instead of silently truncating them.
            for (const auto & element : interval_types)
            {
                const IntervalKind::Kind kind = assert_cast<const DataTypeInterval &>(*element).getKind();
                if (kind == IntervalKind::Kind::Nanosecond || kind == IntervalKind::Kind::Microsecond
                    || kind == IntervalKind::Kind::Millisecond)
                    throw Exception(
                        ErrorCodes::BAD_ARGUMENTS,
                        "VALID FOR does not support sub-second intervals (got {}): the deadline is stored and enforced "
                        "with second precision. Use an interval of at least one second",
                        element->getName());
            }

            /// Use the reference time supplied by the caller when available, so that all `VALID FOR`
            /// clauses of one statement resolve against a single `now`; otherwise sample it here.
            const time_t now_seconds = now.has_value() ? *now : getCurrentTime();

            /// `plus` adds the terms one by one, and an intermediate outside the `DateTime64` range throws, wraps or saturates.
            /// A calendar term lands up to a few days away from its average length, hence a margin of a month per term.
            const Int128 margin = static_cast<Int128>(interval_types.size()) * 31 * 86400;
            Int128 exact_deadline = static_cast<Int128>(now_seconds);
            bool leaves_range = false;
            for (size_t i = 0; i < interval_types.size(); ++i)
            {
                exact_deadline += static_cast<Int128>(interval_counts[i])
                    * assert_cast<const DataTypeInterval &>(*interval_types[i]).getKind().toAvgSeconds();
                if (i + 1 < interval_types.size())
                    leaves_range |= exact_deadline < MIN_DATETIME64_TIMESTAMP + margin
                        || exact_deadline > MAX_DATETIME64_TIMESTAMP - margin;
            }
            if (exact_deadline > static_cast<Int128>(MAX_VALID_UNTIL_TIME))
                return MAX_VALID_UNTIL_TIME;
            if (exact_deadline < 1)
                return 1;
            if (leaves_range)
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "VALID FOR interval {} has terms that cancel each other out after reaching the limits of the supported "
                    "dates (years 0000 to 9999)",
                    interval_type->getName());

            /// The literal must stay signed: a pre-epoch clock (`now_seconds < 0`) cast to `UInt64`
            /// would become a huge value that `toDateTime64` clamps to its upper bound, turning an
            /// already-expired deadline into one saturated at year 9999 (fail-open). A signed literal
            /// maps to a pre-epoch `DateTime64` instead, and a resulting pre-epoch deadline is clamped
            /// to the smallest expired instant below (fail-closed).
            auto now_literal = make_intrusive<ASTLiteral>(Field(static_cast<Int64>(now_seconds)));
            auto scale_literal = make_intrusive<ASTLiteral>(Field(static_cast<UInt64>(0)));
            /// Built from the counts checked above, so that the interval expression is not evaluated a second time.
            ASTs terms;
            for (size_t i = 0; i < interval_types.size(); ++i)
                terms.push_back(makeASTFunction(
                    assert_cast<const DataTypeInterval &>(*interval_types[i]).getKind().toNameOfFunctionToIntervalDataType(),
                    make_intrusive<ASTLiteral>(Field(interval_counts[i]))));
            ASTPtr checked_interval;
            if (WhichDataType(*interval_type).isTuple())
            {
                auto tuple = makeASTFunction("tuple");
                tuple->arguments->children = std::move(terms);
                checked_interval = std::move(tuple);
            }
            else
                checked_interval = terms.front();
            ast = makeASTFunction("toUnixTimestamp64Second",
                makeASTFunction("plus", makeASTFunction("toDateTime64", now_literal, scale_literal), checked_interval));

            /// The deadline is extracted numerically (`toUnixTimestamp64Second` scales any `DateTime64`
            /// to whole seconds) rather than by round-tripping through a datetime string, because the
            /// values saturated at the `DateTime64` bounds (years 0000 and 9999) do not all survive
            /// datetime-text parsing.
            /// Every deadline in the past means the same thing - the credential is already expired - so
            /// a pre-epoch deadline (e.g. a saturated huge negative interval) is clamped to the smallest
            /// expired instant, `1970-01-01 00:00:01` (the value 0 would mean "no expiration"). This also
            /// keeps every deadline produced by `VALID FOR` exactly representable in the stored access
            /// entity encoding (see `AuthenticationData::toAST`).
            /// On the other end a huge interval saturates at the `DateTime64` ceiling
            /// (`9999-12-31 23:59:59 UTC`), which is above `MAX_VALID_UNTIL_TIME` (see the constant's
            /// declaration) and so would be displayed clamped on a positive-offset node; saturate at
            /// `MAX_VALID_UNTIL_TIME` instead, so the stored deadline displays exactly in every time zone.
            const Int64 deadline = evaluateConstantExpressionAsColumn(ast, context).getInt();
            return std::clamp<time_t>(static_cast<time_t>(deadline), 1, MAX_VALID_UNTIL_TIME);
        }

        if (context)
            ast = evaluateConstantExpressionAsLiteral(ast, context);

        const String valid_until_str = checkAndGetLiteralArgument<String>(ast, "valid_until");

        if (valid_until_str == "infinity")
            return 0;

        time_t time = 0;
        ReadBufferFromString in(valid_until_str);

        /// No query context means we are deserializing a stored access entity (`ATTACH USER` coming
        /// from replicated or disk access storage). Post-epoch deadlines are serialized as zero-padded
        /// Unix timestamp strings (see `AuthenticationData::toAST`), which denote the same instant
        /// regardless of the server time zone and are read here as plain integers. Otherwise the value
        /// is in the `YYYY-MM-DD hh:mm:ss[ UTC]` datetime form: a `VALID UNTIL` value coming from a
        /// query, a stored pre-1970 deadline (which carries an explicit `UTC` suffix), an entity written
        /// by an older version (a bare local-time string, resolved in the server time zone, as before),
        /// or a hand-edited stored definition.
        ///
        /// Both forms then go through the same bounds checks below: a hand-edited definition must fail
        /// to load, or resolve to an already-expired credential, rather than silently resolve to a
        /// different deadline or - worse - to the `0 == no expiration` sentinel, the same way
        /// `CREATE`/`ALTER USER` reject or normalize the value at query time. (The server still starts:
        /// the directory scan skips a broken definition with a logged error, and a lazy per-entity read
        /// reports the error to the operation that touches it.)
        /// Whitespace is insignificant around a stored literal. Trim it before recognizing the
        /// timestamp form so that a hand-edited 11- or 12-digit deadline does not fall through to
        /// `parseDateTimeBestEffort`, which only recognizes timestamps up to 10 digits at second scale.
        String trimmed_valid_until_str = valid_until_str;
        trim(trimmed_valid_until_str);
        if (!context && std::all_of(trimmed_valid_until_str.begin(), trimmed_valid_until_str.end(), isNumericASCII))
        {
            /// The read must be overflow-checked: an unchecked read would wrap a digit string that
            /// exceeds the 64-bit signed range into some other - possibly live - deadline instead of
            /// failing closed. `tryReadIntText` alone is not enough either: on the digit that would
            /// overflow it stops and returns the successfully parsed prefix, so a non-exhausted buffer
            /// signals an overflow as well. The server never writes such a value (the stored form is at
            /// most `MAX_VALID_UNTIL_TIME`, 12 digits), so it can only come from a hand-edited or
            /// corrupted definition, and the definition must fail to load.
            ReadBufferFromString trimmed_in(trimmed_valid_until_str);
            if (!tryReadIntText(time, trimmed_in) || !trimmed_in.eof())
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "VALID UNTIL deadline '{}' cannot be read as a 64-bit signed Unix timestamp",
                    valid_until_str);
        }
        else
        {
            /// Best-effort parsing honours an explicit time zone in the string, e.g. the `UTC` suffix
            /// produced by the `ON CLUSTER` rewrite (see `formatValidUntilInUTC`).
            /// A `VALID UNTIL` value of a query is resolved in the session time zone. Without a query context
            /// (a deadline from `users.xml`, or a stored access entity) it must be resolved in the server time
            /// zone, explicitly: `DateLUT::instance("")` reads `session_timezone` of whatever query runs on the
            /// current thread, so e.g. `SYSTEM RELOAD USERS` from a session with a different `session_timezone`
            /// would silently shift every deadline of `users.xml`.
            const auto & time_zone = context ? DateLUT::instance("") : DateLUT::serverTimezoneInstance();
            const auto & utc_time_zone = DateLUT::instance("UTC");

            /// `parseDateTimeBestEffort` cannot represent an explicit year of `0000`: internally, a year
            /// field of `0` means "not specified", so it is silently replaced with the current (or
            /// previous) year instead of being kept as-is - see the `!year` fallback in
            /// `parseDateTimeBestEffortImpl` (src/IO/parseDateTimeBestEffort.cpp). The bound check below
            /// would then pass on a deadline the caller never asked for - a live one, years in the future
            /// of the intended point in time. This concerns every spelling of a zero year the parser
            /// accepts (`0000-01-01`, `01/01/0000`, `00000101`, ...), so it is detected by the parser
            /// itself rather than by inspecting the string here.
            bool has_explicit_zero_year = false;
            parseDateTimeBestEffort(time, in, time_zone, utc_time_zone, has_explicit_zero_year);

            if (has_explicit_zero_year)
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "VALID UNTIL deadline is too far in the past, the earliest supported deadline is 1900-01-01 00:00:00 UTC");

            /// `parseDateTimeBestEffort` stops at the first thing it cannot interpret instead of
            /// requiring the whole literal to be a datetime, so left-over characters mean the parsed
            /// deadline is not what the literal says. E.g. in a 20-digit all-digit string the first
            /// 19 digits are read as a nanosecond-scale Unix timestamp and the last digit is left
            /// unread, so an out-of-range value such as '18446744327111802015' would silently resolve
            /// to a live deadline instead of being rejected (fail-open). The same applies to a
            /// hand-edited stored definition whose surrounding whitespace makes it bypass the
            /// overflow-checked all-digit branch above. Require full consumption, allowing only
            /// trailing spaces (the parser itself skips the leading ones).
            while (!in.eof() && *in.position() == ' ')
                ++in.position();
            if (!in.eof())
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "VALID UNTIL deadline '{}' contains trailing characters that are not part of the date and time value",
                    valid_until_str);
        }

        /// Reject an absolute deadline earlier than `MIN_VALID_UNTIL_TIME` (see the constant's
        /// declaration): best-effort parsing of an implausibly ancient date is unreliable, and such a
        /// value is far more likely a mistake than an intentional "already expired" marker. A
        /// representable pre-epoch deadline within `[MIN_VALID_UNTIL_TIME, 1970-01-01)` is accepted and
        /// normalized to the smallest expired instant below, so it never has to be stored in a form an
        /// older reader would misinterpret.
        ///
        /// This bound is enforced only for query input (`context != nullptr`). It must NOT reject an
        /// already-stored deadline while deserializing an access entity (`context == nullptr`): an older
        /// release accepted a pre-`1900` `VALID UNTIL` and persisted it as a bare datetime string, so
        /// enforcing the floor on load would make an upgraded server skip that user on startup - a
        /// backward-incompatible change to stored access data. On the deserialize path such a pre-`1900`
        /// value is instead normalized fail-closed to the smallest expired instant by the `time <= 0`
        /// check below (any pre-`1900` deadline is negative), the same way other pre-epoch stored
        /// deadlines are handled. A stored numeric deadline is always non-negative, so the `ATTACH`
        /// numeric branch never reaches this bound regardless.
        if (context && time < MIN_VALID_UNTIL_TIME)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "VALID UNTIL deadline is too far in the past, the earliest supported deadline is 1900-01-01 00:00:00 UTC");

        /// Symmetrically, a deadline after `MAX_VALID_UNTIL_TIME` (see the constant's declaration) would
        /// be displayed clamped by `SHOW CREATE USER` / `system.users` in a time zone whose offset pushes
        /// it past the year-9999 boundary, while the authentication check keeps enforcing the larger
        /// stored value, so the credential would outlive the shown deadline. This is reachable through an
        /// explicit time-zone offset, e.g. `VALID UNTIL '9999-12-31 23:59:59 -01:00'`, or simply through
        /// `VALID UNTIL '9999-12-31 23:59:59 UTC'` (in local year 10000 on a UTC+14:00 node). Reject it
        /// at query time rather than silently store a deadline that displays clamped.
        ///
        /// The bound is enforced by rejection only for query input. An already-stored deadline beyond it
        /// must still load: an older release accepted any year-9999 `VALID UNTIL` and persisted it as a
        /// bare datetime string, which parses on load - in the server time zone - to an instant that can
        /// exceed the bound, and rejecting it would make an upgraded server skip that user on startup.
        /// It is clamped down to the bound instead, which is fail-closed (the credential expires up to a
        /// day earlier, never later) and makes the loaded deadline display exactly from then on. The same
        /// clamp covers a hand-edited stored definition.
        if (time > MAX_VALID_UNTIL_TIME)
        {
            if (context)
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "VALID UNTIL deadline is too far in the future, the latest supported deadline is 9999-12-31 09:59:59 UTC "
                    "(the latest instant that stays within year 9999 in every time zone)");
            time = MAX_VALID_UNTIL_TIME;
        }

        /// Every deadline in the past means the same thing - the credential is already expired - so any
        /// pre-epoch deadline (`time <= 0`) is normalized to the smallest expired instant,
        /// `1970-01-01 00:00:01`, the same way the `VALID FOR` path clamps a pre-epoch deadline. This is
        /// required for correctness, not just for canonicalization:
        ///   - `time == 0` collides with the sentinel value `0`, which means "no expiration":
        ///     `AuthenticationData::toAST` serializes the deadline only when it is non-zero, and the
        ///     authentication check skips the expiration test when `valid_until` is `0` (see
        ///     `IAccessStorage::areCredentialsValid`). Only the literal `infinity` (handled above) is meant
        ///     to disable expiration; `VALID UNTIL '1970-01-01 00:00:00'` is a real, already-expired deadline.
        ///   - A negative (pre-1970) deadline cannot be stored in a form that every reader interprets
        ///     fail-closed: serializing it as a `YYYY-MM-DD hh:mm:ss UTC` string lets an older or downgraded
        ///     server - which stops before the `UTC` suffix and resolves a pre-1970 datetime to `0` - read it
        ///     back as the "no expiration" sentinel, turning an expired credential into a non-expiring one.
        ///     Normalizing to `1` here (and serializing it as a plain Unix timestamp, see
        ///     `AuthenticationData::toAST`) keeps the credential expired on every reader.
        /// Normalizing at query time (rather than only before serialization) also keeps `SHOW CREATE USER`
        /// stable across a restart or replication round-trip, instead of showing the originally specified
        /// deadline until the entity is reloaded and the normalized one afterwards.
        /// This also covers a hand-edited `ATTACH USER ... VALID UNTIL '0'` (or `'0000000000'`), which the
        /// numeric branch above reads as `0`.
        if (time <= 0)
            return 1;

        return time;
    }
}
