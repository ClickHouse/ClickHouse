#include <Processors/QueryPlan/Serialization.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/QueryPlanSerializationSettings.h>
#include <Processors/QueryPlan/QueryPlanStepRegistry.h>
#include <Processors/QueryPlan/CreatingSetsStep.h>
#include <Processors/QueryPlan/MaterializingCTEStep.h>

#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>

#include <Core/Defines.h>
#include <Core/Settings.h>
#include <Core/ProtocolDefines.h>
#include <DataTypes/DataTypesBinaryEncoding.h>
#include <Interpreters/Context.h>
#include <Interpreters/SetSerialization.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/checkStackSize.h>

#include <stack>
#include <Common/StackWithMemoryTracking.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
    extern const int INCORRECT_DATA;
    extern const int LOGICAL_ERROR;
    extern const int TOO_LARGE_ARRAY_SIZE;
}

const SharedHeader & DeserializedInputHeaders::at(size_t i) const
{
    if (i >= headers.size())
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "A step of the serialized query plan has {} input(s), but the input {} is required", headers.size(), i);
    return headers[i];
}

/// The serialized plan may come from an untrusted client connection, so every count read from the
/// wire must be validated before it sizes an allocation.
static constexpr size_t MAX_QUERY_PLAN_STEP_CHILDREN = 1'000'000;

static void serializeHeader(const Block & header, UInt64 type_encoding_version, WriteBuffer & out)
{
    /// Write only names and types.
    /// Constants should be filled by step.

    writeVarUInt(header.columns(), out);
    for (const auto & column : header)
    {
        writeStringBinary(column.name, out);
        encodeDataType(column.type, out, type_encoding_version);
    }
}

static Block deserializeHeader(ReadBuffer & in, size_t max_type_complexity)
{
    UInt64 num_columns = 0;
    readVarUInt(num_columns, in);

    if (num_columns > DEFAULT_NATIVE_BINARY_MAX_NUM_COLUMNS)
        throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE,
            "Suspiciously many columns ({}) in the header of a serialized query plan step (maximum: {})",
            num_columns, DEFAULT_NATIVE_BINARY_MAX_NUM_COLUMNS);

    ColumnsWithTypeAndName columns(num_columns);

    for (auto & column : columns)
    {
        readStringBinary(column.name, in);
        column.type = decodeDataType(in, max_type_complexity);
    }

    /// Fill columns in header. Some steps expect them to be not empty.
    for (auto & column : columns)
        column.column = column.type->createColumn();

    return Block(std::move(columns));
}

namespace
{

void checkSupportedVersion(UInt64 version)
{
    if (version < DBMS_MIN_SUPPORTED_QUERY_PLAN_SERIALIZATION_VERSION)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "Query plan serialization version {} is not supported. The oldest supported version is {}",
            version, DBMS_MIN_SUPPORTED_QUERY_PLAN_SERIALIZATION_VERSION);
}

void checkSupportedFormat(UInt64 format)
{
    if (format >= 64 || (DBMS_QUERY_PLAN_SERIALIZATION_FORMATS & (1ULL << format)) == 0)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "Query plan serialization format {} is not supported. The supported formats are {:#x}",
            format, DBMS_QUERY_PLAN_SERIALIZATION_FORMATS);
}

/// The start of a plan: the version, and from `DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_FORMAT` the format.
/// A plan for a set from a subquery is inside the stream of its plan and has no header.
void writePlanHeader(UInt64 version, QueryPlanSerializationFormat format, WriteBuffer & out)
{
    checkSupportedFormat(static_cast<UInt64>(format));
    if (version < DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_FORMAT && format != QueryPlanSerializationFormat::Native)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "Cannot serialize a query plan in format {} for serialization version {}; version {} or newer is required",
            static_cast<UInt64>(format), version, DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_FORMAT);

    writeVarUInt(version, out);
    if (version >= DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_FORMAT)
        writeVarUInt(static_cast<UInt64>(format), out);
}

}

void QueryPlan::serialize(WriteBuffer & out, size_t max_supported_version, QueryPlanSerializationFormat format) const
{
    UInt64 version = std::min<UInt64>(max_supported_version, DBMS_QUERY_PLAN_SERIALIZATION_VERSION);
    checkSupportedVersion(version);

    if (version < DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_EXECUTION_LIMITS && (max_threads || concurrency_control))
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "Cannot serialize a query plan with execution limits for serialization version {}; version {} or newer is required",
            version,
            DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_EXECUTION_LIMITS);

    writePlanHeader(version, format, out);

    SerializationFlags flags;
    flags.version = version;
    flags.format = format;
    serialize(out, flags);
}

void QueryPlan::serializeForDistributedTask(WriteBuffer & out, size_t max_supported_version, const SizeLimits & sets_transfer_limits) const
{
    UInt64 version = std::min<UInt64>(max_supported_version, DBMS_QUERY_PLAN_SERIALIZATION_VERSION);
    checkSupportedVersion(version);

    if (version < DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_EXECUTION_LIMITS && (max_threads || concurrency_control))
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "Cannot serialize a query plan with execution limits for serialization version {}; version {} or newer is required",
            version,
            DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_EXECUTION_LIMITS);

    writePlanHeader(version, QueryPlanSerializationFormat::Native, out);

    SerializationFlags flags;
    flags.version = version;
    flags.sets_must_be_ready = true;
    flags.sets_transfer_limits = sets_transfer_limits;
    serialize(out, flags);
}

void QueryPlan::serialize(WriteBuffer & out, const SerializationFlags & flags) const
{
    checkInitialized();

    if (flags.version >= DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_EXECUTION_LIMITS)
    {
        writeVarUInt(max_threads, out);
        writeBinary(concurrency_control, out);
    }

    SerializedSetsRegistry registry;

    struct Frame
    {
        Node * node = {};
        size_t next_child = 0;
    };

    StackWithMemoryTracking<Frame> stack;
    stack.push(Frame{.node = root});
    while (!stack.empty())
    {
        auto & frame = stack.top();
        auto * node = frame.node;

        if (typeid_cast<DelayedCreatingSetsStep *>(node->step.get())
            || typeid_cast<DelayedMaterializingCTEsStep *>(node->step.get()))
        {
            frame.node = node->children.front();
            continue;
        }

        if (frame.next_child == 0)
        {
            writeVarUInt(node->children.size(), out);
        }

        if (frame.next_child < node->children.size())
        {
            stack.push(Frame{.node = node->children[frame.next_child]});
            ++frame.next_child;
            continue;
        }

        stack.pop();

        auto step_name = node->step->getSerializationName();
        writeStringBinary(step_name, out);

        /// The per-step version selects how this step writes its own payload in `serialize` below; it is
        /// chosen for the plan version this stream is serialized at. The step settings written further
        /// down are gated by the plan version itself, not by the per-step version.
        UInt64 step_version = 0;
        if (flags.version >= DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_STEP_VERSIONS)
        {
            step_version = QueryPlanStepRegistry::instance().versionToWrite(step_name, flags.version);
            writeVarUInt(step_version, out);
        }

        writeStringBinary(node->step->getStepDescription(), out);

        if (node->step->hasOutputHeader())
            serializeHeader(*node->step->getOutputHeader(), dataTypeBinaryEncodingVersionForQueryPlan(flags.version), out);
        else
            serializeHeader({}, dataTypeBinaryEncodingVersionForQueryPlan(flags.version), out);

        QueryPlanSerializationSettings settings;
        node->step->serializeSettings(settings, flags.version);

        settings.write(out);

        IQueryPlanStep::Serialization ctx{out, registry};
        ctx.version = flags.version;
        ctx.step_version = step_version;
        node->step->serialize(ctx);
    }

    serializeSets(registry, out, flags);
}

void QueryPlan::ensureSerialized(size_t max_supported_version, QueryPlanSerializationFormat format) const
{
    if (serialized_plan)
        return;  // Already serialized

    serialized_plan = std::make_unique<WriteBufferFromOwnString>();
    serialize(*serialized_plan, max_supported_version, format);
    serialized_plan->finalize();
    serialized_plan_choice = {
        .version = std::min<UInt64>(max_supported_version, DBMS_QUERY_PLAN_SERIALIZATION_VERSION),
        .format = format,
    };
}

QueryPlanSerializationChoice QueryPlan::getSerializedChoice() const
{
    if (!serialized_plan)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Query plan is not serialized. Call ensureSerialized() first.");

    return serialized_plan_choice;
}

std::string_view QueryPlan::getSerializedData() const
{
    if (!serialized_plan)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Query plan is not serialized. Call ensureSerialized() first.");

    return serialized_plan->stringView();
}

bool QueryPlan::isSerialized() const
{
    return serialized_plan != nullptr;
}

QueryPlanAndSets QueryPlan::deserialize(ReadBuffer & in, const ContextPtr & context, size_t max_type_complexity, bool skip_data)
{
    UInt64 version = 0;
    readVarUInt(version, in);

    if (version > DBMS_QUERY_PLAN_SERIALIZATION_VERSION)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "Query plan serialization version {} is not supported. The last supported version is {}",
            version, DBMS_QUERY_PLAN_SERIALIZATION_VERSION);
    checkSupportedVersion(version);

    UInt64 format = static_cast<UInt64>(QueryPlanSerializationFormat::Native);
    if (version >= DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_FORMAT)
        readVarUInt(format, in);
    checkSupportedFormat(format);

    SerializationFlags flags{.version = version, .format = static_cast<QueryPlanSerializationFormat>(format), .skip_data = skip_data};
    return deserialize(in, context, flags, max_type_complexity);
}

QueryPlanAndSets QueryPlan::deserialize(ReadBuffer & in, const ContextPtr & context, const SerializationFlags & flags, size_t max_type_complexity)
{
    /// It is called recursively for plans of sets from subqueries.
    checkStackSize();

    QueryPlanStepRegistry & step_registry = QueryPlanStepRegistry::instance();

    DeserializedSetsRegistry sets_registry;

    using NodePtr = Node *;
    struct Frame
    {
        NodePtr & to_fill;
        size_t next_child = 0;
        VectorWithMemoryTracking<Node *> children = {};
    };

    StackWithMemoryTracking<Frame> stack;

    QueryPlan plan;
    if (flags.version >= DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_EXECUTION_LIMITS)
    {
        readVarUInt(plan.max_threads, in);
        readBinary(plan.concurrency_control, in);
    }

    stack.push(Frame{.to_fill = plan.root});

    while (!stack.empty())
    {
        auto & frame = stack.top();
        if (frame.next_child == 0)
        {
            UInt64 num_children = 0;
            readVarUInt(num_children, in);
            if (num_children > MAX_QUERY_PLAN_STEP_CHILDREN)
                throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE,
                    "Suspiciously many children ({}) of a serialized query plan step (maximum: {})",
                    num_children, MAX_QUERY_PLAN_STEP_CHILDREN);
            frame.children.resize(num_children);
        }

        if (frame.next_child < frame.children.size())
        {
            stack.push(Frame{.to_fill = frame.children[frame.next_child]});
            ++frame.next_child;
            continue;
        }

        std::string step_name;
        readStringBinary(step_name, in);

        UInt64 step_version = 0;
        if (flags.version >= DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_STEP_VERSIONS)
        {
            readVarUInt(step_version, in);
            step_registry.checkVersionReadable(step_name, step_version);
        }

        std::string step_description;
        readStringBinary(step_description, in);

        auto output_header  = std::make_shared<const Block>(deserializeHeader(in, max_type_complexity));

        QueryPlanSerializationSettings settings;
        settings.read(in);

        SharedHeaders input_headers;
        input_headers.reserve(frame.children.size());
        for (const auto & child : frame.children)
        {
            /// A sink (e.g. `GatherSend`) has no output, so it cannot be an input of another step.
            if (!child->step->hasOutputHeader())
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "Deserialized step {} has a child step {} without an output stream",
                    step_name, child->step->getName());
            input_headers.push_back(child->step->getOutputHeader());
        }

        IQueryPlanStep::Deserialization ctx{
            in, sets_registry, {}, context, input_headers, output_header, settings,
            max_type_complexity, flags.version, step_version, flags.skip_data};
        auto step = step_registry.createStep(step_name, ctx);

        /// The plan tree assumes that a step has exactly one input per child, e.g. optimizations iterate
        /// over the children and access the input header of each of them.
        if (step->getInputHeaders().size() != frame.children.size())
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "Deserialized step {} has {} input(s), but the serialized query plan has {} child(ren) of it",
                step_name, step->getInputHeaders().size(), frame.children.size());

        if (step->hasOutputHeader())
        {
            assertCompatibleHeader(
                *step->getOutputHeader(), *output_header, fmt::format("deserialization of query plan {} step", step_name));
        }
        else if (output_header->columns())
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "Deserialized step {} has no output stream, but deserialized header is not empty : {}",
                step_name, output_header->dumpStructure());

        auto & node = plan.nodes.emplace_back(std::move(step), VectorWithMemoryTracking<Node *>(frame.children.begin(), frame.children.end()));
        frame.to_fill = &node;

        for (const auto & storage : ctx.storage_holders)
            plan.addStorageHolder(storage);

        stack.pop();
    }

    return deserializeSets(std::move(plan), sets_registry, in, flags, context, max_type_complexity);
}

}
