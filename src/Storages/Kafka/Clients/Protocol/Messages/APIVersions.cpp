#include <Storages/Kafka/Clients/Protocol/Messages/APIVersions.h>

namespace DB::Kafka::Protocol
{

void APIVersionsRequest::encode(Writer & w, Int16 version) const
{
    checkVersionSupported(version, min_version, max_version, "APIVersions");
    w.writeCompactString(client_software_name);
    w.writeCompactString(client_software_version);
    w.writeEmptyTaggedFields();
}

APIVersionsRequest APIVersionsRequest::decode(Reader & r, Int16 version)
{
    checkVersionSupported(version, min_version, max_version, "APIVersions");
    APIVersionsRequest req;
    req.client_software_name = r.readCompactString();
    req.client_software_version = r.readCompactString();
    r.skipTaggedFields();
    return req;
}

void APIVersionsResponse::encode(Writer & w, Int16 version) const
{
    checkVersionSupported(version, APIVersionsRequest::min_version, APIVersionsRequest::max_version, "APIVersions");
    w.writeInt16(error_code);
    w.writeCompactArray(api_keys, [](Writer & wr, const APIVersionRange & range)
    {
        wr.writeInt16(range.api_key);
        wr.writeInt16(range.min_version);
        wr.writeInt16(range.max_version);
        wr.writeEmptyTaggedFields();
    });
    w.writeInt32(throttle_time_ms);
    w.writeEmptyTaggedFields();
}

APIVersionsResponse APIVersionsResponse::decode(Reader & r, Int16 version)
{
    checkVersionSupported(version, APIVersionsRequest::min_version, APIVersionsRequest::max_version, "APIVersions");
    APIVersionsResponse resp;
    resp.error_code = r.readInt16();
    resp.api_keys = r.readCompactArray<APIVersionRange>([](Reader & rd)
    {
        APIVersionRange range;
        range.api_key = rd.readInt16();
        range.min_version = rd.readInt16();
        range.max_version = rd.readInt16();
        rd.skipTaggedFields();
        return range;
    });
    resp.throttle_time_ms = r.readInt32();
    r.skipTaggedFields();
    return resp;
}

}
