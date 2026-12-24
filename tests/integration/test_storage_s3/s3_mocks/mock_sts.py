import sys
from datetime import datetime, timedelta, timezone

from bottle import request, response, route, run

if len(sys.argv) >= 3:
    expected_role = sys.argv[2]
else:
    expected_role = 'miniorole'

if len(sys.argv) >= 4:
    expected_external_id = sys.argv[3]
else:
    expected_external_id = 'miniexternalid'

# The keys that a correct request gets. A test can pass the keys of another MinIO user.
if len(sys.argv) >= 6:
    granted_access_key = sys.argv[4]
    granted_secret_access_key = sys.argv[5]
else:
    granted_access_key = 'minio'
    granted_secret_access_key = 'ClickHouse_Minio_P@ssw0rd'

fail_requests = False


@route("/")
def ping():
    response.content_type = "text/plain"
    response.set_header("Content-Length", 2)
    return "OK"


# `POST /fail?enabled=1` makes STS refuse every request. `POST /fail?enabled=0` turns it off.
@route("/fail", method="POST")
def fail():
    global fail_requests
    fail_requests = request.query.get("enabled") == "1"
    return "OK"


@route("/", method="POST")
def sts():
    if fail_requests:
        response.status = 403
        response.content_type = "text/xml"
        return """
            <ErrorResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/">
                <Error>
                    <Type>Sender</Type>
                    <Code>AccessDenied</Code>
                    <Message>The mock STS is told to fail</Message>
                </Error>
                <RequestId>mock</RequestId>
            </ErrorResponse>
        """

    access_key = granted_access_key
    secret_access_key = "wrong_key"

    # The parameters arrive form-encoded in the POST body, as the AWS SDK sends them.
    form = request.forms
    role_ok = form.get("RoleSessionName") == expected_role
    # ExternalId is optional; when the request carries one it must match the
    # expected value. Requests without an ExternalId keep the previous behaviour.
    external_id = form.get("ExternalId")
    external_id_ok = external_id is None or external_id == expected_external_id

    if role_ok and external_id_ok:
        secret_access_key = granted_secret_access_key

    expiration = datetime.now(timezone.utc) + timedelta(hours=1)
    expiration_str = expiration.strftime("%Y-%m-%dT%H:%M:%SZ")

    response.content_type = "text/xml"
    return f"""
        <AssumeRoleResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/">
            <AssumeRoleResult>
                <Credentials>
                    <AccessKeyId>{access_key}</AccessKeyId>
                    <SecretAccessKey>{secret_access_key}</SecretAccessKey>
                    <Expiration>{expiration_str}</Expiration>
                </Credentials>
            </AssumeRoleResult>
        </AssumeRoleResponse>
    """

run(host="0.0.0.0", port=int(sys.argv[1]))
