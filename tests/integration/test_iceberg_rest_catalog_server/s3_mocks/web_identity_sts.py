import datetime
import hashlib
import hmac
import sys
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET

from bottle import request, response, route, run

# Mock STS for the web identity of the server.
# It checks the role and the token of an `AssumeRoleWithWebIdentity` request.
# Then it gets temporary credentials from MinIO, with the session policy of the request.
# So MinIO enforces the policy, as AWS does.
# The server sends every STS request to `AWS_ENDPOINT_URL_STS`, so the `AssumeRole` requests of the warehouses come here too.
# They go on to the mock STS of `AssumeRole`, which listens on port 80 of the same host.
# But a request signed with the static key of a warehouse goes on to MinIO, which checks the signature and enforces the session policy.
# Arguments: port, role ARN, token, MinIO host:port, name and secret key of the MinIO user that plays the role,
# access key ID of the `static_key` warehouses.
port = int(sys.argv[1])
expected_role_arn = sys.argv[2]
expected_token = sys.argv[3]
minio_host = sys.argv[4]
minio_user = sys.argv[5]
minio_user_secret = sys.argv[6]
warehouse_access_key = sys.argv[7]

REGION = "us-east-1"
NAMESPACE = "https://sts.amazonaws.com/doc/2011-06-15/"
ASSUME_ROLE_STS_PORT = 80


def error_response(status, code, message):
    response.status = status
    response.content_type = "text/xml"
    return f"""
        <ErrorResponse xmlns="{NAMESPACE}">
            <Error>
                <Type>Sender</Type>
                <Code>{code}</Code>
                <Message>{message}</Message>
            </Error>
            <RequestId>web-identity-mock</RequestId>
        </ErrorResponse>
    """.strip()


def sha256_hex(data):
    return hashlib.sha256(data).hexdigest()


# Sends a signed `AssumeRole` request to the STS of MinIO, with the keys of the MinIO user.
def minio_assume_role(params):
    body = urllib.parse.urlencode({"Action": "AssumeRole", "Version": "2011-06-15", **params}).encode()
    now = datetime.datetime.now(datetime.timezone.utc)
    amz_date = now.strftime("%Y%m%dT%H%M%SZ")
    date = now.strftime("%Y%m%d")
    headers = {"content-type": "application/x-www-form-urlencoded", "host": minio_host, "x-amz-date": amz_date}
    signed_headers = ";".join(sorted(headers))
    canonical_request = "\n".join(
        ["POST", "/", "", *(f"{name}:{headers[name]}" for name in sorted(headers)), "", signed_headers, sha256_hex(body)]
    )
    scope = f"{date}/{REGION}/sts/aws4_request"
    string_to_sign = "\n".join(["AWS4-HMAC-SHA256", amz_date, scope, sha256_hex(canonical_request.encode())])
    key = ("AWS4" + minio_user_secret).encode()
    for part in (date, REGION, "sts", "aws4_request"):
        key = hmac.new(key, part.encode(), hashlib.sha256).digest()
    signature = hmac.new(key, string_to_sign.encode(), hashlib.sha256).hexdigest()

    minio_request = urllib.request.Request(
        f"http://{minio_host}/",
        data=body,
        method="POST",
        headers={
            "Content-Type": headers["content-type"],
            "X-Amz-Date": amz_date,
            "Authorization": f"AWS4-HMAC-SHA256 Credential={minio_user}/{scope}, "
            f"SignedHeaders={signed_headers}, Signature={signature}",
        },
    )
    try:
        with urllib.request.urlopen(minio_request, timeout=10) as minio_response:
            return minio_response.status, minio_response.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()


@route("/")
def ping():
    response.content_type = "text/plain"
    response.set_header("Content-Length", 2)
    return "OK"


# Passes an `AssumeRole` request to the mock STS of `AssumeRole` or to MinIO, and returns the answer.
def forward_assume_role():
    if f"Credential={warehouse_access_key}/" in request.get_header("Authorization", ""):
        url = f"http://{minio_host}/"
        # The signature covers the headers, `Host` too, so they stay the same.
        headers = dict(request.headers)
    else:
        url = f"http://127.0.0.1:{ASSUME_ROLE_STS_PORT}/"
        headers = {"Content-Type": request.content_type or "application/x-www-form-urlencoded"}
    forwarded = urllib.request.Request(url, data=request.body.read(), method="POST", headers=headers)
    try:
        with urllib.request.urlopen(forwarded, timeout=10) as forwarded_response:
            status, body = forwarded_response.status, forwarded_response.read()
    except urllib.error.HTTPError as e:
        status, body = e.code, e.read()
    response.status = status
    response.content_type = "text/xml"
    return body


@route("/", method="POST")
def sts():
    params = request.params
    if params.get("Action") == "AssumeRole":
        return forward_assume_role()
    if params.get("Action") != "AssumeRoleWithWebIdentity":
        return error_response(400, "InvalidAction", f"Unknown action {params.get('Action')}")
    token = (params.get("WebIdentityToken") or "").strip()
    if token != expected_token or params.get("RoleArn") != expected_role_arn:
        return error_response(403, "AccessDenied", "Not authorized to perform sts:AssumeRoleWithWebIdentity")

    status, body = minio_assume_role({name: params[name] for name in ("Policy", "DurationSeconds") if params.get(name)})
    response.content_type = "text/xml"
    if status != 200:
        # MinIO returns its errors in the format of STS.
        response.status = status
        return body

    values = {element.tag.rsplit("}", 1)[-1]: element.text or "" for element in ET.fromstring(body).iter()}
    # MinIO can add fractions of a second. The time is in UTC.
    expiration = values["Expiration"][:19] + "Z"
    return f"""
        <AssumeRoleWithWebIdentityResponse xmlns="{NAMESPACE}">
            <AssumeRoleWithWebIdentityResult>
                <Credentials>
                    <AccessKeyId>{values["AccessKeyId"]}</AccessKeyId>
                    <SecretAccessKey>{values["SecretAccessKey"]}</SecretAccessKey>
                    <SessionToken>{values["SessionToken"]}</SessionToken>
                    <Expiration>{expiration}</Expiration>
                </Credentials>
            </AssumeRoleWithWebIdentityResult>
        </AssumeRoleWithWebIdentityResponse>
    """.strip()


run(host="0.0.0.0", port=port)
