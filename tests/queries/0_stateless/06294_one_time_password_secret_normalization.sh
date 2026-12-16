#!/usr/bin/env bash
# The secret of a time-based one-time password is normalized when the server loads the user: spaces
# are ignored, lower-case letters are upper-cased, the `=` padding of base32 is dropped, a character
# outside base32 or a secret empty after that is rejected. Contract: OneTimePassword.cpp:36-37.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# NOTE: Cannot use CLICKHOUSE_EXTRACT_CONFIG, since it uses the default config.
config=$CLICKHOUSE_TMP/${CLICKHOUSE_TEST_UNIQUE_NAME}_config.xml
users=$CLICKHOUSE_TMP/${CLICKHOUSE_TEST_UNIQUE_NAME}_users.xml
# The second pair holds only users that load: a server refuses to start when one of them does not.
auth_config=$CLICKHOUSE_TMP/${CLICKHOUSE_TEST_UNIQUE_NAME}_auth_config.xml
auth_users=$CLICKHOUSE_TMP/${CLICKHOUSE_TEST_UNIQUE_NAME}_auth_users.xml
trap 'rm -f "$config" "$users" "$auth_config" "$auth_users"' EXIT

# `shutdown_wait_unfinished` and `keep_alive_timeout` keep the listener below from holding on.
for pair in "$config $users" "$auth_config $auth_users"; do
    cat > "${pair% *}" <<EOF
<clickhouse><shutdown_wait_unfinished>0</shutdown_wait_unfinished><keep_alive_timeout>0</keep_alive_timeout>
    <user_directories><users_xml><path>${pair#* }</path></users_xml></user_directories>
</clickhouse>
EOF
done

# `upper_case` holds the secret from the documentation, `spaced_lower_case` the same secret as an
# authenticator application shows it, `padded` the base32 of `foobar` which ends with real padding.
# `&#196;` is `Ae` with two dots: the parser sees a byte outside ASCII, this file stays ASCII.
cat > "$users" <<'EOF'
<clickhouse>
    <users>
        <no_second_factor><no_password/></no_second_factor>
        <upper_case><no_password/>
            <time_based_one_time_password><secret>JBSWY3DPEHPK3PXP</secret></time_based_one_time_password></upper_case>
        <spaced_lower_case><no_password/>
            <time_based_one_time_password><secret>jbsw y3dp ehpk 3pxp</secret></time_based_one_time_password></spaced_lower_case>
        <padded><no_password/>
            <time_based_one_time_password><secret>MZXW6YTBOI======</secret></time_based_one_time_password></padded>
        <invalid_character><no_password/>
            <time_based_one_time_password><secret>JBSWY3DPEHPK3PX1</secret></time_based_one_time_password></invalid_character>
        <non_ascii_character><no_password/>
            <time_based_one_time_password><secret>JBSWY3DPEHPK3PX&#196;</secret></time_based_one_time_password></non_ascii_character>
        <only_padding><no_password/>
            <time_based_one_time_password><secret>========</secret></time_based_one_time_password></only_padding>
    </users>
</clickhouse>
EOF

cat > "$auth_users" <<'EOF'
<clickhouse><profiles><default/></profiles><quotas><default/></quotas>
    <users><default><no_password/></default>
        <spaced_lower_case><no_password/>
            <time_based_one_time_password><secret>jbsw y3dp ehpk 3pxp</secret></time_based_one_time_password></spaced_lower_case>
    </users>
</clickhouse>
EOF
# `1` and `0`: whether the server lets the user in with an empty password, answered by the parser of
# the users configuration. A user it refuses to load gives the name of the error code instead.
function check()
{
    echo "$1: $($CLICKHOUSE_BINARY extract-from-config --config-file "$config" --user-accepts-empty-password "$1" 2>&1 \
        | grep -o -a -E '^[01]$|BAD_ARGUMENTS')"
}

echo "a user without a second factor is let in with an empty password:"
check no_second_factor

echo "a user whose secret the server accepts is not, the one-time password is still needed:"
check upper_case
check spaced_lower_case
check padded

echo "a secret with a character outside base32 is refused:"
check invalid_character
check non_ascii_character

echo "a secret that is empty once the spaces and the padding are dropped is refused:"
check only_padding

# The normalized key is visible only through authentication. The first code below is the one of the
# canonical secret `JBSWY3DPEHPK3PXP`; it lets `spaced_lower_case` in only if the spaces were
# dropped and the letters upper-cased. The second is the nearest code no accepted time step gives.
codes=$(python3 -c "
import base64, hmac, hashlib, struct, time
key = base64.b32decode('JBSWY3DPEHPK3PXP')
def code(step):
    digest = hmac.new(key, struct.pack('>Q', step), hashlib.sha1).digest()
    offset = digest[-1] & 15
    return '%06d' % ((struct.unpack('>I', digest[offset:offset + 4])[0] & 0x7FFFFFFF) % 1000000)
step = int(time.time()) // 30
good, accepted = code(step), {code(step + delta) for delta in (-1, 0, 1)}
bad = good
while bad in accepted: bad = '%06d' % ((int(bad) + 1) % 1000000)
print(good, bad)
")
# The listener takes an OS-assigned port, so copies of this test cannot collide, and
# `http_make_head_request = 0` keeps `url` at one request: a code is accepted once per step.
# An accepted request answers with the authenticated user name and a wrong code with the name of the
# error code; every other answer is printed as it is, so that it cannot read as a rejection.
function authenticate()
{
    local answer
    answer=$($CLICKHOUSE_LOCAL --config-file "$auth_config" --listen_host 127.0.0.1 --http_port 0 --query "
        SYSTEM START LISTEN HTTP;
        SELECT 'authenticated as ' || line FROM url('http://127.0.0.1:' || toString(getServerPort('http_port')) ||
                '/?query=' || encodeURLComponent('SELECT currentUser()'),
            LineAsString, headers('X-ClickHouse-User' = 'spaced_lower_case', 'X-ClickHouse-Key' = '$2'))
        SETTINGS http_make_head_request = 0;" 2>&1)
    case "$answer" in
        'authenticated as spaced_lower_case') echo "$1: $answer" ;;
        *AUTHENTICATION_FAILED*) echo "$1: rejected" ;;
        *) echo "$1: neither accepted nor rejected: $answer" ;;
    esac
}

echo "the spaced lower-case secret takes the code of the canonical secret:"
authenticate "the code of the canonical secret" "$(echo "$codes" | cut -d ' ' -f 1)"
authenticate "a code of no accepted time step" "$(echo "$codes" | cut -d ' ' -f 2)"
