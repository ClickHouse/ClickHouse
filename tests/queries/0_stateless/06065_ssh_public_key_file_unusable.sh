#!/usr/bin/env bash
# Tags: no-fasttest, no-openssl-fips
# no-fasttest: the build of the fast test has no SSH support, and the test needs ssh-keygen and an ssh-agent.
# no-openssl-fips: authenticates with an ssh-ed25519 key, which is not FIPS-approved and is rejected on FIPS builds.

# The `.pub` file that `ssh-keygen` writes next to a private key is only a name tag: it is used to recognize the key
# among the ones the ssh-agent holds. A `.pub` file that cannot be read, or whose text holds no base64 payload at
# all, therefore means "this key cannot be matched against the agent", and it must never select a different key.
# See the contract at src/Client/ConnectionParameters.cpp:59-62.
#
# Here the private key is only in the ssh-agent, and `IdentitiesOnly yes` forbids every key that is not a configured
# identity. That makes the name tag the whole difference between a connection and an error: the identity can be used
# exactly when its `.pub` file names the key the agent holds, and the rejection of a `.pub` file is observable
# instead of silent.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

unset SSH_AUTH_SOCK

SSH_HOME="${CLICKHOUSE_TMP}/pub_blob_home_${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${SSH_HOME}"
mkdir -p "${SSH_HOME}/.ssh"
chmod 700 "${SSH_HOME}/.ssh"
ssh-keygen -q -t ed25519 -N '' -C 'the key of the agent' -f "${SSH_HOME}/.ssh/id_ed25519"
cp "${SSH_HOME}/.ssh/id_ed25519.pub" "${SSH_HOME}/matching.pub"

AGENT_USER="pub_blob_user_${CLICKHOUSE_TEST_UNIQUE_NAME}"
${CLICKHOUSE_CLIENT} --query "
    DROP USER IF EXISTS ${AGENT_USER};
    CREATE USER ${AGENT_USER} IDENTIFIED WITH ssh_key
        BY KEY '$(awk '{print $2}' "${SSH_HOME}/matching.pub")' TYPE 'ssh-ed25519';
    GRANT ALL ON ${CLICKHOUSE_DATABASE}.* TO ${AGENT_USER};
"

eval "$(ssh-agent -s)" > /dev/null
trap 'ssh-agent -k > /dev/null 2>&1; rm -rf "${SSH_HOME}"' EXIT
ssh-add -q "${SSH_HOME}/.ssh/id_ed25519" 2>/dev/null

# From here on the agent is the only holder of the private key, and the only identity that may be used is the
# configured one, so the connection depends on nothing but the `.pub` file.
rm "${SSH_HOME}/.ssh/id_ed25519"
echo 'IdentitiesOnly yes' > "${SSH_HOME}/.ssh/config"

# `1`: the `.pub` file named the key of the agent, and the connection authenticated with that key.
# BAD_ARGUMENTS: it did not, so no identity was left to connect with. The client also reports the key it
# has chosen on stderr, with temporary paths and a user name that are not stable: only the outcome of the
# connection is asserted.
function run_client()
{
    HOME="${SSH_HOME}" "$@" ${CLICKHOUSE_CLIENT} --user "${AGENT_USER}" --ssh-key-file \
        --query "SELECT currentUser() = '${AGENT_USER}'" 2>&1 | grep -o -e '^[01]$' -e '(BAD_ARGUMENTS)'
}

echo '--- The public key file names the key that the ssh-agent holds'
run_client

echo '--- The public key file holds nothing but the type of the key'
printf 'ssh-ed25519' > "${SSH_HOME}/.ssh/id_ed25519.pub"
run_client

echo '--- Only whitespace follows the type of the key'
printf 'ssh-ed25519 \t\r\n' > "${SSH_HOME}/.ssh/id_ed25519.pub"
run_client

echo '--- The payload after the type of the key is base64 padding only'
echo 'ssh-ed25519 ====' > "${SSH_HOME}/.ssh/id_ed25519.pub"
run_client

echo '--- The public key file cannot be read'
PUB="${SSH_HOME}/.ssh/id_ed25519.pub"
cp "${SSH_HOME}/matching.pub" "${PUB}"
chmod 000 "${PUB}"
# `chmod 000` denies the read only to a process without the capabilities that bypass the permissions of files, and
# root has them, so they are dropped for this one client, the way
# 05872_filesystem_isolation_unsearchable_credentials.sh makes a directory unsearchable for the test itself.
DROP_DAC=(setpriv --bounding-set=-dac_override,-dac_read_search --inh-caps=-dac_override,-dac_read_search)
test -r "${PUB}" || DROP_DAC=()   # not a user who may read it anyway: the permissions are enough
if "${DROP_DAC[@]}" test ! -r "${PUB}" 2> /dev/null; then
    run_client "${DROP_DAC[@]}"
else
    echo '(BAD_ARGUMENTS)'   # the file cannot be made unreadable for the test itself here
fi

${CLICKHOUSE_CLIENT} --query "DROP USER ${AGENT_USER}"
