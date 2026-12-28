#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A model without structured outputs: HTTP 400 for a request with a response format (`response_format` for OpenAI,
# `tools` for Anthropic), otherwise a bare-text reply that repeats the input after two newlines.
# The reply has the fields of both providers. The first line of output is the port.
exec 3< <(exec python3 -u -c "
import json
from http.server import BaseHTTPRequestHandler
from socketserver import ThreadingTCPServer

class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        request = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
        if 'response_format' in request or 'tools' in request:
            status, reply = 400, {'error': {'message': 'model does not support structured outputs'}}
        else:
            text = '\n\n' + request['messages'][-1]['content']
            status, reply = 200, {
                'choices': [{'message': {'role': 'assistant', 'content': text}, 'finish_reason': 'stop'}],
                'content': [{'type': 'text', 'text': text}],
            }
        body = json.dumps(reply).encode()
        self.send_response(status)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)
    def log_message(self, *args):
        pass

# Not ThreadingHTTPServer: it looks up the host name of its address, which takes 35 s in the macOS fast test.
server = ThreadingTCPServer(('127.0.0.1', 0), Handler)
print(server.server_address[1])
server.serve_forever()
")
SERVER_PID=$!
read -r -u 3 PORT

OPENAI="ai_openai_${CLICKHOUSE_DATABASE}"
ANTHROPIC="ai_anthropic_${CLICKHOUSE_DATABASE}"
DISABLED="ai_disabled_${CLICKHOUSE_DATABASE}"

function cleanup()
{
    kill "$SERVER_PID" 2>/dev/null
    $CLICKHOUSE_CLIENT -m -q "
        DROP NAMED COLLECTION IF EXISTS ${OPENAI};
        DROP NAMED COLLECTION IF EXISTS ${ANTHROPIC};
        DROP NAMED COLLECTION IF EXISTS ${DISABLED};
    "
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT -m -q "
    CREATE NAMED COLLECTION ${OPENAI} AS
        provider = 'openai', endpoint = 'http://127.0.0.1:${PORT}/', model = 'm';
    CREATE NAMED COLLECTION ${ANTHROPIC} AS
        provider = 'anthropic', endpoint = 'http://127.0.0.1:${PORT}/', model = 'm', api_version = '2023-06-01';
    CREATE NAMED COLLECTION ${DISABLED} AS
        provider = 'openai', endpoint = 'http://127.0.0.1:${PORT}/', model = 'm', structured_output = 0;
"

$CLICKHOUSE_CLIENT -m -q "
    SET ai_function_max_retries = 0;

    SELECT '-- enabled by default';
    SELECT aiClassify('bug', ['bug', 'question'], map('credentials', '${OPENAI}')); -- { serverError RECEIVED_ERROR_FROM_REMOTE_IO_SERVER }
    SELECT aiFilter('true', 'is true', map('credentials', '${OPENAI}')); -- { serverError RECEIVED_ERROR_FROM_REMOTE_IO_SERVER }
    SELECT aiExtract('value', 'the value', map('credentials', '${OPENAI}')); -- { serverError RECEIVED_ERROR_FROM_REMOTE_IO_SERVER }
    SELECT aiClassify('bug', ['bug', 'question'], map('credentials', '${ANTHROPIC}')); -- { serverError RECEIVED_ERROR_FROM_REMOTE_IO_SERVER }

    SELECT '-- disabled in the parameter map';
    SELECT aiClassify('bug', ['bug', 'question'], map('credentials', '${OPENAI}', 'structured_output', '0'));
    SELECT aiFilter('true', 'is true', map('credentials', '${OPENAI}', 'structured_output', 'false'));
    SELECT aiFilter('false', 'is true', map('credentials', '${OPENAI}', 'structured_output', 'false'));
    SELECT aiExtract('value', 'the value', map('credentials', '${OPENAI}', 'structured_output', '0'));
    SELECT aiExtract('{\"a\": \"b\"}', '{\"a\": \"the value\"}', map('credentials', '${OPENAI}', 'structured_output', '0'));
    SELECT aiClassify('bug', ['bug', 'question'], map('credentials', '${ANTHROPIC}', 'structured_output', '0'));

    SELECT '-- nothing found';
    SELECT aiExtract('null', 'the value', map('credentials', '${OPENAI}', 'structured_output', '0')) = '';

    SELECT '-- disabled in the named collection';
    SELECT aiClassify('bug', ['bug', 'question'], map('credentials', '${DISABLED}'));
    SELECT aiClassify('bug', ['bug', 'question'], map('credentials', '${DISABLED}', 'structured_output', '1')); -- { serverError RECEIVED_ERROR_FROM_REMOTE_IO_SERVER }

    SELECT '-- ignored in the named collection by other functions';
    SELECT trimBoth(aiGenerate('hi', map('credentials', '${DISABLED}')), '\\n');

    SELECT '-- invalid arguments';
    SELECT aiClassify('bug', ['bug'], map('credentials', '${OPENAI}', 'structured_output', 'maybe')); -- { serverError BAD_ARGUMENTS }
    SELECT aiExtract('value', '{\"a\": ', map('credentials', '${OPENAI}', 'structured_output', '0')); -- { serverError BAD_ARGUMENTS }
    SELECT aiGenerate('hi', map('credentials', '${OPENAI}', 'structured_output', '0')); -- { serverError BAD_ARGUMENTS }
"
