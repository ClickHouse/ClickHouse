#!/usr/bin/env bash

# Every built-in web UI page implements the `postMessage` connection handover: it announces itself
# to the window that opened or embedded it with `clickhouse-hello`, and adopts the server URL, user
# and password sent back in a `clickhouse-credentials` message. That is how `/play` hands its
# connection to `/docs`, and it is what lets a password reach these pages without travelling in a
# URL, where it would be recorded in browser history, referrer headers and access logs.
#
# The set of hosts a page accepts a connection from must stay a list of exact origins. A domain
# suffix such as `*.clickhouse.cloud` would trust every ClickHouse Cloud service endpoint, and a
# service endpoint serves whatever content its owner chooses.
#
# `/webterminal` predates the handover and speaks its own `webterminal-hello` /
# `webterminal-credentials` exchange with the page embedding it, but its list of trusted hosts must
# stay exact for the same reason, so it is checked here as well.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

fetch_page()
{
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_PORT_HTTP_PROTO}://${CLICKHOUSE_HOST}:${CLICKHOUSE_PORT_HTTP}/$1"
}

# A trusted host can aim a page at a server of its own, so trust must be granted to whole origins
# named one by one: neither to a domain suffix, nor to a bare host name, which would ignore the
# scheme and accept a plaintext `http://` impostor.
#
# The whole allowlist is pinned, not just one entry of it: dropping an origin silently breaks the
# consoles that embed these pages, and adding one silently widens who may hand over a connection.
# A bare host name is rejected in both spellings, so a regression to a scheme-less comparison
# (`h === 'clickhouse.com'`) is caught rather than passing because the exact origin is also present.
TRUSTED_ORIGINS="https://console.clickhouse.cloud https://console.clickhouse-staging.com https://clickhouse.com"

exact_origins()
{
    local content="$1"
    local origin

    for origin in ${TRUSTED_ORIGINS}
    do
        echo "${content}" | grep -qF "'${origin}'" || { echo loose; return; }
    done

    # The allowlist must contain nothing but those origins: count the entries of the array itself.
    local declared
    declared=$(echo "${content}" | sed -n "/TRUSTED_\(HOST\|PARENT\)_ORIGINS = \[/,/\];/p" | grep -c "^ *'")
    [ "${declared}" = "$(echo ${TRUSTED_ORIGINS} | wc -w)" ] || { echo loose; return; }

    ! echo "${content}" | grep -qE "endsWith\('\.clickhouse\.(cloud|com)'\)" \
        && ! echo "${content}" | grep -qF "'clickhouse.cloud'" \
        && ! echo "${content}" | grep -qF "'clickhouse.com'" \
        && echo exact || echo loose
}

for page in play docs dashboard merges schema jemalloc processors-profile binary
do
    content=$(fetch_page "${page}")
    announces=$(echo "$content" | grep -qF "postMessage({type: 'clickhouse-hello'}" && echo yes || echo no)
    accepts=$(echo "$content" | grep -qF "'clickhouse-credentials'" && echo yes || echo no)
    origins=$(exact_origins "$content")
    # A handed-over server address may carry a query string - `?database=db`, or a proxy route
    # selecting a cluster or a namespace - and the page's own parameters have to be appended to it
    # with `&`. Starting them with a second `?` would fold the first one into the value of the last
    # existing parameter and send the query to a different endpoint than the one handed over.
    endpoint_query=$(echo "$content" | grep -qF "indexOf('?') >= 0" && echo preserved || echo dropped)
    # A handover may omit `url`, and then the page keeps the endpoint it already has. That default is
    # the address the page was served from, path prefix included: a reverse proxy can expose the server
    # as `https://proxy.example/clickhouse/`, where `https://proxy.example/` is an unrelated site.
    # Seeding the connection from `location.origin` would aim every query at that unrelated root.
    default_endpoint=$(echo "$content" | grep -qF "function defaultServerAddress()" \
        && ! echo "$content" | grep -qE "= location.protocol != 'file:' \\? location.origin" \
        && echo prefixed || echo origin)
    # A handover replaces the credentials wholesale: when it carries none, the page clears the `user`
    # and `password` inputs, and reading them back must yield nothing. A page that falls back to the
    # previously configured value on an empty input (`... .value || user`) would keep authenticating to
    # the newly handed-over server with the credentials of the old one, which is the very leak the
    # handover exists to prevent.
    credentials=$(echo "$content" | grep -qE "\.value \|\| (user|password)\b" && echo sticky || echo replaced)
    # That default endpoint keeps the query string of the served URL as well, minus the page's own
    # parameters: a proxy can expose one origin as several backends and select between them with
    # `?cluster=a`, and the query string of the configured address is part of the endpoint identity
    # everywhere else (it is sent verbatim with every request). Clearing `search` wholesale would send a
    # direct load - and a handover that carries no `url` - to the proxy's default backend instead.
    routing_query=$(echo "$content" | grep -qF "PAGE_URL_PARAMETERS" \
        && ! echo "$content" | sed -n '/function defaultServerAddress()/,/^ *}$/p' | grep -qF "url.search = '';" \
        && echo preserved || echo dropped)
    # The HTTP `query` parameter is the one exception: the HTTP interface executes it (the first `query`
    # of the URL wins, and a POST body is appended to it), so carrying it from the page URL into that
    # default endpoint would let a link such as `?query=DROP TABLE t` replace or prefix the SQL the page
    # sends on its own at startup.
    sql_query=$(echo "$content" | sed -n "/const PAGE_URL_PARAMETERS = \[/,/\];/p" | grep -qF "'query'" \
        && echo stripped || echo inherited)
    # A handover without `url` keeps the server already configured, and that server may come from a link
    # to the page (`/play?url=...`, `/binary?host=...`, a `/dashboard#...` state). A trusted host that
    # frames such a link and sends the credentials alone would send them to a server it never named, so
    # the page applies such a message only while it points at its own endpoint or at a handed-over one.
    implicit_url=$(echo "$content" | grep -qF "if (event.data.url === undefined && !acceptsHandoverWithoutURL()) return;" \
        && echo "$content" | grep -qF "sameServerAddress(current, defaultServerAddress())" \
        && echo gated || echo open)
    echo "${page} announces=${announces} accepts=${accepts} origins=${origins} endpoint_query=${endpoint_query} default_endpoint=${default_endpoint} routing_query=${routing_query} sql_query=${sql_query} credentials=${credentials} implicit_url=${implicit_url}"
done

content=$(fetch_page webterminal)
handshake=$(echo "$content" | grep -qF "'webterminal-hello'" && echo yes || echo no)
accepts=$(echo "$content" | grep -qF "'webterminal-credentials'" && echo yes || echo no)
origins=$(exact_origins "$content")
# The WebSocket endpoint of the terminal is the very route this page was served from, so it must keep
# the path prefix of that route. A root-absolute `/webterminal` connects to whatever answers at the
# origin, which behind a path-routed reverse proxy is an unrelated site.
ws_route=$(echo "$content" | grep -qF "path.match(/^(.*)\/webterminal(?:\/|$)/)" \
    && ! echo "$content" | grep -qF "loc.host + '/webterminal'" \
    && echo prefixed || echo root)
# The query string of that route is part of the endpoint too: a proxy route can select a cluster or a
# namespace with `?cluster=a`, and `/play` opens the terminal at the address it is configured with.
# Dropping it here would authenticate the terminal against the proxy's default backend. The page's own
# `user` and `password` parameters are credentials rather than routing and must not be forwarded.
ws_query=$(echo "$content" | sed -n '/function getWebSocketURL()/,/^    }/p' \
    | grep -qF "query.delete('user')" \
    && echo "$content" | sed -n '/function getWebSocketURL()/,/^    }/p' | grep -qF "query.delete('password')" \
    && echo "$content" | sed -n '/function getWebSocketURL()/,/^    }/p' | grep -qF "loc.search" \
    && echo preserved || echo dropped)
echo "webterminal handshake=${handshake} accepts=${accepts} origins=${origins} ws_route=${ws_route} ws_query=${ws_query}"

content=$(fetch_page play)
relay=$(echo "$content" | grep -qF "clickhouse-docs-relay-ready" && echo yes || echo no)
direct_docs_opener=$(echo "$content" | grep -qF "window.open(docs_icon.href" && echo yes || echo no)
relay_trust_guard=$(echo "$content" | grep -qF "if (!pageAcceptsHandover(origin)) return;" && echo yes || echo no)
relay_ordering_guard=$(echo "$content" | grep -qF "if (!credentials || !docs_frame_ready) return;" \
    && echo "$content" | grep -qF "docs_frame_ready = true;" \
    && echo yes || echo no)
# The relay receives the credentials of this page, so it must stay on the same routed endpoint:
# its URL keeps the routing query (`?cluster=a`) of the page.
relay_route=$(echo "$content" | grep -qF "relay_url.search = routingParameters();" && echo preserved || echo dropped)
echo "play docs_relay=${relay} direct_docs_opener=${direct_docs_opener} relay_trust_guard=${relay_trust_guard} relay_ordering_guard=${relay_ordering_guard} relay_route=${relay_route}"

# The Web Terminal link, probe and iframe of `/play` address the configured server, and the path of
# that address is part of the endpoint, exactly like the Documentation link: a server exposed as
# `https://proxy.example/clickhouse/` serves its terminal under that prefix.
terminal_route=$(echo "$content" | grep -qF "+ 'webterminal';" \
    && ! echo "$content" | grep -qF "new URL('/webterminal'" \
    && echo prefixed || echo root)
# A handed-over connection may name a server other than the one that served this page, and a
# `PasswordCredential` is scoped to the page origin rather than to that server. Persisting a
# cross-origin login here would let the browser autofill it on a later plain visit, where the page
# defaults back to its own origin and would send that login to the wrong server.
# The origin alone is too coarse a gate: a path-routed reverse proxy serves unrelated backends under
# one origin, so a login handed over for `https://proxy.example/b/` must not be remembered by a page
# served from `https://proxy.example/a/play`. The whole endpoint identity is compared instead.
credential_store=$(echo "$content" | grep -F "if (password_elem.value && " | grep -qF "&& isOwnServerTarget(url_elem.value)) {" \
    && echo "$content" | sed -n '/function isOwnServerTarget(value)/,/^}/p' \
        | grep -qF "sameServerAddress(value, defaultServerAddress())" \
    && echo endpoint || echo origin)
# The Documentation and Web Terminal URLs are written into a link `href`, an iframe `src` and the
# `docs_relay` parameter of the relay page. A `user:password@` userinfo of the configured address
# would therefore be put back into browser history, referrers and access logs.
derived_url_userinfo=$(test "$(echo "$content" | grep -cF 'stripURLCredentials(url);')" = 2 \
    && echo "$content" | sed -n '/function stripURLCredentials(url)/,/^}/p' | grep -qF "url.password = '';" \
    && echo stripped || echo kept)
# The query string of the configured address selects the endpoint (a proxy route can name a cluster or
# a namespace), so the Web Terminal has to be opened on that same endpoint. Only `user` and `password`
# are dropped - they are the terminal page's own parameters, and a password must not travel in a URL.
terminal_query=$(echo "$content" | sed -n '/function getTerminalURL()/,/^    }/p' \
    | grep -qF "url.searchParams.delete('user');" \
    && ! echo "$content" | sed -n '/function getTerminalURL()/,/^    }/p' | grep -qF "url.search = '';" \
    && echo preserved || echo dropped)
echo "play terminal_route=${terminal_route} terminal_query=${terminal_query} credential_store=${credential_store} derived_url_userinfo=${derived_url_userinfo}"

# The Documentation and Web Terminal URLs are derived from the configured server address, and that
# address is not trusted input: it comes from `?url=`, from a `postMessage` handover and from a text
# field. `new URL` parses `javascript:alert(1)` and `data:text/html,...` just as happily as an HTTP
# endpoint, so without a scheme gate the derived URL - written into a link `href` and into an iframe
# `src` - would let a plain click navigate this origin to an arbitrary scheme.
derived_url_scheme=$(echo "$content" | sed -n '/function docsURL()/,/^}/p' \
        | grep -qF "if (!isHTTPEndpoint(url)) return null;" \
    && echo "$content" | sed -n '/function getTerminalURL()/,/^    }$/p' \
        | grep -qF "if (!isHTTPEndpoint(url)) return null;" \
    && echo gated || echo open)
# The relay page reads its target out of its OWN URL, and a foreign page can open it
# (`window.open('/play?docs_relay=...')`) and satisfy the `window.opener` condition. So the target has
# to be held to the same rule the launcher applies before it opens a relay at all - a real HTTP(S)
# endpoint whose docs page accepts credentials from the origin of the relay (its own origin, or any
# origin when the relay is on a trusted host) - and it has to be checked before it becomes an iframe `src`.
relay_target_guard=$(echo "$content" \
        | grep -qF "docs_url.origin === window.location.origin || TRUSTED_HOST_ORIGINS.includes(window.location.origin)" \
    && echo validated || echo trusting)
# Whether the Web Terminal is available is a property of the configured server, which can be edited in
# the field or replaced wholesale by a handover at any time. A verdict cached from the first probe
# would leave the opener - which loads its URL into an iframe - live for an endpoint that has no
# terminal at all, or that is not even an HTTP endpoint.
terminal_probe=$(echo "$content" | grep -qF "url_elem.addEventListener('input', probeTerminal);" \
    && echo "$content" | sed -n '/function probeTerminal()/,/^    }$/p' | grep -qF "terminal_probe_generation" \
    && echo live || echo cached)
# The documentation page runs its own queries against the server it is opened at, so the Documentation
# link has to name the whole configured endpoint, routing query included - exactly like the terminal
# link. Only `user` and `password` are dropped: they are the docs page's own parameters, and a password
# must not travel in a URL.
docs_query=$(echo "$content" | sed -n '/function docsURL()/,/^}/p' | grep -qF "url.searchParams.delete('user');" \
    && ! echo "$content" | sed -n '/function docsURL()/,/^}/p' | grep -qF "url.search = '';" \
    && echo preserved || echo dropped)
# That probe proves that the configured server has a terminal, not that the terminal will accept the
# credentials this page posts to it: `webterminal.html` takes them only from a parent at its own origin
# or on its exact allowlist, and applies that rule to the origin of `/play`, while the configured server
# can be at any origin. Embedding the terminal of any other server would leave it at `Waiting for
# credentials...`, so the inline panel is gated on that same rule, and such a terminal opens in a new
# tab through the icon's own link instead (which therefore has to carry `target="_blank"`).
terminal_handover=$(echo "$content" | sed -n '/function terminalAcceptsHandover()/,/^    }$/p' \
        | grep -qF "return pageAcceptsHandover(new URL(terminal_url).origin);" \
    && echo "$content" | sed -n '/^function pageAcceptsHandover(/,/^}$/p' \
        | grep -qF "TRUSTED_HOST_ORIGINS.includes(window.location.origin)" \
    && echo "$content" | sed -n '/function activateTerminal()/,/^    }$/p' | grep -qF "!terminalAcceptsHandover()" \
    && echo "$content" | grep -qF 'id="terminal-icon" class="menu-icon" href="" target="_blank"' \
    && echo gated || echo probe-only)
echo "play derived_url_scheme=${derived_url_scheme} relay_target_guard=${relay_target_guard} terminal_probe=${terminal_probe} docs_query=${docs_query} terminal_handover=${terminal_handover}"

# `/schema` persists a credential under the same rule, and additionally retrieves a remembered one on
# open, which is the path that would fill a login saved for one endpoint into a page pointed at another.
content=$(fetch_page schema)
credential_store=$(echo "$content" | grep -qF "\$('password').value && isOwnServerTarget(\$('url').value)" \
    && echo "$content" | sed -n '/function isOwnServerTarget(value)/,/^}/p' | grep -qF "defaultServerAddress()" \
    && echo endpoint || echo origin)
# The login filled into `#user` / `#password` is sent automatically (on open, which also retrieves a
# remembered login, and after a paste) only to the endpoint this page was served from.
credential_retrieval=$(echo "$content" | sed -n '/^async function autoLoadOnOpen()/,/^}/p' \
        | grep -qF "if (openedLocally || !isOwnServerTarget(\$('url').value)) return;" \
    && echo endpoint || echo origin)
auto_probe=$(echo "$content" | grep -qF "if (isOwnServerTarget(\$('url').value)) checkCredentials();" \
    && ! echo "$content" | grep -qF "isSameOriginTarget" \
    && echo endpoint || echo origin)
echo "schema credential_store=${credential_store} credential_retrieval=${credential_retrieval} auto_probe=${auto_probe}"

# `/play` probes the credentials on open only when `?url=` names its own endpoint: the browser may
# autofill the login saved for this page while the initial ping is in flight.
content=$(fetch_page play)
initial_probe=$(echo "$content" | grep -qxF "if (!is_docs_relay) checkURL(isOwnServerTarget(url_elem.value));" \
    && ! echo "$content" | grep -qxF "checkURL(true);" \
    && echo endpoint || echo any)
echo "play initial_probe=${initial_probe}"

# A handover can arrive while the page is still working on the previous connection, and every page
# reads the connection fields afresh for each request. So the work in flight has to be invalidated
# before the fields change; otherwise its next request - the query text found on the previous server,
# the dashboard definitions it returned, the saved login the page was looking up - goes to the new
# server, or overrides the connection the host handed over.
handover_body()
{
    fetch_page "$1" | sed -n '/^ *function applyConnectionFromHost(data) {$/,/^ *}$/p'
}
dashboard=$(handover_body dashboard | grep -qxF "    cancelQueries();" && echo invalidated || echo kept)
schema=$(handover_body schema | grep -qxF "    ++autoLoadGeneration;" \
    && fetch_page schema | sed -n '/^async function autoLoadOnOpen()/,/^}/p' | grep -qF "if (myAutoLoad !== autoLoadGeneration) return;" \
    && echo invalidated || echo kept)
jemalloc=$(handover_body jemalloc | grep -qxF "    connectionAbortController.abort();" \
    && handover_body jemalloc | grep -qxF "    loadStats(true);" \
    && echo invalidated || echo kept)
# `/processors-profile` also aborts the requests in flight and starts the new listing at once, rather than
# after the previous one, which may wait indefinitely for a stalled previous server.
processors_profile=$(handover_body processors-profile | grep -qxF "            ++connectionGeneration;" \
    && handover_body processors-profile | grep -qxF "            ++profileGeneration;" \
    && handover_body processors-profile | grep -qxF "            connectionAbortController.abort();" \
    && handover_body processors-profile | grep -qxF "            loadQueries();" \
    && echo "$(fetch_page processors-profile)" | grep -qxF "                signal: connectionAbortController.signal," \
    && echo invalidated || echo kept)
echo "handover dashboard=${dashboard} schema=${schema} jemalloc=${jemalloc} processors_profile=${processors_profile}"

# A fragmentation report in `/jemalloc` is a sequence of requests, each catching its own failure so that
# the next step still runs. Aborting the requests in flight is therefore not enough: every step has to be
# bound to the signal of the connection the report started on, and an abort has to pass through the
# nested catches, or the remaining steps query the new server with the previous server's filters.
fragmentation_body=$(fetch_page jemalloc | sed -n '/^        async function renderFragmentationSummary(/,/^        async function getFragmentationFlameGraph(/p')
fragmentation=$(echo "$fragmentation_body" | grep -qxF "            const options = { ...fetchOptions, signal: connectionAbortController.signal };" \
    && [ "$(echo "$fragmentation_body" | grep -cF "if (error.name === 'AbortError') throw error;")" = 3 ] \
    && ! echo "$fragmentation_body" | grep -qF "fetchOptions);" \
    && echo bound || echo unbound)
echo "jemalloc fragmentation=${fragmentation}"

# `/dashboard` records the server and the user in a history entry, but not the password. The entry
# has to name the connection the requests after it are sent to, so the connection is read from the
# inputs before it is saved; otherwise a handover of server B while viewing server A records A. And
# going Back or Forward to an entry of another server or user must not keep the current password, or
# it would send the password handed over for B to A.
content=$(fetch_page dashboard)
history_save=$(echo "$content" | sed -n '/^function saveState() {$/,/^}$/p' | grep -qxF "    readConnection();" \
    && echo bound || echo stale)
history_restore=$(echo "$content" | sed -n '/^window.onpopstate = function(event) {$/,/^};$/p' \
        | grep -qxF "    if (!sameServerAddress(host, previous_host) || user !== previous_user) password = '';" \
    && echo cleared || echo kept)
echo "dashboard history_save=${history_save} history_password=${history_restore}"

# The dashboard names offered in the `/dashboard` selector come from `system.dashboards` of the server
# queried. A handover reloads them from the new server, replacing those of the previous one: otherwise
# the selector keeps offering the dashboards of the previous server, and the name of a dashboard that
# exists only on the new one is submitted as SQL. The selected dashboard is resolved to its query with
# the previous list before that, so it is not submitted as SQL either if the new server lacks it.
catalog_body=$(echo "$content" | sed -n '/^async function populateSearchOptions() {$/,/^}$/p')
catalog=$(echo "$catalog_body" | sed -n '1,/doFetch(/p' | grep -qxF "    dashboard_queries = {};" \
    && echo "$catalog_body" | sed -n '1,/doFetch(/p' | grep -qxF "    searchOptions.replaceChildren();" \
    && echo "$content" | sed -n '/^function applyConnectionFromHost(data) {$/,/^}$/p' | grep -qxF "            await populateSearchOptions();" \
    && echo "$content" | sed -n '/^function applyConnectionFromHost(data) {$/,/^}$/p' | grep -qxF "        const selected_query = toSearchQuery(search_field.value);" \
    && echo refreshed || echo stale)
echo "dashboard handover_catalog=${catalog}"

# `/binary` keeps its position in the query string, together with the server and the user. After a
# handover the entry has to name the handed-over connection, not the one the page was opened with,
# or a reload or a shared link opens the map of the previous server at the position viewed on the new one.
content=$(fetch_page binary)
history_host=$(echo "$content" | sed -n '/^        function updateHistory() {$/,/^        }$/p' \
        | grep -qxF "            if (sameServerAddress(host, defaultServerAddress())) params.delete('host'); else params.set('host', host);" \
    && echo "$content" | sed -n '/^        function applyConnectionFromHost(data) {$/,/^        }$/p' | grep -qxF "            updateHistory();" \
    && echo bound || echo stale)
echo "binary history=${history_host}"

# A handover that carries neither `user` nor `password` clears them, and the server then falls back to
# its default authentication - unless the browser attaches HTTP Basic credentials it cached from an
# earlier login, which the server would honor as the identity of the request. So every query these
# pages send carries `Authorization: never`, which keeps the browser from attaching them.
for page in merges binary
do
    content=$(fetch_page "${page}")
    fetches=$(echo "$content" | grep -cE '\bfetch\(')
    suppressed=$(echo "$content" | grep -cF "'Authorization': 'never'")
    [ "${fetches}" = "${suppressed}" ] && echo "${page} cached_basic_auth=suppressed" || echo "${page} cached_basic_auth=sent"
done
