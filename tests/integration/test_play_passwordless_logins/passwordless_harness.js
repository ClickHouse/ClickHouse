#!/usr/bin/env node
/// Executable regression harness for the `/play` bookkeeping of passwordless logins.
///
/// Runs the REAL helpers extracted from the served `play.html` - the block from
/// `PASSWORDLESS_LOGINS_KEY` up to the autofill detection, which needs no DOM - against a stubbed
/// `localStorage`, and asserts the contracts of `rememberAuthenticationOutcome`:
///
///  - a successful response with an empty password remembers the login as passwordless, and a
///    successful response with a real password forgets it again;
///  - a response carrying the query's own error (a syntax error, `X-ClickHouse-Exception-Code`
///    set) follows a successful authentication, so it updates the entry the same way;
///  - a rejected login (`401` / `403`) never updates the entry, but `ACCESS_DENIED` (also `403`,
///    told apart by `X-ClickHouse-Exception-Code`) follows a successful authentication and does;
///  - an error response that did not come from the server (no `X-ClickHouse-Exception-Code`, as
///    from a proxy) never remembers an empty password, but a real password still forgets it.
///
/// It also runs the functions that offer the login to the browser's password manager
/// (`storeCredentials`, `dropAutofilledStalePassword`) against stubbed connection fields and a
/// stubbed `PasswordCredential`, and asserts that:
///
///  - the login of an empty `user` field is offered under a placeholder name, and nothing is
///    offered (and nothing throws) in a browser without `PasswordCredential`;
///  - the placeholder the password manager fills back is turned into an empty `user` field again,
///    and counts as that login for the bookkeeping above.
///
/// Driven by `test.py` inside the `clickhouse/mysql-js-client` container (node:22-alpine),
/// against the `/play` page served by a real ClickHouse server. Can also be run standalone
/// against a checkout for development: node passwordless_harness.js programs/server/play.html
///
/// Usage: node passwordless_harness.js <path-or-url-of-play.html>
/// Exit code 0 = all scenarios pass; 1 = failure (details on stdout).

'use strict';

const vm = require('vm');
const fs = require('fs');

function extractScript(html) {
    const blocks = [...html.matchAll(/<script[^>]*>([\s\S]*?)<\/script>/g)].map(m => m[1]);
    if (!blocks.length) throw new Error('no <script> block found in play.html');
    return blocks.reduce((a, b) => (a.length >= b.length ? a : b));
}

/// The bookkeeping helpers are laid out together: from `PASSWORDLESS_LOGINS_KEY` up to the autofill
/// detection (`AUTOFILL_SELECTOR`), which is where the DOM begins. A refactor that moves them fails
/// here loudly rather than silently testing nothing.
function loadHelpers(js) {
    const start = js.indexOf('const PASSWORDLESS_LOGINS_KEY');
    const end = js.indexOf('const AUTOFILL_SELECTOR', start);
    if (start < 0 || end < 0) throw new Error('passwordless-login helper markers not found in the page script');
    const storage = new Map();
    const context = {
        URL,
        JSON,
        location: { href: 'http://localhost:8123/play' },
        window: {
            localStorage: {
                getItem: k => (storage.has(k) ? storage.get(k) : null),
                setItem: (k, v) => { storage.set(k, String(v)); },
            },
        },
        /// The real one resolves a user given in the URL userinfo; the scenarios do not use it.
        effectiveConnectionUser: (server_address, user) => user,
    };
    vm.runInNewContext(js.slice(start, end) +
        '\nthis.api = { rememberAuthenticationOutcome, loadPasswordlessLogins, passwordlessLoginKey };',
        context, { filename: 'passwordless_helpers.js' });
    return context.api;
}

/// The source of the function `name` of the page script, declared at the given indentation: its
/// closing brace is the first one at that indentation after its header.
function functionSource(js, name, indent = '') {
    const start = js.indexOf(`\n${indent}function ${name}(`);
    const end = js.indexOf(`\n${indent}}\n`, start);
    if (start < 0 || end < 0) throw new Error(`function ${name} not found in the page script`);
    return js.slice(start, end + indent.length + 3);
}

/// Everything of the page that talks to the browser's password manager, on top of the helpers above:
/// the placeholder of an empty `user` field (from `IMPLICIT_USER_LOGIN` to the `input` listener that
/// resolves it), the autofill detection with `dropAutofilledStalePassword`, and `storeCredentials`.
/// Also the builders of the links to the other pages of the server, which carry the user as well.
/// The three connection fields and the two links are stubs, as are the `:autofill` state of the password field,
/// `navigator.credentials` and `PasswordCredential`, which rejects an empty `id` and an empty
/// password like the real one. `password_credential = false` is a browser without it (Firefox).
function loadPasswordManager(js, { password_credential = true } = {}) {
    const placeholder_start = js.indexOf('const IMPLICIT_USER_LOGIN');
    const placeholder_listener = "user_elem.addEventListener('input', restoreImplicitUser);";
    const placeholder_end = js.indexOf(placeholder_listener, placeholder_start);
    const start = js.indexOf('const PASSWORDLESS_LOGINS_KEY');
    const end = js.indexOf('\n}\n', js.indexOf('\nfunction dropAutofilledStalePassword(', start));
    if (placeholder_start < 0 || placeholder_end < 0 || start < 0 || end < 0) {
        throw new Error('password manager markers not found in the page script');
    }
    const storage = new Map();
    const input_listeners = [];
    const stored = [];
    const context = {
        URL,
        JSON,
        location: { href: 'http://localhost:8123/play' },
        window: {
            localStorage: {
                getItem: k => (storage.has(k) ? storage.get(k) : null),
                setItem: (k, v) => { storage.set(k, String(v)); },
            },
        },
        CSS: { supports: condition => condition === 'selector(:autofill)' },
        url_elem: { value: '' },
        user_elem: {
            value: '',
            addEventListener: (type, listener) => { if (type === 'input') input_listeners.push(listener); },
        },
        password_elem: {
            value: '',
            autofilled: false,
            matches(selector) { return selector === ':autofill' && this.autofilled; },
        },
        navigator: {
            credentials: {
                store: ({ id, password, name }) => { stored.push({ id, password, name }); return Promise.resolve(); },
            },
        },
        docs_icon: {},
        terminalIcon: { setAttribute(name, value) { this[name] = value; }, removeAttribute(name) { delete this[name]; } },
        effectiveConnectionUser: (server_address, user) => user,
    };
    if (password_credential) {
        context.PasswordCredential = function (data) {
            if (!data.id) throw new TypeError("Failed to construct 'PasswordCredential': 'id' must not be empty.");
            if (!data.password) throw new TypeError("Failed to construct 'PasswordCredential': 'password' must not be empty.");
            Object.assign(this, data);
        };
    }
    vm.runInNewContext(
        js.slice(placeholder_start, placeholder_end + placeholder_listener.length) + '\n' +
        js.slice(start, end + 3) +
        functionSource(js, 'storeCredentials') +
        ['updateDocsURL', 'getTerminalURL', 'updateTerminalHref'].map(name => functionSource(js, name, '    ')).join('') +
        '\nthis.api = { IMPLICIT_USER_LOGIN, rememberAuthenticationOutcome, dropAutofilledStalePassword, storeCredentials,' +
        ' updateDocsURL, updateTerminalHref };',
        context, { filename: 'password_manager.js' });
    return {
        ...context.api,
        stored,
        /// What the connection fields hold, as `[user, password]`.
        fields: () => [context.user_elem.value, context.password_elem.value],
        /// Type the connection into the fields, or have the password manager fill it (`autofilled`).
        fill(server_address, user, password, autofilled = false) {
            context.url_elem.value = server_address;
            context.user_elem.value = user;
            context.password_elem.value = password;
            context.password_elem.autofilled = autofilled;
        },
        /// The `input` event of the `user` field.
        input() { input_listeners.forEach(listener => listener({ isTrusted: true })); },
        /// The links to the documentation and to the Web Terminal, as built for a navigation.
        links() {
            context.api.updateDocsURL();
            context.api.updateTerminalHref();
            return [context.docs_icon.href, context.terminalIcon.href];
        },
    };
}

function response(status, exception_code = null) {
    const headers = new Map();
    if (exception_code !== null) headers.set('X-ClickHouse-Exception-Code', String(exception_code));
    return {
        status,
        ok: status >= 200 && status < 300,
        headers: { get: k => (headers.has(k) ? headers.get(k) : null) },
    };
}

let failures = 0;

function check(scenario, what, actual, expected) {
    if (JSON.stringify(actual) === JSON.stringify(expected)) {
        console.log(`PASS [${scenario}] ${what}`);
    } else {
        failures++;
        console.log(`FAIL [${scenario}] ${what} -- actual: ${JSON.stringify(actual)}, expected: ${JSON.stringify(expected)}`);
    }
}

async function main() {
    const src = process.argv[2];
    if (!src) {
        console.error('usage: node passwordless_harness.js <path-or-url-of-play.html>');
        process.exit(2);
    }
    let html;
    if (/^https?:/.test(src)) {
        const resp = await fetch(src);
        if (!resp.ok) throw new Error(`GET ${src} -> HTTP ${resp.status}`);
        html = await resp.text();
    } else {
        html = fs.readFileSync(src, 'utf8');
    }
    const js = extractScript(html);

    const server = 'http://localhost:8123/';
    const user = 'u';

    /// Contract 1: successful responses remember an empty password and forget it on a real one.
    {
        const h = loadHelpers(js);
        const remembered = () => h.loadPasswordlessLogins().has(h.passwordlessLoginKey(server, user));
        h.rememberAuthenticationOutcome(response(200), server, user, '');
        check('success', 'an empty password is remembered', remembered(), true);
        h.rememberAuthenticationOutcome(response(200), server, user, 'secret');
        check('success', 'a real password forgets it', remembered(), false);
    }

    /// Contract 2: the query's own error follows a successful authentication.
    {
        const h = loadHelpers(js);
        const remembered = () => h.loadPasswordlessLogins().has(h.passwordlessLoginKey(server, user));
        h.rememberAuthenticationOutcome(response(400, 62), server, user, '');
        check('query-error', 'a syntax error with an empty password remembers it', remembered(), true);
        h.rememberAuthenticationOutcome(response(404, 60), server, user, 'secret');
        check('query-error', 'an unknown table with a real password forgets it', remembered(), false);
    }

    /// Contract 3: a rejected login never updates the entry.
    {
        const h = loadHelpers(js);
        const remembered = () => h.loadPasswordlessLogins().has(h.passwordlessLoginKey(server, user));
        h.rememberAuthenticationOutcome(response(401, 194), server, user, '');
        check('auth-failure', '401 with an empty password is not remembered', remembered(), false);
        h.rememberAuthenticationOutcome(response(403, 516), server, user, '');
        check('auth-failure', '403 with an empty password is not remembered', remembered(), false);
        h.rememberAuthenticationOutcome(response(200), server, user, '');
        h.rememberAuthenticationOutcome(response(403, 516), server, user, 'wrong');
        check('auth-failure', '403 with a wrong password does not forget it', remembered(), true);
        h.rememberAuthenticationOutcome(response(403), server, user, 'secret');
        check('auth-failure', '403 without the exception code does not forget it', remembered(), true);
    }

    /// Contract 3a: `ACCESS_DENIED` (also `403`) follows a successful authentication.
    {
        const h = loadHelpers(js);
        const remembered = () => h.loadPasswordlessLogins().has(h.passwordlessLoginKey(server, user));
        h.rememberAuthenticationOutcome(response(403, 497), server, user, '');
        check('access-denied', 'ACCESS_DENIED with an empty password remembers it', remembered(), true);
        h.rememberAuthenticationOutcome(response(403, 497), server, user, 'secret');
        check('access-denied', 'ACCESS_DENIED with a real password forgets it', remembered(), false);
    }

    /// Contract 4: an error that did not come from the server proves nothing for an empty password.
    {
        const h = loadHelpers(js);
        const remembered = () => h.loadPasswordlessLogins().has(h.passwordlessLoginKey(server, user));
        h.rememberAuthenticationOutcome(response(502), server, user, '');
        check('proxy-error', 'a proxy error with an empty password is not remembered', remembered(), false);
        h.rememberAuthenticationOutcome(response(200), server, user, '');
        h.rememberAuthenticationOutcome(response(502), server, user, 'secret');
        check('proxy-error', 'a proxy error with a real password still forgets it', remembered(), false);
    }

    /// Contract 5: the login is offered to the password manager under the name of the `user` field,
    /// and under a placeholder when the field is empty. An empty password is not offered.
    {
        const h = loadPasswordManager(js);
        h.fill(server, user, 'secret');
        h.storeCredentials();
        h.fill(server, '', 'secret');
        h.storeCredentials();
        h.fill(server, '', '');
        h.storeCredentials();
        check('store', 'an empty user is offered under a placeholder', h.stored, [
            { id: user, password: 'secret', name: server },
            { id: h.IMPLICIT_USER_LOGIN, password: 'secret', name: server },
        ]);
    }

    /// Contract 5a: a browser without `PasswordCredential` is offered nothing, without an exception.
    {
        const h = loadPasswordManager(js, { password_credential: false });
        h.fill(server, '', 'secret');
        h.storeCredentials();
        check('store', 'nothing is offered without PasswordCredential', h.stored, []);
    }

    /// Contract 6: the placeholder the password manager fills back is an empty `user` field again -
    /// on the `input` event of the field, and (autofill does not always raise it) wherever the user
    /// leaves the page: at every point that builds a request, all of which call
    /// `dropAutofilledStalePassword` first, and in the links to the other pages of the server.
    {
        const h = loadPasswordManager(js);
        h.fill(server, h.IMPLICIT_USER_LOGIN, 'secret', true);
        h.input();
        check('refill', 'the input event empties the placeholder', h.fields(), ['', 'secret']);
        h.fill(server, h.IMPLICIT_USER_LOGIN, 'secret', true);
        h.storeCredentials();
        check('refill', 'a request empties the placeholder', h.fields(), ['', 'secret']);
        check('refill', 'and the login is offered under it again', h.stored,
            [{ id: h.IMPLICIT_USER_LOGIN, password: 'secret', name: server }]);
        h.fill(server, h.IMPLICIT_USER_LOGIN, 'secret', true);
        check('refill', 'the links do not carry the placeholder', h.links(),
            [server + 'docs', server + 'webterminal']);
        check('refill', 'and building them empties it', h.fields(), ['', 'secret']);
        h.fill(server, user, 'secret', true);
        h.input();
        h.dropAutofilledStalePassword();
        check('refill', 'another user is left alone', h.fields(), [user, 'secret']);
        check('refill', 'and is carried by the links', h.links(),
            [server + 'docs?user=' + user, server + 'webterminal?user=' + user]);
    }

    /// Contract 7: the refilled placeholder is the login of the empty `user` field for the
    /// passwordless bookkeeping too, so its stale autofilled password is dropped.
    {
        const h = loadPasswordManager(js);
        h.rememberAuthenticationOutcome(response(200), server, '', '');
        h.fill(server, h.IMPLICIT_USER_LOGIN, 'stale', true);
        check('refill-stale', 'the stale password is reported as dropped', h.dropAutofilledStalePassword(), true);
        check('refill-stale', 'both fields are empty', h.fields(), ['', '']);
        h.storeCredentials();
        check('refill-stale', 'and nothing is offered', h.stored, []);
    }

    if (failures) {
        console.log(`${failures} check(s) failed`);
        process.exit(1);
    }
    console.log('All scenarios passed');
}

main().catch(e => {
    console.log(`FAIL harness error: ${e.stack || e}`);
    process.exit(1);
});
