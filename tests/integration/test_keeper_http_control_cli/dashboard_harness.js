// Exercise the script embedded in Keeper. Resolve HTTP responses explicitly so
// interleaving a command and a pending completion is deterministic.
const assert = require("node:assert/strict");
const vm = require("node:vm");
const { setImmediate: tick } = require("node:timers/promises");

async function main() {
    const url = process.argv[2];
    const response = await fetch(url);
    assert.equal(response.status, 200);
    const html = await response.text();
    const start = html.indexOf("function ansiToHtml(");
    const end = html.indexOf("function loadContent()", start);
    assert.ok(start >= 0 && end > start);

    const events = {};
    const input = {
        value: "", disabled: false, focus() {},
        addEventListener(name, listener) { events[name] = listener; },
        setSelectionRange(start, end) { this.selectionStart = start; this.selectionEnd = end; },
    };
    const output = {
        innerHTML: "",
        insertAdjacentHTML(_, text) { this.innerHTML += text; },
        get textContent() { return this.innerHTML; },
    };
    const buttons = [{}, {}];
    const elements = {
        "#command": input, "#command-output": output, "#command-cwd": {},
        "#command-scrolling-container": { addEventListener() {} },
        ".command-prompt": { classList: { toggle() {} } },
    };
    const document = {
        querySelector: selector => elements[selector],
        querySelectorAll: selector => selector === "#quick-commands button" ? buttons : [],
        getElementById: id => elements["#" + id],
        createElement: () => ({ get innerHTML() { return this.textContent; } }),
    };
    const requests = [];
    const context = vm.createContext({
        document, window: { location: url }, URL, URLSearchParams, TextEncoder, TextDecoder, AbortController, console,
        fetch: url => new Promise((resolve, reject) => requests.push({
            params: Object.fromEntries(new URL(url).searchParams),
            reply: data => resolve({ ok: true, json: async () => data }),
            reject,
        })),
    });
    vm.runInContext(html.slice(start, end), context);
    context.setupCommandLine();
    function type(text, caret = text.length, end = caret) {
        input.value = text;
        input.setSelectionRange(caret, end);
        events.input();
    }
    function press(key) {
        events.keydown({ key, code: key, preventDefault() {} });
    }

    type("cd /alpha");
    press("Enter");
    assert.ok(input.disabled && buttons.every(button => button.disabled));
    await context.executeCommand("ruok");
    await context.executeCommand("cd /beta");
    assert.equal(requests.length, 1);
    requests[0].reply({ cwd: "/alpha", result: "" });
    await tick();
    assert.ok(!input.disabled && buttons.every(button => !button.disabled));
    const next = context.executeCommand("get child");
    assert.equal(requests[1].params.cwd, "/alpha");
    requests[1].reject(new Error("connection lost"));
    await next;
    assert.ok(!input.disabled && buttons.every(button => !button.disabled));

    async function complete(text, matches, expected, caret, end) {
        type(text, caret, end);
        const task = context.handleTabCompletion(input);
        const { params, reply } = requests.at(-1);
        assert.equal(params.complete, text.slice(0, input.selectionStart));
        assert.equal(params.complete_limit, "1000");
        const head = params.complete.slice(0, params.complete.lastIndexOf(" ") + 1);
        reply({ completions: matches, replace_start: Buffer.byteLength(head) });
        await task;
        assert.equal(input.value, expected);
    }

    await complete("get '/foo' watch", ["'/foobar'"], "get '/foobar' watch", 9);
    assert.equal(input.selectionStart, "get '/foobar'".length);
    await complete('set "/foo" value', ['"/foobar"'], 'set "/foobar" value', 9);
    await complete("get /foo", ["/foo"], "get /foo", 7);
    await complete("get '/foo'", ["'/foobar/"], "get '/foobar/'", 9);
    await complete("get '/foo'", ["'/foo\\'x'", "'/foo\\'y'"], "get '/foo\\''", 9);
    await complete("set /foXYZ value", ["/foo"], "set /foo value", 7, 10);
    await complete("create '已有' /fo", ["/foo"], "create '已有' /foo");
    await complete("ls '/", ["'/😀one'", "'/😁two'"], "ls '/");

    type("ls /");
    const preview = { completions: [], completion_count: 1001, common_prefix: "/part", replace_start: 3 };
    press("Tab");
    requests.at(-1).reply(preview);
    await tick();
    assert.equal(input.value, "ls /part");
    assert.match(output.textContent, /Display all 1001/);
    const before = requests.length;
    press("n");
    assert.equal(requests.length, before);

    type("ls /");
    press("Tab");
    requests.at(-1).reply(preview);
    await tick();
    press("y");
    assert.deepEqual(requests.at(-1).params, { complete: "ls /", cwd: "/alpha" });
    requests.at(-1).reply({ completions: ["/part1", "/part2"] });
    await tick();
    assert.match(output.textContent, /part1|part<\/span>1/);

    type("ls /");
    press("Tab");
    requests.at(-1).reply(preview);
    await tick();
    events.keydown({ key: "l", code: "KeyL", ctrlKey: true, preventDefault() {} });
    assert.equal(output.textContent, "");
    const afterClear = requests.length;
    press("y");
    assert.equal(requests.length, afterClear);

    type("");
    press("Tab");
    const stale = requests.at(-1);
    const quick = context.executeCommand("ruok");
    stale.reply({ completions: ["create"], replace_start: 0 });
    requests.at(-1).reply({ result: "imok" });
    await quick;
    assert.equal(input.value, "");
    console.log("Dashboard CLI checks passed");
}

main().catch(error => { console.error(error); process.exitCode = 1; });
