// Reads what `opencode mqtt` prints. Everything in it is text from elsewhere: names of threads and
// titles come from the bus. It is only ever drawn as plain text, on one line, cut short.

const parse = {};

const MAX_TEXT = 300;
// Control characters, and the marks that change the reading order of the text around them.
const UNSAFE = /[\u0000-\u001f\u007f-\u009f\u061c\u200e\u200f\u2028-\u202e\u2066-\u2069]+/g;
const STATES = ["idle", "running", "waiting", "held"];

function text(value) {
    if (typeof value !== "string") {
        return "";
    }
    const line = value.slice(0, MAX_TEXT * 4).replace(UNSAFE, " ").trim();
    return line.length > MAX_TEXT ? `${line.slice(0, MAX_TEXT)}…` : line;
}
parse.text = text;

function record(value) {
    return value !== null && typeof value === "object" && !Array.isArray(value) ? value : {};
}

function records(value) {
    return Array.isArray(value)
        ? value.filter((item) => item !== null && typeof item === "object" && !Array.isArray(item))
        : [];
}

function count(value) {
    return typeof value === "number" && Number.isFinite(value) && value >= 0 ? Math.floor(value) : 0;
}

function moment(value) {
    const ms = typeof value === "string" ? Date.parse(value) : NaN;
    return Number.isFinite(ms) ? ms : null;
}

// A Session's id as it goes to `Tabs.Open`; null for anything that does not look like one.
function session(value) {
    return typeof value === "string" && /^ses_[A-Za-z0-9]{1,64}$/.test(value) ? value : null;
}

function job(value) {
    const thread = text(value.thread);
    return {
        thread,
        // Only a name shown exactly as it is can be released: the person confirms what they read.
        exact: thread !== "" && thread === value.thread,
        title: text(value.title),
        owner: text(value.owner),
        session: session(value.session),
        writes: value.mode === "auto",
        turns: count(value.turns),
        maxTurns: count(value.maxTurns),
        state: STATES.includes(value.state) ? value.state : "unknown",
        since: moment(value.since),
        relays: Array.isArray(value.relays) ? value.relays.length : 0,
        reason: text(value.reason),
    };
}

// `opencode mqtt status --json`. It exits with 1, and still prints the state, when nothing listens.
parse.status = function (out) {
    if (out.error) {
        return { kind: "missing" };
    }
    if (out.timedOut) {
        return { kind: "timeout" };
    }
    let data;
    try {
        data = JSON.parse(out.stdout);
    } catch {
        return { kind: out.ok ? "invalid" : "failed" };
    }
    if (data === null || typeof data !== "object" || typeof data.v !== "number") {
        return { kind: "invalid" };
    }
    if (data.v !== 1) {
        return { kind: "newer" };
    }
    const roles = record(data.roles);
    const bus = record(data.bus);
    const server = record(data.server);
    return {
        kind: out.ok ? "running" : "stopped",
        version: text(data.version),
        address: text(data.address),
        controller: roles.controller === true,
        zoneMaster: roles.zoneMaster === true,
        canRelease: Array.isArray(data.can) && data.can.includes("release"),
        connected: bus.connected === true,
        since: moment(bus.since),
        outbox: count(bus.outbox),
        delayed: count(bus.delayed),
        reachable: server.reachable === true,
        serverVersion: text(server.version),
        jobs: records(data.jobs).map(job),
        pending: records(data.pending).map((item) => ({
            thread: text(item.thread),
            reason: text(item.reason),
        })),
    };
};

function texts(value) {
    return Array.isArray(value) ? value.map(text).filter(Boolean).slice(0, 200) : [];
}

function file(value) {
    const { path, exists } = record(value);
    return { path: typeof path === "string" && text(path) === path ? path : "", exists: exists === true };
}

// `opencode mqtt settings --json`. It exits with 1, and still tells where the files are, when they are wrong.
parse.settings = function (out) {
    if (out.error) {
        return { kind: "missing" };
    }
    if (out.timedOut) {
        return { kind: "timeout" };
    }
    let data;
    try {
        data = JSON.parse(out.stdout);
    } catch {
        return { kind: out.ok ? "invalid" : "failed" };
    }
    if (data === null || typeof data !== "object" || typeof data.v !== "number") {
        return { kind: "invalid" };
    }
    if (data.v !== 1) {
        return { kind: "newer" };
    }
    const files = record(data.files);
    const settings = record(data.settings);
    if (!file(files.user).path) {
        return { kind: "invalid" };
    }
    return {
        kind: "known",
        user: file(files.user),
        system: file(files.system),
        rolesBySystem: files.roles === "system",
        error: text(data.error),
        directory: text(settings.directory),
        directories: texts(settings.directories),
        external: texts(record(settings.write).externalDirectories),
        model: text(settings.model),
        models: texts(settings.models),
        coordinators: texts(settings.coordinators),
        peers: texts(settings.peers),
    };
};

function lines(value) {
    return (typeof value === "string" ? value : "").split(/\r?\n/).map(text).filter(Boolean).slice(0, 50);
}

const FACTS = ["address", "coordinators", "peers", "roles", "listener", "server version"];

// `opencode mqtt check`: `name: value` lines, warnings, and errors on stderr.
parse.check = function (out) {
    if (out.error) {
        return { kind: "missing" };
    }
    if (out.timedOut) {
        return { kind: "timeout" };
    }
    const facts = [];
    const warnings = [];
    for (const line of lines(out.stdout)) {
        const at = line.indexOf(": ");
        const name = line.slice(0, at);
        if (name === "warning") {
            warnings.push(line.slice(at + 2));
        } else if (FACTS.includes(name)) {
            facts.push({ name, value: line.slice(at + 2) });
        }
    }
    const errors = lines(out.stderr)
        .filter((line) => line.startsWith("error: "))
        .map((line) => line.slice("error: ".length));
    if (!facts.some((fact) => fact.name === "listener")) {
        return { kind: "failed" };
    }
    return { kind: "done", ok: out.ok && errors.length === 0, facts, warnings, errors };
};

// `opencode mqtt install`, `uninstall` and `release`.
parse.change = function (out) {
    if (out.error) {
        return { kind: "missing", lines: [] };
    }
    if (out.timedOut) {
        return { kind: "timeout", lines: [] };
    }
    return { kind: out.ok ? "done" : "refused", lines: [...lines(out.stdout), ...lines(out.stderr)] };
};

// `opencode debug paths config`: the settings file in it, or null.
parse.file = function (out) {
    const folder = out.ok && typeof out.stdout === "string" ? out.stdout.trim() : "";
    return /^(\/|[A-Za-z]:\\)/.test(folder) && text(folder) === folder
        ? `${folder}${folder.startsWith("/") ? "/" : "\\"}mqtt.json`
        : null;
};

module.exports = parse;
