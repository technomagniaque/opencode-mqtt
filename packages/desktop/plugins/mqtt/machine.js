// What this window knows about the listener. `step` takes an event and returns the commands to
// run; each comes back as `finished` with its attempt, so an answer nobody waits for is dropped.
//
// status, check, file: { tag: "idle" } | { tag: "reading", attempt, last } | { tag: "known", last }
// change: { tag: "idle" } | { tag: "asking", kind } | { tag: "running", kind, attempt }
//         | { tag: "done", kind, result }

const parse = require("./parse.js");

const machine = {};

// Every command the plugin runs. Seconds.
const JOBS = Object.freeze({
    status: { args: ["mqtt", "status", "--json"], timeout: 15 },
    check: { args: ["mqtt", "check"], timeout: 30 },
    file: { args: ["debug", "paths", "config"], timeout: 15 },
    start: { args: ["mqtt", "install"], timeout: 60 },
    stop: { args: ["mqtt", "uninstall"], timeout: 60 },
});

const READ = { status: parse.status, check: parse.check, file: parse.file };

machine.create = function () {
    return {
        issued: 0,
        status: { tag: "idle" },
        check: { tag: "idle" },
        file: { tag: "idle" },
        change: { tag: "idle" },
    };
};

function exec(s, job) {
    s.issued += 1;
    return { job, attempt: s.issued, args: JOBS[job].args, timeout: JOBS[job].timeout };
}

function read(s, job) {
    const now = s[job];
    if (now.tag === "reading") {
        return [];
    }
    const effect = exec(s, job);
    s[job] = { tag: "reading", attempt: effect.attempt, last: now.tag === "known" ? now.last : null };
    return [effect];
}

machine.step = function (s, e) {
    if (e.type === "read") {
        return read(s, e.job);
    }
    if (e.type === "asked") {
        if (s.change.tag !== "running") {
            s.change = { tag: "asking", kind: e.kind };
        }
        return [];
    }
    if (e.type === "cancelled") {
        if (s.change.tag === "asking") {
            s.change = { tag: "idle" };
        }
        return [];
    }
    if (e.type === "confirmed") {
        if (s.change.tag !== "asking") {
            return [];
        }
        const kind = s.change.kind;
        const effect = exec(s, kind);
        s.change = { tag: "running", kind, attempt: effect.attempt };
        return [effect];
    }
    // `finished`
    if (e.job === "start" || e.job === "stop") {
        if (s.change.tag !== "running" || s.change.attempt !== e.attempt) {
            return [];
        }
        s.change = { tag: "done", kind: s.change.kind, result: parse.change(e.out) };
        // A reading that began before the change would show the state from before it.
        s.status = { tag: "idle" };
        return read(s, "status");
    }
    if (s[e.job].tag === "reading" && s[e.job].attempt === e.attempt) {
        s[e.job] = { tag: "known", last: READ[e.job](e.out) };
    }
    return [];
};

module.exports = machine;
