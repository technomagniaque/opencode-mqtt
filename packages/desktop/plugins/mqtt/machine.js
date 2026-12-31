// What this window knows about the listener. `step` takes an event and returns the commands to
// run; each comes back as `finished` with its attempt, so an answer nobody waits for is dropped.
//
// status, check, file, settings: { tag: "idle" } | { tag: "reading", attempt, last } | { tag: "known", last }
// change: { tag: "idle" } | { tag: "asking", kind, target } | { tag: "running", kind, target, attempt }
//         | { tag: "done", kind, target, result }
// target: the job whose thread is released, as it was when the person was asked; else null

const parse = require("./parse.js");

const machine = {};

// Every command the plugin runs. Seconds.
const JOBS = Object.freeze({
    status: { args: ["mqtt", "status", "--json"], timeout: 15 },
    check: { args: ["mqtt", "check"], timeout: 30 },
    file: { args: ["debug", "paths", "config"], timeout: 15 },
    settings: { args: ["mqtt", "settings", "--json"], timeout: 15 },
    start: { args: ["mqtt", "install"], timeout: 60 },
    stop: { args: ["mqtt", "uninstall"], timeout: 60 },
    // The thread follows. `--yes`: the person confirms in this window.
    release: { args: ["mqtt", "release", "--yes", "--"], timeout: 15 },
});

const READ = { status: parse.status, check: parse.check, file: parse.file, settings: parse.settings };

machine.create = function () {
    return {
        issued: 0,
        status: { tag: "idle" },
        check: { tag: "idle" },
        file: { tag: "idle" },
        settings: { tag: "idle" },
        change: { tag: "idle" },
    };
};

function exec(s, job, last = []) {
    s.issued += 1;
    return { job, attempt: s.issued, args: JOBS[job].args.concat(last), timeout: JOBS[job].timeout };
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
            s.change = { tag: "asking", kind: e.kind, target: e.target || null };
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
        const { kind, target } = s.change;
        const effect = exec(s, kind, target ? [target.thread] : []);
        s.change = { tag: "running", kind, target, attempt: effect.attempt };
        return [effect];
    }
    // `finished`
    if (e.job === "start" || e.job === "stop" || e.job === "release") {
        if (s.change.tag !== "running" || s.change.attempt !== e.attempt) {
            return [];
        }
        s.change = { tag: "done", kind: s.change.kind, target: s.change.target, result: parse.change(e.out) };
        // A reading that began before the change would show the state from before it.
        s.status = { tag: "idle" };
        return read(s, "status");
    }
    if (s[e.job].tag === "reading" && s[e.job].attempt === e.attempt) {
        s[e.job] = { tag: "known", last: READ[e.job](e.out) };
        // A command line from before `mqtt settings`: what the other commands tell is shown instead.
        if (e.job === "settings" && ["failed", "invalid"].includes(s.settings.last.kind)) {
            return [...(s.file.tag === "idle" ? read(s, "file") : []), ...(s.check.tag === "idle" ? read(s, "check") : [])];
        }
    }
    return [];
};

module.exports = machine;
