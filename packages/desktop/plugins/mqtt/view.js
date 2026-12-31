// What the MQTT dialogs, panels and settings pages draw. Text from the bus goes through
// `ui.text` and `ui.badge` only, already on one line (`parse.js`), never through markdown.

const ui = require("@opencode/ui");

const view = {};

const LINE = Object.freeze({ size: 13, lineHeight: 20, wrap: true });
const HINT = Object.freeze({ size: 13, lineHeight: 20, wrap: true, color: "text-weak" });
const CARD = Object.freeze({
    w: "full",
    pad: 12,
    gap: 6,
    radius: 8,
    fill: "surface-1",
    border: "border-weak",
    borderWidth: 1,
});
const TONES = Object.freeze({ idle: "neutral", running: "success", waiting: "warning", held: "danger", unknown: "neutral" });
const FAILURES = Object.freeze(["missing", "timeout", "failed", "invalid", "newer"]);

function hint(words) {
    return ui.text(words, HINT);
}

function notice(title, detail, tone) {
    return ui.col({ ...CARD, fill: `status-${tone}-bg`, border: `status-${tone}`, role: tone === "danger" ? "alert" : undefined }, [
        ui.text(title, { ...LINE, weight: "medium", color: "text-strong" }),
        detail ? ui.text(detail, LINE) : null,
    ]);
}

// A name and its value, side by side.
function fact(name, value, tone) {
    return ui.row({ w: "full", gap: 12, py: 5, align: "start" }, [
        ui.text(name, { ...HINT, w: 170 }),
        ui.text(value, { ...LINE, grow: 1, shrink: true, minW: 0, selectable: true, color: tone || "text-strong" }),
    ]);
}

function reasonText(env, reason) {
    const key = `reason.${reason}`;
    return env.I18n.Has(key) ? env.I18n.T(key) : reason;
}

function date(env, ms) {
    return env.I18n.Date(ms, "monthDayTime");
}

function loading(env) {
    return ui.row({ gap: 8, align: "center" }, [ui.loader({}), hint(env.I18n.T("loading"))]);
}

// The state to draw, or what to say in its place.
function known(env, draw) {
    const last = env.state.status.last;
    if (!last) {
        return [loading(env)];
    }
    if (FAILURES.includes(last.kind)) {
        return [notice(env.I18n.T(`failure.${last.kind}`), env.I18n.T(`failure.${last.kind}.detail`), "danger")];
    }
    return draw(last);
}

// Jobs and waiting orders come from the listener: without one there is nothing to list.
function listening(env, draw) {
    return known(env, (last) =>
        last.kind === "stopped" ? [notice(env.I18n.T("status.stopped"), env.I18n.T("status.listUnknown"), "warning")] : draw(last)
    );
}

function statusSection(env) {
    const { I18n, state } = env;
    const children = [];
    if (state.change.tag === "done" && state.change.kind !== "release" && state.change.result.kind !== "done") {
        children.push(changeResult(env, state.change));
    }
    return children.concat(
        known(env, (last) => {
            const running = last.kind === "running";
            const rows = [
                fact(I18n.T("status.listener"), I18n.T(running ? "status.running" : "status.stopped"), running ? "status-success" : "status-warning"),
            ];
            if (running) {
                const bus = last.connected ? I18n.T("status.connected") : I18n.T("status.disconnected");
                rows.push(fact(I18n.T("status.bus"), bus, last.connected ? "status-success" : "status-danger"));
                if (last.connected && last.since !== null) {
                    rows.push(fact(I18n.T("status.since"), date(env, last.since)));
                }
                if (last.outbox > 0) {
                    rows.push(fact(I18n.T("status.outbox"), I18n.T("status.outboxCount", { waiting: last.outbox, delayed: last.delayed })));
                }
            }
            rows.push(fact(I18n.T("status.address"), last.address || I18n.T("status.noAddress")));
            rows.push(fact(I18n.T("status.roles"), roles(env, last)));
            if (running) {
                const server = last.reachable
                    ? I18n.T("status.reachable", { version: last.serverVersion })
                    : I18n.T("status.unreachable");
                rows.push(fact(I18n.T("status.server"), server, last.reachable ? undefined : "status-danger"));
                rows.push(fact(I18n.T("jobs.title"), I18n.Number(last.jobs.length)));
                rows.push(fact(I18n.T("pending.title"), I18n.Number(last.pending.length)));
            }
            rows.push(fact(I18n.T("status.version"), last.version));
            const parts = [ui.col(CARD, rows)];
            if (!running) {
                parts.push(hint(I18n.T(last.address ? "status.howToStart" : "status.noSettings")));
            }
            parts.push(
                ui.row({ gap: 8 }, [
                    ui.button({
                        key: running ? "mqtt-stop" : "mqtt-start",
                        text: I18n.T(running ? "stop.action" : "start.action"),
                        variant: "neutral",
                        disabled: state.change.tag === "running",
                        onPress: () => env.ask(running ? "stop" : "start"),
                    }),
                ])
            );
            return parts;
        })
    );
}

function roles(env, last) {
    const names = [env.I18n.T("role.agent")];
    if (last.controller) {
        names.push(env.I18n.T("role.controller"));
    }
    if (last.zoneMaster) {
        names.push(env.I18n.T("role.zoneMaster"));
    }
    return names.join(", ");
}

function list(name, count, version, height, row) {
    return ui.virtualList({
        key: `mqtt-${name}`,
        w: "full",
        count,
        estimatedRowHeight: height,
        version,
        gap: 8,
        scrollY: false,
        rowKey: (index) => `${name}-${index}`,
        renderRow: row,
    });
}

function jobRow(env, job, index, canRelease) {
    const { I18n } = env;
    const details = [
        I18n.T("jobs.turns", { turns: job.turns, max: job.maxTurns }),
        I18n.T("jobs.relays", { count: job.relays }),
        I18n.T(job.writes ? "jobs.writes" : "jobs.readOnly"),
    ];
    if (job.since !== null) {
        details.push(I18n.T("jobs.since", { date: date(env, job.since) }));
    }
    details.push(job.owner ? I18n.T("jobs.owner", { owner: job.owner }) : I18n.T("jobs.noOwner"));
    const releasable = canRelease && job.exact && job.owner !== "" && (job.state === "idle" || job.state === "held");
    return ui.row({ ...CARD, gap: 12, align: "center" }, [
        ui.col({ grow: 1, shrink: true, minW: 0, gap: 4 }, [
            ui.text(job.title || job.thread, { ...LINE, weight: "medium", color: "text-strong", maxLines: 2 }),
            job.title ? ui.text(job.thread, { ...HINT, mono: true, size: 12, maxLines: 2, selectable: true }) : null,
            hint(details.join(" · ")),
            job.reason ? ui.text(reasonText(env, job.reason), { ...LINE, color: "status-warning" }) : null,
        ]),
        ui.badge({ text: I18n.T(`jobs.state.${job.state}`), variant: TONES[job.state], standard: true }),
        releasable
            ? ui.button({
                  key: `mqtt-release-${index}`,
                  text: I18n.T("release.action"),
                  size: "small",
                  variant: "ghost",
                  onPress: () => env.ask("release", { thread: job.thread, owner: job.owner }),
              })
            : null,
        job.session !== null
            ? ui.button({
                  key: `mqtt-session-${index}`,
                  text: I18n.T("jobs.open"),
                  size: "small",
                  onPress: () => env.openSession(job.session),
              })
            : null,
    ]);
}

function jobsSection(env) {
    return listening(env, (last) =>
        last.jobs.length === 0
            ? [hint(env.I18n.T("jobs.none"))]
            : [list("jobs", last.jobs.length, env.version(), 92, (index) => jobRow(env, last.jobs[index], index, last.canRelease))]
    );
}

function pendingSection(env) {
    const { I18n } = env;
    return listening(env, (last) =>
        last.pending.length === 0
            ? [hint(I18n.T("pending.none"))]
            : [
                  hint(I18n.T("pending.explain")),
                  list("pending", last.pending.length, env.version(), 66, (index) =>
                      ui.col(CARD, [
                          ui.text(last.pending[index].thread, { ...LINE, mono: true, maxLines: 2, selectable: true, color: "text-strong" }),
                          hint(reasonText(env, last.pending[index].reason)),
                      ])
                  ),
              ]
    );
}

function checkFailure(env, last) {
    return notice(env.I18n.T(`failure.${last.kind}`), env.I18n.T(`failure.${last.kind}.detail`), "danger");
}

// The two values the check writes for programs: "stopped" and "agent=true controller=false …".
function checkValue(env, item) {
    if (item.name === "listener" && (item.value === "running" || item.value === "stopped")) {
        return env.I18n.T(`status.${item.value}`);
    }
    if (item.name === "roles" && item.value.includes("=")) {
        const on = (role) => item.value.split(" ").includes(`${role}=true`);
        return roles(env, { controller: on("controller"), zoneMaster: on("zoneMaster") });
    }
    return item.value;
}

function checkSection(env) {
    const { I18n, state } = env;
    const last = state.check.last;
    const reading = state.check.tag === "reading";
    const parts = [hint(I18n.T("check.explain"))];
    if (!last) {
        parts.push(loading(env));
    } else if (last.kind !== "done") {
        parts.push(checkFailure(env, last));
    } else {
        for (const error of last.errors) {
            parts.push(notice(I18n.T("check.error"), error, "danger"));
        }
        for (const warning of last.warnings) {
            parts.push(notice(I18n.T("check.warning"), warning, "warning"));
        }
        if (last.ok) {
            parts.push(notice(I18n.T(last.warnings.length > 0 ? "check.okWithWarnings" : "check.ok"), null, "success"));
        } else if (last.errors.length === 0) {
            parts.push(checkFailure(env, { kind: "failed" }));
        }
        parts.push(ui.col(CARD, last.facts.map((item) => fact(I18n.T(`check.fact.${item.name.replace(" ", "-")}`), checkValue(env, item)))));
    }
    parts.push(
        ui.row({}, [ui.button({ key: "mqtt-check-again", text: I18n.T("check.again"), disabled: reading, onPress: () => env.again() })])
    );
    return parts;
}

function factValue(check, name) {
    const found = check && check.kind === "done" ? check.facts.find((item) => item.name === name) : null;
    return found ? found.value : null;
}

function revealButton(env, file) {
    return ui.row({}, [ui.button({ key: "mqtt-reveal", text: env.I18n.T("settings.reveal"), icon: "folder", onPress: () => env.reveal(file) })]);
}

function settingsSection(env) {
    const { I18n, state } = env;
    const last = state.settings.last;
    if (!last) {
        return [loading(env)];
    }
    if (last.kind === "failed" || last.kind === "invalid") {
        return olderSettings(env);
    }
    if (last.kind !== "known") {
        return [checkFailure(env, last)];
    }
    const names = (values) => values.join("\n") || I18n.T("settings.none");
    const place = (file) => (file.exists ? file.path : I18n.T("settings.absent", { file: file.path }));
    const parts = [];
    if (last.error) {
        parts.push(notice(I18n.T("settings.wrong"), last.error, "danger"));
    } else {
        parts.push(
            ui.col(CARD, [
                fact(I18n.T("settings.directory"), last.directory),
                fact(I18n.T("settings.directories"), names(last.directories)),
                fact(I18n.T("settings.external"), names(last.external)),
                fact(I18n.T("settings.model"), last.model),
                fact(I18n.T("settings.models"), names(last.models)),
                fact(I18n.T("settings.coordinators"), names(last.coordinators)),
                fact(I18n.T("settings.peers"), names(last.peers)),
            ])
        );
    }
    parts.push(
        ui.col(CARD, [fact(I18n.T("settings.file"), place(last.user)), fact(I18n.T("settings.systemFile"), place(last.system))]),
        hint(I18n.T(last.rolesBySystem ? "settings.bySystem" : "settings.byUser")),
        hint(I18n.T("settings.restart"))
    );
    if (last.user.exists && last.user.path) {
        parts.push(revealButton(env, last.user.path));
    }
    return parts;
}

// With a command line that has no `mqtt settings`.
function olderSettings(env) {
    const { I18n, state } = env;
    const status = state.status.last;
    const file = state.file.last;
    const unknown = I18n.T("settings.unknown");
    const isState = status && !FAILURES.includes(status.kind);
    const parts = [
        ui.col(CARD, [
            fact(I18n.T("status.address"), (isState && status.address) || unknown),
            fact(I18n.T("status.roles"), isState ? roles(env, status) : unknown),
            fact(I18n.T("settings.coordinators"), factValue(state.check.last, "coordinators") || unknown),
            fact(I18n.T("settings.peers"), factValue(state.check.last, "peers") || unknown),
            fact(I18n.T("settings.file"), file || unknown),
        ]),
        hint(I18n.T("settings.inFile")),
        hint(I18n.T("settings.protected")),
    ];
    if (file) {
        parts.push(revealButton(env, file));
    }
    return parts;
}

const DRAW = {
    status: statusSection,
    jobs: jobsSection,
    pending: pendingSection,
    check: checkSection,
    settings: settingsSection,
};

// A dialog brings its own header and scrolls its content; Settings already does both.
function page(env, frame, id, top, children) {
    const body = ui.col({ w: "full", gap: 12, px: frame === "page" ? 0 : 16, pb: 16 }, children);
    if (frame === "page") {
        return ui.col({ key: `mqtt-${id}-page`, w: "full", gap: 16 }, [top, body]);
    }
    return ui.col({ w: "full", h: "full", gap: 12, pt: frame === "panel" ? 12 : 0 }, [
        frame === "dialog" ? ui.dialogHeader({ title: env.I18n.T(`${id}.title`), description: env.I18n.T(`${id}.description`) }) : null,
        top,
        ui.col({ key: `mqtt-${id}-scroll`, w: "full", grow: 1, shrink: true, minH: 0, scrollY: true }, [body]),
    ]);
}

view.main = function (env, frame) {
    const { I18n, state } = env;
    const last = state.status.last;
    const counts = last && last.kind === "running" ? { jobs: last.jobs.length, pending: last.pending.length } : {};
    const tabs = ui.row({ w: "full", px: frame === "page" ? 0 : 16, scrollX: true }, [
        ui.tabs({
            key: "mqtt-tabs",
            value: env.section(),
            size: "small",
            items: Object.keys(DRAW).map((id) => ({
                id,
                label: I18n.T(`${id}.title`),
                badge: counts[id] ? I18n.Number(counts[id]) : undefined,
            })),
            onChange: (event) => env.go(event.value),
        }),
    ]);
    return page(env, frame, "mqtt", tabs, DRAW[env.section()](env));
};

view.zone = function (env, frame) {
    const { I18n } = env;
    const children = known(env, (last) =>
        last.zoneMaster
            ? [
                  notice(I18n.T("zone.notYet"), null, "info"),
                  hint(I18n.T("zone.missing.key")),
                  hint(I18n.T("zone.missing.state")),
                  hint(I18n.T("zone.signing")),
              ]
            : [notice(I18n.T("zone.off"), I18n.T("zone.howTo"), "info"), hint(I18n.T("zone.notYet"))]
    );
    return page(env, frame, "zone", null, children);
};

function changeResult(env, change) {
    const { I18n } = env;
    const kind = change.result.kind;
    const said = change.result.lines.join("\n");
    if (kind === "done") {
        return notice(I18n.T(`${change.kind}.done`), said, "success");
    }
    if (kind === "refused") {
        return notice(I18n.T(`${change.kind}.refused`), said, "danger");
    }
    return notice(I18n.T(`failure.${kind}`), I18n.T(kind === "timeout" ? "confirm.unknown" : `failure.${kind}.detail`), "danger");
}

// Stopping the listener leaves the turns to the OpenCode server: they go on without it.
function runningJobs(env) {
    const { status } = env.state;
    if (status.tag === "reading" && !status.last) {
        return loading(env);
    }
    const last = status.last;
    if (!last || FAILURES.includes(last.kind)) {
        return notice(env.I18n.T("stop.jobsUnknown"), env.I18n.T("stop.jobsDetail"), "warning");
    }
    const count = last.kind === "running" ? last.jobs.filter((job) => job.state === "running").length : 0;
    return count > 0 ? notice(env.I18n.T("stop.jobs", { count }), env.I18n.T("stop.jobsDetail"), "warning") : null;
}

const POINTS = Object.freeze({
    start: ["service", "orders", "logout"],
    stop: ["service", "orders", "kept"],
    release: ["next", "kept"],
});

view.confirm = function (env) {
    const { I18n, state } = env;
    const change = state.change;
    if (change.tag === "idle") {
        return null;
    }
    const title = ui.dialogHeader({ title: I18n.T(`${change.kind}.confirm`) });
    if (change.tag === "done") {
        return ui.col({ w: "full", gap: 16, pb: 16 }, [
            title,
            ui.col({ w: "full", px: 16 }, [changeResult(env, change)]),
            ui.row({ w: "full", px: 16, justify: "end" }, [
                ui.button({ key: "mqtt-close", text: I18n.T("close"), variant: "contrast", onPress: () => env.close() }),
            ]),
        ]);
    }
    const running = change.tag === "running";
    const body = POINTS[change.kind].map((point) => ui.text(I18n.T(`${change.kind}.${point}`), LINE));
    if (change.kind === "start") {
        body.push(fact(I18n.T("start.program"), env.program()));
    }
    if (change.kind === "stop") {
        body.unshift(runningJobs(env));
    }
    if (change.kind === "release") {
        body.unshift(fact(I18n.T("release.thread"), change.target.thread), fact(I18n.T("release.owner"), change.target.owner));
    }
    return ui.col({ w: "full", gap: 16, pb: 16 }, [
        title,
        ui.col({ w: "full", px: 16, gap: 8 }, body),
        ui.row({ w: "full", px: 16, gap: 8, justify: "end" }, [
            ui.button({
                key: "mqtt-cancel",
                text: I18n.T("cancel"),
                variant: "ghost",
                disabled: running,
                autofocus: true,
                onPress: () => env.close(),
            }),
            ui.button({
                key: "mqtt-confirm",
                text: I18n.T(`${change.kind}.now`),
                variant: change.kind === "stop" ? "danger" : "contrast",
                loading: running,
                onPress: () => env.confirm(),
            }),
        ]),
    ]);
};

module.exports = view;
