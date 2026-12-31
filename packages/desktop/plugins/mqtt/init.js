// The MQTT plugin's window half: the MQTT and Zone administration entries in the title bar, the
// palette, the side panel and Settings. It never talks to the bus and reads no key: everything
// goes through `opencode mqtt`, run with a list of arguments. It shows roles and never writes them.

const plugin = require("@opencode/plugin");
const ui = require("@opencode/ui");
const machine = require("./machine.js");

let _view = null;
function getView() {
    return _view || (_view = require("./view.js"));
}

const REFRESH_SECONDS = 5;
const SECTIONS = Object.freeze(["status", "jobs", "pending", "check", "settings"]);

module.exports = plugin.defineWindow((ctx) => {
    const App = ctx.GetService("App");
    // A browser has no local program to run.
    if (App.Platform === "web") {
        return;
    }
    const I18n = ctx.GetService("I18n");
    const Dialog = ctx.GetService("Dialog");
    const Layout = ctx.GetService("Layout");
    const Menu = ctx.GetService("Menu");
    const Process = ctx.GetService("Process");
    const System = ctx.GetService("System");
    const Tabs = ctx.GetService("Tabs");
    const Toast = ctx.GetService("Toast");
    const live = ctx.GetService("Contracts").Use("mqtt");
    const changed = ctx.CreateSignal();
    const state = machine.create();
    let section = "status";
    let timer = null;
    let onScreen = true;
    let focused = true;
    let disposed = false;
    // The section to go back to once the question is answered.
    let back = null;

    function dispatch(event) {
        if (disposed) {
            return;
        }
        for (const effect of machine.step(state, event)) {
            run(effect);
        }
        changed.Fire();
    }

    function run(effect) {
        task.spawn(async () => {
            // The host turns a bare "opencode" into the program the app itself uses.
            const out = await Process.RunAsync({ program: "opencode", args: effect.args, timeout: effect.timeout });
            dispatch({ type: "finished", job: effect.job, attempt: effect.attempt, out });
        });
    }

    function shown() {
        if (!onScreen) {
            return false;
        }
        if (Dialog.IsOpen("main") || Dialog.IsOpen("zone")) {
            return true;
        }
        const route = App.Route();
        if (route.kind === "settings") {
            return /^(mqtt[.:])?(mqtt|zone)$/.test(route.settingsPage || "");
        }
        return Layout.PanelState("mqtt") === "visible" || Layout.PanelState("zone") === "visible";
    }

    // Reads the state every few seconds, only while something shows it.
    function refresh() {
        timer = null;
        if (disposed || !shown()) {
            return;
        }
        timer = task.delay(REFRESH_SECONDS, refresh);
        dispatch({ type: "read", job: "status" });
    }

    function watch(delay) {
        if (timer === null && !disposed) {
            timer = task.delay(delay, refresh);
        }
    }

    function go(next) {
        section = next;
        if (next === "check" && state.check.tag === "idle") {
            dispatch({ type: "read", job: "check" });
        }
        if (next === "settings") {
            dispatch({ type: "read", job: "settings" });
        }
        changed.Fire();
    }

    function open(id) {
        Dialog.Open(id);
        dispatch({ type: "read", job: "status" });
        watch(REFRESH_SECONDS);
    }

    function show(next) {
        go(next);
        open("main");
    }

    function ask(kind, target) {
        back = !Dialog.IsOpen("main") ? null : kind === "release" ? "jobs" : "status";
        dispatch({ type: "asked", kind, target });
        if (kind === "stop") {
            // How many jobs are running, as of now.
            dispatch({ type: "read", job: "status" });
        }
        Dialog.Open("confirm");
    }

    function leaveConfirm() {
        dispatch({ type: "cancelled" });
        if (back) {
            const next = back;
            back = null;
            show(next);
        }
    }

    function pick(id) {
        if (id === "start" || id === "stop") {
            ask(id);
        } else if (id === "zone") {
            open("zone");
        } else if (SECTIONS.includes(id)) {
            show(id);
        }
    }

    const env = {
        I18n,
        state,
        version: () => changed.Version(),
        section: () => section,
        go,
        ask,
        again: () => dispatch({ type: "read", job: "check" }),
        confirm: () => dispatch({ type: "confirmed" }),
        close: () => {
            Dialog.Close();
            leaveConfirm();
        },
        reveal: (file) => System.Reveal(file),
        openSession: (sessionId) => {
            if (Tabs.Open({ server: "local", sessionId, focus: true }) == null) {
                Toast.Error(I18n.T("jobs.openFailed"));
                return;
            }
            Dialog.Close();
        },
        program: () => {
            const command = App.CliCommand();
            return command ? [command.program, ...command.args].join(" ") : "opencode";
        },
    };


    async function openMenu() {
        const picked = await Menu.OpenAsync({
            anchorKey: "mqtt-menu",
            label: I18n.T("mqtt.title"),
            align: "end",
            items: [
                ...SECTIONS.slice(0, 4).map((id) => ({ id, title: I18n.T(`${id}.title`) })),
                { kind: "separator" },
                { id: "start", title: I18n.T("start.action") },
                { id: "stop", title: I18n.T("stop.action") },
                { kind: "separator" },
                { id: "settings", title: I18n.T("settings.title") },
            ],
        });
        if (picked) {
            pick(picked);
        }
    }

    ctx.AddSlot({
        id: "menus",
        at: "titlebar.end",
        render: (v) =>
            v.Memo("menus", 0, () =>
                ui.row({ gap: 4, align: "center" }, [
                    ui.button({
                        key: "mqtt-menu",
                        text: I18n.T("mqtt.title"),
                        icon: "mqtt",
                        variant: "ghost-muted",
                        size: "small",
                        menuTrigger: true,
                        onPress: v.Handler(openMenu),
                    }),
                    ui.button({
                        key: "mqtt-zone",
                        text: I18n.T("zone.short"),
                        label: I18n.T("zone.title"),
                        help: I18n.T("zone.title"),
                        icon: "zone",
                        variant: "ghost-muted",
                        size: "small",
                        onPress: v.Handler(() => open("zone")),
                    }),
                ])
            ),
    });

    for (const id of [...SECTIONS, "start", "stop"]) {
        ctx.AddCommand({
            id,
            title: I18n.T("command.title", { name: I18n.T(id === "start" || id === "stop" ? `${id}.action` : `${id}.title`) }),
            keywords: "mqtt bus listener",
            group: I18n.T("mqtt.title"),
            run: () => pick(id),
        });
    }
    ctx.AddCommand({
        id: "zone",
        title: I18n.T("zone.title"),
        keywords: "mqtt zone master administration",
        group: I18n.T("mqtt.title"),
        run: () => pick("zone"),
    });

    function drawMain(v, frame) {
        return v.Memo(`main-${frame}`, changed.Version(), () => getView().main(env, frame));
    }

    function drawZone(v, frame) {
        return v.Memo(`zone-${frame}`, changed.Version(), () => getView().zone(env, frame));
    }

    ctx.AddDialog({ id: "main", title: I18n.T("mqtt.title"), size: "x-large", render: (v) => drawMain(v, "dialog") });
    ctx.AddDialog({ id: "zone", title: I18n.T("zone.title"), size: "large", render: (v) => drawZone(v, "dialog") });
    ctx.AddDialog({
        id: "confirm",
        title: I18n.T("confirm.title"),
        size: "normal",
        render: (v) => v.Memo("confirm", changed.Version(), () => getView().confirm(env)),
        onDismiss: leaveConfirm,
    });

    for (const [id, icon, draw] of [
        ["mqtt", "mqtt", drawMain],
        ["zone", "zone", drawZone],
    ]) {
        const title = I18n.T(`${id}.title`);
        const description = I18n.T(`${id}.description`);
        ctx.AddPanel({
            id,
            title,
            description,
            icon,
            // After the app's own panels.
            order: 50,
            render: (v) => {
                watch(0);
                return draw(v, "panel");
            },
        });
        ctx.AddSettingsPage({
            id,
            title,
            description,
            icon,
            render: (v) => {
                watch(0);
                return draw(v, "page");
            },
        });
    }

    // The app menu's items, for the window that has the focus.
    let clicks = null;
    function followMenu() {
        const now = live.State() === "active" ? live.Get() : null;
        if (!now) {
            return;
        }
        const clicked = clicks !== null && now.clicks > clicks;
        clicks = now.clicks;
        if (clicked && focused) {
            pick(now.view === "zone" ? "zone" : "status");
        }
    }
    followMenu();
    live.Changed.Connect(followMenu);
    ctx.FocusChanged.Connect((has) => {
        focused = has;
    });

    App.VisibilityChanged.Connect((visible) => {
        onScreen = visible;
        if (visible) {
            watch(0);
        }
    });

    ctx.Disposing.Connect(() => {
        disposed = true;
        if (timer !== null) {
            task.cancel(timer);
            timer = null;
        }
    });
});
