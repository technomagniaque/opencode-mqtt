// The MQTT plugin's app half, once per process: its two items in the app menu. A click counts up
// in the `mqtt` contract, and the focused window opens the view. No process runs here.

const plugin = require("@opencode/plugin");

module.exports = plugin.defineApp((ctx) => {
    const I18n = ctx.GetService("I18n");
    const Contracts = ctx.GetService("Contracts");
    let clicks = 0;

    function publish(view) {
        Contracts.Provide("mqtt", { clicks, view });
    }

    function add(id, label) {
        ctx.AddMenubarItem({
            menu: "view",
            id,
            label,
            run: () => {
                clicks += 1;
                publish(id);
            },
        });
    }

    publish(null);
    add("main", I18n.T("mqtt.title"));
    add("zone", I18n.T("zone.title"));
});
