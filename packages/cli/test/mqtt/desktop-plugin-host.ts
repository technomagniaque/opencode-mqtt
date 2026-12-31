import { readFileSync } from "node:fs"
import path from "node:path"

export const PLUGIN = path.resolve(import.meta.dir, "../../../desktop/plugins/mqtt")

export type Node = { type: string; props: Record<string, any>; children: Node[] }
export type Spec = { program: string; args: string[]; timeout?: number; [key: string]: unknown }
export type Output = { ok: boolean; code?: number; stdout: string; stderr: string; error?: string; timedOut: boolean }

export const output = (stdout: string, code = 0, stderr = ""): Output => ({
  ok: code === 0,
  code,
  stdout,
  stderr,
  timedOut: false,
})

export const status = (extra: Record<string, unknown> = {}) => ({
  v: 1,
  version: "1.2.3",
  address: "opencode-wake@example",
  roles: { agent: true, controller: false, zoneMaster: false },
  bus: { connected: true, since: "2026-01-02T03:04:05.000Z", outbox: 0, delayed: 0 },
  server: { reachable: true, version: "1.2.3" },
  jobs: [],
  pending: [],
  zone: null,
  ...extra,
})

export const job = (extra: Record<string, unknown> = {}) => ({
  thread: "thread-1",
  direction: "in",
  owner: "coordinator",
  peer: "coordinator@example",
  session: "ses_abc123",
  title: "Tidy up",
  mode: "plan",
  turns: 2,
  maxTurns: 12,
  state: "idle",
  since: "2026-01-02T03:04:05.000Z",
  relays: [],
  reason: null,
  ...extra,
})

/** A loader for the plugin's CommonJS files, with the host modules and `task` handed in. */
function loader(modules: Record<string, unknown>, task: unknown) {
  const cache = new Map<string, { exports: any }>()
  const load = (file: string): any => {
    const known = cache.get(file)
    if (known) return known.exports
    const module = { exports: {} as any }
    cache.set(file, module)
    const require = (name: string) => {
      if (name in modules) return modules[name]
      if (!name.startsWith("./")) throw new Error(`The plugin asked for an unknown module: ${name}`)
      return load(path.join(path.dirname(file), name.endsWith(".js") ? name : `${name}.js`))
    }
    new Function("require", "module", "exports", "task", readFileSync(file, "utf8"))(
      require,
      module,
      module.exports,
      task,
    )
    return module.exports
  }
  return (name: string) => load(path.join(PLUGIN, name))
}

const catalog = (locale: string): Record<string, string> =>
  JSON.parse(readFileSync(path.join(PLUGIN, "locales", `${locale}.json`), "utf8"))

/** Starts the plugin's window half in a host that records what it is asked. */
export function start(options: { locale?: string; answer?: (args: string[]) => Output | Promise<Output> } = {}) {
  const english = catalog("en")
  const messages = { ...english, ...catalog(options.locale ?? "en") }
  const missing = new Set<string>()
  const runs: Spec[] = []
  const logs: string[] = []
  const toasts: string[][] = []
  const copied: string[] = []
  const revealed: string[] = []
  const tabs: any[] = []
  const contributions: Record<string, any[]> = {}
  const timers = new Map<number, { seconds: number; run: () => void }>()
  const disposing: Array<() => void> = []
  let dialog: { id: string; data?: any } | undefined
  let picked: string | null = null
  let menu: any
  let timer = 0
  let route: Record<string, any> = { kind: "home" }
  let panel = "closed"
  let answer = options.answer ?? (() => output(JSON.stringify(status())))

  const task = {
    spawn: (run: (...args: any[]) => unknown, ...args: any[]) => run(...args),
    defer: (run: (...args: any[]) => unknown, ...args: any[]) => run(...args),
    delay: (seconds: number, run: (...args: any[]) => unknown, ...args: any[]) => {
      timers.set(++timer, { seconds, run: () => run(...args) })
      return timer
    },
    cancel: (handle: number) => timers.delete(handle),
  }
  const isNode = (value: any): value is Node =>
    value && typeof value === "object" && typeof value.type === "string" && Array.isArray(value.children)
  const ui = new Proxy({} as Record<string, unknown>, {
    get: (_, type: string) => (first: any, second: any) => {
      const text = typeof first === "string"
      const props = text ? { ...second, value: first } : { ...first }
      const rest = text ? [] : isNode(second) ? [second] : Array.isArray(second) ? second : []
      const rows =
        type === "virtualList" ? Array.from({ length: props.count }, (_, index) => props.renderRow(index)) : rest
      return { type, props, children: rows.flat().filter(Boolean) }
    },
  })
  const signal = () => {
    const listeners: Array<(...args: any[]) => void> = []
    let version = 0
    return {
      Connect: (run: (...args: any[]) => void) => listeners.push(run),
      Fire: (...args: any[]) => {
        version++
        listeners.forEach((run) => run(...args))
      },
      Version: () => version,
    }
  }
  const visibility = signal()
  const contract = signal()
  let clicked = { clicks: 0, view: null as string | null }
  const services: Record<string, any> = {
    I18n: {
      T: (key: string, args: Record<string, unknown> = {}) => {
        const plural = args.count === 1 ? `${key}.one` : `${key}.other`
        const found = messages[plural] ?? messages[key]
        if (found === undefined) missing.add(key)
        return (found ?? key).replace(/{{(\w+)}}/g, (_, name) => String(args[name] ?? ""))
      },
      Has: (key: string) => key in messages,
      Date: (ms: number) => new Date(ms).toISOString(),
      Number: String,
      Changed: signal(),
    },
    Process: {
      RunAsync: async (spec: Spec) => {
        runs.push(spec)
        return answer(spec.args)
      },
    },
    Dialog: {
      Open: (id: string, data?: any) => (dialog = { id, data }),
      Close: () => (dialog = undefined),
      IsOpen: (id: string) => dialog?.id === id,
    },
    Layout: {
      PanelState: () => panel,
      OpenSettings: (id: string) => (route = { kind: "settings", settingsPage: id }),
    },
    Menu: {
      OpenAsync: async (spec: any) => {
        menu = spec
        return picked
      },
    },
    App: {
      Platform: "linux",
      Route: () => route,
      VisibilityChanged: visibility,
      CliCommand: () => ({ program: "/usr/bin/opencode", args: [] }),
    },
    Contracts: { Use: () => ({ State: () => "active", Get: () => clicked, Changed: contract }) },
    Tabs: { Open: (spec: any) => (tabs.push(spec), "tab-1") },
    System: {
      CopyText: (text: string) => copied.push(text),
      Reveal: (file: string) => revealed.push(file),
    },
    Toast: { Error: (...args: string[]) => toasts.push(args) },
    Console: Object.fromEntries(
      ["Log", "Warn", "Error"].map((name) => [name, (...args: any[]) => logs.push(args.join(" "))]),
    ),
  }
  const ctx: Record<string, any> = {
    id: "mqtt",
    CreateSignal: signal,
    FocusChanged: signal(),
    GetService: (name: string) => {
      if (!services[name]) throw new Error(`The plugin asked for an unexpected service: ${name}`)
      return services[name]
    },
    Disposing: { Connect: (run: () => void) => disposing.push(run) },
  }
  for (const kind of ["Command", "Panel", "SettingsPage", "Dialog", "Slot"]) {
    contributions[kind] = []
    ctx[`Add${kind}`] = (spec: any) => {
      contributions[kind]!.push(spec)
      return { Refresh() {}, Withdraw() {} }
    }
  }
  const load = loader({ "@opencode/plugin": { defineWindow: (setup: unknown) => setup }, "@opencode/ui": ui }, task)
  load("init.js")(ctx)

  const view = {
    dark: false,
    Memo: (_key: string, _version: unknown, build: () => Node | null) => build(),
    Handler: (run: unknown) => run,
  }
  const find = (kind: string, id: string) => contributions[kind]!.find((item) => item.id === id)
  const app = {
    runs,
    logs,
    toasts,
    copied,
    revealed,
    tabs,
    contributions,
    missing,
    timers,
    load,
    get dialog() {
      return dialog
    },
    get menu() {
      return menu
    },
    set answer(next: (args: string[]) => Output | Promise<Output>) {
      answer = next
    },
    set panel(next: string) {
      panel = next
    },
    set route(next: Record<string, any>) {
      route = next
    },
    hide: (hidden: boolean) => visibility.Fire(!hidden),
    focus: (has: boolean) => ctx.FocusChanged.Fire(has),
    clickAppMenu(view: string) {
      clicked = { clicks: clicked.clicks + 1, view }
      contract.Fire()
    },
    pick(id: string | null) {
      picked = id
    },
    command: (id: string) => find("Command", id).run(),
    closeDialog() {
      const open = dialog
      dialog = undefined
      if (open) find("Dialog", open.id).onDismiss?.()
    },
    /** What the open dialog draws. */
    render: (): Node => find("Dialog", dialog!.id).render(view, { data: dialog!.data }),
    renderPage: (id: string): Node => find("SettingsPage", id).render(view, {}),
    renderPanel: (id: string): Node =>
      find("Panel", id).render(view, { sessionId: "ses_abc123", width: 500, height: 700, active: true }),
    renderSlot: (): Node => contributions.Slot![0]!.render(view, {}),
    dispose: () => disposing.forEach((run) => run()),
    /** Runs the waiting timers once. */
    tick() {
      const due = [...timers.values()]
      timers.clear()
      due.forEach((item) => item.run())
    },
    settle: () => new Promise<void>((resolve) => setTimeout(resolve, 0)),
    press(key: string) {
      const button = nodes(app.render()).find((node) => node.props.key === key)
      if (!button) throw new Error(`No control with the key ${key}`)
      return button.props.onPress({})
    },
  }
  return app
}

export const nodes = (node: Node | null): Node[] => (node ? [node, ...node.children.flatMap(nodes)] : [])

const WORDS = ["value", "text", "title", "description", "label", "help", "badge"] as const

/** Every string a tree shows. */
export const words = (tree: Node | null): string[] =>
  nodes(tree).flatMap((node) =>
    WORDS.map((name) => node.props[name])
      .concat((node.props.items ?? []).flatMap((item: any) => [item.label, item.badge]))
      .filter((value): value is string => typeof value === "string"),
  )
