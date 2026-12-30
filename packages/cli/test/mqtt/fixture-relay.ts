// A relay speaking the hub's stdio protocol, over a queue kept in memory. Started by hub.test.ts.
const queue = [1, 2].map((id) => ({ id: `m${id}`, from: "a@b/c", to: "d@e/f", text: `text ${id} é\u2028` }))
const seen: unknown[] = []

const reply = (value: unknown) => process.stdout.write(`${JSON.stringify(value)}\n`)

for await (const line of console) {
  const request = JSON.parse(line)
  seen.push(request.method === "tools/call" ? request.params : request.method)
  if (request.id === undefined) continue
  if (request.method === "initialize") {
    reply({ jsonrpc: "2.0", id: request.id, result: { protocolVersion: request.params.protocolVersion } })
    continue
  }
  const { name, arguments: input } = request.params
  if (name === "agent_send" && input.text === "exit") process.exit(3)
  const refused = name === "agent_send" && input.text === "refuse"
  const value = refused
    ? "hub not connected"
    : name === "agent_inbox"
      ? { count: queue.length, messages: input.peek ? queue.slice(0, input.limit) : queue.splice(0, input.limit) }
      : name === "agent_send" && input.text === "report"
        ? { seen, environment: process.env.AGENT_KIND }
        : { id: "sent" }
  // Not an answer to anything: must be skipped.
  reply({ jsonrpc: "2.0", method: "notifications/message", params: {} })
  if (input.text === "report") await Bun.write(input.to, JSON.stringify(value))
  reply({
    jsonrpc: "2.0",
    id: request.id,
    result: { content: [{ type: "text", text: refused ? value : JSON.stringify(value) }], isError: refused },
  })
}
