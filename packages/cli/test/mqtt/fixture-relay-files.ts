// A relay whose queue is a folder, so that a test can add to it while the listener runs. Started by command.test.ts.
import { appendFile, readdir, readFile, unlink } from "node:fs/promises"
import path from "node:path"

const home = process.env.RELAY_HOME!
const inbox = path.join(home, "inbox")
const reply = (value: unknown) => process.stdout.write(`${JSON.stringify(value)}\n`)

for await (const line of console) {
  const request = JSON.parse(line)
  if (request.id === undefined) continue
  const answer = (result: unknown) => reply({ jsonrpc: "2.0", id: request.id, result })
  if (request.method === "initialize") {
    answer({
      protocolVersion: request.params.protocolVersion,
      capabilities: { tools: {} },
      serverInfo: { name: "relay", version: "1" },
    })
    continue
  }
  if (request.method === "tools/list") {
    answer({ tools: [] })
    continue
  }
  if (request.method !== "tools/call") {
    answer({})
    continue
  }
  const { name, arguments: input } = request.params
  let value: unknown = { id: "sent" }
  if (name === "agent_send") await appendFile(path.join(home, "sent.jsonl"), `${JSON.stringify(input)}\n`)
  if (name === "agent_inbox") {
    const files = (await readdir(inbox)).toSorted().slice(0, input.limit)
    const messages = await Promise.all(
      files.map(async (file) => JSON.parse(await readFile(path.join(inbox, file), "utf8"))),
    )
    if (!input.peek) await Promise.all(files.map((file) => unlink(path.join(inbox, file))))
    value = { count: messages.length, messages }
  }
  answer({ content: [{ type: "text", text: JSON.stringify(value) }], isError: false })
}
