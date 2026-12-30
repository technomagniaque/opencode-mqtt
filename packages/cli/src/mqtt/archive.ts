import type { SessionMessageAssistantTool, SessionTransferData } from "@opencode/client/promise"

const MAX_TOOL_OUTPUT = 20_000
const TRUNCATION_NOTE = "\n...[truncated]"

function truncate(text: string): string {
  if (text.length <= MAX_TOOL_OUTPUT) return text
  return `${text.slice(0, MAX_TOOL_OUTPUT - TRUNCATION_NOTE.length)}${TRUNCATION_NOTE}`
}

function summarize(text: string): string {
  const firstLine = text.split(/\r?\n/, 1)[0] ?? ""
  const compact = firstLine.replace(/\s+/g, " ").trim()
  return compact.length > 80 ? `${compact.slice(0, 77)}...` : compact || "(empty)"
}

function toolContentText(part: SessionMessageAssistantTool): string {
  const state = part.state
  if (state.status === "error") return truncate(state.error.message)
  if (!("content" in state) || !state.content) return ""
  const raw = state.content.map((item) => (item.type === "text" ? item.text : JSON.stringify(item))).join("\n")
  return truncate(raw)
}

function fencedBlock(content: string, language = ""): string {
  const matches = content.match(/`{3,}/g)
  const longest = matches ? Math.max(...matches.map((item) => item.length)) : 2
  const fence = "`".repeat(longest + 1)
  return `${fence}${language}\n${content}\n${fence}`
}

/** Readable Markdown of an exported Session, with a table of contents giving line numbers. */
export function markdown(data: SessionTransferData): string {
  const title = data.info.title ?? data.info.id
  const headerLines = [`# ${title}`, "", `Session: \`${data.info.id}\``, "", "## Table of contents", ""]

  const tocEntries: { line: number; label: string }[] = []
  const bodyLines: string[] = []
  let turn = 0

  for (const message of data.messages) {
    if (message.type === "user") {
      turn++
      tocEntries.push({ line: bodyLines.length, label: summarize(message.text) })
      bodyLines.push(`## Turn ${turn} — User`, "", ...message.text.split("\n"), "")
      continue
    }
    if (message.type === "assistant") {
      const blocks: string[] = []
      for (const part of message.content) {
        // Model reasoning is intentionally excluded from exported archives.
        if (part.type === "reasoning") continue
        if (part.type === "text") {
          blocks.push(part.text)
          continue
        }
        if (part.type === "tool") {
          const inputText = truncate(JSON.stringify(part.state.input, null, 2))
          const outputText = toolContentText(part)
          blocks.push(
            [
              `### Tool: ${part.name} (${part.state.status})`,
              "",
              fencedBlock(inputText, "json"),
              ...(outputText ? ["", fencedBlock(outputText)] : []),
            ].join("\n"),
          )
        }
      }
      if (blocks.length === 0) continue
      bodyLines.push("### Assistant", "", ...blocks.join("\n\n").split("\n"), "")
    }
  }

  const tocSection = tocEntries.length > 0 ? tocEntries.map((entry) => entry.label) : ["No user messages recorded."]
  const bodyStartLine = headerLines.length + tocSection.length + 1 + 1 // +1 blank line after TOC, +1 for 1-based indexing
  const tocLines =
    tocEntries.length > 0
      ? tocEntries.map((entry) => `- Line ${bodyStartLine + entry.line}: ${entry.label}`)
      : ["- No user messages recorded."]

  return [...headerLines, ...tocLines, "", ...bodyLines].join("\n")
}
