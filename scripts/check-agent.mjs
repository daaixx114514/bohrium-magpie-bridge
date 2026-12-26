// A small OpenAI-compatible client. It has no access to the Bohrium AccessKey.
import { randomInt } from "node:crypto"
import { pathToFileURL } from "node:url"

class CheckError extends Error {}

const markerTool = {
  type: "function",
  function: {
    name: "read_marker",
    description: "Read the current six-digit marker.",
    parameters: { type: "object", properties: {}, additionalProperties: false },
  },
}

function verify(actual, expected) {
  if (typeof actual !== "string" || actual.trim() !== expected) {
    throw new CheckError("回复为空或不符合预期，请核对模型、输出长度与 Magpie 路由记录。")
  }
}

async function streamText(response) {
  if (!response.headers.get("content-type")?.includes("text/event-stream")) {
    throw new CheckError("网关没有返回 SSE。")
  }
  let content = ""
  let stopped = false
  let pending = ""
  for await (const chunk of response.body.pipeThrough(new TextDecoderStream())) {
    pending += chunk
    const frames = pending.split(/\r?\n\r?\n/)
    pending = frames.pop()
    for (const frame of frames) {
      const lines = frame.split(/\r?\n/)
      if (lines.some(line => /^event:\s*error\s*$/.test(line))) throw new CheckError("SSE 返回错误事件。")
      const data = lines.filter(line => line.startsWith("data:")).map(line => line.slice(5).trimStart()).join("\n")
      if (!data) continue
      if (data.trim() === "[DONE]") {
        if (!stopped) throw new CheckError("SSE 未正常结束。")
        return content
      }
      const event = JSON.parse(data)
      if (event.error || event.type === "error") throw new CheckError("SSE 返回错误。")
      const choice = event.choices?.[0]
      if (typeof choice?.delta?.content === "string") content += choice.delta.content
      if (choice?.finish_reason === "stop") stopped = true
    }
  }
  throw new CheckError("SSE 缺少 [DONE]。")
}

export async function checkAgent(args, env, request = fetch) {
  const mode = args[0] ?? "--list"
  if (args.length > 1 || !["--list", "--chat", "--stream", "--tools"].includes(mode)) {
    throw new CheckError("用法：node scripts/check-agent.mjs [--list | --chat | --stream | --tools]")
  }
  const key = env.MAGPIE_GATEWAY_KEY?.trim()
  const model = env.BOHRIUM_MODEL ?? "bohrium/deepseek-v4.1-flash"
  const port = env.MAGPIE_GATEWAY_PORT ?? "3425"
  if (!key) throw new CheckError("请先设置 MAGPIE_GATEWAY_KEY，使用本机网关密钥。")
  if (!/^[1-9]\d{0,4}$/.test(port) || Number(port) > 65535) throw new CheckError("网关端口无效。")
  if (!/^bohrium\/[\w.@+/-]+$/.test(model)) throw new CheckError("请指定 bohrium/ 开头的型号。")
  const root = "http://127.0.0.1:" + port + "/v1"
  async function send(payload) {
    const response = await request(root + (payload ? "/chat/completions" : "/models"), {
      method: payload ? "POST" : "GET",
      headers: { authorization: "Bearer " + key, "content-type": "application/json", "user-agent": "bohrium-agent-check" },
      body: payload ? JSON.stringify({ model, max_tokens: payload.tools ? 128 : 64, stream: false, ...payload }) : undefined,
      redirect: "error", signal: AbortSignal.timeout(45000),
    })
    if (!response.ok) {
      await response.body?.cancel()
      const hint = {
        401: "检查网关密钥和玻尔登录状态。", 402: "请在玻尔门户核对余额和计费方式。",
        403: "请检查密钥的模型权限。", 429: "请检查限流和账号冷却时间。",
      }[response.status] ?? "请查看 Magpie 路由记录。"
      throw new CheckError("HTTP " + response.status + "，" + hint)
    }
    if (payload?.stream) return streamText(response)
    const json = await response.json()
    if (json?.error) throw new CheckError("网关返回错误，请查看 Magpie 路由记录。")
    if (!payload) return json?.data
    const message = json?.choices?.[0]?.message
    if (message?.role !== "assistant") throw new CheckError("缺少 assistant 消息。")
    return message
  }

  if (mode === "--list") {
    const rows = await send()
    const ids = Array.isArray(rows) ? rows.map(row => row?.id).filter(id => /^bohrium\/[\w.@+/-]+$/.test(id)) : []
    if (!ids.length) throw new CheckError("网关未展示玻尔模型，请检查供应商和网关密钥范围。")
    return "可见玻尔模型 " + ids.length + " 个\n" + ids.join("\n")
  }
  if (mode === "--tools") {
    const tools = [markerTool]
    const messages = [{ role: "user", content: "Call read_marker once, then reply with only the six digits it returns." }]
    const assistant = await send({ messages, tools })
    const call = assistant.tool_calls?.[0]
    if (assistant.tool_calls?.length !== 1 || !call?.id || call.type !== "function" ||
        call.function?.name !== "read_marker" || JSON.stringify(JSON.parse(call.function.arguments)) !== "{}") {
      throw new CheckError("未收到预期的 read_marker 工具调用。")
    }
    // Only this local operation is allowed. The marker was unknown on the first turn.
    const marker = String(randomInt(100000, 1000000))
    messages.push(assistant, { role: "tool", tool_call_id: call.id, content: marker })
    verify((await send({ messages, tools })).content, marker)
    return model + " 工具往返通过，模型正确读回了本次随机标记。"
  }
  const stream = mode === "--stream"
  const reply = await send({ messages: [{ role: "user", content: "Reply only OK" }], stream })
  verify(stream ? reply : reply.content, "OK")
  return model + (stream ? " SSE" : " Chat") + " 通过，收到 OK。"
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  try {
    const options = {
      MAGPIE_GATEWAY_KEY: process.env.MAGPIE_GATEWAY_KEY,
      MAGPIE_GATEWAY_PORT: process.env.MAGPIE_GATEWAY_PORT,
      BOHRIUM_MODEL: process.env.BOHRIUM_MODEL,
    }
    const result = await checkAgent(process.argv.slice(2), options)
    console.log(result)
  } catch (error) {
    // Do not echo upstream response bodies, headers or arbitrary exception details.
    console.error(error instanceof CheckError ? error.message : "检查失败，请确认本机网关可连接且响应格式有效。")
    process.exitCode = 1
  }
}
