const errors = {
  400: ["invalid_request_error", "玻尔请求参数有误，请检查模型及参数"],
  401: ["authentication_error", "玻尔 AccessKey 无效或已过期，请重新登录"],
  402: ["insufficient_funds", "玻尔拒绝结算，请在 token.bohrium.com 检查当前密钥的余额或套餐额度"],
  403: ["permission_error", "当前密钥没有访问权限"],
  404: ["not_found_error", "玻尔未找到请求的模型或资源"],
  405: ["method_not_allowed", "玻尔拒绝请求，请检查接口、请求方法和网络连接"],
  429: ["rate_limit_error", "玻尔限流或额度不足，请检查用量并稍后重试"],
  502: ["api_error", "无法获取有效的玻尔响应"],
  503: ["model_unavailable", "玻尔模型暂时不可用"],
}

function errorOf(status, message) {
  const [type, fallback] = errors[status] ?? ["api_error", "玻尔服务返回 HTTP " + status]
  return { error: { type, message: message ?? fallback } }
}

export function gatewayError(status, message, retryAfter) {
  const headers = new Headers()
  if (retryAfter) headers.set("retry-after", retryAfter)
  if (status === 401) headers.set("x-magpie-sign-in", "expired")
  return Response.json(errorOf(status, message), { status, headers })
}

function failure(data) {
  const error = data?.error ?? data?.response?.error
  const envelope = data?.code != null && (data.message != null || data.msg != null)
    && (Number(data.code) >= 400 || data.code === "insufficient_funds")
  if (!error && !envelope && data?.type !== "error" && data?.type !== "response.failed" && data?.allowed !== false) return
  const code = String(error?.code ?? error?.type ?? data?.code)
  const status = Number(error?.status ?? data?.status ?? code)
  if (Number.isInteger(status) && status >= 400 && status <= 599) return status
  if (/^insufficient_funds$/i.test(code)) return 402
  if (/rate_limit|quota|balance/i.test(code)) return 429
  if (/authentication|invalid_api_key/i.test(code)) return 401
  if (/unavailable|overloaded/i.test(code)) return 503
  return 502
}

function addReasoning(data) {
  if (!Array.isArray(data?.choices)) return false
  let changed = false
  for (const choice of data.choices) {
    const item = choice?.delta ?? choice?.message
    if (typeof item?.reasoning_content === "string" && item.reasoning == null) {
      item.reasoning = item.reasoning_content
      changed = true
    }
  }
  return changed
}

// Buffer a single event, including UTF-8 and CRLF split across network chunks.
async function* frames(reader) {
  const decoder = new TextDecoder()
  let pending = ""
  while (true) {
    const { value, done } = await reader.read()
    pending += decoder.decode(value, { stream: !done })
    let boundary
    while ((boundary = /\r?\n\r?\n/.exec(pending))) {
      yield pending.slice(0, boundary.index)
      pending = pending.slice(boundary.index + boundary[0].length)
    }
    if (done) {
      if (pending) yield pending
      return
    }
    if (pending.length > 8 * 1024 * 1024) throw new Error("玻尔流式事件过大")
  }
}

async function* events(reader, chat) {
  const encoder = new TextEncoder()
  for await (const frame of frames(reader)) {
    const lines = frame.split(/\r?\n/)
    const fields = lines.filter(line => line.startsWith("data:"))
    if (!fields.length) continue
    const raw = fields.map(line => line.slice(5).trimStart()).join("\n")
    if (!raw.trim()) continue
    let output = frame
    let status
    const done = raw.trim() === "[DONE]"
    if (!done) {
      const data = JSON.parse(raw)
      status = failure(data)
      if (!status && lines.some(line => /^event:\s*error\s*$/.test(line))) status = 502
      if (!status && chat && data?.code != null && !Array.isArray(data?.choices)) status = 502
      if (status) {
        output = "event: error\ndata: " + JSON.stringify(errorOf(status))
      } else if (chat && addReasoning(data)) {
        const metadata = lines.filter(line => !line.startsWith("data:"))
        output = [...metadata, "data: " + JSON.stringify(data)].join("\n")
      }
    }
    yield { bytes: encoder.encode(output + "\n\n"), status, done }
    if (status || done) return
  }
}

async function streamResponse(response, chat) {
  const reader = response.body.getReader()
  const iterator = events(reader, chat)
  let first
  try {
    first = await iterator.next()
  } catch {
    await reader.cancel().catch(() => {})
    return gatewayError(502)
  }
  // Let Magpie route to another account on an immediate stream error.
  if (first.done || first.value.status || (chat && first.value.done)) {
    await reader.cancel().catch(() => {})
    return gatewayError(first.value?.status ?? 502, undefined, response.headers.get("retry-after"))
  }
  const stream = new ReadableStream({
    start(controller) {
      controller.enqueue(first.value.bytes)
    },
    async pull(controller) {
      try {
        const next = await iterator.next()
        if (next.done) {
          controller.close()
          await reader.cancel()
        } else {
          controller.enqueue(next.value.bytes)
        }
      } catch {
        controller.error(new Error("玻尔流式响应中断"))
        await reader.cancel().catch(() => {})
      }
    },
    cancel(reason) {
      return reader.cancel(reason)
    },
  })
  return new Response(stream, { headers: { "content-type": "text/event-stream; charset=utf-8" } })
}

export async function normalizeResponse(response, path) {
  if (!response.ok) {
    await response.body?.cancel()
    return gatewayError(response.status, undefined, response.headers.get("retry-after"))
  }
  const type = response.headers.get("content-type") ?? ""
  const chat = path === "/chat/completions"
  if (type.includes("text/event-stream")) return streamResponse(response, chat)
  if (!type.includes("json") && !chat && path !== "/messages" && path !== "/responses") return response
  const data = await response.json()
  const status = failure(data)
  if (status) return gatewayError(status, undefined, response.headers.get("retry-after"))
  if (chat) {
    if (!Array.isArray(data?.choices) || !data.choices.some(choice => choice?.message)) return gatewayError(502)
    addReasoning(data)
  }
  return Response.json(data, { status: response.status })
}
