import test from "node:test"
import assert from "node:assert/strict"
import { checkAgent } from "../scripts/check-agent.mjs"

const env = { MAGPIE_GATEWAY_KEY: "local-example", MAGPIE_GATEWAY_PORT: "3456" }
const model = "bohrium/deepseek-v4.1-flash"
const message = fields => Response.json({ choices: [{ message: { role: "assistant", ...fields } }] })
const stream = text => new Response(text, { headers: { "content-type": "text/event-stream" } })

test("the default check only lists this provider and never follows a redirect", async () => {
  const result = await checkAgent([], env, (url, init) => {
    assert.equal(url, "http://127.0.0.1:3456/v1/models")
    assert.equal(init.method, "GET")
    assert.equal(init.headers.authorization, "Bearer local-example")
    assert.equal(init.redirect, "error")
    return Response.json({ data: [{ id: "other/test" }, { id: model }] })
  })
  assert.equal(result, "可见玻尔模型 1 个\n" + model)
  await assert.rejects(checkAgent([], env, () => Response.json({ data: [] })), /未展示/)
})

test("invalid settings and accidental combinations never send a request", async () => {
  const never = () => assert.fail("unexpected network request")
  await assert.rejects(checkAgent([], {}, never), /MAGPIE_GATEWAY_KEY/)
  await assert.rejects(checkAgent(["--chat", "--stream"], env, never), /用法/)
  await assert.rejects(checkAgent([], { ...env, MAGPIE_GATEWAY_PORT: "80@foreign.test" }, never), /端口/)
  await assert.rejects(checkAgent(["--chat"], { ...env, BOHRIUM_MODEL: "other/test" }, never), /bohrium/)
})

test("chat requires a real answer and never displays server error text", async () => {
  const result = await checkAgent(["--chat"], env, (url, init) => {
    assert.equal(url, "http://127.0.0.1:3456/v1/chat/completions")
    const body = JSON.parse(init.body)
    assert.equal(body.model, model)
    assert.equal(body.max_tokens, 64)
    assert.equal(body.stream, false)
    return message({ content: " OK\n" })
  })
  assert.match(result, /OK/)
  await assert.rejects(checkAgent(["--chat"], env, () => message({ content: "" })), /回复为空/)
  await assert.rejects(checkAgent(["--chat"], env, () => new Response("private", { status: 402 })), error => {
    assert.match(error.message, /402/)
    assert.doesNotMatch(error.message, /private|local-example/)
    return true
  })
})

test("streaming requires content, a normal stop, and DONE, and rejects late errors", async () => {
  const frames = [
    ': ping', 'data: {"choices":[{"delta":{"content":"O"}}]}',
    'data: {"choices":[{"delta":{"content":"K"},"finish_reason":"stop"}]}',
    'data: {"choices":[],"usage":{"total_tokens":5}}', "data: [DONE]",
  ]
  const run = input => checkAgent(["--stream"], env, () => stream([...input, ""].join("\r\n\r\n")))
  assert.match(await run(frames), /SSE/)
  await assert.rejects(run(["data: [DONE]"]), /未正常结束/)
  await assert.rejects(run(frames.slice(0, -1)), /缺少/)
  await assert.rejects(run([...frames.slice(0, -1), 'data: {"error":{"message":"private"}}', frames.at(-1)]), /SSE 返回错误。/)
})

test("the single allowed tool returns a fresh marker and preserves the full assistant turn", async () => {
  const call = { type: "function", id: "sample", function: { name: "read_marker", arguments: "{}" } }
  let turns = 0
  const result = await checkAgent(["--tools"], env, (_, init) => {
    const { messages, tools, max_tokens } = JSON.parse(init.body)
    assert.equal(max_tokens, 128)
    assert.equal(tools[0].function.name, call.function.name)
    if (++turns === 1) return message({ content: null, reasoning_content: "fixture", tool_calls: [call] })
    assert.equal(messages[1].reasoning_content, "fixture")
    assert.deepEqual(messages[1].tool_calls, [call])
    assert.equal(messages[2].role, "tool")
    assert.equal(messages[2].tool_call_id, call.id)
    assert.match(messages[2].content, /^\d{6}$/)
    return message({ content: messages[2].content })
  })
  assert.equal(turns, 2)
  assert.match(result, /工具往返通过/)
  call.function.name = "unknown"
  await assert.rejects(checkAgent(["--tools"], env, () => message({ tool_calls: [call] })), /read_marker/)
})
