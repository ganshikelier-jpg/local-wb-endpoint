// 酒馆固定端口代理。
//
// 问题：WorkBuddy（wb）插件在引擎进程里起一个 OpenAI 兼容 shim，端口是
// listen(0) 随机的、密钥是 randomBytes(32) 随机的，引擎一重启就都变了，
// 酒馆里的渠道每次都得重填。
//
// 做法：这里自己起两个**写死端口**的 HTTP server，把酒馆发来的请求原样转发
// 给当前真实的 shim，并在转发时补上真实的 Authorization。
//   - 国内版 workbuddy        → 127.0.0.1:43871
//   - 国际版 workbuddy-global → 127.0.0.1:43872
// 对外端口不变；shim 换端口后每次请求重新读一遍就行。
// 因为密钥是代理这边现补的，酒馆里 Key 填什么都行，填一次不用再改。
//
// 红线：不改 dsh-connect-workbuddy 的任何源码，只读它的 adapter。
// 取值路径（PiAiAdapter 的内部字段，不是公开 API，上游重构会失效）：
//   ctx.llm.registration(provider).adapter
//     .config.resolveApiKey(provider, profile)  → shim.token()
//     .current().models.getModels(provider)     → 每个模型的 baseUrl
// 取不到时返回 503 和一句人话，不静默。

export const name = 'local-wb-endpoint'

/** llm 是模型注册表，必须写在顶层；dshGo 只有装了桥接的主机才有。 */
export const inject = ['llm']

import { createServer, request as httpRequest } from 'node:http'

/** 固定端口写在这里，想改就改这两个数字。别和引擎 3080 撞。 */
const PROXIES = [
  { provider: 'workbuddy', label: '国内版', port: 43871 },
  { provider: 'workbuddy-global', label: '国际版', port: 43872 },
]

/** 端口被占时多久重试一次绑定。 */
const REBIND_DELAY_MS = 30_000

/** 每个代理的运行状态，面板和日志都用它。 */
const state = new Map(
  PROXIES.map((p) => [p.provider, { bound: false, error: '', at: 0 }]),
)

// ── 读 wb 的真实端点 ─────────────────────────────────────────────────────

/** 从 adapter 里取出一个 provider 的 { baseUrl, token }；取不到就返回 null。 */
async function readEndpoint(llm, provider) {
  let adapter
  try {
    adapter = llm.registration(provider)?.adapter
  } catch {
    return null
  }
  if (!adapter) return null

  // 密钥：走 workbuddy 传给 PiAiAdapter 的 resolveApiKey，它就是 shim.token()。
  let token
  try {
    const profile = adapter.current?.().profiles?.get(provider)
    token = await adapter.config?.resolveApiKey?.(provider, profile)
  } catch {
    token = undefined
  }

  // 地址：模型目录里每个模型都带同一个 baseUrl，取第一个即可。
  let baseUrl
  try {
    const models = adapter.current?.().models?.getModels?.(provider) ?? []
    baseUrl = models.find((model) => typeof model.baseUrl === 'string')?.baseUrl
  } catch {
    baseUrl = undefined
  }

  if (typeof baseUrl !== 'string' || baseUrl === '') return null
  if (typeof token !== 'string' || token === '') return null
  return { baseUrl, token }
}

// ── 转发 ─────────────────────────────────────────────────────────────────

/** 这些头是逐跳的，不能原样传给上游或下游。 */
const HOP_HEADERS = new Set([
  'connection',
  'keep-alive',
  'proxy-connection',
  'proxy-authenticate',
  'proxy-authorization',
  'te',
  'trailer',
  'transfer-encoding',
  'upgrade',
])

function writeJson(res, status, body) {
  const text = JSON.stringify(body)
  res.writeHead(status, {
    'Content-Type': 'application/json; charset=utf-8',
    'Content-Length': Buffer.byteLength(text),
  })
  res.end(text)
}

/** 和 OpenAI 一样的错误形状，酒馆能直接显示出来。 */
function writeError(res, status, type, message) {
  writeJson(res, status, { error: { message, type, code: type } })
}

/** 把 `/v1/xxx` 拼到真实 baseUrl（形如 http://127.0.0.1:PORT/v1）后面。 */
function upstreamUrlOf(baseUrl, reqUrl) {
  const raw = String(reqUrl || '/')
  const cut = raw.indexOf('?')
  const pathname = cut === -1 ? raw : raw.slice(0, cut)
  const search = cut === -1 ? '' : raw.slice(cut)
  const base = baseUrl.replace(/\/+$/, '')
  const tail = pathname.startsWith('/v1') ? pathname.slice(3) : pathname
  return new URL(base + (tail.startsWith('/') ? tail : '/' + tail) + search)
}

/** 请求体上限：长上下文对话会很大，但也不能无限制。 */
const MAX_BODY_BYTES = 64 * 1024 * 1024

/** 把整个请求体读成 Buffer；超限就抛错，由调用方回 413。 */
function readBody(req) {
  return new Promise((resolve, reject) => {
    const declared = Number(req.headers['content-length'])
    if (Number.isFinite(declared) && declared > MAX_BODY_BYTES) {
      reject(Object.assign(new Error('请求体太大'), { code: 'BODY_TOO_LARGE' }))
      return
    }
    const chunks = []
    let total = 0
    req.on('data', (chunk) => {
      total += chunk.length
      if (total > MAX_BODY_BYTES) {
        reject(Object.assign(new Error('请求体太大'), { code: 'BODY_TOO_LARGE' }))
        req.destroy()
        return
      }
      chunks.push(chunk)
    })
    req.on('end', () => resolve(Buffer.concat(chunks)))
    req.on('error', reject)
  })
}

/**
 * 把上游的 SSE 流攒成一个普通 chat.completion。
 *
 * 为什么需要：wb 的 prepareChatBody 会**强制** obj.stream = true
 * （host-heartbeat-*.js:6617），所以 shim 无论酒馆要不要流式，回的都是
 * `text/event-stream`。酒馆发 stream:false 时按 JSON 解析，直接报错。
 * 所以代理这边认下「客户端不要流」，把 SSE 拼回一个完整响应再交出去。
 */
function aggregateSse(text) {
  const out = {
    id: '',
    object: 'chat.completion',
    created: Math.floor(Date.now() / 1000),
    model: '',
    choices: [{ index: 0, message: { role: 'assistant', content: '' }, finish_reason: 'stop' }],
  }
  let content = ''
  let reasoning = ''
  let usage = null
  const toolCalls = new Map()

  for (const line of text.split('\n')) {
    const trimmed = line.trim()
    if (!trimmed.startsWith('data:')) continue
    const payload = trimmed.slice(5).trim()
    if (payload === '' || payload === '[DONE]') continue
    let chunk
    try {
      chunk = JSON.parse(payload)
    } catch {
      continue
    }
    if (chunk?.id) out.id = chunk.id
    if (chunk?.model) out.model = chunk.model
    if (chunk?.created) out.created = chunk.created
    if (chunk?.usage) usage = chunk.usage
    const choice = chunk?.choices?.[0]
    if (!choice) continue
    const delta = choice.delta ?? {}
    if (typeof delta.content === 'string') content += delta.content
    if (typeof delta.reasoning_content === 'string') reasoning += delta.reasoning_content
    for (const call of delta.tool_calls ?? []) {
      const index = typeof call.index === 'number' ? call.index : toolCalls.size
      const acc = toolCalls.get(index) ?? { id: '', type: 'function', function: { name: '', arguments: '' } }
      if (call.id) acc.id = call.id
      if (call.type) acc.type = call.type
      if (call.function?.name) acc.function.name += call.function.name
      if (typeof call.function?.arguments === 'string') acc.function.arguments += call.function.arguments
      toolCalls.set(index, acc)
    }
    if (choice.finish_reason) out.choices[0].finish_reason = choice.finish_reason
  }

  const message = out.choices[0].message
  message.content = content
  if (reasoning !== '') message.reasoning_content = reasoning
  if (toolCalls.size > 0) {
    // 按上游给的 index 排，别让乱序的流把调用顺序打乱。
    message.tool_calls = [...toolCalls.entries()].sort((a, b) => a[0] - b[0]).map(([, call]) => call)
  }
  if (usage !== null) out.usage = usage
  return out
}

function forward(entry, llm, req, res, logger) {
  return (async () => {
    const raw = String(req.url || '/')
    const pathname = raw.split('?')[0]

    // 健康检查在代理这边就地答，shim 还没起来时酒馆也能看到端口是通的。
    if (req.method === 'GET' && (pathname === '/healthz' || pathname === '/healthz/')) {
      const st = state.get(entry.provider)
      writeJson(res, 200, {
        ok: true,
        proxy: entry.provider,
        port: entry.port,
        bound: st?.bound === true,
        upstream: st?.error === '' ? 'ok' : st?.error ?? 'unknown',
      })
      return
    }

    const endpoint = await readEndpoint(llm, entry.provider)
    if (endpoint === null) {
      writeError(
        res,
        503,
        'proxy_not_ready',
        `${entry.label}渠道还没就绪：WorkBuddy 插件没启用，或者账号还没登录。启用后不用重启，直接重试。`,
      )
      return
    }

    let target
    try {
      target = upstreamUrlOf(endpoint.baseUrl, req.url)
    } catch (error) {
      writeError(res, 502, 'proxy_bad_upstream', `WorkBuddy 给出的地址不对：${String(error?.message ?? error)}`)
      return
    }

    // 先把请求体读下来：要看客户端到底要流式还是非流式。
    const body = await readBody(req)

    // 客户端 stream:false → 上游照样回 SSE，这里得攒完再转成 JSON。
    let wantsStream = true
    if (pathname.endsWith('/chat/completions') && body.length > 0) {
      try {
        wantsStream = JSON.parse(body.toString('utf8'))?.stream !== false
      } catch {
        wantsStream = true
      }
    }

    const headers = {}
    for (const [key, value] of Object.entries(req.headers)) {
      if (value === undefined) continue
      if (HOP_HEADERS.has(key)) continue
      headers[key] = value
    }
    // shim 只认回环 Host，并且必须带自己的密钥；酒馆填的 Key 一律丢掉。
    headers.host = target.host
    headers.authorization = `Bearer ${endpoint.token}`
    headers['content-length'] = String(body.length)
    delete headers['transfer-encoding']
    delete headers.origin
    delete headers.referer

    const upReq = httpRequest(
      {
        protocol: target.protocol,
        hostname: target.hostname,
        port: target.port,
        method: req.method,
        path: target.pathname + target.search,
        headers,
      },
      (upRes) => {
        const outHeaders = {}
        for (const [key, value] of Object.entries(upRes.headers)) {
          if (value === undefined) continue
          if (HOP_HEADERS.has(key)) continue
          outHeaders[key] = value
        }

        const upstreamIsSse = String(upRes.headers['content-type'] ?? '').includes('text/event-stream')

        if (wantsStream) {
          // 关掉中间层缓冲，SSE 才能逐块到酒馆。
          res.socket?.setNoDelay(true)
          res.writeHead(upRes.statusCode ?? 502, outHeaders)
          res.flushHeaders?.()
          upRes.pipe(res)
          upRes.on('error', () => res.destroy())
          return
        }

        if (!upstreamIsSse) {
          // 上游本来就给了 JSON，直接透传。
          res.writeHead(upRes.statusCode ?? 502, outHeaders)
          upRes.pipe(res)
          return
        }

        // 上游是 SSE 但客户端要 JSON：攒完再转。
        const chunks = []
        upRes.on('data', (chunk) => chunks.push(chunk))
        upRes.on('error', () => {
          if (!res.headersSent) writeError(res, 502, 'proxy_upstream_error', `${entry.label}上游中断`)
          else res.destroy()
        })
        upRes.on('end', () => {
          const status = upRes.statusCode ?? 502
          if (status >= 400) {
            // 错误响应本来就是 OpenAI 的 JSON 错误体，原样交出去。
            writeJson(res, status, { error: { message: Buffer.concat(chunks).toString('utf8').slice(0, 2000), type: 'upstream_error' } })
            return
          }
          const parsed = aggregateSse(Buffer.concat(chunks).toString('utf8'))
          writeJson(res, status, parsed)
        })
      },
    )

    upReq.on('error', (error) => {
      logger?.warn?.(`[local-wb-endpoint] ${entry.label}转发失败：${error?.message ?? error}`)
      if (!res.headersSent) {
        writeError(res, 502, 'proxy_upstream_error', `${entry.label}上游连不上：${String(error?.message ?? error)}`)
      } else res.destroy()
    })

    // 酒馆那头断了（比如用户点了停止），上游也要停。
    res.on('close', () => {
      if (!upReq.destroyed) upReq.destroy()
    })

    upReq.end(body)
  })()
}

// ── 起端口 ───────────────────────────────────────────────────────────────

function startProxy(entry, llm, logger) {
  const st = state.get(entry.provider)
  let timer = null

  const server = createServer((req, res) => {
    forward(entry, llm, req, res, logger).catch((error) => {
      if (!res.headersSent) {
        if (error?.code === 'BODY_TOO_LARGE') {
          writeError(res, 413, 'request_too_large', '这次请求太大了（超过 64MB），先精简一下上下文。')
        } else {
          writeError(res, 500, 'proxy_internal', String(error?.message ?? error))
        }
      } else res.destroy()
    })
  })

  // 模型生成可能很久，不要被 socket 空闲超时掐掉。
  server.timeout = 0
  server.requestTimeout = 0

  const bind = () => {
    server.listen(entry.port, '127.0.0.1')
  }

  server.on('listening', () => {
    st.bound = true
    st.error = ''
    st.at = Date.now()
    logger?.info?.(`[local-wb-endpoint] ${entry.label}固定端口已就绪：http://127.0.0.1:${entry.port}/v1`)
  })

  server.on('error', (error) => {
    st.bound = false
    if (error?.code === 'EADDRINUSE') {
      st.error = `端口 ${entry.port} 被别的程序占用了`
      logger?.error?.(`[local-wb-endpoint] ${entry.label}端口 ${entry.port} 被占用，${REBIND_DELAY_MS / 1000} 秒后重试`)
    } else {
      st.error = `监听失败：${error?.code ?? error?.message ?? error}`
      logger?.error?.(`[local-wb-endpoint] ${entry.label}监听失败：${String(error?.message ?? error)}`)
    }
    st.at = Date.now()
    if (timer === null) {
      timer = setTimeout(() => {
        timer = null
        bind()
      }, REBIND_DELAY_MS)
      timer.unref?.()
    }
  })

  bind()

  return () => {
    if (timer !== null) {
      clearTimeout(timer)
      timer = null
    }
    try {
      server.close()
      // 长连接不主动断的话，close() 会一直挂着；卸载插件时一并掐掉。
      server.closeAllConnections?.()
    } catch {
      /* 已经关了 */
    }
    st.bound = false
  }
}

// ── 插件入口 ─────────────────────────────────────────────────────────────

export function apply(ctx) {
  const llm = ctx.llm
  const logger = ctx.logger

  // 代理和 dshGo 桥接无关：没装桥接的纯网页主机也该能转发。
  ctx.effect(() => {
    const stops = PROXIES.map((entry) => startProxy(entry, llm, logger))
    return () => {
      for (const stop of stops) stop()
      logger?.info?.('[local-wb-endpoint] 固定端口代理已停止')
    }
  })

  ctx.inject(['dshGo'], (ctx) => {
    const zh = (event) => !String(event?.locale).startsWith('en')

    /** 地址胶囊：复制固定端口，不依赖 wb 现在是什么端口。 */
    const copyUrl = (entry) => (scope, event) => {
      const st = state.get(entry.provider)
      const url = `http://127.0.0.1:${entry.port}/v1`
      const toast = st?.bound === true
        ? (zh(event) ? `已复制${entry.label}地址` : `${entry.label} URL copied`)
        : (zh(event) ? `已复制，但端口 ${entry.port} 还没起来` : `Copied; port ${entry.port} is not up`)
      return { copy: url, toast }
    }

    /** 密钥：代理会自己补真实密钥，这里给一个方便填的当前值。 */
    const copyKey = (entry) => async (scope, event) => {
      const found = await readEndpoint(llm, entry.provider)
      if (found === null) {
        return {
          toast: zh(event)
            ? `${entry.label}还没就绪，先启用 WorkBuddy`
            : `${entry.label} is not ready`,
        }
      }
      return {
        copy: found.token,
        toast: zh(event) ? `已复制${entry.label}密钥` : `${entry.label} key copied`,
      }
    }

    ctx.dshGo.on('copy-cn', copyUrl(PROXIES[0]))
    ctx.dshGo.on('copy-global', copyUrl(PROXIES[1]))

    // 面板：两个端口各一行，顺带给出地址和密钥。
    ctx.dshGo.panel('status', {
      view: (scope, caps) => {
        const en = String(caps?.locale).startsWith('en')
        return {
          type: 'stack',
          title: en ? 'Fixed-port proxy' : '固定端口代理',
          children: [
            {
              type: 'text',
              text: en
                ? 'Put the URL in the tavern channel; the key may be anything — the proxy fills in the real one.'
                : '酒馆里 Base URL 填下面的地址；Key 随便填，代理会自动换成当前真实密钥。',
            },
            { type: 'keyValue', items: { $: 'data.rows' } },
            {
              type: 'actions',
              items: [
                { label: en ? 'Copy CN URL' : '复制国内地址', action: 'copy-cn', style: 'primary' },
                { label: en ? 'Copy Intl URL' : '复制国际地址', action: 'copy-global' },
                { label: en ? 'Copy CN key' : '复制国内密钥', action: 'key-cn' },
                { label: en ? 'Copy Intl key' : '复制国际密钥', action: 'key-global' },
              ],
            },
          ],
        }
      },
      data: (scope, emit, caps) => {
        const en = String(caps?.locale).startsWith('en')
        const build = async () => {
          const rows = []
          for (const entry of PROXIES) {
            const st = state.get(entry.provider)
            const found = await readEndpoint(llm, entry.provider)
            const where = st?.bound !== true
              ? (st?.error || (en ? 'not listening' : '端口没起来'))
              : (found === null ? (en ? 'listening, upstream not ready' : '端口正常，上游未就绪') : (en ? 'listening, upstream ok' : '端口正常，上游正常'))
            rows.push([`${entry.label} · ${entry.port}`, `http://127.0.0.1:${entry.port}/v1`])
            rows.push([`${entry.label}${en ? ' state' : '状态'}`, where])
          }
          emit({ rows })
        }
        build()
        const timer = setInterval(build, 5000)
        timer.unref?.()
        return () => clearInterval(timer)
      },
      actions: {
        'copy-cn': copyUrl(PROXIES[0]),
        'copy-global': copyUrl(PROXIES[1]),
        'key-cn': copyKey(PROXIES[0]),
        'key-global': copyKey(PROXIES[1]),
      },
    })
  })
}
