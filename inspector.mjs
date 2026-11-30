#!/usr/bin/env node
/*
 * Request inspector
 *
 * Attaches to a running Node process through its --inspect port and shows, for each incoming HTTP request:
 *   - total duration and status
 *   - every outgoing HTTP call (http/https, and fetch/undici) made while handling it, with timings
 *   - every Express res.render() call, with the template context (full context dumped to a JSON file)
 *
 * Nothing is added to the app's code: a small hook is injected at runtime via Runtime.evaluate and reports
 * back through a Runtime binding. It is re-injected automatically when the process restarts; if the process
 * stops and doesn't come back within a few seconds, the inspector exits too (unless --keep-alive).
 *
 * The same data is served as a live web page on http://127.0.0.1:9300 (see ui.html).
 *
 * Usage: node inspector.mjs [--port 9229] [--host 127.0.0.1] [--ignore '<regex>'] [--dumps <dir>]
 *                           [--web-port 9300] [--web-only] [--keep-alive]
 * Requires Node 22.4+ (global WebSocket, process.getBuiltinModule).
 */
import fs from 'node:fs'
import http from 'node:http'
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import { parseArgs } from 'node:util'

const { values: opts } = parseArgs({
  options: {
    port: { type: 'string', default: '9229' },
    host: { type: 'string', default: '127.0.0.1' },
    ignore: { type: 'string', default: '^/(assets|favicon\\.ico|health|ping|info|metrics)' },
    dumps: { type: 'string', default: path.join(path.dirname(fileURLToPath(import.meta.url)), 'dumps') },
    'web-port': { type: 'string', default: '9300' },
    'web-only': { type: 'boolean', default: false },
    'keep-alive': { type: 'boolean', default: false },
  },
})
const tui = !opts['web-only']
const webUrl = `http://127.0.0.1:${opts['web-port']}`

const BINDING = '__requestInspectorEmit'
const MAX_HISTORY = 50
const MAX_BACKGROUND_CALLS = 200
const EXIT_GRACE_MS = 10_000 // long enough for a watcher (nodemon, esbuild) to restart the process
const ignoreRe = new RegExp(opts.ignore)
const runDumpDir = path.join(opts.dumps, new Date().toISOString().replace(/[:.]/g, '-'))

// ---------------------------------------------------------------------------------------------------------------
// Injected hook: runs inside the inspected process, so it must only rely on globals.
// ---------------------------------------------------------------------------------------------------------------
function hook(binding) {
  if (globalThis.__requestInspectorInstalled) return 'already installed'
  globalThis.__requestInspectorInstalled = true

  const dc = process.getBuiltinModule('node:diagnostics_channel')
  const { AsyncLocalStorage } = process.getBuiltinModule('node:async_hooks')
  const { performance } = process.getBuiltinModule('node:perf_hooks')
  const als = new AsyncLocalStorage()
  const now = () => performance.timeOrigin + performance.now()
  const emit = msg => {
    try {
      globalThis[binding]?.(JSON.stringify(msg))
    } catch {
      // inspector session gone
    }
  }
  let seq = 0

  // Incoming requests: the id is stored in async context so outgoing calls and renders can be attributed to it
  dc.subscribe('http.server.request.start', ({ request, response }) => {
    const id = ++seq
    als.enterWith(id)
    emit({ t: 'in-start', id, method: request.method, url: request.url, ts: now() })
    response.once('close', () =>
      emit({ t: 'in-end', id, status: response.statusCode, aborted: !response.writableFinished, ts: now() }),
    )
  })

  // Outgoing calls
  const calls = new WeakMap()
  const callStart = (key, method, url) => {
    const call = { id: ++seq, status: null }
    calls.set(key, call)
    emit({ t: 'out-start', id: call.id, parent: als.getStore() ?? null, method, url, ts: now() })
    return call
  }
  const callEnd = (key, extra) => {
    const call = calls.get(key)
    if (!call) return
    calls.delete(key)
    emit({ t: 'out-end', id: call.id, status: call.status, ...extra, ts: now() })
  }
  const errorMessage = error => String(error?.message ?? error)

  dc.subscribe('http.client.request.start', ({ request }) => {
    const host = request.getHeader('host') ?? request.host
    const call = callStart(request, request.method, `${request.protocol}//${host}${request.path}`)
    request.once('close', () => {
      if (call.status == null) callEnd(request, { error: 'closed without response' })
    })
  })
  dc.subscribe('http.client.response.finish', ({ request, response }) => {
    const call = calls.get(request)
    if (call) call.status = response.statusCode
    const done = () => callEnd(request, {})
    response.once('end', done)
    response.once('close', done)
  })
  dc.subscribe('http.client.request.error', ({ request, error }) => callEnd(request, { error: errorMessage(error) }))

  dc.subscribe('undici:request:create', ({ request }) =>
    callStart(request, request.method, `${request.origin}${request.path}`),
  )
  dc.subscribe('undici:request:headers', ({ request, response }) => {
    const call = calls.get(request)
    if (call) call.status = response.statusCode
  })
  dc.subscribe('undici:request:trailers', ({ request }) => callEnd(request, {}))
  dc.subscribe('undici:request:error', ({ request, error }) => callEnd(request, { error: errorMessage(error) }))

  // Template renders
  const SECRET = /token|password|secret|cookie|authori[sz]ation|csrf/i
  const describe = v => {
    if (v === null) return 'null'
    if (Array.isArray(v)) return `Array(${v.length})`
    if (v instanceof Date) return Number.isNaN(v.getTime()) ? 'Invalid Date' : `Date ${v.toISOString()}`
    switch (typeof v) {
      case 'string':
        return JSON.stringify(v.length > 60 ? `${v.slice(0, 60)}…` : v)
      case 'function':
        return `ƒ ${v.name || 'anonymous'}`
      case 'object': {
        const keys = Object.keys(v)
        return `{ ${keys.slice(0, 6).join(', ')}${keys.length > 6 ? ', …' : ''} }`
      }
      default:
        return String(v)
    }
  }
  const clone = (v, depth, seen) => {
    if (typeof v === 'function') return `[Function ${v.name || 'anonymous'}]`
    if (typeof v === 'bigint' || typeof v === 'symbol') return v.toString()
    if (v === null || typeof v !== 'object') return v
    if (v instanceof Date) return Number.isNaN(v.getTime()) ? 'Invalid Date' : v.toISOString()
    if (seen.has(v)) return '[Circular]'
    if (depth > 8) return '[Max depth]'
    seen.add(v)
    let out
    if (Array.isArray(v)) {
      out = v.slice(0, 200).map(x => clone(x, depth + 1, seen))
      if (v.length > 200) out.push(`… ${v.length - 200} more`)
    } else {
      out = {}
      for (const k of Object.keys(v)) {
        try {
          out[k] = SECRET.test(k) ? '[redacted]' : clone(v[k], depth + 1, seen)
        } catch (e) {
          out[k] = `[Error: ${e.message}]`
        }
      }
    }
    seen.delete(v)
    return out
  }

  const patchRender = attempt => {
    let express
    try {
      express = process.mainModule?.require('express')
    } catch {
      // not resolvable (yet)
    }
    const proto = express?.response
    if (!proto?.render) {
      if (attempt < 20) setTimeout(() => patchRender(attempt + 1), 500).unref()
      else emit({ t: 'note', msg: 'Express not found: template capture disabled' })
      return
    }
    const render = proto.render
    proto.render = function inspectedRender(view, options) {
      try {
        const context = { ...this.app?.locals, ...this.locals, ...(options && typeof options === 'object' ? options : {}) }
        delete context.settings
        delete context._locals
        emit({
          t: 'render',
          parent: als.getStore() ?? null,
          view,
          ts: now(),
          keys: Object.keys(context)
            .sort()
            .map(k => [k, SECRET.test(k) ? '[redacted]' : describe(context[k])]),
          context: clone(context, 0, new WeakSet()),
        })
      } catch (e) {
        emit({ t: 'note', msg: `render capture failed: ${e.message}` })
      }
      // eslint-disable-next-line prefer-rest-params
      return render.apply(this, arguments)
    }
  }
  patchRender(0)

  return 'installed'
}

// ---------------------------------------------------------------------------------------------------------------
// State
// ---------------------------------------------------------------------------------------------------------------
let gen = 0
let status = 'waiting'
let pid = null
const history = [] // newest first
const requestsByKey = new Map()
const pendingCalls = new Map()
const ignored = new Set()
const background = { key: 'bg', calls: [], renders: [] }
const notes = []
let selected = 0
let showBackground = false
let sortBy = 'start'
let dumpSeq = 0
const dumpFiles = new Map() // dump id -> context JSON file

const note = msg => {
  notes.push(`${new Date().toLocaleTimeString('en-GB')} ${msg}`)
  if (notes.length > 20) notes.shift()
  if (!tui) console.log(msg)
}

function clearAll() {
  for (const r of history) forget(r)
  history.length = 0
  background.calls.length = 0
  background.renders.length = 0
  selected = 0
}

function forget(req) {
  requestsByKey.delete(req.key)
  for (const call of req.calls) pendingCalls.delete(call.key)
}

function handle(m) {
  const key = id => `${gen}:${id}`
  const ownerOf = parent => {
    if (parent == null) return background
    return requestsByKey.get(key(parent)) // undefined for ignored or evicted requests
  }

  switch (m.t) {
    case 'in-start': {
      if (ignoreRe.test(m.url)) {
        if (ignored.size > 1000) ignored.clear()
        ignored.add(key(m.id))
        return
      }
      const req = { key: key(m.id), method: m.method, url: m.url, start: m.ts, end: null, status: null }
      Object.assign(req, { calls: [], renders: [], time: Date.now() })
      requestsByKey.set(req.key, req)
      history.unshift(req)
      if (selected > 0) selected++
      while (history.length > MAX_HISTORY) forget(history.pop())
      break
    }
    case 'in-end': {
      const req = requestsByKey.get(key(m.id))
      if (req) Object.assign(req, { end: m.ts, status: m.status, aborted: m.aborted })
      break
    }
    case 'out-start': {
      const owner = ownerOf(m.parent)
      if (!owner) return
      const call = { key: key(m.id), method: m.method, url: m.url, start: m.ts, end: null, status: null, error: null }
      owner.calls.push(call)
      pendingCalls.set(call.key, call)
      if (owner === background && background.calls.length > MAX_BACKGROUND_CALLS) {
        pendingCalls.delete(background.calls.shift().key)
      }
      break
    }
    case 'out-end': {
      const call = pendingCalls.get(key(m.id))
      if (!call) return
      Object.assign(call, { end: m.ts, status: m.status ?? null, error: m.error ?? null })
      pendingCalls.delete(call.key)
      break
    }
    case 'render': {
      const owner = ownerOf(m.parent)
      if (!owner) return
      const dumpId = ++dumpSeq
      const file = path.join(runDumpDir, `${String(dumpId).padStart(4, '0')}-${String(m.view).replace(/[^\w-]+/g, '_')}.json`)
      try {
        fs.mkdirSync(runDumpDir, { recursive: true })
        fs.writeFileSync(file, JSON.stringify(m.context, null, 2))
        dumpFiles.set(dumpId, file)
      } catch (e) {
        note(`context dump failed: ${e.message}`)
      }
      owner.renders.push({ view: m.view, keys: m.keys, file, dumpId })
      break
    }
    case 'note':
      note(m.msg)
      break
    default:
  }
}

// ---------------------------------------------------------------------------------------------------------------
// Inspector connection
// ---------------------------------------------------------------------------------------------------------------
const delay = ms => new Promise(resolve => setTimeout(resolve, ms))

async function connectLoop() {
  let lostAt = null // when the last session ended; null until we've been connected once
  for (;;) {
    try {
      const targets = await (await fetch(`http://${opts.host}:${opts.port}/json/list`)).json()
      const target = targets.find(t => t.webSocketDebuggerUrl)
      if (target) {
        await session(target.webSocketDebuggerUrl)
        lostAt = Date.now()
      }
    } catch {
      // process not up yet
    }
    if (status !== 'waiting') {
      status = 'waiting'
      pid = null
      changed()
    }
    if (!opts['keep-alive'] && lostAt && Date.now() - lostAt > EXIT_GRACE_MS) quit()
    await delay(1000)
  }
}

function session(url) {
  return new Promise(resolve => {
    const ws = new WebSocket(url)
    const pending = new Map()
    let nextId = 0
    const send = (method, params = {}) =>
      new Promise((res, rej) => {
        const id = ++nextId
        pending.set(id, { res, rej })
        ws.send(JSON.stringify({ id, method, params }))
      })

    ws.onopen = async () => {
      gen++
      try {
        await send('Runtime.enable')
        await send('Runtime.addBinding', { name: BINDING })
        // Without this, an exiting process hangs on "Waiting for the debugger to disconnect..."
        await send('NodeRuntime.notifyWhenWaitingForDisconnect', { enabled: true }).catch(() => {})
        const installed = await send('Runtime.evaluate', {
          expression: `(${hook})(${JSON.stringify(BINDING)})`,
          returnByValue: true,
        })
        if (installed.exceptionDetails) {
          throw new Error(installed.exceptionDetails.exception?.description ?? installed.exceptionDetails.text)
        }
        pid = (await send('Runtime.evaluate', { expression: 'process.pid', returnByValue: true })).result.value
        status = 'connected'
        note(`hook ${installed.result.value} in pid ${pid}`)
      } catch (e) {
        status = 'error'
        note(`injection failed: ${e.message}`)
      }
      changed()
    }
    ws.onmessage = ({ data }) => {
      const msg = JSON.parse(data)
      if (msg.id) {
        const p = pending.get(msg.id)
        pending.delete(msg.id)
        if (msg.error) p?.rej(new Error(msg.error.message))
        else p?.res(msg.result)
      } else if (msg.method === 'Runtime.bindingCalled' && msg.params.name === BINDING) {
        handle(JSON.parse(msg.params.payload))
        changed()
      } else if (msg.method === 'NodeRuntime.waitingForDisconnect') {
        ws.close()
      }
    }
    ws.onerror = () => {} // onclose follows
    ws.onclose = () => {
      if (status === 'connected') note('process disconnected')
      resolve()
    }
  })
}

// ---------------------------------------------------------------------------------------------------------------
// Terminal UI
// ---------------------------------------------------------------------------------------------------------------
const sgr = (on, off) => t => `\x1b[${on}m${t}\x1b[${off}m`
const c = {
  bold: sgr(1, 22),
  dim: sgr(2, 22),
  inverse: sgr(7, 27),
  red: sgr(31, 39),
  green: sgr(32, 39),
  yellow: sgr(33, 39),
  cyan: sgr(36, 39),
}

// Truncate to a visible width, keeping escape sequences intact
function fit(s, width) {
  let out = ''
  let n = 0
  for (let i = 0; i < s.length; i++) {
    if (s[i] === '\x1b') {
      const j = s.indexOf('m', i)
      out += s.slice(i, j + 1)
      i = j
    } else if (n < width) {
      out += s[i]
      n++
    }
  }
  return `${out}\x1b[0m`
}
const padEnd = (s, n) => (s.length > n ? `${s.slice(0, n - 1)}…` : s.padEnd(n))
const padStart = (s, n) => s.padStart(n)

const duration = x => (x.end ?? Date.now()) - x.start
const colorMs = (ms, text = `${Math.round(ms)} ms`) => {
  if (ms > 1000) return c.red(text)
  if (ms > 300) return c.yellow(text)
  return c.green(text)
}
const colorStatus = (st, text = String(st ?? '…')) => {
  if (st == null) return c.dim(text)
  return st >= 400 ? c.red(text) : c.green(text)
}

// Total time where at least one call was in flight
function wallTime(calls) {
  const intervals = calls.map(x => [x.start, x.end ?? Date.now()]).sort((a, b) => a[0] - b[0])
  let total = 0
  let current = null
  for (const [s, e] of intervals) {
    if (!current || s > current[1]) {
      if (current) total += current[1] - current[0]
      current = [s, e]
    } else current[1] = Math.max(current[1], e)
  }
  return current ? total + current[1] - current[0] : 0
}

function detailLines(req, W) {
  const out = []
  if (req === background) {
    out.push(`${c.bold('Background calls')} ${c.dim('(not attributed to an incoming request)')}`)
  } else {
    const total = req.end ? colorMs(duration(req)) : c.dim(`${Math.round(duration(req))} ms…`)
    out.push(`${c.bold(`${req.method} ${req.url}`)}  ${colorStatus(req.status)}  total ${total}${req.aborted ? c.red('  aborted') : ''}`)
  }
  const sum = req.calls.reduce((acc, x) => acc + duration(x), 0)
  out.push(
    c.dim(
      `${req.calls.length} API calls · sum ${Math.round(sum)} ms · wall ${Math.round(wallTime(req.calls))} ms · ` +
        `${req.renders.length} template(s) · sorted by ${sortBy}`,
    ),
  )
  out.push('')

  if (req.calls.length) {
    const barW = Math.max(10, Math.min(40, Math.floor(W / 4)))
    const urlW = Math.max(20, W - (8 + 8 + 7 + 7 + barW + 4))
    const origin = req.start ?? Math.min(...req.calls.map(x => x.start))
    const last = Math.max(req.end ?? 0, ...req.calls.map(x => x.end ?? Date.now()))
    const span = Math.max(last - origin, 1)
    out.push(c.dim(`${padStart('ms', 7)} ${padStart('+start', 7)} ${padEnd('status', 6)} ${padEnd('method', 6)} ${padEnd('url', urlW)} timeline`))
    const sorted = [...req.calls].sort(sortBy === 'duration' ? (a, b) => duration(b) - duration(a) : (a, b) => a.start - b.start)
    // Calls whose method + full URL were already called earlier in this request
    const repeated = new Set()
    const seen = new Set()
    for (const x of [...req.calls].sort((a, b) => a.start - b.start)) {
      const sig = `${x.method} ${x.url}`
      if (seen.has(sig)) repeated.add(x)
      seen.add(sig)
    }
    if (repeated.size) out.splice(1, 0, c.yellow(`${repeated.size} repeated call(s) (marked ↻)`))
    for (const x of sorted) {
      const from = Math.min(barW - 1, Math.floor(((x.start - origin) / span) * barW))
      const to = Math.max(from + 1, Math.min(barW, Math.ceil((((x.end ?? Date.now()) - origin) / span) * barW)))
      const bar = c.dim('·'.repeat(from)) + c.cyan('█'.repeat(to - from)) + c.dim('·'.repeat(barW - to))
      const ms = x.end ? colorMs(duration(x), padStart(String(Math.round(duration(x))), 7)) : c.dim(padStart('…', 7))
      const st = x.error ? c.red(padEnd('ERR', 6)) : colorStatus(x.status, padEnd(String(x.status ?? '…'), 6))
      const url = `${repeated.has(x) ? '↻ ' : ''}${x.url.replace(/^https?:\/\//, '')}`
      const urlCell = repeated.has(x) ? c.yellow(padEnd(url, urlW)) : padEnd(url, urlW)
      out.push(`${ms} ${c.dim(padStart(`+${Math.round(x.start - origin)}`, 7))} ${st} ${padEnd(x.method, 6)} ${urlCell} ${bar}`)
      if (x.error) out.push(c.red(`        ↳ ${x.error}`))
    }
    out.push('')
  }

  for (const r of req.renders) {
    const file = path.relative(process.cwd(), r.file)
    out.push(`${c.bold('Template')} ${c.cyan(r.view)}  ${c.dim(`${r.keys.length} context keys → ${file.length < r.file.length ? file : r.file}`)}`)
    const keyW = Math.min(30, Math.max(...r.keys.map(([k]) => k.length)))
    for (const [k, desc] of r.keys) out.push(`  ${padEnd(k, keyW)}  ${c.dim(desc)}`)
    out.push('')
  }
  return out
}

function historyLines(W) {
  const out = [c.dim('─'.repeat(W)), `${c.bold('History')} ${c.dim(`(${history.length}, newest first)`)}`]
  const n = Math.min(history.length, 8)
  const first = Math.max(0, Math.min(selected - 3, history.length - n))
  for (let i = first; i < first + n; i++) {
    const r = history[i]
    const isSelected = i === selected && !showBackground
    const ms = r.end ? padStart(`${Math.round(duration(r))} ms`, 9) : padStart('…', 9)
    const line =
      `${isSelected ? '›' : ' '} ${new Date(r.time).toLocaleTimeString('en-GB')}${padEnd(String(r.status ?? '…'), 4)}` +
      `${ms}  ${padStart(String(r.calls.length), 3)} calls  ${r.method} ${r.url}`
    out.push(isSelected ? c.inverse(line) : line)
  }
  out.push(c.dim(`${showBackground ? '›' : ' '} background calls: ${background.calls.length}`))
  return out
}

function draw() {
  if (!tui) return
  const W = process.stdout.columns || 120
  const H = process.stdout.rows || 40
  const conn = {
    connected: c.green(`● connected (pid ${pid})`),
    waiting: c.yellow(`○ waiting for ${opts.host}:${opts.port}`),
    error: c.red('● connected, hook failed (see notes)'),
  }[status]
  const keys = c.dim('↑↓/jk select · s sort · b background · c clear · q quit')
  const head = [`${c.bold('Request inspector')}  ${conn}  ${c.cyan(webUrl)}  ${keys}`, c.dim('─'.repeat(W))]

  const req = showBackground ? background : history[selected]
  const detail = req ? detailLines(req, W) : [c.dim('Reload a page in your browser…')]
  const hist = historyLines(W)
  const noteLines = notes.slice(-2).map(n => c.dim(n))
  const room = Math.max(0, H - head.length - hist.length - noteLines.length)
  if (detail.length > room) {
    detail.length = Math.max(0, room - 1)
    detail.push(c.dim('… (enlarge the terminal to see more)'))
  }
  while (detail.length < room) detail.push('')

  const lines = [...head, ...detail, ...hist, ...noteLines].slice(0, H)
  process.stdout.write(`\x1b[H${lines.map(l => `${fit(l, W)}\x1b[K`).join('\n')}\x1b[J`)
}

let drawTimer = null
function scheduleDraw() {
  drawTimer ??= setTimeout(() => {
    drawTimer = null
    draw()
  }, 50)
}

// ---------------------------------------------------------------------------------------------------------------
// Web UI: ui.html, with live state pushed over server-sent events
// ---------------------------------------------------------------------------------------------------------------
const sseClients = new Set()
const snapshot = () => JSON.stringify({ status, pid, notes, background, history })

let broadcastTimer = null
function scheduleBroadcast() {
  if (!sseClients.size) return
  broadcastTimer ??= setTimeout(() => {
    broadcastTimer = null
    const data = `data: ${snapshot()}\n\n`
    for (const client of sseClients) client.write(data)
  }, 100)
}

function changed() {
  scheduleDraw()
  scheduleBroadcast()
}

const server = http.createServer((req, res) => {
  const { pathname } = new URL(req.url, webUrl)
  if (pathname === '/') {
    res.writeHead(200, { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-store' })
    fs.createReadStream(new URL('./ui.html', import.meta.url)).pipe(res)
  } else if (pathname === '/events') {
    res.writeHead(200, { 'content-type': 'text/event-stream', 'cache-control': 'no-store' })
    res.write(`data: ${snapshot()}\n\n`)
    sseClients.add(res)
    req.on('close', () => sseClients.delete(res))
  } else if (pathname.startsWith('/context/') && dumpFiles.has(Number(pathname.slice(9)))) {
    res.writeHead(200, { 'content-type': 'application/json; charset=utf-8' })
    fs.createReadStream(dumpFiles.get(Number(pathname.slice(9)))).pipe(res)
  } else if (pathname === '/clear' && req.method === 'POST') {
    clearAll()
    changed()
    res.writeHead(204).end()
  } else {
    res.writeHead(404).end()
  }
})
server.on('error', e => {
  note(`web UI unavailable: ${e.message}`)
  changed()
})
server.listen(Number(opts['web-port']), '127.0.0.1', () => {
  if (!tui) console.log(`Request inspector web UI: ${webUrl}`)
})

// ---------------------------------------------------------------------------------------------------------------
// Terminal UI wiring
// ---------------------------------------------------------------------------------------------------------------
function quit() {
  if (tui) process.stdout.write('\x1b[?25h\x1b[?1049l')
  process.exit(0)
}

if (tui) {
  process.stdout.write('\x1b[?1049h\x1b[?25l')
  process.on('exit', () => process.stdout.write('\x1b[?25h\x1b[?1049l'))
  process.stdout.on('resize', draw)
  setInterval(draw, 500)
}

if (tui && process.stdin.isTTY) {
  process.stdin.setRawMode(true)
  process.stdin.setEncoding('utf8')
  process.stdin.on('data', keys => {
    switch (keys) {
      case 'q':
      case '\x03':
        quit()
        break
      case '\x1b[A':
      case 'k':
        showBackground = false
        selected = Math.max(0, selected - 1)
        break
      case '\x1b[B':
      case 'j':
        showBackground = false
        selected = Math.max(0, Math.min(history.length - 1, selected + 1))
        break
      case 's':
        sortBy = sortBy === 'duration' ? 'start' : 'duration'
        break
      case 'b':
        showBackground = !showBackground
        break
      case 'c':
        clearAll()
        scheduleBroadcast()
        break
      default:
    }
    draw()
  })
}

draw()
connectLoop()
