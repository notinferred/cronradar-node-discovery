'use strict'

const https = require('node:https')
const { EventEmitter } = require('node:events')

process.env.CRONRADAR_API_KEY = 'ck_app_test_secret'

// Long enough for node-cron's one-second sync debounce.
const WAIT_TIMEOUT_MS = 3000

/**
 * Replaces https.request, which the cronradar base SDK calls, so no request leaves the process.
 * `respond` returns a status code or an Error for each recorded request.
 * `requests.waitFor(description, isDone)` resolves once `isDone(requests)` holds, checked at once
 * and after each response is delivered, and rejects naming `description` if that takes too long.
 */
function mockHttp(t, respond = () => 200) {
  const requests = []
  const waiters = new Set()
  const checkWaiters = () => {
    for (const waiter of waiters) waiter()
  }
  requests.waitFor = (description, isDone, timeoutMs = WAIT_TIMEOUT_MS) =>
    new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        waiters.delete(check)
        const received = requests.map((r) => `${r.method} ${r.path}`).join(', ') || 'nothing'
        reject(new Error(`Timed out after ${timeoutMs} ms waiting for ${description}; received: ${received}`))
      }, timeoutMs)
      const check = () => {
        if (!isDone(requests)) return
        waiters.delete(check)
        clearTimeout(timer)
        resolve()
      }
      waiters.add(check)
      check()
    })
  t.mock.method(https, 'request', (options, callback) => {
    const request = new EventEmitter()
    let body = ''
    request.write = (chunk) => {
      body += chunk
    }
    request.destroy = () => {}
    request.end = () => {
      const url = new URL(options.path, 'https://cron.life')
      const record = {
        method: options.method,
        path: url.pathname,
        query: Object.fromEntries(url.searchParams),
        headers: options.headers,
        body: body ? JSON.parse(body) : undefined,
      }
      requests.push(record)
      setImmediate(() => {
        const outcome = respond(record)
        if (outcome instanceof Error) {
          request.emit('error', outcome)
        } else {
          const response = new EventEmitter()
          response.statusCode = outcome
          response.headers = {}
          callback(response)
          response.emit('end')
        }
        checkWaiters()
      })
    }
    return request
  })
  return requests
}

/** Collects stderr lines written through console.error. */
function captureErrors(t) {
  const lines = []
  t.mock.method(console, 'error', (...args) => lines.push(args.join(' ')))
  return lines
}

const syncs = (requests) => requests.filter((r) => r.path === '/api/v1/sync')
const pings = (requests) =>
  requests
    .filter((r) => r.path.startsWith('/api/v1/ping/'))
    .map((r) => {
      const [, , , , key, , event] = r.path.split('/')
      return { key: decodeURIComponent(key), event: event ?? 'heartbeat', query: r.query }
    })

module.exports = { mockHttp, captureErrors, syncs, pings }
