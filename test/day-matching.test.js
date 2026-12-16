'use strict'

const test = require('node:test')
const assert = require('node:assert/strict')
const { EventEmitter } = require('node:events')
const cronradar = require('cronradar')
const { mockHttp, captureErrors } = require('./helpers')
const { monitorNodeCron, monitorBullMQ } = require('../dist')

// The base SDK decides what reaches the wire, so these tests check what is handed to it.
function spyOnBaseSdk(t) {
  const syncedMonitors = []
  const startOptions = []
  t.mock.method(cronradar, 'syncMonitors', async (monitors) => {
    syncedMonitors.push(...monitors)
  })
  t.mock.method(cronradar, 'startJob', async (key, options) => {
    startOptions.push(options)
  })
  t.mock.method(cronradar, 'completeJob', async () => {})
  return { syncedMonitors, startOptions }
}

test('node-cron monitors are synced and started with dayMatching both', async (t) => {
  mockHttp(t)
  captureErrors(t)
  const { syncedMonitors, startOptions } = spyOnBaseSdk(t)
  const tasks = []
  const cron = {
    validate: () => true,
    schedule: (expression, func, options) => {
      const task = { func, options, start() {}, stop() {}, destroy() {} }
      tasks.push(task)
      return task
    },
    getTasks: () => new Map(),
  }
  const monitored = monitorNodeCron(cron)
  const task = monitored.schedule('0 9 1 * 1', async () => {}, { name: 'first-monday-ish' })
  await task.func({})
  await new Promise((resolve) => setTimeout(resolve, 1200))

  assert.equal(startOptions.length, 1)
  assert.ok(startOptions[0].runId)
  assert.equal(startOptions[0].schedule, '0 9 1 * 1')
  assert.equal(startOptions[0].dayMatching, 'both')
  assert.ok(syncedMonitors.length > 0)
  assert.ok(syncedMonitors.every((m) => m.dayMatching === 'both'))
})

test('BullMQ monitors carry no dayMatching, so CronRadar uses the either-field rule', async (t) => {
  mockHttp(t)
  captureErrors(t)
  const { syncedMonitors, startOptions } = spyOnBaseSdk(t)
  const queue = { name: 'mail', getJobSchedulers: async () => [{ key: 'digest', name: 'send', pattern: '30 7 1 * 1' }] }
  const worker = Object.assign(new EventEmitter(), { name: 'mail' })
  const monitoring = monitorBullMQ({ queues: [queue], workers: [worker] })
  await monitoring.synced
  const run = { id: 'repeat:digest:1', repeatJobKey: 'digest', attemptsMade: 0, opts: { attempts: 1 } }
  worker.emit('active', run, 'waiting')
  worker.emit('completed', run, 'done', 'active')
  for (let waited = 0; startOptions.length === 0 && waited < 2000; waited += 20) {
    await new Promise((resolve) => setTimeout(resolve, 20))
  }
  monitoring.stop()

  assert.equal(syncedMonitors.length, 1)
  assert.equal('dayMatching' in syncedMonitors[0], false)
  assert.equal(startOptions.length, 1)
  assert.ok(startOptions[0].runId)
  assert.equal(startOptions[0].schedule, '30 7 1 * 1')
  assert.equal('dayMatching' in startOptions[0], false)
})
