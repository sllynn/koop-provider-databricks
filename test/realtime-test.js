/*
  realtime-test.js

  Lakehouse//RT support: the Statement Execution API session (src/sea.js), the REST token provider
  (src/auth.js) and the engine selection and routing in src/connection.js. Everything is faked: no network.
  The messages Lakehouse//RT returns are the ones measured by GeoLakeLayers' test/rt-contract.mjs.
*/

const test = require('tape')
const { seaSession, toValue, parametersOf } = require('../src/sea')
const { tokenProvider } = require('../src/auth')
const connection = require('../src/connection')
const { ConnectionManager, settingsFrom } = connection
const { READ, REGULAR_ONLY, CALLER_ERROR, tableOf, refusalOf, KNOWN_UNSUPPORTED_FUNCTIONS } = connection._routing

const reply = (status, body) => Promise.resolve({ ok: status < 400, status, text: async () => JSON.stringify(body), json: async () => body })

// ============================================================================
// sea.js: Statement Execution API
// ============================================================================

test('sea.toValue converts JSON_ARRAY text by column type', t => {
  t.equal(toValue('42', 'LONG'), 42)
  t.equal(toValue('1.5', 'DOUBLE'), 1.5)
  t.equal(toValue('12.30', 'DECIMAL'), 12.3)
  t.equal(toValue('true', 'BOOLEAN'), true)
  t.equal(toValue('false', 'BOOLEAN'), false)
  t.equal(toValue(null, 'INT'), null)
  t.deepEqual(toValue('{"a":1}', 'STRUCT'), { a: 1 })
  t.deepEqual(toValue('[1,2]', 'ARRAY'), [1, 2])
  t.equal(toValue('2024-01-02 03:04:05', 'TIMESTAMP').toISOString(), '2024-01-02T03:04:05.000Z')
  t.equal(toValue('2024-01-02T03:04:05.000Z', 'TIMESTAMP').toISOString(), '2024-01-02T03:04:05.000Z')
  t.equal(toValue('2024-01-02', 'DATE').toISOString(), '2024-01-02T00:00:00.000Z')
  t.ok(Buffer.isBuffer(toValue('eA==', 'BINARY')))
  t.equal(toValue('{"type":"Point"}', 'STRING'), '{"type":"Point"}', 'ST_AsGeoJSON output stays text for the model to parse')
  t.deepEqual(parametersOf({ a: 1, b: null, c: 'x' }), [{ name: 'a', value: '1' }, { name: 'b' }, { name: 'c', value: 'x' }])
  t.end()
})

test('sea.seaSession posts the statement, polls while running, reads every chunk', async t => {
  const calls = []
  const responses = [
    reply(200, { statement_id: 's1', status: { state: 'RUNNING' } }),
    reply(200, { statement_id: 's1', status: { state: 'SUCCEEDED' }, manifest: { schema: { columns: [{ name: 'objectid', type_name: 'LONG' }, { name: '__geojson__', type_name: 'STRING' }] } }, result: { data_array: [['1', '{}']], next_chunk_internal_link: '/api/2.0/sql/statements/s1/result/chunks/1' } }),
    reply(200, { data_array: [['2', null]] })
  ]
  const fetchImpl = async (url, init) => { calls.push({ url, init }); return responses.shift() }
  const s = seaSession({ host: 'ws.example.com', token: 'tok', warehouseId: 'rt0000000000000a', fetchImpl, sleep: async () => {} })
  const op = await s.executeStatement('SELECT 1', { queryTimeout: 30, namedParameters: { p0: 'a' } })
  t.deepEqual(await op.fetchAll(), [{ objectid: 1, __geojson__: '{}' }, { objectid: 2, __geojson__: null }])
  const post = JSON.parse(calls[0].init.body)
  t.equal(calls[0].url, 'https://ws.example.com/api/2.0/sql/statements')
  t.equal(calls[0].init.headers.Authorization, 'Bearer tok')
  t.deepEqual([post.warehouse_id, post.statement, post.format, post.disposition], ['rt0000000000000a', 'SELECT 1', 'JSON_ARRAY', 'INLINE'])
  t.deepEqual(post.parameters, [{ name: 'p0', value: 'a' }])
  t.equal(calls[1].url, 'https://ws.example.com/api/2.0/sql/statements/s1')
  t.equal(calls[2].url, 'https://ws.example.com/api/2.0/sql/statements/s1/result/chunks/1')
  await op.close()
  await s.close()
  t.end()
})

test('sea.seaSession: failed statements, HTTP errors and timeouts (which cancel) throw', async t => {
  const one = body => seaSession({ host: 'h', token: 't', warehouseId: 'w', fetchImpl: async () => reply(200, body), sleep: async () => {} })
  try {
    await one({ statement_id: 's', status: { state: 'FAILED', error: { message: '[UNSUPPORTED_FEATURE] st_asgeojson', error_code: 'BAD_REQUEST' } } }).executeStatement('SELECT 1')
    t.fail('should throw')
  } catch (err) { t.ok(/UNSUPPORTED_FEATURE/.test(err.message), 'failed statement error carries the message') }
  try {
    await seaSession({ host: 'h', token: 't', warehouseId: 'w', fetchImpl: async () => reply(501, { message: 'Thrift not supported' }) }).executeStatement('SELECT 1')
    t.fail('should throw')
  } catch (err) { t.ok(/Thrift not supported/.test(err.message)); t.equal(err.status, 501) }
  const urls = []
  let now = 0
  const realNow = Date.now
  Date.now = () => now
  try {
    const s = seaSession({ host: 'h', token: 't', warehouseId: 'w', sleep: async () => { now += 2000 }, fetchImpl: async url => { urls.push(url); return reply(200, { statement_id: 's9', status: { state: 'RUNNING' } }) } })
    await s.executeStatement('SELECT 1', { queryTimeout: 5 })
    t.fail('should time out')
  } catch (err) { t.ok(/timed out after 5 s/.test(err.message)) } finally { Date.now = realNow }
  t.equal(urls[urls.length - 1], 'https://h/api/2.0/sql/statements/s9/cancel', 'a timed-out statement is cancelled')
  t.end()
})

// ============================================================================
// auth.js: bearer token for REST calls
// ============================================================================

test('auth.tokenProvider: a PAT is used as is', async t => {
  const get = tokenProvider({ host: 'h', token: 'dapi-test', fetchImpl: async () => { throw new Error('must not be called') } })
  t.equal(await get(), 'dapi-test')
  t.end()
})

test('auth.tokenProvider: a service principal token is fetched once, shared, and renewed before it expires', async t => {
  const calls = []
  let now = 1000000
  let n = 0
  const fetchImpl = async (url, init) => { calls.push({ url, init }); n++; return reply(200, { access_token: `tok${n}`, expires_in: 3600 }) }
  const get = tokenProvider({ host: 'ws.example.com', clientId: 'id', clientSecret: 'secret', fetchImpl, now: () => now })
  const [a, b] = await Promise.all([get(), get()])
  t.equal(a, 'tok1'); t.equal(b, 'tok1', 'concurrent callers share one request')
  t.equal(calls.length, 1)
  t.equal(calls[0].url, 'https://ws.example.com/oidc/v1/token')
  t.equal(calls[0].init.headers.Authorization, `Basic ${Buffer.from('id:secret').toString('base64')}`)
  t.equal(calls[0].init.body, 'grant_type=client_credentials&scope=all-apis')
  t.equal(await get(), 'tok1', 'cached')
  now += 3600 * 1000 - 30000
  t.equal(await get(), 'tok2', 'renewed a minute before expiry')
  t.end()
})

test('auth.tokenProvider: errors are explained, and missing credentials fail at first use', async t => {
  const get = tokenProvider({ host: 'h', clientId: 'id', clientSecret: 'bad', fetchImpl: async () => reply(401, { error: 'invalid_client', error_description: 'Client authentication failed' }) })
  try { await get(); t.fail('should throw') } catch (err) { t.ok(/HTTP 401.*Client authentication failed/.test(err.message)) }
  const none = tokenProvider({ host: 'h' })
  try { await none(); t.fail('should throw') } catch (err) { t.ok(/DATABRICKS_TOKEN/.test(err.message)) }
  t.end()
})

// ============================================================================
// connection.js: settings, routing rules, refusals
// ============================================================================

test('settingsFrom: explicit settings win; the Apps runtime variables fill in', t => {
  const s = settingsFrom({ DATABRICKS_SERVER_HOSTNAME: 'https://ws.example.com/', DATABRICKS_HTTP_PATH: '/sql/1.0/warehouses/reg000000000000b', DATABRICKS_REALTIME_WAREHOUSE_ID: ' rt0000000000000a ', DATABRICKS_TOKEN: 't' })
  t.equal(s.host, 'ws.example.com', 'scheme and trailing slash dropped')
  t.equal(s.boundWarehouseId, 'reg000000000000b', 'warehouse id read from the HTTP path')
  t.equal(s.realtimeWarehouseId, 'rt0000000000000a', 'trimmed')
  const apps = settingsFrom({ DATABRICKS_HOST: 'apps.example.com', DATABRICKS_WAREHOUSE_ID: 'abc123', DATABRICKS_CLIENT_ID: 'i', DATABRICKS_CLIENT_SECRET: 's' })
  t.equal(apps.host, 'apps.example.com')
  t.equal(apps.httpPath, '/sql/1.0/warehouses/abc123')
  t.equal(apps.boundWarehouseId, 'abc123')
  t.equal(apps.realtimeWarehouseId, null)
  const cluster = settingsFrom({ DATABRICKS_HTTP_PATH: 'sql/protocolv1/o/123/456' })
  t.equal(cluster.boundWarehouseId, null, 'a cluster path names no warehouse')
  t.equal(settingsFrom({ DATABRICKS_REALTIME_WAREHOUSE_ID: 'x; drop' }).realtimeWarehouseId, null, 'a malformed id is ignored')
  t.end()
})

test('routing rules: reads and metadata vs writes, table of a statement', t => {
  for (const s of ['SELECT 1', '  with x as (select 1) select * from x', '(SELECT 1)', 'DESCRIBE a.b.c', 'SHOW TABLES IN a.b']) t.ok(READ.test(s), s)
  for (const s of ['INSERT INTO a.b.c VALUES (1)', 'MERGE INTO a.b.c', 'CREATE TABLE x', 'ALTER TABLE a.b.c ADD COLUMNS (x INT)']) t.notOk(READ.test(s), s)
  t.ok(REGULAR_ONLY.test('SELECT * FROM system.information_schema.columns'))
  t.notOk(REGULAR_ONLY.test('SELECT systematic FROM a.b.c'))
  t.equal(tableOf('SELECT *, x FROM a.b.c WHERE y'), 'a.b.c')
  t.equal(tableOf('SELECT * FROM sch.tbl ORDER BY objectid LIMIT 10'), 'sch.tbl', 'two-part names too')
  t.equal(tableOf('SELECT * FROM (SELECT *, h AS objectid FROM a.b.c) AS __src ORDER BY objectid'), 'a.b.c')
  t.equal(tableOf('DESCRIBE a.b.c'), 'a.b.c')
  t.equal(tableOf('DESCRIBE TABLE EXTENDED a.b.c'), 'a.b.c')
  t.equal(tableOf('SELECT 1'), null)
  t.ok(CALLER_ERROR.test('[INSUFFICIENT_PERMISSIONS] User does not have SELECT'))
  t.notOk(CALLER_ERROR.test('[UNSUPPORTED_FEATURE] The function st_asgeojson is not supported'))
  t.deepEqual(KNOWN_UNSUPPORTED_FUNCTIONS, ['st_simplify', 'st_envelope_agg'])
  t.end()
})

test('refusalOf: what a Lakehouse//RT error means', t => {
  const kind = (message, status) => refusalOf(Object.assign(new Error(message), status ? { status } : {}))
  t.equal(kind('[UNSUPPORTED_FEATURE] A table with row filters, column masks, or ABAC policies is not supported in Lakehouse//RT. Details: table c.s.t.').kind, 'governed')
  t.deepEqual(kind('[UNSUPPORTED_FEATURE] Function `st_envelope_agg` is not supported in Lakehouse//RT.'), { kind: 'function', fn: 'st_envelope_agg' })
  t.equal(kind('[UNSUPPORTED_FEATURE] Delta feature x is not supported').kind, 'unsupported')
  t.equal(kind('[TABLE_OR_VIEW_NOT_FOUND] The table or view c.s.nope cannot be found.').kind, 'caller')
  t.equal(kind('[INSUFFICIENT_PERMISSIONS] User does not have SELECT on c.s.t').kind, 'caller')
  t.equal(kind('Statement Execution API: HTTP 503', 503).kind, 'transient')
  t.equal(kind('slow down', 429).kind, 'transient')
  t.equal(kind('Query timed out after 60 s').kind, 'transient')
  t.equal(kind('fetch failed').kind, 'transient')
  t.equal(kind('something new').kind, 'unknown')
  t.end()
})

// ============================================================================
// connection.js: engine selection and the routing session, over fakes
// ============================================================================

const ENV = {
  DATABRICKS_SERVER_HOSTNAME: 'ws.example.com',
  DATABRICKS_HTTP_PATH: '/sql/1.0/warehouses/reg000000000000b',
  DATABRICKS_TOKEN: 'tok'
}

// A manager whose REST calls (warehouse types, Statement Execution API) and Thrift sessions are faked.
// rt(sql) decides what Lakehouse//RT does with each statement; governed names tables with a row filter.
function fakeManager ({ env = ENV, types = { rt0000000000000a: 'REALTIME', reg000000000000b: 'PRO' }, rt = () => {}, governed = new Set(), checkOnRt = true } = {}) {
  const cm = new ConnectionManager(env)
  const calls = { rt: [], regular: [], rest: [] }
  const policyCount = sql => [...governed].some(t => { const [, s, n] = t.split('.'); return sql.includes(`table_schema = '${s}' AND table_name = '${n}'`) }) ? 1 : 0
  cm.fetchImpl = async (url, init) => {
    calls.rest.push({ url, init })
    const wh = url.match(/\/api\/2\.0\/sql\/warehouses\/([A-Za-z0-9]+)$/)
    if (wh) {
      if (!types[wh[1]]) return reply(404, { message: 'no such warehouse' })
      return reply(200, { id: wh[1], warehouse_type: types[wh[1]] })
    }
    if (/\/api\/2\.0\/sql\/statements$/.test(url)) {
      const sql = JSON.parse(init.body).statement
      calls.rt.push(sql)
      try {
        let rows
        if (/information_schema\.row_filters/.test(sql)) {
          if (!checkOnRt) throw new Error('[UNSUPPORTED_FEATURE] information_schema is not supported')
          rows = [[String(policyCount(sql))]]
        } else {
          rt(sql)
          rows = [['rt']]
        }
        const col = rows[0][0] === 'rt' ? { name: 'from', type_name: 'STRING' } : { name: 'n', type_name: 'LONG' }
        return reply(200, { statement_id: 'x', status: { state: 'SUCCEEDED' }, manifest: { schema: { columns: [col] } }, result: { data_array: rows } })
      } catch (err) {
        if (err.status) return reply(err.status, { message: err.message })
        return reply(200, { statement_id: 'x', status: { state: 'FAILED', error: { message: err.message } } })
      }
    }
    throw new Error(`unexpected fetch ${url}`)
  }
  let regularOpened = 0
  cm.thriftSession = async () => {
    regularOpened++
    return {
      executeStatement: async sql => {
        calls.regular.push(sql)
        const n = /information_schema\.row_filters/.test(sql) ? policyCount(sql) : undefined
        return { fetchAll: async () => [n === undefined ? { from: 'regular' } : { n }], close: async () => {} }
      },
      close: async () => {}
    }
  }
  const run = async (s, sql) => (await (await s.executeStatement(sql, {})).fetchAll())[0].from
  return { cm, calls, run, opened: () => regularOpened }
}

test('getSession: Lakehouse//RT configured and recognized by type -> routing session; the type is looked up once', async t => {
  const { cm, calls, run } = fakeManager({ env: { ...ENV, DATABRICKS_REALTIME_WAREHOUSE_ID: 'rt0000000000000a' } })
  const s = await cm.getSession()
  t.equal(await run(s, 'SELECT * FROM a.b.c LIMIT 10'), 'rt')
  const lookups = calls.rest.filter(c => /\/sql\/warehouses\//.test(c.url))
  t.equal(lookups.length, 1, 'one type lookup')
  t.equal(lookups[0].init.headers.Authorization, 'Bearer tok', 'with the process credential')
  await s.close()
  const s2 = await cm.getSession()
  t.equal(await run(s2, 'SELECT * FROM a.b.c LIMIT 10'), 'rt')
  t.equal(calls.rest.filter(c => /\/sql\/warehouses\//.test(c.url)).length, 1, 'cached for the next session')
  t.equal(cm.realtimeStatus().mode, 'routing')
  t.end()
})

test('getSession: a configured id that is a regular warehouse, or unknown, leaves everything on the SQL driver', async t => {
  const a = fakeManager({ env: { ...ENV, DATABRICKS_REALTIME_WAREHOUSE_ID: 'pro000000000000c' }, types: { pro000000000000c: 'PRO', reg000000000000b: 'PRO' } })
  t.equal(await a.run(await a.cm.getSession(), 'SELECT 1 FROM a.b.c'), 'regular')
  t.equal(a.opened(), 1)
  t.equal(a.calls.rt.length, 0)
  t.equal(a.cm.realtimeStatus().mode, 'off')
  const b = fakeManager({ env: { ...ENV, DATABRICKS_REALTIME_WAREHOUSE_ID: 'gone00000000000d' } })
  t.equal(await b.run(await b.cm.getSession(), 'SELECT 1 FROM a.b.c'), 'regular', 'a failed lookup is treated as regular')
  t.end()
})

test('getSession: nothing configured -> the SQL driver, with no REST calls at all', async t => {
  const { cm, calls, run, opened } = fakeManager()
  t.equal(await run(await cm.getSession(), 'SELECT 1 FROM a.b.c'), 'regular')
  t.equal(opened(), 1)
  t.equal(calls.rest.filter(c => /\/sql\/warehouses\//.test(c.url)).length, 1, 'the bound warehouse type is checked once (it could be Lakehouse//RT)')
  t.equal(calls.rt.length, 0)
  t.end()
})

test('getSession: the bound warehouse is itself Lakehouse//RT -> every statement over the Statement Execution API', async t => {
  const { cm, calls, run, opened } = fakeManager({ env: { ...ENV, DATABRICKS_HTTP_PATH: '/sql/1.0/warehouses/rt0000000000000a' } })
  const s = await cm.getSession()
  t.equal(await run(s, 'SELECT * FROM a.b.c'), 'rt')
  t.equal(await run(s, 'DESCRIBE a.b.c'), 'rt')
  t.equal(opened(), 0, 'the SQL driver is never used')
  t.equal(calls.regular.length, 0)
  t.equal(cm.realtimeStatus().mode, 'direct')
  t.equal(cm.realtimeStatus().queries, 2)
  t.end()
})

test('direct Lakehouse//RT session: refusals are reported, not retried (there is nothing to retry on)', async t => {
  const { cm, run } = fakeManager({ env: { ...ENV, DATABRICKS_HTTP_PATH: '/sql/1.0/warehouses/rt0000000000000a' }, rt: sql => { if (/x\.y\.z/.test(sql)) throw new Error('[UNSUPPORTED_FEATURE] Function `st_simplify` is not supported in Lakehouse//RT.') } })
  const s = await cm.getSession()
  try { await run(s, 'SELECT ST_Simplify(g, 1) FROM x.y.z'); t.fail('should throw') } catch (err) { t.ok(/st_simplify/.test(err.message)) }
  const st = cm.realtimeStatus()
  t.deepEqual(st.refusals, { function: 1 })
  t.equal(st.recentErrors[0].table, 'x.y.z')
  t.end()
})

test('routing session: reads and metadata on Lakehouse//RT, writes and system tables on the regular warehouse', async t => {
  const { cm, calls, run, opened } = fakeManager({ env: { ...ENV, DATABRICKS_REALTIME_WAREHOUSE_ID: 'rt0000000000000a' } })
  const s = await cm.getSession()
  t.equal(await run(s, 'SELECT * FROM a.b.c LIMIT 10'), 'rt')
  t.ok(calls.rt.some(q => /row_filters[\s\S]*column_masks/.test(q)), 'checked for row filters and column masks first, on RT')
  t.equal(calls.regular.length, 0, 'the regular warehouse was not used')
  const checks = calls.rt.length
  t.equal(await run(s, 'SELECT count(*) FROM a.b.c'), 'rt')
  t.equal(calls.rt.length, checks + 1, 'the policy check is cached per table')
  t.equal(await run(s, 'DESCRIBE a.b.c'), 'rt', 'DESCRIBE runs on RT')
  t.equal(await run(s, 'SELECT * FROM sch.tbl'), 'rt', 'a two-part name skips the policy check')
  t.notOk(calls.rt.some(q => q.includes("table_name = 'tbl'")))
  t.equal(await run(s, 'SELECT k.column_name FROM a.information_schema.table_constraints t'), 'rt', 'information_schema runs on RT, with no policy check of its own')
  t.notOk(calls.rt.some(q => q.includes("table_name = 'table_constraints'")))
  t.equal(await run(s, 'SELECT * FROM system.access.audit'), 'regular')
  t.equal(await run(s, 'INSERT INTO a.b.c VALUES (1)'), 'regular')
  t.equal(await run(s, 'SELECT ST_AsGeoJSON(ST_Simplify(g, 0.1)) FROM a.b.c'), 'regular', 'no ST_Simplify on Lakehouse//RT')
  t.equal(await run(s, 'SELECT * FROM a.b.c LIMIT 5'), 'rt', 'without pinning the table')
  t.equal(opened(), 1, 'one regular session per request, reused')
  await s.close()
  t.end()
})

test('routing session: governed tables, refusals by kind, permission errors', async t => {
  const fail = { 'x.y.z': '[UNSUPPORTED_FEATURE] A table with row filters, column masks, or ABAC policies is not supported in Lakehouse//RT', 't.u.v': 'something new' }
  const { cm, calls, run } = fakeManager({
    env: { ...ENV, DATABRICKS_REALTIME_WAREHOUSE_ID: 'rt0000000000000a' },
    governed: new Set(['q.r.masked']),
    rt: sql => {
      if (/denied/.test(sql)) throw new Error('[INSUFFICIENT_PERMISSIONS] no')
      if (/st_envelope\b/i.test(sql)) throw new Error('[UNSUPPORTED_FEATURE] Function `st_envelope` is not supported in Lakehouse//RT.')
      for (const tbl of ['x.y.z', 't.u.v']) if (sql.includes(tbl)) throw new Error(fail[tbl])
    }
  })
  const s = await cm.getSession()
  const rtBefore = calls.rt.length
  t.equal(await run(s, 'SELECT * FROM q.r.masked'), 'regular', 'a table with a row filter or column mask never goes to Lakehouse//RT')
  t.equal(calls.rt.length, rtBefore + 1, 'only the policy check ran there')
  t.equal(await run(s, 'SELECT ST_AsGeoJSON(g) FROM x.y.z'), 'regular', 'refused read retried on the regular warehouse')
  t.equal(await run(s, 'SELECT count(*) FROM x.y.z'), 'regular', 'that table now skips Lakehouse//RT')
  t.equal(await run(s, 'SELECT * FROM t.u.v'), 'regular')
  t.equal(await run(s, 'SELECT * FROM a.b.c'), 'rt', 'other tables still use it')
  t.equal(await run(s, 'SELECT ST_XMin(ST_Envelope(g)) FROM f.g.h'), 'regular', 'a function RT refuses')
  t.equal(await run(s, 'SELECT ST_Envelope(g) FROM a.b.c'), 'regular', 'is learned, and sends every statement using it to regular')
  t.equal(await run(s, 'SELECT * FROM f.g.h'), 'rt', 'without pinning the table it was learned on')
  try { await s.executeStatement('SELECT denied FROM q.r.s', {}); t.fail('should throw') } catch (err) { t.ok(/INSUFFICIENT_PERMISSIONS/.test(err.message), 'permission errors are not retried') }
  const st = cm.realtimeStatus()
  t.deepEqual(st.warehouses, ['rt0000000000000a'])
  t.deepEqual(st.refusals, { governed: 1, unknown: 1, function: 1 })
  t.ok(st.unsupportedFunctions.includes('st_simplify') && st.unsupportedFunctions.includes('st_envelope'))
  const pins = Object.fromEntries(st.tablesOnRegular.map(p => [p.table, p]))
  t.equal(pins['q.r.masked'].reason, 'row filter or column mask')
  t.equal(pins['x.y.z'].reason, 'row filter or column mask')
  t.notOk(pins['f.g.h'])
  const hours = tbl => (Date.parse(pins[tbl].until) - Date.now()) / 3600000
  t.ok(hours('x.y.z') > 5, 'a known incompatibility is pinned for hours')
  t.ok(hours('t.u.v') < 0.2, 'an unexplained failure only for minutes')
  t.equal(st.recentErrors[0].kind, 'function')
  t.end()
})

test('routing session: the policy check falls back to the regular warehouse when RT can\'t run it', async t => {
  const { cm, calls, run } = fakeManager({ env: { ...ENV, DATABRICKS_REALTIME_WAREHOUSE_ID: 'rt0000000000000a' }, governed: new Set(['q.r.masked']), checkOnRt: false })
  const s = await cm.getSession()
  t.equal(await run(s, 'SELECT * FROM q.r.masked'), 'regular')
  t.ok(calls.regular.some(q => /row_filters/.test(q)))
  t.equal(await run(s, 'SELECT * FROM a.b.c'), 'rt')
  t.end()
})

test('routing session: circuit breaker after repeated transient failures, then one probe', async t => {
  let down = true
  const { cm, calls, run } = fakeManager({ env: { ...ENV, DATABRICKS_REALTIME_WAREHOUSE_ID: 'rt0000000000000a' }, rt: sql => { if (down && /FROM a\.b\./.test(sql)) throw Object.assign(new Error('Statement Execution API: HTTP 503'), { status: 503 }) } })
  const s = await cm.getSession()
  for (let i = 0; i < 5; i++) t.equal(await run(s, `SELECT * FROM a.b.t${i}`), 'regular')
  let st = cm.realtimeStatus()
  t.equal(st.breakers.length, 1, 'open after 5 transient failures')
  t.equal(st.tablesOnRegular.length, 0, 'transient failures do not pin tables')
  const tried = calls.rt.length
  t.equal(await run(s, 'SELECT * FROM c.d.e'), 'regular', 'while open, RT is not tried')
  t.equal(calls.rt.length, tried)
  t.equal(cm.realtimeStatus().shortCircuited, 1)
  // Cool-down over: the next statement probes RT; one more failure reopens at once
  const b = cm.rt.breakers.get('rt0000000000000a')
  b.openUntil = Date.now() - 1
  t.equal(await run(s, 'SELECT * FROM a.b.t9'), 'regular')
  t.equal(cm.realtimeStatus().breakers.length, 1, 'reopened after one failed probe')
  t.ok(b.cooldown > 30000, 'with a longer cool-down')
  b.openUntil = Date.now() - 1
  down = false
  t.equal(await run(s, 'SELECT * FROM a.b.t9'), 'rt', 'recovered')
  st = cm.realtimeStatus()
  t.equal(st.breakers.length, 0)
  t.equal(b.cooldown, 30000, 'cool-down reset after a success')
  t.end()
})

test('routing session: a service principal token is fetched once and reused for the type lookup and the statements', async t => {
  const env = { DATABRICKS_SERVER_HOSTNAME: 'ws.example.com', DATABRICKS_HTTP_PATH: '/sql/1.0/warehouses/reg000000000000b', DATABRICKS_REALTIME_WAREHOUSE_ID: 'rt0000000000000a', DATABRICKS_CLIENT_ID: 'id', DATABRICKS_CLIENT_SECRET: 'secret' }
  const { cm, calls, run } = fakeManager({ env })
  const inner = cm.fetchImpl
  cm.fetchImpl = async (url, init) => {
    if (/\/oidc\/v1\/token$/.test(url)) { calls.rest.push({ url, init }); return reply(200, { access_token: 'sp-token', expires_in: 3600 }) }
    return inner(url, init)
  }
  const s = await cm.getSession()
  t.equal(await run(s, 'SELECT * FROM a.b.c'), 'rt')
  t.equal(calls.rest.filter(c => /oidc/.test(c.url)).length, 1, 'one token request')
  const authz = calls.rest.filter(c => !/oidc/.test(c.url)).map(c => c.init.headers.Authorization)
  t.ok(authz.length >= 2 && authz.every(a => a === 'Bearer sp-token'), 'every REST call carries it')
  t.end()
})

// ============================================================================
// Model over a Lakehouse//RT session: the whole request path, with the connection faked
// ============================================================================

test('Model.getData runs a feature query through the routing session and translates the result', async t => {
  const Model = require('../src/model')
  const model = new Model()
  const { cm } = fakeManager({ env: { ...ENV, DATABRICKS_REALTIME_WAREHOUSE_ID: 'rt0000000000000a' } })
  // Statements that reach Lakehouse//RT answer like a table with one point
  const inner = cm.fetchImpl
  cm.fetchImpl = async (url, init) => {
    if (/\/api\/2\.0\/sql\/statements$/.test(url)) {
      const sql = JSON.parse(init.body).statement
      if (/^DESCRIBE/.test(sql)) {
        return reply(200, { statement_id: 'd', status: { state: 'SUCCEEDED' }, manifest: { schema: { columns: [{ name: 'col_name', type_name: 'STRING' }, { name: 'data_type', type_name: 'STRING' }, { name: 'comment', type_name: 'STRING' }] } }, result: { data_array: [['objectid', 'bigint', null], ['name', 'string', null], ['geometry_wkt', 'string', null]] } })
      }
      if (/row_filters/.test(sql)) return inner(url, init)
      return reply(200, { statement_id: 'q', status: { state: 'SUCCEEDED' }, manifest: { schema: { columns: [{ name: 'objectid', type_name: 'LONG' }, { name: 'name', type_name: 'STRING' }, { name: 'geometry_wkt', type_name: 'STRING' }, { name: '__geojson__', type_name: 'STRING' }] } }, result: { data_array: [['7', 'Pier 39', 'POINT (-122.41 37.81)', '{"type":"Point","coordinates":[-122.41,37.81]}']] } })
    }
    return inner(url, init)
  }
  const realGetSession = connection.getSession
  connection.getSession = () => cm.getSession()
  try {
    const geojson = await new Promise((resolve, reject) => model.getData({ params: { id: 'cat.sch.tbl' }, query: { resultRecordCount: '1' }, url: '/test', headers: { 'x-forwarded-email': 'rt-test@example.com' } }, (err, data) => err ? reject(err) : resolve(data)))
    t.equal(geojson.type, 'FeatureCollection')
    t.equal(geojson.features.length, 1)
    t.deepEqual(geojson.features[0].geometry, { type: 'Point', coordinates: [-122.41, 37.81] })
    t.equal(geojson.features[0].properties.objectid, 7, 'LONG comes back as a number')
    t.equal(geojson.features[0].properties.name, 'Pier 39')
    t.notOk('__geojson__' in geojson.features[0].properties)
    t.equal(geojson.metadata.geometryType, 'esriGeometryPoint')
    t.equal(geojson.metadata.fields.length, 2, 'DESCRIBE over Lakehouse//RT fed the field list (geometry column left out)')
    t.deepEqual(geojson.metadata.fields.map(f => f.name), ['objectid', 'name'])
    t.equal(cm.realtimeStatus().queries, 2, 'features and DESCRIBE both ran on Lakehouse//RT (the policy check is not counted as a query)')
    t.equal(cm.realtimeStatus().routedToRegular, 0)
  } finally {
    connection.getSession = realGetSession
  }
  t.end()
})
