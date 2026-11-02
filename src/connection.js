/*
  connection.js

  Connection manager for Databricks SQL. One credential for the whole process: a personal access token
  (DATABRICKS_TOKEN) or a service principal (DATABRICKS_CLIENT_ID + DATABRICKS_CLIENT_SECRET).

  Two ways to reach a warehouse:
  - the Node SQL driver (Thrift over HTTP) for regular SQL warehouses: one shared client, a session per request;
  - the Statement Execution API (sea.js) for Lakehouse//RT warehouses, which accept nothing else.

  Lakehouse//RT warehouses are recognized by type (warehouse_type REALTIME, looked up once and cached), not
  by configuration:
  - DATABRICKS_REALTIME_WAREHOUSE_ID set: reads go there; a statement it refuses is retried on the warehouse in
    DATABRICKS_HTTP_PATH, and what happens next depends on why it refused (refusalOf);
  - DATABRICKS_HTTP_PATH itself names a Lakehouse//RT warehouse: every statement goes over the Statement
    Execution API, with nothing to fall back to.
  The host also comes from DATABRICKS_HOST and the warehouse from DATABRICKS_WAREHOUSE_ID when those are set,
  which is what the Databricks Apps runtime and a bound sql-warehouse resource provide.
*/

/* global fetch */

// Looked up on each connect (not destructured) so tests can swap in a fake client
const dbsql = require('@databricks/sql')
const logger = require('./logger')
const { version } = require('../package.json')
const { seaSession } = require('./sea')
const { tokenProvider } = require('./auth')

const USER_AGENT = `esri_databricks-koop-provider/${version}`

// A warehouse's type is asked once and remembered this long
const WAREHOUSE_TYPE_TTL_MS = 10 * 60 * 1000
// Tables Lakehouse//RT can't serve are read on the regular warehouse: for a while after an unexplained
// refusal, for much longer when the reason is known (row filter or column mask, unsupported feature)
const REALTIME_FALLBACK_MS = parseInt(process.env.REALTIME_FALLBACK_MS) || 10 * 60 * 1000
const REALTIME_INCOMPATIBLE_MS = parseInt(process.env.REALTIME_INCOMPATIBLE_MS) || 6 * 3600 * 1000
// What Lakehouse//RT runs (measured in GeoLakeLayers' test/rt-contract.mjs): reads, DESCRIBE, SHOW and
// information_schema. System tables are not tested there and stay on the regular warehouse.
const READ = /^\s*(\(\s*)*(SELECT|WITH|DESCRIBE|SHOW)\b/i
const REGULAR_ONLY = /\bsystem\./i
// Why Lakehouse//RT refused a statement decides what happens next (refusalOf)
const GOVERNED = /row filters?|column masks?|ABAC|ROW_FILTER|COLUMN_MASK/i
const UNSUPPORTED_FUNCTION = /Function `([A-Za-z0-9_.]+)` is not supported/i
const INCOMPATIBLE = /UNSUPPORTED|NOT_SUPPORTED|not supported/i
const TRANSIENT = /timed out|fetch failed|socket hang up|ECONNRESET|ETIMEDOUT|ENOTFOUND|EAI_AGAIN|TEMPORARILY_UNAVAILABLE|RESOURCE_EXHAUSTED|SERVICE_UNAVAILABLE/i
// Functions Lakehouse//RT doesn't have; statements using them go to the regular warehouse without pinning
// the table. These two were measured; others are learned from refusals and forgotten after
// REALTIME_INCOMPATIBLE_MS, since Lakehouse//RT is gaining functions.
const KNOWN_UNSUPPORTED_FUNCTIONS = ['st_simplify', 'st_envelope_agg']
// Errors that are the caller's (permissions, missing table, bad SQL): retrying elsewhere wouldn't help
const CALLER_ERROR = /PERMISSION_DENIED|INSUFFICIENT_PERMISSIONS|TABLE_OR_VIEW_NOT_FOUND|UNRESOLVED_COLUMN|PARSE_SYNTAX_ERROR|does not have .* privilege/i
// Circuit breaker per Lakehouse//RT warehouse: this many transient failures within a minute send every
// statement to the regular warehouse for a cool-down (doubling while failures continue, up to the max)
const BREAKER_FAILURES = parseInt(process.env.REALTIME_BREAKER_FAILURES) || 5
const BREAKER_WINDOW_MS = 60 * 1000
const BREAKER_COOLDOWN_MS = parseInt(process.env.REALTIME_BREAKER_COOLDOWN_MS) || 30 * 1000
const BREAKER_MAX_MS = 5 * 60 * 1000
// Tables are schema.table or catalog.schema.table (isValidTableName in model.js)
const TABLE = '([A-Za-z0-9_]+(?:\\.[A-Za-z0-9_]+){1,2})'
const FROM_TABLE = new RegExp(`\\bFROM\\s+(?:\\(\\s*SELECT\\b[\\s\\S]*?\\bFROM\\s+)?${TABLE}`, 'i')
const DESCRIBED_TABLE = new RegExp(`^\\s*DESCRIBE\\s+(?:TABLE\\s+)?(?:EXTENDED\\s+)?${TABLE}`, 'i')
const tableOf = sql => (DESCRIBED_TABLE.exec(sql) || FROM_TABLE.exec(sql) || [])[1] || null
// information_schema views carry no row filters or masks of their own
const isCatalogView = table => /\.information_schema\./i.test(table)

/**
 * What a Lakehouse//RT refusal means:
 *   caller      permissions, missing table, bad SQL: the caller's error, not retried
 *   governed    row filter, column mask or ABAC policy: the table is read on the regular warehouse for hours
 *   function    a function RT lacks: statements using it go to the regular warehouse from now on
 *   unsupported another feature RT lacks: the table is read on the regular warehouse for hours
 *   transient   5xx, 429, timeouts, network: retried on the regular warehouse, counted by the circuit breaker
 *   unknown     anything else: the table is read on the regular warehouse for a few minutes
 */
function refusalOf (err) {
  const m = (err && err.message) || String(err)
  if (CALLER_ERROR.test(m)) return { kind: 'caller' }
  if (GOVERNED.test(m)) return { kind: 'governed' }
  const fn = UNSUPPORTED_FUNCTION.exec(m)
  if (fn) return { kind: 'function', fn: fn[1].toLowerCase() }
  if (INCOMPATIBLE.test(m)) return { kind: 'unsupported' }
  if ((err && err.status >= 500) || (err && err.status === 429) || TRANSIENT.test(m)) return { kind: 'transient' }
  return { kind: 'unknown' }
}

const escapeRe = s => s.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')
const functionsPattern = fns => fns.length ? new RegExp(`\\b(${fns.map(escapeRe).join('|')})\\s*\\(`, 'i') : /(?!)/

/** Connection settings from the environment (explicit settings win over what the Apps runtime injects). */
function settingsFrom (env) {
  const host = (env.DATABRICKS_SERVER_HOSTNAME || env.DATABRICKS_HOST || '').replace(/^https?:\/\//, '').replace(/\/$/, '')
  const httpPath = env.DATABRICKS_HTTP_PATH || (env.DATABRICKS_WAREHOUSE_ID ? `/sql/1.0/warehouses/${env.DATABRICKS_WAREHOUSE_ID}` : '')
  const bound = (httpPath.match(/\/sql\/1\.0\/warehouses\/([A-Za-z0-9]+)/) || [])[1] || null
  const realtime = (env.DATABRICKS_REALTIME_WAREHOUSE_ID || '').trim()
  return {
    host,
    httpPath,
    boundWarehouseId: bound,
    realtimeWarehouseId: /^[A-Za-z0-9]+$/.test(realtime) ? realtime : null,
    token: env.DATABRICKS_TOKEN,
    clientId: env.DATABRICKS_CLIENT_ID,
    clientSecret: env.DATABRICKS_CLIENT_SECRET
  }
}

class ConnectionManager {
  constructor (env = process.env) {
    this.env = env
    this.client = null
    this.connectPromise = null
    this.cleanupRegistered = false
    this.warehouseTypes = new Map() // id -> { realtime, at }
    this.rt = null // Lakehouse//RT statistics and state (realtimeStatus)
    this._restToken = null
    // Injectable for tests
    this.fetchImpl = (...args) => fetch(...args)
  }

  settings () {
    return settingsFrom(this.env)
  }

  /** Bearer token for REST calls: the PAT, or a cached service principal token. */
  restToken () {
    if (!this._restToken) this._restToken = tokenProvider({ ...this.settings(), fetchImpl: this.fetchImpl })
    return this._restToken()
  }

  /**
   * Lazily connect to Databricks over the SQL driver. Reuses the same connection across calls.
   * Detects auth method from environment variables.
   * @returns {Promise<DBSQLClient>}
   */
  async connect () {
    // Return existing connection promise to prevent race conditions
    if (this.connectPromise) return this.connectPromise

    this.connectPromise = this._doConnect()

    try {
      return await this.connectPromise
    } catch (err) {
      // Reset on failure so next call retries
      this.connectPromise = null
      throw err
    }
  }

  async _doConnect () {
    const { host: serverHostname, httpPath, token, clientId, clientSecret } = this.settings()

    if (!serverHostname || !httpPath) {
      throw new Error(
        'Missing required connection settings. ' +
        'Set DATABRICKS_SERVER_HOSTNAME and DATABRICKS_HTTP_PATH environment variables.'
      )
    }

    const connectOptions = {
      host: serverHostname,
      path: httpPath,
      userAgentEntry: USER_AGENT
    }

    if (clientId && clientSecret) {
      // Service Principal OAuth
      logger.info('Connecting with Service Principal (OAuth) authentication')
      connectOptions.authType = 'databricks-oauth'
      connectOptions.oauthClientId = clientId
      connectOptions.oauthClientSecret = clientSecret
    } else if (token) {
      // Personal Access Token
      logger.info('Connecting with Personal Access Token authentication')
      connectOptions.token = token
    } else {
      throw new Error(
        'No authentication credentials found. ' +
        'Set DATABRICKS_TOKEN for PAT auth, or ' +
        'DATABRICKS_CLIENT_ID and DATABRICKS_CLIENT_SECRET for Service Principal auth.'
      )
    }

    this.client = new dbsql.DBSQLClient()
    await this.client.connect(connectOptions)

    // Register cleanup handlers once
    if (!this.cleanupRegistered) {
      this.cleanupRegistered = true
      const cleanup = () => this.close()
      process.once('SIGTERM', cleanup)
      process.once('SIGINT', cleanup)
    }

    logger.info('Successfully connected to Databricks SQL')
    return this.client
  }

  /**
   * A session for one request: executeStatement(sql, options) -> { fetchAll, close }, and close().
   * Picks the engine from the warehouses' types (see the header).
   */
  async getSession () {
    const s = this.settings()
    if (s.realtimeWarehouseId && s.realtimeWarehouseId !== s.boundWarehouseId && await this.isRealtime(s.realtimeWarehouseId)) {
      return this.realtimeSession(s.realtimeWarehouseId)
    }
    if (s.boundWarehouseId && await this.isRealtime(s.boundWarehouseId)) return this.directRealtimeSession(s.boundWarehouseId)
    return this.thriftSession()
  }

  /**
   * A session on the regular warehouse over the SQL driver. If the cached connection has gone stale
   * (warehouse restart, network drop), reset it and retry once with a fresh connection.
   * @returns {Promise<IDBSQLSession>}
   */
  async thriftSession () {
    const client = await this.connect()
    try {
      return await client.openSession()
    } catch (err) {
      logger.warn(`openSession failed (${err.message}); reconnecting and retrying once`)
      // Another request may have reconnected already; only drop the client that failed
      if (this.client === client) await this.close()
      const freshClient = await this.connect()
      return freshClient.openSession()
    }
  }

  /** Record a warehouse's type (from a lookup, or a warehouses listing). */
  noteWarehouseType (id, type) {
    if (id) this.warehouseTypes.set(id, { realtime: String(type || '').toUpperCase() === 'REALTIME', at: Date.now() })
  }

  /** Is this a Lakehouse//RT warehouse? Asked once per warehouse and cached. */
  async isRealtime (warehouseId) {
    const hit = this.warehouseTypes.get(warehouseId)
    if (hit && Date.now() - hit.at < WAREHOUSE_TYPE_TTL_MS) return hit.realtime
    const { host } = this.settings()
    try {
      const token = await this.restToken()
      const r = await this.fetchImpl(`https://${host}/api/2.0/sql/warehouses/${encodeURIComponent(warehouseId)}`, { headers: { Authorization: `Bearer ${token}` } })
      if (!r.ok) throw new Error(`HTTP ${r.status}`)
      this.noteWarehouseType(warehouseId, (await r.json()).warehouse_type)
    } catch (err) {
      // Can't tell: treat it as a regular warehouse, and ask again in a minute
      logger.warn(`Could not read the type of warehouse ${warehouseId}: ${err.message}`)
      this.warehouseTypes.set(warehouseId, { realtime: false, at: Date.now() - WAREHOUSE_TYPE_TTL_MS + 60000 })
    }
    return this.warehouseTypes.get(warehouseId).realtime
  }

  stats () {
    if (!this.rt) {
      this.rt = {
        queries: 0,
        fallbacks: 0,
        routed: 0,
        shortCircuited: 0,
        errors: [],
        skip: new Map(),
        checked: new Map(),
        refusals: {},
        functions: new Map(KNOWN_UNSUPPORTED_FUNCTIONS.map(f => [f, Infinity])),
        breakers: new Map()
      }
    }
    return this.rt
  }

  /** The configured warehouse is itself Lakehouse//RT: every statement over the Statement Execution API. */
  async directRealtimeSession (warehouseId) {
    const { host } = this.settings()
    const rt = seaSession({ host, token: await this.restToken(), warehouseId, fetchImpl: this.fetchImpl })
    const stats = this.stats()
    return {
      executeStatement: async (sql, opts) => {
        try {
          const op = await rt.executeStatement(sql, opts)
          stats.queries++
          return op
        } catch (err) {
          const why = refusalOf(err)
          if (why.kind !== 'caller') {
            stats.refusals[why.kind] = (stats.refusals[why.kind] || 0) + 1
            const reason = err.message.split('\n')[0].slice(0, 300)
            stats.errors.unshift({ at: new Date().toISOString(), table: tableOf(sql), kind: why.kind, error: reason })
            stats.errors.length = Math.min(stats.errors.length, 20)
          }
          throw err
        }
      },
      close: async () => {}
    }
  }

  /**
   * Reads on a Lakehouse//RT warehouse over the Statement Execution API; writes, system tables and anything
   * Lakehouse//RT refuses on the regular warehouse (see refusalOf for what a refusal changes). Counters are
   * kept for diagnostics (realtimeStatus).
   */
  async realtimeSession (warehouseId) {
    const { host } = this.settings()
    const rt = seaSession({ host, token: await this.restToken(), warehouseId, fetchImpl: this.fetchImpl })
    const stats = this.stats()
    const unsupported = () => {
      const now = Date.now()
      const live = [...stats.functions].filter(([, until]) => until > now).map(([f]) => f)
      if (live.join() !== stats.functionsKey) { stats.functionsKey = live.join(); stats.functionsRe = functionsPattern(live) }
      return stats.functionsRe
    }
    const breaker = stats.breakers.get(warehouseId) || { failures: [], openUntil: 0, cooldown: BREAKER_COOLDOWN_MS }
    stats.breakers.set(warehouseId, breaker)
    let regular = null
    const onRegular = async (...args) => {
      if (!regular) regular = await this.thriftSession()
      return regular.executeStatement(...args)
    }
    const pin = (table, ms, reason) => { if (table) stats.skip.set(table, { until: Date.now() + ms, reason }) }
    // Open: Lakehouse//RT has been failing; don't wait on it for every statement. When the cool-down ends,
    // one more failure reopens it at once.
    const breakerOpen = () => {
      if (!breaker.openUntil) return false
      if (breaker.openUntil > Date.now()) return true
      breaker.openUntil = 0
      breaker.failures = Array(BREAKER_FAILURES - 1).fill(Date.now())
      return false
    }
    const transientFailure = () => {
      const now = Date.now()
      breaker.failures = breaker.failures.filter(t => now - t < BREAKER_WINDOW_MS).concat(now)
      if (breaker.failures.length < BREAKER_FAILURES) return
      breaker.openUntil = now + breaker.cooldown
      logger.warn(`Lakehouse//RT warehouse ${warehouseId} keeps failing; using the regular warehouse for ${Math.round(breaker.cooldown / 1000)} s`)
      breaker.cooldown = Math.min(breaker.cooldown * 2, BREAKER_MAX_MS)
      breaker.failures = []
    }
    const succeeded = () => { if (!breaker.openUntil) { breaker.failures = []; breaker.cooldown = BREAKER_COOLDOWN_MS } }
    // Lakehouse//RT refuses tables with row filters and column masks, but has been measured serving one for
    // a few seconds after a filter was added; information_schema shows the change at once. So look before
    // sending a table there. One check serves every request for a while. It runs on Lakehouse//RT itself
    // (information_schema works there), else on the regular warehouse. Two-part names have no catalog to
    // ask, so they skip the check and rely on Lakehouse//RT's own refusal.
    const governed = async table => {
      if (table.split('.').length !== 3) return false
      const hit = stats.checked.get(table)
      if (hit && Date.now() - hit.at < WAREHOUSE_TYPE_TTL_MS) return hit.governed
      const [cat, sch, tbl] = table.split('.')
      const where = `table_schema = '${sch}' AND table_name = '${tbl}'`
      const sql = `SELECT (SELECT count(*) FROM ${cat}.information_schema.row_filters WHERE ${where}) + (SELECT count(*) FROM ${cat}.information_schema.column_masks WHERE ${where}) AS n`
      const count = async exec => {
        const op = await exec(sql, { queryTimeout: 30 })
        try { return Number(((await op.fetchAll())[0] || {}).n || 0) } finally { await op.close() }
      }
      let isGoverned = false
      try {
        isGoverned = (breakerOpen() ? await count(onRegular) : await count((...a) => rt.executeStatement(...a)).catch(() => count(onRegular))) > 0
      } catch (err) {
        // Not known: Lakehouse//RT refuses the table itself if it does have a policy
        logger.warn(`Could not check ${table} for row filters or column masks: ${err.message.split('\n')[0]}`)
      }
      stats.checked.set(table, { governed: isGoverned, at: Date.now() })
      if (isGoverned) pin(table, REALTIME_INCOMPATIBLE_MS, 'row filter or column mask')
      return isGoverned
    }
    const toRegular = (sql, opts) => { stats.routed++; return onRegular(sql, opts) }
    return {
      executeStatement: async (sql, opts) => {
        const table = tableOf(sql)
        const pinned = table && stats.skip.get(table)
        if (!READ.test(sql) || REGULAR_ONLY.test(sql) || unsupported().test(sql) || (pinned && pinned.until > Date.now())) return toRegular(sql, opts)
        if (breakerOpen()) { stats.shortCircuited++; return toRegular(sql, opts) }
        if (table && !isCatalogView(table) && await governed(table)) return toRegular(sql, opts)
        try {
          const op = await rt.executeStatement(sql, opts)
          stats.queries++
          succeeded()
          return op
        } catch (err) {
          const why = refusalOf(err)
          if (why.kind === 'caller') throw err
          stats.fallbacks++
          stats.refusals[why.kind] = (stats.refusals[why.kind] || 0) + 1
          const reason = err.message.split('\n')[0].slice(0, 300)
          stats.errors.unshift({ at: new Date().toISOString(), table, kind: why.kind, error: reason })
          stats.errors.length = Math.min(stats.errors.length, 20)
          if (why.kind === 'function') {
            stats.functions.set(why.fn, Date.now() + REALTIME_INCOMPATIBLE_MS)
          } else if (why.kind === 'transient') {
            transientFailure()
          } else {
            pin(table, why.kind === 'unknown' ? REALTIME_FALLBACK_MS : REALTIME_INCOMPATIBLE_MS, why.kind === 'governed' ? 'row filter or column mask' : reason)
          }
          logger.warn(`Lakehouse//RT refused a query${table ? ` on ${table}` : ''} (${why.kind}); using the regular warehouse: ${reason}`)
          return onRegular(sql, opts)
        }
      },
      close: async () => { if (regular) await regular.close() }
    }
  }

  /** What Lakehouse//RT has done since the process started (diagnostics, e.g. a /api/realtime route). */
  realtimeStatus () {
    const s = this.stats()
    const now = Date.now()
    const { boundWarehouseId, realtimeWarehouseId } = this.settings()
    const known = id => id && (this.warehouseTypes.get(id) || {}).realtime
    return {
      mode: known(realtimeWarehouseId) ? 'routing' : known(boundWarehouseId) ? 'direct' : 'off',
      warehouses: [...this.warehouseTypes].filter(([, t]) => t.realtime).map(([id]) => id),
      queries: s.queries,
      fallbacks: s.fallbacks,
      routedToRegular: s.routed,
      shortCircuited: s.shortCircuited,
      refusals: s.refusals,
      unsupportedFunctions: [...s.functions].filter(([, until]) => until > now).map(([f]) => f),
      breakers: [...s.breakers].filter(([, b]) => b.openUntil > now).map(([id, b]) => ({ warehouse: id, until: new Date(b.openUntil).toISOString() })),
      tablesOnRegular: [...s.skip].filter(([, p]) => p.until > now).map(([table, p]) => ({ table, until: new Date(p.until).toISOString(), reason: p.reason })),
      recentErrors: s.errors
    }
  }

  /**
   * Close the client connection and reset state.
   */
  async close () {
    if (this.client) {
      try {
        await this.client.close()
        logger.info('Databricks connection closed')
      } catch (err) {
        logger.error('Error closing Databricks connection:', err)
      }
      this.client = null
      this.connectPromise = null
    }
  }
}

module.exports = new ConnectionManager()
module.exports.ConnectionManager = ConnectionManager
module.exports.settingsFrom = settingsFrom
module.exports._routing = { READ, REGULAR_ONLY, CALLER_ERROR, tableOf, refusalOf, functionsPattern, KNOWN_UNSUPPORTED_FUNCTIONS }
