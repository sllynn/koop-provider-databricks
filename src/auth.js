/*
  auth.js — a bearer token for Databricks REST calls (warehouse lookups, the Statement Execution API)

  The SQL driver does its own OAuth; this covers the calls made outside it. A personal access token is used
  as is. A service principal gets an OAuth token from the workspace's token endpoint (client credentials,
  scope all-apis) that is cached and renewed a minute before it expires. Concurrent callers share one request.
*/

/* global fetch */

function tokenProvider ({ host, token, clientId, clientSecret, fetchImpl = (...args) => fetch(...args), now = Date.now }) {
  if (token) return async () => token
  if (!clientId || !clientSecret) {
    return async () => { throw new Error('No credentials for REST calls: set DATABRICKS_TOKEN, or DATABRICKS_CLIENT_ID and DATABRICKS_CLIENT_SECRET') }
  }
  let cached = null // { token, expiresAt }
  let pending = null
  const fetchToken = async () => {
    const r = await fetchImpl(`https://${host}/oidc/v1/token`, {
      method: 'POST',
      headers: {
        Authorization: `Basic ${Buffer.from(`${clientId}:${clientSecret}`).toString('base64')}`,
        'Content-Type': 'application/x-www-form-urlencoded'
      },
      body: 'grant_type=client_credentials&scope=all-apis'
    })
    const text = await r.text()
    let d = {}
    try { d = JSON.parse(text) } catch (_) { d = {} }
    if (!r.ok || !d.access_token) {
      throw new Error(`Service principal token request failed: HTTP ${r.status}${d.error_description ? ` (${d.error_description})` : ''}`)
    }
    return { token: d.access_token, expiresAt: now() + (Number(d.expires_in) || 3600) * 1000 }
  }
  return async () => {
    if (cached && cached.expiresAt - 60000 > now()) return cached.token
    if (!pending) {
      pending = fetchToken().then(t => { cached = t; return t.token }).finally(() => { pending = null })
    }
    return pending
  }
}

module.exports = { tokenProvider }
