import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import ts from 'typescript'

// Exercise the browser's actual response parser and client without another test dependency.
function moduleUrl(url) {
  const source = readFileSync(url, 'utf8')
  const compiled = ts.transpileModule(source, { compilerOptions: { target: ts.ScriptTarget.ES2023, module: ts.ModuleKind.ESNext } }).outputText
  // '#schema/…' JSON 은 data: URL 에서 풀 수 없으므로 내용을 그대로 싣는다
  const withSchema = compiled.replace(/from ['"]#schema\/([^'"]+)['"]/g, (_, name) =>
    `from 'data:application/json;base64,${readFileSync(new URL(`../src/schema/${name}`, import.meta.url)).toString('base64')}'`)
  const linked = withSchema.replace(/from ['"](\.[^'"]+)['"]/g, (_, path) => `from '${moduleUrl(new URL(path.endsWith('.ts') ? path : `${path}.ts`, url))}'`)
  return `data:text/javascript;base64,${Buffer.from(linked).toString('base64')}`
}
const { parseLogSearchResponse, parseLogDetail } = await import(moduleUrl(new URL('../src/types/log-validation.ts', import.meta.url)))
const { fetchLogs, fetchLogDetail } = await import(moduleUrl(new URL('../src/api.ts', import.meta.url)))
const row = {
  device_id: 'SYNTHETIC-01', source: 'SYNTHETIC-01/SIDEA/example.jsonl', offset: 128,
  event_time: '2030-01-01T00:00:00.000Z', collected_at: '2030-01-01T00:00:01.000Z', stored_at: '2030-01-01T00:00:02.000Z',
  logger: 'SIDEA', level: 'INFO', grp: 'SEQ', type: 'SEQ/PUT_JOB', method: 'SyntheticLoad', result: null,
  is_error: 0, err_text: null, reason: null, carrier_id: null, port_id: null, node: null,
  alarm_code: null, alarm_name: null, search_text: 'synthetic load', parse_status: 'VALID', parse_error: '',
  event_time_source: 'raw', log_family: 'app', log_type: 'SIDEA', noise_class: 'none', storage_status: 'stored',
}
const detail = (patch = {}) => ({ ...row, data: { phase: 'end' }, raw: null, ...patch })
assert.equal(parseLogDetail(detail()).kind, 'known')
assert.equal(parseLogDetail(detail({ data: { phase: 'end', spent_ms: 2 } })).kind, 'known')
assert.equal(parseLogDetail(detail({ data: { phase: 'end', spent_ms: null } })).kind, 'schema-mismatch')
assert.equal(parseLogDetail(detail({ data: { phase: 10 } })).kind, 'schema-mismatch')
assert.equal(parseLogDetail(detail({ data: { phase: 'end', spent_ms: 0.5 } })).kind, 'schema-mismatch')
assert.equal(parseLogDetail(detail({ data: { phase: 'end', carrier_id: 'promoted' } })).kind, 'schema-mismatch')
assert.equal(parseLogDetail(detail({ grp: 'TRF', type: 'TRF/CLAW', data: { item: 'synthetic', from: false, to: 'open' } })).kind, 'known')
assert.equal(parseLogDetail(detail({ grp: 'SEQ', type: 'SEQ/MOVE_JOB', data: { phase: 'move', tag_span: [1, -0], seq: ['ready'] } })).kind, 'known')
assert.equal(parseLogDetail(detail({ type: 'SEQ/MOVE_JOB', data: { phase: 'move', tag_span: [1] } })).kind, 'schema-mismatch')
assert.equal(parseLogDetail(detail({ grp: 'MOT', type: 'MOT/NUDGE', data: { axis: 'x', kind: 'move', target: null } })).kind, 'known')
assert.equal(parseLogDetail(detail({ type: 'FUTURE/EVENT', data: { nested: [null, true, { value: 'new' }] } })).kind, 'unknown')
assert.equal(parseLogDetail(detail({ parse_status: 'INVALID', data: null, raw: '{malformed' })).kind, 'invalid')
assert.throws(() => parseLogDetail(detail({ data: '{"phase":"end"}' })))
assert.throws(() => parseLogSearchResponse({ rows: [detail()], next_cursor: null }))
assert.throws(() => parseLogSearchResponse({ rows: [{ ...row, offset: Number.MAX_SAFE_INTEGER + 1 }], next_cursor: null }))
const cursor = { event_time: row.event_time, device_id: row.device_id, source: row.source, offset: row.offset }
assert.deepEqual(parseLogSearchResponse({ rows: [row], next_cursor: cursor }).next_cursor, cursor)

const calls = []
let response = { rows: [row], next_cursor: cursor }
globalThis.fetch = async (url, options) => {
  calls.push({ url, options })
  return new Response(JSON.stringify(response), { headers: { 'Content-Type': 'application/json' } })
}
const controller = new AbortController()
const query = { deviceId: row.device_id, from: row.event_time, to: '2030-01-02T00:00:00Z', limit: 50, noise: 'exclude', text: '%_\\', cursor }
const page = await fetchLogs(query, controller.signal)
assert.equal(calls[0].url, '/api/v1/logs/search')
assert.equal(calls[0].options.method, 'POST')
assert.deepEqual(JSON.parse(calls[0].options.body), { from: query.from, to: query.to, limit: 50, device_ids: [row.device_id], text: '%_\\', noise: 'exclude', cursor })
assert.equal(page.items[0].searchText, row.search_text)
assert.equal('raw' in page.items[0], false)
await fetchLogs({ ...query, storage: 'failed' }, controller.signal)
assert.equal(calls[1].url, '/api/v1/logs/failures/search')
response = detail()
assert.equal((await fetchLogDetail(page.items[0], controller.signal)).kind, 'known')
const detailUrl = new URL(calls[2].url, 'https://example.invalid')
assert.equal(detailUrl.pathname, '/api/v1/logs/detail')
assert.deepEqual(Object.fromEntries(detailUrl.searchParams), { device_id: row.device_id, source: row.source, offset: '128', storage_status: 'stored' })
response = detail({ storage_status: 'failed', failure_reason: 'SYNTHETIC_FAILURE' })
await fetchLogDetail({ ...page.items[0], canonical: { ...row, storage_status: 'failed' } }, controller.signal)
assert.equal(new URL(calls[3].url, 'https://example.invalid').searchParams.get('storage_status'), 'failed')
console.log('Log contracts: request/cursor/detail, schema validation edge cases and generic fallback passed')
