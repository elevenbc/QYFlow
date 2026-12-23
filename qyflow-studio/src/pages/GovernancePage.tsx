import { useEffect, useState } from 'react'
import { Database, Filter, HardDrive, Layers3, Radio, RefreshCw, Server, Settings2, ShieldCheck } from 'lucide-react'
import { Empty, Field, Notice, PageTitle, PanelHeading, Spinner, Status, errorText, integer } from '../components/ui'
import { api } from '../lib/api'
import { ledgerStatuses } from '../lib/contracts'
import type { GovernanceOverview, LedgerRow, LedgerStatus } from '../lib/contracts'

const initialFilters = { status: 'ALL' as LedgerStatus | 'ALL', tenantId: '', modelPool: '' }
const limitFields = [
  { key: 'defaultPoolLimit', label: '默认模型池上限' },
  { key: 'defaultTenantLimit', label: '默认租户上限' },
  { key: 'waitTimeoutMs', label: '等待超时 (ms)' },
] as const
type LimitKey = typeof limitFields[number]['key']

function bytes(value: number) {
  if (value < 1024) return value + ' B'
  if (value < 1024 ** 2) return (value / 1024).toFixed(1) + ' KiB'
  return (value / (1024 ** 2)).toFixed(1) + ' MiB'
}

export function GovernancePage({ active }: { active: boolean }) {
  const [overview, setOverview] = useState<GovernanceOverview>()
  const [ledger, setLedger] = useState<LedgerRow[]>([])
  const [filters, setFilters] = useState(initialFilters)
  const [applied, setApplied] = useState(initialFilters)
  const [auto, setAuto] = useState(true)
  const [refresh, setRefresh] = useState(0)
  const [updated, setUpdated] = useState('')
  const [loading, setLoading] = useState(false)
  const [error, setError] = useState('')
  const [limits, setLimits] = useState<Partial<Record<LimitKey, string>>>({})
  const [saving, setSaving] = useState(false)
  const [saveError, setSaveError] = useState('')
  const [message, setMessage] = useState('')

  useEffect(() => {
    if (!active || saving) return
    let stopped = false
    let timer: number
    async function load(manual: boolean) {
      if (manual) setLoading(true)
      const [current, rows] = await Promise.allSettled([api.overview(), api.ledger(applied)])
      if (stopped) return
      if (current.status === 'fulfilled') setOverview(current.value)
      if (rows.status === 'fulfilled') setLedger(rows.value)
      if (current.status === 'fulfilled' && rows.status === 'fulfilled') {
        setUpdated(new Date().toLocaleTimeString('zh-CN', { hour12: false }))
      }
      setError([current, rows].flatMap(result => result.status === 'rejected' ? [errorText(result.reason)] : []).join('；'))
      setLoading(false)
      if (auto) timer = window.setTimeout(() => void load(false), 4000)
    }
    void load(true)
    return () => { stopped = true; window.clearTimeout(timer) }
  }, [active, auto, applied, refresh, saving])

  async function updateLimits() {
    setSaving(true)
    setSaveError('')
    setMessage('')
    try {
      const body = Object.fromEntries(limitFields.map(({ key }) => [
        key, limits[key] === undefined ? undefined : Number(limits[key]),
      ]))
      const admission = await api.limits(body)
      setOverview(current => current ? { ...current, admission } : current)
      setLimits({})
      setMessage('准入配额已更新。')
    } catch (failure) { setSaveError(errorText(failure)) }
    finally { setSaving(false) }
  }

  const admission = overview?.admission
  const cache = overview?.cache
  const ledgerSummary = overview?.ledger
  const hitRate = cache && cache.l1Hits + cache.l1Misses ? cache.l1Hits / (cache.l1Hits + cache.l1Misses) : undefined
  const usagePercent = cache?.l1MaxBytes ? Math.min(100, cache.l1Bytes / cache.l1MaxBytes * 100) : 0

  return <>
    <PageTitle title="资源治理与账本" subtitle="观察模型准入、DSL 多级缓存和幂等 Token 结算。" actions={<>
      <label className="button toggle-label"><input type="checkbox" role="switch" checked={auto}
        onChange={event => setAuto(event.target.checked)} /><span className="toggle-track" />自动刷新</label>
      <button className="button" onClick={() => setRefresh(value => value + 1)} disabled={loading || saving}>
        {loading ? <Spinner /> : <RefreshCw size={16} />}手动刷新
      </button>
    </>} />
    {error && <Notice>{error}</Notice>}
    <div className="governance-kpis">
      <section className="panel governance-metric">
        <div className="governance-caption"><span className="icon-tile bg-indigo-100 text-brand"><ShieldCheck size={19} /></span><h2>模型并发准入</h2></div>
        <div className="governance-value"><b className="mono">{admission?.mode ?? '—'}</b>
          {admission && <span className="tag tag-indigo">{admission.mode === 'redis' ? 'Redis Lua' : '本地租约'}</span>}</div>
        <dl className="stat-list">
          <div><dt>活跃租约</dt><dd>{admission?.activeLeases ?? '—'}</dd></div>
          <div><dt>已放行</dt><dd>{admission?.admittedCount ?? '—'}</dd></div>
          <div><dt>已拒绝</dt><dd>{admission?.rejectedCount ?? '—'}</dd></div>
          <div><dt>等待超时</dt><dd>{admission?.waitTimeoutCount ?? '—'}</dd></div>
        </dl>
      </section>
      <section className="panel governance-metric">
        <div className="governance-caption"><span className="icon-tile bg-cyan-100 text-cyan-700"><Layers3 size={19} /></span><h2>DSL 多级缓存</h2></div>
        <div className="governance-value"><b className="mono">{hitRate === undefined ? '—' : (hitRate * 100).toFixed(1) + '%'}</b>
          <span className="tag tag-cyan">L1 命中率</span></div>
        <dl className="stat-list">
          <div><dt>L1 占用 / 上限</dt><dd>{cache ? bytes(cache.l1Bytes) + ' / ' + bytes(cache.l1MaxBytes) : '—'}</dd></div>
          <div className="progress-track" aria-label="L1 缓存占用"><i style={{ width: usagePercent + '%' }} /></div>
          <div><dt>Single-Flight 合并</dt><dd>{cache?.coalescedCount ?? '—'}</dd></div>
          <div><dt>源数据库读取</dt><dd>{cache?.originLoads ?? '—'}</dd></div>
        </dl>
      </section>
      <section className="panel governance-metric">
        <div className="governance-caption"><span className="icon-tile bg-emerald-100 text-emerald-700"><Database size={18} /></span><h2>幂等用量结算</h2></div>
        <div className="governance-value"><b className="mono">{ledgerSummary ? integer.format(ledgerSummary.totalTokensSettled) : '—'}</b>
          <span className="tag tag-green">已结算 Token</span></div>
        <dl className="stat-list">{ledgerStatuses.map(status => <div key={status}>
          <dt className="mono">{status}</dt><dd>{ledgerSummary?.counts[status] ?? '—'}</dd>
        </div>)}</dl>
      </section>
      <section className="panel governance-metric">
        <div className="governance-caption"><span className="icon-tile bg-slate-100 text-slate-700"><Server size={18} /></span><h2>集群实例</h2></div>
        <div className="governance-value"><b className="mono">Redis</b>
          <span className={'tag ' + (overview?.cluster.redisEnabled ? 'tag-green' : '')}>
            {overview ? overview.cluster.redisEnabled ? '已启用' : '未启用' : '待连接'}
          </span></div>
        <dl className="stat-list">
          <div className="instance-id"><dt>实例 ID</dt><dd title={overview?.cluster.instanceId}>{overview?.cluster.instanceId ?? '—'}</dd></div>
          <div><dt>L1 / L2</dt><dd>{cache ? (cache.l1Enabled ? 'ON' : 'OFF') + ' / ' + (cache.l2Enabled ? 'ON' : 'OFF') : '—'}</dd></div>
          <div><dt>最近刷新</dt><dd>{updated || '—'}</dd></div>
        </dl>
      </section>
    </div>
    <section className="panel">
      <PanelHeading title="实时配额调节" detail="更新默认模型池和租户限额，影响后续准入。"
        action={<Settings2 size={18} className="text-brand" />} />
      <form className="panel-body" onSubmit={event => { event.preventDefault(); void updateLimits() }}>
        <div className="quota-fields">
          {limitFields.map(({ key, label }) => <Field key={key} label={label}>
            <input className="input mono" type="number" min={0} max={key === 'waitTimeoutMs' ? Number.MAX_SAFE_INTEGER : 2147483647}
              step={1} required disabled={!admission || saving} value={limits[key] ?? admission?.[key] ?? ''}
              onChange={event => setLimits(current => ({ ...current, [key]: event.target.value }))} />
          </Field>)}
          <button className="button button-primary" disabled={!admission || saving}>
            {saving ? <Spinner /> : <Radio size={16} />}更新配额
          </button>
        </div>
        {saveError && <Notice>{saveError}</Notice>}
        {message && <Notice tone="success">{message}</Notice>}
      </form>
    </section>
    <section className="panel">
      <PanelHeading title="幂等用量账本明细" detail="按状态、租户与模型池查询最近 100 条调用。" action={<code className="tag"><HardDrive size={13} />wf_usage_ledger</code>} />
      <form className="ledger-filters panel-body" onSubmit={event => { event.preventDefault(); setApplied({ ...filters }) }}>
        <Field label="状态"><select className="input mono" value={filters.status}
          onChange={event => setFilters({ ...filters, status: event.target.value as LedgerStatus | 'ALL' })}>
          <option>ALL</option>{ledgerStatuses.map(status => <option key={status}>{status}</option>)}
        </select></Field>
        <Field label="租户 ID"><input className="input mono" value={filters.tenantId} placeholder="全部租户"
          onChange={event => setFilters({ ...filters, tenantId: event.target.value })} /></Field>
        <Field label="模型池"><input className="input mono" value={filters.modelPool} placeholder="全部模型池"
          onChange={event => setFilters({ ...filters, modelPool: event.target.value })} /></Field>
        <button className="button"><Filter size={15} />筛选</button>
      </form>
      {!ledger.length ? <Empty>{loading ? '正在读取用量账本…' : '没有符合条件的用量记录。'}</Empty> : <div className="table-scroll">
        <table className="ledger-table"><thead><tr>
          <th>Call ID</th><th>Run ID</th><th>节点</th><th>租户</th><th>模型池</th><th>计费周期</th><th>状态</th>
          <th>Prompt</th><th>Completion</th><th>总 Token</th><th>延迟 (ms)</th><th>错误码</th>
        </tr></thead><tbody>{ledger.map(row => <tr key={row.callId}>
          <td><code className="table-id" title={row.callId}>{row.callId}</code></td>
          <td><code className="table-id" title={row.runId}>{row.runId}</code></td>
          <td className="mono">{row.nodeId}</td><td className="mono">{row.tenantId}</td>
          <td><code className="table-id" title={row.modelPool}>{row.modelPool}</code></td>
          <td className="mono">{row.billingPeriod}</td><td><Status value={row.status} /></td>
          <td className="mono">{row.promptTokens}</td><td className="mono">{row.completionTokens}</td>
          <td className="mono">{row.totalTokens}</td><td className="mono">{row.latencyMs}</td><td className="mono">{row.errorCode ?? '—'}</td>
        </tr>)}</tbody></table>
      </div>}
    </section>
  </>
}
