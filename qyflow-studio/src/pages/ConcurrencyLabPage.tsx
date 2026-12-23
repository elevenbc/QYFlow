import { useState } from 'react'
import type { FormEvent, ReactNode } from 'react'
import { Bar, BarChart, CartesianGrid, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts'
import { Beaker, CheckCircle2, Download, Gauge, Layers3, ShieldCheck, XCircle, Zap } from 'lucide-react'
import { Timeline, instantMs } from '../components/Timeline'
import { Field, Notice, PageTitle, Spinner, errorText, ms } from '../components/ui'
import { api } from '../lib/api'
import type { BurstRequest, BurstResult, CacheComparison, Comparison, RunSummary, WorkflowMetadata } from '../lib/contracts'

const colors = ['#4f46e5', '#06b6d4', '#10b981', '#f59e0b']
const burstDefault = { totalRequests: 16, poolLimit: 4, modelDelayMs: 250, waitTimeoutMs: 0 } satisfies BurstRequest
const burstFields = [
  { key: 'totalRequests', label: '请求总数', min: 1, max: 64 },
  { key: 'poolLimit', label: '模型池上限', min: 0, max: 64 },
  { key: 'modelDelayMs', label: '模型延迟 (ms)', min: 0, max: 30000 },
  { key: 'waitTimeoutMs', label: '等待超时 (ms)', min: 0, max: 30000 },
] as const
type Report = { compare?: Comparison; cacheCompare?: CacheComparison; admissionBurst?: BurstResult }
type LabKey = keyof Report
const tokens = (run: RunSummary) => run.totalPromptTokens + run.totalCompletionTokens
const equalUsage = (result: Comparison) =>
  result.serial.status === 'SUCCEEDED' && result.parallel.status === 'SUCCEEDED'
  && result.serial.totalPromptTokens === result.parallel.totalPromptTokens
  && result.serial.totalCompletionTokens === result.parallel.totalCompletionTokens

function BarPlot({
  data, series, unit, max,
}: { data: Record<string, string | number | null>[]; series: string[]; unit: string; max?: number }) {
  return <div className="chart">
    <ResponsiveContainer width="100%" height={190}>
      <BarChart data={data} margin={{ top: 12, right: 11, left: -13, bottom: 4 }} barCategoryGap="28%">
        <CartesianGrid strokeDasharray="4 4" vertical={false} stroke="#e4eaf4" />
        <XAxis dataKey="name" tick={{ fill: '#64748b', fontSize: 11 }} tickLine={false} axisLine={false} />
        <YAxis unit={unit} domain={max === undefined ? undefined : [0, max]}
          width={61} tick={{ fill: '#64748b', fontSize: 10 }} tickLine={false} axisLine={false} />
        <Tooltip cursor={{ fill: '#eef2ff' }} formatter={value => typeof value === 'number' ? ms(value) + unit : '—'} />
        {series.map((key, index) => <Bar key={key} dataKey={key} fill={colors[index]} radius={[5, 5, 0, 0]} maxBarSize={41} />)}
      </BarChart>
    </ResponsiveContainer>
    {series.length > 1 && <div className="chart-legend">{series.map((key, index) =>
      <span key={key}><i style={{ background: colors[index] }} />{key}</span>)}</div>}
  </div>
}

function Check({ ok, label, detail }: { ok?: boolean; label: string; detail: string }) {
  return <div className={'verification ' + (ok === undefined ? 'verification-neutral' : ok ? 'verification-pass' : 'verification-fail')}>
    {ok === undefined ? <ShieldCheck size={17} /> : ok ? <CheckCircle2 size={17} /> : <XCircle size={17} />}
    <div><b>{label}</b><span>{detail}</span></div>
  </div>
}

function Experiment({
  letter, icon, title, detail, children,
}: { letter: string; icon: ReactNode; title: string; detail: string; children: ReactNode }) {
  return <section className="panel experiment">
    <div className="experiment-title"><span className={'experiment-icon experiment-' + letter}>{icon}</span>
      <div><h2>实验 {letter} · {title}</h2><p>{detail}</p></div>
    </div>
    {children}
  </section>
}

function download(report: Report, format: 'json' | 'md') {
  const date = new Date().toISOString()
  const lines = ['# QYFlow 并发性能实验报告', '', '生成时间 ' + date]
  const { compare, cacheCompare, admissionBurst } = report
  if (compare) {
    lines.push('', '## 实验 A · 串行 vs 并行 DAG', '',
      '工作流 ' + compare.parallel.workflowId + ' · 修订 v' + compare.parallel.revision,
      '耗时比 ' + compare.speedup.toFixed(2) + 'x · Token 一致性 ' + (equalUsage(compare) ? '通过' : '未通过'), '',
      '| 模式 | Run ID | 状态 | 并发 | 耗时 (ms) | TTFT (ms) | Prompt | Completion |',
      '| --- | --- | --- | ---: | ---: | ---: | ---: | ---: |')
    for (const run of [compare.serial, compare.parallel]) {
      lines.push('| ' + [run.executionMode, run.runId, run.status, run.maxConcurrency, run.durationMs, run.ttftMs ?? '—',
        run.totalPromptTokens, run.totalCompletionTokens].join(' | ') + ' |')
    }
  }
  if (cacheCompare) {
    lines.push('', '## 实验 B · DSL 多级缓存', '',
      '工作流 ' + cacheCompare.workflowId + ' · 修订 v' + cacheCompare.revision + ' · ' + cacheCompare.iterations + ' 次/模式', '',
      '| 模式 | P50 (ms) | P95 (ms) | 源库读取 | L1 命中率 |', '| --- | ---: | ---: | ---: | ---: |')
    for (const [mode, value] of Object.entries(cacheCompare.results)) {
      lines.push('| ' + [mode, ms(value.p50Ms), ms(value.p95Ms), value.originReads, (value.l1HitRate * 100).toFixed(1) + '%'].join(' | ') + ' |')
    }
  }
  if (admissionBurst) {
    const burst = admissionBurst
    lines.push('', '## 实验 C · 模型并发准入突发压测', '',
      '模型池 ' + burst.modelPool,
      '- 请求总数 ' + burst.totalRequests + ' · 模型延迟 ' + burst.modelDelayMs + ' ms · 等待超时 ' + burst.waitTimeoutMs + ' ms',
      '- 实测上游峰值 ' + burst.peakConcurrency + ' / 模型池上限 ' + burst.poolLimit,
      '- 放行 ' + burst.admittedCount + ' · 拒绝 ' + burst.rejectedCount + ' · 残留租约 ' + burst.activeLeasesAfter,
      '- SETTLED 行数 ' + burst.settledRows + ' / 放行数 ' + burst.admittedCount,
      '- 拒绝零外呼按引擎的先准入、后调用路径推断。接口没有单独报告拒绝请求的外呼次数。')
  }
  const file = new Blob([format === 'json' ? JSON.stringify({ generatedAt: date, ...report }, null, 2) : lines.join('\n') + '\n'],
    { type: format === 'json' ? 'application/json;charset=utf-8' : 'text/markdown;charset=utf-8' })
  const url = URL.createObjectURL(file)
  const link = document.createElement('a')
  link.href = url
  link.download = 'qyflow-lab-' + date.slice(0, 10) + '.' + format
  document.body.append(link)
  link.click()
  link.remove()
  window.setTimeout(() => URL.revokeObjectURL(url), 1000)
}

export function ConcurrencyLabPage({ workflows, active }: { workflows: WorkflowMetadata[]; active: boolean }) {
  const published = workflows.filter(item => item.publishedRevision > 0)
  const defaultId = published.find(item => item.id === 'demo-multi-agent-research')?.id
    ?? published.find(item => item.id === 'demo-diamond-fallback')?.id ?? published[0]?.id ?? ''
  const [comparisonId, setComparisonId] = useState('')
  const [cacheId, setCacheId] = useState('')
  const [parallel, setParallel] = useState(4)
  const [iterations, setIterations] = useState(40)
  const [burstForm, setBurstForm] = useState(burstDefault)
  const [running, setRunning] = useState<Partial<Record<LabKey, boolean>>>({})
  const [errors, setErrors] = useState<Partial<Record<LabKey, string>>>({})
  const [report, setReport] = useState<Report>({})
  const [exportOpen, setExportOpen] = useState(false)
  const selectedCompare = published.some(item => item.id === comparisonId) ? comparisonId : defaultId
  const selectedCache = published.some(item => item.id === cacheId) ? cacheId : defaultId
  const { compare, cacheCompare, admissionBurst: burst } = report
  const compareScale = compare && Math.max(...[compare.serial, compare.parallel].map(result =>
    Math.max(result.durationMs, instantMs(result.finishedAt) - instantMs(result.createdAt))))
  const cacheRows = cacheCompare ? Object.entries(cacheCompare.results) : []

  async function run<K extends LabKey>(event: FormEvent, key: K, task: () => Promise<NonNullable<Report[K]>>) {
    event.preventDefault()
    setRunning(current => ({ ...current, [key]: true }))
    setErrors(current => ({ ...current, [key]: '' }))
    try {
      const result = await task()
      setReport(current => ({ ...current, [key]: result }))
    } catch (failure) { setErrors(current => ({ ...current, [key]: errorText(failure) })) }
    finally { setRunning(current => ({ ...current, [key]: false })) }
  }

  function workflowOptions(value: string, onChange: (id: string) => void, disabled: boolean) {
    return <Field label="发布工作流"><select className="input" value={value} disabled={disabled}
      onChange={event => onChange(event.target.value)}>
      {!published.length && <option value="">暂无发布工作流</option>}
      {published.map(item => <option key={item.id} value={item.id}>{item.name} · v{item.publishedRevision}</option>)}
    </select></Field>
  }

  return <>
    <PageTitle title="并发性能实验台" subtitle="用实测时间轴、缓存指标和账本校验对照三组实验。" actions={<div className="export-menu">
      <button className="button" disabled={!Object.keys(report).length} aria-expanded={exportOpen}
        onClick={() => setExportOpen(!exportOpen)}><Download size={16} />导出实验报告</button>
      {exportOpen && <div className="export-popover">
        <button onClick={() => { download(report, 'md'); setExportOpen(false) }}>下载 Markdown</button>
        <button onClick={() => { download(report, 'json'); setExportOpen(false) }}>下载 JSON</button>
      </div>}
    </div>} />
    <div className="lab-grid">
      <Experiment letter="A" icon={<Gauge size={23} />} title="串行 vs 并行 DAG 提速"
        detail="同一个已发布 DAG，分别以串行和指定并发度执行。">
        <form className="experiment-form" onSubmit={event => void run(event, 'compare', () => api.compare({
          workflowId: selectedCompare,
          revision: published.find(item => item.id === selectedCompare)?.publishedRevision,
          maxConcurrency: parallel,
          inputs: { topic: '2026 边缘 AI 芯片产业链分析' },
        }))}>
          {workflowOptions(selectedCompare, setComparisonId, !!running.compare)}
          <Field label="并发度"><input className="input mono" type="number" min={2} max={8} required value={parallel || ''}
            disabled={running.compare} onChange={event => setParallel(event.target.valueAsNumber || 0)} /></Field>
          <button className="button button-primary" disabled={!selectedCompare || running.compare}>
            {running.compare ? <Spinner /> : <Zap size={15} />}运行串并行对比
          </button>
        </form>
        {errors.compare && <Notice>{errors.compare}</Notice>}
        {compare && <div className="experiment-result">
          <div className="result-line"><span className="speedup">{compare.speedup.toFixed(2)}x <small>{compare.speedup >= 1 ? '提速' : '耗时比'}</small></span>
            <span className="mono muted">串行 {compare.serial.durationMs} ms → 并行 {compare.parallel.durationMs} ms</span></div>
          <Check ok={equalUsage(compare)} label="串行与并行 Token 一致" detail={
            '串行 ' + tokens(compare.serial) + ' / 并行 ' + tokens(compare.parallel) + ' · ' + compare.serial.status + ' / ' + compare.parallel.status
          } />
          {active && <BarPlot unit=" ms" series={['端到端耗时', 'TTFT']} data={[
            { name: '串行', '端到端耗时': compare.serial.durationMs, TTFT: compare.serial.ttftMs },
            { name: '并行', '端到端耗时': compare.parallel.durationMs, TTFT: compare.parallel.ttftMs },
          ]} />}
          <div className="dual-gantt">
            {[compare.serial, compare.parallel].map(summary => <div key={summary.runId}>
              <h3>{summary.executionMode === 'SERIAL' ? '串行' : '并行'}执行时间轴 <code>×{summary.maxConcurrency}</code></h3>
              <Timeline items={summary.timeline} origin={instantMs(summary.createdAt)} scale={compareScale} />
            </div>)}
          </div>
        </div>}
      </Experiment>
      <Experiment letter="B" icon={<Layers3 size={23} />} title="DSL 多级缓存对比"
        detail="对同一修订重复解析，观测延迟、源数据库读取和 L1 命中率。">
        <form className="experiment-form" onSubmit={event => void run(event, 'cacheCompare', () => api.cacheCompare({
          workflowId: selectedCache,
          revision: published.find(item => item.id === selectedCache)?.publishedRevision,
          iterations,
        }))}>
          {workflowOptions(selectedCache, setCacheId, !!running.cacheCompare)}
          <Field label="迭代次数"><input className="input mono" type="number" min={1} max={200} required value={iterations || ''}
            disabled={running.cacheCompare} onChange={event => setIterations(event.target.valueAsNumber || 0)} /></Field>
          <button className="button button-primary" disabled={!selectedCache || running.cacheCompare}>
            {running.cacheCompare ? <Spinner /> : <Layers3 size={15} />}运行缓存对比
          </button>
        </form>
        {errors.cacheCompare && <Notice>{errors.cacheCompare}</Notice>}
        {cacheCompare && <div className="experiment-result">
          <div className="result-line"><b className="speedup">{cacheCompare.results.DIRECT_DB?.originReads ?? '—'} → {cacheCompare.results.L1_ONLY?.originReads ?? '—'}</b>
            <span className="muted">源库读取 · {cacheCompare.iterations} 次/模式 · v{cacheCompare.revision}</span></div>
          {active && <div className="chart-grid">
            <div><h3>DSL 解析延迟</h3><BarPlot unit=" ms" series={['P50', 'P95']}
              data={cacheRows.map(([name, value]) => ({ name, P50: value.p50Ms, P95: value.p95Ms }))} /></div>
            <div><h3>源库读取次数</h3><BarPlot unit="" series={['源库读取']}
              data={cacheRows.map(([name, value]) => ({ name, '源库读取': value.originReads }))} /></div>
            <div><h3>L1 命中率</h3><BarPlot unit="%" max={100} series={['L1 命中率']}
              data={cacheRows.map(([name, value]) => ({ name, 'L1 命中率': value.l1HitRate * 100 }))} /></div>
          </div>}
          <div className="table-scroll"><table><thead><tr><th>缓存模式</th><th>P50 (ms)</th><th>P95 (ms)</th><th>源库读取</th><th>L1 命中率</th></tr></thead>
            <tbody>{cacheRows.map(([name, value]) => <tr className="mono" key={name}>
              <td>{name}</td><td>{ms(value.p50Ms)}</td><td>{ms(value.p95Ms)}</td><td>{value.originReads}</td><td>{(value.l1HitRate * 100).toFixed(1)}%</td>
            </tr>)}</tbody></table></div>
        </div>}
      </Experiment>
      <Experiment letter="C" icon={<ShieldCheck size={23} />} title="模型并发准入突发压测"
        detail="在隔离模型池发起同批请求，核对上游峰值、租约释放和结算行数。">
        <form className="experiment-form burst-form" onSubmit={event => void run(event, 'admissionBurst', () => api.admissionBurst(burstForm))}>
          {burstFields.map(({ key, label, min, max }) => <Field key={key} label={label}><input className="input mono"
            type="number" min={min} max={max} required disabled={running.admissionBurst}
            value={Number.isNaN(burstForm[key]) ? '' : burstForm[key]}
            onChange={event => setBurstForm(current => ({ ...current, [key]: event.target.valueAsNumber }))} /></Field>)}
          <button className="button button-primary" disabled={running.admissionBurst}>
            {running.admissionBurst ? <Spinner /> : <Beaker size={16} />}运行准入突发实验
          </button>
        </form>
        {errors.admissionBurst && <Notice>{errors.admissionBurst}</Notice>}
        {burst && <div className="experiment-result">
          <div className="result-line"><span className="speedup">{burst.peakConcurrency} <small>/ {burst.poolLimit}</small></span>
            <span className="muted">实测上游峰值 / 模型池上限</span><code className="tag break-all">{burst.modelPool}</code></div>
          <div className="burst-checks">
            <Check ok={burst.peakConcurrency === burst.poolLimit} label="实测上游峰值等于模型池上限" detail={burst.peakConcurrency + ' / ' + burst.poolLimit} />
            <Check label="拒绝零外呼" detail={burst.rejectedCount ? '拒绝 ' + burst.rejectedCount + ' 条 · 按准入路径推断' : '无拒绝样本'} />
            <Check ok={burst.activeLeasesAfter === 0} label="测后残留租约等于 0" detail={burst.activeLeasesAfter + ' 个租约'} />
            <Check ok={burst.settledRows === burst.admittedCount} label="SETTLED 行数等于放行数" detail={burst.settledRows + ' / ' + burst.admittedCount + ' · 用量账本'} />
          </div>
          {active && <BarPlot unit="" series={['请求 / 租约 / 行数']} data={[
            { name: '放行', '请求 / 租约 / 行数': burst.admittedCount },
            { name: '拒绝', '请求 / 租约 / 行数': burst.rejectedCount },
            { name: '活跃租约', '请求 / 租约 / 行数': burst.activeLeasesAfter },
            { name: 'SETTLED', '请求 / 租约 / 行数': burst.settledRows },
          ]} />}
        </div>}
      </Experiment>
    </div>
  </>
}
