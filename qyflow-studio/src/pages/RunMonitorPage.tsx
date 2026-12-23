import { useEffect, useRef, useState } from 'react'
import { Activity, Clock3, Download, GitFork, History, ListTree, Play, RefreshCw, RotateCcw, Square, Terminal, Volume2, Waypoints, Zap } from 'lucide-react'
import { DagCanvas } from '../components/DagCanvas'
import { Timeline, instantMs } from '../components/Timeline'
import type { TimelineItem } from '../components/Timeline'
import { Empty, Field, Notice, PageTitle, PanelHeading, Spinner, Status, displayDate, errorText, integer, ms } from '../components/ui'
import { api, audioAssetUrl, streamResume, streamRun } from '../lib/api'
import { cacheModes } from '../lib/contracts'
import type {
  CacheMode, CheckpointSummary, EdgeState, ExecutionMode, Json, JsonObject, NodeExecutionRecord, NodeType, RunDetails,
  ResumeRequest, RunEvent, RunRequest, RunSummary, WorkflowMetadata, WorkflowSpec,
} from '../lib/contracts'
import { noRetry } from '../lib/graph'

const initialInput = JSON.stringify({ topic: '2026 边缘 AI 芯片产业链分析' }, null, 2)
type TokenOutput = { attempt: number; text: string }
type LiveState = {
  runId: string
  mode: ExecutionMode
  concurrency: number
  start: number
  firstToken?: number
  nodes: Record<string, TimelineItem>
  nodeTypes: Record<string, NodeType>
  records: Record<string, NodeExecutionRecord>
  tokens: Record<string, TokenOutput>
  events: RunEvent[]
  summary?: RunSummary
  terminalError?: string
}
type GraphReference = { spec: WorkflowSpec; exact: boolean }
type ResumeLaunch = { runId: string; request: ResumeRequest; graph?: GraphReference }

const textOf = (value: Json | undefined) => typeof value === 'string' ? value : value == null ? '—' : JSON.stringify(value)
const modeName = (mode: ExecutionMode) => mode === 'SERIAL' ? '串行模式' : '并行模式'
const isSummary = (run: RunDetails): run is RunSummary => 'durationMs' in run

function applyEvent(state: LiveState, event: RunEvent): LiveState {
  const next = { ...state, events: [...state.events, event].slice(-512) }
  switch (event.type) {
    case 'run_start':
      return { ...next, mode: event.payload.executionMode, concurrency: event.payload.maxConcurrency, start: event.timestampMs }
    case 'node_start':
      return {
        ...next,
        nodeTypes: { ...state.nodeTypes, [event.nodeId]: event.payload.nodeType },
        nodes: { ...state.nodes, [event.nodeId]: {
          nodeId: event.nodeId, nodeName: event.payload.name, status: 'RUNNING', durationMs: 0,
          startedAt: new Date(event.timestampMs).toISOString(), finishedAt: null,
        } },
      }
    case 'node_token': {
      const previous = state.tokens[event.nodeId]
      const { delta, attemptId } = event.payload
      return { ...next, firstToken: state.firstToken ?? event.timestampMs,
        tokens: { ...state.tokens, [event.nodeId]: {
          attempt: attemptId, text: (previous?.attempt === attemptId ? previous.text : '') + delta,
        } } }
    }
    case 'node_end':
    case 'node_skipped':
      return { ...next, records: { ...state.records, [event.nodeId]: event.payload.record },
        nodes: { ...state.nodes, [event.nodeId]: event.payload.record } }
    case 'node_replayed':
      return { ...next, records: { ...state.records, [event.nodeId]: event.payload.record },
        nodes: { ...state.nodes, [event.nodeId]: { ...event.payload.record, status: 'REPLAYED', durationMs: 0 } } }
    case 'run_end':
    case 'run_cancelled':
    case 'run_paused':
    case 'run_error':
      return 'summary' in event.payload ? { ...next, summary: event.payload.summary }
        : { ...next, terminalError: event.payload.errorMessage }
  }
}

function toInputs(input: string): JsonObject {
  const text = input.trim()
  if (!text) return {}
  if (!text.startsWith('{') && !text.startsWith('[')) return { topic: text }
  try {
    const value = JSON.parse(text)
    if (value && typeof value === 'object' && !Array.isArray(value)) return value as JsonObject
  } catch {
    throw new Error('运行输入中的 JSON 格式有误。')
  }
  throw new Error('运行输入需要 JSON 对象或普通主题文本。')
}

function buildGraph(
  reference: WorkflowSpec | undefined, items: TimelineItem[], nodeTypes: Record<string, NodeType>,
  edgeStates?: Record<string, EdgeState>,
) {
  if (!reference && !items.length) return undefined
  const known = new Set(reference?.nodes.map(node => node.id))
  const extra = items.filter(item => !known.has(item.nodeId))
  const base: WorkflowSpec = reference ?? { id: null, name: null, description: null, schemaVersion: 1, nodes: [], edges: [], metadata: {} }
  return {
    ...base,
    edges: edgeStates ? base.edges.filter(edge => edge.id in edgeStates) : base.edges,
    nodes: [...base.nodes, ...extra.map((item, index) => ({
      id: item.nodeId, name: item.nodeName, type: nodeTypes[item.nodeId] ?? 'START',
      position: { x: (index % 4) * 215, y: Math.max(0, ...base.nodes.map(node => node.position.y)) + 130 + Math.floor(index / 4) * 115 },
      config: {}, retry: noRetry, timeoutMs: null,
    }))],
  }
}

function sampleInputOf(spec?: WorkflowSpec): string | undefined {
  const sample = spec?.metadata?.sampleInput
  if (sample && typeof sample === 'object' && !Array.isArray(sample)) return JSON.stringify(sample, null, 2)
  return undefined
}

export function RunMonitorPage({
  workflows, launch, active,
}: { workflows: WorkflowMetadata[]; launch?: WorkflowSpec; active: boolean }) {
  const [workflowId, setWorkflowId] = useState('')
  const [inlineSpec, setInlineSpec] = useState<WorkflowSpec>()
  const [usePublished, setUsePublished] = useState(true)
  const [concurrency, setConcurrency] = useState(4)
  const [cacheMode, setCacheMode] = useState<CacheMode>('DEFAULT')
  const [tenant, setTenant] = useState('default')
  const [input, setInput] = useState(initialInput)
  const [live, setLive] = useState<LiveState>()
  const [reference, setReference] = useState<GraphReference>()
  const [history, setHistory] = useState<RunSummary[]>([])
  const [historical, setHistorical] = useState<RunDetails>()
  const [inspecting, setInspecting] = useState('')
  const [running, setRunning] = useState(false)
  const [cancelling, setCancelling] = useState(false)
  const [error, setError] = useState('')
  const [historyError, setHistoryError] = useState('')
  const [info, setInfo] = useState('')
  const [now, setNow] = useState(Date.now())
  const [outputTab, setOutputTab] = useState<'text' | 'trace'>('text')
  const [checkpointRows, setCheckpointRows] = useState<CheckpointSummary[]>([])
  const [checkpointError, setCheckpointError] = useState('')
  const [loadingCheckpoints, setLoadingCheckpoints] = useState(false)
  const [patchInputs, setPatchInputs] = useState('{}')
  const controller = useRef<AbortController>()
  const graphByRun = useRef(new Map<string, GraphReference>())
  const selected = workflows.find(item => item.id === workflowId)

  useEffect(() => {
    if (launch) {
      setInlineSpec(launch)
      setWorkflowId('')
      setUsePublished(false)
      setCacheMode('DEFAULT')
      const sample = sampleInputOf(launch)
      if (sample) setInput(sample)
    }
  }, [launch])
  useEffect(() => {
    if (!workflowId || inlineSpec) return
    let cancelled = false
    api.workflow(workflowId).then(details => {
      if (cancelled) return
      const sample = sampleInputOf(details.draft)
      if (sample) setInput(sample)
    }).catch(() => undefined)
    return () => { cancelled = true }
  }, [workflowId, inlineSpec])
  useEffect(() => {
    if (!workflowId && !inlineSpec && workflows.length) {
      const first = workflows.find(item => item.id === 'demo-multi-agent-research') ?? workflows[0]
      setWorkflowId(first.id)
      setUsePublished(first.publishedRevision > 0)
    }
  }, [workflowId, inlineSpec, workflows])
  useEffect(() => () => controller.current?.abort(), [])
  useEffect(() => {
    if (!running) return
    const timer = window.setInterval(() => setNow(Date.now()), 75)
    return () => window.clearInterval(timer)
  }, [running])
  useEffect(() => { if (active) void refreshHistory() }, [active])

  async function refreshHistory() {
    setHistoryError('')
    try { setHistory(await api.runs()) }
    catch (failure) { setHistoryError(errorText(failure)) }
  }

  async function start(resume?: ResumeLaunch) {
    if (controller.current || (!resume && !inlineSpec && !workflowId)) return
    let inputs: JsonObject = {}
    try { if (!resume) inputs = toInputs(input) }
    catch (failure) { setError(errorText(failure)); return }
    const abort = new AbortController()
    controller.current = abort
    setRunning(true)
    setCancelling(false)
    setError('')
    setInfo('')
    setOutputTab('text')
    const startTime = Date.now()
    let runId = ''
    let terminal = false
    setNow(startTime)
    const emptyLive: LiveState = { runId: '', mode: concurrency === 1 ? 'SERIAL' : 'PARALLEL', concurrency, start: startTime,
      nodes: {}, nodeTypes: {}, records: {}, tokens: {}, events: [] }
    if (!resume) {
      setHistorical(undefined)
      setReference(undefined)
      setLive(emptyLive)
    }
    try {
      const details = resume || inlineSpec ? undefined : await api.workflow(workflowId)
      const graph = resume ? resume.graph : inlineSpec ? { spec: inlineSpec, exact: true } : details ? { spec: details.draft, exact: !usePublished } : undefined
      if (abort.signal.aborted) return
      setReference(graph)
      const request: RunRequest = {
        tenantId: tenant.trim(), inputs, maxConcurrency: concurrency,
        ...(inlineSpec ? { inlineSpec, usePublished: false }
          : { workflowId, usePublished, revision: usePublished ? details?.publishedRevision : undefined,
            cacheMode: usePublished ? cacheMode : 'DEFAULT' }),
      }
      const onOpen = (id: string) => {
        runId = id
        if (graph) graphByRun.current.set(id, graph)
        setHistorical(undefined)
        setLive({ ...emptyLive, runId: id })
      }
      const onEvent = (event: RunEvent) => {
        setLive(state => state ? applyEvent(state, event) : state)
        if (event.type === 'run_end' || event.type === 'run_cancelled' || event.type === 'run_error' || event.type === 'run_paused') terminal = true
      }
      if (resume) await streamResume(resume.runId, resume.request, abort.signal, onOpen, onEvent)
      else await streamRun(request, abort.signal, onOpen, onEvent)
      if (!terminal && !abort.signal.aborted) throw new Error('SSE 在终态事件前断开。')
    } catch (failure) {
      if (!abort.signal.aborted) {
        setError(errorText(failure))
        if (runId) {
          const recovered = await api.run(runId).catch(() => null)
          if (recovered && isSummary(recovered)) {
            setLive(state => state ? { ...state, summary: recovered } : state)
            setInfo('已从运行历史恢复终态。')
          }
        }
      }
    } finally {
      controller.current = undefined
      setRunning(false)
      setCancelling(false)
      void refreshHistory()
    }
  }

  async function cancel() {
    if (!running || cancelling) return
    const current = controller.current
    if (!live?.runId) {
      current?.abort()
      setInfo('已中止连接。')
      return
    }
    setCancelling(true)
    setError('')
    try {
      const result = await api.cancel(live.runId)
      if (controller.current !== current) return
      setInfo(result.cancelled ? '引擎已接收取消请求。' : '运行已进入终态，正在接收结果。')
    } catch (failure) {
      if (controller.current === current) {
        setError(errorText(failure))
        setCancelling(false)
      }
    }
  }

  async function inspect(row: RunSummary) {
    setInspecting(row.runId)
    setError('')
    setInfo('')
    try {
      const run = await api.run(row.runId)
      const saved = graphByRun.current.get(run.runId)
      const workflow = saved ? undefined : await api.workflow(run.workflowId).catch(() => null)
      setReference(saved ?? (workflow ? { spec: workflow.draft, exact: false } : undefined))
      setHistorical(run)
      setOutputTab('text')
    } catch (failure) { setError(errorText(failure)) }
    finally { setInspecting('') }
  }

  const summary = historical ? isSummary(historical) ? historical : undefined : live?.summary
  const records = historical?.timeline ?? summary?.timeline ?? Object.values(live?.records ?? {})
  const rawItems: TimelineItem[] = historical?.timeline ?? summary?.timeline ?? Object.values(live?.nodes ?? {})
  const replayed = new Set(summary?.replayedNodeIds ?? [])
  const items: TimelineItem[] = rawItems.map(item => replayed.has(item.nodeId)
    ? { ...item, status: 'REPLAYED', durationMs: 0 } : item)
  const observedTypes = historical ? {} : live?.nodeTypes ?? {}
  const graph = buildGraph(reference?.spec, items, observedTypes, summary?.edgeStates)
  const typeByNode = { ...Object.fromEntries(reference?.spec.nodes.map(node => [node.id, node.type]) ?? []), ...observedTypes }
  const unknownIds = new Set(items.filter(item => !(item.nodeId in typeByNode)).map(item => item.nodeId))
  const progress = Object.fromEntries(items.map(item => [item.nodeId, {
    status: item.status, durationMs: item.finishedAt ? item.durationMs : undefined,
  }]))
  const streamed = historical ? {} : live?.tokens ?? {}
  const streamIds = [...new Set([...Object.keys(streamed), ...records.filter(record =>
    typeByNode[record.nodeId] === 'LLM' || typeByNode[record.nodeId] === 'AGENT_GRAPH'
    || record.tokenUsage.promptTokens + record.tokenUsage.completionTokens > 0 || record.trace.length,
  ).map(record => record.nodeId)])]
  const traced = records.filter(record => record.trace.length)
  const startedAt = historical?.createdAt ?? summary?.createdAt
  const origin = startedAt ? instantMs(startedAt) : live?.start ?? now
  const duration = summary?.durationMs ?? (running ? Math.max(0, now - origin) : undefined)
  const ttft = summary ? summary.ttftMs : !historical && live?.firstToken !== undefined ? Math.max(0, live.firstToken - origin) : undefined
  const mode = summary?.executionMode ?? (!historical ? live?.mode : undefined)
  const shownId = historical?.runId ?? live?.runId
  const runStatus = historical?.status ?? summary?.status ?? (running ? cancelling ? 'CANCELLING' : 'RUNNING' : live?.terminalError ? 'FAILED' : undefined)
  const prompt = summary?.totalPromptTokens ?? records.reduce((total, record) => total + record.tokenUsage.promptTokens, 0)
  const completion = summary?.totalCompletionTokens ?? records.reduce((total, record) => total + record.tokenUsage.completionTokens, 0)
  const audioRecords = records.filter(record => typeof record.outputs.audioUrl === 'string')
  const checkpointRunId = summary?.runId ?? (historical ? historical.runId : undefined)

  useEffect(() => {
    let stale = false
    setCheckpointRows([])
    setCheckpointError('')
    setPatchInputs(JSON.stringify(runStatus === 'PAUSED' ? { approved: true } : runStatus === 'FAILED' ? { failA: false } : {}, null, 2))
    if (!checkpointRunId) { setLoadingCheckpoints(false); return }
    setLoadingCheckpoints(true)
    api.checkpoints(checkpointRunId).then(rows => {
      if (!stale) setCheckpointRows(rows)
    }).catch(failure => {
      if (!stale) setCheckpointError(errorText(failure))
    }).finally(() => { if (!stale) setLoadingCheckpoints(false) })
    return () => { stale = true }
  }, [checkpointRunId, runStatus])

  function resumeFrom(checkpointId?: string) {
    if (!checkpointRunId || running || inspecting) return
    try {
      const patch = JSON.parse(patchInputs) as Json
      if (!patch || typeof patch !== 'object' || Array.isArray(patch)) throw new Error('补丁输入需要 JSON 对象。')
      void start({ runId: checkpointRunId, graph: reference, request: { checkpointId, patchInputs: patch, forkNewRun: true } })
    } catch (failure) {
      setCheckpointError(errorText(failure))
    }
  }

  return <>
    <PageTitle title="实时运行监控" subtitle="通过 SSE 观察节点并行、流式输出与 ReAct 执行轨迹。" />
    <form className="panel run-launcher" onSubmit={event => { event.preventDefault(); void start() }}>
      <div className="launcher-fields">
        <Field label="工作流"><select className="input" value={inlineSpec ? '@canvas' : workflowId} disabled={running} onChange={event => {
          if (event.target.value === '@canvas') return
          const next = workflows.find(item => item.id === event.target.value)
          setInlineSpec(undefined); setWorkflowId(event.target.value); setUsePublished((next?.publishedRevision ?? 0) > 0)
        }}>
          {!workflowId && !inlineSpec && <option value="">选择工作流</option>}
          {inlineSpec && <option value="@canvas">画布快照 · {inlineSpec.name}</option>}
          {workflows.map(item => <option key={item.id} value={item.id}>{item.name}</option>)}
        </select></Field>
        <Field label="版本"><select className="input" value={inlineSpec ? 'inline' : usePublished ? 'published' : 'draft'}
          disabled={running || !!inlineSpec} onChange={event => setUsePublished(event.target.value === 'published')}>
          {!!selected?.publishedRevision && <option value="published">已发布 v{selected.publishedRevision}</option>}
          <option value="draft">最新草稿</option>{inlineSpec && <option value="inline">画布快照</option>}
        </select></Field>
        <Field label="执行模式"><select className="input" value={concurrency} disabled={running} onChange={event => setConcurrency(Number(event.target.value))}>
          <option value={4}>并行模式 · 4</option><option value={1}>串行模式 · 1</option>
        </select></Field>
        <Field label="缓存模式"><select className="input mono" value={usePublished && !inlineSpec ? cacheMode : 'DEFAULT'}
          disabled={running || !usePublished || !!inlineSpec} onChange={event => setCacheMode(event.target.value as CacheMode)}>
          {cacheModes.map(item => <option key={item}>{item}</option>)}
        </select></Field>
        <Field label="租户 ID"><input className="input mono" value={tenant} maxLength={128} required
          disabled={running} onChange={event => setTenant(event.target.value)} /></Field>
      </div>
      <details className="details-box run-input" open><summary>运行输入 · JSON 或主题文本（切换工作流自动填入示例输入）</summary>
        <textarea className="input mono" rows={3} aria-label="运行输入" value={input} disabled={running}
          onChange={event => setInput(event.target.value)} />
      </details>
      <div className="action-row">
        <button className="button button-primary" disabled={running || !!inspecting || (!workflowId && !inlineSpec)}>
          {running ? <Spinner /> : <Play size={16} />}启动流式运行
        </button>
        <button type="button" className="button button-danger" disabled={!running || cancelling || !!summary}
          onClick={() => void cancel()}><Square size={15} />强制取消运行</button>
      </div>
    </form>
    {error && <Notice>{error}</Notice>}
    {info && <Notice tone="info">{info}</Notice>}
    {(summary?.errorMessage || (!historical && live?.terminalError)) && <Notice tone={runStatus === 'CANCELLED' || runStatus === 'PAUSED' ? 'info' : 'error'}>
      {summary?.errorMessage || live?.terminalError}
    </Notice>}
    <div className="run-kpis">
      <div className="metric"><span><Activity size={15} />运行状态</span><div>{runStatus ? <Status value={runStatus} /> : <b>待启动</b>}</div></div>
      <div className="metric run-id"><span><Waypoints size={15} />Run ID</span><b className="mono" title={shownId}>{shownId || '—'}</b>
        {summary?.parentRunId && <small title={summary.parentRunId}>来源 {summary.parentRunId.slice(0, 8)}…</small>}</div>
      <div className="metric"><span><GitFork size={15} />执行模式</span><b>{mode ? modeName(mode) : '—'}</b>{mode && <small className="mono">maxConcurrency={summary?.maxConcurrency ?? live?.concurrency}</small>}</div>
      <div className="metric"><span><Zap size={15} />TTFT</span><b className="mono" title={summary ? undefined : '运行期间按 SSE 时间戳估算'}>{ttft == null ? '—' : ms(ttft)} <small>ms</small></b></div>
      <div className="metric"><span><Clock3 size={15} />端到端耗时</span><b className="mono">{duration === undefined ? '—' : ms(duration)} <small>ms</small></b></div>
      <div className="metric"><span><Terminal size={15} />Token 总量</span><b className="mono">{live || historical ? integer.format(prompt + completion) : '—'}</b><small className="mono">P {prompt} / C {completion}</small></div>
    </div>
    <div className="monitor-grid">
      <section className="panel run-graph">
        <PanelHeading title="实时 DAG" detail={reference && !reference.exact ? '连线参考当前草稿，节点状态来自运行记录。' : undefined}
          action={<span className={'tag ' + (running ? 'tag-indigo' : '')}>{running ? 'SSE 直播' : historical ? '历史回放' : '执行拓扑'}</span>} />
        <div className="run-dag">{graph ? <DagCanvas spec={graph} fitKey={(shownId ?? '') + ':' + graph.nodes.length + ':' + active}
          progress={progress} edgeStates={summary?.edgeStates} unknownIds={unknownIds} /> : <Empty>启动运行或选择历史记录</Empty>}</div>
      </section>
      <section className="panel run-timeline">
        <PanelHeading title="节点执行时间轴" detail="以运行起点对齐，横轴单位为毫秒。" action={<Clock3 size={17} className="text-brand" />} />
        <Timeline items={items} origin={origin} now={now} />
      </section>
    </div>
    <section className="panel run-output">
      <PanelHeading title="实时输出与 Agent Trace" action={<div className="segmented">
        <button className={outputTab === 'text' ? 'segment-active' : ''} onClick={() => setOutputTab('text')}><Terminal size={14} />Token 输出</button>
        <button className={outputTab === 'trace' ? 'segment-active' : ''} onClick={() => setOutputTab('trace')}><ListTree size={14} />ReAct Trace{traced.length ? ' · ' + traced.length : ''}</button>
      </div>} />
      {outputTab === 'text' ? <div className="output-body">
        {audioRecords.map(record => {
          const output = record.outputs
          const url = audioAssetUrl(String(output.audioUrl))
          return <div key={record.nodeId} className="audio-card">
            <div className="audio-card-header"><span className="audio-icon"><Volume2 size={23} /></span>
              <div><h3>超拟人音频播放器</h3><p>{record.nodeName ?? record.nodeId}</p></div>
              <a className="button button-small ml-auto" href={url + '?download=true'} download><Download size={15} />下载音频</a>
            </div>
            <div className="flex flex-wrap gap-2">
              {[output.voice, output.provider, output.format, typeof output.durationMs === 'number' ? (output.durationMs / 1000).toFixed(1) + ' 秒' : null]
                .filter(value => value != null).map((value, index) => <span key={index} className="tag">{String(value)}</span>)}
            </div>
            <audio controls preload="metadata" src={url} aria-label="超拟人音频试听" />
            {typeof output.textPreview === 'string' && <p className="audio-preview">{output.textPreview}</p>}
          </div>
        })}
        {(summary?.outputText || records.some(record => typeByNode[record.nodeId] === 'END' && record.status === 'SUCCEEDED')) &&
          <div className="output-entry final-output"><b>END · 最终输出</b><pre>{summary?.outputText ?? records.filter(record =>
            typeByNode[record.nodeId] === 'END' && record.status === 'SUCCEEDED').map(record => record.textOutput).join('\n')}</pre></div>}
        {streamIds.map(id => {
          const record = records.find(item => item.nodeId === id)
          const label = record?.nodeName ?? live?.nodes[id]?.nodeName ?? id
          return <div className="output-entry" key={id}><b>{label} <code>{id}</code></b>
            <pre>{record?.textOutput ?? streamed[id]?.text ?? record?.errorMessage ?? '等待 Token…'}</pre>
          </div>
        })}
        {!streamIds.length && !summary?.outputText && !audioRecords.length && <Empty>运行过程中将在此显示模型输出。</Empty>}
      </div> : <div className="output-body">
        {!traced.length && <Empty>ReAct 节点完成后，执行轨迹将在此显示。</Empty>}
        {traced.map(record => <div key={record.nodeId}>
          <h3 className="trace-title">{record.nodeName ?? record.nodeId} <code>{record.nodeId}</code></h3>
          <div className="table-scroll"><table><thead><tr><th>步骤</th><th>执行摘要</th><th>工具</th><th>参数</th><th>观察结果</th></tr></thead>
            <tbody>{record.trace.map((step, index) => <tr key={index}>
              <td className="mono">{textOf(step.step)}</td><td>{textOf(step.thoughtSummary)}</td>
              <td className="mono">{textOf(step.tool) || '—'}</td><td><code>{textOf(step.args)}</code></td><td>{textOf(step.observation)}</td>
            </tr>)}</tbody></table></div>
        </div>)}
      </div>}
      {!historical && <details className="raw-log"><summary>原始 SSE 事件 · 最近 {live?.events.length ?? 0} 帧</summary>
        <pre>{live?.events.map(event => JSON.stringify(event)).join('\n') || '暂无事件'}</pre>
      </details>}
    </section>
    <section className="panel checkpoint-panel">
      <PanelHeading title="Checkpoint 检查点链" detail="从已提交的节点状态恢复执行，或选择任意历史步骤进行 Time-Travel。"
        action={<History size={18} className="text-brand" />} />
      {checkpointError && <Notice>{checkpointError}</Notice>}
      {loadingCheckpoints ? <div className="checkpoint-loading"><Spinner />加载检查点…</div>
        : !checkpointRows.length ? <Empty>运行结束或暂停后将在此显示检查点。</Empty>
          : <>
            <div className="checkpoint-action">
              <Field label="恢复输入补丁 · patchInputs"><textarea className="input mono" rows={3}
                value={patchInputs} disabled={running} onChange={event => { setPatchInputs(event.target.value); setCheckpointError('') }} /></Field>
              <button className="button button-primary" disabled={running || !!inspecting} onClick={() => resumeFrom()}>
                <Play size={16} />{runStatus === 'PAUSED' ? '审批恢复' : '从断点继续'}
              </button>
            </div>
            <div className="table-scroll"><table><thead><tr><th>检查点</th><th>状态</th><th>已完成节点</th><th>提交时间</th><th>Time-Travel</th></tr></thead>
              <tbody>{checkpointRows.map(row => <tr key={row.checkpointId}>
                <td><b className="mono">Step #{row.step}</b> · {row.cursorNodeId ?? '运行终态'}<br />
                  <small className="mono text-slate-500" title={row.checkpointId}>{row.checkpointId.slice(0, 12)}…</small></td>
                <td>{row.status === 'RUNNING' ? <span className="status status-completed" title="RUNNING"><i />已提交</span>
                  : <Status value={row.status} />}</td><td className="mono">{row.completedNodeCount}</td>
                <td className="mono">{displayDate(row.createdAt)}</td>
                <td><button className="button button-small" disabled={running || !!inspecting} onClick={() => resumeFrom(row.checkpointId)}>
                  <RotateCcw size={13} />从此步回放</button></td>
              </tr>)}</tbody></table></div>
          </>}
    </section>
    <section className="panel">
      <PanelHeading title="最近运行" detail="选择一条记录查看节点计时与持久化输出。"
        action={<button className="button button-small" onClick={() => void refreshHistory()}><RefreshCw size={14} />刷新</button>} />
      {historyError && <Notice>{historyError}</Notice>}
      {!history.length ? <Empty>暂无运行记录</Empty> : <div className="table-scroll"><table>
        <thead><tr><th><History size={14} className="inline mr-1" />Run ID</th><th>工作流</th><th>模式</th><th>状态</th><th>耗时</th><th>开始时间</th></tr></thead>
        <tbody>{history.map(row => <tr key={row.runId} className={shownId === row.runId ? 'selected-row' : ''}>
          <td><button className="link-button mono" title={row.runId} disabled={running || !!inspecting} onClick={() => void inspect(row)}>
            {inspecting === row.runId ? '加载中…' : row.runId}
          </button></td>
          <td>{workflows.find(item => item.id === row.workflowId)?.name ?? row.workflowId} <span className="tag">{row.revision ? 'v' + row.revision : '草稿/快照'}</span></td>
          <td>{modeName(row.executionMode)}</td><td><Status value={row.status} /></td>
          <td className="mono">{row.durationMs} ms</td><td className="mono">{displayDate(row.createdAt)}</td>
        </tr>)}</tbody>
      </table></div>}
    </section>
  </>
}
