import { useEffect, useRef, useState } from 'react'
import {
  ArrowDownToLine, ArrowRight, CheckCircle2, ChevronRight, GitBranch, GitFork, LayoutGrid,
  ListChecks, Plus, RefreshCw, Rocket, Sparkles, Workflow, X,
} from 'lucide-react'
import type { Connection } from '@xyflow/react'
import { DagCanvas } from '../components/DagCanvas'
import { Inspector } from '../components/Inspector'
import { Empty, Field, Notice, PageTitle, PanelHeading, Spinner, errorText } from '../components/ui'
import { api } from '../lib/api'
import { edgeKinds, nodeTypes } from '../lib/contracts'
import type { Draft, EdgeKind, EdgeSpec, NodeSpec, Validation, WorkflowMetadata, WorkflowSpec } from '../lib/contracts'
import { edgeAppearance, emptyWorkflow, layoutWorkflow, newNode, nodeAppearance } from '../lib/graph'

const examples = [
  '构建一个三路并行的 AI 投研分析工作流：技术、风险、市场三个 Agent 并行分析后汇总报告',
  '构建一个带异常补偿分支的菱形并发审批工作流',
  '构建一个受控 ReAct 工具调用智能体',
  '构建一个 AI 播客创作工作流：先并行提炼资料与金句，再改写口播稿并用超拟人语音合成输出音频',
]

function DraftDrawer({ onClose, onApply }: { onClose: () => void; onApply: (draft: Draft) => void }) {
  const dialog = useRef<HTMLDialogElement>(null)
  const [requirement, setRequirement] = useState('')
  const [result, setResult] = useState<Draft>()
  const [error, setError] = useState('')
  const [waiting, setWaiting] = useState(false)
  useEffect(() => { dialog.current?.showModal() }, [])

  async function generate() {
    setWaiting(true)
    setError('')
    setResult(undefined)
    try { setResult(await api.draft({ requirement: requirement.trim() })) }
    catch (failure) { setError(errorText(failure)) }
    finally { setWaiting(false) }
  }

  return <dialog ref={dialog} className="drawer" aria-labelledby="draft-title" onCancel={onClose}>
    <div className="drawer-title">
      <span className="icon-tile bg-indigo-100 text-brand"><Sparkles size={21} /></span>
      <div><h2 id="draft-title">自然语言生成工作流</h2><p>描述任务、分支和输出，生成可编辑的 DAG。</p></div>
      <button type="button" className="button button-icon ml-auto" onClick={onClose} aria-label="关闭"><X size={19} /></button>
    </div>
    <form className="drawer-body" onSubmit={event => { event.preventDefault(); void generate() }}>
      <Field label="工作流需求"><textarea className="input" rows={6} placeholder="例如，将三路分析结果汇总成一份报告…" autoFocus
        value={requirement} onChange={event => { setRequirement(event.target.value); setResult(undefined) }} disabled={waiting} /></Field>
      <div className="field">
        <span>试试这些示例</span>
        {examples.map(example => <button className="example-button" type="button" key={example} disabled={waiting}
          onClick={() => { setRequirement(example); setResult(undefined) }}>{example}<ChevronRight size={15} /></button>)}
      </div>
      <button className="button button-primary" disabled={waiting || !requirement.trim()}>
        {waiting ? <Spinner /> : <Sparkles size={16} />}{waiting ? '生成中…' : '生成 DAG'}
      </button>
      {error && <Notice>{error}</Notice>}
      {result && <div className="draft-result">
        <div className="flex flex-wrap items-center gap-2">
          <b>{result.spec.name}</b>
          <span className={'tag ' + (result.validationStatus.valid ? 'tag-green' : 'tag-rose')}>
            {result.validationStatus.valid ? 'DAG 校验通过' : 'DAG 校验失败'}
          </span>
        </div>
        <p>{result.explanation}</p>
        <div className="mono text-xs text-slate-500">{result.spec.nodes.length} 个节点 · {result.spec.edges.length} 条连线</div>
        {[...new Set([...result.warnings, ...result.validationStatus.warnings, ...result.validationStatus.errors])].map(item =>
          <p className="text-amber-700" key={item}>{item}</p>)}
        <button type="button" className="button button-primary w-full" onClick={() => onApply(result)}>
          应用到画布<ArrowRight size={16} />
        </button>
      </div>}
    </form>
  </dialog>
}

type Props = {
  workflows: WorkflowMetadata[]
  refresh: () => Promise<WorkflowMetadata[] | undefined>
  onLaunch: (spec: WorkflowSpec) => void
  active: boolean
}

export function WorkflowStudioPage({ workflows, refresh, onLaunch, active }: Props) {
  const [spec, setSpec] = useState<WorkflowSpec>()
  const [selection, setSelection] = useState<{ type: 'node' | 'edge'; id: string }>()
  const [kind, setKind] = useState<EdgeKind>('NORMAL')
  const [fit, setFit] = useState(0)
  const [loadingId, setLoadingId] = useState('')
  const [busy, setBusy] = useState('')
  const [error, setError] = useState('')
  const [message, setMessage] = useState('')
  const [validation, setValidation] = useState<Validation>()
  const [drawer, setDrawer] = useState(false)
  const [revision, setRevision] = useState(0)
  const [dirty, setDirty] = useState(false)
  const initialized = useRef(false)

  async function select(workflowId: string) {
    setLoadingId(workflowId)
    setError('')
    setMessage('')
    setValidation(undefined)
    try {
      const workflow = await api.workflow(workflowId)
      setSpec(workflow.draft)
      setRevision(workflow.publishedRevision)
      setDirty(false)
      const firstConfigurable = workflow.draft.nodes.find(node => node.type !== 'START' && node.type !== 'END')
      setSelection(firstConfigurable ? { type: 'node', id: firstConfigurable.id } : undefined)
      setFit(value => value + 1)
    } catch (failure) { setError(errorText(failure)) }
    finally { setLoadingId('') }
  }

  useEffect(() => {
    if (!workflows.length || initialized.current) return
    initialized.current = true
    void select(workflows.find(workflow => workflow.id === 'demo-multi-agent-research')?.id ?? workflows[0].id)
  }, [workflows])

  function applySpec(next: WorkflowSpec, publishedRevision = 0, edited = true) {
    initialized.current = true
    setSpec(next)
    setSelection(undefined)
    setRevision(publishedRevision)
    setDirty(edited)
    setValidation(undefined)
    setMessage('')
    setError('')
    setFit(value => value + 1)
  }

  function editSpec(update: (current: WorkflowSpec) => WorkflowSpec) {
    setSpec(current => current ? update(current) : current)
    setValidation(undefined)
    setMessage('')
    setDirty(true)
  }

  function addNode(type: NodeSpec['type']) {
    const current = spec ?? emptyWorkflow()
    const node = newNode(type, current.nodes.length)
    if (!spec) applySpec({ ...current, nodes: [node] })
    else editSpec(value => ({ ...value, nodes: [...value.nodes, node] }))
    setSelection({ type: 'node', id: node.id })
  }

  function connect({ source, target }: Connection) {
    if (!source || !target || source === target || !spec ||
      spec.edges.some(edge => edge.source === source && edge.target === target && edge.kind === kind)) return
    const edge = { id: 'edge-' + crypto.randomUUID(), source, target, kind, conditionLabel: null }
    editSpec(value => ({ ...value, edges: [...value.edges, edge] }))
    setSelection({ type: 'edge', id: edge.id })
  }

  function removeSelection() {
    if (!selection) return
    editSpec(value => selection.type === 'node' ? {
      ...value, nodes: value.nodes.filter(node => node.id !== selection.id),
      edges: value.edges.filter(edge => edge.source !== selection.id && edge.target !== selection.id),
    } : { ...value, edges: value.edges.filter(edge => edge.id !== selection.id) })
    setSelection(undefined)
  }

  function updateNode(next: NodeSpec) {
    editSpec(value => ({ ...value, nodes: value.nodes.map(node => node.id === next.id ? next : node) }))
  }

  function updateEdge(next: EdgeSpec) {
    editSpec(value => ({ ...value, edges: value.edges.map(edge => edge.id === next.id ? next : edge) }))
  }

  function canSubmit() {
    return (document.getElementById('workflow-inspector') as HTMLFormElement | null)?.reportValidity() !== false
  }

  async function perform(action: 'validate' | 'save' | 'publish') {
    if (!spec || !canSubmit()) return
    setBusy(action)
    setMessage('')
    setError('')
    setValidation(undefined)
    try {
      if (action === 'validate') {
        setValidation(await api.validate(spec))
      } else {
        const needsSave = action === 'save' || dirty || revision === 0
        const details = needsSave ? await api.save(spec) : undefined
        if (details) {
          setSpec(details.draft)
          setRevision(details.publishedRevision)
          setDirty(false)
        }
        if (action === 'publish') {
          const published = await api.publish(details?.id ?? spec.id ?? '')
          setRevision(published.revision)
          setMessage('已发布修订 v' + published.revision + '。')
        } else setMessage('工作流草稿已保存。')
      }
    } catch (failure) { setError(errorText(failure)) }
    finally {
      if (action !== 'validate') void refresh()
      setBusy('')
    }
  }

  const locked = Boolean(busy || loadingId)
  const node = selection?.type === 'node' ? spec?.nodes.find(item => item.id === selection.id) : undefined
  const edge = selection?.type === 'edge' ? spec?.edges.find(item => item.id === selection.id) : undefined
  return <>
    <PageTitle title="工作流编排画布" subtitle="编排节点与分支，校验 DAG 并发布可执行修订。" actions={<>
      <button className="button" disabled={!spec || locked} onClick={() => void perform('validate')}>
        {busy === 'validate' ? <Spinner /> : <ListChecks size={16} />}校验 DAG
      </button>
      <button className="button" disabled={!spec || locked} onClick={() => void perform('save')}>
        {busy === 'save' ? <Spinner /> : <ArrowDownToLine size={16} />}保存草稿
      </button>
      <button className="button" disabled={!spec || locked} onClick={() => void perform('publish')}>
        {busy === 'publish' ? <Spinner /> : <Rocket size={16} />}发布修订
      </button>
      <button className="button button-primary" disabled={!spec || locked} onClick={() => { if (spec && canSubmit()) onLaunch(spec) }}>
        立即运行<ArrowRight size={17} />
      </button>
    </>} />
    {error && <Notice>{error}</Notice>}
    {message && <Notice tone="success">{message}</Notice>}
    {validation && <Notice tone={validation.valid ? 'success' : 'error'}>
      <b>{validation.valid ? 'DAG 校验通过' : 'DAG 校验失败'}</b>
      {!!validation.topologyOrder.length && <div className="mono break-all">{validation.topologyOrder.join(' → ')}</div>}
      {[...validation.errors, ...validation.warnings].map(item => <div key={item}>{item}</div>)}
    </Notice>}
    <div className="studio-grid">
      <aside className="panel studio-library">
        <PanelHeading title="工作流库" action={<div className="flex gap-1">
          <button className="button button-icon compact" disabled={locked} onClick={() => void refresh()} title="刷新工作流" aria-label="刷新工作流"><RefreshCw size={14} /></button>
          <button className="button button-icon compact" disabled={locked} onClick={() => applySpec(emptyWorkflow())} title="新建工作流" aria-label="新建工作流"><Plus size={16} /></button>
        </div>} />
        <div className="workflow-list">
          {workflows.map(item => <button key={item.id} className={'workflow-item' + (spec?.id === item.id ? ' workflow-active' : '')}
            onClick={() => void select(item.id)} disabled={locked}>
            {loadingId === item.id ? <Spinner size={15} /> : <Workflow size={16} />}
            <span className="min-w-0"><b title={item.name}>{item.name}</b><code title={item.id}>{item.id}</code></span>
            <span className="tag">{item.publishedRevision ? 'v' + item.publishedRevision : '草稿'}</span>
          </button>)}
          {!workflows.length && <p className="muted px-2 py-3 text-xs">暂无已保存工作流</p>}
        </div>
        <div className="library-section">
          <button className="button ai-button" onClick={() => setDrawer(true)} disabled={locked}><Sparkles size={16} />自然语言生成工作流<ChevronRight size={15} className="ml-auto" /></button>
        </div>
        <div className="library-section">
          <h2><LayoutGrid size={15} />节点面板</h2>
          <div className="palette-list">
            {nodeTypes.map(type => {
              const look = nodeAppearance[type]
              const Icon = look.icon
              return <button key={type} className="palette-button" onClick={() => addNode(type)} disabled={locked}>
                <span className="palette-icon" style={{ color: look.accent, background: look.soft }}><Icon size={14} /></span>
                <span>{look.label}<code>{type}</code></span><Plus size={14} className="ml-auto text-slate-400" />
              </button>
            })}
          </div>
        </div>
        <div className="library-section">
          <Field label={<><GitBranch size={14} />新建连线类型</>}><select className="input mono" value={kind} onChange={event => setKind(event.target.value as EdgeKind)}>
            {edgeKinds.map(option => <option key={option} value={option}>{edgeAppearance[option].label} · {option}</option>)}
          </select></Field>
        </div>
      </aside>
      <section className="panel studio-canvas">
        <div className="canvas-toolbar">
          <div className="min-w-0">
            <div className="canvas-title"><GitFork size={18} />
              {spec ? <input aria-label="工作流名称" className="inline-title" value={spec.name ?? ''} maxLength={255}
                disabled={locked} onChange={event => editSpec(value => ({ ...value, name: event.target.value }))} /> : <b>DAG 画布</b>}
              {revision > 0 && <span className="tag tag-indigo">v{revision}</span>}
              {dirty && <span className="tag tag-amber">未保存</span>}
            </div>
            {spec?.id && <div className="canvas-meta mono" title={spec.id}>{spec.id}</div>}
          </div>
          <button className="button button-small" disabled={!spec?.nodes.length || locked}
            onClick={() => { editSpec(layoutWorkflow); setFit(value => value + 1) }}><LayoutGrid size={15} />自动布局</button>
        </div>
        <div className="studio-dag">
          {spec && <DagCanvas spec={spec} fitKey={fit + ':' + active} selectedId={node?.id} selectedEdgeId={edge?.id}
            onNodeSelect={id => setSelection({ id, type: 'node' })} onEdgeSelect={id => setSelection({ id, type: 'edge' })}
            onClearSelection={() => setSelection(undefined)} onConnect={locked ? undefined : connect}
            onPositions={locked ? undefined : positions => editSpec(value => ({
              ...value, nodes: value.nodes.map(item => positions[item.id] ? { ...item, position: positions[item.id] } : item),
            }))} />}
          {!spec?.nodes.length && <div className="canvas-empty">
            {loadingId ? <Empty>正在加载工作流…</Empty> : <Empty>从工作流库选择 DAG，或从节点面板开始编排。</Empty>}
          </div>}
        </div>
        <div className="canvas-footer">
          <span className="flex items-center gap-2"><CheckCircle2 size={13} />{spec?.nodes.length ?? 0} 个节点<span className="dot-separator">·</span>{spec?.edges.length ?? 0} 条连线</span>
          <div className="legend">{edgeKinds.map(item => <span key={item}><i style={{ borderColor: edgeAppearance[item].color, borderStyle: item === 'ON_ERROR' ? 'dashed' : 'solid' }} />{edgeAppearance[item].label}</span>)}</div>
        </div>
      </section>
      <Inspector node={node} edge={edge} onNode={updateNode} onEdge={updateEdge} onDelete={removeSelection} disabled={locked} />
    </div>
    {drawer && <DraftDrawer onClose={() => setDrawer(false)} onApply={draft => {
      const existing = workflows.find(item => item.id === draft.spec.id)
      applySpec({ ...draft.spec, id: draft.spec.id || emptyWorkflow().id }, existing?.publishedRevision)
      setValidation(draft.validationStatus)
      setDrawer(false)
    }} />}
  </>
}
