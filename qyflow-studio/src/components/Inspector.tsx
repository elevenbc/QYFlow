import { useEffect, useState } from 'react'
import { MousePointer2, Settings2, Trash2 } from 'lucide-react'
import { edgeKinds } from '../lib/contracts'
import type { EdgeKind, EdgeSpec, Json, JsonObject, NodeSpec } from '../lib/contracts'
import { edgeAppearance, nodeAppearance } from '../lib/graph'
import { Empty, Field, PanelHeading } from './ui'

function JsonEditor({
  label, value, onChange, objectOnly = false,
}: { label: string; value: Json; onChange: (value: Json) => void; objectOnly?: boolean }) {
  const encoded = JSON.stringify(value, null, 2)
  const [text, setText] = useState(encoded)
  const [error, setError] = useState('')
  useEffect(() => { setText(encoded); setError('') }, [encoded])
  return <Field label={label}><textarea className="input mono" rows={4} value={text}
    onChange={event => {
      const input = event.currentTarget
      setText(input.value)
      try {
        const json = JSON.parse(input.value) as Json
        if (objectOnly && (!json || typeof json !== 'object' || Array.isArray(json))) throw new Error('需要 JSON 对象。')
        input.setCustomValidity('')
        setError('')
      } catch {
        input.setCustomValidity('请输入有效的' + (objectOnly ? ' JSON 对象。' : ' JSON。'))
        setError(input.validationMessage)
      }
    }}
    onBlur={event => {
      if (event.currentTarget.validity.valid && text !== encoded) onChange(JSON.parse(text) as Json)
    }} />{error && <small className="text-rose-700">{error}</small>}</Field>
}

function NodeInspector({ node, update }: { node: NodeSpec; update: (node: NodeSpec) => void }) {
  const Icon = nodeAppearance[node.type].icon
  const setConfig = (key: string, value: Json | undefined) => {
    const config = { ...node.config }
    if (value === undefined) delete config[key]
    else config[key] = value
    update({ ...node, config })
  }
  const textField = (key: string, label: string, rows?: number) => {
    const value = typeof node.config[key] === 'string' ? node.config[key] as string : ''
    return <Field label={label}>{rows
      ? <textarea className="input mono" rows={rows} value={value} onChange={event => setConfig(key, event.target.value)} />
      : <input className="input mono" value={value} onChange={event => setConfig(key, event.target.value || undefined)} />}
    </Field>
  }
  const integerField = (key: string, label: string, min: number, fallback?: number) => <Field label={label}>
    <input className="input mono" type="number" min={min} max={2147483647} step={1} placeholder={String(fallback ?? '')}
      value={typeof node.config[key] === 'number' ? node.config[key] as number : ''}
      onChange={event => setConfig(key, event.target.value === '' ? undefined : event.target.valueAsNumber)} />
  </Field>
  return <>
    <div className="inspector-target">
      <span className="icon-tile" style={{ color: nodeAppearance[node.type].accent, background: nodeAppearance[node.type].soft }}><Icon size={18} /></span>
      <div className="min-w-0"><b>{nodeAppearance[node.type].label}</b><code title={node.id}>{node.id}</code></div>
    </div>
    <Field label="节点名称"><input className="input" value={node.name ?? ''}
      onChange={event => update({ ...node, name: event.target.value })} /></Field>
    {node.type === 'LLM' && <>
      {textField('prompt', '提示词 · prompt', 3)}
      {node.config.model && typeof node.config.model === 'object'
        ? <JsonEditor label="模型 · model" value={node.config.model} onChange={value => setConfig('model', value)} />
        : textField('model', '模型 · model')}
      <div className="form-pair">{textField('provider', 'Provider')}{textField('modelPool', '模型池')}</div>
      <div className="form-pair">{integerField('ttftMs', 'TTFT (ms)', 0, 100)}{integerField('streamMs', '流式 (ms)', 0, 500)}</div>
    </>}
    {node.type === 'HTTP_TOOL' && <>
      {textField('url', '请求 URL')}
      <Field label="HTTP 方法"><select className="input mono" value={String(node.config.method ?? 'GET').toUpperCase()}
        onChange={event => setConfig('method', event.target.value)}><option>GET</option><option>POST</option></select></Field>
    </>}
    {node.type === 'CONDITION' && <JsonEditor label="条件表达式 · expression" objectOnly
      value={node.config.expression ?? {
        left: node.config.left ?? null, operator: node.config.operator ?? 'equals', right: node.config.right ?? null,
      }} onChange={value => setConfig('expression', value)} />}
    {node.type === 'AGENT_GRAPH' && <>
      {textField('task', '任务 · task', 3)}
      <div className="form-pair">{integerField('maxSteps', '最大步骤', 1, 5)}{integerField('maxToolCalls', '工具调用上限', 0, 3)}</div>
      <JsonEditor label="工具白名单 · tools" value={node.config.tools ?? ['search', 'risk_check']}
        onChange={value => setConfig('tools', value)} />
      <label className="check"><input type="checkbox" checked={node.config.requireApproval === true}
        onChange={event => setConfig('requireApproval', event.target.checked)} />需要审批</label>
      <small className="text-slate-500">启用后，运行输入 approved 为 true 时继续工具调用。</small>
    </>}
    {node.type === 'TTS_AUDIO' && <>
      {textField('text', '口播文本 · text', 4)}
      <Field label="语音服务"><select className="input" value={String(node.config.provider ?? 'mock')}
        onChange={event => {
          const provider = event.target.value
          update({ ...node, config: { ...node.config, provider, voice: provider === 'openai' ? 'alloy' : 'Cherry',
            format: provider === 'openai' ? 'mp3' : 'wav' } })
        }}><option value="mock">Mock · 离线试听</option><option value="dashscope">DashScope · Qwen</option>
        <option value="openai">OpenAI 兼容</option></select></Field>
      <Field label="音色 · voice"><input className="input" list="tts-voices" value={String(node.config.voice ?? 'Cherry')}
        onChange={event => setConfig('voice', event.target.value)} />
        <datalist id="tts-voices">
          <option value="Cherry">温柔女声</option><option value="Ethan">沉稳男声</option>
          <option value="Serena">播客女主播</option><option value="alloy">Alloy</option><option value="nova">Nova</option>
        </datalist></Field>
      <div className="form-pair">
        <Field label="语速"><input className="input mono" type="number" min={0.5} max={2} step={0.1}
          value={Number(node.config.speed ?? 1)} onChange={event => setConfig('speed', event.target.value === '' ? undefined : event.target.valueAsNumber)} /></Field>
        <Field label="格式"><select className="input mono" value={String(node.config.format ?? 'wav')}
          onChange={event => setConfig('format', event.target.value)}><option value="wav">WAV</option><option value="mp3">MP3</option></select></Field>
      </div>
      {textField('endpoint', '服务 Endpoint')}
      <Field label="API Key"><input className="input mono" type="password" value={String(node.config.apiKey ?? '')}
        placeholder="TTS_API_KEY" onChange={event => setConfig('apiKey', event.target.value || undefined)} /></Field>
    </>}
    {node.type === 'END' && (node.config.template !== undefined && typeof node.config.template !== 'string'
      ? <JsonEditor label="输出模板 · template" value={node.config.template} onChange={value => setConfig('template', value)} />
      : textField('template', '输出模板 · template', 4))}
    <details className="details-box"><summary>高级配置 JSON</summary>
      <JsonEditor label="完整 config" objectOnly value={node.config} onChange={value => update({ ...node, config: value as JsonObject })} />
    </details>
    <div className="inspector-rule"><Settings2 size={14} />执行策略</div>
    <Field label="超时 (ms)"><input className="input mono" type="number" min={1} max={2147483647} step={1}
      placeholder="引擎默认" value={node.timeoutMs ?? ''}
      onChange={event => update({ ...node, timeoutMs: event.target.value === '' ? null : event.target.valueAsNumber })} /></Field>
    <div className="form-pair">
      <Field label="重试次数"><input className="input mono" type="number" min={0} max={2147483647} step={1}
        value={node.retry.maxRetries} onChange={event => update({
          ...node, retry: { ...node.retry, maxRetries: event.target.valueAsNumber || 0 },
        })} /></Field>
      <Field label="退避 (ms)"><input className="input mono" type="number" min={0} max={Number.MAX_SAFE_INTEGER} step={1}
        value={node.retry.backoffMs} onChange={event => update({
          ...node, retry: { ...node.retry, backoffMs: event.target.valueAsNumber || 0 },
        })} /></Field>
    </div>
    <label className="check"><input type="checkbox" checked={node.retry.fallbackOnError}
      onChange={event => update({ ...node, retry: { ...node.retry, fallbackOnError: event.target.checked } })} />失败时启用补偿</label>
  </>
}

export function Inspector({
  node, edge, onNode, onEdge, onDelete, disabled,
}: {
  node?: NodeSpec; edge?: EdgeSpec; onNode: (node: NodeSpec) => void; onEdge: (edge: EdgeSpec) => void
  onDelete: () => void; disabled: boolean
}) {
  return <aside className="panel inspector">
    <PanelHeading title="属性检查器" action={<MousePointer2 size={16} className="text-slate-400" />} />
    <form id="workflow-inspector" onSubmit={event => event.preventDefault()}>
      <fieldset key={node?.id ?? edge?.id} disabled={disabled} className="inspector-body">
        {node && <NodeInspector node={node} update={onNode} />}
        {edge && <>
          <div className="inspector-target"><div className="min-w-0"><b>连接属性</b><code>{edge.source} → {edge.target}</code></div></div>
          <Field label="连线类型"><select className="input mono" value={edge.kind}
            onChange={event => onEdge({ ...edge, kind: event.target.value as EdgeKind })}>
            {edgeKinds.map(kind => <option key={kind} value={kind}>{edgeAppearance[kind].label} · {kind}</option>)}
          </select></Field>
          <Field label="条件标记"><input className="input" value={edge.conditionLabel ?? ''}
            onChange={event => onEdge({ ...edge, conditionLabel: event.target.value || null })} /></Field>
        </>}
        {!node && !edge && <Empty>选择一个节点或连线，查看并编辑属性。</Empty>}
        {(node || edge) && <button type="button" className="button button-danger mt-2" onClick={onDelete}>
          <Trash2 size={15} />删除{node ? '节点' : '连线'}
        </button>}
      </fieldset>
    </form>
  </aside>
}
