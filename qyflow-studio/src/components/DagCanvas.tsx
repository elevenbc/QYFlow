import { useEffect, useMemo, useState } from 'react'
import { CircleDot } from 'lucide-react'
import {
  Background, BackgroundVariant, BaseEdge, Controls, Handle, MarkerType, MiniMap, Position, ReactFlow,
  ReactFlowProvider, useReactFlow,
} from '@xyflow/react'
import type { Connection, Edge, EdgeProps, Node, NodeProps, OnNodesChange } from '@xyflow/react'
import type { DisplayNodeStatus, EdgeState, WorkflowSpec } from '../lib/contracts'
import { edgeAppearance, nodeAppearance } from '../lib/graph'
import { Status } from './ui'

export type NodeProgress = { status: DisplayNodeStatus; durationMs?: number }
const nodeSize = { width: 174, height: 74 }
const positionScale = 0.8
type FlowNode = Node<{
  spec: WorkflowSpec['nodes'][number]
  progress?: NodeProgress
  incoming: number
  outgoing: number
  recordedOnly?: boolean
  editable: boolean
}, 'workflow'>
type FlowEdge = Edge<{ lane?: number }>

function NodeCard({ data, selected }: NodeProps<FlowNode>) {
  const { spec, progress } = data
  const appearance = data.recordedOnly
    ? { icon: CircleDot, accent: '#63758d', soft: '#edf1f6' } : nodeAppearance[spec.type]
  const Icon = appearance.icon
  const config = spec.config
  const model = typeof config.model === 'object' && config.model && !Array.isArray(config.model)
    ? config.model.name ?? config.model.provider : config.model
  const summary = {
    START: '运行输入',
    LLM: [model ?? config.provider ?? '模型调用', config.modelPool, typeof config.ttftMs === 'number' ? config.ttftMs + ' ms' : null]
      .filter(value => typeof value === 'string').join(' · '),
    HTTP_TOOL: typeof config.url === 'string' ? config.url : 'HTTP 请求',
    CONDITION: '布尔条件路由',
    AGENT_GRAPH: 'ReAct · ' + String(config.maxSteps ?? 5) + ' 步',
    TTS_AUDIO: String(config.voice ?? 'Cherry') + ' · ' + String(config.provider ?? 'mock'),
    END: '工作流输出',
  }[spec.type]

  return <article className={'dag-node' + (selected ? ' dag-selected' : '') + (progress ? ' dag-' + progress.status.toLowerCase() : '')}>
    {spec.type !== 'START' && !data.recordedOnly && <Handle type="target" position={Position.Left} />}
    <div className="dag-node-main">
      <div className="dag-icon" style={{ color: appearance.accent, background: appearance.soft }}><Icon size={16} /></div>
      <div className="min-w-0">
        <div className="dag-node-type" style={{ color: appearance.accent }}>{data.recordedOnly ? '运行记录' : spec.type}</div>
        <div className="dag-node-name" title={spec.name ?? spec.id}>{spec.name || spec.id}</div>
      </div>
    </div>
    <div className="dag-node-footer">
      {progress
        ? <><Status value={progress.status} />{progress.durationMs !== undefined && <span>{progress.durationMs} ms</span>}</>
        : <><span className="truncate" title={summary}>{summary}</span>{Math.max(data.incoming, data.outgoing) > 1 && <span title="入边 / 出边">{data.incoming} / {data.outgoing}</span>}</>}
    </div>
    {!data.recordedOnly && (data.editable || spec.type !== 'END' || data.outgoing > 0) &&
      <Handle type="source" position={Position.Right} />}
  </article>
}

const nodeComponents = { workflow: NodeCard }

function ParallelEdge({
  id, data, sourceX, sourceY, targetX, targetY, label, labelStyle, labelBgStyle, style, markerEnd,
}: EdgeProps<FlowEdge>) {
  const midpoint = (sourceX + targetX) / 2
  const height = (sourceY + targetY) / 2 + (data?.lane ?? 0)
  const reach = Math.max(14, Math.min(90, Math.abs(targetX - sourceX) * 0.4))
  const path = [
    'M', sourceX, sourceY,
    'C', sourceX + reach, sourceY, midpoint - reach / 2, height, midpoint, height,
    'C', midpoint + reach / 2, height, targetX - reach, targetY, targetX, targetY,
  ].join(' ')
  return <BaseEdge id={id} path={path} label={label} labelX={midpoint} labelY={height}
    labelStyle={labelStyle} labelBgStyle={labelBgStyle} style={style} markerEnd={markerEnd} />
}

const edgeComponents = { parallel: ParallelEdge }

function FitGraph({ fitKey, hasNodes }: { fitKey: string; hasNodes: boolean }) {
  const { fitView } = useReactFlow()
  useEffect(() => {
    if (!hasNodes) return
    const frame = requestAnimationFrame(() => { void fitView({ padding: 0.10, maxZoom: 1.05, duration: 220 }) })
    return () => cancelAnimationFrame(frame)
  }, [fitKey, fitView, hasNodes])
  return null
}

type Props = {
  spec: WorkflowSpec
  fitKey: string
  selectedId?: string
  selectedEdgeId?: string
  progress?: Record<string, NodeProgress>
  unknownIds?: ReadonlySet<string>
  edgeStates?: Record<string, EdgeState>
  onNodeSelect?: (id: string) => void
  onEdgeSelect?: (id: string) => void
  onClearSelection?: () => void
  onPositions?: (positions: Record<string, { x: number; y: number }>) => void
  onConnect?: (connection: Connection) => void
}

export function DagCanvas({
  spec, fitKey, selectedId, selectedEdgeId, progress, edgeStates, unknownIds,
  onNodeSelect, onEdgeSelect, onClearSelection, onPositions, onConnect,
}: Props) {
  const editable = !!onPositions
  const [measurements, setMeasurements] = useState<Record<string, typeof nodeSize>>({})
  const nodes = useMemo<FlowNode[]>(() => {
    const incoming = new Map<string, number>()
    const outgoing = new Map<string, number>()
    spec.edges.forEach(({ source, target }) => {
      incoming.set(target, (incoming.get(target) ?? 0) + 1)
      outgoing.set(source, (outgoing.get(source) ?? 0) + 1)
    })
    return spec.nodes.map(node => ({
      id: node.id,
      position: { x: node.position.x * positionScale, y: node.position.y * positionScale },
      initialWidth: nodeSize.width, initialHeight: nodeSize.height,
      measured: measurements[node.id],
      type: 'workflow', selected: node.id === selectedId,
      data: {
        spec: node,
        progress: progress ? progress[node.id] ?? { status: 'PENDING' } : undefined,
        incoming: incoming.get(node.id) ?? 0,
        outgoing: outgoing.get(node.id) ?? 0,
        recordedOnly: unknownIds?.has(node.id),
        editable,
      },
    }))
  }, [spec.nodes, spec.edges, selectedId, progress, measurements, unknownIds, editable])
  const edges = useMemo<FlowEdge[]>(() => {
    const bundles = new Map<string, WorkflowSpec['edges']>()
    for (const edge of spec.edges) {
      const key = JSON.stringify([edge.source, edge.target])
      const bundle = bundles.get(key) ?? []
      bundle.push(edge)
      bundles.set(key, bundle)
    }
    return [...bundles.values()].flatMap(bundle => bundle.map((edge, index) => {
      const look = edgeAppearance[edge.kind]
      const selected = edge.id === selectedEdgeId
      const muted = edgeStates?.[edge.id] === 'SKIPPED'
      return {
        id: edge.id, source: edge.source, target: edge.target, selected,
        type: bundle.length > 1 ? 'parallel' : 'smoothstep',
        data: { lane: (index - (bundle.length - 1) / 2) * 25 },
        animated: !muted && (edge.kind !== 'ON_ERROR' || edgeStates?.[edge.id] === 'TAKEN'),
        label: edge.conditionLabel || (edge.kind !== 'NORMAL' ? look.label : undefined),
        labelStyle: { fill: look.color, fontSize: 10, fontWeight: 700 },
        labelBgStyle: { fill: '#fff' },
        style: { stroke: look.color, strokeWidth: selected ? 3 : 1.8, strokeDasharray: look.dash, opacity: muted ? 0.38 : 1 },
        markerEnd: { type: MarkerType.ArrowClosed, color: look.color, width: 13, height: 13 },
      }
    }))
  }, [spec.edges, selectedEdgeId, edgeStates])

  const onNodesChange: OnNodesChange<FlowNode> = changes => {
    const measured = Object.fromEntries(changes.flatMap(change =>
      change.type === 'dimensions' && change.dimensions ? [[change.id, change.dimensions]] : []))
    if (Object.keys(measured).length) setMeasurements(previous => ({ ...previous, ...measured }))
    const positions = Object.fromEntries(changes.flatMap(change =>
      change.type === 'position' && change.position
        ? [[change.id, { x: change.position.x / positionScale, y: change.position.y / positionScale }]] : []))
    if (Object.keys(positions).length) onPositions?.(positions)
  }

  return <ReactFlowProvider>
    <ReactFlow<FlowNode, FlowEdge> className="dag-flow" nodes={nodes} edges={edges}
      nodeTypes={nodeComponents} edgeTypes={edgeComponents}
      onNodesChange={onNodesChange} onConnect={onConnect}
      nodesDraggable={editable} nodesConnectable={editable} elementsSelectable={editable}
      onNodeClick={onNodeSelect ? (_, node) => onNodeSelect(node.id) : undefined}
      onEdgeClick={onEdgeSelect ? (_, edge) => onEdgeSelect(edge.id) : undefined}
      onPaneClick={onClearSelection} deleteKeyCode={null} fitView fitViewOptions={{ padding: 0.10, maxZoom: 1.05 }}
      minZoom={0.15} maxZoom={1.65} proOptions={{ hideAttribution: true }}
      aria-label={editable ? '工作流 DAG 编辑画布' : '运行 DAG'}>
      <Background variant={BackgroundVariant.Dots} gap={21} size={1.3} color="#cbd5e8" />
      <Controls showInteractive={false} position="bottom-left" />
      <MiniMap<FlowNode> pannable zoomable position="bottom-right" ariaLabel="DAG 缩略图" style={{ width: 118, height: 82 }}
        maskColor="rgba(226,232,250,0.65)" nodeStrokeWidth={2}
        nodeColor={node => nodeAppearance[node.data.spec.type].soft}
        nodeStrokeColor={node => nodeAppearance[node.data.spec.type].accent} />
      <FitGraph fitKey={fitKey} hasNodes={nodes.length > 0} />
    </ReactFlow>
  </ReactFlowProvider>
}
