import { Bot, BrainCircuit, Flag, GitBranch, Globe2, Play, Volume2 } from 'lucide-react'
import type { EdgeKind, JsonObject, NodeSpec, NodeType, WorkflowSpec } from './contracts'

export const nodeAppearance = {
  START: { label: '开始', icon: Play, accent: '#0f9488', soft: '#e2f8f2' },
  LLM: { label: '大模型', icon: BrainCircuit, accent: '#4F46E5', soft: '#eeedff' },
  HTTP_TOOL: { label: 'HTTP 工具', icon: Globe2, accent: '#0284a8', soft: '#e0f6fc' },
  CONDITION: { label: '条件分支', icon: GitBranch, accent: '#b46a08', soft: '#fff4dd' },
  AGENT_GRAPH: { label: 'ReAct 智能体', icon: Bot, accent: '#7c3aed', soft: '#f3ebff' },
  TTS_AUDIO: { label: '超拟人语音', icon: Volume2, accent: '#be185d', soft: '#fce7f3' },
  END: { label: '结束', icon: Flag, accent: '#475569', soft: '#edf1f6' },
} satisfies Record<NodeType, { label: string; icon: typeof Play; accent: string; soft: string }>

export const edgeAppearance: Record<EdgeKind, { color: string; label: string; dash?: string }> = {
  NORMAL: { color: '#6366f1', label: '常规' },
  TRUE_BRANCH: { color: '#059669', label: '为真' },
  FALSE_BRANCH: { color: '#e11d48', label: '为假' },
  ON_ERROR: { color: '#d58b15', label: '异常', dash: '6 5' },
}

export const noRetry = { maxRetries: 0, backoffMs: 0, fallbackOnError: false }
const defaults: Record<NodeType, JsonObject> = {
  START: {},
  LLM: { prompt: '{{inputs.topic}}', provider: 'mock', ttftMs: 100, streamMs: 500 },
  HTTP_TOOL: { url: 'mock-tool://research', method: 'GET' },
  CONDITION: { expression: { left: '{{inputs.approved}}', operator: 'equals', right: true } },
  AGENT_GRAPH: { task: '{{inputs.topic}}', maxSteps: 5, maxToolCalls: 3, tools: ['search', 'risk_check'] },
  TTS_AUDIO: { text: '{{inputs.topic}}', provider: 'mock', voice: 'Cherry', speed: 1, format: 'wav' },
  END: { template: '{{inputs.topic}}' },
}

export function newNode(type: NodeType, index: number): NodeSpec {
  return {
    id: type.toLowerCase() + '-' + crypto.randomUUID().slice(0, 8),
    type,
    name: nodeAppearance[type].label,
    position: { x: 30 + (index % 3) * 235, y: 30 + Math.floor(index / 3) * 126 },
    config: structuredClone(defaults[type]),
    retry: { ...noRetry },
    timeoutMs: null,
  }
}

export function emptyWorkflow(): WorkflowSpec {
  return {
    id: 'workflow-' + crypto.randomUUID().slice(0, 8),
    name: '未命名工作流',
    description: null,
    schemaVersion: 1,
    nodes: [],
    edges: [],
    metadata: {},
  }
}

export function layoutWorkflow(spec: WorkflowSpec): WorkflowSpec {
  const successors = new Map(spec.nodes.map(node => [node.id, [] as string[]]))
  const degrees = new Map(spec.nodes.map(node => [node.id, 0]))
  const depths = new Map<string, number>()
  spec.edges.forEach(({ source, target }) => {
    const degree = degrees.get(target)
    if (degree === undefined || !successors.has(source)) return
    successors.get(source)?.push(target)
    degrees.set(target, degree + 1)
  })
  const ready = spec.nodes.filter(node => degrees.get(node.id) === 0).map(node => node.id)
  for (const current of ready) {
    for (const target of successors.get(current) ?? []) {
      const degree = (degrees.get(target) ?? 1) - 1
      degrees.set(target, degree)
      depths.set(target, Math.max(depths.get(target) ?? 0, (depths.get(current) ?? 0) + 1))
      if (degree === 0) ready.push(target)
    }
  }
  const processed = new Set(ready)
  const columns = new Map<number, NodeSpec[]>()
  const last = Math.max(0, ...depths.values())
  for (const node of spec.nodes) {
    const depth = processed.has(node.id) ? depths.get(node.id) ?? 0 : last + 1
    const column = columns.get(depth) ?? []
    column.push(node)
    columns.set(depth, column)
  }
  const positions = new Map<string, NodeSpec['position']>()
  for (const [depth, column] of columns) {
    column.forEach((node, index) => positions.set(node.id, {
      x: depth * 260,
      y: (index - (column.length - 1) / 2) * 135,
    }))
  }
  return { ...spec, nodes: spec.nodes.map(node => ({ ...node, position: positions.get(node.id) ?? node.position })) }
}
