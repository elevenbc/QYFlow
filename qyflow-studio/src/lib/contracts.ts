export type Json = string | number | boolean | null | Json[] | JsonObject
export interface JsonObject { [key: string]: Json }

export const nodeTypes = ['START', 'LLM', 'HTTP_TOOL', 'CONDITION', 'AGENT_GRAPH', 'TTS_AUDIO', 'END'] as const
export type NodeType = typeof nodeTypes[number]
export const edgeKinds = ['NORMAL', 'TRUE_BRANCH', 'FALSE_BRANCH', 'ON_ERROR'] as const
export type EdgeKind = typeof edgeKinds[number]
export type EdgeState = 'PENDING' | 'TAKEN' | 'SKIPPED'
export const cacheModes = ['DEFAULT', 'DIRECT_DB', 'L1_ONLY', 'L1_L2'] as const
export type CacheMode = typeof cacheModes[number]

export interface Position { x: number; y: number }
export interface RetryPolicy { maxRetries: number; backoffMs: number; fallbackOnError: boolean }
export interface NodeSpec {
  id: string
  type: NodeType
  name: string | null
  position: Position
  config: JsonObject
  retry: RetryPolicy
  timeoutMs: number | null
}
export interface EdgeSpec { id: string; source: string; target: string; kind: EdgeKind; conditionLabel: string | null }
export interface WorkflowSpec {
  id: string | null
  name: string | null
  description: string | null
  schemaVersion: number
  nodes: NodeSpec[]
  edges: EdgeSpec[]
  metadata: JsonObject
}
export interface WorkflowMetadata {
  id: string
  name: string
  description: string | null
  publishedRevision: number
  createdAt: string
  updatedAt: string
}
export interface Revision { revision: number; sha256: string; createdAt: string }
export interface WorkflowDetails extends WorkflowMetadata { draft: WorkflowSpec; revisions: Revision[] }
export interface Validation { valid: boolean; errors: string[]; warnings: string[]; topologyOrder: string[] }
export interface DraftRequest { requirement: string; model?: JsonObject | null }
export interface Draft { spec: WorkflowSpec; explanation: string; warnings: string[]; validationStatus: Validation }

export interface RunRequest {
  workflowId?: string | null
  revision?: number | null
  tenantId?: string | null
  inputs?: JsonObject | null
  maxConcurrency?: number | null
  usePublished?: boolean | null
  inlineSpec?: WorkflowSpec | null
  cacheMode?: CacheMode | null
}
export type RunStatus = 'RUNNING' | 'SUCCEEDED' | 'FAILED' | 'REJECTED' | 'CANCELLED' | 'PAUSED'
export type NodeStatus = 'SUCCEEDED' | 'FAILED' | 'SKIPPED'
export type DisplayNodeStatus = NodeStatus | 'PENDING' | 'RUNNING' | 'REPLAYED'
export type ExecutionMode = 'SERIAL' | 'PARALLEL'
export interface TokenUsage { promptTokens: number; completionTokens: number }
export interface NodeExecutionRecord {
  nodeId: string
  nodeName: string | null
  status: NodeStatus
  startedAt: string
  finishedAt: string
  durationMs: number
  ttftMs: number | null
  attempts: number
  tokenUsage: TokenUsage
  outputs: JsonObject
  textOutput: string | null
  branchResult: boolean | null
  trace: JsonObject[]
  errorMessage: string | null
  errorCode: string | null
}
export interface RunSummary {
  runId: string
  workflowId: string
  revision: number
  tenantId: string
  executionMode: ExecutionMode
  maxConcurrency: number
  status: RunStatus
  ttftMs: number | null
  durationMs: number
  totalPromptTokens: number
  totalCompletionTokens: number
  timeline: NodeExecutionRecord[]
  outputText: string
  errorMessage: string | null
  createdAt: string
  finishedAt: string
  edgeStates: Record<string, EdgeState>
  parentRunId?: string | null
  resumedFromCheckpointId?: string | null
  replayedNodeIds?: string[]
}
export interface CheckpointSummary {
  checkpointId: string
  parentCheckpointId: string | null
  step: number
  workflowId: string
  revision: number
  cursorNodeId: string | null
  status: RunStatus | 'COMPLETED'
  completedNodeCount: number
  createdAt: string
}
export interface ResumeRequest {
  checkpointId?: string | null
  patchInputs?: JsonObject
  maxConcurrency?: number
  forkNewRun?: boolean
}
export type ActiveRun = Pick<RunSummary, 'runId' | 'workflowId' | 'revision' | 'tenantId' | 'createdAt' | 'timeline'> & {
  status: 'RUNNING' | 'CANCELLING'
}
export type RunDetails = RunSummary | ActiveRun
export interface CancelResult { runId: string; cancelled: boolean }
type EventOf<T extends string, N extends string | null, P> = {
  seq: number
  runId: string
  type: T
  nodeId: N
  payload: P
  timestampMs: number
}
export type RunEvent =
  | EventOf<'run_start', null, Pick<RunSummary, 'workflowId' | 'revision' | 'maxConcurrency' | 'executionMode' | 'parentRunId' | 'resumedFromCheckpointId'>>
  | EventOf<'node_start', string, { name: string; nodeType: NodeType }>
  | EventOf<'node_token', string, { delta: string; attemptId: number }>
  | EventOf<'node_end' | 'node_skipped', string, { record: NodeExecutionRecord; errorCode?: string }>
  | EventOf<'node_replayed', string, { record: NodeExecutionRecord; replayedFromCheckpointId: string }>
  | EventOf<'run_end' | 'run_cancelled', null, { summary: RunSummary; checkpointId?: string }>
  | EventOf<'run_paused', null, { summary: RunSummary; checkpointId: string; pausedNodeId: string }>
  | EventOf<'run_error', null, { summary: RunSummary; checkpointId?: string; errorCode?: string } | { errorMessage: string }>

export const ledgerStatuses = ['SETTLED', 'IN_FLIGHT', 'RELEASED', 'PENDING_RECONCILE'] as const
export type LedgerStatus = typeof ledgerStatuses[number]
export interface LedgerRow {
  callId: string
  runId: string
  workflowId: string
  nodeId: string
  tenantId: string
  modelPool: string
  modelName: string
  billingPeriod: string
  status: LedgerStatus
  promptTokens: number
  completionTokens: number
  totalTokens: number
  latencyMs: number
  errorCode: string | null
  createdAt: string
  updatedAt: string
}
export interface AdmissionOverview {
  mode: 'local' | 'redis'
  defaultPoolLimit: number
  defaultTenantLimit: number
  waitTimeoutMs: number
  poolLimits: Record<string, number>
  activeLeases: number
  admittedCount: number
  rejectedCount: number
  waitTimeoutCount: number
}
export interface GovernanceOverview {
  admission: AdmissionOverview
  cache: {
    enabled: boolean
    l1Enabled: boolean
    l2Enabled: boolean
    l1Bytes: number
    l1MaxBytes: number
    l1Hits: number
    l1Misses: number
    l2Hits: number
    l2Misses: number
    coalescedCount: number
    originLoads: number
  }
  ledger: { counts: Record<LedgerStatus, number>; totalTokensSettled: number }
  cluster: { redisEnabled: boolean; instanceId: string }
}
export interface LimitsUpdate {
  defaultPoolLimit?: number | null
  defaultTenantLimit?: number | null
  waitTimeoutMs?: number | null
  poolLimits?: Record<string, number> | null
}
export interface Comparison { serial: RunSummary; parallel: RunSummary; speedup: number }
export interface CacheRequest { workflowId: string; revision?: number | null; iterations?: number | null }
export interface CacheMeasurement { p50Ms: number; p95Ms: number; originReads: number; l1HitRate: number }
export interface CacheComparison {
  workflowId: string
  revision: number
  iterations: number
  results: Record<'DIRECT_DB' | 'L1_ONLY', CacheMeasurement> & Partial<Record<'L1_L2', CacheMeasurement>>
}
export interface BurstRequest {
  totalRequests?: number | null
  poolLimit?: number | null
  modelDelayMs?: number | null
  waitTimeoutMs?: number | null
}
export interface BurstResult {
  modelPool: string
  totalRequests: number
  poolLimit: number
  modelDelayMs: number
  waitTimeoutMs: number
  peakConcurrency: number
  admittedCount: number
  rejectedCount: number
  activeLeasesAfter: number
  settledRows: number
}
