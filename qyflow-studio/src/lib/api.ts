import type {
  AdmissionOverview, BurstRequest, BurstResult, CacheComparison, CacheRequest, CancelResult,
  CheckpointSummary, Comparison, Draft, DraftRequest, GovernanceOverview, LedgerRow, LedgerStatus, LimitsUpdate, ResumeRequest,
  Revision, RunDetails, RunEvent, RunRequest, RunSummary, Validation, WorkflowDetails,
  WorkflowMetadata, WorkflowSpec,
} from './contracts'

const base = (import.meta.env.VITE_API_BASE || '').replace(/\/+$/, '')
const path = (route: string) => (base.endsWith('/api') ? base : base + '/api') + '/v1' + route
const id = encodeURIComponent

export class ApiError extends Error {
  constructor(readonly status: number, readonly code: string, message: string, readonly errors: string[]) {
    super(message)
  }
}

async function checkedFetch(route: string, init?: RequestInit) {
  const response = await fetch(path(route), init)
  if (response.ok) return response
  const body = await response.json().catch(() => null) as {
    code?: string
    message?: string
    errors?: string[]
  } | null
  throw new ApiError(response.status, body?.code ?? 'HTTP_ERROR',
    body?.message || '请求失败（HTTP ' + response.status + '）', body?.errors ?? [])
}

function jsonInit(method: 'POST' | 'PUT', body?: unknown): RequestInit {
  return body === undefined ? { method } : {
    method,
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
  }
}

async function request<T>(route: string, init?: RequestInit): Promise<T> {
  return (await checkedFetch(route, init)).json() as Promise<T>
}

export const api = {
  workflows: () => request<WorkflowMetadata[]>('/workflows'),
  workflow: (workflowId: string) => request<WorkflowDetails>('/workflows/' + id(workflowId)),
  save: (spec: WorkflowSpec) => request<WorkflowDetails>('/workflows', jsonInit('POST', spec)),
  publish: (workflowId: string) => request<Revision>('/workflows/' + id(workflowId) + '/publish', jsonInit('POST')),
  draft: (body: DraftRequest) => request<Draft>('/orchestrator/draft', jsonInit('POST', body)),
  validate: (spec: WorkflowSpec) => request<Validation>('/orchestrator/validate', jsonInit('POST', spec)),
  runs: () => request<RunSummary[]>('/runs'),
  run: (runId: string) => request<RunDetails>('/runs/' + id(runId)),
  checkpoints: (runId: string) => request<CheckpointSummary[]>('/runs/' + id(runId) + '/checkpoints'),
  cancel: (runId: string) => request<CancelResult>('/runs/' + id(runId) + '/cancel', jsonInit('POST')),
  overview: () => request<GovernanceOverview>('/governance/overview'),
  ledger: (filters: { status: LedgerStatus | 'ALL'; tenantId: string; modelPool: string }) => {
    const query = new URLSearchParams({ limit: '100' })
    if (filters.status !== 'ALL') query.set('status', filters.status)
    if (filters.tenantId.trim()) query.set('tenantId', filters.tenantId.trim())
    if (filters.modelPool.trim()) query.set('modelPool', filters.modelPool.trim())
    return request<LedgerRow[]>('/governance/ledger?' + query)
  },
  limits: (body: LimitsUpdate) => request<AdmissionOverview>('/governance/limits', jsonInit('PUT', body)),
  compare: (body: RunRequest) => request<Comparison>('/lab/compare', jsonInit('POST', body)),
  cacheCompare: (body: CacheRequest) => request<CacheComparison>('/lab/cache-compare', jsonInit('POST', body)),
  admissionBurst: (body: BurstRequest) => request<BurstResult>('/lab/admission-burst', jsonInit('POST', body)),
}

export async function readRunEvents(stream: ReadableStream<Uint8Array>, onEvent: (event: RunEvent) => void) {
  const reader = stream.getReader()
  const decoder = new TextDecoder()
  let pending = ''
  let data: string[] = []

  function consume(text: string, done: boolean) {
    pending += text
    const breaks = /\r\n|\n|\r/g
    let start = 0
    for (const match of pending.matchAll(breaks)) {
      const index = match.index
      const newline = match[0]
      if (!done && newline === '\r' && index === pending.length - 1) break
      const line = pending.slice(start, index)
      start = index + newline.length
      if (line.startsWith('data:')) data.push(line.slice(5).replace(/^ /, ''))
      else if (!line && data.length) {
        onEvent(JSON.parse(data.join('\n')) as RunEvent)
        data = []
      }
    }
    pending = pending.slice(start)
  }

  try {
    while (true) {
      const { done, value } = await reader.read()
      consume(decoder.decode(value, { stream: !done }), done)
      if (done) break
    }
  } finally {
    await reader.cancel().catch(() => undefined)
    reader.releaseLock()
  }
}

export async function streamRun(
  body: RunRequest, signal: AbortSignal, onOpen: (runId: string) => void, onEvent: (event: RunEvent) => void,
) {
  return stream('/runs/stream', body, signal, onOpen, onEvent)
}

export async function streamResume(
  runId: string, body: ResumeRequest, signal: AbortSignal, onOpen: (runId: string) => void, onEvent: (event: RunEvent) => void,
) {
  return stream('/runs/' + id(runId) + '/resume', body, signal, onOpen, onEvent)
}

export function audioAssetUrl(url: string) {
  return url.startsWith('/api/v1/') ? path(url.slice('/api/v1'.length)) : url
}

async function stream(route: string, body: RunRequest | ResumeRequest, signal: AbortSignal,
  onOpen: (runId: string) => void, onEvent: (event: RunEvent) => void) {
  const response = await checkedFetch(route, {
    ...jsonInit('POST', body), signal,
    headers: { 'Content-Type': 'application/json', Accept: 'text/event-stream' },
  })
  const runId = response.headers.get('X-Run-Id')
  if (!runId || !response.body) {
    await response.body?.cancel()
    throw new Error('SSE 响应缺少 X-Run-Id 或可读取的响应体。')
  }
  onOpen(runId)
  await readRunEvents(response.body, onEvent)
}
