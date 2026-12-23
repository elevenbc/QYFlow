import type { DisplayNodeStatus, NodeExecutionRecord } from '../lib/contracts'
import { Empty, ms, Status } from './ui'

export type TimelineItem = Pick<NodeExecutionRecord, 'nodeId' | 'nodeName' | 'startedAt' | 'durationMs'> & {
  finishedAt: string | null
  status: DisplayNodeStatus
}

export function instantMs(value: string) {
  const fraction = value.match(/\.(\d+)Z$/)?.[1]
  return Date.parse(value) + (fraction ? Number('0.' + fraction) * 1000 - Number(fraction.padEnd(3, '0').slice(0, 3)) : 0)
}

export function Timeline({
  items, origin, now, scale,
}: { items: TimelineItem[]; origin: number; now?: number; scale?: number }) {
  if (!items.length) return <Empty>等待节点开始执行</Empty>
  const rows = [...items].sort((a, b) => instantMs(a.startedAt) - instantMs(b.startedAt)).map(item => ({
    ...item, start: Math.max(0, instantMs(item.startedAt) - origin),
    end: Math.max(0, (item.finishedAt ? instantMs(item.finishedAt) : now ?? instantMs(item.startedAt)) - origin),
  }))
  const domain = Math.max(1, scale ?? 0, ...rows.map(row => row.end))
  return <div className="gantt" aria-label="节点执行时间轴">
    <div className="gantt-axis">
      <span>节点</span><div>{[0, 0.25, 0.5, 0.75, 1].map(point => <span key={point}
        style={{ left: point * 100 + '%' }}>{ms(Math.round(domain * point))} ms</span>)}</div>
      <span className="text-right">耗时</span>
    </div>
    {rows.map(row => <div className="gantt-row" key={row.nodeId}>
      <div className="gantt-name" title={row.nodeId}><b>{row.nodeName || row.nodeId}</b><Status value={row.status} /></div>
      <div className="gantt-track">
        <div className={'gantt-bar gantt-' + row.status.toLowerCase()}
          title={row.startedAt + ' → ' + (row.finishedAt ?? '运行中') + '（+' + ms(row.start) + ' → +' + ms(row.end) + ' ms）'}
          aria-label={'+' + ms(row.start) + ' 到 +' + ms(row.end) + ' ms'}
          style={{ left: (row.start / domain * 100) + '%', width: (Math.max(0, row.end - row.start) / domain * 100) + '%' }} />
      </div>
      <span className="mono gantt-duration">{ms(row.finishedAt ? row.durationMs : Math.max(0, row.end - row.start))} ms</span>
    </div>)}
  </div>
}
