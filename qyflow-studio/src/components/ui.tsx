import { AlertCircle, CheckCircle2, CircleDashed, LoaderCircle } from 'lucide-react'
import type { ReactNode } from 'react'

export function PageTitle({ title, subtitle, actions }: { title: string; subtitle: string; actions?: ReactNode }) {
  return <div className="page-title">
    <div><h1>{title}</h1><p>{subtitle}</p></div>
    {actions && <div className="action-row">{actions}</div>}
  </div>
}

export function PanelHeading({ title, detail, action }: { title: string; detail?: string; action?: ReactNode }) {
  return <div className="panel-heading">
    <div><h2>{title}</h2>{detail && <p>{detail}</p>}</div>{action}
  </div>
}

export function Field({ label, children }: { label: ReactNode; children: ReactNode }) {
  return <label className="field"><span>{label}</span>{children}</label>
}

export function Notice({ children, tone = 'error' }: { children: ReactNode; tone?: 'error' | 'success' | 'info' }) {
  return <div className={'notice notice-' + tone} role={tone === 'error' ? 'alert' : 'status'}>
    {tone === 'success' ? <CheckCircle2 size={16} /> : <AlertCircle size={16} />}
    <div>{children}</div>
  </div>
}

export function Empty({ children }: { children: ReactNode }) {
  return <div className="empty"><CircleDashed size={23} /><p>{children}</p></div>
}

export function Status({ value }: { value: string }) {
  return <span className={'status status-' + value.toLowerCase()}>
    {value === 'RUNNING' || value === 'CANCELLING' ? <Spinner size={11} /> : <i />}
    <span>{value === 'PAUSED' ? '等待审批' : value === 'REPLAYED' ? '检查点复用' : value}</span>
  </span>
}

export function Spinner({ size = 16 }: { size?: number }) {
  return <LoaderCircle className="animate-spin" aria-hidden="true" size={size} />
}

export function errorText(error: unknown) {
  return error instanceof Error ? error.message : '请求失败，请重试。'
}

export const integer = new Intl.NumberFormat('zh-CN')
export const formatDate = new Intl.DateTimeFormat('zh-CN', {
  month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit', second: '2-digit', hour12: false,
})
export const displayDate = (value: string) => formatDate.format(new Date(value))
export const ms = (value: number) => value.toLocaleString('zh-CN', { maximumFractionDigits: 3 })
