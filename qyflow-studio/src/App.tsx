import { lazy, Suspense, useEffect, useState } from 'react'
import { Activity, ChevronRight, FlaskConical, GitFork, Server, ShieldCheck } from 'lucide-react'
import { Notice, Spinner, errorText } from './components/ui'
import { api } from './lib/api'
import type { WorkflowMetadata, WorkflowSpec } from './lib/contracts'
import { WorkflowStudioPage } from './pages/WorkflowStudioPage'

const RunMonitorPage = lazy(() => import('./pages/RunMonitorPage').then(module => ({ default: module.RunMonitorPage })))
const GovernancePage = lazy(() => import('./pages/GovernancePage').then(module => ({ default: module.GovernancePage })))
const ConcurrencyLabPage = lazy(() => import('./pages/ConcurrencyLabPage').then(module => ({ default: module.ConcurrencyLabPage })))
const navigation = [
  { id: 'studio', label: '工作流编排画布', short: '工作流编排', icon: GitFork },
  { id: 'runs', label: '实时运行监控', short: '运行监控', icon: Activity },
  { id: 'governance', label: '资源治理与账本', short: '资源治理', icon: ShieldCheck },
  { id: 'lab', label: '并发性能实验台', short: '性能实验', icon: FlaskConical },
] as const
type Page = typeof navigation[number]['id']

function currentPage(): Page {
  return navigation.find(section => '#' + section.id === window.location.hash)?.id ?? 'studio'
}

export default function App() {
  const [page, setPage] = useState(currentPage)
  const [visited, setVisited] = useState(() => new Set<Page>([currentPage()]))
  const [workflows, setWorkflows] = useState<WorkflowMetadata[]>([])
  const [launch, setLaunch] = useState<WorkflowSpec>()
  const [connection, setConnection] = useState<'connecting' | 'online' | 'offline'>('connecting')
  const [error, setError] = useState('')
  const section = navigation.find(item => item.id === page)!
  const SectionIcon = section.icon

  useEffect(() => {
    function changePage() {
      const next = currentPage()
      setPage(next)
      setVisited(previous => previous.has(next) ? previous : new Set([...previous, next]))
      window.scrollTo(0, 0)
    }
    window.addEventListener('hashchange', changePage)
    return () => window.removeEventListener('hashchange', changePage)
  }, [])
  useEffect(() => { void refresh() }, [])

  async function refresh() {
    try {
      const next = await api.workflows()
      setWorkflows(next)
      setConnection('online')
      setError('')
      return next
    } catch (failure) {
      setConnection('offline')
      setError(errorText(failure))
      return undefined
    }
  }

  function launchCanvas(spec: WorkflowSpec) {
    setLaunch({ ...spec })
    window.location.hash = 'runs'
  }

  return <div className="app-shell">
    <aside className="app-sidebar">
      <a className="brand" href="#studio" aria-label="QYFlow Studio">
        <img src={import.meta.env.BASE_URL + 'qyflow-icon.svg'} width={38} height={38} alt="" />
        <div><strong>QYFlow</strong><span>Studio</span></div>
      </a>
      <nav aria-label="控制台页面">
        <div className="nav-caption">工作空间</div>
        {navigation.map(item => {
          const Icon = item.icon
          return <a key={item.id} href={'#' + item.id} className={'nav-link' + (item.id === page ? ' nav-active' : '')}
            aria-current={item.id === page ? 'page' : undefined} title={item.label}>
            <Icon size={18} /><span>{item.label}</span>{item.id === page && <ChevronRight size={14} className="nav-arrow" />}
          </a>
        })}
      </nav>
      <div className="sidebar-engine">
        <span className="sidebar-engine-icon"><Server size={17} /></span>
        <div><b>QYFlow Engine</b><small><i className={'connection-dot ' + connection} />
          {connection === 'online' ? 'API 已连接' : connection === 'offline' ? '连接失败' : '正在连接'}
        </small></div>
      </div>
    </aside>
    <div className="app-body">
      <header className="app-header">
        <div className="breadcrumb"><span>控制台</span><ChevronRight size={14} /><SectionIcon size={16} /><b>{section.short}</b></div>
        <span className="header-health"><i className={'connection-dot ' + connection} />{connection === 'online' ? '引擎在线' : connection === 'offline' ? '引擎连接失败' : '正在连接引擎'}</span>
      </header>
      <main className="app-main">
        {error && <Notice><span>工作流 API 连接失败。{error}</span>
          <button className="link-button ml-2" onClick={() => void refresh()}>重试连接</button>
        </Notice>}
        <Suspense fallback={<div className="panel page-loading"><Spinner />正在加载控制台…</div>}>
          {visited.has('studio') && <div className="page-stack" hidden={page !== 'studio'}>
            <WorkflowStudioPage active={page === 'studio'} workflows={workflows} refresh={refresh} onLaunch={launchCanvas} />
          </div>}
          {visited.has('runs') && <div className="page-stack" hidden={page !== 'runs'}>
            <RunMonitorPage active={page === 'runs'} workflows={workflows} launch={launch} />
          </div>}
          {visited.has('governance') && <div className="page-stack" hidden={page !== 'governance'}>
            <GovernancePage active={page === 'governance'} />
          </div>}
          {visited.has('lab') && <div className="page-stack" hidden={page !== 'lab'}>
            <ConcurrencyLabPage active={page === 'lab'} workflows={workflows} />
          </div>}
        </Suspense>
      </main>
    </div>
  </div>
}
