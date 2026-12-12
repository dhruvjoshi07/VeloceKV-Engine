import { useEffect, useMemo, useRef, useState } from 'react'
import type { FormEvent } from 'react'

type Peer = {
  nodeId: string
  host: string
  port: number
  role: 'MASTER' | 'REPLICA'
  replicationOffset: number
  epoch: number
  lastSeenMs: number
  healthState: 'ONLINE' | 'PFAIL' | 'FAIL'
}

type Status = {
  role: 'MASTER' | 'REPLICA'
  selfId: string
  masterRunId: string
  masterOffset: number
  replicationOffset: number
  redisPort: number
  shardCount: number
  keys: number
  usedMemoryBytes: number
  maxMemoryBytes: number
  evictedKeysTotal: number
  commandsTotal: number
  vectorIndexesTotal: number
  peers: Peer[]
}

type Sample = {
  time: number
  commands: number
  memory: number
  evicted: number
  opsPerSecond: number
  evictionsPerSecond: number
}

type ConsoleLine = {
  kind: 'command' | 'response' | 'system'
  text: string
}

const EMPTY_STATUS: Status = {
  role: 'MASTER',
  selfId: '',
  masterRunId: '',
  masterOffset: 0,
  replicationOffset: 0,
  redisPort: 6379,
  shardCount: 0,
  keys: 0,
  usedMemoryBytes: 0,
  maxMemoryBytes: 0,
  evictedKeysTotal: 0,
  commandsTotal: 0,
  vectorIndexesTotal: 0,
  peers: [],
}

function readMetrics(text: string) {
  return Object.fromEntries(
    text
      .split('\n')
      .filter((line) => line && !line.startsWith('#'))
      .map((line) => {
        const [name, rawValue] = line.trim().split(/\s+/, 2)
        return [name, Number(rawValue)]
      }),
  ) as Record<string, number>
}

function formatBytes(bytes: number) {
  if (bytes <= 0) return '0 B'
  const units = ['B', 'KB', 'MB', 'GB']
  const exponent = Math.min(Math.floor(Math.log(bytes) / Math.log(1024)), units.length - 1)
  return `${(bytes / 1024 ** exponent).toFixed(exponent === 0 ? 0 : 1)} ${units[exponent]}`
}

function shortId(id: string) {
  return id ? `${id.slice(0, 8)}...${id.slice(-4)}` : 'waiting'
}

function Sparkline({ values, color }: { values: number[]; color: string }) {
  const points = useMemo(() => {
    if (values.length < 2) return ''
    const maximum = Math.max(...values, 1)
    return values
      .map((value, index) => {
        const x = (index / (values.length - 1)) * 100
        const y = 34 - (value / maximum) * 28
        return `${x},${y}`
      })
      .join(' ')
  }, [values])

  return (
    <svg className="sparkline" viewBox="0 0 100 38" preserveAspectRatio="none" aria-hidden="true">
      <polyline points={points} fill="none" stroke={color} strokeWidth="2" vectorEffect="non-scaling-stroke" />
    </svg>
  )
}

function App() {
  const [status, setStatus] = useState<Status>(EMPTY_STATUS)
  const [history, setHistory] = useState<Sample[]>([])
  const [opsPerSecond, setOpsPerSecond] = useState(0)
  const [evictionsPerSecond, setEvictionsPerSecond] = useState(0)
  const [connected, setConnected] = useState(false)
  const [error, setError] = useState('')
  const [command, setCommand] = useState('')
  const [consoleLines, setConsoleLines] = useState<ConsoleLine[]>([
    { kind: 'system', text: 'Studio CLI ready. Enter a RESP command to begin.' },
  ])
  const socketRef = useRef<WebSocket | null>(null)
  const previousRef = useRef<Sample | null>(null)
  const consoleRef = useRef<HTMLDivElement | null>(null)

  useEffect(() => {
    let active = true
    const refresh = async () => {
      try {
        const [statusResponse, metricsResponse] = await Promise.all([
          fetch('/api/status'),
          fetch('/metrics'),
        ])
        if (!statusResponse.ok || !metricsResponse.ok) throw new Error('Studio API unavailable')
        const nextStatus = (await statusResponse.json()) as Status
        const metricValues = readMetrics(await metricsResponse.text())
        if (!active) return
        const rawSample = {
          time: Date.now(),
          commands: metricValues.veloce_commands_total ?? nextStatus.commandsTotal,
          memory: metricValues.veloce_used_memory_bytes ?? nextStatus.usedMemoryBytes,
          evicted: metricValues.veloce_evicted_keys_total ?? nextStatus.evictedKeysTotal,
        }
        const previous = previousRef.current
        const elapsed = previous ? Math.max(1, rawSample.time - previous.time) : 1500
        const sample: Sample = {
          ...rawSample,
          opsPerSecond: previous ? Math.max(0, (rawSample.commands - previous.commands) * 1000 / elapsed) : 0,
          evictionsPerSecond: previous ? Math.max(0, (rawSample.evicted - previous.evicted) * 1000 / elapsed) : 0,
        }
        setOpsPerSecond(sample.opsPerSecond)
        setEvictionsPerSecond(sample.evictionsPerSecond)
        previousRef.current = sample
        setStatus(nextStatus)
        setHistory((current) => [...current, sample].slice(-32))
        setError('')
      } catch {
        if (active) setError('Unable to reach the VeloceCache Studio API.')
      }
    }

    void refresh()
    const timer = window.setInterval(refresh, 1500)
    return () => {
      active = false
      window.clearInterval(timer)
    }
  }, [])

  useEffect(() => {
    const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:'
    const socket = new WebSocket(`${protocol}//${window.location.host}/ws/cli`)
    socketRef.current = socket
    socket.onopen = () => setConnected(true)
    socket.onclose = () => setConnected(false)
    socket.onerror = () => setConnected(false)
    socket.onmessage = (event: MessageEvent<string>) => {
      setConsoleLines((current) => [...current, { kind: 'response' as const, text: event.data }].slice(-80))
    }
    return () => {
      socket.close()
      socketRef.current = null
    }
  }, [])

  useEffect(() => {
    consoleRef.current?.scrollTo({ top: consoleRef.current.scrollHeight, behavior: 'smooth' })
  }, [consoleLines])

  const memoryPercent = status.maxMemoryBytes > 0
    ? Math.min(100, status.usedMemoryBytes / status.maxMemoryBytes * 100)
    : 0
  const nodes = [
    {
      nodeId: status.selfId,
      host: window.location.hostname || 'localhost',
      port: status.redisPort,
      role: status.role,
      replicationOffset: status.replicationOffset,
      epoch: 0,
      healthState: 'ONLINE' as const,
      self: true,
    },
    ...status.peers.map((peer) => ({ ...peer, self: false })),
  ]
  const failedPeers = status.peers.filter((peer) => peer.healthState === 'FAIL').length

  function submitCommand(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()
    const text = command.trim()
    if (!text) return
    const socket = socketRef.current
    if (!socket || socket.readyState !== WebSocket.OPEN) {
      setConsoleLines((current) => [...current, { kind: 'system' as const, text: 'WebSocket is reconnecting; try again shortly.' }])
      return
    }
    socket.send(text)
    setConsoleLines((current) => [...current, { kind: 'command' as const, text }].slice(-80))
    setCommand('')
  }

  return (
    <main className="studio-shell">
      <aside className="sidebar">
        <div className="brand">
          <div className="brand-mark">V</div>
          <div>
            <strong>VELOCE</strong>
            <span>ENGINE STUDIO</span>
          </div>
        </div>
        <div className="side-label">CONTROL PLANE</div>
        <a className="nav-item active" href="#overview"><span>01</span> Overview</a>
        <a className="nav-item" href="#topology"><span>02</span> Cluster topology</a>
        <a className="nav-item" href="#telemetry"><span>03</span> Telemetry</a>
        <a className="nav-item" href="#terminal"><span>04</span> Command terminal</a>
        <div className="sidebar-footer">
          <div className="live-indicator"><i /> LOCAL INSTANCE</div>
          <div className="side-version">VeloceCache · v1.0</div>
        </div>
      </aside>

      <section className="workspace">
        <header className="topbar">
          <div className="breadcrumb">SYSTEMS <span>/</span> OVERVIEW</div>
          <div className="topbar-right">
            <span className={`connection-pill ${error ? 'offline' : ''}`}><i /> {error ? 'API OFFLINE' : 'LIVE TELEMETRY'}</span>
            <span className="topbar-separator" />
            <span className="node-id">NODE {shortId(status.selfId)}</span>
          </div>
        </header>

        <div className="content">
          {error && <div className="alert-banner">{error} Retrying every 1.5 seconds.</div>}
          {failedPeers > 0 && (
            <div className="alert-banner warning">
              <strong>FAILOVER SIGNAL</strong> · {failedPeers} peer{failedPeers === 1 ? '' : 's'} marked FAIL. Review cluster quorum.
            </div>
          )}

          <section id="overview" className="page-heading">
            <div>
              <div className="eyebrow">VELOCEKV / REAL-TIME CONTROL</div>
              <h1>Engine overview<span>.</span></h1>
              <p>Cluster health, persistence signals, and workload telemetry.</p>
            </div>
            <div className="refresh-stamp"><span className="pulse-dot" /> REFRESHING · 1.5 SEC</div>
          </section>

          <section className="stat-grid" aria-label="Engine metrics">
            <article className="stat-card">
              <div className="stat-top"><span>COMMAND THROUGHPUT</span><span className="stat-icon">↗</span></div>
              <div className="stat-value">{opsPerSecond.toFixed(0)}<small> ops/s</small></div>
              <div className="stat-foot"><span className="positive">LIVE</span><span>{status.commandsTotal.toLocaleString()} total commands</span></div>
              <Sparkline values={history.map((sample) => sample.commands)} color="#b4f34a" />
            </article>
            <article className="stat-card">
              <div className="stat-top"><span>MEMORY PRESSURE</span><span className="stat-icon">◫</span></div>
              <div className="stat-value">{formatBytes(status.usedMemoryBytes)}</div>
              <div className="memory-track"><span style={{ width: `${memoryPercent}%` }} /></div>
              <div className="stat-foot"><span>{status.maxMemoryBytes ? `${memoryPercent.toFixed(1)}% of limit` : 'UNLIMITED'}</span><span>{status.keys.toLocaleString()} keys</span></div>
              <Sparkline values={history.map((sample) => sample.memory)} color="#74d9cb" />
            </article>
            <article className="stat-card">
              <div className="stat-top"><span>EVICTION EVENTS</span><span className="stat-icon">⌁</span></div>
              <div className="stat-value">{status.evictedKeysTotal.toLocaleString()}</div>
              <div className="stat-foot"><span className="muted">{evictionsPerSecond.toFixed(2)} evicted / sec</span><span>{status.maxMemoryBytes ? 'POLICY ACTIVE' : 'NO LIMIT'}</span></div>
              <Sparkline values={history.map((sample) => sample.evictionsPerSecond)} color="#f0a66a" />
            </article>
            <article className="stat-card role-card">
              <div className="stat-top"><span>REPLICATION ROLE</span><span className="role-tag">{status.role}</span></div>
              <div className="stat-value role-offset">{status.masterOffset.toLocaleString()}<small> offset</small></div>
              <div className="stat-foot"><span>{status.peers.length} known peers</span><span>{status.shardCount} shards</span></div>
              <div className="role-runid">RUN ID <code>{shortId(status.masterRunId)}</code></div>
            </article>
          </section>

          <section id="topology" className="section-block">
            <div className="section-heading">
              <div><div className="eyebrow">DISTRIBUTED STATE</div><h2>Cluster topology</h2></div>
              <span className="section-meta">{nodes.length} NODE{nodes.length === 1 ? '' : 'S'} OBSERVED</span>
            </div>
            <div className="topology-grid">
              {nodes.map((node) => (
                <article className={`node-card ${node.self ? 'node-self' : ''}`} key={`${node.nodeId}-${node.port}`}>
                  <div className="node-card-head">
                    <span className={`health-dot ${node.healthState.toLowerCase()}`} />
                    <span>{node.self ? 'THIS NODE' : node.healthState}</span>
                    <span className={`node-role ${node.role.toLowerCase()}`}>{node.role}</span>
                  </div>
                  <strong className="node-address">{node.host}:{node.port}</strong>
                  <div className="node-detail"><span>NODE ID</span><code>{shortId(node.nodeId)}</code></div>
                  <div className="node-detail"><span>REPLICATION OFFSET</span><code>{node.replicationOffset.toLocaleString()}</code></div>
                </article>
              ))}
              {nodes.length === 1 && <div className="empty-peer">No gossip peers discovered yet. Add seeds or use CLUSTER MEET.</div>}
            </div>
          </section>

          <section id="telemetry" className="section-block telemetry-section">
            <div className="section-heading">
              <div><div className="eyebrow">PROMETHEUS METRICS</div><h2>Live telemetry</h2></div>
              <a className="text-link" href="/metrics" target="_blank" rel="noreferrer">OPEN /METRICS ↗</a>
            </div>
            <div className="telemetry-grid">
              <article className="telemetry-card">
                <div className="telemetry-title"><span>COMMAND VOLUME</span><small>COMMANDS</small></div>
                <div className="bar-chart">
                  {history.map((sample, index) => {
                    const peak = Math.max(...history.map((item) => item.opsPerSecond), 1)
                    return <i key={`${sample.time}-${index}`} style={{ height: `${Math.max(3, sample.opsPerSecond / peak * 100)}%` }} />
                  })}
                </div>
                <div className="chart-caption"><span>{status.commandsTotal.toLocaleString()} total</span><span>{opsPerSecond.toFixed(0)} ops / sec · {evictionsPerSecond.toFixed(2)} evictions / sec</span></div>
              </article>
              <article className="telemetry-card">
                <div className="telemetry-title"><span>MEMORY UTILIZATION</span><small>ESTIMATED BYTES</small></div>
                <div className="memory-chart">
                  <div className="memory-chart-fill" style={{ height: `${Math.max(3, memoryPercent)}%` }} />
                  <div className="memory-chart-label">{formatBytes(status.usedMemoryBytes)}</div>
                  <div className="memory-chart-limit">{status.maxMemoryBytes ? formatBytes(status.maxMemoryBytes) : 'NO LIMIT'}</div>
                </div>
                <div className="chart-caption"><span>{status.keys.toLocaleString()} keys</span><span>{status.vectorIndexesTotal} vector indexes</span></div>
              </article>
            </div>
          </section>

          <section id="terminal" className="section-block terminal-section">
            <div className="section-heading">
              <div><div className="eyebrow">RESP2 COMMAND BRIDGE</div><h2>Web CLI</h2></div>
              <span className={`terminal-status ${connected ? 'online' : ''}`}><i /> {connected ? 'CONNECTED' : 'CONNECTING'}</span>
            </div>
            <div className="terminal-window">
              <div className="terminal-toolbar"><span><i /><i /><i /></span><span>VELOCE SHELL / LOCAL</span><span>WEBSOCKET</span></div>
              <div className="terminal-output" ref={consoleRef} role="log" aria-live="polite">
                {consoleLines.map((line, index) => (
                  <div className={`terminal-line ${line.kind}`} key={`${index}-${line.text.slice(0, 12)}`}>
                    {line.kind === 'command' && <span className="prompt">&gt;</span>}
                    <pre>{line.text}</pre>
                  </div>
                ))}
              </div>
              <form className="terminal-form" onSubmit={submitCommand}>
                <span className="prompt">&gt;</span>
                <input
                  aria-label="Redis command"
                  autoComplete="off"
                  value={command}
                  onChange={(event) => setCommand(event.target.value)}
                  placeholder={'SET cache:key "hello world"'}
                />
                <button type="submit" disabled={!connected}>SEND <span>↵</span></button>
              </form>
            </div>
            <div className="terminal-hint">Commands are sent to the local Redis-compatible command pipeline. Quote values containing spaces.</div>
          </section>

          <footer className="page-footer">
            <span>VELOCEKV ENGINE STUDIO</span><span>SHARDS {status.shardCount} <i /> ROLE {status.role}</span>
          </footer>
        </div>
      </section>
    </main>
  )
}

export default App
