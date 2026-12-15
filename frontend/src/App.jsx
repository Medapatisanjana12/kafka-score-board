
import { useEffect, useState } from 'react'
import {
  Activity, Trophy, Bell, Radio, RefreshCw,
  Wifi, Clock, Zap
} from 'lucide-react'
import './App.css'

const API = '/api'

function App() {
  const [scores, setScores] = useState({})
  const [alerts, setAlerts] = useState([])
  const [lag, setLag] = useState(null)
  const [loading, setLoading] = useState(true)
  const [error, setError] = useState('')

  const fetchData = async () => {
    try {
      const [scoreRes, alertRes, lagRes] = await Promise.all([
        fetch(`${API}/scores`),
        fetch(`${API}/alerts`),
        fetch(`${API}/lag`)
      ])

      if (!scoreRes.ok || !alertRes.ok || !lagRes.ok) {
        throw new Error('One or more API endpoints returned an error.')
      }

      const scoreData = await scoreRes.json()
      const alertData = await alertRes.json()
      const lagData = await lagRes.json()

      setScores(scoreData)
      setAlerts(Array.isArray(alertData) ? alertData : [])
      setLag(lagData)
      setError('')
    } catch (err) {
      setError(err.message || 'Unable to connect to the backend.')
    } finally {
      setLoading(false)
    }
  }

  useEffect(() => {
    fetchData()
    const timer = setInterval(fetchData, 3000)
    return () => clearInterval(timer)
  }, [])

  const matches = Object.entries(scores || {})

  const formatTime = (timestamp) => {
    if (!timestamp) return 'Recently'
    const date = new Date(timestamp)
    return Number.isNaN(date.getTime())
      ? 'Recently'
      : date.toLocaleTimeString()
  }

  const eventColor = (event) => {
    const type = event?.eventType || ''
    if (['GOAL', 'WICKET', 'RED_CARD'].includes(type)) return 'important'
    return 'normal'
  }

  return (
    <div className="dashboard">
      <header className="topbar">
        <div className="brand">
          <div className="brand-icon"><Trophy /></div>
          <div>
            <h2>SPORTS<span>LIVE</span></h2>
            <small>Real-Time Sports Intelligence</small>
          </div>
        </div>

        <div className="live-indicator">
          <span className="pulse"></span> LIVE UPDATES
        </div>
      </header>

      <main className="main-content">
        <section className="welcome">
          <div>
            <p className="eyebrow">LIVE SPORTS CENTER</p>
            <h1>Match <span>Dashboard</span></h1>
            <p className="subtitle">
              Follow live scores, match events and system performance.
            </p>
          </div>
          <button className="refresh-btn" onClick={fetchData}>
            <RefreshCw size={16} /> Refresh
          </button>
        </section>

        {error && <div className="error-banner">{error}</div>}

        <section className="stats-grid">
          <div className="stat-card">
            <div className="stat-icon purple"><Trophy /></div>
            <div>
              <p>Total Matches</p>
              <h2>{matches.length}</h2>
            </div>
          </div>

          <div className="stat-card">
            <div className="stat-icon green"><Activity /></div>
            <div>
              <p>Live Matches</p>
              <h2>
                {matches.filter(([, m]) => m?.status === 'LIVE').length}
              </h2>
            </div>
          </div>

          <div className="stat-card">
            <div className="stat-icon orange"><Bell /></div>
            <div>
              <p>Recent Alerts</p>
              <h2>{alerts.length}</h2>
            </div>
          </div>

          <div className="stat-card">
            <div className="stat-icon blue"><Radio /></div>
            <div>
              <p>API Status</p>
              <h2 className="status-text">
                {error ? 'Offline' : loading ? 'Loading' : 'Online'}
              </h2>
            </div>
          </div>
        </section>

        <section className="section">
          <div className="section-heading">
            <div>
              <p className="eyebrow">REAL-TIME RESULTS</p>
              <h2>Live Match Scores</h2>
            </div>
            <span className="live-tag">● LIVE</span>
          </div>

          <div className="matches-grid">
            {matches.map(([id, match]) => (
              <article className="match-card" key={id}>
                <div className="match-top">
                  <span className="match-id">{id.toUpperCase()}</span>
                  <span className="match-status">{match.status}</span>
                </div>

                <div className="teams">
                  <div className="team">
                    <div className="team-avatar">
                      {match.teams?.[0]?.charAt(0) || 'A'}
                    </div>
                    <h3>{match.teams?.[0] || 'Team 1'}</h3>
                  </div>

                  <div className="score">
                    <strong>{match.score?.[0] ?? 0}</strong>
                    <span>:</span>
                    <strong>{match.score?.[1] ?? 0}</strong>
                  </div>

                  <div className="team">
                    <div className="team-avatar">
                      {match.teams?.[1]?.charAt(0) || 'B'}
                    </div>
                    <h3>{match.teams?.[1] || 'Team 2'}</h3>
                  </div>
                </div>

                <div className="match-footer">
                  <span><Activity size={14} /> {match.status || 'Unknown'}</span>
                  <span>{id}</span>
                </div>
              </article>
            ))}

            {!matches.length && (
              <p className="empty">Waiting for match data...</p>
            )}
          </div>
        </section>

        <section className="bottom-grid">
          <div className="panel">
            <div className="section-heading">
              <div>
                <p className="eyebrow">IMPORTANT EVENTS</p>
                <h2>Recent Match Alerts</h2>
              </div>
              <Bell size={20} />
            </div>

            <div className="alerts-list">
              {alerts.slice(0, 12).map((event, index) => (
                <div className="alert-item" key={event.eventId || index}>
                  <div className={`alert-icon ${eventColor(event)}`}>
                    <Zap size={17} />
                  </div>
                  <div className="alert-content">
                    <div className="alert-title">
                      <strong>{event.eventType?.replaceAll('_', ' ')}</strong>
                      <span>{event.sport}</span>
                    </div>
                    <p>
                      {event.data?.team || 'Match event'}
                      {event.data?.player ? ` • ${event.data.player}` : ''}
                      {event.data?.minute ? ` • ${event.data.minute}'` : ''}
                    </p>
                    <small>{event.matchId} • {formatTime(event.timestamp)}</small>
                  </div>
                </div>
              ))}

              {!alerts.length && (
                <p className="empty">No alerts available yet.</p>
              )}
            </div>
          </div>

          <div className="panel monitoring">
            <div className="section-heading">
              <div>
                <p className="eyebrow">KAFKA PERFORMANCE</p>
                <h2>System Monitoring</h2>
              </div>
              <Activity size={20} />
            </div>

            <div className="monitor-item">
              <span><Wifi size={17} /> Backend Connection</span>
              <strong className={error ? 'offline' : 'online'}>
                {error ? 'Disconnected' : 'Connected'}
              </strong>
            </div>

            <div className="monitor-item">
              <span><Clock size={17} /> Refresh Interval</span>
              <strong>3 Seconds</strong>
            </div>

            <div className="monitor-item">
              <span><Radio size={17} /> Consumer Lag</span>
              <strong className="lag-value">
                {lag === null ? 'Loading...' : JSON.stringify(lag)}
              </strong>
            </div>

            <p className="monitor-note">
              Monitoring data is retrieved from your FastAPI backend.
            </p>
          </div>
        </section>

        <footer>
          <span>SPORTSLIVE • KAFKA REAL-TIME SCOREBOARD</span>
          <span>Powered by Apache Kafka & React</span>
        </footer>
      </main>
    </div>
  )
}

export default App
