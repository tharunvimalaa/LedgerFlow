import { useIsFetching } from '@tanstack/react-query'
import { BASE_POLL_MS, IDLE_LIMIT_MS, useLive } from '../state/live'
import { RefreshIcon } from './icons'
import { Button } from './ui'

/** The one global statement about live updates: on, paused by the viewer, or stopped after idling. */
export function LiveStatus() {
  const live = useLive()
  const fetching = useIsFetching()
  const interval = BASE_POLL_MS / 1000
  const idleMinutes = IDLE_LIMIT_MS / 60000
  return (
    <div className="flex items-center gap-2 text-[12.5px]" data-testid="live-status">
      <span aria-hidden="true" className={`size-2 rounded-full ${live.active ? 'bg-bar-ok' : 'bg-bar-neutral'}`} />
      <span role="status" aria-live="polite" className="text-ink-2">
        {live.idleStopped
          ? `Stopped after ${idleMinutes} min without interaction`
          : live.paused
            ? 'Live updates paused'
            : `Live · every ${interval} s${fetching > 0 ? ' · refreshing' : ''}`}
      </span>
      {live.active ? (
        <Button
          onClick={() => {
            live.setPaused(true)
          }}
          aria-label="Pause live updates"
        >
          Pause
        </Button>
      ) : (
        <Button onClick={live.resume} variant="primary" aria-label="Resume live updates">
          <RefreshIcon /> Resume
        </Button>
      )}
    </div>
  )
}
