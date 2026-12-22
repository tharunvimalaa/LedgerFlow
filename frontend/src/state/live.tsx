import { createContext, useCallback, useContext, useEffect, useMemo, useRef, useState, type ReactNode } from 'react'

/**
 * Live updating is bounded: polling runs while the tab is visible, the viewer has not paused it, and there has been
 * some interaction within IDLE_LIMIT_MS. After that it stops and says so, instead of polling an unattended page forever.
 */
export const IDLE_LIMIT_MS = 10 * 60 * 1000
export const BASE_POLL_MS = 10_000
export const MAX_BACKOFF_MS = 60_000

interface LiveValue {
  /** Polling is allowed right now. */
  active: boolean
  paused: boolean
  idleStopped: boolean
  setPaused: (p: boolean) => void
  resume: () => void
}

const Ctx = createContext<LiveValue | null>(null)

export function LiveProvider({ children, idleLimitMs = IDLE_LIMIT_MS }: { children: ReactNode; idleLimitMs?: number }) {
  const [paused, setPaused] = useState(false)
  const [idleStopped, setIdleStopped] = useState(false)
  const timer = useRef<number | undefined>(undefined)

  const arm = useCallback(() => {
    window.clearTimeout(timer.current)
    timer.current = window.setTimeout(() => {
      setIdleStopped(true)
    }, idleLimitMs)
  }, [idleLimitMs])

  useEffect(() => {
    arm()
    const onActivity = () => {
      // Activity does not silently restart a stopped poll: the viewer resumes it explicitly.
      setIdleStopped((stopped) => {
        if (!stopped) arm()
        return stopped
      })
    }
    const events = ['pointerdown', 'keydown', 'wheel', 'touchstart'] as const
    for (const e of events) window.addEventListener(e, onActivity, { passive: true })
    return () => {
      for (const e of events) window.removeEventListener(e, onActivity)
      window.clearTimeout(timer.current)
    }
  }, [arm])

  const resume = useCallback(() => {
    setPaused(false)
    setIdleStopped(false)
    arm()
  }, [arm])

  const value = useMemo<LiveValue>(
    () => ({ active: !paused && !idleStopped, paused, idleStopped, setPaused, resume }),
    [paused, idleStopped, resume],
  )
  return <Ctx.Provider value={value}>{children}</Ctx.Provider>
}

export function useLive(): LiveValue {
  const v = useContext(Ctx)
  if (!v) throw new Error('useLive outside LiveProvider')
  return v
}
