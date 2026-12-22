import { useState } from 'react'
import * as Dialog from '@radix-ui/react-dialog'
import { NavLink, Outlet } from 'react-router-dom'
import { CloseIcon, ExceptionIcon, InvoiceIcon, LedgerIcon, MenuIcon, OperationsIcon, OverviewIcon, PaymentIcon } from './icons'
import { LiveStatus } from './LiveStatus'
import { TenantSwitcher } from './TenantSwitcher'
import { useTenant } from '../state/tenant'

const NAV = [
  { to: '/', label: 'Overview', icon: <OverviewIcon />, end: true },
  { to: '/invoices', label: 'Invoices', icon: <InvoiceIcon /> },
  { to: '/payments', label: 'Payments', icon: <PaymentIcon /> },
  { to: '/exceptions', label: 'Exceptions', icon: <ExceptionIcon /> },
  { to: '/ledger', label: 'Ledger explorer', icon: <LedgerIcon /> },
  { to: '/operations', label: 'System operations', icon: <OperationsIcon /> },
]

function Brand() {
  return (
    <div className="flex items-center gap-2.5 px-4 py-4">
      <svg width="26" height="26" viewBox="0 0 32 32" aria-hidden="true">
        <rect width="32" height="32" rx="6" fill="#222931" />
        <path d="M8 9h6v14H8zM18 9h6v14h-6z" fill="none" stroke="#7cc3d1" strokeWidth="2" />
        <path d="M14 16h4" stroke="#7cc3d1" strokeWidth="2" />
      </svg>
      <div className="leading-tight">
        <p className="text-[15px] font-semibold tracking-tight text-white">LedgerFlow</p>
        <p className="text-[11px] text-nav-text">Operations console</p>
      </div>
    </div>
  )
}

function NavList({ onNavigate }: { onNavigate?: () => void }) {
  return (
    <nav aria-label="Main" className="flex-1 px-2">
      <ul className="space-y-0.5">
        {NAV.map((n) => (
          <li key={n.to}>
            <NavLink
              to={n.to}
              end={n.end ?? false}
              onClick={onNavigate}
              className={({ isActive }) =>
                `flex items-center gap-3 rounded px-3 py-2 text-[13.5px] no-underline ${
                  isActive ? 'bg-nav-2 font-medium text-white' : 'text-nav-text hover:bg-nav-2 hover:text-white'
                }`
              }
            >
              {n.icon}
              {n.label}
            </NavLink>
          </li>
        ))}
      </ul>
    </nav>
  )
}

function DemoNotice() {
  return (
    <div className="m-3 rounded border border-white/10 px-3 py-2.5 text-[11.5px] leading-snug text-nav-text">
      <p className="font-semibold text-white">Local demo · synthetic data</p>
      <p className="mt-1">
        No sign-in. The tenant selector only chooses which tenant&rsquo;s records are read; anything that can reach this
        loopback port can read any tenant.
      </p>
    </div>
  )
}

export function Layout() {
  const [open, setOpen] = useState(false)
  const { tenant } = useTenant()
  return (
    <div className="min-h-screen lg:grid lg:grid-cols-[236px_minmax(0,1fr)]">
      <a href="#main" className="sr-only focus:not-sr-only focus:fixed focus:left-2 focus:top-2 focus:z-50 focus:rounded focus:bg-white focus:px-3 focus:py-2">
        Skip to content
      </a>
      <aside className="hidden bg-nav lg:sticky lg:top-0 lg:flex lg:h-screen lg:flex-col">
        <Brand />
        <NavList />
        <DemoNotice />
      </aside>

      <div className="min-w-0">
        <header className="sticky top-0 z-20 border-b border-line bg-surface/95 px-4 py-2.5 sm:px-6">
          <div className="flex flex-wrap items-end justify-between gap-x-6 gap-y-2">
            <div className="flex items-end gap-3">
              <Dialog.Root open={open} onOpenChange={setOpen}>
                <Dialog.Trigger asChild>
                  <button
                    type="button"
                    aria-label="Open navigation"
                    className="mb-0.5 inline-flex size-8 items-center justify-center rounded border border-line-strong bg-surface lg:hidden"
                  >
                    <MenuIcon />
                  </button>
                </Dialog.Trigger>
                <Dialog.Portal>
                  <Dialog.Overlay className="fixed inset-0 z-30 bg-black/40 lg:hidden" />
                  <Dialog.Content
                    aria-describedby={undefined}
                    className="fixed inset-y-0 left-0 z-40 flex w-[280px] max-w-[85vw] flex-col bg-nav lg:hidden"
                  >
                    <div className="flex items-center justify-between pr-2">
                      <Dialog.Title className="sr-only">Navigation</Dialog.Title>
                      <Brand />
                      <Dialog.Close asChild>
                        <button type="button" aria-label="Close navigation" className="rounded p-1.5 text-nav-text hover:text-white">
                          <CloseIcon />
                        </button>
                      </Dialog.Close>
                    </div>
                    <NavList
                      onNavigate={() => {
                        setOpen(false)
                      }}
                    />
                    <DemoNotice />
                  </Dialog.Content>
                </Dialog.Portal>
              </Dialog.Root>
              <TenantSwitcher />
            </div>
            <LiveStatus />
          </div>
          <p className="mt-1.5 hidden text-[11.5px] text-ink-3 sm:block">
            Reading tenant <span className="mono font-medium text-ink-2" data-testid="active-tenant">{tenant}</span> · local demo, no authentication
          </p>
        </header>
        <main id="main" tabIndex={-1} className="mx-auto max-w-[1280px] px-4 py-6 sm:px-6 focus:outline-none">
          <Outlet />
        </main>
      </div>
    </div>
  )
}
