import type { ReactNode } from 'react'

function Svg({ children, size = 18 }: { children: ReactNode; size?: number }) {
  return (
    <svg
      width={size}
      height={size}
      viewBox="0 0 20 20"
      fill="none"
      stroke="currentColor"
      strokeWidth="1.6"
      strokeLinecap="round"
      strokeLinejoin="round"
      aria-hidden="true"
      focusable="false"
    >
      {children}
    </svg>
  )
}

export const OverviewIcon = () => (
  <Svg>
    <rect x="3" y="3" width="6" height="7" rx="1" />
    <rect x="11" y="3" width="6" height="4" rx="1" />
    <rect x="3" y="12" width="6" height="5" rx="1" />
    <rect x="11" y="9" width="6" height="8" rx="1" />
  </Svg>
)
export const InvoiceIcon = () => (
  <Svg>
    <path d="M5 2.5h7l3 3v12H5z" />
    <path d="M12 2.5v3h3M7.5 9h5M7.5 12h5M7.5 15h3" />
  </Svg>
)
export const PaymentIcon = () => (
  <Svg>
    <rect x="2.5" y="5" width="15" height="10" rx="1.5" />
    <path d="M2.5 8.5h15M5.5 12.5h3" />
  </Svg>
)
export const ExceptionIcon = () => (
  <Svg>
    <path d="M10 3 18 16.5H2z" />
    <path d="M10 8v4M10 14.2v.1" />
  </Svg>
)
export const LedgerIcon = () => (
  <Svg>
    <path d="M4 3.5h9a2 2 0 0 1 2 2V17H6a2 2 0 0 1-2-2z" />
    <path d="M4 15a2 2 0 0 1 2-2h9M8 7h4" />
  </Svg>
)
export const OperationsIcon = () => (
  <Svg>
    <rect x="3" y="3.5" width="14" height="5" rx="1" />
    <rect x="3" y="11.5" width="14" height="5" rx="1" />
    <path d="M6 6h.01M6 14h.01" />
  </Svg>
)
export const MenuIcon = () => (
  <Svg size={20}>
    <path d="M3 5.5h14M3 10h14M3 14.5h14" />
  </Svg>
)
export const CloseIcon = () => (
  <Svg size={20}>
    <path d="m5 5 10 10M15 5 5 15" />
  </Svg>
)
export const ChevronIcon = ({ dir }: { dir: 'left' | 'right' }) => (
  <Svg size={16}>
    <path d={dir === 'left' ? 'm12 4-6 6 6 6' : 'm8 4 6 6-6 6'} />
  </Svg>
)
export const RefreshIcon = () => (
  <Svg size={16}>
    <path d="M16 10a6 6 0 1 1-1.8-4.3M16 3.5v3h-3" />
  </Svg>
)
