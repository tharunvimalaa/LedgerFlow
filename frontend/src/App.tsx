import { Link, Route, Routes } from 'react-router-dom'
import { Layout } from './components/Layout'
import { Card, EmptyState, LinkButton } from './components/ui'
import { Exceptions } from './pages/Exceptions'
import { InvoiceDetail, InvoiceList } from './pages/Invoices'
import { JournalPage, LedgerHome, RecordJournals } from './pages/Ledger'
import { Operations } from './pages/Operations'
import { Overview } from './pages/Overview'
import { PaymentDetail, PaymentList } from './pages/Payments'

function NotFound() {
  return (
    <Card>
      <EmptyState title="There is no such page" actions={<LinkButton to="/">Go to the overview</LinkButton>}>
        Try the navigation, or <Link to="/invoices">Invoices</Link>.
      </EmptyState>
    </Card>
  )
}

export function App() {
  return (
    <Routes>
      <Route element={<Layout />}>
        <Route index element={<Overview />} />
        <Route path="invoices" element={<InvoiceList />} />
        <Route path="invoices/:id" element={<InvoiceDetail />} />
        <Route path="payments" element={<PaymentList />} />
        <Route path="payments/:id" element={<PaymentDetail />} />
        <Route path="exceptions" element={<Exceptions />} />
        <Route path="ledger" element={<LedgerHome />} />
        <Route path="ledger/invoices/:id" element={<RecordJournals kind="invoices" />} />
        <Route path="ledger/payments/:id" element={<RecordJournals kind="payments" />} />
        <Route path="ledger/journals/:id" element={<JournalPage />} />
        <Route path="operations" element={<Operations />} />
        <Route path="*" element={<NotFound />} />
      </Route>
    </Routes>
  )
}
