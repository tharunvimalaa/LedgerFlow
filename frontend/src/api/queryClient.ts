import { QueryClient } from '@tanstack/react-query'

export function createQueryClient(): QueryClient {
  return new QueryClient({
    defaultOptions: {
      queries: {
        staleTime: 2_000,
        gcTime: 5 * 60_000,
        refetchOnWindowFocus: true,
        refetchOnReconnect: true,
        // Polling pauses in a hidden tab (TanStack Query's default); the explicit interval policy is in queries.ts.
        refetchIntervalInBackground: false,
      },
    },
  })
}
