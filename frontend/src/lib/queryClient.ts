import { QueryClient } from '@tanstack/react-query';

/**
 * The one TanStack Query client of the app.
 *
 * It has a module of its own so that a hot update of App.tsx, which any edit to a file App
 * imports sets off, does not build a second client. When that happened, the pages kept
 * reading from the first client while their invalidations went to the second, and an open
 * lot stopped refreshing until the page was reloaded.
 */
export const queryClient = new QueryClient({
  defaultOptions: {
    queries: {
      retry: 1,
      refetchOnWindowFocus: false,
      staleTime: 30_000,
      // Something on screen could not be read again, so the service behind it is probably
      // down or still starting: keep asking until it answers, as often as the home page asks.
      // Not when the first read fails: that may be an address that does not exist.
      refetchInterval: (query) =>
        query.state.status === 'error' && query.state.data !== undefined ? 20_000 : false,
    },
  },
});
