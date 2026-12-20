import { useEffect, useState } from 'react';

/**
 * The current time, re-read on an interval so that whatever is drawn from it (a countdown,
 * "going once") keeps moving. One call per page is enough; pass the value down.
 */
export function useNow(intervalMs = 1000): number {
  const [now, setNow] = useState(() => Date.now());

  useEffect(() => {
    const id = window.setInterval(() => setNow(Date.now()), intervalMs);
    return () => window.clearInterval(id);
  }, [intervalMs]);

  return now;
}
