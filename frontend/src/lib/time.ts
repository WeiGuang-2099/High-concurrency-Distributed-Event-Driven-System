/**
 * How times and durations are written across the bidder pages. The backend sends LocalDateTime
 * strings without a zone ("2026-12-20T09:15:00"), which Date parses as local time.
 */

const LOCALE = 'en-AU';

const clockTime = new Intl.DateTimeFormat(LOCALE, {
  hour: 'numeric',
  minute: '2-digit',
  second: '2-digit',
  hour12: true,
});

const shortTime = new Intl.DateTimeFormat(LOCALE, {
  hour: 'numeric',
  minute: '2-digit',
  hour12: true,
});

const weekday = new Intl.DateTimeFormat(LOCALE, { weekday: 'short' });

const dayMonth = new Intl.DateTimeFormat(LOCALE, { day: 'numeric', month: 'short' });

const MINUTE = 60;
const HOUR = 60 * MINUTE;
const DAY = 24 * HOUR;

function sameDay(a: Date, b: Date): boolean {
  return (
    a.getFullYear() === b.getFullYear() && a.getMonth() === b.getMonth() && a.getDate() === b.getDate()
  );
}

/** A running clock: "44:05", and "1:02:03" from an hour up. */
export function formatClock(seconds: number): string {
  const s = Math.max(0, Math.floor(seconds));
  const pad = (n: number) => String(n).padStart(2, '0');
  const h = Math.floor(s / HOUR);
  const m = Math.floor((s % HOUR) / MINUTE);
  return h > 0 ? `${h}:${pad(m)}:${pad(s % MINUTE)}` : `${m}:${pad(s % MINUTE)}`;
}

/** Time left as a row in a list states it: "44:05", "2 h 10 min", "3 days". */
export function formatLeft(seconds: number): string {
  const s = Math.max(0, Math.floor(seconds));
  if (s < HOUR) return formatClock(s);
  if (s < 2 * DAY) {
    const m = Math.floor((s % HOUR) / MINUTE);
    return m > 0 ? `${Math.floor(s / HOUR)} h ${m} min` : `${Math.floor(s / HOUR)} h`;
  }
  return `${Math.floor(s / DAY)} days`;
}

/** When a bid was placed. To the second, because bids seconds apart decide a lot. */
export function formatBidTime(value: string | number): string {
  const d = new Date(value);
  if (Number.isNaN(d.getTime())) return '';
  return sameDay(d, new Date()) ? clockTime.format(d) : `${dayMonth.format(d)}, ${clockTime.format(d)}`;
}

/** A moment to the minute: "4:15 pm" today, "4:15 pm Wed" this week, "13 Mar, 4:15 pm" beyond. */
export function formatWhen(value: string | number): string {
  const d = new Date(value);
  if (Number.isNaN(d.getTime())) return '';
  const now = new Date();
  if (sameDay(d, now)) return shortTime.format(d);
  if (Math.abs(d.getTime() - now.getTime()) < 6 * DAY * 1000) {
    return `${shortTime.format(d)} ${weekday.format(d)}`;
  }
  return `${dayMonth.format(d)}, ${shortTime.format(d)}`;
}
