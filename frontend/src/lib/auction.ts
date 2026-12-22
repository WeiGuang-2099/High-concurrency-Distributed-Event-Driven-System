import type { Auction, AuctionStatus } from '@/types';

/**
 * Where a lot is in its life, as an auctioneer would call it. "Going once" and "going twice"
 * are the last minute and the last ten seconds of an ACTIVE lot, worked out here from the
 * time left.
 */
export type Stage =
  | 'pending'
  | 'open'
  | 'once'
  | 'twice'
  | 'closing'
  | 'sold'
  | 'onhold'
  | 'passed'
  | 'withdrawn';

export const GOING_ONCE_SECONDS = 60;
export const GOING_TWICE_SECONDS = 10;

export function stageOf(status: AuctionStatus, secondsLeft: number): Stage {
  switch (status) {
    case 'PENDING':
      return 'pending';
    case 'SETTLING':
      return 'closing';
    case 'SETTLED':
      return 'sold';
    case 'SETTLEMENT_FAILED':
      return 'onhold';
    case 'EXPIRED':
      return 'passed';
    case 'CANCELLED':
      return 'withdrawn';
    case 'ACTIVE':
    default:
      // The clock has run out but the service has not closed the lot yet.
      if (secondsLeft <= 0) return 'closing';
      if (secondsLeft <= GOING_TWICE_SECONDS) return 'twice';
      if (secondsLeft <= GOING_ONCE_SECONDS) return 'once';
      return 'open';
  }
}

export const STAGE_LABEL: Record<Stage, string> = {
  pending: 'Not started',
  open: 'Open',
  once: 'Going once',
  twice: 'Going twice',
  closing: 'Closing',
  sold: 'Sold',
  onhold: 'On hold',
  passed: 'Passed in',
  withdrawn: 'Withdrawn',
};

/** Bids are taken from the opening until the clock reaches zero. */
export function isBiddable(stage: Stage): boolean {
  return stage === 'open' || stage === 'once' || stage === 'twice';
}

/** The amount a new bid has to beat. */
export function priceToBeat(auction: Auction): number {
  return auction.currentHighestBid ?? auction.startingPrice;
}

/**
 * When the lot closes, on this browser's clock. Taken from the seconds the server said were
 * left when it answered, not from endTime, so a client whose clock or time zone differs from
 * the server's still counts down to the same moment.
 */
export function deadlineOf(auction: Auction, answeredAt: number): number {
  return answeredAt + auction.remainingSeconds * 1000;
}

export function secondsUntil(deadline: number, now: number): number {
  return Math.max(0, Math.ceil((deadline - now) / 1000));
}

const QUARTER_HOUR = 15 * 60 * 1000;

/** Whether a time string says which zone it is in ("...Z", "...+02:00"). */
function hasZone(value: string): boolean {
  return /(Z|[+-]\d{2}:?\d{2})$/i.test(value);
}

/**
 * When bidding on the lot opens, on this browser's clock.
 *
 * startTime and endTime are wall-clock times in the zone the auction service runs in, sent
 * without an offset ("2026-12-20T09:52:33"). Read as they stand, a browser in another zone is
 * out by the difference. remainingSeconds is the one zone-free fact in the answer, so the
 * service's offset is measured with it (wall-clock end against the real end, to the quarter
 * hour that zones come in) and taken off the start. A lot that has closed has nothing to
 * measure against; its times are read in the browser's own zone.
 */
export function opensAtOf(auction: Auction, answeredAt: number): number {
  if (hasZone(auction.startTime)) return Date.parse(auction.startTime);
  const wallStart = Date.parse(`${auction.startTime}Z`);
  const wallEnd = Date.parse(`${auction.endTime}Z`);
  if (auction.remainingSeconds > 0 && Number.isFinite(wallStart) && Number.isFinite(wallEnd)) {
    const offset =
      Math.round((wallEnd - deadlineOf(auction, answeredAt)) / QUARTER_HOUR) * QUARTER_HOUR;
    return wallStart - offset;
  }
  return new Date(auction.startTime).getTime();
}

/**
 * The step between rungs of the ladder. The service accepts any amount above the highest bid;
 * the steps are what the page offers as one-click bids, in the way an auctioneer calls them.
 */
export function bidIncrement(price: number): number {
  if (price < 50) return 1;
  if (price < 200) return 2;
  if (price < 500) return 5;
  if (price < 1000) return 10;
  return 25;
}

/** The next few amounts up the ladder from a price, lowest first. */
export function nextBids(price: number, count = 3): number[] {
  const step = bidIncrement(price);
  // In cents, so that 0.1 + 0.2 style drift never reaches the amount that is sent.
  const base = Math.round(price * 100);
  return Array.from({ length: count }, (_, i) => (base + Math.round(step * 100) * (i + 1)) / 100);
}
