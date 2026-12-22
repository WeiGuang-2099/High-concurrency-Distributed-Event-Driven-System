import { Link } from 'react-router-dom';
import {
  STAGE_LABEL,
  deadlineOf,
  opensAtOf,
  priceToBeat,
  secondsUntil,
  stageOf,
  type Stage,
} from '@/lib/auction';
import { formatMoney } from '@/lib/money';
import { formatLeft, formatWhen } from '@/lib/time';
import type { Auction } from '@/types';

interface LotRowProps {
  auction: Auction;
  /** When the list this lot came in was received; the countdown is measured from then. */
  answeredAt: number;
  now: number;
}

const CHIP_CLASS: Record<Stage, string> = {
  pending: 'chip chip--wait',
  open: 'chip chip--on',
  once: 'chip',
  twice: 'chip',
  closing: 'chip',
  sold: 'chip chip--wait',
  onhold: 'chip chip--wait',
  passed: 'chip chip--wait',
  withdrawn: 'chip chip--wait',
};

function timeText(auction: Auction, stage: Stage, secondsLeft: number, opensAt: number): string {
  switch (stage) {
    case 'pending':
      return `Opens ${formatWhen(opensAt)}`;
    case 'open':
    case 'once':
    case 'twice':
      return `${formatLeft(secondsLeft)} left`;
    case 'closing':
      return 'Time is up';
    default:
      return `Closed ${formatWhen(auction.endTime)}`;
  }
}

/**
 * One lot in the list on the home page: its number, name, stage, time left and the price a
 * bid has to beat. The whole row is the link to the lot.
 */
export function LotRow({ auction, answeredAt, now }: LotRowProps) {
  const secondsLeft = secondsUntil(deadlineOf(auction, answeredAt), now);
  const stage = stageOf(auction.status, secondsLeft);

  return (
    <Link to={`/auctions/${auction.id}`} className="lot num">
      <span className="lot__no">Lot {auction.id}</span>
      <span className="lot__title disp">{auction.eventName}</span>
      <span className="lot__chip">
        <span className={CHIP_CLASS[stage]}>{STAGE_LABEL[stage]}</span>
      </span>
      <span className="lot__time">
        {timeText(auction, stage, secondsLeft, opensAtOf(auction, answeredAt))}
      </span>
      <span className="lot__amt">
        <span className="lot__price disp">{formatMoney(priceToBeat(auction))}</span>
        <span className="muted small">
          {auction.currentHighestBid != null ? 'highest bid' : 'opening price'}
        </span>
      </span>
    </Link>
  );
}

export default LotRow;
