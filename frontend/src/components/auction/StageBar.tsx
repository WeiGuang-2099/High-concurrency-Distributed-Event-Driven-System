import { GOING_ONCE_SECONDS, type Stage } from '@/lib/auction';
import { formatMoney } from '@/lib/money';
import { formatClock, formatWhen } from '@/lib/time';
import type { Auction } from '@/types';

interface StageBarProps {
  auction: Auction;
  stage: Stage;
  secondsLeft: number;
  /** When bidding opens, on this browser's clock. */
  opensAt: number;
  /** When the hammer falls, on this browser's clock. */
  deadline: number;
}

/** Which of the four steps a stage lights up; -1 before the lot opens. */
const STEP_OF: Record<Stage, number> = {
  pending: -1,
  open: 0,
  once: 1,
  twice: 2,
  closing: 3,
  sold: 3,
  onhold: 3,
  passed: 3,
  withdrawn: 3,
};

/**
 * The life of a lot in four steps, the way it is called in the room: open, going once (the
 * last minute), going twice (the last ten seconds), sold. The step the lot is in carries the
 * running clock.
 */
export function StageBar({ auction, stage, secondsLeft, opensAt, deadline }: StageBarProps) {
  const current = STEP_OF[stage];

  const steps = [
    {
      name: 'Open',
      note:
        stage === 'pending'
          ? `Opens ${formatWhen(opensAt)}`
          : stage === 'open'
            ? `${formatClock(secondsLeft - GOING_ONCE_SECONDS)} until the last minute`
            : 'Until the last minute',
    },
    {
      name: 'Going once',
      note: stage === 'once' ? `${formatClock(secondsLeft)} left` : 'The last 60 seconds',
    },
    {
      name: 'Going twice',
      note:
        stage === 'twice'
          ? `${secondsLeft} ${secondsLeft === 1 ? 'second' : 'seconds'} left`
          : 'The last 10 seconds',
    },
    lastStep(auction, stage, deadline),
  ];

  return (
    <ol className="stage num" aria-label="Stages of this lot">
      {steps.map((step, i) => {
        const on = i === current;
        // A withdrawn lot never went through the earlier steps.
        const done = i < current && stage !== 'withdrawn';
        return (
          <li
            key={step.name}
            className={`stage__step${on ? ' stage__step--on' : ''}${done ? ' stage__step--done' : ''}`}
            aria-current={on ? 'step' : undefined}
          >
            <span className="stage__name">{step.name}</span>
            <span className="stage__note">{step.note}</span>
          </li>
        );
      })}
    </ol>
  );
}

function lastStep(auction: Auction, stage: Stage, deadline: number): { name: string; note: string } {
  switch (stage) {
    case 'closing':
      return {
        name: 'Hammer falling',
        note: auction.status === 'SETTLING' ? 'Completing the sale' : 'Counting the final bids',
      };
    case 'sold':
      return {
        name: 'Sold',
        note:
          auction.currentHighestBid != null
            ? `For ${formatMoney(auction.currentHighestBid)}`
            : 'To the highest bidder',
      };
    case 'onhold':
      return { name: 'On hold', note: 'The sale could not be completed' };
    case 'passed':
      return { name: 'Passed in', note: 'Closed without a bid' };
    case 'withdrawn':
      return { name: 'Withdrawn', note: 'Cancelled before the hammer' };
    case 'pending':
      return { name: 'Sold', note: `Hammer falls ${formatWhen(deadline)}` };
    default:
      return { name: 'Sold', note: `Hammer falls at ${formatWhen(deadline)}` };
  }
}

export default StageBar;
