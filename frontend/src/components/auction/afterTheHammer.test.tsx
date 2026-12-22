import { renderToString } from 'react-dom/server';
import { StaticRouter } from 'react-router-dom/server';
import { expect, test } from 'vitest';
import PaddlePanel from '@/components/auction/PaddlePanel';
import StageBar from '@/components/auction/StageBar';
import { stageOf } from '@/lib/auction';
import type { Auction, AuctionStatus } from '@/types';

const WINNER = 2;
const LOSER = 3;

/** What the lot page says about a lot that has closed, to the viewer with this paddle. */
function saysTo(viewer: number, status: AuctionStatus) {
  const lot: Auction = {
    id: 1,
    eventName: 'Front row',
    startingPrice: 10,
    currentHighestBid: 12,
    currentHighestBidderId: WINNER,
    winnerId: WINNER,
    status,
    startTime: '2026-01-01T10:00:00',
    endTime: '2026-01-01T12:00:00',
    remainingSeconds: 0,
  };
  const stage = stageOf(status, 0);
  return renderToString(
    <StaticRouter location="/auctions/1">
      <StageBar auction={lot} stage={stage} secondsLeft={0} opensAt={0} deadline={0} />
      <PaddlePanel
        auction={lot}
        stage={stage}
        opensAt={0}
        price={12}
        leaderId={WINNER}
        hasBids
        myUserId={viewer}
        iHaveBid
        pendingAmount={null}
        onBid={() => {}}
      />
    </StaticRouter>,
  );
}

const ORDER_IS_THERE = 'waiting in My orders';

test('the winner is sent to their order once there is one', () => {
  expect(saysTo(WINNER, 'SETTLED')).toContain(ORDER_IS_THERE);
});

test('a winner whose order is not there yet is told that they won, and to wait', () => {
  const page = saysTo(WINNER, 'SETTLING');

  expect(page).toContain('You won at $12.00');
  expect(page).toContain('being prepared');
  expect(page).not.toContain(ORDER_IS_THERE);
});

test('a winner there was no ticket for is told so, and that there is nothing to pay', () => {
  const page = saysTo(WINNER, 'SETTLEMENT_FAILED');

  expect(page).toContain('nothing to pay');
  expect(page).not.toContain(ORDER_IS_THERE);
});

test.each<AuctionStatus>(['SETTLING', 'SETTLEMENT_FAILED'])(
  'nobody else is told that a lot in %s was sold, or can still bid on it',
  (status) => {
    const page = saysTo(LOSER, status);

    expect(page).not.toContain('Sold');
    expect(page).not.toContain('<button');
  },
);

// The service can close a lot while the countdown on the page still shows a second. "closing"
// is also the stage at which the page reads the lot again every two seconds.
test('a lot without its order yet is closing, whatever the countdown says', () => {
  expect(stageOf('SETTLING', 1)).toBe('closing');
});
