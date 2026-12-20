import { nextBids } from '@/lib/auction';
import { formatMoney, formatMoneyShort } from '@/lib/money';
import { formatBidTime } from '@/lib/time';
import type { Auction, BidHistoryItem } from '@/types';

interface BidLadderProps {
  auction: Auction;
  /** When bidding opened or opens, on this browser's clock. */
  opensAt: number;
  /** Bids, highest first. */
  bids: BidHistoryItem[];
  /** How many bids the lot has in all; the list above may be only the latest of them. */
  totalBids: number;
  /** The amount a new bid has to beat. */
  price: number;
  /** Whether the lot takes bids right now. Decides if the open rungs are drawn. */
  biddable: boolean;
  myUserId?: number;
  /** The amount of a bid that is on its way to the server, if any. */
  pendingAmount: number | null;
  onBid: (amount: number) => void;
}

/** A bidder is known to the room by paddle number, which is their account id. */
function paddleLabel(bid: BidHistoryItem, myUserId: number | undefined, top: boolean): string {
  // A bid that arrived over the socket has no paddle number until the list is re-read, a
  // moment later. The rung shows its amount meanwhile; a stand-in label would only flicker.
  if (!bid.bidderId) return '';
  if (bid.bidderId === myUserId) {
    return top ? `Paddle ${bid.bidderId}, that is you` : `Paddle ${bid.bidderId}, you`;
  }
  return `Paddle ${bid.bidderId}`;
}

/**
 * The bid history drawn as a ladder. The price climbs from the opening price at the bottom
 * to the highest bid; above that are the next steps nobody has taken, each one a button that
 * bids that amount.
 */
export function BidLadder({
  auction,
  opensAt,
  bids,
  totalBids,
  price,
  biddable,
  myUserId,
  pendingAmount,
  onBid,
}: BidLadderProps) {
  const openRungs = biddable ? nextBids(price).reverse() : [];
  const [top, ...earlier] = bids;
  const notShown = Math.max(0, totalBids - bids.length);

  return (
    <ol className="ladder num" aria-label="Bid ladder, highest first">
      {openRungs.map((amount) => (
        <li key={`open-${amount}`} className="rung rung--open">
          <span className="rung__amt">{formatMoney(amount)}</span>
          <span />
          <button
            type="button"
            className="rung__bid"
            disabled={pendingAmount != null}
            onClick={() => onBid(amount)}
          >
            {pendingAmount === amount ? 'Bidding' : `Bid ${formatMoneyShort(amount)}`}
          </button>
        </li>
      ))}

      {top && (
        // Keyed by amount: a higher bid is a new element, which is what plays the landing.
        <li key={`top-${top.amount}`} className="rung rung--top">
          <span className="rung__amt">{formatMoney(top.amount)}</span>
          <span>{paddleLabel(top, myUserId, true)}</span>
          <span className="rung__time">{formatBidTime(top.bidTime)}</span>
        </li>
      )}

      {earlier.map((bid) => (
        <li key={`${bid.amount}-${bid.bidTime}`} className="rung">
          <span className="rung__amt">{formatMoney(bid.amount)}</span>
          <span>{paddleLabel(bid, myUserId, false)}</span>
          <span className="rung__time">{formatBidTime(bid.bidTime)}</span>
        </li>
      ))}

      {notShown > 0 && (
        <li className="rung rung--more">
          <span />
          <span>
            {notShown} earlier {notShown === 1 ? 'bid' : 'bids'}
          </span>
        </li>
      )}

      <li className="rung rung--base">
        <span className="rung__amt">{formatMoney(auction.startingPrice)}</span>
        <span>Opening price</span>
        <span className="rung__time">{formatBidTime(opensAt)}</span>
      </li>
    </ol>
  );
}

export default BidLadder;
