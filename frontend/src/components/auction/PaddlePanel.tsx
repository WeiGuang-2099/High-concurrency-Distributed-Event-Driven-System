import { useState, type FormEvent } from 'react';
import { Link } from 'react-router-dom';
import { isBiddable, nextBids, type Stage } from '@/lib/auction';
import { formatMoney } from '@/lib/money';
import { formatWhen } from '@/lib/time';
import type { Auction } from '@/types';

interface PaddlePanelProps {
  auction: Auction;
  stage: Stage;
  /** When bidding opens, on this browser's clock. */
  opensAt: number;
  /** The amount a new bid has to beat. */
  price: number;
  /** Who holds the highest bid, when that is known. */
  leaderId?: number;
  hasBids: boolean;
  /** The signed-in user's id, which is their paddle number. */
  myUserId?: number;
  /** Whether the signed-in user has bid on this lot at all. */
  iHaveBid: boolean;
  /** The amount of a bid that is on its way to the server, if any. */
  pendingAmount: number | null;
  onBid: (amount: number) => void;
}

interface Standing {
  title: string;
  tone?: 'lead' | 'alert';
  note: string;
}

function Paddle({ number }: { number: number }) {
  const digits = String(number).length;
  const size = digits >= 6 ? ' paddle--longer' : digits >= 4 ? ' paddle--long' : '';
  return (
    <div className={`paddle num${size}`} role="img" aria-label={`Your paddle, number ${number}`}>
      {number}
    </div>
  );
}

/** Where the viewer stands on this lot, in one heading and one sentence. */
function standingOf(props: PaddlePanelProps): Standing {
  const { auction, stage, opensAt, price, leaderId, hasBids, myUserId, iHaveBid } = props;
  const leading = myUserId != null && leaderId === myUserId;
  const won = myUserId != null && auction.winnerId === myUserId;

  switch (stage) {
    case 'pending':
      return {
        title: `Bidding opens ${formatWhen(opensAt)}`,
        note: `The opening price is ${formatMoney(auction.startingPrice)}.`,
      };
    case 'closing':
      if (won) {
        return {
          title: `You won at ${formatMoney(price)}`,
          tone: 'lead',
          note: 'Your order is being prepared. This page changes when it is ready to pay.',
        };
      }
      return {
        title: 'The hammer is falling',
        note: 'Bidding has closed. The result appears here as soon as it is final.',
      };
    case 'onhold':
      if (won) {
        return {
          title: `You won at ${formatMoney(price)}, but the sale is on hold`,
          tone: 'alert',
          note: 'There was no ticket left to hand over. No order was created, so there is nothing to pay.',
        };
      }
      return {
        title: 'The sale is on hold',
        note: 'Bidding has closed, and there was no ticket left to hand over to the winner.',
      };
    case 'sold':
      if (won) {
        return {
          title: `Sold to you for ${formatMoney(price)}`,
          tone: 'lead',
          note: 'Your order for this lot is waiting in My orders. Paying it completes the sale.',
        };
      }
      return {
        title:
          auction.winnerId != null
            ? `Sold to paddle ${auction.winnerId} for ${formatMoney(price)}`
            : `Sold for ${formatMoney(price)}`,
        note: iHaveBid ? 'Your bid was not the highest.' : 'Bidding on this lot has closed.',
      };
    case 'passed':
      return { title: 'Passed in', note: 'This lot closed without a bid.' };
    case 'withdrawn':
      return { title: 'Withdrawn', note: 'This lot was cancelled before the hammer fell.' };
    default:
      break;
  }

  // The lot is taking bids.
  if (leading) {
    return {
      title: 'You hold the highest bid',
      tone: 'lead',
      note: 'Nothing to do unless someone outbids you. If they do, this page changes straight away and you get a notification.',
    };
  }
  if (iHaveBid) {
    return {
      title: 'You have been outbid',
      tone: 'alert',
      note:
        leaderId != null
          ? `Paddle ${leaderId} leads at ${formatMoney(price)}.`
          : `Another bidder leads at ${formatMoney(price)}.`,
    };
  }
  if (hasBids) {
    return {
      title: `${formatMoney(price)} is the bid to beat`,
      note: 'Take the next step on the ladder, or name your own amount.',
    };
  }
  return {
    title: 'No bids yet',
    note: `The opening price is ${formatMoney(auction.startingPrice)}. The first bid has to be higher.`,
  };
}

/**
 * The bidder's side of the room: their paddle, where they stand on this lot, and the two ways
 * to bid: the next step up the ladder in one click, or an amount of their own.
 */
export function PaddlePanel(props: PaddlePanelProps) {
  const { auction, stage, price, leaderId, myUserId, pendingAmount, onBid } = props;
  const [otherAmount, setOtherAmount] = useState('');
  const [otherError, setOtherError] = useState<string | null>(null);

  // A typed amount is measured against the price to beat; once that moves it is stale.
  const [pricedAt, setPricedAt] = useState(price);
  if (pricedAt !== price) {
    setPricedAt(price);
    setOtherAmount('');
    setOtherError(null);
  }

  const leading = myUserId != null && leaderId === myUserId;
  const biddable = isBiddable(stage);
  const standing = standingOf(props);
  const nextStep = nextBids(price, 1)[0];
  const busy = pendingAmount != null;

  const submitOther = (e: FormEvent) => {
    e.preventDefault();
    const typed = otherAmount.replace(/[$,\s]/g, '');
    const cents = Math.round(Number(typed) * 100);
    if (!typed || !Number.isFinite(cents)) {
      setOtherError('Enter an amount in dollars, such as 250 or 250.50.');
      return;
    }
    if (Math.abs(Number(typed) * 100 - cents) > 1e-6) {
      setOtherError('Enter dollars and cents only, such as 250.50.');
      return;
    }
    if (cents <= Math.round(price * 100)) {
      setOtherError(`Enter more than ${formatMoney(price)}.`);
      return;
    }
    setOtherError(null);
    onBid(cents / 100);
  };

  return (
    <section className="side" aria-label="Your bidding">
      {myUserId != null && <Paddle number={myUserId} />}

      {/* Announced when it changes: being outbid is the thing a bidder must not miss. */}
      <div aria-live="polite">
        <h2
          className={`h2${standing.tone ? ` side__title--${standing.tone}` : ''}`}
        >
          {standing.title}
        </h2>
        <p className="side__note">{standing.note}</p>
      </div>

      {biddable && (
        <>
          <button
            type="button"
            className="btn btn--big num"
            disabled={busy}
            onClick={() => onBid(nextStep)}
          >
            {busy
              ? 'Placing your bid'
              : `${leading ? 'Raise to' : 'Bid'} ${formatMoney(nextStep)}`}
          </button>

          <form className="side__other" onSubmit={submitOther} noValidate>
            <label className="side__otherlabel" htmlFor="other-amount">
              Or bid another amount
            </label>
            <input
              id="other-amount"
              className="input num"
              inputMode="decimal"
              autoComplete="off"
              aria-invalid={otherError ? true : undefined}
              aria-describedby={otherError ? 'other-amount-error' : undefined}
              placeholder={`More than ${formatMoney(price)}`}
              value={otherAmount}
              onChange={(e) => setOtherAmount(e.target.value)}
            />
            <button type="submit" className="btn btn--quiet" disabled={busy}>
              Place bid
            </button>
          </form>
          {otherError && (
            <p id="other-amount-error" className="field__error">
              {otherError}
            </p>
          )}
        </>
      )}

      {stage === 'sold' && myUserId != null && auction.winnerId === myUserId && (
        <div className="actions">
          <Link className="btn" to="/profile">
            Go to my orders
          </Link>
        </div>
      )}
    </section>
  );
}

export default PaddlePanel;
