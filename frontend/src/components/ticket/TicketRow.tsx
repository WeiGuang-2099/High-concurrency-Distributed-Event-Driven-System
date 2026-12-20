import { useState } from 'react';
import { formatMoney, ticketTotal } from '@/lib/money';
import type { TicketStock } from '@/types';

interface TicketRowProps {
  stock: TicketStock;
  onBuy: (quantity: number) => void;
  /** A purchase (of any ticket type on the page) is on its way to the server. */
  busy?: boolean;
}

/**
 * One ticket type of an event: how many are left, the price, and a quantity to buy. The
 * counts come from the page, which re-reads them whenever the socket reports a change.
 */
export function TicketRow({ stock, onBuy, busy }: TicketRowProps) {
  const [quantity, setQuantity] = useState(1);
  const available = Math.max(0, stock.availableQuantity);
  const soldOut = available === 0;
  // Stock can drop under the chosen quantity while the page is open.
  const chosen = Math.min(quantity, Math.max(1, available));
  const total = stock.totalQuantity || 1;

  return (
    <li className={soldOut ? 'ticket ticket--gone num' : 'ticket num'}>
      <div>
        <h2 className="ticket__type">{stock.ticketType}</h2>
        <p className="ticket__left">
          {soldOut
            ? `All ${stock.totalQuantity} are taken`
            : `${available} of ${stock.totalQuantity} left`}
          {stock.reservedQuantity > 0 && `, ${stock.reservedQuantity} held while being paid for`}
        </p>
        <div className="ticket__bar" aria-hidden="true">
          <span className="ticket__bar-sold" style={{ width: `${(stock.soldQuantity / total) * 100}%` }} />
          <span
            className="ticket__bar-held"
            style={{ width: `${(stock.reservedQuantity / total) * 100}%` }}
          />
        </div>
      </div>

      <p>
        <span className="ticket__price">{formatMoney(stock.price)}</span> each
      </p>

      <div className="ticket__buy">
        <div className="stepper" role="group" aria-label={`Number of ${stock.ticketType} tickets`}>
          <button
            type="button"
            className="stepper__btn"
            aria-label="One fewer"
            disabled={soldOut || chosen <= 1}
            onClick={() => setQuantity(chosen - 1)}
          >
            {'\u2212'}
          </button>
          <span className="stepper__value" aria-live="polite">
            {soldOut ? 0 : chosen}
          </span>
          <button
            type="button"
            className="stepper__btn"
            aria-label="One more"
            disabled={soldOut || chosen >= available}
            onClick={() => setQuantity(chosen + 1)}
          >
            +
          </button>
        </div>
        <button
          type="button"
          className="btn"
          disabled={soldOut || busy}
          onClick={() => onBuy(chosen)}
        >
          {soldOut ? 'Sold out' : `Buy ${chosen} for ${formatMoney(ticketTotal(stock.price, chosen))}`}
        </button>
      </div>
    </li>
  );
}

export default TicketRow;
