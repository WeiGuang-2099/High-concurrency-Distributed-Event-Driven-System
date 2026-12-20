/**
 * What a number of tickets costs at a unit price. Worked out in cents, so that 3 x 19.99 is
 * 59.97 and not 59.970000000000006. The purchase card shows this figure and the purchase page
 * sends it as the order amount; both have to come from here so they cannot disagree.
 */
export function ticketTotal(unitPrice: number, quantity: number): number {
  return (Math.round(unitPrice * 100) * quantity) / 100;
}

export function formatMoney(amount: number): string {
  return `$${amount.toFixed(2)}`;
}

/** For a button: whole amounts lose their cents ("Bid $256"), others keep them ("Bid $256.50"). */
export function formatMoneyShort(amount: number): string {
  return Number.isInteger(amount) ? `$${amount}` : formatMoney(amount);
}
