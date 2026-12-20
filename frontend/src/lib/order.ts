import type { Order, OrderStatus } from '@/types';

/** An order's status in the words the pages use, and the chip that carries it. */
export const ORDER_STATUS: Record<OrderStatus, { label: string; chip: string }> = {
  CREATED: { label: 'To pay', chip: 'chip chip--on' },
  PAYING: { label: 'Paying', chip: 'chip' },
  PAID: { label: 'Paid', chip: 'chip chip--lead' },
  COMPLETED: { label: 'Paid', chip: 'chip chip--lead' },
  CANCELLED: { label: 'Cancelled', chip: 'chip chip--alert' },
  EXPIRED: { label: 'Expired', chip: 'chip chip--wait' },
};

/** What an order is for. An auction order refers to its lot, a ticket order to the reservation. */
export function orderSubject(order: Pick<Order, 'type' | 'referenceId'>): string {
  if (order.type === 'AUCTION') return `Lot ${order.referenceId}, won at auction`;
  if (order.type === 'TICKET') return `Tickets, reservation ${order.referenceId}`;
  return `${order.type} ${order.referenceId}`;
}
