/**
 * Order-related types.
 * Mirrors: com.auction.order.controller.dto.*
 */

/** Mirrors com.auction.order.domain.enums.OrderStatus. A paid order ends as COMPLETED. */
export type OrderStatus = 'CREATED' | 'PAYING' | 'PAID' | 'COMPLETED' | 'CANCELLED' | 'EXPIRED';

export interface Order {
  id: number;
  userId: number;
  type: string;
  referenceId: number;
  amount: number;
  status: OrderStatus;
  createdAt: string;
  paidAt?: string;
}

export interface CreateOrderRequest {
  reservationId: number;
  amount: number;
}

/**
 * Answer to POST /api/orders/{id}/pay. HTTP 200 does not mean the money moved: the mock
 * provider declines some payments, which comes back as paymentStatus FAILED with the order
 * returned to CREATED.
 */
export interface PayResponse {
  orderId: number;
  status: OrderStatus;
  paymentStatus: 'SUCCESS' | 'FAILED' | 'PENDING';
  message: string;
}