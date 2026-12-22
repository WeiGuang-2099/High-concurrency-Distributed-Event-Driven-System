/**
 * Ticket-related types.
 * Mirrors: com.auction.ticket.controller.dto.*
 */

export interface TicketStock {
  stockId: number;
  eventId: number;
  ticketType: string;
  /** Price of one ticket. */
  price: number;
  totalQuantity: number;
  availableQuantity: number;
  reservedQuantity: number;
  soldQuantity: number;
}

export interface CreateTicketRequest {
  eventId: number;
  ticketType: string;
  totalQuantity: number;
  price: number;
}

export interface ReserveRequest {
  eventId: number;
  ticketType: string;
  quantity: number;
}

export interface ReserveResponse {
  reservationId: number;
  eventId: number;
  ticketType: string;
  quantity: number;
  expireAt: string;
}

/**
 * WebSocket push from notification-service: the stock of a ticket type moved.
 * Destinations: /topic/ticket/{eventId}/reserved, /topic/ticket/{eventId}/released
 *
 * Everyone signed in can listen to these, so a message does not say whose reservation it was.
 */
export interface TicketStockMessage {
  ticketEventId: number;
  ticketType: string;
  quantity: number;
}