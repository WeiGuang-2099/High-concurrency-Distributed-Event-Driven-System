package com.auction.notification.controller.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * How the stock of one ticket type moved. Every signed-in user can listen to a ticket topic, so
 * this says what moved and not whose reservation moved it.
 *
 * <p>Do not push the stock events themselves. They name the reservation, and some of them the
 * buyer, and blanking those fields is not enough: the aggregate id of a release is the
 * reservation id again.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class TicketStockMessage {

    private Long ticketEventId;
    private String ticketType;
    private int quantity;
}
