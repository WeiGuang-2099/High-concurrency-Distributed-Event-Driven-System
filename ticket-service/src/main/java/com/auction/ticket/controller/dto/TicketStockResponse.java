package com.auction.ticket.controller.dto;

import lombok.Builder;
import lombok.Data;

import java.math.BigDecimal;

@Data
@Builder
public class TicketStockResponse {

    private Long stockId;
    private Long eventId;
    private String ticketType;
    private BigDecimal price;
    private Integer totalQuantity;
    private Integer availableQuantity;
    private Integer reservedQuantity;
    private Integer soldQuantity;
}
