package com.auction.ticket.controller.dto;

import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Digits;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import lombok.Data;

import java.math.BigDecimal;

@Data
public class CreateTicketRequest {

    @NotNull(message = "eventId is required")
    private Long eventId;

    @NotBlank(message = "ticketType is required")
    private String ticketType;

    @NotNull(message = "totalQuantity is required")
    @Min(value = 1, message = "totalQuantity must be at least 1")
    private Integer totalQuantity;

    /** Price of one ticket. Bounded to what the DECIMAL(10, 2) column holds without rounding. */
    @NotNull(message = "price is required")
    @DecimalMin(value = "0.01", message = "price must be at least 0.01")
    @Digits(integer = 8, fraction = 2, message = "price must have at most 8 integer and 2 decimal digits")
    private BigDecimal price;
}
