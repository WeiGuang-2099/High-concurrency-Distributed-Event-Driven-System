package com.auction.auction.controller.dto;

import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Digits;
import jakarta.validation.constraints.NotNull;
import lombok.Data;

import java.math.BigDecimal;

@Data
public class PlaceBidRequest {

    /**
     * Bounded to what the DECIMAL(10, 2) columns hold without rounding. Redis accepts a bid
     * before MySQL sees it, so an amount the columns cannot store would be answered 201 and
     * then fail to be recorded: the bid row never lands and the auction cannot be settled.
     */
    @NotNull
    @DecimalMin(value = "0.01", message = "amount must be > 0")
    @Digits(integer = 8, fraction = 2, message = "amount must have at most 8 integer and 2 decimal digits")
    private BigDecimal amount;
}
