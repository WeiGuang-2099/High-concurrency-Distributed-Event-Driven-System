package com.auction.auction.domain.enums;

import com.baomidou.mybatisplus.annotation.EnumValue;

public enum AuctionStatus {

    PENDING("PENDING"),
    ACTIVE("ACTIVE"),
    /** Closed with a winner. The winner's ticket and order are being arranged. */
    SETTLING("SETTLING"),
    /** The winner's order exists. */
    SETTLED("SETTLED"),
    /** Closed with a winner, and there was no ticket for them. Left for a person to look at. */
    SETTLEMENT_FAILED("SETTLEMENT_FAILED"),
    /** Closed without a bid. */
    EXPIRED("EXPIRED");

    @EnumValue
    private final String value;

    AuctionStatus(String value) {
        this.value = value;
    }

    public String getValue() {
        return value;
    }
}
