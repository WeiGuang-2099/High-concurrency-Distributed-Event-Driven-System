package com.auction.auction.controller.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.time.Instant;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class BidHistoryItem {

    private Long bidderId;
    private String bidderUsername;
    private BigDecimal amount;
    /**
     * An instant, serialized with its zone ("...Z"). A zone-less value here was UTC wall-clock
     * time that every browser then read as its own local time.
     */
    private Instant bidTime;
}
