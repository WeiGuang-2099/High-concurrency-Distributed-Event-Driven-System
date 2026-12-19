package com.auction.auction.controller.dto;

import com.auction.auction.domain.entity.Auction;
import com.auction.auction.domain.enums.AuctionStatus;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.TimeZone;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayName("AuctionResponse - 剩余时间")
class AuctionResponseTest {

    private TimeZone original;

    @BeforeEach
    void runInAZoneThatIsNotUtc() {
        // The bug this guards against is invisible on a UTC machine (which CI is): the end
        // time was read as UTC whatever zone the service ran in. Any zone with a fixed, non-zero
        // offset and no daylight saving will do.
        original = TimeZone.getDefault();
        TimeZone.setDefault(TimeZone.getTimeZone("Asia/Kolkata"));
    }

    @AfterEach
    void restoreZone() {
        TimeZone.setDefault(original);
    }

    @Test
    @DisplayName("90 秒后结束的拍卖 - 剩余时间约为 90 秒，而不是差出一个时区偏移")
    void remainingSeconds_isMeasuredInTheZoneTheServiceRunsIn() {
        AuctionResponse response = AuctionResponse.fromEntity(auctionEndingAt(LocalDateTime.now().plusSeconds(90)));

        assertThat(response.getRemainingSeconds()).isBetween(85L, 90L);
    }

    @Test
    @DisplayName("已经结束的拍卖 - 剩余时间为 0")
    void remainingSeconds_isZeroOnceTheAuctionHasEnded() {
        AuctionResponse response = AuctionResponse.fromEntity(auctionEndingAt(LocalDateTime.now().minusSeconds(30)));

        assertThat(response.getRemainingSeconds()).isZero();
    }

    private static Auction auctionEndingAt(LocalDateTime endTime) {
        Auction auction = new Auction();
        auction.setId(1L);
        auction.setEventName("Test");
        auction.setStartingPrice(new BigDecimal("100.00"));
        auction.setStatus(AuctionStatus.ACTIVE);
        auction.setStartTime(endTime.minusMinutes(10));
        auction.setEndTime(endTime);
        return auction;
    }
}
