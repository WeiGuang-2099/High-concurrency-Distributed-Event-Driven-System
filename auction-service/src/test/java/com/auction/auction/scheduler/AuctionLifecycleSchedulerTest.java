package com.auction.auction.scheduler;

import com.auction.auction.domain.entity.Auction;
import com.auction.auction.domain.entity.Bid;
import com.auction.auction.repository.AuctionMapper;
import com.auction.auction.repository.BidMapper;
import com.auction.auction.service.AuctionCloser;
import com.auction.auction.service.ClosingSnapshot;
import com.auction.auction.service.RedisKeys;
import com.auction.common.event.auction.AuctionExpiredEvent;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.HashOperations;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.kafka.core.KafkaTemplate;

import java.math.BigDecimal;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * The decisions the scheduler makes around a snapshot. That the snapshot is right, and that
 * the scheduler really fires, is AuctionCloseIT's business; these are the branches that need
 * a fault, or an exact interleaving, to reach.
 */
@ExtendWith(MockitoExtension.class)
@DisplayName("AuctionLifecycleScheduler - opening and closing an auction")
class AuctionLifecycleSchedulerTest {

    private static final Long AUCTION_ID = 42L;

    @Mock private AuctionMapper auctionMapper;
    @Mock private BidMapper bidMapper;
    @Mock private StringRedisTemplate redis;
    @Mock private ValueOperations<String, String> valueOps;
    @Mock private HashOperations<String, Object, Object> hashOps;
    @Mock private AuctionCloser auctionCloser;
    @Mock private KafkaTemplate<String, Object> kafkaTemplate;

    private AuctionLifecycleScheduler scheduler;

    @BeforeEach
    void setUp() {
        scheduler = new AuctionLifecycleScheduler(
                auctionMapper, bidMapper, redis, auctionCloser, kafkaTemplate);
    }

    private static Auction auction(Long id) {
        Auction auction = new Auction();
        auction.setId(id);
        auction.setStartingPrice(new BigDecimal("100.00"));
        return auction;
    }

    private void ended(Auction... auctions) {
        when(auctionMapper.findReadyToExpire(anyString(), any())).thenReturn(List.of(auctions));
    }

    private static ClosingSnapshot wonBy(long bidderId, String amount) {
        return new ClosingSnapshot(true, bidderId, new BigDecimal(amount), 1700000000123L);
    }

    private static ClosingSnapshot nobodyBid() {
        return new ClosingSnapshot(true, null, new BigDecimal("100.00"), 0L);
    }

    private void bidTableHolds(long bidderId, String amount) {
        Bid row = new Bid();
        row.setUserId(bidderId);
        row.setAmount(new BigDecimal(amount));
        when(bidMapper.findHighestBid(AUCTION_ID)).thenReturn(row);
    }

    private void verifyClosedWithWinner(long bidderId, String amount) {
        verify(auctionMapper).markSettling(AUCTION_ID, bidderId, new BigDecimal(amount));
    }

    @Test
    @DisplayName("opening: the floor is written before the status, so no bid is accepted against a missing floor")
    void activation_writesTheFloorBeforeTheStatus() {
        when(auctionMapper.findReadyToActivate(anyString(), any())).thenReturn(List.of(auction(AUCTION_ID)));
        when(auctionMapper.markActive(AUCTION_ID)).thenReturn(1);
        when(redis.opsForValue()).thenReturn(valueOps);
        when(redis.opsForHash()).thenReturn(hashOps);

        scheduler.activatePending();

        InOrder order = inOrder(hashOps, valueOps);
        order.verify(hashOps).putAll(eq(RedisKeys.auctionHighest(AUCTION_ID)), anyMap());
        order.verify(valueOps).set(RedisKeys.auctionStatus(AUCTION_ID), "ACTIVE");
    }

    @Test
    @DisplayName("the snapshot names the winner when the bid table has no row yet")
    void snapshotDecides_bidTableEmpty() {
        ended(auction(AUCTION_ID));
        when(auctionCloser.close(AUCTION_ID)).thenReturn(wonBy(9L, "150.00"));

        scheduler.expireActive();

        verifyClosedWithWinner(9L, "150.00");
        // Nobody is told yet: there is no order at this point.
        verifyNoInteractions(kafkaTemplate);
    }

    @Test
    @DisplayName("a lower row in the bid table does not lower the answer")
    void snapshotDecides_bidTableBehind() {
        ended(auction(AUCTION_ID));
        when(auctionCloser.close(AUCTION_ID)).thenReturn(wonBy(9L, "150.00"));
        bidTableHolds(7L, "110.00");

        scheduler.expireActive();

        verifyClosedWithWinner(9L, "150.00");
    }

    @Test
    @DisplayName("a higher row in the bid table raises it: Redis was rebuilt from a table that was behind")
    void bidTableHoldsAHigherBid() {
        ended(auction(AUCTION_ID));
        when(auctionCloser.close(AUCTION_ID)).thenReturn(wonBy(7L, "110.00"));
        bidTableHolds(9L, "150.00");

        scheduler.expireActive();

        verifyClosedWithWinner(9L, "150.00");
        verify(auctionMapper, never()).markSettling(eq(AUCTION_ID), eq(7L), any());
    }

    @Test
    @DisplayName("a snapshot without a bidder and an empty bid table: the auction expires")
    void nobodyBidExpires() {
        ended(auction(AUCTION_ID));
        when(auctionCloser.close(AUCTION_ID)).thenReturn(nobodyBid());
        when(auctionMapper.markExpired(AUCTION_ID)).thenReturn(1);

        scheduler.expireActive();

        verify(auctionMapper, never()).markSettling(anyLong(), anyLong(), any());
        verify(kafkaTemplate).send(anyString(), eq("42"), any(AuctionExpiredEvent.class));
    }

    @Test
    @DisplayName("a snapshot without a bidder, but a bid on record: that bid wins, the auction does not expire")
    void noBidderInRedisButABidOnRecord() {
        ended(auction(AUCTION_ID));
        when(auctionCloser.close(AUCTION_ID)).thenReturn(nobodyBid());
        bidTableHolds(9L, "150.00");

        scheduler.expireActive();

        verify(auctionMapper, never()).markExpired(anyLong());
        verifyClosedWithWinner(9L, "150.00");
    }

    @Test
    @DisplayName("when Redis has no state, the bid table decides")
    void redisLostTheAuction_bidTableDecides() {
        ended(auction(AUCTION_ID));
        when(auctionCloser.close(AUCTION_ID)).thenReturn(ClosingSnapshot.notFound());
        bidTableHolds(9L, "150.00");

        scheduler.expireActive();

        verifyClosedWithWinner(9L, "150.00");
    }

    @Test
    @DisplayName("when Redis has no state and the bid table is empty, the auction expires")
    void redisLostTheAuction_noRows() {
        ended(auction(AUCTION_ID));
        when(auctionCloser.close(AUCTION_ID)).thenReturn(ClosingSnapshot.notFound());
        when(auctionMapper.markExpired(AUCTION_ID)).thenReturn(1);

        scheduler.expireActive();

        verify(auctionMapper).markExpired(AUCTION_ID);
    }

    @Test
    @DisplayName("an auction that cannot be closed is left ACTIVE in MySQL, and the next one is still closed")
    void oneFailureDoesNotStopTheOthers() {
        ended(auction(41L), auction(AUCTION_ID));
        when(auctionCloser.close(41L)).thenThrow(new IllegalStateException("Redis is down"));
        when(auctionCloser.close(AUCTION_ID)).thenReturn(wonBy(9L, "150.00"));

        scheduler.expireActive();

        // Nothing was decided for 41: no result, no expiry, so the next poll finds it again.
        verify(auctionMapper, never()).markSettling(eq(41L), anyLong(), any());
        verify(auctionMapper, never()).markExpired(41L);
        verifyClosedWithWinner(9L, "150.00");
    }

    /**
     * A lot whose whole time passed while the service was down is due to open and to close at
     * once. The close must wait until the opening is through with both stores, or the opening
     * writes ACTIVE over the CLOSED it finds in Redis, for good.
     */
    @Test
    @DisplayName("a lot is not closed while it is being opened")
    void closingWaitsForAnOpeningInProgress() throws Exception {
        CountDownLatch opening = new CountDownLatch(1);
        CountDownLatch goOn = new CountDownLatch(1);
        when(auctionMapper.findReadyToActivate(anyString(), any())).thenAnswer(invocation -> {
            opening.countDown();
            goOn.await(10, TimeUnit.SECONDS);
            return List.of();
        });
        when(auctionMapper.findReadyToExpire(anyString(), any())).thenReturn(List.of());
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Future<?> open = pool.submit(scheduler::activatePending);
            assertThat(opening.await(10, TimeUnit.SECONDS)).isTrue();
            Future<?> close = pool.submit(scheduler::expireActive);

            assertThatThrownBy(() -> close.get(300, TimeUnit.MILLISECONDS)).isInstanceOf(TimeoutException.class);
            verify(auctionMapper, never()).findReadyToExpire(anyString(), any());

            goOn.countDown();
            open.get(10, TimeUnit.SECONDS);
            close.get(10, TimeUnit.SECONDS);
            verify(auctionMapper).findReadyToExpire(anyString(), any());
        } finally {
            goOn.countDown();
            pool.shutdownNow();
        }
    }
}
