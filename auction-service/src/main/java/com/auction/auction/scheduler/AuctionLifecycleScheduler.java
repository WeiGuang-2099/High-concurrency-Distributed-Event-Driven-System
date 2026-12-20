package com.auction.auction.scheduler;

import com.auction.auction.domain.entity.Auction;
import com.auction.auction.domain.entity.Bid;
import com.auction.auction.domain.enums.AuctionStatus;
import com.auction.auction.repository.AuctionMapper;
import com.auction.auction.repository.BidMapper;
import com.auction.auction.service.AuctionCloser;
import com.auction.auction.service.ClosingSnapshot;
import com.auction.auction.service.RedisKeys;
import com.auction.auction.service.SettlementService;
import com.auction.common.event.KafkaTopics;
import com.auction.common.event.auction.AuctionActivatedEvent;
import com.auction.common.event.auction.AuctionExpiredEvent;
import com.auction.common.event.auction.AuctionSettledEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

@Component
public class AuctionLifecycleScheduler {

    private static final Logger log = LoggerFactory.getLogger(AuctionLifecycleScheduler.class);

    private final AuctionMapper auctionMapper;
    private final BidMapper bidMapper;
    private final StringRedisTemplate redis;
    private final AuctionCloser auctionCloser;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final SettlementService settlementService;

    public AuctionLifecycleScheduler(AuctionMapper auctionMapper,
                                     BidMapper bidMapper,
                                     StringRedisTemplate redis,
                                     AuctionCloser auctionCloser,
                                     KafkaTemplate<String, Object> kafkaTemplate,
                                     SettlementService settlementService) {
        this.auctionMapper = auctionMapper;
        this.bidMapper = bidMapper;
        this.redis = redis;
        this.auctionCloser = auctionCloser;
        this.kafkaTemplate = kafkaTemplate;
        this.settlementService = settlementService;
    }

    @Scheduled(fixedRateString = "${auction.scheduler.poll-interval-ms:1000}")
    public void activatePending() {
        List<Auction> readyToActivate = auctionMapper.findReadyToActivate(
                AuctionStatus.PENDING.getValue(), LocalDateTime.now());

        for (Auction auction : readyToActivate) {
            int rows = auctionMapper.markActive(auction.getId());
            if (rows == 0) {
                // Another scheduler instance won the race; skip.
                continue;
            }

            // The floor first, the status second. Bids are accepted from the moment the status
            // says ACTIVE, and place_bid.lua takes a missing floor as zero: with the two the
            // other way round, a bid that landed in between was accepted, answered 201, and
            // then overwritten by the write of the floor.
            Map<String, String> highest = new HashMap<>();
            highest.put("bidder_id", "");
            highest.put("amount", auction.getStartingPrice().toPlainString());
            highest.put("bid_time", "0");
            redis.opsForHash().putAll(RedisKeys.auctionHighest(auction.getId()), highest);
            redis.opsForValue().set(RedisKeys.auctionStatus(auction.getId()), "ACTIVE");

            AuctionActivatedEvent evt = new AuctionActivatedEvent(
                    auction.getId(), auction.getStartingPrice());
            publish(auction.getId(), evt);

            log.info("Auction {} activated", auction.getId());
        }
    }

    @Scheduled(fixedRateString = "${auction.scheduler.poll-interval-ms:1000}")
    public void expireActive() {
        List<Auction> readyToExpire = auctionMapper.findReadyToExpire(
                AuctionStatus.ACTIVE.getValue(), LocalDateTime.now());

        for (Auction auction : readyToExpire) {
            try {
                close(auction);
            } catch (Exception e) {
                // One auction that cannot be closed must not hold up the others in this
                // poll. While its row is still ACTIVE the next poll tries it again, and
                // closing in Redis twice gives the same answer.
                log.error("Closing auction {} failed. If its row is still ACTIVE the next poll closes it "
                        + "again; if the result was already written, only its event is missing",
                        auction.getId(), e);
            }
        }
    }

    private void close(Auction auction) {
        Long auctionId = auction.getId();
        Winner winner = closeAndFindWinner(auctionId);

        if (winner == null) {
            if (auctionMapper.markExpired(auctionId) == 0) {
                return;
            }
            publish(auctionId, new AuctionExpiredEvent(auctionId, "no_bids"));
            log.info("Auction {} expired with no bids", auctionId);
            return;
        }

        if (auctionMapper.markSettled(auctionId, winner.bidderId(), winner.amount()) == 0) {
            // Another instance recorded the result first.
            return;
        }
        try {
            settlementService.settle(auctionId, winner.bidderId(), winner.amount(), auction.getTicketTypeId());
        } catch (Exception e) {
            // Bidding stays closed. The winner is on record, so a bid accepted from here on
            // could never win and would still have been told 201. What is missing is the
            // retry: the auction is left SETTLED with no order (README, Known Gaps).
            log.error("Settlement saga failed for auction={}, winner={}, amount={}; "
                            + "no order was created and nothing retries it",
                    auctionId, winner.bidderId(), winner.amount(), e);
            return;
        }
        publish(auctionId, new AuctionSettledEvent(
                auctionId, winner.bidderId(), winner.amount(), auction.getTicketTypeId()));
        log.info("Auction {} settled: winner={} amount={}", auctionId, winner.bidderId(), winner.amount());
    }

    /**
     * Stops bidding and returns the highest accepted bid, or null if nobody bid.
     *
     * <p>Redis answers, in the same atomic step that closes the auction: that snapshot holds
     * every accepted bid, however far the bid table is behind.
     *
     * <p>The bid table is then allowed to raise the answer, never to lower it. A row exists
     * only for a bid that was accepted, so the table can be late but not wrong. In normal
     * running it never holds more than Redis does. It does when Redis lost the auction's
     * state, or had it rebuilt at startup from a table that was itself behind: then the row
     * is an accepted bid that Redis no longer knows about, and it wins.
     */
    private Winner closeAndFindWinner(Long auctionId) {
        ClosingSnapshot snapshot = auctionCloser.close(auctionId);
        Winner inRedis = snapshot.hasBidder() ? new Winner(snapshot.bidderId(), snapshot.amount()) : null;

        Bid row = bidMapper.findHighestBid(auctionId);
        Winner inTable = row == null ? null : new Winner(row.getUserId(), row.getAmount());

        if (!snapshot.found()) {
            log.error("Redis holds no bidding state for auction {} at its close; deciding the winner from "
                    + "the bid table, which misses any bid accepted but not persisted before the state was lost",
                    auctionId);
            return inTable;
        }
        if (inTable != null && (inRedis == null || inTable.amount().compareTo(inRedis.amount()) > 0)) {
            log.error("The bid table holds a higher accepted bid for auction {} ({} by bidder {}) than Redis "
                            + "did at the close ({}): Redis lost this auction's state at some point. "
                            + "The bid on record wins",
                    auctionId, inTable.amount(), inTable.bidderId(),
                    inRedis == null ? "no bidder" : inRedis.amount() + " by bidder " + inRedis.bidderId());
            return inTable;
        }
        return inRedis;
    }

    private record Winner(Long bidderId, BigDecimal amount) {
    }

    private void publish(Long auctionId, Object event) {
        kafkaTemplate.send(KafkaTopics.AUCTION_EVENTS, String.valueOf(auctionId), event);
    }
}
