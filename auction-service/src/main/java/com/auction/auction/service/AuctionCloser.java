package com.auction.auction.service;

import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.util.List;

/**
 * Closes an auction to bids and reports who was ahead, in one atomic step
 * (close_auction.lua).
 *
 * <p>This is the only place the winner of a closing auction is read from. The bid table in
 * MySQL is filled after the fact, so asking it at the close can miss bids that were already
 * answered with 201. Redis is where a bid is accepted, and the script that closes the auction
 * runs in the same single-threaded queue as the script that accepts bids, so its answer has
 * every accepted bid in it and no later one.
 *
 * <p>Calling it again for the same auction returns the same snapshot.
 */
@Component
public class AuctionCloser {

    private final StringRedisTemplate redis;
    @SuppressWarnings("rawtypes")
    private final DefaultRedisScript<List> closeAuctionScript;

    public AuctionCloser(StringRedisTemplate redis,
                         @SuppressWarnings("rawtypes") DefaultRedisScript<List> closeAuctionScript) {
        this.redis = redis;
        this.closeAuctionScript = closeAuctionScript;
    }

    /**
     * @throws IllegalStateException if Redis answers with something that is not a snapshot.
     *                               The auction is closed in Redis by then; the caller should
     *                               leave MySQL alone and try again.
     */
    @SuppressWarnings("unchecked")
    public ClosingSnapshot close(Long auctionId) {
        List<Object> result = (List<Object>) redis.execute(
                closeAuctionScript,
                List.of(RedisKeys.auctionStatus(auctionId), RedisKeys.auctionHighest(auctionId)));

        if (result == null || result.size() < 4) {
            throw new IllegalStateException("close_auction.lua returned no snapshot for auction " + auctionId);
        }
        if (((Number) result.get(0)).longValue() != 1L) {
            return ClosingSnapshot.notFound();
        }

        String bidder = (String) result.get(1);
        String amount = (String) result.get(2);
        String bidTime = (String) result.get(3);
        try {
            return new ClosingSnapshot(
                    true,
                    bidder.isEmpty() ? null : Long.valueOf(bidder),
                    new BigDecimal(amount),
                    bidTime.isEmpty() ? 0L : Long.parseLong(bidTime));
        } catch (NumberFormatException e) {
            // A hash that exists but cannot be read is not "nobody bid". Refuse to guess.
            throw new IllegalStateException("Unreadable closing snapshot for auction " + auctionId
                    + ": bidder_id='" + bidder + "', amount='" + amount + "', bid_time='" + bidTime + "'", e);
        }
    }
}
