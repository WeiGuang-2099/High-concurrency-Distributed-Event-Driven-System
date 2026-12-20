package com.auction.auction.service;

import java.math.BigDecimal;

/**
 * What Redis held for an auction at the instant it was closed: the answer to "who won".
 *
 * <p>Three cases, and callers must tell them apart:
 * <ul>
 *   <li>{@code found} and a bidder: that bidder won at {@code amount}.</li>
 *   <li>{@code found} and no bidder: the auction ran and nobody bid.</li>
 *   <li>not {@code found}: Redis had no state for the auction at all. That says nothing about
 *       whether anybody bid, so it must not be read as "no bids".</li>
 * </ul>
 *
 * @param found         whether Redis held the auction's bidding state
 * @param bidderId      the highest bidder, or null when nobody bid or nothing was found
 * @param amount        the highest amount (the starting price when nobody bid), or null when
 *                      nothing was found
 * @param bidTimeMillis when the highest bid was accepted, 0 when nobody bid or nothing was found
 */
public record ClosingSnapshot(boolean found, Long bidderId, BigDecimal amount, long bidTimeMillis) {

    public static ClosingSnapshot notFound() {
        return new ClosingSnapshot(false, null, null, 0L);
    }

    public boolean hasBidder() {
        return bidderId != null;
    }
}
