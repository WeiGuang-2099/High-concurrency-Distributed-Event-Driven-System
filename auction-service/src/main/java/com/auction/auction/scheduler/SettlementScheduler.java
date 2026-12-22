package com.auction.auction.scheduler;

import com.auction.auction.domain.entity.Auction;
import com.auction.auction.repository.AuctionMapper;
import com.auction.auction.service.SettlementRefusedException;
import com.auction.auction.service.SettlementService;
import com.auction.common.event.KafkaTopics;
import com.auction.common.event.auction.AuctionSettledEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Finishes what the close of a lot began. A lot that closed with a winner is SETTLING until
 * the winner's ticket is reserved and the winner's order exists, and this keeps at it.
 *
 * <p>All an attempt needs is in the lot's row, and so is when the next one is due. A failed
 * attempt, or a service that dies in the middle of one, costs time and nothing else: the row
 * comes up again, here or on another instance, and the attempt is repeated from the start.
 * {@link SettlementService} says why that is safe.
 *
 * <p>Settling is kept apart from closing ({@link AuctionLifecycleScheduler}) because an attempt
 * waits for two other services, and a lot takes bids until it is closed. When one thread did
 * both, a settlement that hung kept every other lot open past its end.
 */
@Component
public class SettlementScheduler {

    private static final Logger log = LoggerFactory.getLogger(SettlementScheduler.class);

    /**
     * How long a lot is left to the instance that has claimed it. After that the instance is
     * taken for dead. An attempt is two calls, and application.yml gives up on each of them
     * within a few seconds, so one that is still running is not mistaken for that.
     */
    private static final int CLAIM_SECONDS = 30;

    private static final int LONGEST_WAIT_SECONDS = 60;

    /**
     * How long a lot has to be refused a ticket before that is final. "Out of stock" can still
     * change while a buyer holds a ticket without paying for it. Such a hold ends after 30
     * minutes (ticket-service), and the ticket is free again.
     */
    private static final int GIVE_UP_AFTER_MINUTES = 35;

    private final AuctionMapper auctionMapper;
    private final SettlementService settlementService;
    private final KafkaTemplate<String, Object> kafkaTemplate;

    public SettlementScheduler(AuctionMapper auctionMapper,
                               SettlementService settlementService,
                               KafkaTemplate<String, Object> kafkaTemplate) {
        this.auctionMapper = auctionMapper;
        this.settlementService = settlementService;
        this.kafkaTemplate = kafkaTemplate;
    }

    @Scheduled(fixedRateString = "${auction.scheduler.poll-interval-ms:1000}")
    public void settleDue() {
        for (Auction auction : auctionMapper.findDueForSettlement()) {
            try {
                settle(auction);
            } catch (Exception e) {
                // Not a failed attempt, those are dealt with below: the record of one could not
                // be written, or Kafka did not take its event.
                log.error("Auction {}: the outcome of a settlement attempt was not recorded or not announced. "
                                + "If its row is still SETTLING, the attempt is repeated once its claim has run out; "
                                + "if it is SETTLED, only its event is missing",
                        auction.getId(), e);
            }
        }
    }

    private void settle(Auction auction) {
        Long auctionId = auction.getId();
        if (auctionMapper.claimSettlement(auctionId, auction.getSettleAttempts(), CLAIM_SECONDS) == 0) {
            // Another instance has been faster.
            return;
        }
        int attempt = auction.getSettleAttempts() + 1;

        try {
            settlementService.settle(auctionId, auction.getWinnerId(),
                    auction.getCurrentHighestBid(), auction.getTicketTypeId());
        } catch (SettlementRefusedException e) {
            refused(auction, attempt, e);
            return;
        } catch (RuntimeException e) {
            failed(auction, attempt, e);
            return;
        }

        // Only the one that moves the row announces it. There can be two: if the claim ran out
        // during the calls, another instance has made them as well.
        if (auctionMapper.markSettled(auctionId) == 1) {
            kafkaTemplate.send(KafkaTopics.AUCTION_EVENTS, String.valueOf(auctionId), new AuctionSettledEvent(
                    auctionId, auction.getWinnerId(), auction.getCurrentHighestBid(), auction.getTicketTypeId()));
            log.info("Auction {} settled: winner={} amount={} attempts={}",
                    auctionId, auction.getWinnerId(), auction.getCurrentHighestBid(), attempt);
        }
    }

    /** No ticket is held for the winner. One may still turn up, up to a point. */
    private void refused(Auction auction, int attempt, SettlementRefusedException cause) {
        if (auctionMapper.failHopelessSettlement(auction.getId(), attempt, GIVE_UP_AFTER_MINUTES) == 1) {
            log.error("Auction {} cannot be settled and is now SETTLEMENT_FAILED: no ticket for winner {} "
                            + "at {} after {} attempts. Nothing goes on by itself from here (README, Failed settlements)",
                    auction.getId(), auction.getWinnerId(), auction.getCurrentHighestBid(), attempt, cause);
            return;
        }
        int wait = secondsUntilNextAttempt(attempt);
        auctionMapper.retryRefusedSettlement(auction.getId(), attempt, wait);
        log.warn("Auction {}: settlement attempt {} was refused, next one in {} s: {}",
                auction.getId(), attempt, wait, cause.getMessage());
    }

    /**
     * Something is down, slow or broken, and how far the attempt got is unknown. A ticket may
     * be held and an order may exist, so this is never given up.
     */
    private void failed(Auction auction, int attempt, RuntimeException cause) {
        int wait = secondsUntilNextAttempt(attempt);
        auctionMapper.retryFailedSettlement(auction.getId(), attempt, wait);
        if (wait < LONGEST_WAIT_SECONDS) {
            log.warn("Auction {}: settlement attempt {} failed, next one in {} s: {}",
                    auction.getId(), attempt, wait, cause.toString());
        } else {
            log.error("Auction {}: settlement attempt {} failed, next one in {} s",
                    auction.getId(), attempt, wait, cause);
        }
    }

    /** One second after the first attempt, then twice as long each time, up to a minute. */
    private static int secondsUntilNextAttempt(int attempt) {
        return attempt > 6 ? LONGEST_WAIT_SECONDS : 1 << (attempt - 1);
    }
}
