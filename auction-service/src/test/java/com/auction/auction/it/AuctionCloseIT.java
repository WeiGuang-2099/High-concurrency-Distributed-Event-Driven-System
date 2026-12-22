package com.auction.auction.it;

import com.auction.auction.domain.entity.Auction;
import com.auction.auction.domain.entity.Bid;
import com.auction.auction.domain.enums.AuctionStatus;
import com.auction.auction.service.RedisKeys;
import com.fasterxml.jackson.databind.JsonNode;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Who wins when an auction closes, on the whole service with its scheduler running.
 *
 * <p>A bid is accepted in Redis and answered with 201 at once. Its row reaches the MySQL bid
 * table later, by way of the outbox stream, the relay, Kafka and a consumer. So at the moment
 * an auction closes MySQL may not have heard of the highest bid yet, and a close that asks
 * MySQL who won will hand the lot to an earlier, lower bidder, or declare that nobody bid.
 *
 * <p>To hold the bid table back deterministically a test stops the consumer that fills it,
 * which is what consumer lag looks like from outside.
 */
class AuctionCloseIT extends AbstractAuctionServiceIT {

    private static final String PERSISTOR_GROUP = "auction-service-bid-persistor";

    @Autowired private KafkaListenerEndpointRegistry listeners;

    @AfterEach
    void letTheBidTableCatchUpAgain() {
        MessageListenerContainer persistor = persistor();
        if (!persistor.isRunning()) {
            persistor.start();
        }
    }

    /** The headline case: every bid was accepted, and MySQL has heard of none of them. */
    @Test
    void acceptedBidsThatMySqlHasNotSeenYet_stillDecideTheWinner() throws Exception {
        long auctionId = openAuction("Lot the bid table is behind on", "100.00");
        holdTheBidTableBack();

        assertThat(bid(auctionId, 7L, "110.00")).isEqualTo(201);
        assertThat(bid(auctionId, 8L, "120.00")).isEqualTo(201);
        assertThat(bid(auctionId, 9L, "150.00")).isEqualTo(201);

        endNow(auctionId);
        Auction closed = awaitClosed(auctionId);

        assertThat(closed.getStatus()).as("three accepted bids: this is not an auction nobody bid on")
                .isEqualTo(AuctionStatus.SETTLED);
        assertThat(closed.getWinnerId()).isEqualTo(9L);
        assertThat(closed.getCurrentHighestBid()).isEqualByComparingTo("150.00");
        assertThat(closed.getCurrentHighestBidderId()).isEqualTo(9L);
        assertThat(bidRows(auctionId)).as("the winner was decided without the bid table").isEmpty();

        JsonNode order = onlyRequestFor(ORDER_URL, auctionId);
        assertThat(order.get("winnerId").asLong()).isEqualTo(9L);
        assertThat(order.get("amount").decimalValue()).isEqualByComparingTo("150.00");
        assertThat(onlyRequestFor(RESERVE_URL, auctionId).get("winnerId").asLong()).isEqualTo(9L);

        // The rows still arrive, and they agree with what was decided.
        persistor().start();
        await().atMost(Duration.ofSeconds(60)).untilAsserted(() ->
                assertThat(bidRows(auctionId)).hasSize(3));
        Auction afterwards = auctionMapper.selectById(auctionId);
        assertThat(afterwards.getStatus()).isEqualTo(AuctionStatus.SETTLED);
        assertThat(afterwards.getWinnerId()).isEqualTo(9L);
        assertThat(afterwards.getCurrentHighestBid()).isEqualByComparingTo("150.00");
    }

    /** The quieter failure: MySQL knows an earlier bid, and a higher one came in after it. */
    @Test
    void aHigherBidAcceptedAfterTheLastPersistedOne_wins() {
        long auctionId = openAuction("Lot with a late raise", "100.00");

        assertThat(bid(auctionId, 7L, "110.00")).isEqualTo(201);
        await().atMost(Duration.ofSeconds(60)).untilAsserted(() ->
                assertThat(bidRows(auctionId)).hasSize(1));

        holdTheBidTableBack();
        assertThat(bid(auctionId, 9L, "150.00")).isEqualTo(201);

        endNow(auctionId);
        Auction closed = awaitClosed(auctionId);

        assertThat(closed.getStatus()).isEqualTo(AuctionStatus.SETTLED);
        assertThat(closed.getWinnerId()).as("the bidder MySQL knew about was outbid before the close")
                .isEqualTo(9L);
        assertThat(closed.getCurrentHighestBid()).isEqualByComparingTo("150.00");
    }

    @Test
    void anAuctionNobodyBidOn_expires() {
        long auctionId = openAuction("Lot without a bidder", "100.00");

        endNow(auctionId);
        Auction closed = awaitClosed(auctionId);

        assertThat(closed.getStatus()).isEqualTo(AuctionStatus.EXPIRED);
        assertThat(closed.getWinnerId()).isNull();
        assertThat(requestsFor(RESERVE_URL, auctionId)).as("nothing to settle").isEmpty();
        assertThat(bid(auctionId, 7L, "110.00")).as("closed means closed").isEqualTo(400);
    }

    /**
     * Bidders keep raising until the service turns them away, and the auction ends on its own
     * clock in the middle of it. Whatever the last 201 was, that bid wins: there is no moment
     * between "accepted" and "closed" for a bid to fall into.
     */
    @Test
    void biddersRacingTheClose_theHighestAcceptedBidWins() throws Exception {
        long auctionId = openAuction("Lot closing mid-rush", "100.00", Duration.ofSeconds(6));

        final int bidders = 8;
        AtomicInteger nextCent = new AtomicInteger();
        Map<BigDecimal, Long> accepted = new ConcurrentHashMap<>();
        List<String> unexpected = new CopyOnWriteArrayList<>();
        AtomicInteger turnedAway = new AtomicInteger();
        ExecutorService pool = Executors.newFixedThreadPool(bidders);
        CountDownLatch done = new CountDownLatch(bidders);
        for (int i = 0; i < bidders; i++) {
            final long userId = 100L + i;
            pool.submit(() -> {
                try {
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
                    while (System.nanoTime() < deadline) {
                        BigDecimal amount = new BigDecimal("100.00")
                                .add(BigDecimal.valueOf(nextCent.incrementAndGet(), 2));
                        BidAnswer answer = bidAnswer(auctionId, userId, amount.toPlainString());
                        if (answer.status() == 201) {
                            accepted.put(amount, userId);
                        } else if (answer.status() == 400 && answer.body().contains("not active")) {
                            turnedAway.incrementAndGet();
                            return;
                        } else if (answer.status() != 400) {
                            unexpected.add(answer.status() + " " + answer.body());
                            return;
                        }
                        // Any other 400 is "bid too low": somebody else got in first, try again.
                        // The pause keeps the number of bid rows, and so the time MySQL needs
                        // to catch up below, from growing with the speed of the machine.
                        Thread.sleep(20);
                    }
                } catch (Exception e) {
                    // A bid whose answer never arrived may have been accepted all the same,
                    // and then this test no longer knows the highest accepted bid.
                    unexpected.add(e.toString());
                } finally {
                    done.countDown();
                }
            });
        }
        assertThat(done.await(90, TimeUnit.SECONDS)).as("every bidder stopped").isTrue();
        pool.shutdownNow();
        assertThat(unexpected).as("no answer other than 201 or 400, and no bid without an answer").isEmpty();
        assertThat(turnedAway.get()).as("every bidder was turned away by the close").isEqualTo(bidders);
        assertThat(accepted).as("the rush got bids in before the close").isNotEmpty();

        BigDecimal highestAccepted = accepted.keySet().stream().max(BigDecimal::compareTo).orElseThrow();
        Auction closed = awaitClosed(auctionId);

        assertThat(closed.getStatus()).isEqualTo(AuctionStatus.SETTLED);
        assertThat(closed.getCurrentHighestBid()).as("the last bid to get a 201 is the winning bid")
                .isEqualByComparingTo(highestAccepted);
        assertThat(closed.getWinnerId()).isEqualTo(accepted.get(highestAccepted));

        // And once MySQL has every accepted bid, the bid table says the same.
        await().atMost(Duration.ofSeconds(120)).pollInterval(Duration.ofMillis(500)).untilAsserted(() ->
                assertThat(bidRowCount(auctionId)).isEqualTo(accepted.size()));
        BigDecimal highestRow = bidRows(auctionId).stream()
                .map(Bid::getAmount).max(BigDecimal::compareTo).orElseThrow();
        assertThat(highestRow).isEqualByComparingTo(closed.getCurrentHighestBid());
    }

    /**
     * The service can die between closing the auction in Redis and writing the result to
     * MySQL. The next attempt finds Redis already closed and MySQL still ACTIVE, and has to
     * come to the same answer the first one would have.
     */
    @Test
    void aCloseThatWasInterruptedAfterRedis_isFinishedWithTheSameWinner() {
        long auctionId = openAuction("Lot whose close was interrupted", "100.00");
        holdTheBidTableBack();
        assertThat(bid(auctionId, 9L, "150.00")).isEqualTo(201);

        // What an interrupted first attempt leaves behind.
        redis.opsForValue().set(RedisKeys.auctionStatus(auctionId), "CLOSED");
        assertThat(bid(auctionId, 8L, "200.00")).as("no bid gets in after the close").isEqualTo(400);

        endNow(auctionId);
        Auction closed = awaitClosed(auctionId);

        assertThat(closed.getStatus()).isEqualTo(AuctionStatus.SETTLED);
        assertThat(closed.getWinnerId()).isEqualTo(9L);
        assertThat(closed.getCurrentHighestBid()).isEqualByComparingTo("150.00");
    }

    /**
     * Redis is not the durable record. If it has lost an auction's state by the time the
     * auction ends, the bid table is the best account left, and it is used rather than
     * declaring that nobody bid.
     */
    @Test
    void whenRedisHasLostTheAuction_theBidTableDecides() {
        long auctionId = openAuction("Lot Redis forgot", "100.00");
        assertThat(bid(auctionId, 7L, "110.00")).isEqualTo(201);
        assertThat(bid(auctionId, 9L, "150.00")).isEqualTo(201);
        await().atMost(Duration.ofSeconds(60)).untilAsserted(() ->
                assertThat(bidRows(auctionId)).hasSize(2));

        redis.delete(List.of(RedisKeys.auctionStatus(auctionId), RedisKeys.auctionHighest(auctionId)));

        endNow(auctionId);
        Auction closed = awaitClosed(auctionId);

        assertThat(closed.getStatus()).isEqualTo(AuctionStatus.SETTLED);
        assertThat(closed.getWinnerId()).isEqualTo(9L);
        assertThat(closed.getCurrentHighestBid()).isEqualByComparingTo("150.00");
    }

    /**
     * The startup warmer rebuilds a lost highest-bid hash from the bid table, and the table
     * can be behind when it does. The hash is then lower than a bid that was accepted, and the
     * row for that bid lands afterwards. A bid on record is an accepted bid: it wins.
     */
    @Test
    void whenRedisWasRebuiltFromATableThatWasBehind_theBidOnRecordWins() {
        long auctionId = openAuction("Lot Redis half remembers", "100.00");
        assertThat(bid(auctionId, 7L, "110.00")).isEqualTo(201);
        assertThat(bid(auctionId, 9L, "150.00")).isEqualTo(201);
        await().atMost(Duration.ofSeconds(60)).untilAsserted(() ->
                assertThat(bidRows(auctionId)).hasSize(2));

        // What a rebuild that saw only the first row leaves in Redis.
        redis.opsForHash().putAll(RedisKeys.auctionHighest(auctionId),
                Map.of("bidder_id", "7", "amount", "110.00", "bid_time", "1700000000000"));

        endNow(auctionId);
        Auction closed = awaitClosed(auctionId);

        assertThat(closed.getStatus()).isEqualTo(AuctionStatus.SETTLED);
        assertThat(closed.getWinnerId()).isEqualTo(9L);
        assertThat(closed.getCurrentHighestBid()).isEqualByComparingTo("150.00");
    }

    /**
     * Redis would accept any number. An amount the MySQL columns cannot hold would be answered
     * 201, its row could never be written, and the close could never record it as the result.
     */
    @Test
    void aBidTheColumnsCannotHold_isRefusedAtTheDoor_andTheAuctionStillCloses() {
        long auctionId = openAuction("Lot with an impossible bid", "100.00");

        assertThat(bid(auctionId, 8L, "100000000.00")).as("one digit more than DECIMAL(10, 2)").isEqualTo(400);
        assertThat(bid(auctionId, 8L, "120.505")).as("three decimals").isEqualTo(400);
        assertThat(bid(auctionId, 7L, "110.00")).isEqualTo(201);

        endNow(auctionId);
        Auction closed = awaitClosed(auctionId);

        assertThat(closed.getStatus()).isEqualTo(AuctionStatus.SETTLED);
        assertThat(closed.getWinnerId()).isEqualTo(7L);
        assertThat(closed.getCurrentHighestBid()).isEqualByComparingTo("110.00");
    }

    /**
     * A settlement that fails must not reopen bidding. The winner is already on record, so a
     * bid accepted afterwards could never win, and would have been told 201 all the same.
     */
    @Test
    void whenSettlementFails_theAuctionStaysClosedToBids() {
        WIRE_MOCK.stubFor(post(urlEqualTo(RESERVE_URL)).willReturn(error(400, "Out of stock")));
        long auctionId = openAuction("Lot whose settlement fails", "100.00");
        assertThat(bid(auctionId, 9L, "150.00")).isEqualTo(201);

        endNow(auctionId);
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                assertThat(requestsFor(RESERVE_URL, auctionId)).isNotEmpty());

        await().during(Duration.ofSeconds(3)).atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertThat(redis.opsForValue().get(RedisKeys.auctionStatus(auctionId))).isEqualTo("CLOSED"));
        assertThat(bid(auctionId, 8L, "300.00")).isEqualTo(400);
        assertThat(auctionMapper.selectById(auctionId).getWinnerId()).isEqualTo(9L);
    }

    // ---- helpers ----

    private Auction awaitClosed(long auctionId) {
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                assertThat(auctionMapper.selectById(auctionId).getStatus())
                        .isIn(AuctionStatus.SETTLED, AuctionStatus.EXPIRED));
        return auctionMapper.selectById(auctionId);
    }

    private MessageListenerContainer persistor() {
        return listeners.getListenerContainers().stream()
                .filter(c -> PERSISTOR_GROUP.equals(c.getGroupId()))
                .findFirst()
                .orElseThrow(() -> new IllegalStateException("bid persistor listener not found"));
    }

    /** From here on accepted bids reach Kafka and stop there, as they do while the consumer lags. */
    private void holdTheBidTableBack() {
        persistor().stop();
    }
}
