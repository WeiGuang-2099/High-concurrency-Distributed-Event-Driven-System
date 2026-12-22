package com.auction.auction.it;

import com.auction.auction.domain.entity.Auction;
import com.auction.common.event.KafkaTopics;
import com.auction.common.event.auction.BidPlacedEvent;
import com.fasterxml.jackson.databind.JsonNode;
import com.github.tomakehurst.wiremock.client.ResponseDefinitionBuilder;
import com.github.tomakehurst.wiremock.client.ScenarioMappingBuilder;
import com.github.tomakehurst.wiremock.http.Fault;
import com.github.tomakehurst.wiremock.stubbing.Scenario;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.testcontainers.DockerClientFactory;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.equalTo;
import static com.github.tomakehurst.wiremock.client.WireMock.matchingJsonPath;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.postRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.params.provider.Arguments.arguments;

/**
 * What becomes of a lot that closed with a winner when something goes wrong on the way to the
 * winner's order, on the whole service with its schedulers running.
 *
 * <p>Two calls to other services stand between the hammer and the order, and either can fail.
 * A test decides what ticket-service and order-service answer about its own lot, lets the lot
 * end, and waits. Nothing in here calls the settlement.
 */
class SettlementRecoveryIT extends AbstractAuctionServiceIT {

    private static final long WINNER = 9L;
    private static final String WINNING_BID = "150.00";

    /** What a participant answers when it cannot be reached or is not ready yet. */
    private static final ResponseDefinitionBuilder UNAVAILABLE = error(503, "Service is initializing, please retry");
    private static final ResponseDefinitionBuilder OUT_OF_STOCK = error(400, "Out of stock");
    private static final ResponseDefinitionBuilder ORDER_CREATED = ok("{\"id\":7}");

    private static final AtomicInteger SCRIPTS = new AtomicInteger();

    @Autowired private JdbcTemplate jdbc;
    @Autowired private KafkaTemplate<String, Object> kafka;

    static Stream<Arguments> waysTheOrderCallCanFail() {
        return Stream.of(
                arguments("order-service is down", UNAVAILABLE),
                // It commits the order first and can still fail afterwards, when it schedules the
                // order's timeout. Then the order exists, whatever the answer says.
                arguments("order-service answers 500", error(500, "Internal server error")),
                arguments("the connection is lost", aResponse().withFault(Fault.CONNECTION_RESET_BY_PEER)));
    }

    /**
     * The winner's ticket is held while the order is being retried. Giving it back on a failure
     * is what loses it: the order may exist already, and the ticket may be gone before the next
     * attempt.
     */
    @ParameterizedTest(name = "{0}")
    @MethodSource("waysTheOrderCallCanFail")
    void whenTheOrderCannotBeCreatedAtFirst_theTicketIsKeptAndTheOrderIsMadeLater(
            String what, ResponseDefinitionBuilder failure) {
        long lot = openLotWithAWinner("Lot, " + what);
        script(ORDER_URL, lot, failure);

        endNow(lot);

        await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                assertThat(requestsFor(ORDER_URL, lot)).isNotEmpty());
        assertThat(statusOf(lot)).as("not SETTLED while there is no order").isEqualTo("SETTLING");
        assertThat(settledEvents(lot)).as("nobody is told about an order that does not exist").isEmpty();

        script(ORDER_URL, lot, ORDER_CREATED);
        awaitStatus(lot, "SETTLED", Duration.ofSeconds(30));
        assertThat(requestsFor(ORDER_URL, lot)).hasSizeGreaterThanOrEqualTo(2).allSatisfy(order -> {
            assertThat(order.get("winnerId").asLong()).isEqualTo(WINNER);
            assertThat(order.get("amount").decimalValue()).isEqualByComparingTo(WINNING_BID);
        });
        assertThat(releasesOf(lot)).as("the winner's ticket was never offered to anybody else").isEmpty();
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertThat(settledEvents(lot)).singleElement().satisfies(event -> {
                    assertThat(event.get("winnerId").asLong()).isEqualTo(WINNER);
                    assertThat(event.get("finalAmount").decimalValue()).isEqualByComparingTo(WINNING_BID);
                }));
    }

    @Test
    void whenTicketServiceIsDownAtTheClose_theLotSettlesOnceItIsBack() {
        long lot = openLotWithAWinner("Lot, ticket-service is down");
        script(RESERVE_URL, lot, UNAVAILABLE, UNAVAILABLE, reserved(lot));

        endNow(lot);

        awaitStatus(lot, "SETTLED", Duration.ofSeconds(30));
        assertThat(requestsFor(RESERVE_URL, lot)).hasSize(3).allSatisfy(reserve -> {
            assertThat(reserve.get("ticketTypeId").asLong()).isEqualTo(TICKET_TYPE_ID);
            assertThat(reserve.get("winnerId").asLong()).isEqualTo(WINNER);
            assertThat(reserve.get("quantity").asInt()).isEqualTo(1);
        });
        onlyRequestFor(ORDER_URL, lot);
    }

    /** Sold out at the close is not the last word: a buyer's hold on the ticket can still lapse. */
    @Test
    void whenTheTicketFreesUpLater_theLotSettles() {
        long lot = openLotWithAWinner("Lot, the ticket is on hold for somebody else");
        script(RESERVE_URL, lot, OUT_OF_STOCK, OUT_OF_STOCK, reserved(lot));

        endNow(lot);

        await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                assertThat(requestsFor(RESERVE_URL, lot)).isNotEmpty());
        assertThat(statusOf(lot)).isEqualTo("SETTLING");
        assertThat(requestsFor(ORDER_URL, lot)).as("no order without a ticket").isEmpty();

        awaitStatus(lot, "SETTLED", Duration.ofSeconds(30));
        onlyRequestFor(ORDER_URL, lot);
    }

    /**
     * A refusal that has lasted longer than any hold on a ticket can is final. The lot then says
     * so and is left alone, and once somebody has seen to the ticket it can be put back.
     */
    @Test
    void whenThereIsNoTicketToBeHad_theLotEndsAsFailed_andCanBePutBackByHand() {
        long lot = openLotWithAWinner("Lot, the ticket was sold");
        script(RESERVE_URL, lot, OUT_OF_STOCK);

        endNow(lot);
        await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                assertThat(requestsFor(RESERVE_URL, lot)).hasSizeGreaterThanOrEqualTo(2));
        assertThat(statusOf(lot)).isEqualTo("SETTLING");

        // 34 minutes are not enough, and one more refusal does not start them again.
        refusedForAnother(lot, 34);
        int soFar = requestsFor(RESERVE_URL, lot).size();
        await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                assertThat(requestsFor(RESERVE_URL, lot)).hasSizeGreaterThan(soFar));
        assertThat(statusOf(lot)).isEqualTo("SETTLING");
        refusedForAnother(lot, 2);
        awaitStatus(lot, "SETTLEMENT_FAILED", Duration.ofSeconds(20));

        int asked = requestsFor(RESERVE_URL, lot).size();
        await().during(Duration.ofSeconds(3)).atMost(Duration.ofSeconds(6)).untilAsserted(() ->
                assertThat(requestsFor(RESERVE_URL, lot)).as("nobody is asked again").hasSize(asked));
        assertThat(requestsFor(ORDER_URL, lot)).isEmpty();
        assertThat(settledEvents(lot)).isEmpty();
        assertThat(bid(lot, 8L, "300.00")).as("failed or not, the lot is closed").isEqualTo(400);

        // Somebody found the winner a ticket of another type, and put the lot back with the
        // statement in the README.
        long anotherType = TICKET_TYPE_ID + 1;
        script(RESERVE_URL, lot, reserved(lot));
        jdbc.update("UPDATE auction SET status = 'SETTLING', ticket_type_id = ? "
                + "WHERE id = ? AND status = 'SETTLEMENT_FAILED'", anotherType, lot);

        awaitStatus(lot, "SETTLED", Duration.ofSeconds(20));
        assertThat(requestsFor(RESERVE_URL, lot)).as("the winner got that ticket")
                .anySatisfy(reserve -> assertThat(reserve.get("ticketTypeId").asLong()).isEqualTo(anotherType));
        assertThat(onlyRequestFor(ORDER_URL, lot).get("winnerId").asLong()).isEqualTo(WINNER);
    }

    /**
     * Only an unbroken run of refusals counts. While ticket-service is away no hold can lapse,
     * so the first refusal after an outage says nothing about the time before it.
     */
    @Test
    void anOutageInBetween_startsTheRefusalPeriodAgain() {
        long lot = lotRefusedForLongerThanAnyHold("Lot, refused, then an outage, then refused");
        int before = requestsFor(RESERVE_URL, lot).size();
        script(RESERVE_URL, lot, UNAVAILABLE, OUT_OF_STOCK);

        dueSince(lot, 0);

        awaitRefusalThatIsTakenForTheFirst(lot, before + 2);
    }

    /**
     * Nor does time count in which nobody asked, because auction-service was away itself. A
     * buyer can have taken the ticket in the meantime, and may still not pay for it.
     */
    @Test
    void timeInWhichNobodyAsked_isNotPartOfTheRefusalPeriod() {
        long lot = lotRefusedForLongerThanAnyHold("Lot, refused, then left alone, then refused");
        int before = requestsFor(RESERVE_URL, lot).size();

        // What the service finds when it has been down for the last ten minutes.
        dueSince(lot, 10);

        awaitRefusalThatIsTakenForTheFirst(lot, before + 1);
    }

    /** Lots like this can be left over from before a ticket type was required. */
    @Test
    void aLotWithoutATicketType_endsAsFailedWithoutAskingAnyone() {
        long lot = openAuction("Lot with nothing to hand over", "100.00", Duration.ofHours(1), null);
        assertThat(bid(lot, WINNER, WINNING_BID)).isEqualTo(201);

        endNow(lot);

        awaitStatus(lot, "SETTLEMENT_FAILED", Duration.ofSeconds(20));
        assertThat(requestsFor(RESERVE_URL, lot)).isEmpty();
        assertThat(requestsFor(ORDER_URL, lot)).isEmpty();
    }

    /**
     * What a service that died in the middle of a settlement leaves behind: a row that says
     * SETTLING, claimed by nobody who still exists. It is left alone until the claim has run
     * out, since from outside a dead owner looks like a slow one, and then finished.
     */
    @Test
    void aSettlementInterruptedByACrash_isFinishedWhenItsClaimRunsOut() {
        long lot = lotClaimedByAnotherInstance("Lot whose settlement was interrupted", 4);

        await().during(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(3)).untilAsserted(() ->
                assertThat(requestsFor(RESERVE_URL, lot)).as("the claim still stands").isEmpty());

        awaitStatus(lot, "SETTLED", Duration.ofSeconds(20));
        JsonNode order = onlyRequestFor(ORDER_URL, lot);
        assertThat(order.get("winnerId").asLong()).isEqualTo(WINNER);
        assertThat(order.get("amount").decimalValue()).isEqualByComparingTo(WINNING_BID);
    }

    /**
     * Two instances find the same lot, and the one that has it is slow: by the time it has a
     * result, its claim has run out and the other one is at work. It may not say then that the
     * attempt failed, or it would put off, or give up, one that is still running.
     */
    @Test
    void onlyOneInstanceOwnsAnAttempt_andAnOldOwnerCannotReportAFailure() {
        // Claimed for an hour, to keep the scheduler of this test's own service away from it.
        long lot = lotClaimedByAnotherInstance("Lot claimed twice", 3600);
        jdbc.update("UPDATE auction SET settle_refused_since = UTC_TIMESTAMP(3) - INTERVAL 1 DAY "
                + "WHERE id = ?", lot);
        int first = auctionMapper.selectById(lot).getSettleAttempts();

        assertThat(auctionMapper.claimSettlement(lot, first, 3600)).as("it is taken over").isEqualTo(1);
        assertThat(auctionMapper.claimSettlement(lot, first, 3600)).as("a third instance is too late").isZero();

        assertThat(auctionMapper.retryFailedSettlement(lot, first, 0)).isZero();
        assertThat(auctionMapper.retryRefusedSettlement(lot, first, 0)).isZero();
        assertThat(auctionMapper.failHopelessSettlement(lot, first, 35)).isZero();
        assertThat(auctionMapper.findDueForSettlement()).as("it is left to its new owner")
                .extracting(Auction::getId).doesNotContain(lot);

        // That the order exists is true whoever found out, and it is said once.
        assertThat(auctionMapper.markSettled(lot)).isEqualTo(1);
        assertThat(auctionMapper.markSettled(lot)).as("announced already").isZero();
    }

    /**
     * Bids are taken until a lot is closed, whatever its end time says. If closing waited for
     * somebody else's settlement, a ticket-service that hangs would keep lots open past their end.
     */
    @Test
    void aSettlementThatHangs_doesNotKeepOtherLotsOpen() {
        long hanging = openLotWithAWinner("Lot whose settlement hangs");
        long other = openLotWithAWinner("Lot that ends while it does");
        // Longer than the client waits, so the call is given up and made again.
        script(RESERVE_URL, hanging, reserved(hanging).withFixedDelay(12_000), reserved(hanging));

        endNow(hanging);
        await().atMost(Duration.ofSeconds(20)).pollInterval(Duration.ofMillis(50)).untilAsserted(() ->
                assertThat(statusOf(hanging)).isNotEqualTo("ACTIVE"));
        Instant ended = Instant.now();
        endNow(other);

        await().atMost(Duration.ofSeconds(20)).pollInterval(Duration.ofMillis(50)).untilAsserted(() ->
                assertThat(statusOf(other)).isNotEqualTo("ACTIVE"));
        assertThat(Duration.between(ended, Instant.now())).as("closed within a poll interval or two")
                .isLessThan(Duration.ofSeconds(4));
        assertThat(bid(other, 8L, "300.00")).isEqualTo(400);

        awaitStatus(hanging, "SETTLED", Duration.ofSeconds(30));
        awaitStatus(other, "SETTLED", Duration.ofSeconds(30));
        await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                assertThat(requestsFor(RESERVE_URL, hanging)).as("the call that hung was given up").hasSize(2));
    }

    /**
     * The jobs that open and close lots send an event about most of them. While Kafka cannot be
     * reached, that must not take so long that the lots behind stay open.
     */
    @Test
    void whileKafkaIsAway_lotsAreStillClosedSoonAfterTheirEnd() {
        long nobodyBidOn = openAuction("Lot whose event cannot be sent", "100.00");
        long next = openLotWithAWinner("Lot that ends behind it");
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(bidRows(next)).hasSize(1));

        DockerClientFactory.lazyClient().pauseContainerCmd(KAFKA.getContainerId()).exec();
        try {
            // A producer that has not found Kafka yet, as after a start without it.
            kafka.getProducerFactory().reset();

            endNow(nobodyBidOn);
            await().atMost(Duration.ofSeconds(20)).pollInterval(Duration.ofMillis(50)).untilAsserted(() ->
                    assertThat(statusOf(nobodyBidOn)).isEqualTo("EXPIRED"));
            // The job that closes lots is now trying to send the event.
            endNow(next);
            await().atMost(Duration.ofSeconds(10)).pollInterval(Duration.ofMillis(50)).untilAsserted(() ->
                    assertThat(statusOf(next)).isNotEqualTo("ACTIVE"));
            assertThat(bid(next, 8L, "300.00")).isEqualTo(400);
        } finally {
            DockerClientFactory.lazyClient().unpauseContainerCmd(KAFKA.getContainerId()).exec();
        }

        awaitStatus(next, "SETTLED", Duration.ofSeconds(60));
    }

    /**
     * The price is what the lot closed at, however long the order takes. A bid row can still
     * arrive after the close, and if Redis had lost the bid it belongs to, it is a higher one
     * than the recorded result. It must not end up on the winner's bill.
     */
    @Test
    void aBidRowThatArrivesDuringTheRetries_doesNotChangeTheResult() {
        long lot = openLotWithAWinner("Lot with a late row");
        script(ORDER_URL, lot, UNAVAILABLE);
        endNow(lot);
        await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                assertThat(requestsFor(ORDER_URL, lot)).isNotEmpty());

        kafka.send(KafkaTopics.AUCTION_EVENTS, String.valueOf(lot),
                new BidPlacedEvent(lot, 7L, "bidder7", new BigDecimal("400.00"), Instant.now(), null, null));
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                assertThat(bidRows(lot)).extracting("userId").contains(7L));
        script(ORDER_URL, lot, ORDER_CREATED);

        awaitStatus(lot, "SETTLED", Duration.ofSeconds(30));
        assertThat(requestsFor(ORDER_URL, lot)).allSatisfy(order -> {
            assertThat(order.get("winnerId").asLong()).isEqualTo(WINNER);
            assertThat(order.get("amount").decimalValue()).isEqualByComparingTo(WINNING_BID);
        });
        assertThat(auctionMapper.selectById(lot).getCurrentHighestBid()).isEqualByComparingTo(WINNING_BID);
    }

    // ---- helpers ----

    private long openLotWithAWinner(String name) {
        long lot = openAuction(name, "100.00");
        assertThat(bid(lot, WINNER, WINNING_BID)).isEqualTo(201);
        script(RESERVE_URL, lot, reserved(lot));
        return lot;
    }

    /** A lot in the middle of its first settlement attempt, by an instance that is not this one. */
    private long lotClaimedByAnotherInstance(String name, int claimSeconds) {
        jdbc.update("INSERT INTO auction (event_name, ticket_type_id, starting_price, start_time, end_time, "
                        + "status, winner_id, current_highest_bid, current_highest_bidder_id, "
                        + "settle_attempts, settle_next_at) "
                        + "VALUES (?, ?, 100.00, UTC_TIMESTAMP() - INTERVAL 2 HOUR, "
                        + "UTC_TIMESTAMP() - INTERVAL 1 HOUR, 'SETTLING', ?, ?, ?, "
                        + "1, UTC_TIMESTAMP(3) + INTERVAL ? SECOND)",
                name, TICKET_TYPE_ID, WINNER, WINNING_BID, WINNER, claimSeconds);
        return jdbc.queryForObject("SELECT MAX(id) FROM auction WHERE event_name = ?", Long.class, name);
    }

    private static long reservationOf(long lot) {
        return 5_000_000L + lot;
    }

    private static ResponseDefinitionBuilder reserved(long lot) {
        return ok("{\"reservationId\":" + reservationOf(lot) + "}");
    }

    /**
     * What the service at this address answers about one lot, call by call. The last answer is
     * repeated. A later script for the same lot replaces this one.
     */
    private static void script(String url, long lot, ResponseDefinitionBuilder... answers) {
        String scenario = "script " + SCRIPTS.incrementAndGet();
        for (int i = 0; i < answers.length; i++) {
            ScenarioMappingBuilder call = post(urlEqualTo(url))
                    .withRequestBody(matchingJsonPath("$.auctionId", equalTo(String.valueOf(lot))))
                    .inScenario(scenario)
                    .whenScenarioStateIs(i == 0 ? Scenario.STARTED : "call " + i);
            if (i < answers.length - 1) {
                call = call.willSetStateTo("call " + (i + 1));
            }
            WIRE_MOCK.stubFor(call.willReturn(answers[i]));
        }
    }

    private String statusOf(long lot) {
        return jdbc.queryForObject("SELECT status FROM auction WHERE id = ?", String.class, lot);
    }

    private void awaitStatus(long lot, String status, Duration atMost) {
        await().atMost(atMost).untilAsserted(() -> assertThat(statusOf(lot)).isEqualTo(status));
    }

    /** Time passes: the refusals of this lot began that many minutes earlier than they did. */
    private void refusedForAnother(long lot, int minutes) {
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                assertThat(jdbc.update("UPDATE auction SET settle_refused_since = "
                        + "settle_refused_since - INTERVAL ? MINUTE "
                        + "WHERE id = ? AND settle_refused_since IS NOT NULL", minutes, lot)).isEqualTo(1));
    }

    /**
     * A lot whose refusals began 36 minutes ago, so that one more would be final. Nobody asks
     * for it until {@link #dueSince} says so: the test has claimed it, like another instance.
     */
    private long lotRefusedForLongerThanAnyHold(String name) {
        long lot = openLotWithAWinner(name);
        script(RESERVE_URL, lot, OUT_OF_STOCK);
        endNow(lot);
        await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                assertThat(minutesOfRefusals(lot)).isNotNull());
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                assertThat(auctionMapper.claimSettlement(
                        lot, auctionMapper.selectById(lot).getSettleAttempts(), 3600)).isEqualTo(1));
        refusedForAnother(lot, 36);
        return lot;
    }

    private void dueSince(long lot, int minutes) {
        jdbc.update("UPDATE auction SET settle_next_at = UTC_TIMESTAMP(3) - INTERVAL ? MINUTE WHERE id = ?",
                minutes, lot);
    }

    private void awaitRefusalThatIsTakenForTheFirst(long lot, int requests) {
        await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                assertThat(requestsFor(RESERVE_URL, lot)).hasSizeGreaterThanOrEqualTo(requests));
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                assertThat(minutesOfRefusals(lot)).isZero());
        assertThat(statusOf(lot)).isEqualTo("SETTLING");
    }

    /** How long this lot has been refused a ticket, or null if it is not being refused one. */
    private Long minutesOfRefusals(long lot) {
        return jdbc.queryForObject("SELECT TIMESTAMPDIFF(MINUTE, settle_refused_since, UTC_TIMESTAMP(3)) "
                + "FROM auction WHERE id = ?", Long.class, lot);
    }

    private static List<String> releasesOf(long lot) {
        return WIRE_MOCK.findAll(postRequestedFor(urlEqualTo(RELEASE_URL))).stream()
                .map(request -> request.getBodyAsString())
                .filter(body -> body.contains(String.valueOf(reservationOf(lot))))
                .toList();
    }

    /** The AuctionSettled events on the topic for this lot, from the beginning up to now. */
    private List<JsonNode> settledEvents(long lot) {
        Map<String, Object> config = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        try (var consumer = new KafkaConsumer<>(config, new StringDeserializer(), new StringDeserializer())) {
            List<TopicPartition> partitions = consumer.partitionsFor(KafkaTopics.AUCTION_EVENTS).stream()
                    .map(p -> new TopicPartition(p.topic(), p.partition()))
                    .toList();
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            Map<TopicPartition, Long> end = consumer.endOffsets(partitions);
            List<JsonNode> found = new ArrayList<>();
            while (partitions.stream().anyMatch(p -> consumer.position(p) < end.get(p))) {
                consumer.poll(Duration.ofMillis(200)).forEach(record -> {
                    JsonNode event = parse(record.value());
                    if ("AuctionSettled".equals(event.path("eventType").asText())
                            && event.path("auctionId").asLong() == lot) {
                        found.add(event);
                    }
                });
            }
            return found;
        }
    }
}
