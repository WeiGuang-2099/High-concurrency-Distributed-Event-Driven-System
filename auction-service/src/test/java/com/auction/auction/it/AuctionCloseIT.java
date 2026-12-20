package com.auction.auction.it;

import com.auction.auction.AuctionServiceApplication;
import com.auction.auction.controller.dto.CreateAuctionRequest;
import com.auction.auction.domain.entity.Auction;
import com.auction.auction.domain.entity.Bid;
import com.auction.auction.domain.enums.AuctionStatus;
import com.auction.auction.repository.AuctionMapper;
import com.auction.auction.repository.BidMapper;
import com.auction.auction.service.AuctionService;
import com.auction.auction.service.RedisKeys;
import com.auction.common.security.GatewayHeaders;
import com.baomidou.mybatisplus.core.conditions.query.QueryWrapper;
import com.baomidou.mybatisplus.core.conditions.update.UpdateWrapper;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.core.WireMockConfiguration;
import com.github.tomakehurst.wiremock.verification.LoggedRequest;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;

import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static com.github.tomakehurst.wiremock.client.WireMock.okJson;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.postRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Who wins when an auction closes, on the whole service: real MySQL, Redis and Kafka, the
 * lifecycle scheduler running on its production schedule, and ticket-service and
 * order-service played by WireMock behind the same Feign and load-balancer stack.
 *
 * <p>A bid is accepted in Redis and answered with 201 at once. Its row reaches the MySQL bid
 * table later, by way of the outbox stream, the relay, Kafka and a consumer. So at the moment
 * an auction closes MySQL may not have heard of the highest bid yet, and a close that asks
 * MySQL who won will hand the lot to an earlier, lower bidder, or declare that nobody bid.
 *
 * <p>Nothing in here calls the scheduler. A test moves the auction's end time, or lets it
 * arrive, and waits for the service to act. To hold the bid table back deterministically a
 * test stops the consumer that fills it, which is what consumer lag looks like from outside.
 */
@SpringBootTest(classes = AuctionServiceApplication.class,
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                // Keep the test hermetic: no config-server fetch, no Eureka registration.
                "spring.cloud.config.enabled=false",
                "eureka.client.enabled=false",
                "management.tracing.enabled=false"})
class AuctionCloseIT {

    private static final String RESERVE_URL = "/api/tickets/internal/settle-reserve";
    private static final String RELEASE_URL = "/api/tickets/internal/settle-release";
    private static final String ORDER_URL = "/api/orders/internal/auction";
    private static final String PERSISTOR_GROUP = "auction-service-bid-persistor";
    private static final long TICKET_TYPE_ID = 77L;

    static final MySQLContainer<?> MYSQL = new MySQLContainer<>(DockerImageName.parse("mysql:8.0"))
            .withDatabaseName("auction_db")
            // The schema docker-compose gives the real stack.
            .withCopyFileToContainer(
                    MountableFile.forHostPath(repoFile("deploy/mysql/init/02-auction-db.sql")),
                    "/docker-entrypoint-initdb.d/01-auction-db.sql");
    static final GenericContainer<?> REDIS =
            new GenericContainer<>(DockerImageName.parse("redis:7-alpine")).withExposedPorts(6379);
    static final KafkaContainer KAFKA =
            new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.4.4"));
    static final WireMockServer WIRE_MOCK =
            new WireMockServer(WireMockConfiguration.options().dynamicPort());

    static {
        MYSQL.start();
        REDIS.start();
        KAFKA.start();
        WIRE_MOCK.start();
    }

    @DynamicPropertySource
    static void containerProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", MYSQL::getJdbcUrl);
        registry.add("spring.datasource.username", MYSQL::getUsername);
        registry.add("spring.datasource.password", MYSQL::getPassword);
        registry.add("spring.data.redis.host", REDIS::getHost);
        registry.add("spring.data.redis.port", () -> REDIS.getMappedPort(6379));
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        registry.add("spring.cloud.discovery.client.simple.instances.ticket-service[0].uri",
                WIRE_MOCK::baseUrl);
        registry.add("spring.cloud.discovery.client.simple.instances.order-service[0].uri",
                WIRE_MOCK::baseUrl);
    }

    @AfterAll
    static void stopWireMock() {
        WIRE_MOCK.stop();
    }

    @Autowired private AuctionService auctionService;
    @Autowired private AuctionMapper auctionMapper;
    @Autowired private BidMapper bidMapper;
    @Autowired private StringRedisTemplate redis;
    @Autowired private TestRestTemplate http;
    @Autowired private KafkaListenerEndpointRegistry listeners;

    private final ObjectMapper json = new ObjectMapper()
            .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);

    @BeforeEach
    void settlementSucceedsByDefault() {
        WIRE_MOCK.resetAll();
        WIRE_MOCK.stubFor(post(urlEqualTo(RESERVE_URL)).willReturn(okJson(
                apiResponse(200, "{\"reservationId\":42}"))));
        WIRE_MOCK.stubFor(post(urlEqualTo(RELEASE_URL)).willReturn(okJson(
                apiResponse(200, "null"))));
        WIRE_MOCK.stubFor(post(urlEqualTo(ORDER_URL)).willReturn(okJson(
                apiResponse(200, "{\"orderId\":7}"))));
    }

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

        // The result is recorded first and the saga runs after it, so the calls trail the row.
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                assertThat(requestsFor(ORDER_URL, auctionId)).isNotEmpty());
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
        WIRE_MOCK.stubFor(post(urlEqualTo(RESERVE_URL)).willReturn(okJson(
                apiResponse(400, "null"))));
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

    private long openAuction(String name, String startingPrice) {
        return openAuction(name, startingPrice, Duration.ofHours(1));
    }

    /** Creates an auction the way the admin API does and waits for the scheduler to open it. */
    private long openAuction(String name, String startingPrice, Duration runsFor) {
        LocalDateTime start = LocalDateTime.now().plusSeconds(1);
        CreateAuctionRequest request = new CreateAuctionRequest();
        request.setEventName(name);
        request.setStartingPrice(new BigDecimal(startingPrice));
        request.setTicketTypeId(TICKET_TYPE_ID);
        request.setStartTime(start);
        request.setEndTime(start.plus(runsFor));
        long auctionId = auctionService.createAuction(request, 1L).getId();

        await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                assertThat(redis.opsForValue().get(RedisKeys.auctionStatus(auctionId))).isEqualTo("ACTIVE"));
        return auctionId;
    }

    /** The end time arrives. The scheduler notices on its own, within a poll interval. */
    private void endNow(long auctionId) {
        auctionMapper.update(null, new UpdateWrapper<Auction>()
                .eq("id", auctionId)
                .set("end_time", LocalDateTime.now().minusSeconds(1)));
    }

    private Auction awaitClosed(long auctionId) {
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                assertThat(auctionMapper.selectById(auctionId).getStatus())
                        .isIn(AuctionStatus.SETTLED, AuctionStatus.EXPIRED));
        return auctionMapper.selectById(auctionId);
    }

    private List<Bid> bidRows(long auctionId) {
        return bidMapper.selectList(new QueryWrapper<Bid>().eq("auction_id", auctionId));
    }

    private long bidRowCount(long auctionId) {
        return bidMapper.selectCount(new QueryWrapper<Bid>().eq("auction_id", auctionId));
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

    private int bid(long auctionId, long userId, String amount) {
        return bidAnswer(auctionId, userId, amount).status();
    }

    /** A bid as the gateway would forward it. */
    private BidAnswer bidAnswer(long auctionId, long userId, String amount) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set(GatewayHeaders.USER_ID, String.valueOf(userId));
        headers.set(GatewayHeaders.USERNAME, "bidder" + userId);
        headers.set(GatewayHeaders.USER_ROLES, "USER");
        var response = http.postForEntity("/api/auctions/" + auctionId + "/bids",
                new HttpEntity<>("{\"amount\":" + amount + "}", headers), String.class);
        return new BidAnswer(response.getStatusCode().value(),
                response.getBody() == null ? "" : response.getBody());
    }

    private record BidAnswer(int status, String body) {
    }

    private List<JsonNode> requestsFor(String url, long auctionId) {
        return WIRE_MOCK.findAll(postRequestedFor(urlEqualTo(url))).stream()
                .map(LoggedRequest::getBodyAsString)
                .map(this::parse)
                .filter(body -> body.path("auctionId").asLong() == auctionId)
                .toList();
    }

    private JsonNode onlyRequestFor(String url, long auctionId) {
        List<JsonNode> requests = requestsFor(url, auctionId);
        assertThat(requests).as("exactly one call to %s for auction %s", url, auctionId).hasSize(1);
        return requests.get(0);
    }

    private JsonNode parse(String body) {
        try {
            return json.readTree(body);
        } catch (Exception e) {
            throw new IllegalStateException("not JSON: " + body, e);
        }
    }

    private static String apiResponse(int code, String dataJson) {
        return "{\"code\":" + code + ",\"message\":\"test\",\"data\":" + dataJson + "}";
    }

    /** Failsafe runs in the module directory; the schema lives at the repository root. */
    private static Path repoFile(String relative) {
        Path dir = Paths.get("").toAbsolutePath();
        while (dir != null) {
            Path candidate = dir.resolve(relative);
            if (Files.exists(candidate)) {
                return candidate;
            }
            dir = dir.getParent();
        }
        throw new IllegalStateException("Cannot locate " + relative + " above " + Paths.get("").toAbsolutePath());
    }
}
