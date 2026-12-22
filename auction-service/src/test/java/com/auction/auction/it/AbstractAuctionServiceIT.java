package com.auction.auction.it;

import com.auction.auction.AuctionServiceApplication;
import com.auction.auction.controller.dto.CreateAuctionRequest;
import com.auction.auction.domain.entity.Auction;
import com.auction.auction.domain.entity.Bid;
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
import com.github.tomakehurst.wiremock.client.ResponseDefinitionBuilder;
import com.github.tomakehurst.wiremock.core.WireMockConfiguration;
import com.github.tomakehurst.wiremock.verification.LoggedRequest;
import org.junit.jupiter.api.BeforeEach;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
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

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.okJson;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.postRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * The whole auction service: real MySQL, Redis and Kafka, its schedulers running on their
 * production schedule, and ticket-service and order-service played by WireMock behind the same
 * Feign and load-balancer stack.
 *
 * <p>No test built on this calls a scheduler. It moves an auction's end time, or lets it
 * arrive, and waits for the service to act.
 *
 * <p>The containers, WireMock and the application are started once and shared by every class
 * that extends this one, so a lot left unfinished by one test is still being worked on during
 * the next. Assertions therefore always name the lot they are about.
 */
@SpringBootTest(classes = AuctionServiceApplication.class,
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                // Keep the test hermetic: no config-server fetch, no Eureka registration.
                "spring.cloud.config.enabled=false",
                "eureka.client.enabled=false",
                "management.tracing.enabled=false"})
abstract class AbstractAuctionServiceIT {

    static final String RESERVE_URL = "/api/tickets/internal/settle-reserve";
    static final String RELEASE_URL = "/api/tickets/internal/settle-release";
    static final String ORDER_URL = "/api/orders/internal/auction";
    static final long TICKET_TYPE_ID = 77L;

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

    @Autowired AuctionService auctionService;
    @Autowired AuctionMapper auctionMapper;
    @Autowired BidMapper bidMapper;
    @Autowired StringRedisTemplate redis;
    @Autowired TestRestTemplate http;

    final ObjectMapper json = new ObjectMapper()
            .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);

    @BeforeEach
    void settlementSucceedsByDefault() {
        WIRE_MOCK.resetAll();
        WIRE_MOCK.stubFor(post(urlEqualTo(RESERVE_URL)).willReturn(ok("{\"reservationId\":42}")));
        WIRE_MOCK.stubFor(post(urlEqualTo(RELEASE_URL)).willReturn(ok("null")));
        WIRE_MOCK.stubFor(post(urlEqualTo(ORDER_URL)).willReturn(ok("{\"id\":7}")));
    }

    long openAuction(String name, String startingPrice) {
        return openAuction(name, startingPrice, Duration.ofHours(1), TICKET_TYPE_ID);
    }

    long openAuction(String name, String startingPrice, Duration runsFor) {
        return openAuction(name, startingPrice, runsFor, TICKET_TYPE_ID);
    }

    /** Creates an auction the way the admin API does and waits for the scheduler to open it. */
    long openAuction(String name, String startingPrice, Duration runsFor, Long ticketTypeId) {
        LocalDateTime start = LocalDateTime.now().plusSeconds(1);
        CreateAuctionRequest request = new CreateAuctionRequest();
        request.setEventName(name);
        request.setStartingPrice(new BigDecimal(startingPrice));
        request.setTicketTypeId(ticketTypeId);
        request.setStartTime(start);
        request.setEndTime(start.plus(runsFor));
        long auctionId = auctionService.createAuction(request, 1L).getId();

        await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                assertThat(redis.opsForValue().get(RedisKeys.auctionStatus(auctionId))).isEqualTo("ACTIVE"));
        return auctionId;
    }

    /** The end time arrives. The scheduler notices on its own, within a poll interval. */
    void endNow(long auctionId) {
        auctionMapper.update(null, new UpdateWrapper<Auction>()
                .eq("id", auctionId)
                .set("end_time", LocalDateTime.now().minusSeconds(1)));
    }

    List<Bid> bidRows(long auctionId) {
        return bidMapper.selectList(new QueryWrapper<Bid>().eq("auction_id", auctionId));
    }

    long bidRowCount(long auctionId) {
        return bidMapper.selectCount(new QueryWrapper<Bid>().eq("auction_id", auctionId));
    }

    int bid(long auctionId, long userId, String amount) {
        return bidAnswer(auctionId, userId, amount).status();
    }

    /** A bid as the gateway would forward it. */
    BidAnswer bidAnswer(long auctionId, long userId, String amount) {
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

    record BidAnswer(int status, String body) {
    }

    List<JsonNode> requestsFor(String url, long auctionId) {
        return WIRE_MOCK.findAll(postRequestedFor(urlEqualTo(url))).stream()
                .map(LoggedRequest::getBodyAsString)
                .map(this::parse)
                .filter(body -> body.path("auctionId").asLong() == auctionId)
                .toList();
    }

    JsonNode onlyRequestFor(String url, long auctionId) {
        List<JsonNode> requests = requestsFor(url, auctionId);
        assertThat(requests).as("exactly one call to %s for auction %s", url, auctionId).hasSize(1);
        return requests.get(0);
    }

    JsonNode parse(String body) {
        try {
            return json.readTree(body);
        } catch (Exception e) {
            throw new IllegalStateException("not JSON: " + body, e);
        }
    }

    /** What a participant answers when it has done what it was asked. */
    static ResponseDefinitionBuilder ok(String dataJson) {
        return okJson(apiResponse(200, "success", dataJson));
    }

    /**
     * What a participant answers when it has not. The services put the code in the HTTP status
     * and in the body alike (GlobalExceptionHandler), and Feign acts on the HTTP status.
     */
    static ResponseDefinitionBuilder error(int code, String message) {
        return aResponse().withStatus(code)
                .withHeader("Content-Type", MediaType.APPLICATION_JSON_VALUE)
                .withBody(apiResponse(code, message, "null"));
    }

    private static String apiResponse(int code, String message, String dataJson) {
        return "{\"code\":" + code + ",\"message\":\"" + message + "\",\"data\":" + dataJson + "}";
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
