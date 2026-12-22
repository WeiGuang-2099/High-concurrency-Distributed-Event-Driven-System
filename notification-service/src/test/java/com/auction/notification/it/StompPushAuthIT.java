package com.auction.notification.it;

import com.auction.common.event.BaseEvent;
import com.auction.common.event.KafkaTopics;
import com.auction.common.event.auction.AuctionSettledEvent;
import com.auction.common.event.ticket.StockConfirmedEvent;
import com.auction.common.event.ticket.StockReleasedEvent;
import com.auction.common.event.ticket.StockReservedEvent;
import com.auction.notification.domain.entity.Notification;
import com.auction.notification.it.support.RawStompClient;
import com.auction.notification.it.support.RawStompClient.Frame;
import com.auction.notification.it.support.TestTokens;
import com.auction.notification.repository.NotificationRepository;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.serializer.JsonSerializer;
import org.springframework.messaging.MessageHandler;
import org.springframework.messaging.SubscribableChannel;
import org.springframework.messaging.simp.SimpMessagingTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.utility.DockerImageName;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.security.KeyPairGenerator;
import java.security.PrivateKey;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;

import static com.auction.notification.it.support.RawStompClient.frame;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.params.provider.Arguments.arguments;

/**
 * Who may do what on the push channel, and what the channel says about people: the whole
 * service on a real port, clients that write raw STOMP over SockJS, and events that arrive
 * through Kafka.
 *
 * <p>The gateway lets anyone reach this endpoint, because a browser cannot put a token on a
 * WebSocket handshake. The frames are the only place a client can be stopped, and STOMP has
 * more ways to write one than the client library uses. So the frames here are written by hand.
 *
 * <p>"Reaches nobody" is asserted on what a signed-in watcher received, never on the error the
 * sender got: a message can be broadcast and answered with an error. The watcher has to hear
 * the server on the same topic before and after, so that silence means nothing was sent.
 */
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                // Keep the test hermetic: no config-server fetch, no Eureka registration.
                "spring.cloud.config.enabled=false",
                "eureka.client.enabled=false",
                "management.tracing.enabled=false",
                // What the config server would have served, the JWT certificate included.
                // Relative to the module directory, which is where Maven runs the tests.
                "spring.config.import=file:../config-repo/application.yml,file:../config-repo/notification-service.yml"
        })
class StompPushAuthIT {

    static final KafkaContainer KAFKA =
            new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.4.4"));
    static final MongoDBContainer MONGO =
            new MongoDBContainer(DockerImageName.parse("mongo:7"));

    static {
        KAFKA.start();
        MONGO.start();
    }

    @DynamicPropertySource
    static void containerProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        registry.add("spring.data.mongodb.uri", () -> MONGO.getReplicaSetUrl("notification_db"));
    }

    private static final Duration PATIENCE = Duration.ofSeconds(30);
    /** A refusal is immediate. This is how long to wait before calling it missing. */
    private static final Duration REFUSAL = Duration.ofSeconds(10);

    private static final long WATCHER_ID = 4_001L;
    private static final long FORGER_ID = 4_002L;

    /** Each test watches a lot or an event of its own, so none sees another's messages. */
    private static final AtomicLong NEXT_ID = new AtomicLong(51_000);

    @LocalServerPort
    private int port;

    /** The server's side of the channel, used to tell when a subscription is live. */
    @Autowired
    private SimpMessagingTemplate server;

    /** Everything the server pushes goes through here, whether or not anyone listens. */
    @Autowired
    private SubscribableChannel brokerChannel;

    @Autowired
    private TestRestTemplate http;

    @Autowired
    private NotificationRepository notifications;

    private final ObjectMapper json = new ObjectMapper();

    // --- opening a session ------------------------------------------------------------

    /** STOMP has two verbs for opening a session, and the protocol has a server treat them alike. */
    static Stream<Arguments> credentialsThatOpenNothing() throws Exception {
        Instant inAnHour = Instant.now().plusSeconds(3600);
        PrivateKey anotherKey = KeyPairGenerator.getInstance("RSA").generateKeyPair().getPrivate();
        PrivateKey ourKey = TestTokens.signingKey();

        Map<String, String> authorization = new LinkedHashMap<>();
        authorization.put("no token", null);
        authorization.put("a token without the Bearer scheme", TestTokens.mint(FORGER_ID));
        authorization.put("a token signed with another key",
                "Bearer " + TestTokens.sign(anotherKey, "4002", TestTokens.ISSUER, inAnHour));
        authorization.put("a token from another issuer",
                "Bearer " + TestTokens.sign(ourKey, "4002", "someone-else", inAnHour));
        authorization.put("an expired token",
                "Bearer " + TestTokens.sign(ourKey, "4002", TestTokens.ISSUER, Instant.now().minusSeconds(60)));
        authorization.put("a token that names nobody",
                "Bearer " + TestTokens.sign(ourKey, null, TestTokens.ISSUER, inAnHour));

        return Stream.of("CONNECT", "STOMP").flatMap(verb -> authorization.entrySet().stream()
                .map(entry -> arguments(verb, entry.getKey(), entry.getValue())));
    }

    @ParameterizedTest(name = "{0} with {1}")
    @MethodSource("credentialsThatOpenNothing")
    void withoutAValidToken_noSessionIsOpened(String verb, String credential, String authorization) {
        try (RawStompClient client = RawStompClient.open(port)) {
            client.send(opening(verb, authorization));

            assertAll(verb + " with " + credential,
                    () -> assertRefused(client),
                    () -> assertThat(client.received("CONNECTED")).as("sessions opened").isEmpty());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"CONNECT", "STOMP"})
    void aValidToken_opensASessionThatBelongsToItsUser(String verb) {
        try (RawStompClient client = RawStompClient.open(port)) {
            client.send(opening(verb, "Bearer " + TestTokens.mint(WATCHER_ID)));

            await().atMost(PATIENCE).until(() -> !client.received("CONNECTED").isEmpty());
            // The name of the session's Principal, which Spring adds to this frame when there is one.
            assertThat(client.received("CONNECTED").get(0).header("user-name"))
                    .as("whose session it is")
                    .isEqualTo(String.valueOf(WATCHER_ID));
        }
    }

    // --- ending a session ---------------------------------------------------------------

    /**
     * A refusal closes the connection, but Spring goes on to the next frame of the same WebSocket
     * message. A session opened by that frame belongs to no connection, so nothing would end it:
     * it would stay subscribed, and the next connection to ask for its id would have it, with no
     * token at all.
     */
    @Test
    void aRefusedClient_leavesNoSessionForTheNextConnection() {
        String topic = "/topic/auction/" + NEXT_ID.incrementAndGet() + "/settled";
        String sessionId = UUID.randomUUID().toString();

        try (RawStompClient watcher = RawStompClient.open(port);
             RawStompClient refused = RawStompClient.open(port, sessionId)) {
            signIn(watcher, WATCHER_ID);
            watcher.send(subscribe("sub-0", topic));
            awaitServerHeard(watcher, topic);

            refused.send(opening("CONNECT", null),
                    opening("CONNECT", "Bearer " + TestTokens.mint(FORGER_ID)),
                    subscribe("sub-0", topic));
            assertRefused(refused);

            try (RawStompClient next = RawStompClient.open(port, sessionId)) {
                awaitServerHeard(watcher, topic);
                assertAll(
                        () -> assertThat(next.received()).as("what a client that said nothing was told").isEmpty(),
                        () -> {
                            next.send(subscribe("sub-1", topic));
                            // An ERROR and no more. SockJS remembers a closed session for some
                            // seconds, and cannot close a connection that took its id meanwhile.
                            await().atMost(REFUSAL).untilAsserted(() ->
                                    assertThat(next.received("ERROR")).as("ERROR frames").isNotEmpty());
                        });
            }
        }
    }

    /** STOMP lets nothing follow a DISCONNECT, and the broker has let the session go by then. */
    @ParameterizedTest
    @ValueSource(strings = {"CONNECT", "SUBSCRIBE"})
    void afterDisconnect_theSessionIsOver(String verb) {
        try (RawStompClient client = RawStompClient.open(port)) {
            signIn(client, WATCHER_ID);
            client.send(frame("DISCONNECT", List.of("receipt:bye"), ""));
            await().atMost(PATIENCE).until(() -> !client.received("RECEIPT").isEmpty());

            client.send(verb.equals("CONNECT")
                    ? opening("CONNECT", "Bearer " + TestTokens.mint(WATCHER_ID))
                    : subscribe("sub-0", "/topic/auction/" + NEXT_ID.incrementAndGet()));

            assertRefused(client);
        }
    }

    // --- sending ------------------------------------------------------------------------

    /** A way of getting a frame to the broker. */
    private interface Attack {
        void run(RawStompClient client, String topic, String body);
    }

    static Stream<Arguments> waysToForgeAPush() {
        return Stream.of(
                arguments("signed in, SEND", (Attack) (client, topic, body) -> {
                    signIn(client, FORGER_ID);
                    client.send(message("SEND", topic, body));
                }),
                // A server's verb. The decoder takes it from a client all the same.
                arguments("signed in, MESSAGE", (Attack) (client, topic, body) -> {
                    signIn(client, FORGER_ID);
                    client.send(message("MESSAGE", topic, body));
                }),
                // The broker does not ask whether a session was ever opened.
                arguments("SEND as the first frame, never signed in", (Attack) (client, topic, body) ->
                        client.send(message("SEND", topic, body))),
                // Spring goes on to the next frame of a WebSocket message after refusing one.
                arguments("SEND packed behind a refused CONNECT", (Attack) (client, topic, body) ->
                        client.send(opening("CONNECT", null), message("SEND", topic, body))));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("waysToForgeAPush")
    void aMessageFromAClient_isRefused_andReachesNobody(String how, Attack attack) {
        String topic = "/topic/auction/" + NEXT_ID.incrementAndGet() + "/settled";

        try (RawStompClient watcher = RawStompClient.open(port);
             RawStompClient forger = RawStompClient.open(port)) {
            signIn(watcher, WATCHER_ID);
            watcher.send(subscribe("sub-0", topic));
            awaitServerHeard(watcher, topic);

            // What makes the lot's page say "Sold to you" to this watcher.
            attack.run(forger, topic, "{\"winnerId\":" + WATCHER_ID + ",\"finalAmount\":1,\"forged\":true}");

            assertAll(how,
                    () -> assertRefused(forger),
                    () -> {
                        awaitServerHeard(watcher, topic);
                        assertThat(bodies(watcher, topic)).as("what the watcher was told")
                                .noneMatch(body -> body.contains("forged"));
                    });
        }
    }

    /** Without a WebSocket, SockJS sends its frames as HTTP requests. The gateway lets those through too. */
    @ParameterizedTest(name = "signed in: {0}")
    @ValueSource(booleans = {false, true})
    void aMessageSentOverHttp_isRefused_andReachesNobody(boolean signedIn) throws Exception {
        String topic = "/topic/auction/" + NEXT_ID.incrementAndGet() + "/settled";
        String session = "/ws/notifications/000/" + UUID.randomUUID();

        try (RawStompClient watcher = RawStompClient.open(port)) {
            signIn(watcher, WATCHER_ID);
            watcher.send(subscribe("sub-0", topic));
            awaitServerHeard(watcher, topic);

            assertThat(poll(session)).as("opened").isEqualTo("o\n");
            if (signedIn) {
                sendOverHttp(session, opening("CONNECT", "Bearer " + TestTokens.mint(FORGER_ID)));
                assertThat(poll(session)).as("signed in").startsWith("a[\"CONNECTED");
            }
            sendOverHttp(session, message("SEND", topic, "{\"forged\":true}"));

            assertThat(poll(session)).as("closed").startsWith("c[");
            awaitServerHeard(watcher, topic);
            assertThat(bodies(watcher, topic)).as("what the watcher was told")
                    .noneMatch(body -> body.contains("forged"));
        }
    }

    /** The rest of the protocol. The broker makes nothing of these today, and a client has no use for them. */
    @ParameterizedTest
    @ValueSource(strings = {"ACK", "NACK", "BEGIN", "COMMIT", "ABORT", "CONNECTED", "RECEIPT", "ERROR"})
    void aFrameThatIsNotPartOfListening_isRefused(String verb) {
        try (RawStompClient client = RawStompClient.open(port)) {
            signIn(client, WATCHER_ID);
            client.send(frame(verb, List.of("id:1", "transaction:1"), ""));

            assertRefused(client);
        }
    }

    // --- listening ----------------------------------------------------------------------

    /**
     * The simple broker delivers nothing to a session that was never opened, though it does
     * keep the subscription. Who may listen should not rest on how one broker does that.
     */
    @Test
    void aClientThatHasNotSignedIn_cannotSubscribe() {
        try (RawStompClient client = RawStompClient.open(port)) {
            client.send(subscribe("sub-0", "/topic/auction/" + NEXT_ID.incrementAndGet()));

            assertRefused(client);
        }
    }

    /**
     * Everything the server pushes is under {@code /topic/}. Spring knows other destinations and
     * takes some of them to the broker by a way of its own, so none of them is let in, whether or
     * not anything would come of it today. A frame that names no destination at all is refused too.
     */
    @ParameterizedTest
    @NullSource
    @ValueSource(strings = {"/user/topic/auction/1", "/user/queue/x", "/queue/x", "/app/x", "/topics/auction/1"})
    void aSubscriptionToAnythingButATopic_isRefused(String destination) {
        try (RawStompClient client = RawStompClient.open(port)) {
            signIn(client, WATCHER_ID);
            client.send(subscribe("sub-0", destination));

            assertRefused(client);
        }
    }

    /**
     * The broker holds a pattern against every topic the server pushes to, in the thread that
     * pushes, and a pattern may contain a regular expression. A client that chose a bad one would
     * stop the pushes for everyone, and the Kafka consumer behind them.
     */
    @ParameterizedTest
    @ValueSource(strings = {"/topic/**", "/topic/auction/*/settled", "/topic/auction/{lot:[0-9]+}/settled"})
    void aSubscriptionToAPattern_isRefused(String pattern) {
        try (RawStompClient client = RawStompClient.open(port)) {
            signIn(client, WATCHER_ID);
            client.send(subscribe("sub-0", pattern));

            assertRefused(client);
        }
    }

    @Test
    void whatTheServerPushes_reachesASignedInWatcher() throws Exception {
        long auctionId = NEXT_ID.incrementAndGet();
        String topic = "/topic/auction/" + auctionId + "/settled";

        try (RawStompClient watcher = RawStompClient.open(port)) {
            signIn(watcher, WATCHER_ID);
            watcher.send(subscribe("sub-0", topic));
            awaitServerHeard(watcher, topic);

            publish(KafkaTopics.AUCTION_EVENTS,
                    new AuctionSettledEvent(auctionId, 4_003L, new BigDecimal("310.50"), 77L));

            JsonNode settled = json.readTree(
                    "{\"auctionId\":%d,\"winnerId\":4003,\"finalAmount\":310.50}".formatted(auctionId));
            await().atMost(PATIENCE).untilAsserted(() ->
                    assertThat(bodies(watcher, topic)).extracting(json::readTree).contains(settled));
        }
    }

    /**
     * What else the browser's library sends: UNSUBSCRIBE when a page is left, DISCONNECT with a
     * receipt at sign-out, and a bare newline as a heartbeat if the server ever asks for one,
     * which it does not today. Refusing any of them would end the session, and every other page's
     * pushes with it.
     */
    @Test
    void theOtherFramesOfTheBrowserClient_doNotEndTheSession() {
        String left = "/topic/auction/" + NEXT_ID.incrementAndGet();
        String kept = "/topic/auction/" + NEXT_ID.incrementAndGet();

        try (RawStompClient client = RawStompClient.open(port)) {
            signIn(client, WATCHER_ID);
            client.send(subscribe("sub-0", left));
            client.send(subscribe("sub-1", kept));
            awaitServerHeard(client, kept);

            client.send(frame("UNSUBSCRIBE", List.of("id:sub-0"), ""));
            client.send("\n");
            awaitServerHeard(client, kept);

            client.send(frame("DISCONNECT", List.of("receipt:bye"), ""));
            await().atMost(PATIENCE).until(() -> !client.received("RECEIPT").isEmpty());
            assertThat(client.received("RECEIPT").get(0).header("receipt-id")).isEqualTo("bye");
            assertThat(client.received("ERROR")).isEmpty();
        }
    }

    // --- what the shared topics say about people ------------------------------------------

    @Test
    void ticketPushes_sayWhatMoved_andNothingAboutWhoseReservationItWas() throws Exception {
        long ticketEventId = NEXT_ID.incrementAndGet();
        long reservationId = 990_000_111L;
        long buyerId = 880_000_222L;
        String reserved = "/topic/ticket/" + ticketEventId + "/reserved";
        String released = "/topic/ticket/" + ticketEventId + "/released";

        List<String> said = new CopyOnWriteArrayList<>();
        MessageHandler recorder = push -> said.add(new String((byte[]) push.getPayload(), StandardCharsets.UTF_8));
        brokerChannel.subscribe(recorder);

        try (RawStompClient stranger = RawStompClient.open(port)) {
            signIn(stranger, WATCHER_ID);
            stranger.send(subscribe("sub-0", reserved));
            stranger.send(subscribe("sub-1", released));
            awaitServerHeard(stranger, reserved);
            awaitServerHeard(stranger, released);

            publish(KafkaTopics.TICKET_EVENTS,
                    new StockReservedEvent(ticketEventId, "Front Row", reservationId, buyerId, 2));
            publish(KafkaTopics.TICKET_EVENTS, new StockConfirmedEvent(reservationId, buyerId));
            // Same key as the confirmation, so by the time this one is heard that one was dealt with.
            publish(KafkaTopics.TICKET_EVENTS,
                    new StockReleasedEvent(reservationId, ticketEventId, "Front Row", 2, "timeout"));

            await().atMost(PATIENCE).untilAsserted(() -> {
                assertThat(events(stranger, reserved)).as("reserved pushes").isNotEmpty();
                assertThat(events(stranger, released)).as("released pushes").isNotEmpty();
                // The buyer is told of the confirmation, by a notification of their own.
                assertThat(notifications.findByUserIdOrderByCreatedAtDesc(buyerId))
                        .extracting(Notification::getType)
                        .contains("STOCK_RESERVED", "STOCK_CONFIRMED");
            });

            JsonNode moved = json.readTree(
                    "{\"ticketEventId\":%d,\"ticketType\":\"Front Row\",\"quantity\":2}".formatted(ticketEventId));
            assertAll(
                    () -> assertThat(events(stranger, reserved)).extracting(json::readTree).containsOnly(moved),
                    () -> assertThat(events(stranger, released)).extracting(json::readTree).containsOnly(moved),
                    // On any topic, and anywhere in the message: in some events the reservation id
                    // is there a second time, as the aggregate id.
                    () -> assertThat(said).as("everything the server said")
                            .noneMatch(body -> body.contains(String.valueOf(reservationId)))
                            .noneMatch(body -> body.contains(String.valueOf(buyerId))));
        } finally {
            brokerChannel.unsubscribe(recorder);
        }
    }

    // --- frames -------------------------------------------------------------------------

    private static String opening(String verb, String authorization) {
        return frame(verb, authorization == null
                ? List.of("accept-version:1.2", "host:localhost")
                : List.of("accept-version:1.2", "host:localhost", "Authorization:" + authorization), "");
    }

    private static String subscribe(String id, String destination) {
        return frame("SUBSCRIBE", destination == null
                ? List.of("id:" + id)
                : List.of("id:" + id, "destination:" + destination), "");
    }

    private static String message(String verb, String destination, String body) {
        return frame(verb, List.of("destination:" + destination, "content-type:application/json"), body);
    }

    private static void signIn(RawStompClient client, long userId) {
        client.send(opening("CONNECT", "Bearer " + TestTokens.mint(userId)));
        await().atMost(PATIENCE).until(() -> !client.received("CONNECTED").isEmpty());
    }

    private void sendOverHttp(String session, String frame) throws Exception {
        http.postForObject(session + "/xhr_send", json.writeValueAsString(List.of(frame)), String.class);
    }

    /** One long poll. It answers as soon as the server has something to say. */
    private String poll(String session) {
        return http.postForObject(session + "/xhr", null, String.class);
    }

    // --- observations -------------------------------------------------------------------

    /** Refused as STOMP has it: an ERROR frame, and then the server closes the connection. */
    private static void assertRefused(RawStompClient client) {
        await().atMost(REFUSAL).untilAsserted(() -> {
            assertThat(client.received("ERROR")).as("ERROR frames").isNotEmpty();
            assertThat(client.isClosed()).as("connection closed").isTrue();
        });
    }

    private static List<String> bodies(RawStompClient client, String destination) {
        return client.received("MESSAGE").stream()
                .filter(message -> destination.equals(message.header("destination")))
                .map(Frame::body)
                .toList();
    }

    /** The same without the markers of {@link #awaitServerHeard}. */
    private static List<String> events(RawStompClient client, String destination) {
        return bodies(client, destination).stream().filter(body -> !body.contains("\"marker\"")).toList();
    }

    /**
     * Waits until something the server says on a topic gets through. The simple broker does not
     * acknowledge SUBSCRIBE, so without this a message sent too early looks like one that was
     * never sent.
     */
    private void awaitServerHeard(RawStompClient client, String destination) {
        String marker = UUID.randomUUID().toString();
        await().atMost(PATIENCE).pollInterval(Duration.ofMillis(100)).until(() -> {
            server.convertAndSend(destination, Map.of("marker", marker));
            return bodies(client, destination).stream().anyMatch(body -> body.contains(marker));
        });
    }

    /** Publishes the way the services do: the serializer adds the type header consumers go by. */
    private static void publish(String topic, BaseEvent event) throws Exception {
        DefaultKafkaProducerFactory<String, Object> factory = new DefaultKafkaProducerFactory<>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class));
        try {
            new KafkaTemplate<>(factory).send(topic, event.getAggregateId(), event).get(30, TimeUnit.SECONDS);
        } finally {
            factory.destroy();
        }
    }
}
