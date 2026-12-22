package com.auction.order.it;

import com.auction.common.exception.BusinessException;
import com.auction.order.config.RabbitMQConfig;
import com.auction.order.controller.dto.CreateOrderRequest;
import com.auction.order.domain.entity.Order;
import com.auction.order.domain.enums.OrderStatus;
import com.auction.order.event.OrderEventProducer;
import com.auction.order.repository.OrderMapper;
import com.auction.order.service.OrderService;
import com.baomidou.mybatisplus.core.conditions.query.QueryWrapper;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.AmqpConnectException;
import org.springframework.amqp.core.MessagePostProcessor;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.jdbc.BadSqlGrammarException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;

import java.math.BigDecimal;
import java.net.ConnectException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

/**
 * Order-side participant of the settlement saga against the real schema: one auction, one
 * order, however often and from however many places it is asked for. auction-service asks
 * again until it has an answer, so every request here may be one that was served before.
 *
 * <p>The brokers are mocked. What matters about them here is what is sent, and what happens
 * when sending fails.
 */
@SpringBootTest(properties = {
        "spring.kafka.admin.auto-create=false",
        "spring.rabbitmq.listener.simple.auto-startup=false",
        // Keep the test hermetic: no config-server fetch, no Eureka registration.
        "spring.cloud.config.enabled=false",
        "eureka.client.enabled=false",
        "management.tracing.enabled=false"})
class AuctionOrderIT {

    private static final long WINNER = 9L;
    private static final BigDecimal AMOUNT = new BigDecimal("150.00");

    static final MySQLContainer<?> MYSQL = new MySQLContainer<>(DockerImageName.parse("mysql:8.0"))
            .withDatabaseName("order_db")
            // The schema docker-compose gives the real stack.
            .withCopyFileToContainer(
                    MountableFile.forHostPath(repoFile("deploy/mysql/init/04-order-db.sql")),
                    "/docker-entrypoint-initdb.d/01-order-db.sql");

    static {
        MYSQL.start();
    }

    @DynamicPropertySource
    static void containerProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", MYSQL::getJdbcUrl);
        registry.add("spring.datasource.username", MYSQL::getUsername);
        registry.add("spring.datasource.password", MYSQL::getPassword);
    }

    @MockBean private OrderEventProducer eventProducer;
    @MockBean private RabbitTemplate rabbitTemplate;

    @Autowired private OrderService orderService;
    @Autowired private OrderMapper orderMapper;
    @Autowired private JdbcTemplate jdbc;

    @Test
    void askingAgainForTheSameAuction_returnsTheSameOrder() {
        Long first = orderService.createFromAuction(100L, WINNER, AMOUNT).getId();
        Long second = orderService.createFromAuction(100L, WINNER, AMOUNT).getId();

        assertThat(second).isEqualTo(first);
        assertThat(ordersOf(100L)).singleElement().satisfies(order -> {
            assertThat(order.getUserId()).isEqualTo(WINNER);
            assertThat(order.getAmount()).isEqualByComparingTo(AMOUNT);
            assertThat(order.getStatus()).isEqualTo(OrderStatus.CREATED);
            assertThat(order.getCreatedAt()).isNotNull();
        });
        verify(eventProducer, times(1)).publishOrderCreated(first, WINNER, "AUCTION", 100L, AMOUNT);
    }

    /** A first request that is still running and its retry. */
    @Test
    void twoRequestsForTheSameAuctionAtOnce_makeOneOrder() throws Exception {
        for (int round = 0; round < 20; round++) {
            long auctionId = 200L + round;

            List<Long> orders = atOnce(2, () -> orderService.createFromAuction(auctionId, WINNER, AMOUNT).getId());

            assertThat(orders).as("round %s", round).hasSize(2);
            assertThat(orders.get(0)).isEqualTo(orders.get(1));
            assertThat(ordersOf(auctionId)).hasSize(1);
        }
    }

    /**
     * The message that expires an unpaid order goes out after the order is committed. If that
     * fails the order is there and never expires, and only the caller's retry can put it right.
     */
    @Test
    void whenTheTimeoutCouldNotBeScheduled_theRetrySchedulesIt() {
        doThrow(new AmqpConnectException(new ConnectException("Connection refused")))
                .doNothing()
                .when(rabbitTemplate).convertAndSend(any(String.class), any(String.class), any(Object.class),
                        any(MessagePostProcessor.class));

        assertThatThrownBy(() -> orderService.createFromAuction(300L, WINNER, AMOUNT))
                .as("the caller must not take this for done").isInstanceOf(AmqpConnectException.class);
        Order order = ordersOf(300L).get(0);

        assertThat(orderService.createFromAuction(300L, WINNER, AMOUNT).getId()).isEqualTo(order.getId());

        verify(rabbitTemplate, times(2)).convertAndSend(eq(RabbitMQConfig.DELAY_EXCHANGE),
                eq(RabbitMQConfig.ORDER_TIMEOUT_ROUTING_KEY), eq((Object) order.getId()),
                any(MessagePostProcessor.class));
        // Nothing would send the event a second time, so it must not depend on the timer.
        verify(eventProducer, times(1)).publishOrderCreated(order.getId(), WINNER, "AUCTION", 300L, AMOUNT);
    }

    /** An order that has been paid, or is over, needs no timer any more. */
    @Test
    void askingAgainForAnOrderThatIsNotOpen_schedulesNothing() {
        doNothing().when(rabbitTemplate).convertAndSend(any(String.class), any(String.class), any(Object.class),
                any(MessagePostProcessor.class));
        Long orderId = orderService.createFromAuction(400L, WINNER, AMOUNT).getId();
        orderService.expireOrder(orderId);

        assertThat(orderService.createFromAuction(400L, WINNER, AMOUNT).getId()).isEqualTo(orderId);

        verify(rabbitTemplate, times(1)).convertAndSend(any(String.class), any(String.class),
                eq((Object) orderId), any(MessagePostProcessor.class));
        assertThat(ordersOf(400L)).singleElement()
                .satisfies(order -> assertThat(order.getStatus()).isEqualTo(OrderStatus.EXPIRED));
    }

    /** Answering with the order on file would settle the lot for somebody who has no order. */
    @Test
    void anOrderForAnotherWinnerOrAnotherPrice_isNotPassedOff() {
        orderService.createFromAuction(500L, WINNER, AMOUNT);

        assertThatThrownBy(() -> orderService.createFromAuction(500L, 8L, AMOUNT))
                .isInstanceOfSatisfying(BusinessException.class, e -> assertThat(e.getCode()).isEqualTo(409));
        assertThatThrownBy(() -> orderService.createFromAuction(500L, WINNER, new BigDecimal("151.00")))
                .isInstanceOfSatisfying(BusinessException.class, e -> assertThat(e.getCode()).isEqualTo(409));

        assertThat(ordersOf(500L)).hasSize(1);
    }

    /** Ticket orders share the column: there it holds a reservation id, which can be the same number. */
    @Test
    void ticketOrdersWithTheSameReference_areNotInTheWay() {
        CreateOrderRequest ticket = new CreateOrderRequest();
        ticket.setReservationId(600L);
        ticket.setAmount(new BigDecimal("50.00"));
        orderService.createFromTicket(7L, ticket);
        orderService.createFromTicket(7L, ticket);

        Long orderId = orderService.createFromAuction(600L, WINNER, AMOUNT).getId();

        assertThat(orderMapper.selectById(orderId).getUserId()).isEqualTo(WINNER);
        assertThat(ordersOf(600L)).hasSize(1);
        assertThat(orderMapper.selectCount(new QueryWrapper<Order>()
                .eq("type", "TICKET").eq("reference_id", 600L))).isEqualTo(2);
    }

    /**
     * On a database that was not upgraded there is no unique key, and nothing would stop a
     * repeated request from making a second order. The statement that adds the key can fail
     * there (an auction may have two orders already), so somebody can end up with such a table.
     * The request has to fail on it, and not make an order quietly.
     *
     * <p>This works on a copy. Were the key taken off the real table and put back, the other
     * tests would find it there even if the schema that is shipped had lost it.
     */
    @Test
    void onATableWithoutTheUniqueKey_noOrderIsMade() {
        jdbc.execute("RENAME TABLE orders TO orders_as_shipped");
        try {
            jdbc.execute("CREATE TABLE orders LIKE orders_as_shipped");
            jdbc.execute("ALTER TABLE orders DROP COLUMN auction_id");

            assertThatThrownBy(() -> orderService.createFromAuction(700L, WINNER, AMOUNT))
                    .isInstanceOf(BadSqlGrammarException.class);
            assertThat(ordersOf(700L)).isEmpty();

            // The statement in the README.
            jdbc.execute("ALTER TABLE orders ADD COLUMN auction_id BIGINT "
                    + "GENERATED ALWAYS AS (IF(type = 'AUCTION', reference_id, NULL)) VIRTUAL AFTER reference_id, "
                    + "ADD UNIQUE KEY uk_orders_auction_id (auction_id)");
            Long orderId = orderService.createFromAuction(700L, WINNER, AMOUNT).getId();
            assertThat(orderService.createFromAuction(700L, WINNER, AMOUNT).getId()).isEqualTo(orderId);
        } finally {
            jdbc.execute("DROP TABLE IF EXISTS orders");
            jdbc.execute("RENAME TABLE orders_as_shipped TO orders");
        }
    }

    // ---- helpers ----

    private List<Order> ordersOf(long auctionId) {
        return orderMapper.selectList(new QueryWrapper<Order>()
                .eq("type", "AUCTION").eq("reference_id", auctionId));
    }

    /** Runs the call on so many threads together. A call that fails fails the test. */
    private static <T> List<T> atOnce(int threads, Callable<T> call) throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            CountDownLatch start = new CountDownLatch(1);
            List<Future<T>> running = new ArrayList<>();
            for (int i = 0; i < threads; i++) {
                running.add(pool.submit(() -> {
                    start.await();
                    return call.call();
                }));
            }
            start.countDown();
            List<T> results = new ArrayList<>();
            for (Future<T> one : running) {
                results.add(one.get(30, TimeUnit.SECONDS));
            }
            return results;
        } finally {
            pool.shutdownNow();
        }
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
