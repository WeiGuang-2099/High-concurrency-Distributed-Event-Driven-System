package com.auction.auction.service;

import com.auction.auction.client.OrderFeignClient;
import com.auction.auction.client.TicketFeignClient;
import com.auction.common.dto.ApiResponse;
import feign.FeignException;
import feign.Request;
import feign.RequestTemplate;
import feign.Response;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * Which failures mean "there is no ticket" and which mean "nobody knows". The first can end a
 * settlement for good, so nothing else may be taken for it.
 */
@ExtendWith(MockitoExtension.class)
@DisplayName("SettlementService - one attempt and how it can end")
class SettlementServiceTest {

    private static final Long AUCTION_ID = 100L;
    private static final Long WINNER_ID = 7L;
    private static final Long TICKET_TYPE_ID = 55L;
    private static final BigDecimal AMOUNT = new BigDecimal("199.00");

    @Mock private TicketFeignClient ticketFeignClient;
    @Mock private OrderFeignClient orderFeignClient;

    @InjectMocks private SettlementService settlementService;

    private void settle() {
        settlementService.settle(AUCTION_ID, WINNER_ID, AMOUNT, TICKET_TYPE_ID);
    }

    private void ticketIsReserved() {
        when(ticketFeignClient.settleReserve(any()))
                .thenReturn(ApiResponse.success(Map.of("reservationId", 9001L)));
    }

    /** What Feign throws when the other service answers with this HTTP status. */
    private static FeignException answered(int status) {
        Request request = Request.create(Request.HttpMethod.POST, "/", Map.of(), null,
                StandardCharsets.UTF_8, new RequestTemplate());
        return FeignException.errorStatus("call",
                Response.builder().status(status).request(request).headers(Map.of()).build());
    }

    @Test
    @DisplayName("the ticket first, then the order, both for this auction and this winner")
    void bothSteps() {
        ticketIsReserved();
        when(orderFeignClient.createAuctionOrder(any())).thenReturn(ApiResponse.success(Map.of("id", 1L)));

        settle();

        verify(ticketFeignClient).settleReserve(Map.of("auctionId", AUCTION_ID, "winnerId", WINNER_ID,
                "ticketTypeId", TICKET_TYPE_ID, "quantity", 1));
        verify(orderFeignClient).createAuctionOrder(Map.of("auctionId", AUCTION_ID, "winnerId", WINNER_ID,
                "amount", AMOUNT));
    }

    @ParameterizedTest(name = "ticket-service answers {0}")
    @ValueSource(ints = {400, 404, 409})
    void noTicket_isARefusal(int status) {
        when(ticketFeignClient.settleReserve(any())).thenThrow(answered(status));

        assertThatThrownBy(this::settle).isInstanceOf(SettlementRefusedException.class);

        verifyNoInteractions(orderFeignClient);
    }

    @ParameterizedTest(name = "ticket-service answers {0}")
    @ValueSource(ints = {500, 503})
    void ticketServiceInTrouble_isNotARefusal(int status) {
        when(ticketFeignClient.settleReserve(any())).thenThrow(answered(status));

        assertThatThrownBy(this::settle)
                .isInstanceOf(FeignException.class).isNotInstanceOf(SettlementRefusedException.class);

        verifyNoInteractions(orderFeignClient);
    }

    @Test
    @DisplayName("an answer without a reservation is no reservation, and no refusal either")
    void unreadableAnswer_isNotARefusal() {
        when(ticketFeignClient.settleReserve(any())).thenReturn(ApiResponse.success(Map.of()));

        assertThatThrownBy(this::settle)
                .isInstanceOf(IllegalStateException.class).isNotInstanceOf(SettlementRefusedException.class);

        verifyNoInteractions(orderFeignClient);
    }

    /** The winner's ticket is held by then. Giving up would leave it held for nobody. */
    @ParameterizedTest(name = "order-service answers {0}")
    @ValueSource(ints = {400, 409, 500, 503})
    void aFailedOrder_isNeverARefusal(int status) {
        ticketIsReserved();
        when(orderFeignClient.createAuctionOrder(any())).thenThrow(answered(status));

        assertThatThrownBy(this::settle)
                .isInstanceOf(FeignException.class).isNotInstanceOf(SettlementRefusedException.class);
    }

    @Test
    @DisplayName("an order-service answer that is not a success is a failure")
    void orderAnswerWithAnErrorCode() {
        ticketIsReserved();
        when(orderFeignClient.createAuctionOrder(any())).thenReturn(ApiResponse.error(500, "order db down"));

        assertThatThrownBy(this::settle).isInstanceOf(IllegalStateException.class);
    }

    @Test
    @DisplayName("a lot without a ticket type is refused without asking anybody")
    void noTicketType() {
        assertThatThrownBy(() -> settlementService.settle(AUCTION_ID, WINNER_ID, AMOUNT, null))
                .isInstanceOf(SettlementRefusedException.class);

        verifyNoInteractions(ticketFeignClient, orderFeignClient);
    }
}
