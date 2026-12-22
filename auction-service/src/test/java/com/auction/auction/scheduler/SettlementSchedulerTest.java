package com.auction.auction.scheduler;

import com.auction.auction.domain.entity.Auction;
import com.auction.auction.repository.AuctionMapper;
import com.auction.auction.service.SettlementRefusedException;
import com.auction.auction.service.SettlementService;
import com.auction.common.event.KafkaTopics;
import com.auction.common.event.auction.AuctionSettledEvent;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.kafka.core.KafkaTemplate;

import java.math.BigDecimal;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * What becomes of an attempt. That a lot really gets to its order, across outages and with
 * the real statements, is SettlementRecoveryIT's business; these are the branches that need
 * a second instance or an exact count to reach.
 */
@ExtendWith(MockitoExtension.class)
@DisplayName("SettlementScheduler - one attempt after another")
class SettlementSchedulerTest {

    private static final Long AUCTION_ID = 42L;
    private static final BigDecimal AMOUNT = new BigDecimal("150.00");

    @Mock private AuctionMapper auctionMapper;
    @Mock private SettlementService settlementService;
    @Mock private KafkaTemplate<String, Object> kafkaTemplate;

    private SettlementScheduler scheduler;

    @BeforeEach
    void setUp() {
        scheduler = new SettlementScheduler(auctionMapper, settlementService, kafkaTemplate);
    }

    private static Auction lot(Long id, int attemptsSoFar) {
        Auction auction = new Auction();
        auction.setId(id);
        auction.setWinnerId(9L);
        auction.setCurrentHighestBid(AMOUNT);
        auction.setTicketTypeId(77L);
        auction.setSettleAttempts(attemptsSoFar);
        return auction;
    }

    private void due(Auction... lots) {
        when(auctionMapper.findDueForSettlement()).thenReturn(List.of(lots));
    }

    private void claimed(Long id, int attemptsSoFar) {
        when(auctionMapper.claimSettlement(eq(id), eq(attemptsSoFar), anyInt())).thenReturn(1);
    }

    @Test
    @DisplayName("the order exists: the lot is settled, and then announced")
    void success() {
        due(lot(AUCTION_ID, 0));
        claimed(AUCTION_ID, 0);
        when(auctionMapper.markSettled(AUCTION_ID)).thenReturn(1);

        scheduler.settleDue();

        verify(settlementService).settle(AUCTION_ID, 9L, AMOUNT, 77L);
        ArgumentCaptor<Object> event = ArgumentCaptor.forClass(Object.class);
        verify(kafkaTemplate).send(eq(KafkaTopics.AUCTION_EVENTS), eq("42"), event.capture());
        assertThat(event.getValue()).isInstanceOfSatisfying(AuctionSettledEvent.class, settled -> {
            assertThat(settled.getAuctionId()).isEqualTo(AUCTION_ID);
            assertThat(settled.getWinnerId()).isEqualTo(9L);
            assertThat(settled.getFinalAmount()).isEqualByComparingTo(AMOUNT);
        });
    }

    @Test
    @DisplayName("another instance claimed the lot first: this one leaves it alone")
    void claimLost() {
        due(lot(AUCTION_ID, 3));
        when(auctionMapper.claimSettlement(eq(AUCTION_ID), eq(3), anyInt())).thenReturn(0);

        scheduler.settleDue();

        verifyNoInteractions(settlementService, kafkaTemplate);
    }

    @Test
    @DisplayName("another instance settled the lot in the meantime: it is announced once, not twice")
    void settledByAnother() {
        due(lot(AUCTION_ID, 0));
        claimed(AUCTION_ID, 0);
        when(auctionMapper.markSettled(AUCTION_ID)).thenReturn(0);

        scheduler.settleDue();

        verifyNoInteractions(kafkaTemplate);
    }

    @ParameterizedTest(name = "attempt {0} fails: the next one is {1} s later")
    @CsvSource({"1, 1", "2, 2", "3, 4", "6, 32", "7, 60", "8, 60", "40, 60"})
    void theWaitDoublesUpToAMinute(int attempt, int seconds) {
        due(lot(AUCTION_ID, attempt - 1));
        claimed(AUCTION_ID, attempt - 1);
        doThrow(new IllegalStateException("order-service is down"))
                .when(settlementService).settle(anyLong(), anyLong(), any(), anyLong());

        scheduler.settleDue();

        verify(auctionMapper).retryFailedSettlement(AUCTION_ID, attempt, seconds);
        verify(auctionMapper, never()).markSettled(anyLong());
        verifyNoInteractions(kafkaTemplate);
    }

    @Test
    @DisplayName("a refusal is asked about again while a ticket can still turn up")
    void refused() {
        due(lot(AUCTION_ID, 2));
        claimed(AUCTION_ID, 2);
        doThrow(new SettlementRefusedException("Out of stock"))
                .when(settlementService).settle(anyLong(), anyLong(), any(), anyLong());
        when(auctionMapper.failHopelessSettlement(eq(AUCTION_ID), eq(3), anyInt())).thenReturn(0);

        scheduler.settleDue();

        verify(auctionMapper).retryRefusedSettlement(AUCTION_ID, 3, 4);
        // The other kind of retry would start the period of refusals again, every time.
        verify(auctionMapper, never()).retryFailedSettlement(anyLong(), anyInt(), anyInt());
    }

    @Test
    @DisplayName("a refusal is final only after every unpaid hold on a ticket has lapsed")
    void refusedForGood() {
        due(lot(AUCTION_ID, 40));
        claimed(AUCTION_ID, 40);
        doThrow(new SettlementRefusedException("Out of stock"))
                .when(settlementService).settle(anyLong(), anyLong(), any(), anyLong());
        ArgumentCaptor<Integer> minutes = ArgumentCaptor.forClass(Integer.class);
        when(auctionMapper.failHopelessSettlement(eq(AUCTION_ID), eq(41), minutes.capture())).thenReturn(1);

        scheduler.settleDue();

        // ticket-service lets a buyer hold a ticket for 30 minutes without paying.
        assertThat(minutes.getValue()).isGreaterThan(30);
        verify(auctionMapper, never()).retryRefusedSettlement(anyLong(), anyInt(), anyInt());
        verifyNoInteractions(kafkaTemplate);
    }

    @Test
    @DisplayName("a lot whose outcome cannot be recorded does not hold up the next one")
    void oneFailureDoesNotStopTheOthers() {
        due(lot(41L, 0), lot(AUCTION_ID, 0));
        claimed(41L, 0);
        claimed(AUCTION_ID, 0);
        when(auctionMapper.markSettled(41L)).thenThrow(new DataAccessResourceFailureException("MySQL is gone"));
        when(auctionMapper.markSettled(AUCTION_ID)).thenReturn(1);

        scheduler.settleDue();

        verify(kafkaTemplate).send(eq(KafkaTopics.AUCTION_EVENTS), eq("42"), any(AuctionSettledEvent.class));
    }
}
