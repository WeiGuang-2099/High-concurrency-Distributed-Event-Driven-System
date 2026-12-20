package com.auction.auction.service;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;

import java.util.Arrays;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * How the answer of close_auction.lua is read. The script itself runs against a real Redis
 * in AuctionCloseIT; these cases are the answers that are awkward to provoke there.
 */
@ExtendWith(MockitoExtension.class)
@DisplayName("AuctionCloser - reading the closing snapshot")
class AuctionCloserTest {

    private static final Long AUCTION_ID = 42L;

    @Mock private StringRedisTemplate redis;
    @SuppressWarnings("rawtypes")
    @Mock private DefaultRedisScript<List> closeAuctionScript;

    private AuctionCloser closer;

    @BeforeEach
    void setUp() {
        closer = new AuctionCloser(redis, closeAuctionScript);
    }

    private void redisAnswers(Object... fields) {
        when(redis.execute(eq(closeAuctionScript), anyList())).thenReturn(Arrays.asList(fields));
    }

    @Test
    @DisplayName("a bidder in the snapshot is the winner, at the amount Redis holds")
    void snapshotWithBidder() {
        redisAnswers(1L, "9", "150.00", "1700000000123");

        ClosingSnapshot snapshot = closer.close(AUCTION_ID);

        assertThat(snapshot.found()).isTrue();
        assertThat(snapshot.hasBidder()).isTrue();
        assertThat(snapshot.bidderId()).isEqualTo(9L);
        assertThat(snapshot.amount()).isEqualByComparingTo("150.00");
        assertThat(snapshot.bidTimeMillis()).isEqualTo(1700000000123L);
    }

    @Test
    @DisplayName("the script is given this auction's status key and highest hash, in that order")
    void passesTheAuctionsKeys() {
        redisAnswers(1L, "", "100.00", "0");

        closer.close(AUCTION_ID);

        @SuppressWarnings("unchecked")
        ArgumentCaptor<List<String>> keys = ArgumentCaptor.forClass(List.class);
        verify(redis).execute(eq(closeAuctionScript), keys.capture());
        assertThat(keys.getValue()).containsExactly("auction:42:status", "auction:42:highest");
    }

    @Test
    @DisplayName("an empty bidder means the auction ran and nobody bid")
    void snapshotWithoutBidder() {
        redisAnswers(1L, "", "100.00", "0");

        ClosingSnapshot snapshot = closer.close(AUCTION_ID);

        assertThat(snapshot.found()).isTrue();
        assertThat(snapshot.hasBidder()).isFalse();
        assertThat(snapshot.amount()).isEqualByComparingTo("100.00");
    }

    @Test
    @DisplayName("no state in Redis is reported as not found, not as nobody bid")
    void redisHasNoState() {
        redisAnswers(0L, "", "", "");

        ClosingSnapshot snapshot = closer.close(AUCTION_ID);

        assertThat(snapshot.found()).isFalse();
        assertThat(snapshot.hasBidder()).isFalse();
        assertThat(snapshot.amount()).isNull();
    }

    @Test
    @DisplayName("a hash that exists but cannot be read is an error, not an empty auction")
    void unreadableSnapshot() {
        redisAnswers(1L, "9", "", "1700000000123");

        assertThatThrownBy(() -> closer.close(AUCTION_ID))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("auction 42");
    }

    @Test
    @DisplayName("no answer from Redis is an error")
    void noAnswer() {
        when(redis.execute(eq(closeAuctionScript), anyList())).thenReturn(null);

        assertThatThrownBy(() -> closer.close(AUCTION_ID))
                .isInstanceOf(IllegalStateException.class);
    }
}
