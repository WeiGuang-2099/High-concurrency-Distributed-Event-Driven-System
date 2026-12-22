package com.auction.auction.repository;

import com.auction.auction.domain.entity.Auction;
import com.auction.auction.domain.enums.AuctionStatus;
import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.time.LocalDateTime;
import java.util.List;

@Mapper
public interface AuctionMapper extends BaseMapper<Auction> {

    @Select("SELECT * FROM auction WHERE status = #{status} AND start_time <= #{now} LIMIT 100")
    List<Auction> findReadyToActivate(@Param("status") String status, @Param("now") LocalDateTime now);

    @Select("SELECT * FROM auction WHERE status = #{status} AND end_time <= #{now} LIMIT 100")
    List<Auction> findReadyToExpire(@Param("status") String status, @Param("now") LocalDateTime now);

    @Select("SELECT * FROM auction WHERE status = #{status}")
    List<Auction> findByStatus(@Param("status") String status);

    @Update("UPDATE auction SET status = #{newStatus} WHERE id = #{id} AND status = #{expectedStatus}")
    int compareAndSetStatus(@Param("id") Long id,
                            @Param("expectedStatus") String expectedStatus,
                            @Param("newStatus") String newStatus);

    // The highest-bid columns are normally filled by the bid persistor, which can be behind
    // at the close. The result is written whole here, so a closed row never shows the
    // winning amount next to an earlier bidder, or next to none. It is also all that the
    // settlement has to go by afterwards.
    @Update("UPDATE auction SET status = 'SETTLING', winner_id = #{winnerId}, " +
            "current_highest_bid = #{finalAmount}, current_highest_bidder_id = #{winnerId} " +
            "WHERE id = #{id} AND status = 'ACTIVE'")
    int markSettling(@Param("id") Long id,
                     @Param("winnerId") Long winnerId,
                     @Param("finalAmount") java.math.BigDecimal finalAmount);

    // The statements below keep the settlement's books. All of them tell the time by the
    // database, because instances compare what they read with what another one wrote.

    @Select("SELECT * FROM auction WHERE status = 'SETTLING' " +
            "AND (settle_next_at IS NULL OR settle_next_at <= UTC_TIMESTAMP(3)) " +
            "ORDER BY settle_next_at LIMIT 100")
    List<Auction> findDueForSettlement();

    // Counted before the attempt is made, so that one that ends in a crash counts too. The
    // count also names the attempt: a claim works only on the count it was read with, and an
    // attempt can report only while the count is still its own.
    //
    // A lot is asked for once a minute at least. If this one has been due for longer, nobody
    // was there to ask, and a run of refusals from before that says nothing any more. (MySQL
    // assigns from left to right, so settle_next_at is still the old one where it is compared.)
    @Update("UPDATE auction SET settle_attempts = settle_attempts + 1, " +
            "settle_refused_since = " +
            "IF(settle_next_at >= UTC_TIMESTAMP(3) - INTERVAL 5 MINUTE, settle_refused_since, NULL), " +
            "settle_next_at = UTC_TIMESTAMP(3) + INTERVAL #{claimSeconds} SECOND " +
            "WHERE id = #{id} AND status = 'SETTLING' AND settle_attempts = #{attemptsSoFar}")
    int claimSettlement(@Param("id") Long id,
                        @Param("attemptsSoFar") int attemptsSoFar,
                        @Param("claimSeconds") int claimSeconds);

    // Any attempt that got the order made may say so, also one that has lost its claim.
    @Update("UPDATE auction SET status = 'SETTLED', settle_next_at = NULL " +
            "WHERE id = #{id} AND status = 'SETTLING'")
    int markSettled(@Param("id") Long id);

    // Breaks a run of refusals too: while ticket-service cannot be asked, no hold on a ticket
    // can be seen to end.
    @Update("UPDATE auction SET settle_refused_since = NULL, " +
            "settle_next_at = UTC_TIMESTAMP(3) + INTERVAL #{waitSeconds} SECOND " +
            "WHERE id = #{id} AND status = 'SETTLING' AND settle_attempts = #{attempt}")
    int retryFailedSettlement(@Param("id") Long id,
                              @Param("attempt") int attempt,
                              @Param("waitSeconds") int waitSeconds);

    @Update("UPDATE auction SET settle_refused_since = COALESCE(settle_refused_since, UTC_TIMESTAMP(3)), " +
            "settle_next_at = UTC_TIMESTAMP(3) + INTERVAL #{waitSeconds} SECOND " +
            "WHERE id = #{id} AND status = 'SETTLING' AND settle_attempts = #{attempt}")
    int retryRefusedSettlement(@Param("id") Long id,
                               @Param("attempt") int attempt,
                               @Param("waitSeconds") int waitSeconds);

    // For an attempt that was refused. It is hopeless if the lot has no ticket type, or if the
    // refusals have gone on for this long.
    @Update("UPDATE auction SET status = 'SETTLEMENT_FAILED', settle_next_at = NULL " +
            "WHERE id = #{id} AND status = 'SETTLING' AND settle_attempts = #{attempt} " +
            "AND (ticket_type_id IS NULL " +
            "OR settle_refused_since <= UTC_TIMESTAMP(3) - INTERVAL #{refusedMinutes} MINUTE)")
    int failHopelessSettlement(@Param("id") Long id,
                               @Param("attempt") int attempt,
                               @Param("refusedMinutes") int refusedMinutes);

    default int markActive(Long id) {
        return compareAndSetStatus(id, AuctionStatus.PENDING.getValue(), AuctionStatus.ACTIVE.getValue());
    }

    default int markExpired(Long id) {
        return compareAndSetStatus(id, AuctionStatus.ACTIVE.getValue(), AuctionStatus.EXPIRED.getValue());
    }
}
