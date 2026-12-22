package com.auction.ticket.repository;

import com.auction.ticket.domain.entity.Reservation;
import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

public interface ReservationMapper extends BaseMapper<Reservation> {

    @Select("SELECT * FROM reservation WHERE id = #{id} AND user_id = #{userId}")
    Reservation findByIdAndUserId(@Param("id") Long id, @Param("userId") Long userId);

    @Select("SELECT * FROM reservation WHERE id = #{id}")
    Reservation findById(@Param("id") Long id);

    // A locking read, because it is for a transaction that has just run into the unique key on
    // auction_id. The row can be younger than that transaction's snapshot, and a plain SELECT
    // would then not find it.
    @Select("SELECT * FROM reservation WHERE auction_id = #{auctionId} FOR SHARE")
    Reservation findByAuctionIdForShare(@Param("auctionId") Long auctionId);

    @Update("UPDATE reservation SET status = #{status} WHERE id = #{id} AND status = 'PENDING'")
    int updateStatusIfPending(@Param("id") Long id, @Param("status") String status);
}
