package com.auction.order.repository;

import com.auction.order.domain.entity.Order;
import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Options;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

public interface OrderMapper extends BaseMapper<Order> {

    // The database computes auction_id, and it is named here all the same: on a table that was
    // never given the column, and so has no unique key on it either, this fails. insert() would
    // go through, and a repeated request would quietly make a second order.
    @Insert("INSERT INTO orders (user_id, type, reference_id, amount, status, created_at, auction_id) "
            + "VALUES (#{userId}, #{type}, #{referenceId}, #{amount}, #{status}, #{createdAt}, DEFAULT)")
    @Options(useGeneratedKeys = true, keyProperty = "id")
    int insertForAuction(Order order);

    // A locking read, because it is for a transaction that has just run into the unique key on
    // auction_id: it sees the committed row whatever that transaction's snapshot looks like.
    @Select("SELECT * FROM orders WHERE auction_id = #{auctionId} FOR SHARE")
    Order findByAuctionIdForShare(@Param("auctionId") Long auctionId);

    @Update("UPDATE orders SET status = #{status} WHERE id = #{id} AND status = #{expectedStatus}")
    int compareAndSetStatus(@Param("id") Long id,
                            @Param("expectedStatus") String expectedStatus,
                            @Param("status") String status);
}
