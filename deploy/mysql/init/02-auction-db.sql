CREATE DATABASE IF NOT EXISTS `auction_db` DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;

USE `auction_db`;

CREATE TABLE IF NOT EXISTS `auction` (
    `id` BIGINT NOT NULL AUTO_INCREMENT,
    `event_name` VARCHAR(200) NOT NULL,
    `description` VARCHAR(1000) DEFAULT NULL,
    `ticket_type_id` BIGINT DEFAULT NULL,
    `starting_price` DECIMAL(10, 2) NOT NULL,
    `current_highest_bid` DECIMAL(10, 2) DEFAULT NULL,
    `current_highest_bidder_id` BIGINT DEFAULT NULL,
    -- A lot that closed with a winner is SETTLING until the winner's order exists, then SETTLED.
    -- SETTLEMENT_FAILED: no ticket could be had for it, and nothing goes on by itself.
    `status` ENUM('PENDING', 'ACTIVE', 'SETTLED', 'EXPIRED', 'SETTLING', 'SETTLEMENT_FAILED')
        NOT NULL DEFAULT 'PENDING',
    `start_time` DATETIME NOT NULL,
    `end_time` DATETIME NOT NULL,
    `winner_id` BIGINT DEFAULT NULL,
    -- How far a settlement has got (docs/adr/0010): the attempts so far, when the next one is
    -- due, and since when ticket-service has been refusing without a break. In UTC and read off
    -- the database's own clock, the one clock that all instances of the service share.
    `settle_attempts` INT NOT NULL DEFAULT 0,
    `settle_next_at` DATETIME(3) DEFAULT NULL,
    `settle_refused_since` DATETIME(3) DEFAULT NULL,
    `created_at` DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    `updated_at` DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
    PRIMARY KEY (`id`),
    INDEX `idx_auction_status_start_time` (`status`, `start_time`),
    INDEX `idx_auction_status_end_time` (`status`, `end_time`),
    INDEX `idx_auction_status_settle_next_at` (`status`, `settle_next_at`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `bid` (
    `id` BIGINT NOT NULL AUTO_INCREMENT,
    `auction_id` BIGINT NOT NULL,
    `user_id` BIGINT NOT NULL,
    `username` VARCHAR(50) NOT NULL DEFAULT '',
    `amount` DECIMAL(10, 2) NOT NULL,
    `bid_time` DATETIME(3) NOT NULL,
    `event_id` VARCHAR(40) NOT NULL,
    `created_at` DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    PRIMARY KEY (`id`),
    UNIQUE KEY `uk_bid_event_id` (`event_id`),
    INDEX `idx_bid_auction_created` (`auction_id`, `created_at` DESC),
    INDEX `idx_bid_user_id` (`user_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
