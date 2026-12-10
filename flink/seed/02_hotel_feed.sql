-- =====================================================================================
-- Connection Guardian · seed · 02 · Partner hotel availability
--
-- The fully managed Datagen Source connector "partner-hotel-availability"
-- (connectors/partner-hotel-datagen.json) stands in for the partner hotels' availability
-- feed: it writes {hotel_name, available_rooms} to partner_hotel_feed. Flink turns that
-- into hotel_inventory (latest per hotel, with the contracted nightly rate), which the
-- agent reads through Lightning Tables when passengers need an overnight stay.
-- =====================================================================================

INSERT INTO hotel_inventory
SELECT
  `hotel_name`                                          AS `key`,
  `available_rooms`,
  CAST(CASE `hotel_name`
         WHEN 'SFO Airport Marriott Waterfront' THEN 229
         WHEN 'Hilton SFO Airport Bayfront'     THEN 249
         WHEN 'Westin SFO Airport'              THEN 279
         ELSE 329
       END AS DECIMAL(10, 2))                           AS `nightly_rate`,
  CAST(`$rowtime` AS TIMESTAMP(6))                      AS `as_of`
FROM `partner_hotel_feed`;
