-- Deltas from cumulative counters with counter_diff ("Deltas from cumulative counters
-- with counter_diff" section).
--
-- The statements use inline SNMP-like sample data, so they need no tables. Replace the
-- snmp CTE with your own table of cumulative counters.

-- 1. Bytes and Mbit/s for each 5-minute sample of a firewall interface. The 4.4 GB at
--    02:15 is the spike.
WITH snmp AS (
  SELECT * FROM VALUES
    ('fw-edge-1', TIMESTAMP'2026-11-01 02:00:00', 9200000000),
    ('fw-edge-1', TIMESTAMP'2026-11-01 02:05:00', 9260000000),
    ('fw-edge-1', TIMESTAMP'2026-11-01 02:10:00', 9330000000),
    ('fw-edge-1', TIMESTAMP'2026-11-01 02:15:00', 13710000000),
    ('fw-edge-1', TIMESTAMP'2026-11-01 02:20:00', 13780000000)
  AS t(device, ts, out_octets)
)
FROM snmp
|> EXTEND counter_diff(out_octets) OVER (PARTITION BY device ORDER BY ts) AS delta
|> EXTEND round(delta * 8 / 300 / 1e6, 1) AS mbit_per_s
|> SELECT device, ts, out_octets, delta, mbit_per_s
|> ORDER BY ts
;

-- 2. A reset that the value alone does not show. The firewall restarted at 02:07:30 and
--    sent 4.3 GB before the next sample. With the start_time argument (the boot time),
--    counter_diff returns NULL for this row, and the coalesce uses the new value as the
--    amount of data since the reset.
WITH snmp AS (
  SELECT * FROM VALUES
    ('fw-edge-2', TIMESTAMP'2026-11-01 02:00:00', TIMESTAMP'2026-10-28 11:00:00', 4100000000),
    ('fw-edge-2', TIMESTAMP'2026-11-01 02:05:00', TIMESTAMP'2026-10-28 11:00:00', 4150000000),
    ('fw-edge-2', TIMESTAMP'2026-11-01 02:10:00', TIMESTAMP'2026-11-01 02:07:30', 4300000000),
    ('fw-edge-2', TIMESTAMP'2026-11-01 02:15:00', TIMESTAMP'2026-11-01 02:07:30', 4350000000)
  AS t(device, ts, boot_time, out_octets)
)
SELECT ts, boot_time, out_octets,
       counter_diff(out_octets) OVER w AS value_only,
       counter_diff(out_octets, boot_time) OVER w AS with_boot_time,
       coalesce(counter_diff(out_octets, boot_time) OVER w,
                IF(boot_time > lag(boot_time) OVER w, out_octets, NULL)) AS since_reset
FROM snmp
WINDOW w AS (PARTITION BY device ORDER BY ts)
ORDER BY ts
;

-- 3. NULL values and a decrease of the value. A decrease returns NULL, a NULL value
--    returns NULL, and the next row is compared with the last non-NULL value.
SELECT ts, bytes_total,
       counter_diff(bytes_total) OVER (ORDER BY ts) AS delta
FROM VALUES (1, 1000), (2, 1500), (3, 1500), (4, 200), (5, 900), (6, NULL), (7, 1200)
  AS t(ts, bytes_total)
ORDER BY ts
