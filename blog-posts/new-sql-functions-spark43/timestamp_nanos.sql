-- Nanosecond timestamps with timestamp_nanos ("Nanosecond timestamps with
-- timestamp_nanos" section). The statements need no data.
--
-- The result type is TIMESTAMP_LTZ(9). PySpark 4.3 cannot read this type into Python
-- (collect() fails with CANNOT_PARSE_DATATYPE), so cast the value to STRING or BIGINT
-- before you collect it.

SELECT timestamp_nanos(1762160000123456789)                       AS ts,      -- 2025-11-03 08:53:20.123456789
       typeof(timestamp_nanos(1762160000123456789))               AS ts_type, -- timestamp_ltz(9)
       unix_nanos(timestamp_nanos(1762160000123456789))           AS nanos    -- 1762160000123456789
