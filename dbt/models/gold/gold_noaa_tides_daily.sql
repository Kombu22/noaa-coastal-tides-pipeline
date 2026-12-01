select
    station_id,
    (timestamp_utc at time zone 'UTC')::date as date_utc,
    count(*) as expected_count,
    count(observed_m) as observed_count,
    count(predicted_m) as predicted_count,
    count(deviation_m) as paired_count,
    round(100.0 * count(deviation_m) / count(*), 2) as coverage_pct,
    round(avg(deviation_m), 4) as mean_deviation_m,
    round(avg(abs(deviation_m)), 4) as mean_absolute_deviation_m
from {{ ref('silver_noaa_tides') }}
group by
    station_id,
    (timestamp_utc at time zone 'UTC')::date