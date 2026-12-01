with raw_tides as (
    select
        station_id,
        product,
        timestamp_utc,
        nullif(trim(payload ->> 'v'), '')::numeric as height_m
    from {{ source('raw', 'noaa_tides') }}
),

station_days as (
    select distinct
        station_id,
        date_trunc('day', timestamp_utc at time zone 'UTC') as midnight_utc
    from raw_tides
),

time_grid as (
    select
        station_days.station_id,
        marks.mark_utc at time zone 'UTC' as timestamp_utc
    from station_days
    cross join lateral generate_series(
        station_days.midnight_utc,
        station_days.midnight_utc + interval '23 hours 54 minutes',
        interval '6 minutes'
    ) as marks(mark_utc)
)

select
    time_grid.station_id,
    time_grid.timestamp_utc,
    observed.height_m as observed_m,
    predicted.height_m as predicted_m,
    observed.height_m - predicted.height_m as deviation_m
from time_grid
left join raw_tides as observed
    on time_grid.station_id = observed.station_id
    and time_grid.timestamp_utc = observed.timestamp_utc
    and observed.product = 'water_level'
left join raw_tides as predicted
    on time_grid.station_id = predicted.station_id
    and time_grid.timestamp_utc = predicted.timestamp_utc
    and predicted.product = 'predictions'