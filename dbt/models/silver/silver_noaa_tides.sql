with raw_tides as (
    select
        station_id,
        product,
        timestamp_utc,
        {% if target.type == 'redshift' %}
        nullif(trim(payload.v::varchar), '')::numeric(18, 6) as height_m
        {% else %}
        nullif(trim(payload ->> 'v'), '')::numeric as height_m
        {% endif %}
    from {{ source('raw', 'noaa_tides') }}
),

station_days as (
    select distinct
        station_id,
        date_trunc('day', timestamp_utc at time zone 'UTC') as midnight_utc
    from raw_tides
),

{% if target.type == 'redshift' %}
digits as (
    select 0 as n union all select 1 union all select 2 union all select 3
    union all select 4 union all select 5 union all select 6 union all select 7
    union all select 8 union all select 9
),

slots as (
    select ones.n + 10 * tens.n + 100 * hundreds.n as slot
    from digits as ones
    cross join digits as tens
    cross join digits as hundreds
    where ones.n + 10 * tens.n + 100 * hundreds.n < 240
),

time_grid as (
    select
        station_days.station_id,
        dateadd(minute, 6 * slots.slot, station_days.midnight_utc)
            at time zone 'UTC' as timestamp_utc
    from station_days
    cross join slots
)
{% else %}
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
{% endif %}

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
