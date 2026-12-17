-- Valida que cada estacion tenga un registro por hora y que el viento y la lluvia no sean negativos.
select station_id, date_trunc('day', timestamp_utc at time zone 'UTC') as day_utc
from {{ ref('silver_weather_hourly') }}
group by 1, 2
having count(*) <> 24
    or count(distinct date_trunc('hour', timestamp_utc)) <> 24
    or sum(case when timestamp_utc <> date_trunc('hour', timestamp_utc) then 1 else 0 end) > 0
    or min(wind_speed_kmh) < 0
    or min(precipitation_mm) < 0
