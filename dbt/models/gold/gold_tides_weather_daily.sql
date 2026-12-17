with weather as (
    select
        station_id,
        (timestamp_utc at time zone 'UTC')::date as date_utc,
        count(*) as weather_hours,
        count(case when temperature_c is not null and pressure_msl_hpa is not null
                    and wind_speed_kmh is not null and precipitation_mm is not null
                   then 1 end) as complete_weather_hours,
        case when count(temperature_c) = 24 then round(avg(temperature_c), 2) end as mean_temperature_c,
        case when count(pressure_msl_hpa) = 24 then round(avg(pressure_msl_hpa), 2) end as mean_pressure_hpa,
        case when count(wind_speed_kmh) = 24 then round(avg(wind_speed_kmh), 2) end as mean_wind_kmh,
        case when count(precipitation_mm) = 24 then sum(precipitation_mm) end as total_precipitation_mm
    from {{ ref('silver_weather_hourly') }}
    group by 1, 2
)

select
    t.station_id, t.date_utc, s.city, s.coast,
    t.expected_count, t.observed_count, t.predicted_count,
    t.paired_count, t.coverage_pct, t.mean_deviation_m, t.mean_absolute_deviation_m,
    coalesce(w.weather_hours, 0) as weather_hours,
    coalesce(w.complete_weather_hours, 0) as complete_weather_hours,
    w.mean_temperature_c, w.mean_pressure_hpa, w.mean_wind_kmh, w.total_precipitation_mm
from {{ ref('gold_noaa_tides_daily') }} t
left join weather w on t.station_id = w.station_id and t.date_utc = w.date_utc
left join {{ ref('dim_stations') }} s on t.station_id = s.station_id
