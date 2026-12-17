select station_id, date_utc
from {{ ref('gold_tides_weather_daily') }}
group by 1, 2
having count(*) <> 1
    or count(city) <> 1 or count(coast) <> 1
    or max(weather_hours) > 24
    or max(complete_weather_hours) > max(weather_hours)
    or max(paired_count) > max(expected_count)
    or (max(complete_weather_hours) = 24 and
        (count(mean_temperature_c) + count(mean_pressure_hpa)
         + count(mean_wind_kmh) + count(total_precipitation_mm)) <> 4)
    or (max(weather_hours) < 24 and
        (count(mean_temperature_c) + count(mean_pressure_hpa)
         + count(mean_wind_kmh) + count(total_precipitation_mm)) > 0)
