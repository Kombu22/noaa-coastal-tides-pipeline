select
    station_id,
    timestamp_utc,
    {{ weather_value('temperature_2m') }} as temperature_c,
    {{ weather_value('pressure_msl') }} as pressure_msl_hpa,
    {{ weather_value('wind_speed_10m') }} as wind_speed_kmh,
    {{ weather_value('precipitation') }} as precipitation_mm,
    {% if target.type == 'redshift' %}
        payload.source::varchar as model_source
    {% else %}
        payload ->> 'source' as model_source
    {% endif %}
from {{ source('raw', 'open_meteo') }}
where product = 'hourly'
