-- Usar el esquema de dbt como esquema activo en Redshift o PostgreSQL.
-- 1. Muestra las mareas del dia aunque falten datos del clima.
select date_utc, station_id, city, coast, paired_count, coverage_pct,
       weather_hours, complete_weather_hours,
       round(mean_absolute_deviation_m * 100, 2) as desvio_absoluto_cm,
       mean_wind_kmh, mean_pressure_hpa, mean_temperature_c, total_precipitation_mm
from gold_tides_weather_daily
where date_utc = date '2024-01-15'
order by coast, city;

-- 2. Para cada estacion comparo el desvio de los dias con viento por encima del promedio
-- con el de los demas dias. Hago lo mismo con la presion y uso solo dias completos.
with days as (
    select station_id, city, date_utc, mean_absolute_deviation_m * 100 as mae_cm,
           mean_wind_kmh, mean_pressure_hpa,
           avg(mean_wind_kmh) over (partition by station_id) as wind_ref,
           avg(mean_pressure_hpa) over (partition by station_id) as pressure_ref
    from gold_tides_weather_daily
    where date_utc between date '2025-12-09' and date '2026-12-08'
      and paired_count = 240 and complete_weather_hours = 24
),
contrasts as (
    select station_id, city, 'Viento' as variable, mae_cm,
           mean_wind_kmh as value_day, wind_ref as baseline
    from days
    union all
    select station_id, city, 'Presion', mae_cm, mean_pressure_hpa, pressure_ref
    from days
)
select station_id, city, variable,
       count(case when value_day <= baseline then 1 end) as dias_hasta_media,
       count(case when value_day > baseline then 1 end) as dias_sobre_media,
       round(avg(case when value_day <= baseline then mae_cm end), 2) as desvio_hasta_media_cm,
       round(avg(case when value_day > baseline then mae_cm end), 2) as desvio_sobre_media_cm
from contrasts
group by station_id, city, variable
order by city, variable;
