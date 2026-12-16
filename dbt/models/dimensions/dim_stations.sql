{{ config(materialized='table') }}

select
    station_id,
    station_name,
    city,
    state_code,
    coast,
    latitude,
    longitude
from {{ ref('noaa_stations') }}
