WITH ventanas(orden, periodo, duracion) AS (
    VALUES
        (1, 'Ultimo dia del corte', INTERVAL '1 day'),
        (2, 'Un mes',               INTERVAL '1 month'),
        (3, 'Seis meses',           INTERVAL '6 months'),
        (4, 'Un año',               INTERVAL '1 year')
),
rangos AS (
    SELECT orden, periodo,
           (DATE '2026-12-09' - duracion)::date AS desde,
           DATE '2026-12-09' AS hasta_exclusivo
    FROM ventanas
),
estaciones(station_id) AS (
    SELECT station_id FROM dev_tides.dim_stations
)
SELECT r.periodo, e.station_id,
       r.desde, r.hasta_exclusivo - 1 AS hasta,
       count(g.date_utc) AS dias_cargados,
       r.hasta_exclusivo - r.desde AS dias_esperados,
       coalesce(sum(g.paired_count), 0) AS pares_validos,
       round(
           100.0 * coalesce(sum(g.paired_count), 0)
           / (240 * (r.hasta_exclusivo - r.desde)), 2
       ) AS cobertura_pct
FROM rangos AS r
CROSS JOIN estaciones AS e
LEFT JOIN dev_tides.gold_noaa_tides_daily AS g
    ON g.station_id = e.station_id
    AND g.date_utc >= r.desde
    AND g.date_utc < r.hasta_exclusivo
GROUP BY r.orden, r.periodo, e.station_id, r.desde, r.hasta_exclusivo
ORDER BY r.orden, e.station_id;
