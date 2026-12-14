-- Ejecutar con el esquema asignado seleccionado como esquema activo.
WITH corte AS (
    SELECT DATE '2026-12-09' AS hasta_exclusivo
),
rangos AS (
    SELECT 1 AS orden, 'Ultimo dia del corte' AS periodo,
           DATEADD(day, -1, hasta_exclusivo)::date AS desde, hasta_exclusivo
    FROM corte
    UNION ALL
    SELECT 2, 'Un mes', DATEADD(month, -1, hasta_exclusivo)::date, hasta_exclusivo
    FROM corte
    UNION ALL
    SELECT 3, 'Seis meses', DATEADD(month, -6, hasta_exclusivo)::date, hasta_exclusivo
    FROM corte
    UNION ALL
    SELECT 4, 'Un año', DATEADD(year, -1, hasta_exclusivo)::date, hasta_exclusivo
    FROM corte
),
estaciones AS (
    SELECT '8518750' AS station_id
    UNION ALL SELECT '9414290'
)
SELECT r.periodo, e.station_id,
       r.desde, DATEADD(day, -1, r.hasta_exclusivo)::date AS hasta,
       COUNT(g.date_utc) AS dias_cargados,
       DATEDIFF(day, r.desde, r.hasta_exclusivo) AS dias_esperados,
       COALESCE(SUM(g.paired_count), 0) AS pares_validos,
       ROUND(
           100.0 * COALESCE(SUM(g.paired_count), 0)
           / (240 * DATEDIFF(day, r.desde, r.hasta_exclusivo)), 2
       ) AS cobertura_pct
FROM rangos AS r
CROSS JOIN estaciones AS e
LEFT JOIN gold_noaa_tides_daily AS g
    ON g.station_id = e.station_id
    AND g.date_utc >= r.desde
    AND g.date_utc < r.hasta_exclusivo
GROUP BY r.orden, r.periodo, e.station_id, r.desde, r.hasta_exclusivo
ORDER BY r.orden, e.station_id;
