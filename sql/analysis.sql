-- ============================================================
-- ANÁLISIS DE DATOS - NYC TAXI PIPELINE
-- Fuente: capa de servicio MySQL (datos agregados de gold)
-- Periodo analizado: Enero, Febrero y Marzo 2024
-- ============================================================




-- ============================================================
-- 1. Ingresos totales por mes
-- Pregunta: ¿Que mes generó mas ingresos en el trimestre?
-- ============================================================
USE nyc_taxi;

SELECT
	month,
    SUM(total_revenue) AS total_revenue,
    SUM(trip_count) AS trip_count
FROM metrics_by_hour
GROUP BY month
ORDER BY month;

-- ============================================================
-- 2. Promedio diario de viajes e ingresos por mes
-- Pregunta: Neutralizando la cantidad de dias de cada mes,
-- ¿Que mes tuvo mayor actividad diaria promedio?
-- ============================================================
SELECT
	MONTH(pickup_date) AS month,
    COUNT(*) AS dias_del_mes,
    SUM(trip_count) AS viajes_totales,
    AVG(trip_count) AS viajes_promedio_dia,
    AVG(total_revenue) AS ingreso_promedio_dia
FROM metrics_by_day
GROUP BY MONTH(pickup_date)
ORDER BY month;

-- ============================================================
-- 3. Actividad por día de la semana
-- Pregunta: ¿Qué días de la semana concentran más viajes
-- e ingresos? ¿Los fines de semana rinden más?
-- ============================================================
SELECT
	DAYOFWEEK(pickup_date) AS dia_num,
    DAYNAME(pickup_date) AS dia_semana,
    SUM(trip_count) AS viajes_totales,
    AVG(trip_count) AS viajes_promedio,
    AVG(total_revenue) AS ingreso_promedio
FROM metrics_by_day
GROUP BY DAYOFWEEK(pickup_date), DAYNAME(pickup_date)
ORDER BY dia_num;

-- ============================================================
-- 4. Actividad por día de la semana, comparada entre meses
-- Pregunta: ¿El patrón semanal se mantiene entre meses?
-- ¿Los mismos días crecen en marzo respecto a enero/febrero?
-- ============================================================
SELECT
	MONTH(pickup_date) AS month,
    DAYOFWEEK(pickup_date) AS dia_num,
    DAYNAME(pickup_date) AS dia_semana,
    AVG(trip_count) AS viajes_promedio
FROM metrics_by_day
GROUP BY MONTH(pickup_date), DAYOFWEEK(pickup_date), DAYNAME(pickup_date)
ORDER BY month, dia_num;

-- ============================================================
-- 5. Top 10 zonas por ingreso total (trimestre completo)
-- Pregunta: ¿Qué zonas generan más ingresos en el período?
-- ============================================================
SELECT
	z.zone,
    z.borough,
    SUM(m.trip_count) AS viajes_totales,
    SUM(m.total_revenue) AS ingreso_total,
    SUM(m.total_revenue) / SUM(m.trip_count) AS ingreso_por_viaje
FROM metrics_by_zone AS m
JOIN zones AS z ON m.PULocationID = z.LocationID
GROUP BY z.zone, z.borough
ORDER BY ingreso_total DESC
LIMIT 10

-- ============================================================
-- 6. Análisis por borough (barrio grande)
-- Pregunta: ¿Cuánto aporta cada borough en viajes e ingresos?
-- ¿Cuál tiene mejor ingreso por viaje?
-- ============================================================
SELECT
	z.borough,
    SUM(m.trip_count) AS viajes_totales,
    SUM(m.total_revenue) AS ingreso_total,
    SUM(m.total_revenue) / SUM(m.trip_count) AS ingreso_por_viaje
FROM metrics_by_zone AS m
JOIN zones AS z ON m.PULocationID = z.LocationID
GROUP BY z.borough
ORDER BY ingreso_total DESC;

-- ============================================================
-- Investigación: viajes con borough NULL
-- ¿Qué PULocationID no tienen borough asignado en zones?
-- ============================================================
SELECT
	m.PULocationID,
    z.zone,
    z.borough,
    SUM(trip_count) AS viajes_totales
FROM metrics_by_zone AS m
JOIN zones AS z ON m.PULocationID = z.LocationID
WHERE z.borough IS NULL
GROUP BY m.PULocationID, z.zone, z.borough
ORDER BY viajes_totales DESC;

-- ============================================================
-- 7. Propina promedio por hora del día
-- Pregunta: ¿A qué horas del día la gente deja más propina?
-- ============================================================
SELECT
	pickup_hour,
    AVG(avg_tip) AS propina_promedio,
    AVG(avg_fare) AS tarifa_promedio,
    AVG(avg_tip) / AVG(avg_fare) *100 AS propina_pct
FROM metrics_by_hour
GROUP BY pickup_hour
ORDER BY pickup_hour;

-- ============================================================
-- 8. Propina promedio por día de la semana
-- Pregunta: ¿La gente deja más propina los fines de semana?
-- ============================================================
SELECT
	DAYOFWEEK(pickup_date) AS dia_num,
    DAYNAME(pickup_date) AS dia_semana,
    AVG(avg_tip) AS propina_promedio,
    AVG(avg_fare) AS tarifa_promedio,
    AVG(avg_tip) / AVG(avg_fare) *100 AS propina_pct
FROM metrics_by_day
GROUP BY DAYOFWEEK(pickup_date), DAYNAME(pickup_date)
ORDER BY dia_num;

-- ============================================================
-- 9. Propina promedio: principio vs fin de mes
-- Pregunta: ¿La gente deja más propina a principio de mes
-- (recién cobrado) que a fin de mes?
-- ============================================================
SELECT
	CASE
		WHEN DAY(pickup_date) <= 10 THEN '1 - Principio (1-10)'
        WHEN DAY(pickup_date) <= 20 THEN '2 - Medio (11-20)'
        ELSE '3 - Fin (21-31)'
	END AS periodo_mes,
    AVG(avg_tip) AS propina_promedio,
    AVG(avg_fare) AS tarifa_promedio,
    AVG(avg_tip) / AVG(avg_fare) *100 AS propina_pct
FROM metrics_by_day
GROUP BY periodo_mes
ORDER BY periodo_mes;

-- ============================================================
-- 10. Actividad por hora del día (horas pico)
-- Pregunta: ¿En qué horas se concentra la mayor cantidad
-- de viajes e ingresos a lo largo del día?
-- ============================================================

SELECT
	pickup_hour,
    SUM(trip_count) AS viajes_totales,
    SUM(total_revenue) AS ingreso_total,
    AVG(avg_fare) AS tarifa_promedio
FROM metrics_by_hour
GROUP BY pickup_hour
ORDER BY viajes_totales DESC;

-- ============================================================
-- 11. Zonas con los viajes más largos (distancia promedio)
-- Pregunta: ¿Desde qué zonas se originan los viajes más largos?
-- ============================================================

SELECT
	z.zone,
    z.borough,
    SUM(m.trip_count) AS viajes_totales,
    AVG(m.avg_distance) AS distancia_promedio,
	SUM(m.total_revenue) / SUM(m.trip_count) AS ingreso_por_viaje
FROM metrics_by_zone AS m
JOIN zones AS z ON m.PULocationID = z.LocationID
GROUP BY z.zone, z.borough
HAVING SUM(m.trip_count) > 1000
ORDER BY distancia_promedio DESC
LIMIT 15;

















































