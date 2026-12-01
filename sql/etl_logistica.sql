CREATE OR REPLACE TEMPORARY VIEW telemetria_raw
USING csv
OPTIONS (
    path 'hdfs://namenode:9000/datos/raw/telemetria_envios.csv',
    header 'true',
    inferSchema 'true'
);

EXPLAIN EXTENDED
SELECT
    id_ruta,
    zona,
    COUNT(id_envio) AS total_envios,
    ROUND(AVG(retraso_min), 2) AS retraso_medio_min,
    ROUND(AVG(temperatura_c), 2) AS temp_media_c
FROM telemetria_raw
WHERE temperatura_c IS NOT NULL
  AND retraso_min >= 0
GROUP BY id_ruta, zona;

DROP TABLE IF EXISTS resumen_rutas;

CREATE TABLE resumen_rutas
USING parquet
PARTITIONED BY (zona)
LOCATION 'hdfs://namenode:9000/datos/curated/resumen_rutas/'
AS
SELECT
    id_ruta,
    COUNT(id_envio) AS total_envios,
    ROUND(AVG(retraso_min), 2) AS retraso_medio_min,
    ROUND(AVG(temperatura_c), 2) AS temp_media_c,
    zona
FROM telemetria_raw
WHERE temperatura_c IS NOT NULL
  AND retraso_min >= 0
GROUP BY id_ruta, zona;

SELECT
    zona,
    id_ruta,
    total_envios,
    retraso_medio_min,
    temp_media_c
FROM resumen_rutas
ORDER BY zona ASC, id_ruta ASC;
