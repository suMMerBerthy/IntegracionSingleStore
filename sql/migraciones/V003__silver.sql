-- =====================================================================================
-- V003 · Capa SILVER (docs/diccionario_datos.md, sección SILVER)
-- Columnstore con PK = shard key (compatible con el plan gratuito, ADR 001).
-- Limpieza 100 % en el motor con SQL (alternativa a dbt prevista en la especificación).
-- =====================================================================================

-- SILVER.LKP_CARRERA · catálogo (seed transformaciones/seeds/lkp_carrera.csv)
-- UK natural NOM_CARRERA = PK = shard key.
CREATE TABLE IF NOT EXISTS `{{SILVER}}`.LKP_CARRERA (
    NOM_CARRERA   VARCHAR(255)  NOT NULL,
    NOM_FACULTAD  VARCHAR(255)  NOT NULL,
    FEC_CARGA     DATETIME(6)   NOT NULL,
    PRIMARY KEY (NOM_CARRERA),
    SHARD KEY (NOM_CARRERA)
);

-- SILVER.STG_MATRICULA (vista): los 16 campos con TRIM, sin tipar ni filtrar.
-- SingleStore no admite CREATE OR REPLACE VIEW ni IF NOT EXISTS en vistas.
DROP VIEW IF EXISTS `{{SILVER}}`.STG_MATRICULA;

CREATE VIEW `{{SILVER}}`.STG_MATRICULA AS
SELECT
    TRIM(SUBSTRING_INDEX(DES_CONTENIDO, ';', 1))                              AS COD_MATRICULA,
    TRIM(SUBSTRING_INDEX(SUBSTRING_INDEX(DES_CONTENIDO, ';', 2), ';', -1))    AS COD_ESTUDIANTE,
    TRIM(SUBSTRING_INDEX(SUBSTRING_INDEX(DES_CONTENIDO, ';', 3), ';', -1))    AS COD_DNI,
    TRIM(SUBSTRING_INDEX(SUBSTRING_INDEX(DES_CONTENIDO, ';', 4), ';', -1))    AS NOM_NOMBRES,
    TRIM(SUBSTRING_INDEX(SUBSTRING_INDEX(DES_CONTENIDO, ';', 5), ';', -1))    AS NOM_APELLIDOS,
    TRIM(SUBSTRING_INDEX(SUBSTRING_INDEX(DES_CONTENIDO, ';', 6), ';', -1))    AS COD_SEXO,
    TRIM(SUBSTRING_INDEX(SUBSTRING_INDEX(DES_CONTENIDO, ';', 7), ';', -1))    AS FEC_NACIMIENTO,
    TRIM(SUBSTRING_INDEX(SUBSTRING_INDEX(DES_CONTENIDO, ';', 8), ';', -1))    AS NOM_FACULTAD,
    TRIM(SUBSTRING_INDEX(SUBSTRING_INDEX(DES_CONTENIDO, ';', 9), ';', -1))    AS NOM_CARRERA,
    TRIM(SUBSTRING_INDEX(SUBSTRING_INDEX(DES_CONTENIDO, ';', 10), ';', -1))   AS NUM_SEMESTRE,
    TRIM(SUBSTRING_INDEX(SUBSTRING_INDEX(DES_CONTENIDO, ';', 11), ';', -1))   AS COD_CICLO,
    TRIM(SUBSTRING_INDEX(SUBSTRING_INDEX(DES_CONTENIDO, ';', 12), ';', -1))   AS CNT_CREDITOS,
    TRIM(SUBSTRING_INDEX(SUBSTRING_INDEX(DES_CONTENIDO, ';', 13), ';', -1))   AS NUM_PROMEDIO,
    TRIM(SUBSTRING_INDEX(SUBSTRING_INDEX(DES_CONTENIDO, ';', 14), ';', -1))   AS COD_ESTADO,
    TRIM(SUBSTRING_INDEX(SUBSTRING_INDEX(DES_CONTENIDO, ';', 15), ';', -1))   AS FEC_MATRICULA,
    TRIM(SUBSTRING_INDEX(SUBSTRING_INDEX(DES_CONTENIDO, ';', 16), ';', -1))   AS MTO_PAGO,
    CASE WHEN DES_CONTENIDO IS NULL THEN 0
         ELSE CHAR_LENGTH(DES_CONTENIDO) - CHAR_LENGTH(REPLACE(DES_CONTENIDO, ';', '')) + 1
    END                                                                       AS CNT_CAMPOS,
    DES_CONTENIDO,
    NOM_ARCHIVO,
    NUM_FILA,
    CLV_EJECUCION,
    FEC_CARGA
FROM `{{BRONZE}}`.STG_MATRICULA_CRUDA;

-- SILVER.TMP_MATRICULA_VALIDADA: todas las líneas, tipadas, con el primer motivo de rechazo.
-- CLV_EJEC_VALIDA = corrida de limpieza que procesó la línea (proceso por corrida).
CREATE TABLE IF NOT EXISTS `{{SILVER}}`.TMP_MATRICULA_VALIDADA (
    COD_MATRICULA       VARCHAR(255)   NULL,
    COD_ESTUDIANTE      VARCHAR(255)   NULL,
    COD_DNI             VARCHAR(255)   NULL,
    NOM_NOMBRES         VARCHAR(255)   NULL,
    NOM_APELLIDOS       VARCHAR(255)   NULL,
    COD_SEXO            VARCHAR(255)   NULL,
    FEC_NACIMIENTO      DATE           NULL,
    NOM_FACULTAD        VARCHAR(255)   NULL,
    NOM_CARRERA         VARCHAR(255)   NULL,
    NUM_SEMESTRE        DECIMAL(2,0)   NULL,
    COD_CICLO           VARCHAR(255)   NULL,
    CNT_CREDITOS        BIGINT         NULL,
    NUM_PROMEDIO        DECIMAL(5,2)   NULL,
    COD_ESTADO          VARCHAR(255)   NULL,
    FEC_MATRICULA       DATE           NULL,
    MTO_PAGO            DECIMAL(18,2)  NULL,
    NUM_EDAD            DECIMAL(3,0)   NULL,
    COD_MOTIVO_RECHAZO  VARCHAR(255)   NULL,
    DES_CONTENIDO       TEXT           NULL,
    NOM_ARCHIVO         VARCHAR(255)   NOT NULL,
    NUM_FILA            BIGINT         NOT NULL,
    CLV_EJECUCION       BIGINT         NULL,
    FEC_CARGA           DATETIME(6)    NULL,
    CLV_EJEC_VALIDA     BIGINT         NOT NULL,
    PRIMARY KEY (NOM_ARCHIVO, NUM_FILA),
    SHARD KEY (NOM_ARCHIVO, NUM_FILA),
    SORT KEY (CLV_EJEC_VALIDA)
);

-- SILVER.STG_MATRICULA_DEPURADA: una matrícula válida por COD_MATRICULA (upsert).
-- PKY_MATRICULA_DEPURADA (COD_MATRICULA).
CREATE TABLE IF NOT EXISTS `{{SILVER}}`.STG_MATRICULA_DEPURADA (
    COD_MATRICULA       VARCHAR(255)   NOT NULL,
    COD_ESTUDIANTE      VARCHAR(255)   NULL,
    COD_DNI             VARCHAR(255)   NULL,
    NOM_NOMBRES         VARCHAR(255)   NULL,
    NOM_APELLIDOS       VARCHAR(255)   NULL,
    COD_SEXO            VARCHAR(255)   NULL,
    FEC_NACIMIENTO      DATE           NULL,
    NOM_FACULTAD        VARCHAR(255)   NULL,
    NOM_CARRERA         VARCHAR(255)   NULL,
    NUM_SEMESTRE        DECIMAL(2,0)   NULL,
    COD_CICLO           VARCHAR(255)   NULL,
    CNT_CREDITOS        BIGINT         NULL,
    NUM_PROMEDIO        DECIMAL(5,2)   NULL,
    COD_ESTADO          VARCHAR(255)   NULL,
    FEC_MATRICULA       DATE           NULL,
    MTO_PAGO            DECIMAL(18,2)  NULL,
    NUM_EDAD            DECIMAL(3,0)   NULL,
    NOM_ARCHIVO         VARCHAR(255)   NULL,
    NUM_FILA            BIGINT         NULL,
    CLV_EJECUCION       BIGINT         NULL,
    FEC_CARGA           DATETIME(6)    NULL,
    PRIMARY KEY (COD_MATRICULA),
    SHARD KEY (COD_MATRICULA)
);

-- SILVER.ERR_MATRICULA: una línea rechazada con su motivo. PKY_ERR_MATRICULA.
CREATE TABLE IF NOT EXISTS `{{SILVER}}`.ERR_MATRICULA (
    DES_CONTENIDO       TEXT           NULL,
    COD_MOTIVO_RECHAZO  VARCHAR(255)   NOT NULL,
    NOM_ARCHIVO         VARCHAR(255)   NOT NULL,
    NUM_FILA            BIGINT         NOT NULL,
    CLV_EJECUCION       BIGINT         NULL,
    FEC_CARGA           DATETIME(6)    NULL,
    PRIMARY KEY (NOM_ARCHIVO, NUM_FILA),
    SHARD KEY (NOM_ARCHIVO, NUM_FILA)
);

-- Pasos SILVER ejecutados como SQL en SingleStore (no dbt).
INSERT INTO `{{CONTROL}}`.CTL_PROCESO
    (CLV_PROCESO, COD_PROCESO, DES_PROCESO, COD_CAPA, COD_HERRAMIENTA, NUM_ORDEN,
     CLV_PROCESO_PADRE, CLV_PROCESO_PREVIO, IND_ACTIVO, FEC_CARGA)
VALUES
    (20, 'dbt_build',              'Transformaciones SILVER y GOLD (SQL en SingleStore)', 'SILVER', 'PYTHON',      3, NULL, 10, '1', NOW(6)),
    (21, 'lkp_carrera',            'Seed del catalogo de carreras',                       'SILVER', 'PYTHON',      4, 20, NULL, '1', NOW(6)),
    (22, 'stg_matricula',          'Vista: linea partida en 16 campos',                   'SILVER', 'SINGLESTORE', 5, 20, NULL, '1', NOW(6)),
    (23, 'tmp_matricula_validada', 'Tipado y primer motivo de rechazo',                   'SILVER', 'SINGLESTORE', 6, 20, 22,   '1', NOW(6)),
    (24, 'stg_matricula_depurada', 'Matriculas validas deduplicadas (upsert)',            'SILVER', 'SINGLESTORE', 7, 20, 23,   '1', NOW(6)),
    (25, 'err_matricula',          'Lineas rechazadas con motivo',                        'SILVER', 'SINGLESTORE', 8, 20, 23,   '1', NOW(6))
ON DUPLICATE KEY UPDATE
    DES_PROCESO = VALUES(DES_PROCESO),
    COD_HERRAMIENTA = VALUES(COD_HERRAMIENTA);
