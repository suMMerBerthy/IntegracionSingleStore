-- =====================================================================================
-- V002 · Capa BRONZE (docs/diccionario_datos.md, sección BRONZE)
-- Columnstore append-only: copia fiel del CSV, una línea física por fila. Nunca TRUNCATE.
-- PKY_MATRICULA_CRUDA (NOM_ARCHIVO, NUM_FILA); la shard key coincide con la PK.
-- FKY_MATRICULA_CRUDA_EJECUCION -> CONTROL.CTL_EJECUCION: lógica.
-- =====================================================================================
CREATE TABLE IF NOT EXISTS `{{BRONZE}}`.STG_MATRICULA_CRUDA (
    DES_CONTENIDO  TEXT          NULL,
    NOM_ARCHIVO    VARCHAR(255)  NOT NULL,
    NUM_FILA       BIGINT        NOT NULL,
    COD_USU_MODIF  VARCHAR(255)  NOT NULL,
    FEC_CARGA      DATETIME(6)   NOT NULL,
    COD_PIPELINE   VARCHAR(30)   NOT NULL,
    CLV_EJECUCION  BIGINT        NOT NULL,
    PRIMARY KEY (NOM_ARCHIVO, NUM_FILA),
    SHARD KEY (NOM_ARCHIVO, NUM_FILA),
    SORT KEY (CLV_EJECUCION, NUM_FILA)
);
