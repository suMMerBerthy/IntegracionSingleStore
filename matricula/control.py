"""Registro de corridas, pasos y bitácora en la capa CONTROL (sin datos personales)."""

from __future__ import annotations

import re
from datetime import UTC, datetime

from matricula.config import COD_PIPELINE, Config

ESTADOS = ("INICIADO", "EXITOSO", "FALLIDO", "OMITIDO")
_MAX_MENSAJE = 4000


def ahora_utc() -> datetime:
    """Momento actual en UTC sin zona (la sesión SQL está en +00:00)."""
    return datetime.now(UTC).replace(tzinfo=None)


def duracion_ms(inicio: datetime, fin: datetime) -> int:
    return int((fin - inicio).total_seconds() * 1000)


def sanitizar(error: BaseException | str, limite: int = 500) -> str:
    """Mensaje de error apto para CONTROL: sin contraseñas, sin DNI y acotado."""
    texto = error if isinstance(error, str) else f"{type(error).__name__}: {error}"
    texto = re.sub(r"(?i)(password|contrase\w*|pwd)\s*[=:]\s*\S+", r"\1=***", texto)
    texto = re.sub(r"\b\d{8}\b", "********", texto)
    return texto[:limite]


def _estado_valido(estado: str) -> str:
    if estado not in ESTADOS:
        raise ValueError(f"Estado no permitido: {estado}")
    return estado


def iniciar_ejecucion(conexion, config: Config, cod_ejecucion: str, intentos: int = 5) -> int:
    """Registra la corrida con CLV_EJECUCION = MAX + 1 (0 queda reservado para INICIAL).

    Si dos corridas concurrentes calculan la misma clave, la PK rechaza la segunda y se
    reintenta. COD_EJECUCION es un UUID; su unicidad se comprueba antes de insertar.
    """
    import pymysql

    control = config.base("CONTROL")
    with conexion.cursor() as cur:
        cur.execute(
            f"SELECT COUNT(*) FROM `{control}`.CTL_EJECUCION WHERE COD_EJECUCION = %s",
            (cod_ejecucion,),
        )
        if cur.fetchone()[0]:
            raise ValueError("COD_EJECUCION repetido")
    for intento in range(intentos):
        try:
            with conexion.cursor() as cur:
                cur.execute(
                    f"INSERT INTO `{control}`.CTL_EJECUCION "
                    "(CLV_EJECUCION, COD_EJECUCION, COD_PIPELINE, COD_ESTADO, FEC_INICIO) "
                    "SELECT COALESCE(MAX(CLV_EJECUCION), 0) + 1, %s, %s, %s, %s "
                    f"FROM `{control}`.CTL_EJECUCION",
                    (cod_ejecucion, COD_PIPELINE, "INICIADO", ahora_utc()),
                )
                cur.execute(
                    f"SELECT CLV_EJECUCION FROM `{control}`.CTL_EJECUCION "
                    "WHERE COD_EJECUCION = %s",
                    (cod_ejecucion,),
                )
                clv = int(cur.fetchone()[0])
            conexion.commit()
            return clv
        except pymysql.err.IntegrityError:
            conexion.rollback()
            if intento == intentos - 1:
                raise
    raise RuntimeError("No se pudo asignar CLV_EJECUCION")


def finalizar_ejecucion(conexion, config: Config, clv_ejecucion: int, estado: str,
                        cnt_leidas: int | None = None) -> None:
    """Cierra la corrida. Un FALLIDO previo no se sobrescribe."""
    control = config.base("CONTROL")
    with conexion.cursor() as cur:
        cur.execute(
            f"UPDATE `{control}`.CTL_EJECUCION SET COD_ESTADO = %s, FEC_FIN = %s, "
            "CNT_LEIDAS = COALESCE(%s, CNT_LEIDAS) "
            "WHERE CLV_EJECUCION = %s AND COD_ESTADO <> 'FALLIDO'",
            (_estado_valido(estado), ahora_utc(), cnt_leidas, clv_ejecucion),
        )
    conexion.commit()


def registrar_paso(conexion, config: Config, clv_ejecucion: int, clv_proceso: int, estado: str,
                   inicio: datetime, fin: datetime | None = None, filas: int | None = None,
                   mensaje: str | None = None) -> None:
    """Upsert del paso en CTL_EJECUCION_PROCESO sin pisar un FALLIDO."""
    control = config.base("CONTROL")
    dur = duracion_ms(inicio, fin) if fin else None
    mensaje = sanitizar(mensaje, _MAX_MENSAJE) if mensaje else None
    with conexion.cursor() as cur:
        cur.execute(
            f"INSERT INTO `{control}`.CTL_EJECUCION_PROCESO (CLV_EJECUCION, CLV_PROCESO, "
            "COD_ESTADO, FEC_INICIO, FEC_FIN, CNT_DURACION_MS, CNT_FILAS, DES_MENSAJE) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s, %s) ON DUPLICATE KEY UPDATE "
            "FEC_FIN = IF(COD_ESTADO = 'FALLIDO', FEC_FIN, VALUES(FEC_FIN)), "
            "CNT_DURACION_MS = IF(COD_ESTADO = 'FALLIDO', CNT_DURACION_MS, "
            "VALUES(CNT_DURACION_MS)), "
            "CNT_FILAS = IF(COD_ESTADO = 'FALLIDO', CNT_FILAS, VALUES(CNT_FILAS)), "
            "DES_MENSAJE = IF(COD_ESTADO = 'FALLIDO', DES_MENSAJE, VALUES(DES_MENSAJE)), "
            "COD_ESTADO = IF(COD_ESTADO = 'FALLIDO', COD_ESTADO, VALUES(COD_ESTADO))",
            (clv_ejecucion, clv_proceso, _estado_valido(estado), inicio, fin, dur, filas, mensaje),
        )
    conexion.commit()


def bitacora(conexion, config: Config, clv_ejecucion: int, capa: str, proceso: str, estado: str,
             filas: int | None = None, dur_ms: int | None = None,
             mensaje: str | None = None) -> None:
    control = config.base("CONTROL")
    mensaje = sanitizar(mensaje, _MAX_MENSAJE) if mensaje else None
    with conexion.cursor() as cur:
        cur.execute(
            f"INSERT INTO `{control}`.AUD_BITACORA (CLV_EJECUCION, COD_CAPA, COD_PROCESO, "
            "COD_ESTADO, CNT_FILAS, CNT_DURACION_MS, FEC_REGISTRO, DES_MENSAJE) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s, %s)",
            (clv_ejecucion, capa, proceso, _estado_valido(estado), filas, dur_ms,
             ahora_utc(), mensaje),
        )
    conexion.commit()


def verificar_fila_inicial(conexion, config: Config) -> None:
    """Falla si la fila INICIAL no quedó con CLV_EJECUCION = 0."""
    control = config.base("CONTROL")
    with conexion.cursor() as cur:
        cur.execute(
            f"SELECT CLV_EJECUCION FROM `{control}`.CTL_EJECUCION WHERE COD_EJECUCION = 'INICIAL'"
        )
        fila = cur.fetchone()
    if fila is None or int(fila[0]) != 0:
        raise RuntimeError(
            "La fila INICIAL de CTL_EJECUCION no tiene clave 0 "
            f"(obtenido: {None if fila is None else fila[0]}). Revisar ADR 001."
        )
