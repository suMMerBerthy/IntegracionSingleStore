"""Conexión PyMySQL a SingleStore Helios con TLS verificado y sesión en UTC."""

from __future__ import annotations

import tempfile
from pathlib import Path

import certifi
import pymysql

from matricula.config import Config

_ARCHIVO_CA_TEMPORAL: str | None = None


def ruta_ca(config: Config) -> str:
    """Devuelve la ruta del PEM de CA: archivo indicado, PEM en línea (secret) o certifi."""
    global _ARCHIVO_CA_TEMPORAL
    if not config.ssl_ca:
        return certifi.where()
    if "-----BEGIN CERTIFICATE-----" in config.ssl_ca:
        if _ARCHIVO_CA_TEMPORAL is None:
            with tempfile.NamedTemporaryFile(
                "w", suffix=".pem", delete=False, encoding="utf-8"
            ) as tmp:
                tmp.write(config.ssl_ca)
                _ARCHIVO_CA_TEMPORAL = tmp.name
        return _ARCHIVO_CA_TEMPORAL
    if not Path(config.ssl_ca).is_file():
        raise FileNotFoundError("SINGLESTORE_SSL_CA no apunta a un archivo existente")
    return config.ssl_ca


def conectar(config: Config, base: str | None = None) -> pymysql.connections.Connection:
    """Abre una conexión TLS (certificado y, según modo, hostname verificados)."""
    return pymysql.connect(
        host=config.host,
        port=config.puerto,
        user=config.usuario,
        password=config.contrasena,
        database=base or config.base_unica,
        charset="utf8mb4",
        autocommit=False,
        connect_timeout=15,
        read_timeout=300,
        write_timeout=300,
        ssl_ca=ruta_ca(config),
        ssl_verify_cert=True,
        ssl_verify_identity=config.modo_ssl == "VERIFY_IDENTITY",
        init_command="SET time_zone = '+00:00'",
    )


def probar_conexion(config: Config) -> dict[str, str]:
    """SELECT VERSION() y verificación de UTC y cifrado de la sesión.

    SingleStore acepta `SET time_zone` pero lo ignora (@@session.time_zone queda en SYSTEM);
    por eso se verifica el efecto real: NOW() debe coincidir con UTC_TIMESTAMP().
    """
    conexion = conectar(config)
    try:
        with conexion.cursor() as cur:
            cur.execute(
                "SELECT VERSION(), @@memsql_version, @@system_time_zone, "
                "TIMESTAMPDIFF(SECOND, UTC_TIMESTAMP(), NOW()), CURRENT_USER(), DATABASE()"
            )
            version, version_motor, zona, desfase, usuario, base = cur.fetchone()
            cur.execute("SHOW SESSION STATUS LIKE 'Ssl_cipher'")
            fila = cur.fetchone()
        cifrado = fila[1] if fila else ""
        if int(desfase) != 0:
            raise RuntimeError(f"NOW() no está en UTC (desfase {desfase} s, zona {zona})")
        return {
            "version_mysql": str(version),
            "version_singlestore": str(version_motor),
            "zona_sistema": str(zona),
            "now_es_utc": "si",
            "usuario": str(usuario),
            "base_por_defecto": str(base),
            "ssl_cipher": str(cifrado) or "no reportado por el servidor",
        }
    finally:
        conexion.close()
