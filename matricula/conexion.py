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
        database=base,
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
    """Ejecuta SELECT VERSION() y confirma la zona horaria UTC y el cifrado de la sesión."""
    conexion = conectar(config)
    try:
        with conexion.cursor() as cur:
            cur.execute("SELECT VERSION(), @@session.time_zone, CURRENT_USER()")
            version, zona, usuario = cur.fetchone()
            cur.execute("SHOW SESSION STATUS LIKE 'Ssl_cipher'")
            fila = cur.fetchone()
        cifrado = fila[1] if fila else ""
        if zona != "+00:00":
            raise RuntimeError(f"La sesión no quedó en UTC (time_zone={zona})")
        return {
            "version": str(version),
            "time_zone": str(zona),
            "usuario": str(usuario),
            "ssl_cipher": str(cifrado) or "no reportado por el servidor",
        }
    finally:
        conexion.close()
