"""Configuración desde variables de entorno (o .env local) con allowlist de identificadores."""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from pathlib import Path

CAPAS = ("BRONZE", "SILVER", "GOLD", "CONTROL")
ENTORNOS = ("DEV", "PROD")
MODOS_SSL = ("VERIFY_IDENTITY", "VERIFY_CA")
COD_PIPELINE = "matricula_medallion"
_PATRON_PREFIJO = re.compile(r"^[A-Z][A-Z0-9_]{0,19}$")
_PATRON_BASE = re.compile(r"^[A-Za-z][A-Za-z0-9_]{0,63}$")


class ErrorConfiguracion(ValueError):
    """Configuración ausente o fuera de la allowlist."""


def cargar_env(ruta: str | Path = ".env") -> None:
    """Carga un .env simple (CLAVE=valor) sin sobrescribir variables ya definidas."""
    ruta = Path(ruta)
    if not ruta.is_file():
        return
    for linea in ruta.read_text(encoding="utf-8").splitlines():
        linea = linea.strip()
        if not linea or linea.startswith("#") or "=" not in linea:
            continue
        clave, valor = linea.split("=", 1)
        valor = valor.strip().strip('"').strip("'")
        os.environ.setdefault(clave.strip(), valor)


@dataclass(frozen=True)
class Config:
    host: str
    puerto: int
    usuario: str
    contrasena: str
    prefijo: str
    entorno: str
    modo_ssl: str
    ssl_ca: str | None
    base_unica: str | None = None

    @property
    def modo_base_unica(self) -> bool:
        """Plan gratuito (shared): una sola base para las 4 capas (ADR 001, decisión 10)."""
        return self.base_unica is not None

    def base(self, capa: str) -> str:
        """Nombre físico de la base de una capa: MATRICULA_{ENTORNO}_{CAPA}."""
        capa = capa.upper()
        if capa not in CAPAS:
            raise ErrorConfiguracion(f"Capa fuera de la allowlist: {capa!r}")
        if self.base_unica:
            return self.base_unica
        return f"{self.prefijo}_{self.entorno}_{capa}"

    def bases(self) -> dict[str, str]:
        return {capa: self.base(capa) for capa in CAPAS}

    def __repr__(self) -> str:  # nunca mostrar la contraseña
        return (
            f"Config(host={self.host!r}, puerto={self.puerto}, usuario={self.usuario!r}, "
            f"prefijo={self.prefijo!r}, entorno={self.entorno!r}, modo_ssl={self.modo_ssl!r}, "
            f"base_unica={self.base_unica!r})"
        )


def _requerida(entorno: dict[str, str], clave: str) -> str:
    valor = entorno.get(clave, "").strip()
    if not valor:
        raise ErrorConfiguracion(f"Falta la variable {clave}")
    return valor


def desde_entorno(entorno: dict[str, str] | None = None) -> Config:
    """Construye la configuración validando cada valor contra la allowlist."""
    entorno = dict(os.environ) if entorno is None else entorno
    prefijo = (entorno.get("SINGLESTORE_DATABASE_PREFIX") or "MATRICULA").strip().upper()
    if not _PATRON_PREFIJO.match(prefijo):
        raise ErrorConfiguracion("SINGLESTORE_DATABASE_PREFIX inválido (A-Z, 0-9, _; máx. 20)")
    nombre_entorno = (entorno.get("SINGLESTORE_ENTORNO") or "DEV").strip().upper()
    if nombre_entorno not in ENTORNOS:
        raise ErrorConfiguracion(f"SINGLESTORE_ENTORNO debe ser uno de {ENTORNOS}")
    modo_ssl = (entorno.get("SINGLESTORE_SSL_MODE") or "VERIFY_IDENTITY").strip().upper()
    if modo_ssl not in MODOS_SSL:
        raise ErrorConfiguracion(f"SINGLESTORE_SSL_MODE debe ser uno de {MODOS_SSL}")
    puerto_txt = (entorno.get("SINGLESTORE_PORT") or "3306").strip()
    if not puerto_txt.isdigit() or not 0 < int(puerto_txt) < 65536:
        raise ErrorConfiguracion("SINGLESTORE_PORT inválido")
    base_unica = (entorno.get("SINGLESTORE_DATABASE") or "").strip() or None
    if base_unica and not _PATRON_BASE.match(base_unica):
        raise ErrorConfiguracion("SINGLESTORE_DATABASE inválido (letras, dígitos, _; máx. 64)")
    return Config(
        host=_requerida(entorno, "SINGLESTORE_HOST"),
        puerto=int(puerto_txt),
        usuario=_requerida(entorno, "SINGLESTORE_USER"),
        contrasena=_requerida(entorno, "SINGLESTORE_PASSWORD"),
        prefijo=prefijo,
        entorno=nombre_entorno,
        modo_ssl=modo_ssl,
        ssl_ca=(entorno.get("SINGLESTORE_SSL_CA") or "").strip() or None,
        base_unica=base_unica,
    )
