import hashlib
import threading
from datetime import datetime

import pytest

from ingesta.cargar_bronze import (
    ConflictoContenido,
    cargar_lineas,
    identidad_archivo,
    leer_lineas,
    sha256_archivo,
)
from matricula.control import sanitizar

FECHA = datetime(2026, 1, 5, 12, 0, 0)


class RepoFalso:
    """BRONZE en memoria compartido entre hilos: {(nom_archivo, num_fila): contenido}."""

    def __init__(self):
        self.filas: dict[tuple[str, int], str] = {}
        self.chunks: list[int] = []
        self.consultas = 0
        self.candado = threading.Lock()

    def hashes_existentes(self, nom, desde, hasta):
        with self.candado:
            self.consultas += 1
            return {n: hashlib.sha256(c.encode()).hexdigest()
                    for (a, n), c in self.filas.items() if a == nom and desde <= n <= hasta}

    def insertar_chunk(self, nom, filas, clv, fec):
        with self.candado:
            for n, c in filas:
                assert (nom, n) not in self.filas, "nunca sobrescribir"
                self.filas[(nom, n)] = c
            self.chunks.append(len(filas))
        return len(filas)


def _cargar(repo, lineas, verificar=True, tam=1000, hilos=4):
    return cargar_lineas(lambda: repo, "a@1", lineas, 7, FECHA, verificar=verificar,
                         tam_chunk=tam, hilos=hilos)


def _csv(tmp_path, contenido: bytes):
    ruta = tmp_path / "matricula.csv"
    ruta.write_bytes(contenido)
    return ruta


def test_leer_lineas_conserva_vacias_y_quita_solo_terminador(tmp_path):
    ruta = _csv(tmp_path, b"ENC;A\nuno;1\n\n  dos ; 2 \r\ntres\xc3\xb1\nsin_salto")
    assert list(leer_lineas(ruta)) == [
        (1, "uno;1"), (2, ""), (3, "  dos ; 2 "), (4, "tresñ"), (5, "sin_salto"),
    ]


def test_identidad_estable_por_contenido(tmp_path):
    ruta = _csv(tmp_path, b"ENC\nx\n")
    sha = sha256_archivo(ruta)
    assert identidad_archivo(ruta, sha) == f"matricula.csv@{sha[:16]}"


def test_carga_en_chunks_paralelos_y_reintento_idempotente():
    repo = RepoFalso()
    lineas = [(i, f"linea{i}") for i in range(1, 2501)]
    r1 = _cargar(repo, lineas, verificar=False)
    assert (r1.leidas, r1.insertadas, r1.existentes) == (2500, 2500, 0)
    assert sorted(repo.chunks) == [500, 1000, 1000]
    assert repo.consultas == 0  # vía rápida: archivo nuevo, sin consultas por chunk
    r2 = _cargar(repo, lineas)
    assert (r2.leidas, r2.insertadas, r2.existentes) == (2500, 0, 2500)
    assert len(repo.filas) == 2500


def test_reintento_parcial_completa_lo_faltante():
    repo = RepoFalso()
    lineas = [(i, f"l{i}") for i in range(1, 5001)]
    _cargar(repo, lineas[:3700], verificar=False)
    r = _cargar(repo, lineas)
    assert (r.insertadas, r.existentes) == (1300, 3700)
    assert [repo.filas[("a@1", i)] for i in range(1, 5001)] == [c for _, c in lineas]


def test_conflicto_de_contenido_no_sobrescribe():
    repo = RepoFalso()
    _cargar(repo, [(1, "original")], verificar=False)
    with pytest.raises(ConflictoContenido):
        _cargar(repo, [(1, "distinto")])
    assert repo.filas[("a@1", 1)] == "original"


def test_error_en_un_chunk_se_propaga():
    class RepoQueFalla(RepoFalso):
        def insertar_chunk(self, nom, filas, clv, fec):
            if filas[0][0] > 2000:
                raise RuntimeError("fallo de red simulado")
            return super().insertar_chunk(nom, filas, clv, fec)

    with pytest.raises(RuntimeError, match="fallo de red"):
        _cargar(RepoQueFalla(), [(i, "x") for i in range(1, 10_001)], verificar=False)


def test_parametros_invalidos():
    with pytest.raises(ValueError):
        _cargar(RepoFalso(), [(1, "x")], tam=0)


def test_sanitizar_oculta_datos_sensibles():
    texto = sanitizar("fallo password=abc123 dni 01234567 en fila", limite=200)
    assert "abc123" not in texto and "01234567" not in texto
    assert len(sanitizar("x" * 1000)) == 500
