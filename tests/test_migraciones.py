import pytest

from matricula.config import desde_entorno
from matricula.migraciones import ErrorMigracion, dividir_sentencias, listar, renderizar

CONFIG = desde_entorno(
    {"SINGLESTORE_HOST": "h", "SINGLESTORE_USER": "u", "SINGLESTORE_PASSWORD": "p"}
)


def test_divide_respetando_literales_y_comentarios():
    sql = """
    -- comentario; con punto y coma
    CREATE TABLE A (X INT);
    /* bloque; */ INSERT INTO A VALUES ('a;b', 'it''s; ok');
    SELECT "x;y"
    """
    assert dividir_sentencias(sql) == [
        "CREATE TABLE A (X INT)",
        "INSERT INTO A VALUES ('a;b', 'it''s; ok')",
        'SELECT "x;y"',
    ]


def test_literal_sin_cerrar():
    with pytest.raises(ErrorMigracion):
        dividir_sentencias("SELECT 'abc;")


def test_renderizar_y_marcador_desconocido():
    assert renderizar("USE `{{CONTROL}}`", CONFIG.bases()) == "USE `MATRICULA_DEV_CONTROL`"
    with pytest.raises(ErrorMigracion):
        renderizar("{{PLATA}}", CONFIG.bases())


def test_migraciones_del_repositorio():
    migraciones = listar()
    assert [m.version for m in migraciones] == sorted(m.version for m in migraciones)
    assert migraciones[0].nombre == "V001__control.sql"
    for m in migraciones:
        sql = renderizar(m.texto, CONFIG.bases())
        assert "{{" not in sql
        for sentencia in dividir_sentencias(sql):
            mayus = sentencia.upper()
            assert "TRUNCATE" not in mayus
            if "DROP " in mayus:  # solo se permite recrear vistas (no hay CREATE OR REPLACE)
                assert mayus.startswith("DROP VIEW IF EXISTS")
                continue
            if mayus.startswith("CREATE VIEW"):
                continue
            primera = sentencia.split()[0].upper()
            assert primera in {"CREATE", "INSERT"}
            # plan gratuito (shared tier): solo tablas columnstore distribuidas
            assert "ROWSTORE" not in sentencia.upper()
            assert "REFERENCE" not in sentencia.upper()
            assert "UNIQUE KEY" not in sentencia.upper()
            if primera == "CREATE":
                assert "IF NOT EXISTS" in sentencia.upper()
            if primera == "INSERT":
                assert "ON DUPLICATE KEY UPDATE" in sentencia.upper()


def test_catalogo_tiene_17_pasos():
    texto = next(m.texto for m in listar() if m.nombre == "V001__control.sql")
    catalogo = texto.split("INSERT INTO `{{CONTROL}}`.CTL_PROCESO")[1].split("ON DUPLICATE")[0]
    assert catalogo.count("NOW(6))") == 17
    assert "SNOWFLAKE" not in texto


def test_checksum_estable():
    a, b = listar(), listar()
    assert [m.checksum for m in a] == [m.checksum for m in b]


def test_cod_proceso_unico_en_catalogo():
    import re
    texto = next(m.texto for m in listar() if m.nombre == "V001__control.sql")
    codigos = re.findall(r"^\s*\(\d+, '([a-z_]+)'", texto, flags=re.MULTILINE)
    assert len(codigos) == 17 and len(set(codigos)) == 17
