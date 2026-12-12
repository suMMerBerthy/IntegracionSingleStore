import pytest

from matricula.config import desde_entorno
from transformaciones.silver import (
    MOTIVOS,
    Conciliacion,
    leer_seed,
    pruebas_calidad,
    rangos,
    sql_clasificar_ganadoras,
    sql_insertar_err,
    sql_upsert_depurada,
    sql_validar_chunk,
)

CONFIG = desde_entorno(
    {"SINGLESTORE_HOST": "h", "SINGLESTORE_USER": "u", "SINGLESTORE_PASSWORD": "p"}
)


def test_doce_motivos_en_el_orden_de_la_especificacion():
    assert len(MOTIVOS) == 12
    sql = sql_validar_chunk(CONFIG)
    posiciones = [sql.index(f"'{m}'") for m in MOTIVOS]
    assert posiciones == sorted(posiciones)


def test_sql_validacion_no_usa_str_to_date_y_usa_parametros():
    sql = sql_validar_chunk(CONFIG)
    assert "STR_TO_DATE" not in sql  # en SingleStore acepta fechas imposibles
    assert "LAST_DAY" in sql
    assert sql.count("%s") == 4
    assert "MATRICULA_DEV_SILVER" in sql and "{{" not in sql
    assert "[0-9]{8}" in sql  # cuantificador de regex, no marcador


def test_sql_parametrizados():
    assert sql_clasificar_ganadoras(CONFIG).count("%s") == 1
    assert sql_upsert_depurada(CONFIG).count("%s") == 1
    assert sql_insertar_err(CONFIG).count("%s") == 1
    assert "ON DUPLICATE KEY UPDATE" in sql_upsert_depurada(CONFIG)
    for _, _, sql in pruebas_calidad(CONFIG):
        assert "%s" not in sql


def test_rangos():
    assert rangos(10, 4) == [(1, 4), (5, 8), (9, 10)]
    assert rangos(0, 4) == []
    with pytest.raises(ValueError):
        rangos(5, 0)


def test_conciliacion_cuadra():
    c = Conciliacion(leidas=100, rechazadas=6, validas=94, ganadoras=90, nuevas=80,
                     actualizadas=4, rechazos={"DNI_INVALIDO": 4, "ESTRUCTURA_INVALIDA": 2})
    assert c.duplicadas == 4 and c.sin_cambio == 6
    assert c.errores() == []
    assert c.tasa_rechazo == pytest.approx(0.06)


def test_conciliacion_detecta_descuadre():
    c = Conciliacion(leidas=100, rechazadas=6, validas=90, ganadoras=90, nuevas=90,
                     rechazos={"ID_NULO": 5})
    assert len(c.errores()) == 2


def test_seed_coincide_con_generador():
    from generador.generar_matricula import leer_catalogo

    assert sorted(leer_seed()) == sorted((c, f) for f, c in leer_catalogo())
