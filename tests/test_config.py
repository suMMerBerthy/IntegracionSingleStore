import os

import pytest

from matricula.config import ErrorConfiguracion, cargar_env, desde_entorno

BASE = {
    "SINGLESTORE_HOST": "svc-ejemplo.singlestore.com",
    "SINGLESTORE_USER": "pipeline",
    "SINGLESTORE_PASSWORD": "secreto-de-prueba",
}


def test_nombres_de_bases():
    config = desde_entorno({**BASE, "SINGLESTORE_ENTORNO": "prod"})
    assert config.bases() == {
        "BRONZE": "MATRICULA_PROD_BRONZE",
        "SILVER": "MATRICULA_PROD_SILVER",
        "GOLD": "MATRICULA_PROD_GOLD",
        "CONTROL": "MATRICULA_PROD_CONTROL",
    }
    assert config.puerto == 3306 and config.modo_ssl == "VERIFY_IDENTITY"


@pytest.mark.parametrize(
    "cambio",
    [
        {"SINGLESTORE_DATABASE_PREFIX": "MATRICULA`; DROP"},
        {"SINGLESTORE_ENTORNO": "QA"},
        {"SINGLESTORE_SSL_MODE": "DISABLED"},
        {"SINGLESTORE_PORT": "abc"},
        {"SINGLESTORE_HOST": ""},
    ],
)
def test_rechaza_valores_fuera_de_allowlist(cambio):
    with pytest.raises(ErrorConfiguracion):
        desde_entorno({**BASE, **cambio})


def test_capa_desconocida():
    with pytest.raises(ErrorConfiguracion):
        desde_entorno(BASE).base("PLATA")


def test_repr_no_muestra_contrasena():
    assert "secreto-de-prueba" not in repr(desde_entorno(BASE))


def test_cargar_env_no_sobrescribe(tmp_path, monkeypatch):
    archivo = tmp_path / ".env"
    archivo.write_text("# comentario\nVAR_PRUEBA_A=desde_archivo\nVAR_PRUEBA_B='x'\n",
                       encoding="utf-8")
    monkeypatch.setenv("VAR_PRUEBA_A", "ya_definida")
    monkeypatch.delenv("VAR_PRUEBA_B", raising=False)
    cargar_env(archivo)
    assert os.environ["VAR_PRUEBA_A"] == "ya_definida"
    assert os.environ["VAR_PRUEBA_B"] == "x"


def test_variables_vacias_usan_valor_por_defecto():
    vacias = {k: "" for k in ("SINGLESTORE_PORT", "SINGLESTORE_DATABASE_PREFIX",
                              "SINGLESTORE_ENTORNO", "SINGLESTORE_SSL_MODE", "SINGLESTORE_SSL_CA")}
    config = desde_entorno({**BASE, **vacias})
    assert (config.puerto, config.prefijo, config.entorno) == (3306, "MATRICULA", "DEV")
    assert config.ssl_ca is None


def test_modo_base_unica_para_plan_gratuito():
    config = desde_entorno({**BASE, "SINGLESTORE_DATABASE": "db_ejemplo_123"})
    assert config.modo_base_unica
    assert set(config.bases().values()) == {"db_ejemplo_123"}
    with pytest.raises(ErrorConfiguracion):
        desde_entorno({**BASE, "SINGLESTORE_DATABASE": "db`; DROP"})
