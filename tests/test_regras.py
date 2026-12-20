"""Testes das regras puras e da integridade das DAGs."""

from airflow.models import DagBag

from cripto.indicadores import alertas, bandas_bollinger, media_movel, rsi
from cripto.qualidade import validar


def test_media_movel():
    assert media_movel([1, 2, 3, 4], 2) == [None, 1.5, 2.5, 3.5]


def test_rsi_extremos():
    subindo = [float(i) for i in range(30)]
    assert rsi(subindo)[-1] == 100
    assert rsi(subindo[::-1])[-1] == 0
    assert rsi([5.0] * 30)[-1] == 50
    assert rsi([1.0, 2.0])[-1] is None


def test_bandas_de_serie_constante():
    superior, inferior = bandas_bollinger([10.0] * 25)
    assert superior[-1] == inferior[-1] == 10


def test_validacao():
    assert validar([0, "10", "12", "9", "11", "5"])[1] is None
    assert validar([0, "10", "9", "9", "11", "5"])[1] == "máxima/mínima incoerentes"
    assert validar([0, "0", "1", "0", "1", "5"])[1] == "preço menor ou igual a zero"
    assert validar([0, "abc", "1", "1", "1", "1"])[1] == "campo ausente ou não numérico"
    assert validar([0, "NaN", "1", "1", "1", "1"])[1] == "valor não finito"


def test_alerta_dispara_so_no_cruzamento():
    base = dict(fechamento=10, media_curta=None, media_longa=None, banda_superior=None, banda_inferior=None)
    assert alertas({**base, "rsi": 65}, {**base, "rsi": 75}) == [("rsi_sobrecompra", 75)]
    assert alertas({**base, "rsi": 75}, {**base, "rsi": 80}) == []
    assert alertas({**base, "rsi": 35}, {**base, "rsi": 25}) == [("rsi_sobrevenda", 25)]


def test_dags_carregam():
    bag = DagBag("/opt/airflow/dags", include_examples=False)
    assert bag.import_errors == {}
    assert set(bag.dag_ids) == {"cripto_ingestao", "cripto_indicadores"}
