import json
from pathlib import Path

import pytest

from mflix.config import ConfigError, load_config

ROOT = Path(__file__).resolve().parents[1]


def test_config_real_carrega_e_valida():
    cfg = load_config(ROOT / "config/pipeline_config.yaml", ROOT / "config/collections.json", {"catalog": "abc"})
    assert cfg.target.catalog == "abc"
    assert set(cfg.collections) == {"movies", "comments", "users", "theaters", "sessions", "embedded_movies"}
    assert cfg.collections["comments"].modo_carga == "incremental"
    assert cfg.collections["users"].projection == {"password": 0}
    assert cfg.collections["theaters"].projection is None
    assert cfg.target.landing_dir("movies") == "/Volumes/abc/landing/mflix/movies"
    assert cfg.target.control_fqn == "abc.bronze.control_ingestion_log"


def test_config_nao_contem_credenciais():
    for f in ["config/pipeline_config.yaml", "config/collections.json"]:
        text = (ROOT / f).read_text(encoding="utf-8").lower()
        assert "mongodb://" not in text and "mongodb+srv://" not in text


def test_incremental_sem_watermark_e_rejeitado(tmp_path):
    bad = {"database": "d", "collections": {"x": {"modo_carga": "incremental", "destino": "bronze.x"}}}
    p = tmp_path / "c.json"
    p.write_text(json.dumps(bad))
    with pytest.raises(ConfigError):
        load_config(ROOT / "config/pipeline_config.yaml", p)


def test_destino_e_nome_invalidos(tmp_path):
    for coll in [{"modo_carga": "full", "destino": "bronze.x; drop"}]:
        p = tmp_path / "c.json"
        p.write_text(json.dumps({"collections": {"x": coll}}))
        with pytest.raises(ConfigError):
            load_config(ROOT / "config/pipeline_config.yaml", p)


def test_select_colecao_inexistente():
    cfg = load_config(ROOT / "config/pipeline_config.yaml", ROOT / "config/collections.json")
    with pytest.raises(ConfigError):
        cfg.select(["nao_existe"])
    assert [c.collection for c in cfg.select(["comments"])] == ["comments"]
