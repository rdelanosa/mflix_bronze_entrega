import datetime as dt
import json
import os
from pathlib import Path

import bson
import mongomock
import pytest
from pymongo.errors import AutoReconnect

from mflix.config import CollectionConfig, SourceConfig
from mflix.extractor import MongoExtractor, RotatingJsonlWriter, redact

SRC = SourceConfig(database="sample_mflix", source_path_label="mongodb_atlas", secret_scope="s", secret_key="k",
                   batch_size=2, max_docs_per_file=3, retry_max_attempts=3, retry_base_delay_sec=0.0,
                   retry_max_delay_sec=0.0)
COMMENTS = CollectionConfig("comments", "incremental", "date", "datetime", "bronze.comments")
MOVIES = CollectionConfig("movies", "incremental", "lastupdated", "string", "bronze.movies")
USERS = CollectionConfig("users", "full", None, None, "bronze.users", exclude_fields=("password",),
                         required_fields=("email",))
SESSIONS = CollectionConfig("sessions", "full", None, None, "bronze.sessions", exclude_fields=("jwt",))


def lines(files):
    out = []
    for f in sorted(files):
        out += [json.loads(l) for l in Path(f).read_text(encoding="utf-8").splitlines()]
    return out


@pytest.fixture
def db():
    client = mongomock.MongoClient()
    d = client["sample_mflix"]
    d.comments.insert_many([{"_id": bson.ObjectId(), "name": f"n{i}", "date": dt.datetime(2012, 1, 1 + i)}
                            for i in range(7)])
    d.users.insert_many([{"_id": bson.ObjectId(), "name": "A", "email": "a@x", "password": "$2b$hash"},
                         {"_id": bson.ObjectId(), "name": "B", "password": "$2b$hash2"}])
    d.movies.insert_many([{"_id": bson.ObjectId(), "title": "m1", "lastupdated": "2015-08-26 00:03:50.133000000"},
                          {"_id": bson.ObjectId(), "title": "m2", "lastupdated": "2016-01-02 00:00:00.000000000"},
                          {"_id": bson.ObjectId(), "title": "m3", "lastupdated": "lixo"},
                          {"_id": bson.ObjectId(), "title": "m4"}])
    return client


def make(client):
    return MongoExtractor("mongodb://u:pw@h", SRC, client=client, sleep=lambda s: None)


def test_full_load_com_projection_exclui_password_e_rotaciona(tmp_path, db):
    r = make(db).extract(USERS, None, "run-1", str(tmp_path / "users"))
    docs = lines(r.files)
    assert r.status == "EXTRACTED" and r.qtd_lida_origem == 2 == len(docs) and r.qtd_origem_total == 2
    assert all("password" not in d for d in docs)
    assert r.projection == {"password": 0}
    assert r.notas["contrato_campos_ausentes"] == {"email": 1}   # contrato informativo, não derruba
    assert not list((tmp_path / "users").glob("*.tmp"))


def test_incremental_inicial_depois_sem_novidades_depois_com_novos(tmp_path, db):
    ex = make(db)
    d = str(tmp_path / "comments")
    r1 = ex.extract(COMMENTS, None, "run-1", d)
    assert r1.qtd_lida_origem == 7 and len(r1.files) == 3            # 7 docs / 3 por arquivo
    assert r1.watermark_inicial is None and r1.watermark_final == "2012-01-07T00:00:00.000Z"

    r2 = ex.extract(COMMENTS, r1.watermark_final, "run-2", d)         # execução 2: sem novidades
    assert r2.qtd_lida_origem == 0 and r2.files == [] and r2.status == "EXTRACTED"
    assert r2.watermark_final == r1.watermark_final                   # watermark não regride

    db["sample_mflix"].comments.insert_many(
        [{"_id": bson.ObjectId(), "name": "novo", "date": dt.datetime(2020, 5, 5, 10)},
         {"_id": bson.ObjectId(), "name": "novo2", "date": dt.datetime(2020, 5, 6, 10)}])
    r3 = ex.extract(COMMENTS, r2.watermark_final, "run-3", d)         # execução 3: só os novos
    assert r3.qtd_lida_origem == 2 and r3.qtd_origem_total == 9
    assert {x["name"] for x in lines(r3.files)} == {"novo", "novo2"}
    assert r3.watermark_final == "2020-05-06T10:00:00.000Z"


def test_movies_watermark_string_ignora_valor_invalido_e_avisa(tmp_path, db):
    r = make(db).extract(MOVIES, None, "run-1", str(tmp_path / "movies"))
    assert r.qtd_lida_origem == 4                                      # carga inicial traz tudo (inclui sem campo)
    assert r.watermark_final == "2016-01-02 00:00:00.000000000"        # 'lixo' não contamina o máximo
    assert any("inválido" in w for w in r.warnings)
    assert r.notas["watermark_ausente"] == 1


def test_colecao_vazia_nao_quebra_e_nao_cria_arquivo(tmp_path, db):
    r = make(db).extract(SESSIONS, None, "run-1", str(tmp_path / "sessions"))
    assert r.status == "EXTRACTED" and r.qtd_lida_origem == 0 and r.files == []
    assert (tmp_path / "sessions").is_dir()


def test_nome_do_arquivo_carrega_ingestion_id_e_so_jsonl_final(tmp_path, db):
    r = make(db).extract(USERS, None, "11111111-2222-3333-4444-555555555555", str(tmp_path / "u"))
    assert all(f.endswith(".jsonl") and "11111111-2222-3333-4444-555555555555" in f for f in r.files)


class FlakyCollection:
    """Falha uma vez no meio do cursor para provar retry com retomada pelo _id."""
    def __init__(self, real):
        self.real, self.failed = real, False

    def count_documents(self, *a, **k):
        return self.real.count_documents(*a, **k)

    def find(self, flt, projection=None, **kw):
        cur = self.real.find(flt, projection, **kw)
        def gen():
            for i, d in enumerate(cur):
                if i == 2 and not self.failed:
                    self.failed = True
                    raise AutoReconnect("queda de rede simulada")
                yield d
        return gen()


class FlakyClient:
    def __init__(self, client):
        self.client = client
        self.flaky = None
    def __getitem__(self, name):
        outer = self
        class DB:
            def __getitem__(s, coll):
                outer.flaky = FlakyCollection(outer.client[name][coll])
                return outer.flaky
        return DB()
    def close(self):
        pass


def test_retry_com_backoff_retoma_sem_duplicar_nem_perder(tmp_path, db):
    ex = MongoExtractor("mongodb://u:pw@h", SRC, client=FlakyClient(db), sleep=lambda s: None)
    r = ex.extract(COMMENTS, None, "run-1", str(tmp_path / "c"))
    docs = lines(r.files)
    assert r.status == "EXTRACTED" and len(docs) == 7 and len({d["_id"] for d in docs}) == 7


def test_falha_definitiva_nao_deixa_arquivos_e_nao_vaza_credencial(tmp_path):
    class Boom:
        def __getitem__(self, n):
            raise RuntimeError("falhou em mongodb://u:pw@h/db")
        def close(self): pass
    r = MongoExtractor("mongodb://u:pw@h", SRC, client=Boom()).extract(USERS, "wm", "run-1", str(tmp_path / "u"))
    assert r.status == "FAILED" and "pw@h" not in r.mensagem and "***" in r.mensagem
    assert r.watermark_final == "wm"                                   # watermark preservada na falha
    assert list((tmp_path / "u").glob("*")) == []


def test_writer_abort_remove_tmp(tmp_path):
    w = RotatingJsonlWriter(str(tmp_path), "x", 2)
    for i in range(5):
        w.write(f'{{"i":{i}}}')
    assert len(list(tmp_path.glob("*.tmp"))) == 3
    w.abort()
    assert list(tmp_path.glob("*")) == []


def test_redact():
    assert redact("erro em mongodb://u:pw@h", ["mongodb://u:pw@h"]) == "erro em ***"
