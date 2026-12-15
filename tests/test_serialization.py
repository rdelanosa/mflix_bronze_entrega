import datetime as dt
import json
import math

import bson

from mflix.serialization import encode_value, record_hash, to_json_line


def test_objectid_vira_string_e_datetime_iso_utc():
    oid = bson.ObjectId("573a1390f29313caabcd4135")
    doc = {"_id": oid, "movie_id": oid, "date": dt.datetime(2012, 3, 26, 23, 20, 16)}
    line, fb = to_json_line(doc)
    out = json.loads(line)
    assert fb is False
    assert out["_id"] == "573a1390f29313caabcd4135" == out["movie_id"]
    assert out["date"] == "2012-03-26T23:20:16.000Z"


def test_datetime_com_timezone_e_normalizado_para_utc():
    aware = dt.datetime(2020, 1, 1, 3, 0, tzinfo=dt.timezone(dt.timedelta(hours=3)))
    assert encode_value(aware) == "2020-01-01T00:00:00.000Z"


def test_decimal128_e_binario_sem_perda():
    assert encode_value(bson.Decimal128("1.10")) == "1.10"
    assert encode_value(bson.Binary(b"\x01\xff")) == "01ff"


def test_aninhados_e_arrays_preservados():
    doc = {"_id": 1, "location": {"geo": {"type": "Point", "coordinates": [-118.36, 33.89]}},
           "cast": ["A", "B"], "imdb": {"rating": 7.4}}
    out = json.loads(to_json_line(doc)[0])
    assert out["location"]["geo"]["coordinates"] == [-118.36, 33.89]
    assert out["cast"] == ["A", "B"]


def test_nan_usa_fallback_extended_json_sem_descartar():
    line, fb = to_json_line({"_id": 1, "x": math.nan})
    assert fb is True
    assert "\n" not in line
    assert json.loads(line)["x"] == {"$numberDouble": "NaN"}


def test_linha_nunca_contem_quebra_de_linha():
    line, _ = to_json_line({"_id": 1, "text": "a\nb\r\nc\u2028d"})
    assert "\n" not in line and "\r" not in line
    assert json.loads(line)["text"] == "a\nb\r\nc\u2028d"


def test_hash_deterministico_e_sensivel_a_mudanca():
    a = record_hash('{"_id":"1","x":1}')
    assert a == record_hash('{"_id":"1","x":1}')
    assert a != record_hash('{"_id":"1","x":2}')
    assert len(a) == 64
