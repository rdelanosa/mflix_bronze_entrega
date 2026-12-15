import datetime as dt

import pytest

from mflix.watermark import (WatermarkError, WatermarkTracker, build_filter, format_watermark, get_path,
                             normalize_value, parse_watermark)


def test_roundtrip_datetime():
    d = dt.datetime(2016, 1, 1, 12, 30, 45, 123000)
    s = format_watermark(d, "datetime")
    assert s == "2016-01-01T12:30:45.123Z"
    assert parse_watermark(s, "datetime") == d


def test_roundtrip_string_e_none():
    assert parse_watermark("2015-08-26 00:03:50.133000000", "string") == "2015-08-26 00:03:50.133000000"
    assert parse_watermark(None, "datetime") is None
    assert format_watermark(None, "string") is None


def test_parse_invalido():
    with pytest.raises(WatermarkError):
        parse_watermark("nao-e-data", "datetime")


def test_filtro_estritamente_maior():
    assert build_filter("date", None) == {}
    assert build_filter("date", 5) == {"date": {"$gt": 5}}


def test_string_fora_do_formato_nao_contamina_o_maximo():
    t = WatermarkTracker("lastupdated", "string")
    for v in ["2015-08-26 00:03:50.133000000", "zzz-lixo", "2016-01-01 10:00:00.000000000", None]:
        t.observe({"lastupdated": v} if v is not None else {})
    assert t.max_value == "2016-01-01 10:00:00.000000000"
    assert t.invalid == 1 and t.missing == 1


def test_datetime_tracker_ignora_tipo_errado_e_aware_vira_naive_utc():
    t = WatermarkTracker("date", "datetime")
    t.observe({"date": dt.datetime(2012, 1, 1)})
    t.observe({"date": "2013-01-01"})  # string onde deveria ser datetime
    t.observe({"date": dt.datetime(2014, 1, 1, 3, tzinfo=dt.timezone(dt.timedelta(hours=3)))})
    assert t.max_value == dt.datetime(2014, 1, 1, 0, 0)
    assert t.invalid == 1


def test_get_path_aninhado():
    assert get_path({"a": {"b": 3}}, "a.b") == 3
    assert get_path({"a": 1}, "a.b") is None


def test_normalize_tipo_desconhecido():
    with pytest.raises(WatermarkError):
        normalize_value(1, "int")
