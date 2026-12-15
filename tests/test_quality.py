from mflix.quality import FAILED, PARTIAL, SUCCESS, QualityThresholds, RunMetrics, evaluate, pct_diff

TH = QualityThresholds(0.0, 1.0, 1.0)


def ok_metrics(**kw):
    base = dict(qtd_lida_origem=100, qtd_origem_total=100, qtd_landing=100, qtd_inserida_passada=100,
                qtd_gravada_destino=100, bronze_ids_distintos=100)
    base.update(kw)
    return RunMetrics(**base)


def test_sucesso_total():
    st, msgs, d = evaluate(ok_metrics(), TH)
    assert st == SUCCESS and msgs == [] and d["divergencia_pct"] == 0


def test_rerun_idempotente_e_sucesso():
    # 2ª execução full: tudo já existia -> 0 inseridas, 100 ignoradas
    m = ok_metrics(qtd_inserida_passada=0, qtd_ignorada_existente=100, qtd_gravada_destino=0)
    assert evaluate(m, TH)[0] == SUCCESS


def test_incremental_sem_novidades_zero_registros():
    m = RunMetrics(qtd_origem_total=50, bronze_ids_distintos=50)
    assert evaluate(m, TH)[0] == SUCCESS


def test_colecao_vazia_nao_quebra():
    assert evaluate(RunMetrics(), TH)[0] == SUCCESS
    assert pct_diff(0, 0) == 0.0


def test_perda_na_landing_falha():
    st, msgs, _ = evaluate(ok_metrics(qtd_landing=90, qtd_inserida_passada=90, qtd_gravada_destino=90,
                                      bronze_ids_distintos=90), TH)
    assert st == FAILED and any("landing" in x for x in msgs)


def test_divergencia_pequena_e_partial():
    # 1 de 200 = 0,5% (entre warn=0 e fail=1)
    m = ok_metrics(qtd_origem_total=200, bronze_ids_distintos=199, qtd_lida_origem=100, qtd_landing=100)
    assert evaluate(m, TH)[0] == PARTIAL


def test_contabilidade_que_nao_fecha_falha():
    assert evaluate(ok_metrics(qtd_inserida_passada=99), TH)[0] == FAILED


def test_escrita_nao_confirmada_falha():
    assert evaluate(ok_metrics(qtd_gravada_destino=98), TH)[0] == FAILED


def test_nulos_na_chave_vao_para_partial_e_acima_do_limiar_failed():
    m = ok_metrics(qtd_quarentena=1, qtd_nulos_id=1, qtd_inserida_passada=99, qtd_gravada_destino=99,
                   bronze_ids_distintos=99, qtd_origem_total=100)
    st, _, d = evaluate(m, QualityThresholds(5.0, 5.0, 5.0))
    assert st == PARTIAL and d["pct_nulos_source_id"] == 1.0
    m2 = ok_metrics(qtd_quarentena=10, qtd_nulos_id=10, qtd_inserida_passada=90, qtd_gravada_destino=90,
                    bronze_ids_distintos=90, qtd_origem_total=100)
    assert evaluate(m2, QualityThresholds(50.0, 50.0, 5.0))[0] == FAILED


def test_duplicidade_de_id_no_lote_e_partial():
    m = ok_metrics(qtd_dup_ids_lote=2)
    assert evaluate(m, TH)[0] == PARTIAL


def test_avisos_do_extrator_viram_partial():
    assert evaluate(ok_metrics(), TH, ["watermark inválida"])[0] == PARTIAL
