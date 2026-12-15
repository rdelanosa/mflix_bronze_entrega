"""Reconciliação e qualidade (R8) — lógica pura, sem Spark, 100% testável."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, List, Optional, Tuple

SUCCESS, PARTIAL, FAILED = "SUCCESS", "PARTIAL", "FAILED"
_SEVERITY = {SUCCESS: 0, PARTIAL: 1, FAILED: 2}


@dataclass(frozen=True)
class QualityThresholds:
    divergence_warn_pct: float = 0.0
    divergence_fail_pct: float = 1.0
    null_key_fail_pct: float = 1.0


@dataclass
class RunMetrics:
    """Contadores de UMA execução de UMA coleção, do extrator até a Bronze."""
    qtd_lida_origem: int = 0              # linhas gravadas na landing pelo extrator (contadas na origem)
    qtd_origem_total: int = 0             # count_documents({}) na origem no momento da extração
    qtd_landing: int = 0                  # linhas lidas da landing pelo Auto Loader
    qtd_quarentena: int = 0               # JSON inválido / _id ausente
    qtd_nulos_id: int = 0                 # subconjunto da quarentena: _source_id nulo
    qtd_dup_ids_lote: int = 0             # mesmo _source_id repetido dentro da execução
    qtd_dup_exata_descartada: int = 0     # (id, hash) repetido dentro do lote
    qtd_ignorada_existente: int = 0       # (id, hash) já existente na Bronze -> idempotência
    qtd_inserida_passada: int = 0         # linhas efetivamente inseridas nesta passada
    qtd_previa_bronze: int = 0            # linhas da execução já presentes antes (replay)
    qtd_gravada_destino: int = 0          # contagem FINAL na Bronze com este _ingestion_id
    bronze_ids_distintos: int = 0         # _source_id distintos acumulados na Bronze


def pct_diff(reference: int, observed: int) -> float:
    if reference == 0:
        return 0.0 if observed == 0 else 100.0
    return abs(reference - observed) / reference * 100.0


def _escalate(current: str, new: str) -> str:
    return new if _SEVERITY[new] > _SEVERITY[current] else current


def evaluate(m: RunMetrics, th: QualityThresholds, extraction_warnings: Optional[List[str]] = None
             ) -> Tuple[str, List[str], Dict[str, float]]:
    """Retorna (status, mensagens, derivados). FAILED > PARTIAL > SUCCESS."""
    status, msgs = SUCCESS, []

    # 1) origem x landing (nada se perdeu entre extração e leitura da landing)
    d_land = pct_diff(m.qtd_lida_origem, m.qtd_landing)
    if d_land > th.divergence_fail_pct:
        status = _escalate(status, FAILED)
        msgs.append(f"origem x landing divergem {d_land:.2f}% (lida={m.qtd_lida_origem}, landing={m.qtd_landing})")
    elif d_land > th.divergence_warn_pct:
        status = _escalate(status, PARTIAL)
        msgs.append(f"origem x landing divergem {d_land:.2f}% (lida={m.qtd_lida_origem}, landing={m.qtd_landing})")

    # 2) contabilidade interna do lote: landing = quarentena + duplicadas + ignoradas + inseridas
    contabilizado = (m.qtd_quarentena + m.qtd_dup_exata_descartada + m.qtd_ignorada_existente
                     + m.qtd_inserida_passada)
    if m.qtd_landing != contabilizado:
        status = _escalate(status, FAILED)
        msgs.append(f"contabilidade do lote não fecha: landing={m.qtd_landing} != {contabilizado}")

    # 3) escrita confirmada: contagem final por _ingestion_id == prévia + inserida
    if m.qtd_gravada_destino != m.qtd_previa_bronze + m.qtd_inserida_passada:
        status = _escalate(status, FAILED)
        msgs.append(f"escrita não confirmada: bronze={m.qtd_gravada_destino}, "
                    f"esperado={m.qtd_previa_bronze + m.qtd_inserida_passada}")

    # 4) nulos na chave (_source_id nunca nulo na Bronze: vão para quarentena)
    pct_nulos = (m.qtd_nulos_id / m.qtd_landing * 100.0) if m.qtd_landing else 0.0
    if pct_nulos > th.null_key_fail_pct:
        status = _escalate(status, FAILED)
        msgs.append(f"{pct_nulos:.2f}% dos registros sem _id (limiar {th.null_key_fail_pct}%)")
    elif pct_nulos > 0:
        status = _escalate(status, PARTIAL)
        msgs.append(f"{m.qtd_nulos_id} registro(s) sem _id enviados à quarentena")
    if m.qtd_quarentena > m.qtd_nulos_id:
        status = _escalate(status, PARTIAL)
        msgs.append(f"{m.qtd_quarentena - m.qtd_nulos_id} linha(s) com JSON inválido enviadas à quarentena")

    # 5) duplicidade de _source_id dentro do mesmo lote
    if m.qtd_dup_ids_lote > 0:
        status = _escalate(status, PARTIAL)
        msgs.append(f"{m.qtd_dup_ids_lote} _source_id duplicado(s) dentro do lote")

    # 6) acumulado: total na origem x _source_id distintos na Bronze
    d_acc = pct_diff(m.qtd_origem_total, m.bronze_ids_distintos)
    if d_acc > th.divergence_fail_pct:
        status = _escalate(status, FAILED)
        msgs.append(f"origem ({m.qtd_origem_total}) x bronze acumulada ({m.bronze_ids_distintos}) divergem {d_acc:.2f}%")
    elif d_acc > th.divergence_warn_pct:
        status = _escalate(status, PARTIAL)
        msgs.append(f"origem ({m.qtd_origem_total}) x bronze acumulada ({m.bronze_ids_distintos}) divergem {d_acc:.2f}%")

    # 7) avisos do extrator (ex.: watermark inválida, fallback de serialização)
    for w in extraction_warnings or []:
        status = _escalate(status, PARTIAL)
        msgs.append(w)

    return status, msgs, {"pct_nulos_source_id": round(pct_nulos, 4), "divergencia_pct": round(d_acc, 4)}
