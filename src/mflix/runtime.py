"""Utilidades de runtime Databricks: parâmetros (widgets/env) e caminhos do repositório."""
from __future__ import annotations

import logging
import os
import sys
from pathlib import Path
from typing import Dict, Optional


def setup_logging(level: int = logging.INFO) -> None:
    logging.basicConfig(level=level, format="%(asctime)s %(levelname)s %(name)s: %(message)s", force=True)
    logging.getLogger("py4j").setLevel(logging.WARNING)


def repo_root(start: Optional[str] = None) -> Path:
    """Raiz do repositório (pasta que contém /config e /src), a partir do diretório do notebook/job."""
    cur = Path(start or os.getcwd()).resolve()
    for cand in [cur, *cur.parents]:
        if (cand / "config" / "pipeline_config.yaml").exists():
            return cand
    raise FileNotFoundError("raiz do repositório não encontrada (esperava config/pipeline_config.yaml)")


def add_src_to_path(root: Path) -> None:
    src = str(root / "src")
    if src not in sys.path:
        sys.path.insert(0, src)


def get_params(dbutils, defaults: Dict[str, str]) -> Dict[str, str]:
    """Lê parâmetros do job/notebook via widgets; cai para variável de ambiente e depois para o default."""
    out: Dict[str, str] = {}
    for key, default in defaults.items():
        try:
            dbutils.widgets.text(key, default)
            out[key] = dbutils.widgets.get(key)
        except Exception:  # noqa: BLE001 - fora do Databricks
            out[key] = os.environ.get(key.upper(), default)
    return out


def split_csv(value: str) -> list[str]:
    return [v.strip() for v in (value or "").split(",") if v.strip()]
