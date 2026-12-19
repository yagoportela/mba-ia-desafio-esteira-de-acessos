"""Configuração central da esteira de acessos.

Lê variáveis de ambiente do `.env` na raiz do projeto sem sobrescrever
variáveis já exportadas no ambiente. Nenhum segredo é versionado.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

RAIZ = Path(__file__).resolve().parent.parent
DIRETORIO_DADOS = RAIZ / "dados"
DIRETORIO_VAR = RAIZ / "var"
CAMINHO_POLITICA = DIRETORIO_DADOS / "politica.json"

load_dotenv(RAIZ / ".env", override=False)

URL_SISTEMAS_PADRAO = "http://localhost:8100"
URL_DIRETORIO_PADRAO = "http://localhost:8765/mcp"
MODELO_PADRAO = "gemini-2.5-flash"


@dataclass(frozen=True)
class Configuracao:
    """Parâmetros de execução resolvidos a partir do ambiente."""

    sistemas_url: str
    diretorio_url: str
    gemini_model: str
    google_api_key: str | None
    adk_sessions_db_url: str
    esteira_db_path: Path
    sistemas_timeout: float
    sistemas_max_tentativas: int
    sistemas_espera_inicial: float
    sistemas_espera_maxima: float
    mcp_timeout: float


def _sqlite_url(caminho: Path) -> str:
    return f"sqlite+aiosqlite:///{caminho}"


def obter_configuracao() -> Configuracao:
    """Devolve a configuração corrente, relendo o ambiente a cada chamada."""
    sistemas_url = os.getenv("NIMBUS_SISTEMAS_URL", URL_SISTEMAS_PADRAO).rstrip("/")
    diretorio_url = os.getenv("NIMBUS_DIRETORIO_URL", URL_DIRETORIO_PADRAO)
    gemini_model = os.getenv("GEMINI_MODEL", "").strip() or MODELO_PADRAO
    google_api_key = os.getenv("GOOGLE_API_KEY") or None
    esteira_db_path = DIRETORIO_VAR / "esteira.db"
    sessoes_db_path = DIRETORIO_VAR / "adk_sessions.db"
    return Configuracao(
        sistemas_url=sistemas_url,
        diretorio_url=diretorio_url,
        gemini_model=gemini_model,
        google_api_key=google_api_key,
        adk_sessions_db_url=_sqlite_url(sessoes_db_path),
        esteira_db_path=esteira_db_path,
        sistemas_timeout=float(os.getenv("NIMBUS_TIMEOUT", "30")),
        sistemas_max_tentativas=int(os.getenv("NIMBUS_MAX_TENTATIVAS", "10")),
        sistemas_espera_inicial=float(os.getenv("NIMBUS_ESPERA_INICIAL", "0.25")),
        sistemas_espera_maxima=float(os.getenv("NIMBUS_ESPERA_MAXIMA", "2.0")),
        mcp_timeout=float(os.getenv("NIMBUS_MCP_TIMEOUT", "15")),
    )


def garantir_diretorio_var() -> Path:
    """Garante que `var/` existe e devolve seu caminho."""
    DIRETORIO_VAR.mkdir(parents=True, exist_ok=True)
    return DIRETORIO_VAR
