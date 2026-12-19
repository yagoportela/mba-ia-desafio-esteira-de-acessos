"""Cliente MCP do diretório da Nimbus (Streamable HTTP, somente leitura).

O diretório nunca é lido diretamente do arquivo local: toda consulta passa
pelo servidor MCP em `http://localhost:8765/mcp`, que registra cada chamada em
`var/diretorio-consultas.log`.
"""

from __future__ import annotations

import json
import unicodedata
from typing import Any

from mcp import ClientSession
from mcp.client.streamable_http import streamable_http_client

from .config import obter_configuracao

FERRAMENTAS_DIRETORIO = (
    "listar_times",
    "consultar_time",
    "listar_cargos",
    "consultar_colaborador",
)


class ErroDiretorio(RuntimeError):
    """Falha de comunicação ou resposta de erro do servidor MCP."""


def normalizar_texto(texto: str) -> str:
    decomposto = unicodedata.normalize("NFKD", texto.strip().casefold())
    return "".join(c for c in decomposto if not unicodedata.combining(c))


def _extrair_resultado(resultado: Any) -> dict[str, Any]:
    """Extrai o dicionário retornado por uma ferramenta FastMCP."""
    if getattr(resultado, "isError", False):
        mensagem = _texto_conteudo(resultado) or "erro desconhecido"
        raise ErroDiretorio(f"ferramenta MCP retornou erro: {mensagem}")

    estruturado = getattr(resultado, "structuredContent", None)
    if isinstance(estruturado, dict):
        # FastMCP pode envolver o retorno em {"result": ...} quando o tipo
        # declarado não é um objeto simples.
        if set(estruturado.keys()) == {"result"} and isinstance(
            estruturado["result"], dict
        ):
            return dict(estruturado["result"])
        return dict(estruturado)

    texto = _texto_conteudo(resultado)
    if texto:
        try:
            convertido = json.loads(texto)
        except ValueError as erro:
            raise ErroDiretorio(
                f"resposta MCP não é JSON: {texto[:200]}"
            ) from erro
        if isinstance(convertido, dict):
            if set(convertido.keys()) == {"result"} and isinstance(
                convertido["result"], dict
            ):
                return dict(convertido["result"])
            return convertido
    raise ErroDiretorio("resposta MCP sem conteúdo utilizável")


def _texto_conteudo(resultado: Any) -> str:
    partes: list[str] = []
    for item in getattr(resultado, "content", None) or []:
        texto = getattr(item, "text", None)
        if texto:
            partes.append(texto)
    return "\n".join(partes).strip()


class DiretorioMCP:
    """Acesso assíncrono às ferramentas do diretório via MCP."""

    def __init__(self, url: str | None = None, *, timeout: float | None = None):
        config = obter_configuracao()
        self.url = url or config.diretorio_url
        self.timeout = timeout if timeout is not None else config.mcp_timeout

    async def _chamar(
        self, ferramenta: str, argumentos: dict[str, Any] | None = None
    ) -> dict[str, Any]:
        if ferramenta not in FERRAMENTAS_DIRETORIO:
            raise ValueError(f"ferramenta desconhecida: {ferramenta}")
        try:
            async with streamable_http_client(self.url) as (
                leitura,
                escrita,
                _,
            ):
                async with ClientSession(leitura, escrita) as sessao:
                    await sessao.initialize()
                    resultado = await sessao.call_tool(
                        ferramenta, argumentos or {}
                    )
        except ErroDiretorio:
            raise
        except Exception as erro:  # noqa: BLE001 - converte falha MCP em erro claro
            raise ErroDiretorio(
                f"falha ao chamar {ferramenta} em {self.url}: {erro}"
            ) from erro
        return _extrair_resultado(resultado)

    async def listar_times(self) -> dict[str, Any]:
        return await self._chamar("listar_times")

    async def consultar_time(self, nome_ou_id: str) -> dict[str, Any]:
        return await self._chamar("consultar_time", {"nome_ou_id": nome_ou_id})

    async def listar_cargos(self) -> dict[str, Any]:
        return await self._chamar("listar_cargos")

    async def consultar_colaborador(self, nome_ou_email: str) -> dict[str, Any]:
        return await self._chamar(
            "consultar_colaborador", {"nome_ou_email": nome_ou_email}
        )


def _normalizar_flexivel(texto: str) -> str:
    """Normaliza também flexões de gênero (engenheira/engenheiro, plena/pleno)."""
    tokens: list[str] = []
    for token in normalizar_texto(texto).split():
        if token in ("de", "do", "da", "dos", "das", "e"):
            tokens.append(token)
        elif len(token) > 3 and token[-1] in "oa":
            tokens.append(token[:-1])
        else:
            tokens.append(token)
    return " ".join(tokens)


def resolver_cargo(cargos: list[dict[str, Any]], valor: str) -> str | None:
    """Casa o cargo informado (id ou nome, sem acento/caixa) com o id oficial."""
    procurado_exato = normalizar_texto(valor)
    procurado_flexivel = _normalizar_flexivel(valor)
    for cargo in cargos:
        candidatos_exatos = (
            normalizar_texto(str(cargo.get("id", ""))),
            normalizar_texto(str(cargo.get("nome", ""))),
        )
        candidatos_flexiveis = (
            _normalizar_flexivel(str(cargo.get("id", ""))),
            _normalizar_flexivel(str(cargo.get("nome", ""))),
        )
        if procurado_exato in candidatos_exatos or (
            procurado_flexivel in candidatos_flexiveis
        ):
            return str(cargo["id"])
    return None


def resolver_nivel(niveis: list[str], valor: str) -> str | None:
    """Casa o nível informado com um dos níveis oficiais do diretório."""
    procurado_exato = normalizar_texto(valor)
    procurado_flexivel = _normalizar_flexivel(valor)
    for nivel in niveis:
        if normalizar_texto(str(nivel)) == procurado_exato or (
            _normalizar_flexivel(str(nivel)) == procurado_flexivel
        ):
            return str(nivel)
    return None
