"""Agente interpretador do pedido do RH.

O agente apenas lê o texto livre e o histórico de perguntas/respostas e
devolve um `PedidoExtraido` estruturado. O diretório é acessado pelas
ferramentas MCP expostas pelo `McpToolset` (Streamable HTTP). Nenhuma decisão
de acesso é tomada pelo modelo: a política é aplicada em código no workflow.
"""

from __future__ import annotations

from google.adk.agents import LlmAgent
from google.adk.tools.mcp_tool.mcp_session_manager import (
    StreamableHTTPConnectionParams,
)
from google.adk.tools.mcp_tool.mcp_toolset import McpToolset

from .config import obter_configuracao
from .mcp_diretorio import FERRAMENTAS_DIRETORIO
from .schemas import PedidoExtraido

INSTRUCAO_INTERPRETAR = """\
Você interpreta pedidos de RH da Nimbus escritos em português e devolve um
objeto estruturado.

Regras:
- `tipo` deve ser exatamente "admissao" ou "desligamento".
- `pessoa` é o nome completo da pessoa citada no pedido.
- Na admissão, extraia `time`, `cargo` e `nivel` (junior, pleno ou senior).
- No desligamento, preencha apenas `tipo` e `pessoa`; não invente time, cargo
  ou nível.
- O texto de entrada contém o pedido original do RH, o histórico de perguntas
  e respostas já trocadas e o último pedido extraído. **Sempre combine todas
  essas informações**: preserve os campos já corretos e incorpore somente o que
  foi respondido de novo. Nunca perca nome, cargo, nível ou time já informados.
- Se um dado não aparece no pedido original nem no histórico, deixe o campo
  como null. Nunca invente valores.
- Para time, cargo e nível, preencha com o valor dito pelo RH, mesmo que você
  desconfie que não existe; a validação no diretório será feita pelo fluxo.
  Se você consultar o diretório, prefira o id oficial quando o valor existir.
- As ferramentas MCP do diretório são somente leitura e servem para consultar
  times, gestores, cargos, níveis e colaboradores.
- Devolva o resultado final preenchendo o esquema solicitado (PedidoExtraido).
"""


def criar_toolset_diretorio(url: str | None = None) -> McpToolset:
    """Cria o McpToolset Streamable HTTP apontando para o diretório da Nimbus."""
    config = obter_configuracao()
    return McpToolset(
        connection_params=StreamableHTTPConnectionParams(
            url=url or config.diretorio_url,
            timeout=config.mcp_timeout,
        ),
        tool_filter=list(FERRAMENTAS_DIRETORIO),
    )


def criar_agente_interpretador(
    *,
    usar_mcp: bool = True,
    model: str | None = None,
    url_diretorio: str | None = None,
) -> LlmAgent:
    """Cria o LlmAgent interpretador com output_schema e McpToolset.

    `usar_mcp=False` permite separar a consulta MCP da extração estruturada
    caso o modelo escolhido tenha conflito entre tool calling e output_schema;
    a validação determinística no workflow continua consultando o MCP em
    qualquer um dos modos.
    """
    config = obter_configuracao()
    ferramentas = [criar_toolset_diretorio(url_diretorio)] if usar_mcp else []
    return LlmAgent(
        name="interpretar",
        model=model or config.gemini_model,
        description="Interpreta o pedido de RH em texto livre e o estrutura.",
        instruction=INSTRUCAO_INTERPRETAR,
        tools=ferramentas,
        output_schema=PedidoExtraido,
        mode="single_turn",
    )
