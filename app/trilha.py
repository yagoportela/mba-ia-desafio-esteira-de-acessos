"""Persistência SQLite da esteira e plugin de auditoria do ADK.

`var/esteira.db` guarda pedidos, pendências, acessos e a trilha de auditoria.
Todas as escritas passam por um `asyncio.Lock` do processo e por uma única
conexão `aiosqlite`, serializando os ramos paralelos do workflow.
"""

from __future__ import annotations

import asyncio
import json
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import aiosqlite
from google.adk.plugins.base_plugin import BasePlugin
from pydantic import BaseModel

from .config import obter_configuracao


def agora_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def para_json(valor: Any) -> Any:
    """Converte modelos/objetos em estruturas JSON-serializáveis."""
    if isinstance(valor, BaseModel):
        return para_json(valor.model_dump())
    if isinstance(valor, dict):
        return {str(chave): para_json(v) for chave, v in valor.items()}
    if isinstance(valor, (list, tuple, set)):
        return [para_json(item) for item in valor]
    if isinstance(valor, (str, int, float, bool)) or valor is None:
        return valor
    return str(valor)


def _dumps(valor: Any) -> str:
    return json.dumps(para_json(valor), ensure_ascii=False, default=str)


def _loads(texto: str | None) -> Any:
    if not texto:
        return None
    try:
        return json.loads(texto)
    except ValueError:
        return texto


_ESQUEMA = """
CREATE TABLE IF NOT EXISTS pedidos (
    pedido_id TEXT PRIMARY KEY,
    situacao TEXT NOT NULL DEFAULT 'em_andamento',
    pedido_json TEXT,
    criado_em TEXT NOT NULL,
    atualizado_em TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS pendencias (
    pendencia_id TEXT PRIMARY KEY,
    pedido_id TEXT NOT NULL,
    tipo TEXT NOT NULL,
    mensagem TEXT NOT NULL,
    interrupt_id TEXT NOT NULL,
    gestor_json TEXT,
    acessos_sensiveis_json TEXT,
    payload_json TEXT,
    status TEXT NOT NULL DEFAULT 'ativa',
    criada_em TEXT NOT NULL,
    respondida_em TEXT,
    resposta_json TEXT
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_pendencia_ativa
    ON pendencias(pedido_id) WHERE status = 'ativa';
CREATE INDEX IF NOT EXISTS idx_pendencias_pedido
    ON pendencias(pedido_id);

CREATE TABLE IF NOT EXISTS acessos (
    pedido_id TEXT NOT NULL,
    tipo TEXT NOT NULL,
    sistema TEXT NOT NULL,
    recurso TEXT NOT NULL,
    criado_em TEXT NOT NULL,
    PRIMARY KEY (pedido_id, tipo, sistema, recurso)
);

CREATE TABLE IF NOT EXISTS trilha (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    pedido_id TEXT NOT NULL,
    horario TEXT NOT NULL,
    etapa TEXT NOT NULL,
    detalhe TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_trilha_pedido ON trilha(pedido_id, id);
"""


class RepositorioTrilha:
    """Acesso serializado ao SQLite de pedidos, pendências, acessos e trilha."""

    def __init__(self, caminho: Path | str | None = None) -> None:
        self.caminho = Path(
            caminho if caminho is not None else obter_configuracao().esteira_db_path
        )
        self._conn: aiosqlite.Connection | None = None
        self._abertura_lock = asyncio.Lock()
        self._escrita_lock = asyncio.Lock()

    async def _abrir(self) -> aiosqlite.Connection:
        self.caminho.parent.mkdir(parents=True, exist_ok=True)
        # isolation_level=None: cada statement só abre transação quando nós
        # emitirmos BEGIN/COMMIT explicitamente (usado em aplicar_retomada).
        conn = await aiosqlite.connect(str(self.caminho), isolation_level=None)
        conn.row_factory = aiosqlite.Row
        await conn.execute("PRAGMA journal_mode=WAL")
        await conn.execute("PRAGMA busy_timeout=5000")
        await conn.execute("PRAGMA foreign_keys=ON")
        await conn.executescript(_ESQUEMA)
        await conn.commit()
        self._conn = conn
        return conn

    async def _conexao(self) -> aiosqlite.Connection:
        if self._conn is not None:
            return self._conn
        async with self._abertura_lock:
            if self._conn is None:
                return await self._abrir()
        return self._conn  # type: ignore[return-value]

    async def iniciar(self) -> None:
        await self._conexao()

    async def fechar(self) -> None:
        async with self._escrita_lock:
            if self._conn is not None:
                await self._conn.close()
                self._conn = None

    # ------------------------------------------------------------------
    # Trilha
    # ------------------------------------------------------------------

    async def registrar(
        self, pedido_id: str, etapa: str, detalhe: Any = None
    ) -> dict[str, Any]:
        detalhe_limpo = para_json(detalhe if detalhe is not None else {})
        conn = await self._conexao()
        async with self._escrita_lock:
            horario = agora_iso()
            await conn.execute(
                "INSERT INTO trilha(pedido_id, horario, etapa, detalhe) "
                "VALUES (?, ?, ?, ?)",
                (pedido_id, horario, etapa, _dumps(detalhe_limpo)),
            )
            await conn.commit()
        return {"horario": horario, "etapa": etapa, "detalhe": detalhe_limpo}

    async def listar_trilha(self, pedido_id: str) -> list[dict[str, Any]]:
        conn = await self._conexao()
        cursor = await conn.execute(
            "SELECT horario, etapa, detalhe FROM trilha "
            "WHERE pedido_id = ? ORDER BY id",
            (pedido_id,),
        )
        linhas = await cursor.fetchall()
        await cursor.close()
        return [
            {
                "horario": linha["horario"],
                "etapa": linha["etapa"],
                "detalhe": _loads(linha["detalhe"]),
            }
            for linha in linhas
        ]

    # ------------------------------------------------------------------
    # Pedidos
    # ------------------------------------------------------------------

    async def criar_pedido(self, pedido_id: str) -> None:
        agora = agora_iso()
        conn = await self._conexao()
        async with self._escrita_lock:
            await conn.execute(
                "INSERT OR IGNORE INTO pedidos"
                "(pedido_id, situacao, pedido_json, criado_em, atualizado_em) "
                "VALUES (?, 'em_andamento', NULL, ?, ?)",
                (pedido_id, agora, agora),
            )
            await conn.commit()

    async def definir_pedido(self, pedido_id: str, pedido: dict[str, Any]) -> None:
        agora = agora_iso()
        conn = await self._conexao()
        async with self._escrita_lock:
            await conn.execute(
                "INSERT INTO pedidos"
                "(pedido_id, situacao, pedido_json, criado_em, atualizado_em) "
                "VALUES (?, 'em_andamento', ?, ?, ?) "
                "ON CONFLICT(pedido_id) DO UPDATE SET "
                "pedido_json = excluded.pedido_json, "
                "atualizado_em = excluded.atualizado_em",
                (pedido_id, _dumps(pedido), agora, agora),
            )
            await conn.commit()

    async def atualizar_situacao(self, pedido_id: str, situacao: str) -> None:
        agora = agora_iso()
        conn = await self._conexao()
        async with self._escrita_lock:
            await conn.execute(
                "INSERT INTO pedidos"
                "(pedido_id, situacao, pedido_json, criado_em, atualizado_em) "
                "VALUES (?, ?, NULL, ?, ?) "
                "ON CONFLICT(pedido_id) DO UPDATE SET "
                "situacao = excluded.situacao, "
                "atualizado_em = excluded.atualizado_em",
                (pedido_id, situacao, agora, agora),
            )
            await conn.commit()

    # ------------------------------------------------------------------
    # Pendências
    # ------------------------------------------------------------------

    @staticmethod
    def _formatar_pendencia(linha: aiosqlite.Row) -> dict[str, Any]:
        return {
            "id": linha["pendencia_id"],
            "pedido_id": linha["pedido_id"],
            "tipo": linha["tipo"],
            "mensagem": linha["mensagem"],
            "interrupt_id": linha["interrupt_id"],
            "gestor": _loads(linha["gestor_json"]),
            "acessos_sensiveis": _loads(linha["acessos_sensiveis_json"]),
            "payload": _loads(linha["payload_json"]),
            "status": linha["status"],
            "criada_em": linha["criada_em"],
            "respondida_em": linha["respondida_em"],
            "resposta": _loads(linha["resposta_json"]),
        }

    async def criar_pendencia(
        self,
        *,
        pedido_id: str,
        tipo: str,
        mensagem: str,
        interrupt_id: str,
        gestor: dict[str, Any] | None = None,
        acessos_sensiveis: list[dict[str, Any]] | None = None,
        payload: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        pendencia_id = str(uuid.uuid4())
        agora = agora_iso()
        conn = await self._conexao()
        async with self._escrita_lock:
            await conn.execute(
                "INSERT INTO pendencias"
                "(pendencia_id, pedido_id, tipo, mensagem, interrupt_id, "
                "gestor_json, acessos_sensiveis_json, payload_json, status, "
                "criada_em) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'ativa', ?)",
                (
                    pendencia_id,
                    pedido_id,
                    tipo,
                    mensagem,
                    interrupt_id,
                    _dumps(gestor) if gestor is not None else None,
                    _dumps(acessos_sensiveis)
                    if acessos_sensiveis is not None
                    else None,
                    _dumps(payload) if payload is not None else None,
                    agora,
                ),
            )
            await conn.commit()
        return {
            "id": pendencia_id,
            "pedido_id": pedido_id,
            "tipo": tipo,
            "mensagem": mensagem,
            "interrupt_id": interrupt_id,
            "gestor": gestor,
            "acessos_sensiveis": acessos_sensiveis,
            "payload": payload,
            "status": "ativa",
            "criada_em": agora,
        }

    async def obter_pendencia_ativa(self, pedido_id: str) -> dict[str, Any] | None:
        conn = await self._conexao()
        cursor = await conn.execute(
            "SELECT * FROM pendencias WHERE pedido_id = ? AND status = 'ativa'",
            (pedido_id,),
        )
        linha = await cursor.fetchone()
        await cursor.close()
        return self._formatar_pendencia(linha) if linha else None

    async def obter_pendencia(self, pendencia_id: str) -> dict[str, Any] | None:
        conn = await self._conexao()
        cursor = await conn.execute(
            "SELECT * FROM pendencias WHERE pendencia_id = ?", (pendencia_id,)
        )
        linha = await cursor.fetchone()
        await cursor.close()
        return self._formatar_pendencia(linha) if linha else None

    async def marcar_pendencia_respondida(
        self, pendencia_id: str, resposta: Any
    ) -> None:
        agora = agora_iso()
        conn = await self._conexao()
        async with self._escrita_lock:
            await conn.execute(
                "UPDATE pendencias SET status = 'respondida', "
                "respondida_em = ?, resposta_json = ? "
                "WHERE pendencia_id = ? AND status = 'ativa'",
                (agora, _dumps(resposta), pendencia_id),
            )
            await conn.commit()

    async def aplicar_retomada(
        self,
        *,
        pedido_id: str,
        pendencia_respondida_id: str,
        resposta: Any,
        situacao: str,
        pedido_estruturado: dict[str, Any] | None = None,
        nova_pendencia: dict[str, Any] | None = None,
    ) -> dict[str, Any] | None:
        """Fecha a pendência respondida e aplica o novo estado em transação.

        Só é chamada pela API depois que a retomada do workflow conclui com
        sucesso. Se houver uma nova pergunta (ex.: resposta inválida), a
        pendência antiga é marcada como respondida e a nova entra como ativa
        na mesma transação.
        """
        agora = agora_iso()
        conn = await self._conexao()
        nova_pendencia_criada: dict[str, Any] | None = None
        async with self._escrita_lock:
            try:
                await conn.execute("BEGIN IMMEDIATE")
                cursor = await conn.execute(
                    "SELECT status FROM pendencias WHERE pendencia_id = ? "
                    "AND pedido_id = ?",
                    (pendencia_respondida_id, pedido_id),
                )
                linha = await cursor.fetchone()
                await cursor.close()
                if linha is None or linha["status"] != "ativa":
                    raise ValueError("pendência não está ativa")
                await conn.execute(
                    "UPDATE pendencias SET status = 'respondida', "
                    "respondida_em = ?, resposta_json = ? "
                    "WHERE pendencia_id = ?",
                    (agora, _dumps(resposta), pendencia_respondida_id),
                )
                if nova_pendencia is not None:
                    pendencia_id = str(uuid.uuid4())
                    await conn.execute(
                        "INSERT INTO pendencias"
                        "(pendencia_id, pedido_id, tipo, mensagem, interrupt_id, "
                        "gestor_json, acessos_sensiveis_json, payload_json, "
                        "status, criada_em) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'ativa', ?)",
                        (
                            pendencia_id,
                            pedido_id,
                            nova_pendencia["tipo"],
                            nova_pendencia["mensagem"],
                            nova_pendencia["interrupt_id"],
                            _dumps(nova_pendencia.get("gestor"))
                            if nova_pendencia.get("gestor") is not None
                            else None,
                            _dumps(nova_pendencia.get("acessos_sensiveis"))
                            if nova_pendencia.get("acessos_sensiveis") is not None
                            else None,
                            _dumps(nova_pendencia.get("payload"))
                            if nova_pendencia.get("payload") is not None
                            else None,
                            agora,
                        ),
                    )
                    nova_pendencia_criada = {
                        "id": pendencia_id,
                        **nova_pendencia,
                        "status": "ativa",
                        "criada_em": agora,
                    }
                if pedido_estruturado is not None:
                    await conn.execute(
                        "UPDATE pedidos SET situacao = ?, pedido_json = ?, "
                        "atualizado_em = ? WHERE pedido_id = ?",
                        (situacao, _dumps(pedido_estruturado), agora, pedido_id),
                    )
                else:
                    await conn.execute(
                        "UPDATE pedidos SET situacao = ?, atualizado_em = ? "
                        "WHERE pedido_id = ?",
                        (situacao, agora, pedido_id),
                    )
                await conn.commit()
            except Exception:
                await conn.rollback()
                raise
        return nova_pendencia_criada

    # ------------------------------------------------------------------
    # Acessos
    # ------------------------------------------------------------------

    async def registrar_acesso(
        self, pedido_id: str, tipo: str, sistema: str, recurso: str
    ) -> None:
        agora = agora_iso()
        conn = await self._conexao()
        async with self._escrita_lock:
            await conn.execute(
                "INSERT OR IGNORE INTO acessos"
                "(pedido_id, tipo, sistema, recurso, criado_em) "
                "VALUES (?, ?, ?, ?, ?)",
                (pedido_id, tipo, sistema, recurso, agora),
            )
            await conn.commit()

    async def listar_acessos(self, pedido_id: str, tipo: str) -> list[dict[str, str]]:
        conn = await self._conexao()
        cursor = await conn.execute(
            "SELECT sistema, recurso FROM acessos "
            "WHERE pedido_id = ? AND tipo = ? ORDER BY rowid",
            (pedido_id, tipo),
        )
        linhas = await cursor.fetchall()
        await cursor.close()
        return [
            {"sistema": linha["sistema"], "recurso": linha["recurso"]}
            for linha in linhas
        ]

    # ------------------------------------------------------------------
    # Visão consolidada
    # ------------------------------------------------------------------

    async def obter_pedido(self, pedido_id: str) -> dict[str, Any] | None:
        conn = await self._conexao()
        cursor = await conn.execute(
            "SELECT * FROM pedidos WHERE pedido_id = ?", (pedido_id,)
        )
        linha = await cursor.fetchone()
        await cursor.close()
        if linha is None:
            return None
        pendencia = await self.obter_pendencia_ativa(pedido_id)
        criados = await self.listar_acessos(pedido_id, "criado")
        revogados = await self.listar_acessos(pedido_id, "revogado")
        return {
            "pedido_id": pedido_id,
            "situacao": linha["situacao"],
            "pedido": _loads(linha["pedido_json"]),
            "pendencia": pendencia,
            "acessos": {"criados": criados, "revogados": revogados},
            "criado_em": linha["criado_em"],
            "atualizado_em": linha["atualizado_em"],
        }


# ----------------------------------------------------------------------
# Plugin de auditoria do ADK
# ----------------------------------------------------------------------


def _pedido_id_do_contexto(contexto: Any) -> str | None:
    """Extrai o id da sessão (igual ao pedido_id) de um contexto ADK."""
    try:
        sessao = getattr(contexto, "session", None)
        if sessao is not None and getattr(sessao, "id", None):
            return str(sessao.id)
    except Exception:  # noqa: BLE001
        pass
    try:
        invocation_context = getattr(contexto, "_invocation_context", None)
        sessao = getattr(invocation_context, "session", None)
        if sessao is not None and getattr(sessao, "id", None):
            return str(sessao.id)
    except Exception:  # noqa: BLE001
        pass
    return None


def _resumir(valor: Any, limite: int = 2000) -> Any:
    limpo = para_json(valor)
    if isinstance(limpo, str):
        return limpo if len(limpo) <= limite else limpo[:limite] + "…"
    texto = json.dumps(limpo, ensure_ascii=False, default=str)
    if len(texto) <= limite:
        return limpo
    return texto[:limite] + "…"


def _texto_evento(evento: Any) -> str:
    conteudo = getattr(evento, "content", None)
    partes = getattr(conteudo, "parts", None) or []
    return "".join(
        getattr(parte, "text", "") or ""
        for parte in partes
        if not getattr(parte, "thought", False)
    ).strip()


class TrilhaPlugin(BasePlugin):
    """Registra eventos de agentes, modelos e ferramentas MCP na trilha."""

    def __init__(self, repositorio: RepositorioTrilha, name: str = "trilha_nimbus"):
        super().__init__(name=name)
        self.repositorio = repositorio

    async def _registrar(self, contexto: Any, etapa: str, detalhe: Any) -> None:
        pedido_id = _pedido_id_do_contexto(contexto)
        if not pedido_id:
            return
        try:
            await self.repositorio.registrar(pedido_id, etapa, detalhe)
        except Exception:  # noqa: BLE001 - auditoria não pode derrubar o fluxo
            return

    async def before_agent_callback(self, *, agent, callback_context):
        await self._registrar(
            callback_context, "agente_inicio", {"agente": getattr(agent, "name", "")}
        )
        return None

    async def after_agent_callback(self, *, agent, callback_context):
        await self._registrar(
            callback_context, "agente_fim", {"agente": getattr(agent, "name", "")}
        )
        return None

    async def before_tool_callback(self, *, tool, tool_args, tool_context):
        await self._registrar(
            tool_context,
            "tool_inicio",
            {
                "ferramenta": getattr(tool, "name", ""),
                "argumentos": _resumir(tool_args),
            },
        )
        return None

    async def after_tool_callback(self, *, tool, tool_args, tool_context, result):
        await self._registrar(
            tool_context,
            "tool_fim",
            {
                "ferramenta": getattr(tool, "name", ""),
                "argumentos": _resumir(tool_args),
                "resultado": _resumir(result),
            },
        )
        return None

    async def on_tool_error_callback(self, *, tool, tool_args, tool_context, error):
        await self._registrar(
            tool_context,
            "tool_erro",
            {
                "ferramenta": getattr(tool, "name", ""),
                "argumentos": _resumir(tool_args),
                "erro": str(error),
            },
        )
        return None

    async def on_event_callback(self, *, invocation_context, event):
        # A saída final do agente não chega aqui como saída de nó; o pedido
        # estruturado é registrado por nó de código. Aqui guardamos apenas os
        # eventos relevantes do agente interpretador (texto/chamadas/respostas).
        autor = getattr(event, "author", "")
        if autor != "interpretar":
            return None
        texto = _texto_evento(event)
        chamadas = []
        try:
            for chamada in event.get_function_calls():
                chamadas.append(
                    {
                        "nome": chamada.name,
                        "argumentos": _resumir(chamada.args),
                    }
                )
        except Exception:  # noqa: BLE001
            pass
        respostas = []
        try:
            for resposta in event.get_function_responses():
                respostas.append(
                    {
                        "nome": resposta.name,
                        "resposta": _resumir(resposta.response),
                    }
                )
        except Exception:  # noqa: BLE001
            pass
        if not texto and not chamadas and not respostas:
            return None
        detalhe: dict[str, Any] = {}
        if texto:
            detalhe["texto"] = texto[:2000]
        if chamadas:
            detalhe["chamadas"] = chamadas
        if respostas:
            detalhe["respostas"] = respostas
        await self._registrar(invocation_context, "agente_evento", detalhe)
        return None
