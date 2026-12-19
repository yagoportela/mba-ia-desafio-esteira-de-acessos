"""Orquestração de execução da esteira: sessão ADK, Runner e tradução de eventos."""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from typing import Any

from google.adk.apps.app import App
from google.adk.events import Event
from google.adk.runners import Runner
from google.adk.sessions import DatabaseSessionService
from google.genai import types

from .agentes import criar_agente_interpretador
from .config import garantir_diretorio_var, obter_configuracao
from .mcp_diretorio import DiretorioMCP
from .sistemas import SistemasNimbus
from .trilha import RepositorioTrilha, TrilhaPlugin
from .workflow import construir_workflow

APP_NAME = "esteira_acessos"
USER_ID = "rh"
NOME_FUNCAO_INPUT = "adk_request_input"


class PedidoNaoEncontradoError(LookupError):
    """Pedido inexistente."""


class PendenciaInvalidaError(LookupError):
    """Pendência inexistente, de outro pedido ou já respondida."""


class RespostaInvalidaError(ValueError):
    """Formato de resposta incompatível com o tipo da pendência."""


@dataclass
class _Pausa:
    interrupt_id: str
    tipo: str
    mensagem: str
    payload: dict[str, Any]
    gestor: dict[str, Any] | None
    acessos_sensiveis: list[dict[str, Any]] | None


def _extrair_pausa(eventos: list[Event]) -> _Pausa | None:
    """Encontra o evento `adk_request_input` que representa uma pausa."""
    for evento in eventos:
        try:
            chamadas = evento.get_function_calls()
        except Exception:  # noqa: BLE001
            chamadas = []
        for chamada in chamadas or []:
            if chamada.name != NOME_FUNCAO_INPUT:
                continue
            args = dict(chamada.args or {})
            payload = args.get("payload") or {}
            if not isinstance(payload, dict):
                payload = {"payload": payload}
            interrupt_id = (
                chamada.id
                or args.get("interruptId")
                or args.get("interrupt_id")
                or ""
            )
            mensagem = (
                args.get("message")
                or payload.get("mensagem")
                or "Pode me informar o dado que falta?"
            )
            tipo = payload.get("tipo") or "dado_faltante"
            return _Pausa(
                interrupt_id=str(interrupt_id),
                tipo=str(tipo),
                mensagem=str(mensagem),
                payload=payload,
                gestor=payload.get("gestor"),
                acessos_sensiveis=payload.get("acessos_sensiveis"),
            )
    return None


def _validar_resposta(tipo_pendencia: str, resposta: Any) -> None:
    if not isinstance(resposta, dict):
        raise RespostaInvalidaError("o campo 'resposta' deve ser um objeto JSON")
    if tipo_pendencia == "dado_faltante":
        texto = resposta.get("texto")
        if not isinstance(texto, str):
            raise RespostaInvalidaError(
                "para pendência 'dado_faltante' esperado {'texto': '...'}"
            )
    elif tipo_pendencia == "aprovacao":
        if not isinstance(resposta.get("aprovado"), bool):
            raise RespostaInvalidaError(
                "para pendência 'aprovacao' esperado {'aprovado': true|false}"
            )


def _formatar_pendencia(pendencia: dict[str, Any] | None) -> dict[str, Any] | None:
    if not pendencia:
        return None
    resultado: dict[str, Any] = {
        "id": pendencia["id"],
        "tipo": pendencia["tipo"],
        "mensagem": pendencia["mensagem"],
    }
    if pendencia["tipo"] == "aprovacao":
        resultado["gestor"] = pendencia.get("gestor")
        resultado["acessos_sensiveis"] = pendencia.get("acessos_sensiveis")
    return resultado


class Execucao:
    """Dono do Runner, do serviço de sessões e do repositório de trilha."""

    def __init__(
        self,
        *,
        repositorio: RepositorioTrilha | None = None,
        sistemas: SistemasNimbus | None = None,
        diretorio: DiretorioMCP | None = None,
        agente_interpretador: Any | None = None,
    ) -> None:
        self.config = obter_configuracao()
        self.repositorio = repositorio or RepositorioTrilha(
            self.config.esteira_db_path
        )
        self.sistemas = sistemas or SistemasNimbus()
        self.diretorio = diretorio or DiretorioMCP()
        self.agente_interpretador = agente_interpretador
        self.session_service: DatabaseSessionService | None = None
        self.runner: Runner | None = None
        self._iniciado = False

    async def iniciar(self) -> None:
        if self._iniciado:
            return
        garantir_diretorio_var()
        await self.repositorio.iniciar()
        self.session_service = DatabaseSessionService(
            self.config.adk_sessions_db_url
        )
        agente = self.agente_interpretador or criar_agente_interpretador()
        workflow = construir_workflow(
            repositorio=self.repositorio,
            sistemas=self.sistemas,
            diretorio=self.diretorio,
            agente_interpretador=agente,
        )
        app = App(
            name=APP_NAME,
            root_agent=workflow,
            plugins=[TrilhaPlugin(self.repositorio)],
        )
        self.runner = Runner(app=app, session_service=self.session_service)
        self._iniciado = True

    async def fechar(self) -> None:
        if self.runner is not None and hasattr(self.runner, "close"):
            try:
                await self.runner.close()
            except Exception:  # noqa: BLE001
                pass
        if self.session_service is not None and hasattr(
            self.session_service, "db_engine"
        ):
            try:
                await self.session_service.db_engine.dispose()
            except Exception:  # noqa: BLE001
                pass
        await self.repositorio.fechar()
        self._iniciado = False

    def _garantir_iniciado(self) -> Runner:
        if not self._iniciado or self.runner is None or self.session_service is None:
            raise RuntimeError("Execucao.iniciar() não foi chamado")
        return self.runner

    async def _rodar(
        self, pedido_id: str, new_message: types.Content
    ) -> tuple[list[Event], Exception | None]:
        runner = self._garantir_iniciado()
        eventos: list[Event] = []
        try:
            async for evento in runner.run_async(
                user_id=USER_ID,
                session_id=pedido_id,
                new_message=new_message,
            ):
                eventos.append(evento)
        except Exception as erro:  # noqa: BLE001
            await self.repositorio.registrar(
                pedido_id,
                "falha",
                {"erro": f"{type(erro).__name__}: {erro}"[:2000]},
            )
            return eventos, erro
        erros = [e for e in eventos if getattr(e, "error_code", None)]
        if erros:
            primeiro = erros[0]
            erro = RuntimeError(
                f"{primeiro.error_code}: {primeiro.error_message}"
            )
            await self.repositorio.registrar(
                pedido_id, "falha", {"erro": str(erro)[:2000]}
            )
            return eventos, erro
        return eventos, None

    async def _montar_resposta(self, pedido_id: str) -> dict[str, Any] | None:
        visao = await self.repositorio.obter_pedido(pedido_id)
        if visao is None:
            return None
        situacao = visao["situacao"]
        pendencia_ativa = await self.repositorio.obter_pendencia_ativa(pedido_id)
        if pendencia_ativa and situacao not in ("concluido", "falhou"):
            situacao = "aguardando_resposta"
        if not pendencia_ativa and situacao == "em_andamento":
            situacao = "falhou"
        pedido = visao.get("pedido")
        if isinstance(pedido, dict):
            pedido = {k: v for k, v in pedido.items() if v is not None}
            if not pedido:
                pedido = None
        return {
            "pedido_id": pedido_id,
            "situacao": situacao,
            "pendencia": _formatar_pendencia(pendencia_ativa),
            "pedido": pedido,
            "acessos": visao["acessos"],
        }

    async def _registrar_pendencia(
        self, pedido_id: str, pausa: _Pausa
    ) -> None:
        await self.repositorio.criar_pendencia(
            pedido_id=pedido_id,
            tipo=pausa.tipo,
            mensagem=pausa.mensagem,
            interrupt_id=pausa.interrupt_id,
            gestor=pausa.gestor,
            acessos_sensiveis=pausa.acessos_sensiveis,
            payload=pausa.payload,
        )

    # ------------------------------------------------------------------
    # Operações do contrato
    # ------------------------------------------------------------------

    async def iniciar_pedido(self, texto: str) -> dict[str, Any]:
        self._garantir_iniciado()
        assert self.session_service is not None
        pedido_id = str(uuid.uuid4())
        await self.repositorio.criar_pedido(pedido_id)
        await self.repositorio.registrar(
            pedido_id, "pedido_recebido", {"texto": texto}
        )
        try:
            await self.session_service.create_session(
                app_name=APP_NAME,
                user_id=USER_ID,
                session_id=pedido_id,
                state={"pedido_id": pedido_id},
            )
        except Exception as erro:  # noqa: BLE001
            await self.repositorio.registrar(
                pedido_id,
                "falha",
                {"erro": f"{type(erro).__name__}: {erro}"[:2000]},
            )
            await self.repositorio.atualizar_situacao(pedido_id, "falhou")
            resposta = await self._montar_resposta(pedido_id)
            assert resposta is not None
            return resposta

        mensagem = types.Content(
            role="user", parts=[types.Part(text=texto)]
        )
        eventos, erro = await self._rodar(pedido_id, mensagem)
        if erro is not None:
            await self.repositorio.atualizar_situacao(pedido_id, "falhou")
        else:
            pausa = _extrair_pausa(eventos)
            if pausa is not None:
                await self._registrar_pendencia(pedido_id, pausa)
                await self.repositorio.atualizar_situacao(
                    pedido_id, "aguardando_resposta"
                )
            else:
                visao = await self.repositorio.obter_pedido(pedido_id)
                if visao and visao["situacao"] == "em_andamento":
                    await self.repositorio.atualizar_situacao(
                        pedido_id, "concluido"
                    )
        resposta = await self._montar_resposta(pedido_id)
        assert resposta is not None
        return resposta

    async def retomar_pedido(
        self,
        pedido_id: str,
        pendencia_id: str,
        resposta: dict[str, Any],
    ) -> dict[str, Any]:
        self._garantir_iniciado()
        visao = await self.repositorio.obter_pedido(pedido_id)
        if visao is None:
            raise PedidoNaoEncontradoError(pedido_id)
        pendencia = await self.repositorio.obter_pendencia(pendencia_id)
        if (
            pendencia is None
            or pendencia["pedido_id"] != pedido_id
            or pendencia["status"] != "ativa"
        ):
            raise PendenciaInvalidaError(pendencia_id)
        _validar_resposta(pendencia["tipo"], resposta)

        await self.repositorio.registrar(
            pedido_id,
            "resposta_recebida",
            {
                "pendencia_id": pendencia_id,
                "tipo": pendencia["tipo"],
                "resposta": resposta,
            },
        )
        parte = types.Part(
            function_response=types.FunctionResponse(
                id=pendencia["interrupt_id"],
                name=NOME_FUNCAO_INPUT,
                response=resposta,
            )
        )
        mensagem = types.Content(role="user", parts=[parte])
        eventos, erro = await self._rodar(pedido_id, mensagem)

        if erro is not None:
            # A pendência permanece ativa: só fechamos/substituímos depois
            # que a retomada do workflow concluir com sucesso.
            resultado = await self._montar_resposta(pedido_id)
            assert resultado is not None
            return resultado

        pausa = _extrair_pausa(eventos)
        if pausa is not None:
            nova_pendencia = {
                "tipo": pausa.tipo,
                "mensagem": pausa.mensagem,
                "interrupt_id": pausa.interrupt_id,
                "gestor": pausa.gestor,
                "acessos_sensiveis": pausa.acessos_sensiveis,
                "payload": pausa.payload,
            }
            await self.repositorio.aplicar_retomada(
                pedido_id=pedido_id,
                pendencia_respondida_id=pendencia_id,
                resposta=resposta,
                situacao="aguardando_resposta",
                nova_pendencia=nova_pendencia,
            )
        else:
            await self.repositorio.aplicar_retomada(
                pedido_id=pedido_id,
                pendencia_respondida_id=pendencia_id,
                resposta=resposta,
                situacao="concluido",
            )
        resultado = await self._montar_resposta(pedido_id)
        assert resultado is not None
        return resultado

    async def consultar_pedido(self, pedido_id: str) -> dict[str, Any] | None:
        return await self._montar_resposta(pedido_id)

    async def consultar_trilha(
        self, pedido_id: str
    ) -> list[dict[str, Any]] | None:
        visao = await self.repositorio.obter_pedido(pedido_id)
        if visao is None:
            return None
        return await self.repositorio.listar_trilha(pedido_id)
