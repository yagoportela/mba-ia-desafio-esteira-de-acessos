"""Workflow da esteira de acessos da Nimbus no Google ADK 2.2.0.

O grafo combina:
- agente interpretador (LlmAgent com output_schema + McpToolset);
- nós de código determinísticos para validar diretório, aplicar a política e
  provisionar/revogar acessos;
- `RequestInput` para perguntar ao RH e para aprovação do gestor;
- fan-out paralelo para os quatro sistemas com `JoinNode`;
- persistência de histórico de perguntas/respostas e da trilha em SQLite.
"""

from __future__ import annotations

import asyncio
import json
import uuid
from typing import Any

from google.adk.agents.context import Context
from google.adk.events import RequestInput
from google.adk.workflow import START, JoinNode, Workflow, node
from google.genai import types
from pydantic import BaseModel

from .agentes import criar_agente_interpretador
from .mcp_diretorio import (
    DiretorioMCP,
    normalizar_texto,
    resolver_cargo,
    resolver_nivel,
)
from .politica import (
    gerar_email,
    planejar_admissao,
    planejar_desligamento,
)
from .schemas import (
    Acesso,
    PedidoEstruturado,
    PedidoExtraido,
    PlanoAcessos,
    RespostaAprovacao,
    RespostaTexto,
)
from .sistemas import SistemasNimbus, chave_idempotencia_chat
from .trilha import RepositorioTrilha

# Chaves persistidas no estado da sessão do ADK.
K_TEXTO_ORIGINAL = "texto_original"
K_HISTORICO = "historico_perguntas"
K_EXTRAIDO = "pedido_extraido"
K_ESTRUTURADO = "pedido_estruturado"
K_EMAIL = "email_pessoa"
K_GESTOR = "gestor_time"
K_PLANO_ADMISSAO = "plano_admissao"
K_PLANO_DESLIGAMENTO = "plano_desligamento"
K_PERGUNTA_ATUAL = "pergunta_atual"
K_DECISAO_GESTOR = "decisao_gestor"


def _pedido_id(ctx: Context) -> str:
    return str(ctx.state.get("pedido_id") or ctx.session.id)


def _texto_de(node_input: Any) -> str:
    if isinstance(node_input, types.Content):
        return "".join(
            parte.text for parte in (node_input.parts or []) if getattr(parte, "text", None)
        ).strip()
    if isinstance(node_input, str):
        return node_input.strip()
    if isinstance(node_input, dict):
        for chave in ("texto", "message", "content"):
            valor = node_input.get(chave)
            if isinstance(valor, str):
                return valor.strip()
        return json.dumps(node_input, ensure_ascii=False)
    if node_input is None:
        return ""
    return str(node_input).strip()


def _valor_resposta(ctx: Context) -> Any:
    if not ctx.resume_inputs:
        return None
    return next(iter(ctx.resume_inputs.values()))


def _texto_da_resposta(resposta: Any) -> str:
    if isinstance(resposta, dict):
        for chave in ("texto", "resposta", "content", "result"):
            if chave in resposta:
                return _texto_da_resposta(resposta[chave])
        if len(resposta) == 1:
            return _texto_da_resposta(next(iter(resposta.values())))
        return json.dumps(resposta, ensure_ascii=False)
    if isinstance(resposta, str):
        return resposta.strip()
    if resposta is None:
        return ""
    return str(resposta).strip()


def _aprovado_da_resposta(resposta: Any) -> bool:
    if isinstance(resposta, bool):
        return resposta
    if isinstance(resposta, dict):
        if isinstance(resposta.get("aprovado"), bool):
            return resposta["aprovado"]
        if "result" in resposta:
            return _aprovado_da_resposta(resposta["result"])
    raise ValueError(
        "Resposta de aprovação inválida; esperado {'aprovado': true|false}"
    )


def _limpar_prefixo(valor: str, prefixos: tuple[str, ...]) -> str:
    texto = valor.strip().strip(".")
    normalizado = normalizar_texto(texto)
    for prefixo in prefixos:
        if normalizado.startswith(prefixo):
            resto = texto[len(prefixo) :].lstrip(" :-")
            if resto:
                return resto
    return texto


def _montar_prompt(ctx: Context) -> str:
    texto_original = ctx.state.get(K_TEXTO_ORIGINAL) or ""
    historico = list(ctx.state.get(K_HISTORICO) or [])
    ultimo = ctx.state.get(K_EXTRAIDO)

    linhas = [
        "Pedido original do RH (texto livre):",
        texto_original or "(vazio)",
        "",
        "Histórico de perguntas e respostas (em ordem):",
    ]
    if historico:
        for indice, item in enumerate(historico, start=1):
            pergunta = item.get("pergunta", "") if isinstance(item, dict) else ""
            resposta = item.get("resposta", "") if isinstance(item, dict) else ""
            linhas.append(f"{indice}. Pergunta: {pergunta}")
            linhas.append(f"   Resposta do RH: {resposta}")
    else:
        linhas.append("(nenhuma pergunta ainda)")
    linhas.extend(
        [
            "",
            "Último pedido estruturado extraído (pode estar incompleto):",
            json.dumps(ultimo, ensure_ascii=False) if ultimo else "null",
            "",
            "Extraia o pedido completo combinando o texto original, todo o "
            "histórico de perguntas/respostas e o último pedido extraído. "
            "Preserve os campos já corretos e incorpore apenas as respostas "
            "novas. Deixe null o que continua ausente e não invente valores.",
        ]
    )
    return "\n".join(linhas)


def construir_workflow(
    *,
    repositorio: RepositorioTrilha,
    sistemas: SistemasNimbus | None = None,
    diretorio: DiretorioMCP | None = None,
    agente_interpretador: Any | None = None,
) -> Workflow:
    """Monta e valida o grafo do workflow da esteira."""
    sistemas = sistemas or SistemasNimbus()
    diretorio = diretorio or DiretorioMCP()
    agente = agente_interpretador or criar_agente_interpretador()

    async def ao_registrar_chamada(
        pedido_id: str, fase: str, tentativa: dict[str, Any]
    ) -> None:
        detalhe = {"fase": fase, **tentativa}
        await repositorio.registrar(pedido_id, "sistema_chamada", detalhe)

    # ------------------------------------------------------------------
    # Nós do ciclo de interpretação e validação
    # ------------------------------------------------------------------

    @node(name="preparar_contexto")
    async def preparar_contexto(ctx: Context, node_input: Any) -> dict[str, Any]:
        if not ctx.state.get(K_TEXTO_ORIGINAL):
            texto = _texto_de(node_input)
            if texto:
                ctx.state[K_TEXTO_ORIGINAL] = texto
        if ctx.state.get(K_HISTORICO) is None:
            ctx.state[K_HISTORICO] = []
        prompt = _montar_prompt(ctx)
        ctx.state["prompt_interpretacao"] = prompt
        pedido_id = _pedido_id(ctx)
        await repositorio.registrar(
            pedido_id,
            "contexto_montado",
            {
                "texto_original": ctx.state.get(K_TEXTO_ORIGINAL, ""),
                "perguntas_no_historico": len(ctx.state.get(K_HISTORICO) or []),
            },
        )
        return {"prompt": prompt}

    @node(name="registrar_pedido")
    async def registrar_pedido(ctx: Context, node_input: Any) -> dict[str, Any]:
        bruto: Any = node_input
        if isinstance(bruto, BaseModel):
            bruto = bruto.model_dump()
        elif isinstance(bruto, str):
            try:
                bruto = json.loads(bruto)
            except ValueError:
                bruto = {}
        if not isinstance(bruto, dict):
            bruto = {}
        extraido = PedidoExtraido.model_validate(bruto)
        dados = extraido.model_dump()
        ctx.state[K_EXTRAIDO] = dados
        pedido_id = _pedido_id(ctx)
        await repositorio.registrar(pedido_id, "pedido_extraido", dados)
        await repositorio.definir_pedido(
            pedido_id, {k: v for k, v in dados.items() if v is not None}
        )
        return dados

    def _pedir(ctx: Context, campo: str, mensagem: str) -> dict[str, Any]:
        ctx.state[K_PERGUNTA_ATUAL] = {"campo": campo, "mensagem": mensagem}
        ctx.route = "perguntar"
        return {"status": "perguntar", "campo": campo, "mensagem": mensagem}

    @node(name="validar_diretorio")
    async def validar_diretorio(ctx: Context) -> dict[str, Any]:
        pedido_id = _pedido_id(ctx)
        bruto = ctx.state.get(K_EXTRAIDO) or {}
        extraido = PedidoExtraido.model_validate(bruto)

        if not extraido.tipo:
            return _pedir(
                ctx, "tipo", "O pedido é de admissão ou de desligamento?"
            )
        pessoa = (extraido.pessoa or "").strip()
        if not pessoa:
            return _pedir(ctx, "pessoa", "Qual é o nome completo da pessoa?")

        if extraido.tipo == "admissao":
            time_bruto = (extraido.time or "").strip()
            if not time_bruto:
                return _pedir(ctx, "time", f"Qual é o time de {pessoa}?")
            time_valor = _limpar_prefixo(
                time_bruto, ("time de ", "time do ", "time da ", "time ", "equipe de ")
            )
            info_time = await diretorio.consultar_time(time_valor)
            if not info_time.get("encontrado"):
                return _pedir(
                    ctx,
                    "time",
                    f"O time '{time_valor}' não existe no diretório. "
                    f"Qual é o time de {pessoa}?",
                )
            time_id = str(info_time["id"])

            cargo_bruto = (extraido.cargo or "").strip()
            if not cargo_bruto:
                return _pedir(ctx, "cargo", f"Qual é o cargo de {pessoa}?")
            catalogo = await diretorio.listar_cargos()
            cargos = catalogo.get("cargos", [])
            niveis = catalogo.get("niveis", [])
            cargo_valor = _limpar_prefixo(cargo_bruto, ("cargo de ", "cargo "))
            cargo_id = resolver_cargo(cargos, cargo_valor)
            if cargo_id is None:
                return _pedir(
                    ctx,
                    "cargo",
                    f"O cargo '{cargo_valor}' não existe no diretório. "
                    f"Qual é o cargo de {pessoa}?",
                )

            nivel_bruto = (extraido.nivel or "").strip()
            if not nivel_bruto:
                return _pedir(ctx, "nivel", f"Qual é o nível de {pessoa}?")
            nivel_valor = _limpar_prefixo(nivel_bruto, ("nivel de ", "nivel "))
            nivel_id = resolver_nivel(niveis, nivel_valor)
            if nivel_id is None:
                return _pedir(
                    ctx,
                    "nivel",
                    f"O nível '{nivel_valor}' não existe no diretório. "
                    f"Qual é o nível de {pessoa}? "
                    f"Os níveis válidos são: {', '.join(niveis)}.",
                )

            estruturado = PedidoEstruturado(
                tipo="admissao",
                pessoa=pessoa,
                time=time_id,
                cargo=cargo_id,
                nivel=nivel_id,
            )
            email_pessoa = gerar_email(pessoa)
            gestor = info_time.get("gestor") or {}
            ctx.state[K_ESTRUTURADO] = estruturado.model_dump()
            ctx.state[K_EMAIL] = email_pessoa
            ctx.state[K_GESTOR] = gestor
            await repositorio.definir_pedido(pedido_id, estruturado.model_dump())
            await repositorio.registrar(
                pedido_id,
                "pedido_validado",
                {
                    "pedido": estruturado.model_dump(),
                    "email": email_pessoa,
                    "gestor": gestor,
                },
            )
            ctx.route = "admissao"
            return {"status": "valido", "pedido": estruturado.model_dump()}

        # Desligamento: pessoa precisa existir no diretório.
        colaborador = await diretorio.consultar_colaborador(pessoa)
        if not colaborador.get("encontrado"):
            return _pedir(
                ctx,
                "pessoa",
                f"Não encontrei '{pessoa}' no diretório. "
                "Qual é o nome completo da pessoa a ser desligada?",
            )
        estruturado = PedidoEstruturado(
            tipo="desligamento",
            pessoa=str(colaborador["nome"]),
            time=str(colaborador.get("time") or "") or None,
            cargo=str(colaborador.get("cargo") or "") or None,
            nivel=str(colaborador.get("nivel") or "") or None,
        )
        email_pessoa = str(colaborador["email"])
        ctx.state[K_ESTRUTURADO] = estruturado.model_dump()
        ctx.state[K_EMAIL] = email_pessoa
        await repositorio.definir_pedido(pedido_id, estruturado.model_dump())
        await repositorio.registrar(
            pedido_id,
            "pedido_validado",
            {"pedido": estruturado.model_dump(), "email": email_pessoa},
        )
        ctx.route = "desligamento"
        return {"status": "valido", "pedido": estruturado.model_dump()}

    @node(name="perguntar", rerun_on_resume=True)
    async def perguntar(ctx: Context):
        resposta = _valor_resposta(ctx)
        pergunta = ctx.state.get(K_PERGUNTA_ATUAL) or {}
        if resposta is not None:
            yield {
                "campo": pergunta.get("campo"),
                "mensagem": pergunta.get("mensagem", ""),
                "resposta_texto": _texto_da_resposta(resposta),
            }
            return

        campo = pergunta.get("campo") or "dados"
        mensagem = pergunta.get("mensagem") or "Pode me informar o dado que falta?"
        pedido_id = _pedido_id(ctx)
        await repositorio.registrar(
            pedido_id, "pergunta_ao_rh", {"campo": campo, "mensagem": mensagem}
        )
        yield RequestInput(
            interrupt_id=str(uuid.uuid4()),
            message=mensagem,
            payload={
                "tipo": "dado_faltante",
                "campo": campo,
                "mensagem": mensagem,
            },
            response_schema=RespostaTexto,
        )

    @node(name="registrar_resposta")
    async def registrar_resposta(ctx: Context, node_input: Any) -> dict[str, Any]:
        dados = node_input if isinstance(node_input, dict) else {}
        pergunta = dados.get("mensagem") or ""
        resposta = dados.get("resposta_texto") or _texto_de(node_input)
        historico = list(ctx.state.get(K_HISTORICO) or [])
        historico.append(
            {
                "campo": dados.get("campo"),
                "pergunta": pergunta,
                "resposta": resposta,
            }
        )
        ctx.state[K_HISTORICO] = historico
        ctx.state[K_PERGUNTA_ATUAL] = None
        pedido_id = _pedido_id(ctx)
        await repositorio.registrar(
            pedido_id,
            "resposta_rh",
            {
                "campo": dados.get("campo"),
                "pergunta": pergunta,
                "resposta": resposta,
            },
        )
        return {"ok": True, "historico": historico}

    # ------------------------------------------------------------------
    # Admissão: política + provisionamento paralelo + aprovação
    # ------------------------------------------------------------------

    @node(name="admissao_planejar")
    async def admissao_planejar(ctx: Context) -> dict[str, Any]:
        pedido_id = _pedido_id(ctx)
        pedido = PedidoEstruturado.model_validate(ctx.state[K_ESTRUTURADO])
        email_pessoa = str(ctx.state[K_EMAIL])
        plano = planejar_admissao(
            pedido.time or "", pedido.nivel or "", email_pessoa
        )
        dados_plano = plano.model_dump()
        ctx.state[K_PLANO_ADMISSAO] = dados_plano
        gestor = ctx.state.get(K_GESTOR) or {}
        await repositorio.registrar(
            pedido_id,
            "politica_aplicada",
            {
                "plano": dados_plano,
                "gestor": gestor,
                "email": email_pessoa,
            },
        )
        return dados_plano

    async def _provisionar_sistema(
        ctx: Context, sistema: str, fase: str
    ) -> dict[str, Any]:
        pedido_id = _pedido_id(ctx)
        email_pessoa = str(ctx.state[K_EMAIL])
        plano = PlanoAcessos.model_validate(ctx.state.get(K_PLANO_ADMISSAO) or {})
        if fase == "nao_sensivel":
            origem = plano.nao_sensiveis
        else:
            origem = plano.sensiveis
        acessos = [a for a in origem if a.sistema == sistema]
        if not acessos:
            return {"sistema": sistema, "fase": fase, "resultados": []}

        async def registrar_cb(tentativa: dict[str, Any]) -> None:
            await ao_registrar_chamada(pedido_id, fase, tentativa)

        async def provisionar_um(acesso: Acesso):
            if sistema == "email":
                return await sistemas.provisionar_email(
                    acesso.recurso, ao_registrar=registrar_cb
                )
            if sistema == "github":
                return await sistemas.provisionar_github(
                    acesso.recurso, email_pessoa, ao_registrar=registrar_cb
                )
            if sistema == "chat":
                chave = chave_idempotencia_chat(
                    pedido_id, acesso.recurso, email_pessoa, "adicionar"
                )
                return await sistemas.provisionar_chat(
                    acesso.recurso,
                    email_pessoa,
                    chave_idempotencia=chave,
                    ao_registrar=registrar_cb,
                )
            return await sistemas.provisionar_nuvem(
                acesso.recurso, email_pessoa, ao_registrar=registrar_cb
            )

        resultados = await asyncio.gather(
            *(provisionar_um(acesso) for acesso in acessos)
        )
        for resultado in resultados:
            await repositorio.registrar(
                pedido_id,
                "acesso_provisionado",
                {"fase": fase, **resultado.model_dump()},
            )
            if resultado.resultado in ("criado", "ja_existia"):
                await repositorio.registrar_acesso(
                    pedido_id,
                    "criado",
                    resultado.sistema,
                    resultado.recurso,
                )
        return {
            "sistema": sistema,
            "fase": fase,
            "resultados": [r.model_dump() for r in resultados],
        }

    def _no_provisionamento(sistema: str, fase: str):
        @node(name=f"prov_{sistema}_{'ns' if fase == 'nao_sensivel' else 's'}")
        async def executar(ctx: Context) -> dict[str, Any]:
            return await _provisionar_sistema(ctx, sistema, fase)

        return executar

    prov_email_ns = _no_provisionamento("email", "nao_sensivel")
    prov_github_ns = _no_provisionamento("github", "nao_sensivel")
    prov_chat_ns = _no_provisionamento("chat", "nao_sensivel")
    prov_nuvem_ns = _no_provisionamento("nuvem", "nao_sensivel")

    prov_email_s = _no_provisionamento("email", "sensivel")
    prov_github_s = _no_provisionamento("github", "sensivel")
    prov_chat_s = _no_provisionamento("chat", "sensivel")
    prov_nuvem_s = _no_provisionamento("nuvem", "sensivel")

    @node(name="aprovar_sensiveis", rerun_on_resume=True)
    async def aprovar_sensiveis(ctx: Context):
        pedido_id = _pedido_id(ctx)
        plano = PlanoAcessos.model_validate(ctx.state.get(K_PLANO_ADMISSAO) or {})
        sensiveis = plano.sensiveis
        gestor = ctx.state.get(K_GESTOR) or {}
        pedido = ctx.state.get(K_ESTRUTURADO) or {}
        pessoa = pedido.get("pessoa", "")

        if not sensiveis:
            ctx.state[K_DECISAO_GESTOR] = None
            await repositorio.registrar(
                pedido_id,
                "sem_acessos_sensiveis",
                {"pessoa": pessoa},
            )
            ctx.route = "sem_aprovacao"
            yield {"aprovado": None, "sensiveis": []}
            return

        resposta = _valor_resposta(ctx)
        if resposta is None:
            aprovado_bool = None
        else:
            aprovado_bool = _aprovado_da_resposta(resposta)

        if aprovado_bool is None:
            mensagem = (
                f"O gestor {gestor.get('nome', 'responsável')} precisa aprovar "
                f"os acessos sensíveis de {pessoa}: "
                + ", ".join(f"{a.sistema}/{a.recurso}" for a in sensiveis)
            )
            await repositorio.registrar(
                pedido_id,
                "aprovacao_solicitada",
                {
                    "gestor": gestor,
                    "acessos_sensiveis": [a.model_dump() for a in sensiveis],
                    "mensagem": mensagem,
                },
            )
            yield RequestInput(
                interrupt_id=str(uuid.uuid4()),
                message=mensagem,
                payload={
                    "tipo": "aprovacao",
                    "mensagem": mensagem,
                    "gestor": gestor,
                    "acessos_sensiveis": [a.model_dump() for a in sensiveis],
                },
                response_schema=RespostaAprovacao,
            )
            return

        decisao = {
            "aprovado": aprovado_bool,
            "gestor": gestor,
            "acessos_sensiveis": [a.model_dump() for a in sensiveis],
        }
        ctx.state[K_DECISAO_GESTOR] = decisao
        await repositorio.registrar(pedido_id, "decisao_gestor", decisao)
        if aprovado_bool:
            ctx.route = "aprovado"
            yield {"aprovado": True, "sensiveis": [a.model_dump() for a in sensiveis]}
        else:
            ctx.route = "sem_aprovacao"
            yield {"aprovado": False, "sensiveis": []}

    @node(name="pos_aprovacao")
    async def pos_aprovacao(ctx: Context, node_input: Any) -> dict[str, Any]:
        pedido_id = _pedido_id(ctx)
        decisao = ctx.state.get(K_DECISAO_GESTOR)
        await repositorio.registrar(
            pedido_id,
            "ramo_aprovacao_concluido",
            {"decisao": decisao},
        )
        return {"decisao": decisao}

    juntar_ns = JoinNode(name="juntar_ns")
    juntar_sensiveis = JoinNode(name="juntar_sensiveis")
    concluir = JoinNode(name="concluir")

    @node(name="finalizar_admissao")
    async def finalizar_admissao(ctx: Context, node_input: Any) -> dict[str, Any]:
        pedido_id = _pedido_id(ctx)
        criados = await repositorio.listar_acessos(pedido_id, "criado")
        await repositorio.registrar(
            pedido_id, "admissao_concluida", {"criados": criados}
        )
        await repositorio.atualizar_situacao(pedido_id, "concluido")
        return {"situacao": "concluido", "criados": criados}

    # ------------------------------------------------------------------
    # Desligamento: política + revogação paralela nos quatro sistemas
    # ------------------------------------------------------------------

    @node(name="desligamento_planejar")
    async def desligamento_planejar(ctx: Context) -> dict[str, Any]:
        pedido_id = _pedido_id(ctx)
        email_pessoa = str(ctx.state[K_EMAIL])
        times = await diretorio.listar_times()
        times_adicionais = [
            str(t.get("id"))
            for t in times.get("times", [])
            if t.get("id")
        ]
        plano = planejar_desligamento(
            email_pessoa, times_adicionais=times_adicionais
        )
        dados_plano = [a.model_dump() for a in plano]
        ctx.state[K_PLANO_DESLIGAMENTO] = dados_plano
        await repositorio.registrar(
            pedido_id,
            "politica_desligamento_aplicada",
            {"email": email_pessoa, "acessos": dados_plano},
        )
        return {"email": email_pessoa, "acessos": dados_plano}

    async def _revogar_sistema(ctx: Context, sistema: str) -> dict[str, Any]:
        pedido_id = _pedido_id(ctx)
        email_pessoa = str(ctx.state[K_EMAIL])
        plano = [
            Acesso.model_validate(item)
            for item in (ctx.state.get(K_PLANO_DESLIGAMENTO) or [])
        ]
        acessos = [a for a in plano if a.sistema == sistema]

        async def registrar_cb(tentativa: dict[str, Any]) -> None:
            await ao_registrar_chamada(pedido_id, "desligamento", tentativa)

        resultados = []

        if sistema == "nuvem":
            # Lista todas as atribuições atuais da pessoa e remove todas,
            # inclusive eventuais sobras fora do perfil original.
            atribuicoes = await sistemas.listar_atribuicoes_nuvem(
                email_pessoa, ao_registrar=registrar_cb
            )
            if not atribuicoes:
                return {"sistema": sistema, "resultados": []}

            async def revogar_atribuicao(atribuicao: dict[str, Any]):
                resultado = await sistemas.remover_nuvem(
                    str(atribuicao["id"]), ao_registrar=registrar_cb
                )
                papel = str(atribuicao.get("papel") or resultado.recurso)
                await repositorio.registrar(
                    pedido_id,
                    "acesso_revogado",
                    {"sistema": "nuvem", "recurso": papel, **resultado.model_dump()},
                )
                await repositorio.registrar_acesso(
                    pedido_id, "revogado", "nuvem", papel
                )
                return resultado

            resultados = await asyncio.gather(
                *(revogar_atribuicao(a) for a in atribuicoes)
            )
            return {
                "sistema": sistema,
                "resultados": [r.model_dump() for r in resultados],
            }

        if not acessos:
            return {"sistema": sistema, "resultados": []}

        async def revogar_um(acesso: Acesso):
            if sistema == "email":
                resultado = await sistemas.remover_email(
                    acesso.recurso, ao_registrar=registrar_cb
                )
            elif sistema == "github":
                resultado = await sistemas.remover_github(
                    acesso.recurso, email_pessoa, ao_registrar=registrar_cb
                )
            else:
                resultado = await sistemas.remover_chat(
                    acesso.recurso, email_pessoa, ao_registrar=registrar_cb
                )
            await repositorio.registrar(
                pedido_id,
                "acesso_revogado",
                {"sistema": sistema, "recurso": acesso.recurso, **resultado.model_dump()},
            )
            await repositorio.registrar_acesso(
                pedido_id, "revogado", sistema, acesso.recurso
            )
            return resultado

        resultados = await asyncio.gather(
            *(revogar_um(acesso) for acesso in acessos)
        )
        return {
            "sistema": sistema,
            "resultados": [r.model_dump() for r in resultados],
        }

    def _no_revogacao(sistema: str):
        @node(name=f"rev_{sistema}")
        async def executar(ctx: Context) -> dict[str, Any]:
            return await _revogar_sistema(ctx, sistema)

        return executar

    rev_email = _no_revogacao("email")
    rev_github = _no_revogacao("github")
    rev_chat = _no_revogacao("chat")
    rev_nuvem = _no_revogacao("nuvem")

    juntar_revogacoes = JoinNode(name="juntar_revogacoes")

    @node(name="finalizar_desligamento")
    async def finalizar_desligamento(
        ctx: Context, node_input: Any
    ) -> dict[str, Any]:
        pedido_id = _pedido_id(ctx)
        revogados = await repositorio.listar_acessos(pedido_id, "revogado")
        await repositorio.registrar(
            pedido_id, "desligamento_concluido", {"revogados": revogados}
        )
        await repositorio.atualizar_situacao(pedido_id, "concluido")
        return {"situacao": "concluido", "revogados": revogados}

    # ------------------------------------------------------------------
    # Grafo
    # ------------------------------------------------------------------

    edges = [
        ("START", preparar_contexto),
        (preparar_contexto, agente),
        (agente, registrar_pedido),
        (registrar_pedido, validar_diretorio),
        (
            validar_diretorio,
            {
                "perguntar": perguntar,
                "admissao": admissao_planejar,
                "desligamento": desligamento_planejar,
            },
        ),
        (perguntar, registrar_resposta),
        (registrar_resposta, preparar_contexto),
        (
            admissao_planejar,
            (
                prov_email_ns,
                prov_github_ns,
                prov_chat_ns,
                prov_nuvem_ns,
                aprovar_sensiveis,
            ),
        ),
        (
            (prov_email_ns, prov_github_ns, prov_chat_ns, prov_nuvem_ns),
            juntar_ns,
        ),
        (
            aprovar_sensiveis,
            {
                "aprovado": (
                    prov_email_s,
                    prov_github_s,
                    prov_chat_s,
                    prov_nuvem_s,
                ),
                "sem_aprovacao": pos_aprovacao,
            },
        ),
        (
            (prov_email_s, prov_github_s, prov_chat_s, prov_nuvem_s),
            juntar_sensiveis,
        ),
        (juntar_sensiveis, pos_aprovacao),
        ((juntar_ns, pos_aprovacao), concluir),
        (concluir, finalizar_admissao),
        (
            desligamento_planejar,
            (rev_email, rev_github, rev_chat, rev_nuvem),
        ),
        (
            (rev_email, rev_github, rev_chat, rev_nuvem),
            juntar_revogacoes,
        ),
        (juntar_revogacoes, finalizar_desligamento),
    ]

    return Workflow(
        name="esteira_acessos",
        description="Esteira de admissão e desligamento da Nimbus.",
        edges=edges,
        rerun_on_resume=True,
    )
