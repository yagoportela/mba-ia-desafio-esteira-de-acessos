"""Modelos Pydantic compartilhados pela agente, workflow e API."""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field

TipoPedido = Literal["admissao", "desligamento"]
TipoPendencia = Literal["dado_faltante", "aprovacao"]
SituacaoPedido = Literal["aguardando_resposta", "concluido", "falhou"]
NomeSistema = Literal["email", "github", "chat", "nuvem"]


class Acesso(BaseModel):
    """Um acesso concreto em um dos quatro sistemas da Nimbus."""

    model_config = ConfigDict(frozen=True)

    sistema: NomeSistema
    recurso: str

    def como_dict(self) -> dict[str, str]:
        return {"sistema": self.sistema, "recurso": self.recurso}


class PedidoExtraido(BaseModel):
    """Saída estruturada do agente que lê o pedido em texto livre.

    Todos os campos são opcionais para que o agente possa sinalizar dados
    ausentes ou inválidos sem inventar valores; a validação determinística
    decide o que perguntar ao RH.
    """

    tipo: TipoPedido | None = Field(
        default=None,
        description="Tipo do pedido: 'admissao' ou 'desligamento'.",
    )
    pessoa: str | None = Field(
        default=None,
        description="Nome completo da pessoa citada no pedido.",
    )
    time: str | None = Field(
        default=None,
        description="Time da pessoa na admissão (id ou nome), se citado.",
    )
    cargo: str | None = Field(
        default=None,
        description="Cargo da pessoa na admissão (id ou nome), se citado.",
    )
    nivel: str | None = Field(
        default=None,
        description="Nível da pessoa na admissão: junior, pleno ou senior, se citado.",
    )


class PedidoEstruturado(BaseModel):
    """Pedido estruturado já validado contra o diretório."""

    tipo: TipoPedido
    pessoa: str
    time: str | None = None
    cargo: str | None = None
    nivel: str | None = None


class AcessosPolitica(BaseModel):
    """Resultado da aplicação da política a um time e um nível."""

    email: bool = False
    times_github: list[str] = Field(default_factory=list)
    canais: list[str] = Field(default_factory=list)
    papeis_nuvem: list[str] = Field(default_factory=list)


class PlanoAcessos(BaseModel):
    """Acessos de admissão separados entre não sensíveis e sensíveis."""

    nao_sensiveis: list[Acesso] = Field(default_factory=list)
    sensiveis: list[Acesso] = Field(default_factory=list)


class Gestor(BaseModel):
    id: str | None = None
    nome: str
    email: str | None = None


class Pendencia(BaseModel):
    id: str
    tipo: TipoPendencia
    mensagem: str
    gestor: Gestor | None = None
    acessos_sensiveis: list[Acesso] | None = None


class AcessosResumo(BaseModel):
    criados: list[Acesso] = Field(default_factory=list)
    revogados: list[Acesso] = Field(default_factory=list)


class RespostaPedido(BaseModel):
    pedido_id: str
    situacao: SituacaoPedido
    pendencia: Pendencia | None = None
    pedido: PedidoEstruturado | None = None
    acessos: AcessosResumo = Field(default_factory=AcessosResumo)


class RequisicaoPedido(BaseModel):
    texto: str


class RequisicaoResposta(BaseModel):
    pendencia_id: str
    resposta: dict[str, Any]


class RespostaTexto(BaseModel):
    texto: str


class RespostaAprovacao(BaseModel):
    aprovado: bool


class ResultadoOperacao(BaseModel):
    """Resultado consolidado de uma operação de escrita em um sistema."""

    sistema: NomeSistema
    operacao: str
    recurso: str
    resultado: Literal["criado", "ja_existia", "removido", "nao_encontrado"]
    status: int | None = None
    tentativas: int = 1
    detalhe: dict[str, Any] = Field(default_factory=dict)
