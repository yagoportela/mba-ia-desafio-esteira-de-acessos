"""Aplicação determinística da política de acessos da Nimbus.

A lista de acessos nunca vem do modelo: é sempre calculada em código a
partir de `dados/politica.json`. Este módulo não importa nada de `nimbus`.
"""

from __future__ import annotations

import json
import re
import unicodedata
from collections.abc import Iterable, Mapping
from functools import lru_cache
from pathlib import Path
from typing import Any

from .config import CAMINHO_POLITICA
from .schemas import Acesso, AcessosPolitica, PlanoAcessos


def _sem_repetir(itens: Iterable[str]) -> list[str]:
    return list(dict.fromkeys(itens))


def normalizar_texto(texto: str) -> str:
    """Normaliza para comparação: sem acentos, minúsculas, espaços nas pontas."""
    decomposto = unicodedata.normalize("NFKD", texto.strip().casefold())
    return "".join(c for c in decomposto if not unicodedata.combining(c))


class Politica:
    """Encapsula o JSON da política e suas consultas determinísticas."""

    def __init__(self, dados: Mapping[str, Any]) -> None:
        self.dados: dict[str, Any] = dict(dados)
        self.todos: dict[str, Any] = dict(self.dados.get("todos") or {})
        self.por_time: dict[str, dict[str, Any]] = {
            str(time_id): dict(bloco)
            for time_id, bloco in (self.dados.get("por_time") or {}).items()
        }
        self.por_nivel: dict[str, dict[str, Any]] = {
            str(nivel): dict(bloco)
            for nivel, bloco in (self.dados.get("por_nivel") or {}).items()
        }
        self.sensiveis: dict[str, Any] = dict(self.dados.get("sensiveis") or {})

    def calcular_acessos(self, time_id: str, nivel: str) -> AcessosPolitica:
        """Soma os blocos `todos`, `por_time[time]` e `por_nivel[nivel]`."""
        camadas = (
            self.todos,
            self.por_time.get(time_id, {}),
            self.por_nivel.get(nivel, {}),
        )
        return AcessosPolitica(
            email=any(bool(camada.get("email", False)) for camada in camadas),
            times_github=_sem_repetir(
                item for camada in camadas for item in camada.get("times_github", [])
            ),
            canais=_sem_repetir(
                item for camada in camadas for item in camada.get("canais", [])
            ),
            papeis_nuvem=_sem_repetir(
                item for camada in camadas for item in camada.get("papeis_nuvem", [])
            ),
        )

    def e_sensivel(self, acesso: Acesso) -> bool:
        if acesso.sistema == "email":
            marcador = self.sensiveis.get("email")
            return isinstance(marcador, bool) and marcador
        chave = {
            "github": "times_github",
            "chat": "canais",
            "nuvem": "papeis_nuvem",
        }[acesso.sistema]
        return acesso.recurso in set(self.sensiveis.get(chave, []))

    def separar_acessos(
        self, time_id: str, nivel: str, email_pessoa: str
    ) -> PlanoAcessos:
        """Converte time/nível/email nos acessos do plano, marcando sensíveis."""
        acessos = self.calcular_acessos(time_id, nivel)
        todos: list[Acesso] = []
        if acessos.email:
            todos.append(Acesso(sistema="email", recurso=email_pessoa))
        todos.extend(Acesso(sistema="github", recurso=t) for t in acessos.times_github)
        todos.extend(Acesso(sistema="chat", recurso=c) for c in acessos.canais)
        todos.extend(Acesso(sistema="nuvem", recurso=p) for p in acessos.papeis_nuvem)

        nao_sensiveis: list[Acesso] = []
        sensiveis: list[Acesso] = []
        for acesso in todos:
            if self.e_sensivel(acesso):
                sensiveis.append(acesso)
            else:
                nao_sensiveis.append(acesso)
        return PlanoAcessos(nao_sensiveis=nao_sensiveis, sensiveis=sensiveis)

    def recursos_de_desligamento(
        self,
        email_pessoa: str,
        *,
        times_adicionais: Iterable[str] = (),
        canais_adicionais: Iterable[str] = (),
    ) -> list[Acesso]:
        """União de todos os recursos que aparecem na política.

        A revogação considera todos os times, canais e papéis citados em
        qualquer bloco (inclusive os sensíveis), filtrados depois pelo e-mail
        da pessoa. Assim não sobra acesso mesmo que o perfil atual difira do
        perfil original.
        """
        blocos: list[Mapping[str, Any]] = [
            self.todos,
            *self.por_time.values(),
            *self.por_nivel.values(),
            self.sensiveis,
        ]
        times = _sem_repetir(
            [
                *(
                    item
                    for bloco in blocos
                    for item in bloco.get("times_github", [])
                ),
                *times_adicionais,
            ]
        )
        canais = _sem_repetir(
            [
                *(
                    item
                    for bloco in blocos
                    for item in bloco.get("canais", [])
                ),
                *canais_adicionais,
            ]
        )
        papeis = _sem_repetir(
            item for bloco in blocos for item in bloco.get("papeis_nuvem", [])
        )
        recursos: list[Acesso] = [Acesso(sistema="email", recurso=email_pessoa)]
        recursos.extend(Acesso(sistema="github", recurso=t) for t in times)
        recursos.extend(Acesso(sistema="chat", recurso=c) for c in canais)
        recursos.extend(Acesso(sistema="nuvem", recurso=p) for p in papeis)
        return recursos


@lru_cache(maxsize=1)
def _politica_do_caminho(caminho: Path) -> Politica:
    with caminho.open(encoding="utf-8") as arquivo:
        return Politica(json.load(arquivo))


def carregar_politica(caminho: Path | None = None) -> Politica:
    """Carrega (com cache) a política de `dados/politica.json`."""
    return _politica_do_caminho(caminho or CAMINHO_POLITICA)


def gerar_email(nome_completo: str) -> str:
    """Gera primeiro.sobrenome@nimbus.dev conforme a regra da empresa.

    Minúsculas, sem acentos, primeiro nome e último sobrenome separados por
    ponto. Nomes com um único token usam apenas esse token.
    """
    decomposto = unicodedata.normalize("NFKD", nome_completo.strip().casefold())
    sem_acento = "".join(c for c in decomposto if not unicodedata.combining(c))
    tokens = []
    for bruto in sem_acento.split():
        limpo = re.sub(r"[^a-z0-9]", "", bruto)
        if limpo:
            tokens.append(limpo)
    if not tokens:
        raise ValueError("Nome vazio para geração de e-mail")
    if len(tokens) == 1:
        return f"{tokens[0]}@nimbus.dev"
    return f"{tokens[0]}.{tokens[-1]}@nimbus.dev"


def planejar_admissao(
    time_id: str,
    nivel: str,
    email_pessoa: str,
    *,
    politica: Politica | None = None,
) -> PlanoAcessos:
    return (politica or carregar_politica()).separar_acessos(
        time_id, nivel, email_pessoa
    )


def planejar_desligamento(
    email_pessoa: str,
    *,
    times_adicionais: Iterable[str] = (),
    canais_adicionais: Iterable[str] = (),
    politica: Politica | None = None,
) -> list[Acesso]:
    return (politica or carregar_politica()).recursos_de_desligamento(
        email_pessoa,
        times_adicionais=times_adicionais,
        canais_adicionais=canais_adicionais,
    )


def agrupar_por_sistema(acessos: Iterable[Acesso]) -> dict[str, list[Acesso]]:
    """Agrupa acessos por sistema preservando a ordem recebida."""
    grupos: dict[str, list[Acesso]] = {
        "email": [],
        "github": [],
        "chat": [],
        "nuvem": [],
    }
    for acesso in acessos:
        grupos[acesso.sistema].append(acesso)
    return grupos
