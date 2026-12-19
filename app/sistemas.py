"""Cliente dos quatro sistemas simulados da Nimbus.

Toda escrita é idempotente por construção e tolerante a falhas:
- e-mail aceita a repetição como 409 (`ja_existia`);
- GitHub usa PUT idempotente;
- chat envia `Idempotency-Key` determinística e também verifica antes;
- nuvem não tem chave de idempotência, então o cliente reconhece o estado
  via GET antes de repetir um POST que falhou, evitando qualquer duplicata.

As chamadas são feitas por HTTP; nada é importado de `nimbus/`.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from typing import Any
from urllib.parse import quote

import httpx

from .config import obter_configuracao
from .schemas import NomeSistema, ResultadoOperacao

Registrador = Callable[[dict[str, Any]], Awaitable[None] | None]


class FalhaSistemaError(RuntimeError):
    """Falha definitiva ou esgotamento de tentativas em um sistema."""

    def __init__(
        self,
        *,
        sistema: NomeSistema,
        operacao: str,
        recurso: str,
        mensagem: str,
        status: int | None = None,
    ) -> None:
        super().__init__(
            f"{sistema}/{operacao} ({recurso}) falhou: {mensagem}"
            + (f" [status {status}]" if status is not None else "")
        )
        self.sistema = sistema
        self.operacao = operacao
        self.recurso = recurso
        self.status = status


def chave_idempotencia_chat(
    pedido_id: str, canal: str, email: str, operacao: str = "adicionar"
) -> str:
    """Chave determinística para repetir a mesma escrita de chat sem duplicar."""
    return f"{pedido_id}:{operacao}:{canal}:{email}"


class SistemasNimbus:
    """Operações idempotentes nos sistemas simulados da Nimbus."""

    def __init__(
        self,
        base_url: str | None = None,
        *,
        timeout: float | None = None,
        max_tentativas: int | None = None,
        espera_inicial: float | None = None,
        espera_maxima: float | None = None,
    ) -> None:
        config = obter_configuracao()
        self.base_url = (base_url or config.sistemas_url).rstrip("/")
        self.timeout = timeout if timeout is not None else config.sistemas_timeout
        self.max_tentativas = (
            max_tentativas
            if max_tentativas is not None
            else config.sistemas_max_tentativas
        )
        self.espera_inicial = (
            espera_inicial
            if espera_inicial is not None
            else config.sistemas_espera_inicial
        )
        self.espera_maxima = (
            espera_maxima
            if espera_maxima is not None
            else config.sistemas_espera_maxima
        )

    # ------------------------------------------------------------------
    # Infraestrutura de HTTP, retry e trilha
    # ------------------------------------------------------------------

    @staticmethod
    def _status_transitorio(status: int | None) -> bool:
        if status is None:
            return True
        return status >= 500 or status == 429

    def _espera(self, tentativa: int) -> float:
        return min(
            self.espera_inicial * (2 ** max(tentativa - 1, 0)),
            self.espera_maxima,
        )

    @staticmethod
    async def _notificar(
        ao_registrar: Registrador | None,
        *,
        sistema: NomeSistema,
        operacao: str,
        recurso: str,
        tentativa: int,
        status: int | None,
        resultado: str,
        detalhe: Any = None,
    ) -> None:
        if ao_registrar is None:
            return
        registro = {
            "sistema": sistema,
            "operacao": operacao,
            "recurso": recurso,
            "tentativa": tentativa,
            "status": status,
            "resultado": resultado,
            "detalhe": detalhe,
        }
        resposta = ao_registrar(registro)
        if isinstance(resposta, Awaitable):
            await resposta

    async def _requisitar(
        self,
        metodo: str,
        caminho: str,
        *,
        json: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
        params: dict[str, Any] | None = None,
    ) -> httpx.Response:
        async with httpx.AsyncClient(
            base_url=self.base_url, timeout=self.timeout
        ) as client:
            return await client.request(
                metodo, caminho, json=json, headers=headers, params=params
            )

    @staticmethod
    def _json(resposta: httpx.Response) -> Any:
        if not resposta.content:
            return None
        try:
            return resposta.json()
        except ValueError:
            return {"texto": resposta.text}

    async def _ler_json(
        self,
        caminho: str,
        *,
        sistema: NomeSistema,
        operacao: str,
        recurso: str,
        params: dict[str, Any] | None = None,
        ao_registrar: Registrador | None = None,
    ) -> Any:
        """GET com retry para falhas transitórias de rede/5xx."""
        ultimo_status: int | None = None
        ultimo_erro: Exception | None = None
        for tentativa in range(1, self.max_tentativas + 1):
            try:
                resposta = await self._requisitar(
                    "GET", caminho, params=params
                )
            except httpx.HTTPError as erro:
                ultimo_erro = erro
                await self._notificar(
                    ao_registrar,
                    sistema=sistema,
                    operacao=operacao,
                    recurso=recurso,
                    tentativa=tentativa,
                    status=None,
                    resultado="erro",
                    detalhe=str(erro),
                )
                if tentativa < self.max_tentativas:
                    await asyncio.sleep(self._espera(tentativa))
                    continue
                break

            ultimo_status = resposta.status_code
            if resposta.status_code == 200:
                dados = self._json(resposta)
                await self._notificar(
                    ao_registrar,
                    sistema=sistema,
                    operacao=operacao,
                    recurso=recurso,
                    tentativa=tentativa,
                    status=200,
                    resultado="consulta",
                )
                return dados

            await self._notificar(
                ao_registrar,
                sistema=sistema,
                operacao=operacao,
                recurso=recurso,
                tentativa=tentativa,
                status=resposta.status_code,
                resultado="erro",
                detalhe=self._json(resposta),
            )
            if not self._status_transitorio(resposta.status_code):
                raise FalhaSistemaError(
                    sistema=sistema,
                    operacao=operacao,
                    recurso=recurso,
                    mensagem=f"resposta inesperada: {self._json(resposta)}",
                    status=resposta.status_code,
                )
            if tentativa < self.max_tentativas:
                await asyncio.sleep(self._espera(tentativa))

        raise FalhaSistemaError(
            sistema=sistema,
            operacao=operacao,
            recurso=recurso,
            mensagem=f"tentativas esgotadas ({self.max_tentativas})"
            + (f": {ultimo_erro}" if ultimo_erro else ""),
            status=ultimo_status,
        )

    # ------------------------------------------------------------------
    # Leituras auxiliares
    # ------------------------------------------------------------------

    async def listar_contas_email(
        self, *, ao_registrar: Registrador | None = None
    ) -> list[str]:
        dados = await self._ler_json(
            "/email/contas",
            sistema="email",
            operacao="listar_contas",
            recurso="*",
            ao_registrar=ao_registrar,
        )
        return list((dados or {}).get("contas", []))

    async def listar_membros_github(
        self, time: str, *, ao_registrar: Registrador | None = None
    ) -> list[str]:
        dados = await self._ler_json(
            f"/github/times/{quote(time, safe='')}/membros",
            sistema="github",
            operacao="listar_membros",
            recurso=time,
            ao_registrar=ao_registrar,
        )
        return list((dados or {}).get("membros", []))

    async def listar_membros_chat(
        self, canal: str, *, ao_registrar: Registrador | None = None
    ) -> list[dict[str, Any]]:
        dados = await self._ler_json(
            f"/chat/canais/{quote(canal, safe='')}/membros",
            sistema="chat",
            operacao="listar_membros",
            recurso=canal,
            ao_registrar=ao_registrar,
        )
        return list((dados or {}).get("registros", []))

    async def listar_atribuicoes_nuvem(
        self, email: str, *, ao_registrar: Registrador | None = None
    ) -> list[dict[str, Any]]:
        dados = await self._ler_json(
            "/nuvem/papeis",
            sistema="nuvem",
            operacao="listar_atribuicoes",
            recurso=email,
            params={"email": email},
            ao_registrar=ao_registrar,
        )
        return list((dados or {}).get("atribuicoes", []))

    # ------------------------------------------------------------------
    # E-mail
    # ------------------------------------------------------------------

    async def provisionar_email(
        self, email: str, *, ao_registrar: Registrador | None = None
    ) -> ResultadoOperacao:
        operacao = "criar_conta"
        ultimo_status: int | None = None
        for tentativa in range(1, self.max_tentativas + 1):
            try:
                resposta = await self._requisitar(
                    "POST", "/email/contas", json={"email": email}
                )
            except httpx.HTTPError as erro:
                await self._notificar(
                    ao_registrar,
                    sistema="email",
                    operacao=operacao,
                    recurso=email,
                    tentativa=tentativa,
                    status=None,
                    resultado="erro",
                    detalhe=str(erro),
                )
                if tentativa < self.max_tentativas:
                    await asyncio.sleep(self._espera(tentativa))
                    continue
                break

            ultimo_status = resposta.status_code
            corpo = self._json(resposta)
            if resposta.status_code == 201:
                await self._notificar(
                    ao_registrar,
                    sistema="email",
                    operacao=operacao,
                    recurso=email,
                    tentativa=tentativa,
                    status=201,
                    resultado="criado",
                    detalhe=corpo,
                )
                return ResultadoOperacao(
                    sistema="email",
                    operacao=operacao,
                    recurso=email,
                    resultado="criado",
                    status=201,
                    tentativas=tentativa,
                    detalhe=corpo or {},
                )
            if resposta.status_code == 409:
                await self._notificar(
                    ao_registrar,
                    sistema="email",
                    operacao=operacao,
                    recurso=email,
                    tentativa=tentativa,
                    status=409,
                    resultado="ja_existia",
                    detalhe=corpo,
                )
                return ResultadoOperacao(
                    sistema="email",
                    operacao=operacao,
                    recurso=email,
                    resultado="ja_existia",
                    status=409,
                    tentativas=tentativa,
                    detalhe=corpo or {},
                )

            await self._notificar(
                ao_registrar,
                sistema="email",
                operacao=operacao,
                recurso=email,
                tentativa=tentativa,
                status=resposta.status_code,
                resultado="erro",
                detalhe=corpo,
            )
            if not self._status_transitorio(resposta.status_code):
                raise FalhaSistemaError(
                    sistema="email",
                    operacao=operacao,
                    recurso=email,
                    mensagem=f"resposta inesperada: {corpo}",
                    status=resposta.status_code,
                )
            if tentativa < self.max_tentativas:
                await asyncio.sleep(self._espera(tentativa))

        raise FalhaSistemaError(
            sistema="email",
            operacao=operacao,
            recurso=email,
            mensagem=f"tentativas esgotadas ({self.max_tentativas})",
            status=ultimo_status,
        )

    async def remover_email(
        self, email: str, *, ao_registrar: Registrador | None = None
    ) -> ResultadoOperacao:
        operacao = "remover_conta"
        ultimo_status: int | None = None
        for tentativa in range(1, self.max_tentativas + 1):
            try:
                resposta = await self._requisitar(
                    "DELETE", f"/email/contas/{quote(email, safe='')}"
                )
            except httpx.HTTPError as erro:
                await self._notificar(
                    ao_registrar,
                    sistema="email",
                    operacao=operacao,
                    recurso=email,
                    tentativa=tentativa,
                    status=None,
                    resultado="erro",
                    detalhe=str(erro),
                )
                if tentativa < self.max_tentativas:
                    await asyncio.sleep(self._espera(tentativa))
                    continue
                break

            ultimo_status = resposta.status_code
            if resposta.status_code == 204:
                await self._notificar(
                    ao_registrar,
                    sistema="email",
                    operacao=operacao,
                    recurso=email,
                    tentativa=tentativa,
                    status=204,
                    resultado="removido",
                )
                return ResultadoOperacao(
                    sistema="email",
                    operacao=operacao,
                    recurso=email,
                    resultado="removido",
                    status=204,
                    tentativas=tentativa,
                )
            if resposta.status_code == 404:
                await self._notificar(
                    ao_registrar,
                    sistema="email",
                    operacao=operacao,
                    recurso=email,
                    tentativa=tentativa,
                    status=404,
                    resultado="nao_encontrado",
                )
                return ResultadoOperacao(
                    sistema="email",
                    operacao=operacao,
                    recurso=email,
                    resultado="nao_encontrado",
                    status=404,
                    tentativas=tentativa,
                )

            corpo = self._json(resposta)
            await self._notificar(
                ao_registrar,
                sistema="email",
                operacao=operacao,
                recurso=email,
                tentativa=tentativa,
                status=resposta.status_code,
                resultado="erro",
                detalhe=corpo,
            )
            if not self._status_transitorio(resposta.status_code):
                raise FalhaSistemaError(
                    sistema="email",
                    operacao=operacao,
                    recurso=email,
                    mensagem=f"resposta inesperada: {corpo}",
                    status=resposta.status_code,
                )
            if tentativa < self.max_tentativas:
                await asyncio.sleep(self._espera(tentativa))

        raise FalhaSistemaError(
            sistema="email",
            operacao=operacao,
            recurso=email,
            mensagem=f"tentativas esgotadas ({self.max_tentativas})",
            status=ultimo_status,
        )

    # ------------------------------------------------------------------
    # GitHub
    # ------------------------------------------------------------------

    async def provisionar_github(
        self,
        time: str,
        email: str,
        *,
        ao_registrar: Registrador | None = None,
    ) -> ResultadoOperacao:
        operacao = "adicionar_membro"
        recurso = time
        caminho = (
            f"/github/times/{quote(time, safe='')}/membros/{quote(email, safe='')}"
        )
        ultimo_status: int | None = None
        for tentativa in range(1, self.max_tentativas + 1):
            try:
                resposta = await self._requisitar("PUT", caminho)
            except httpx.HTTPError as erro:
                await self._notificar(
                    ao_registrar,
                    sistema="github",
                    operacao=operacao,
                    recurso=recurso,
                    tentativa=tentativa,
                    status=None,
                    resultado="erro",
                    detalhe=str(erro),
                )
                if tentativa < self.max_tentativas:
                    await asyncio.sleep(self._espera(tentativa))
                    continue
                break

            ultimo_status = resposta.status_code
            corpo = self._json(resposta)
            if resposta.status_code == 200:
                ja_era = bool((corpo or {}).get("ja_era_membro", False))
                resultado = "ja_existia" if ja_era else "criado"
                await self._notificar(
                    ao_registrar,
                    sistema="github",
                    operacao=operacao,
                    recurso=recurso,
                    tentativa=tentativa,
                    status=200,
                    resultado=resultado,
                    detalhe=corpo,
                )
                return ResultadoOperacao(
                    sistema="github",
                    operacao=operacao,
                    recurso=recurso,
                    resultado=resultado,
                    status=200,
                    tentativas=tentativa,
                    detalhe=corpo or {},
                )

            await self._notificar(
                ao_registrar,
                sistema="github",
                operacao=operacao,
                recurso=recurso,
                tentativa=tentativa,
                status=resposta.status_code,
                resultado="erro",
                detalhe=corpo,
            )
            if not self._status_transitorio(resposta.status_code):
                raise FalhaSistemaError(
                    sistema="github",
                    operacao=operacao,
                    recurso=recurso,
                    mensagem=f"resposta inesperada: {corpo}",
                    status=resposta.status_code,
                )
            if tentativa < self.max_tentativas:
                await asyncio.sleep(self._espera(tentativa))

        raise FalhaSistemaError(
            sistema="github",
            operacao=operacao,
            recurso=recurso,
            mensagem=f"tentativas esgotadas ({self.max_tentativas})",
            status=ultimo_status,
        )

    async def remover_github(
        self,
        time: str,
        email: str,
        *,
        ao_registrar: Registrador | None = None,
    ) -> ResultadoOperacao:
        operacao = "remover_membro"
        recurso = time
        caminho = (
            f"/github/times/{quote(time, safe='')}/membros/{quote(email, safe='')}"
        )
        ultimo_status: int | None = None
        for tentativa in range(1, self.max_tentativas + 1):
            try:
                resposta = await self._requisitar("DELETE", caminho)
            except httpx.HTTPError as erro:
                await self._notificar(
                    ao_registrar,
                    sistema="github",
                    operacao=operacao,
                    recurso=recurso,
                    tentativa=tentativa,
                    status=None,
                    resultado="erro",
                    detalhe=str(erro),
                )
                if tentativa < self.max_tentativas:
                    await asyncio.sleep(self._espera(tentativa))
                    continue
                break

            ultimo_status = resposta.status_code
            if resposta.status_code == 204:
                await self._notificar(
                    ao_registrar,
                    sistema="github",
                    operacao=operacao,
                    recurso=recurso,
                    tentativa=tentativa,
                    status=204,
                    resultado="removido",
                )
                return ResultadoOperacao(
                    sistema="github",
                    operacao=operacao,
                    recurso=recurso,
                    resultado="removido",
                    status=204,
                    tentativas=tentativa,
                )

            corpo = self._json(resposta)
            await self._notificar(
                ao_registrar,
                sistema="github",
                operacao=operacao,
                recurso=recurso,
                tentativa=tentativa,
                status=resposta.status_code,
                resultado="erro",
                detalhe=corpo,
            )
            if not self._status_transitorio(resposta.status_code):
                raise FalhaSistemaError(
                    sistema="github",
                    operacao=operacao,
                    recurso=recurso,
                    mensagem=f"resposta inesperada: {corpo}",
                    status=resposta.status_code,
                )
            if tentativa < self.max_tentativas:
                await asyncio.sleep(self._espera(tentativa))

        raise FalhaSistemaError(
            sistema="github",
            operacao=operacao,
            recurso=recurso,
            mensagem=f"tentativas esgotadas ({self.max_tentativas})",
            status=ultimo_status,
        )

    # ------------------------------------------------------------------
    # Chat
    # ------------------------------------------------------------------

    async def provisionar_chat(
        self,
        canal: str,
        email: str,
        *,
        chave_idempotencia: str,
        ao_registrar: Registrador | None = None,
    ) -> ResultadoOperacao:
        operacao = "adicionar_membro"
        recurso = canal

        # Evita até um "duplicado" caso já exista registro anterior para a
        # pessoa no canal (fora da chave de idempotência deste pedido).
        registros = await self.listar_membros_chat(
            canal, ao_registrar=ao_registrar
        )
        if any(r.get("email") == email for r in registros):
            await self._notificar(
                ao_registrar,
                sistema="chat",
                operacao=operacao,
                recurso=recurso,
                tentativa=1,
                status=200,
                resultado="ja_existia",
                detalhe={"origem": "preflight"},
            )
            return ResultadoOperacao(
                sistema="chat",
                operacao=operacao,
                recurso=recurso,
                resultado="ja_existia",
                status=200,
                tentativas=1,
                detalhe={"origem": "preflight"},
            )

        caminho = f"/chat/canais/{quote(canal, safe='')}/membros"
        cabecalhos = {"Idempotency-Key": chave_idempotencia}
        ultimo_status: int | None = None
        for tentativa in range(1, self.max_tentativas + 1):
            try:
                resposta = await self._requisitar(
                    "POST",
                    caminho,
                    json={"email": email},
                    headers=cabecalhos,
                )
            except httpx.HTTPError as erro:
                await self._notificar(
                    ao_registrar,
                    sistema="chat",
                    operacao=operacao,
                    recurso=recurso,
                    tentativa=tentativa,
                    status=None,
                    resultado="erro",
                    detalhe=str(erro),
                )
                if tentativa < self.max_tentativas:
                    await asyncio.sleep(self._espera(tentativa))
                    continue
                break

            ultimo_status = resposta.status_code
            corpo = self._json(resposta)
            if resposta.status_code in (200, 201):
                # 200 = replay da Idempotency-Key; 201 = criado agora.
                resultado = "ja_existia" if resposta.status_code == 200 else "criado"
                await self._notificar(
                    ao_registrar,
                    sistema="chat",
                    operacao=operacao,
                    recurso=recurso,
                    tentativa=tentativa,
                    status=resposta.status_code,
                    resultado=resultado,
                    detalhe=corpo,
                )
                return ResultadoOperacao(
                    sistema="chat",
                    operacao=operacao,
                    recurso=recurso,
                    resultado=resultado,
                    status=resposta.status_code,
                    tentativas=tentativa,
                    detalhe=corpo or {},
                )

            await self._notificar(
                ao_registrar,
                sistema="chat",
                operacao=operacao,
                recurso=recurso,
                tentativa=tentativa,
                status=resposta.status_code,
                resultado="erro",
                detalhe=corpo,
            )
            if not self._status_transitorio(resposta.status_code):
                raise FalhaSistemaError(
                    sistema="chat",
                    operacao=operacao,
                    recurso=recurso,
                    mensagem=f"resposta inesperada: {corpo}",
                    status=resposta.status_code,
                )
            if tentativa < self.max_tentativas:
                await asyncio.sleep(self._espera(tentativa))

        raise FalhaSistemaError(
            sistema="chat",
            operacao=operacao,
            recurso=recurso,
            mensagem=f"tentativas esgotadas ({self.max_tentativas})",
            status=ultimo_status,
        )

    async def remover_chat(
        self,
        canal: str,
        email: str,
        *,
        ao_registrar: Registrador | None = None,
    ) -> ResultadoOperacao:
        operacao = "remover_membro"
        recurso = canal
        caminho = (
            f"/chat/canais/{quote(canal, safe='')}/membros/{quote(email, safe='')}"
        )
        ultimo_status: int | None = None
        for tentativa in range(1, self.max_tentativas + 1):
            try:
                resposta = await self._requisitar("DELETE", caminho)
            except httpx.HTTPError as erro:
                await self._notificar(
                    ao_registrar,
                    sistema="chat",
                    operacao=operacao,
                    recurso=recurso,
                    tentativa=tentativa,
                    status=None,
                    resultado="erro",
                    detalhe=str(erro),
                )
                if tentativa < self.max_tentativas:
                    await asyncio.sleep(self._espera(tentativa))
                    continue
                break

            ultimo_status = resposta.status_code
            if resposta.status_code == 204:
                await self._notificar(
                    ao_registrar,
                    sistema="chat",
                    operacao=operacao,
                    recurso=recurso,
                    tentativa=tentativa,
                    status=204,
                    resultado="removido",
                )
                return ResultadoOperacao(
                    sistema="chat",
                    operacao=operacao,
                    recurso=recurso,
                    resultado="removido",
                    status=204,
                    tentativas=tentativa,
                )

            corpo = self._json(resposta)
            await self._notificar(
                ao_registrar,
                sistema="chat",
                operacao=operacao,
                recurso=recurso,
                tentativa=tentativa,
                status=resposta.status_code,
                resultado="erro",
                detalhe=corpo,
            )
            if not self._status_transitorio(resposta.status_code):
                raise FalhaSistemaError(
                    sistema="chat",
                    operacao=operacao,
                    recurso=recurso,
                    mensagem=f"resposta inesperada: {corpo}",
                    status=resposta.status_code,
                )
            if tentativa < self.max_tentativas:
                await asyncio.sleep(self._espera(tentativa))

        raise FalhaSistemaError(
            sistema="chat",
            operacao=operacao,
            recurso=recurso,
            mensagem=f"tentativas esgotadas ({self.max_tentativas})",
            status=ultimo_status,
        )

    # ------------------------------------------------------------------
    # Nuvem (sem chave de idempotência: reconciliação por GET)
    # ------------------------------------------------------------------

    async def _existe_papel_nuvem(
        self,
        email: str,
        papel: str,
        *,
        ao_registrar: Registrador | None = None,
    ) -> bool:
        atribuicoes = await self.listar_atribuicoes_nuvem(
            email, ao_registrar=ao_registrar
        )
        return any(a.get("papel") == papel for a in atribuicoes)

    async def provisionar_nuvem(
        self,
        papel: str,
        email: str,
        *,
        ao_registrar: Registrador | None = None,
    ) -> ResultadoOperacao:
        operacao = "atribuir_papel"
        recurso = papel

        # Pré-checagem: se já está atribuído, não chama POST.
        if await self._existe_papel_nuvem(
            email, papel, ao_registrar=ao_registrar
        ):
            await self._notificar(
                ao_registrar,
                sistema="nuvem",
                operacao=operacao,
                recurso=recurso,
                tentativa=1,
                status=200,
                resultado="ja_existia",
                detalhe={"origem": "preflight"},
            )
            return ResultadoOperacao(
                sistema="nuvem",
                operacao=operacao,
                recurso=recurso,
                resultado="ja_existia",
                status=200,
                tentativas=1,
                detalhe={"origem": "preflight"},
            )

        ultimo_status: int | None = None
        for tentativa in range(1, self.max_tentativas + 1):
            try:
                resposta = await self._requisitar(
                    "POST",
                    "/nuvem/papeis",
                    json={"email": email, "papel": papel},
                )
            except httpx.HTTPError as erro:
                await self._notificar(
                    ao_registrar,
                    sistema="nuvem",
                    operacao=operacao,
                    recurso=recurso,
                    tentativa=tentativa,
                    status=None,
                    resultado="erro",
                    detalhe=str(erro),
                )
                # A requisição pode ter sido aplicada antes do erro de rede.
                if await self._existe_papel_nuvem(
                    email, papel, ao_registrar=ao_registrar
                ):
                    return ResultadoOperacao(
                        sistema="nuvem",
                        operacao=operacao,
                        recurso=recurso,
                        resultado="criado",
                        status=None,
                        tentativas=tentativa,
                        detalhe={"reconciliado": True, "erro_rede": str(erro)},
                    )
                if tentativa < self.max_tentativas:
                    await asyncio.sleep(self._espera(tentativa))
                    continue
                break

            ultimo_status = resposta.status_code
            corpo = self._json(resposta)
            if resposta.status_code == 201:
                await self._notificar(
                    ao_registrar,
                    sistema="nuvem",
                    operacao=operacao,
                    recurso=recurso,
                    tentativa=tentativa,
                    status=201,
                    resultado="criado",
                    detalhe=corpo,
                )
                return ResultadoOperacao(
                    sistema="nuvem",
                    operacao=operacao,
                    recurso=recurso,
                    resultado="criado",
                    status=201,
                    tentativas=tentativa,
                    detalhe=corpo or {},
                )

            await self._notificar(
                ao_registrar,
                sistema="nuvem",
                operacao=operacao,
                recurso=recurso,
                tentativa=tentativa,
                status=resposta.status_code,
                resultado="erro",
                detalhe=corpo,
            )
            if not self._status_transitorio(resposta.status_code):
                raise FalhaSistemaError(
                    sistema="nuvem",
                    operacao=operacao,
                    recurso=recurso,
                    mensagem=f"resposta inesperada: {corpo}",
                    status=resposta.status_code,
                )

            # `grava_e_falha` aplica o efeito e devolve 504: confere antes de
            # qualquer nova tentativa de POST para nunca duplicar.
            if await self._existe_papel_nuvem(
                email, papel, ao_registrar=ao_registrar
            ):
                return ResultadoOperacao(
                    sistema="nuvem",
                    operacao=operacao,
                    recurso=recurso,
                    resultado="criado",
                    status=resposta.status_code,
                    tentativas=tentativa,
                    detalhe={
                        "reconciliado": True,
                        "corpo_erro": corpo,
                    },
                )
            if tentativa < self.max_tentativas:
                await asyncio.sleep(self._espera(tentativa))

        raise FalhaSistemaError(
            sistema="nuvem",
            operacao=operacao,
            recurso=recurso,
            mensagem=f"tentativas esgotadas ({self.max_tentativas})",
            status=ultimo_status,
        )

    async def remover_nuvem(
        self, id_atribuicao: str, *, ao_registrar: Registrador | None = None
    ) -> ResultadoOperacao:
        operacao = "remover_atribuicao"
        recurso = id_atribuicao
        caminho = f"/nuvem/papeis/{quote(id_atribuicao, safe='')}"
        ultimo_status: int | None = None
        for tentativa in range(1, self.max_tentativas + 1):
            try:
                resposta = await self._requisitar("DELETE", caminho)
            except httpx.HTTPError as erro:
                await self._notificar(
                    ao_registrar,
                    sistema="nuvem",
                    operacao=operacao,
                    recurso=recurso,
                    tentativa=tentativa,
                    status=None,
                    resultado="erro",
                    detalhe=str(erro),
                )
                if tentativa < self.max_tentativas:
                    await asyncio.sleep(self._espera(tentativa))
                    continue
                break

            ultimo_status = resposta.status_code
            if resposta.status_code == 204:
                await self._notificar(
                    ao_registrar,
                    sistema="nuvem",
                    operacao=operacao,
                    recurso=recurso,
                    tentativa=tentativa,
                    status=204,
                    resultado="removido",
                )
                return ResultadoOperacao(
                    sistema="nuvem",
                    operacao=operacao,
                    recurso=recurso,
                    resultado="removido",
                    status=204,
                    tentativas=tentativa,
                )
            if resposta.status_code == 404:
                await self._notificar(
                    ao_registrar,
                    sistema="nuvem",
                    operacao=operacao,
                    recurso=recurso,
                    tentativa=tentativa,
                    status=404,
                    resultado="nao_encontrado",
                )
                return ResultadoOperacao(
                    sistema="nuvem",
                    operacao=operacao,
                    recurso=recurso,
                    resultado="nao_encontrado",
                    status=404,
                    tentativas=tentativa,
                )

            corpo = self._json(resposta)
            await self._notificar(
                ao_registrar,
                sistema="nuvem",
                operacao=operacao,
                recurso=recurso,
                tentativa=tentativa,
                status=resposta.status_code,
                resultado="erro",
                detalhe=corpo,
            )
            if not self._status_transitorio(resposta.status_code):
                raise FalhaSistemaError(
                    sistema="nuvem",
                    operacao=operacao,
                    recurso=recurso,
                    mensagem=f"resposta inesperada: {corpo}",
                    status=resposta.status_code,
                )
            if tentativa < self.max_tentativas:
                await asyncio.sleep(self._espera(tentativa))

        raise FalhaSistemaError(
            sistema="nuvem",
            operacao=operacao,
            recurso=recurso,
            mensagem=f"tentativas esgotadas ({self.max_tentativas})",
            status=ultimo_status,
        )
