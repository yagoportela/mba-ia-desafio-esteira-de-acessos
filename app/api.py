"""API FastAPI da esteira de acessos da Nimbus."""

from __future__ import annotations

from contextlib import asynccontextmanager

import uvicorn
from fastapi import FastAPI, HTTPException, Request

from .execucao import (
    Execucao,
    PedidoNaoEncontradoError,
    PendenciaInvalidaError,
    RespostaInvalidaError,
)
from .schemas import RequisicaoPedido, RequisicaoResposta


@asynccontextmanager
async def lifespan(app: FastAPI):
    execucao = Execucao()
    await execucao.iniciar()
    app.state.execucao = execucao
    try:
        yield
    finally:
        await execucao.fechar()


app = FastAPI(
    title="Esteira de Acessos da Nimbus",
    description="API de admissão e desligamento guiada por política.",
    lifespan=lifespan,
)


def _execucao(request: Request) -> Execucao:
    execucao = getattr(request.app.state, "execucao", None)
    if execucao is None:
        raise HTTPException(status_code=503, detail="execução não iniciada")
    return execucao


@app.post("/pedidos", status_code=201)
async def abrir_pedido(pedido: RequisicaoPedido, request: Request) -> dict:
    execucao = _execucao(request)
    return await execucao.iniciar_pedido(pedido.texto)


@app.post("/pedidos/{pedido_id}/respostas")
async def responder_pendencia(
    pedido_id: str,
    requisicao: RequisicaoResposta,
    request: Request,
) -> dict:
    execucao = _execucao(request)
    try:
        return await execucao.retomar_pedido(
            pedido_id=pedido_id,
            pendencia_id=requisicao.pendencia_id,
            resposta=requisicao.resposta,
        )
    except PedidoNaoEncontradoError:
        raise HTTPException(
            status_code=404, detail="pedido não encontrado"
        ) from None
    except PendenciaInvalidaError:
        raise HTTPException(
            status_code=409,
            detail="pendência não existe, pertence a outro pedido ou já foi respondida",
        ) from None
    except RespostaInvalidaError as erro:
        raise HTTPException(status_code=422, detail=str(erro)) from None


@app.get("/pedidos/{pedido_id}")
async def consultar_pedido(pedido_id: str, request: Request) -> dict:
    execucao = _execucao(request)
    resultado = await execucao.consultar_pedido(pedido_id)
    if resultado is None:
        raise HTTPException(status_code=404, detail="pedido não encontrado")
    return resultado


@app.get("/pedidos/{pedido_id}/trilha")
async def consultar_trilha(pedido_id: str, request: Request) -> list[dict]:
    execucao = _execucao(request)
    trilha = await execucao.consultar_trilha(pedido_id)
    if trilha is None:
        raise HTTPException(status_code=404, detail="pedido não encontrado")
    return trilha


def main() -> None:
    uvicorn.run("app.api:app", host="127.0.0.1", port=8000)


if __name__ == "__main__":
    main()
