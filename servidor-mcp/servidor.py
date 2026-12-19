"""Servidor MCP em Streamable HTTP para a Central de Salas da Hill Valley Tech."""

from __future__ import annotations

import asyncio
import json
import os
import sys
from collections.abc import Mapping
from datetime import datetime, time, timedelta, timezone
from pathlib import Path
from typing import Annotated, Any, Literal

from mcp.server.context import CallNext, HandlerResult, ServerRequestContext
from mcp.server.mcpserver import (
    AcceptedElicitation,
    CancelledElicitation,
    DeclinedElicitation,
    Elicit,
    ElicitationResult,
    MCPServer,
    RequestStateSecurity,
    Resolve,
)
from mcp.server.mcpserver.exceptions import ToolError
from pydantic import BaseModel, Field, create_model

TZ_SAO_PAULO = timezone(timedelta(hours=-3))
HORA_ABERTURA = time(8, 0)
HORA_FECHAMENTO = time(20, 0)
DURACAO_MAXIMA = timedelta(hours=2)
REQUEST_STATE_TTL_SECONDS = 900.0  # 15 minutos (entre 5 e 30 min)

def _resolver_dados_dir() -> Path:
    if env_dir := os.environ.get("DADOS_DIR"):
        return Path(env_dir)
    for candidato in (
        Path(__file__).resolve().parent.parent / "dados",
        Path.cwd() / "dados",
        Path.cwd().parent / "dados",
    ):
        if candidato.is_dir():
            return candidato
    return Path(__file__).resolve().parent.parent / "dados"


DADOS_DIR = _resolver_dados_dir()


class SalaOut(BaseModel):
    id: str
    nome: str
    capacidade: int
    recursos: list[str]


class ListaDeSalas(BaseModel):
    salas: list[SalaOut]


class ConflitoOut(BaseModel):
    id: str
    inicio: str
    fim: str
    responsavel: str


class Disponibilidade(BaseModel):
    sala: str
    livre: bool
    conflitos: list[ConflitoOut]


class ReservaOut(BaseModel):
    reserva: str | None = None
    reservado: bool = True
    sala: str | None = None
    inicio: str | None = None
    fim: str | None = None
    responsavel: str | None = None
    politica: str | None = None
    motivo: str | None = None


def _carregar_salas() -> list[dict[str, Any]]:
    return json.loads((DADOS_DIR / "salas.json").read_text(encoding="utf-8"))


def _carregar_reservas() -> list[dict[str, Any]]:
    return json.loads((DADOS_DIR / "reservas.json").read_text(encoding="utf-8"))


def _carregar_politica() -> tuple[str, str]:
    texto = (DADOS_DIR / "politica-de-uso.md").read_text(encoding="utf-8")
    primeira_linha = texto.splitlines()[0].strip() if texto.splitlines() else ""
    versao = primeira_linha.split(":", 1)[1].strip() if ":" in primeira_linha else primeira_linha
    return texto, versao


SALAS: list[dict[str, Any]] = _carregar_salas()
SALAS_POR_ID: dict[str, dict[str, Any]] = {s["id"]: s for s in SALAS}
RESERVAS: list[dict[str, Any]] = _carregar_reservas()
POLITICA_TEXTO, POLITICA_VERSAO = _carregar_politica()


def _proximo_numero_reserva() -> int:
    maior = 0
    for r in RESERVAS:
        rid = str(r.get("id", ""))
        if rid.startswith("res-"):
            try:
                maior = max(maior, int(rid.split("-", 1)[1]))
            except ValueError:
                pass
    return maior + 1


_CONTADOR_RESERVA = _proximo_numero_reserva()


def _parse_dt(valor: str) -> datetime:
    try:
        dt = datetime.fromisoformat(valor)
    except ValueError as exc:
        raise ToolError("Intervalo invalido: fim deve ser posterior a inicio") from exc
    if dt.tzinfo is None:
        return dt.replace(tzinfo=TZ_SAO_PAULO)
    return dt.astimezone(TZ_SAO_PAULO)


def _validar_sala_e_intervalo(sala: str, inicio: str, fim: str) -> tuple[dict[str, Any], datetime, datetime]:
    sala_info = SALAS_POR_ID.get(sala)
    if sala_info is None:
        raise ToolError(f"Sala inexistente: {sala}")

    dt_inicio = _parse_dt(inicio)
    dt_fim = _parse_dt(fim)

    if dt_fim <= dt_inicio:
        raise ToolError("Intervalo invalido: fim deve ser posterior a inicio")

    hora_inicio = dt_inicio.time().replace(tzinfo=None)
    hora_fim = dt_fim.time().replace(tzinfo=None)
    if dt_inicio.date() != dt_fim.date() or hora_inicio < HORA_ABERTURA or hora_fim > HORA_FECHAMENTO:
        raise ToolError("Fora da janela de uso: a politica permite reservas entre 08:00 e 20:00")

    if (dt_fim - dt_inicio) > DURACAO_MAXIMA:
        raise ToolError("Duracao acima do limite: a politica permite no maximo 2 horas")

    return sala_info, dt_inicio, dt_fim


def _conflitos_da_sala(sala_id: str, dt_inicio: datetime, dt_fim: datetime) -> list[dict[str, Any]]:
    conflitos: list[dict[str, Any]] = []
    for r in RESERVAS:
        if r["sala"] != sala_id:
            continue
        r_inicio = _parse_dt(r["inicio"])
        r_fim = _parse_dt(r["fim"])
        if dt_inicio < r_fim and r_inicio < dt_fim:
            conflitos.append(r)
    return conflitos


def _calcular_alternativas(sala_pedida: dict[str, Any], dt_inicio: datetime, dt_fim: datetime) -> list[str]:
    capacidade_minima = sala_pedida["capacidade"]
    candidatas = [
        s
        for s in SALAS
        if s["id"] != sala_pedida["id"]
        and s["capacidade"] >= capacidade_minima
        and not _conflitos_da_sala(s["id"], dt_inicio, dt_fim)
    ]
    candidatas.sort(key=lambda s: (s["capacidade"], s["id"]))
    return [s["id"] for s in candidatas[:3]]


def _criar_reserva(sala_id: str, inicio: str, fim: str, responsavel: str) -> dict[str, Any]:
    global _CONTADOR_RESERVA
    reserva_id = f"res-{_CONTADOR_RESERVA:04d}"
    _CONTADOR_RESERVA += 1
    nova = {
        "id": reserva_id,
        "sala": sala_id,
        "inicio": inicio,
        "fim": fim,
        "responsavel": responsavel,
    }
    RESERVAS.append(nova)
    return nova


def _carregar_segredo() -> str:
    segredo = os.environ.get("REQUEST_STATE_SECRET", "")
    if len(segredo.encode("utf-8")) < 32:
        print(
            "ERRO: defina a variavel de ambiente REQUEST_STATE_SECRET com pelo menos 32 bytes.\n"
            'Gere uma chave com: python3 -c "import secrets; print(secrets.token_hex(32))"',
            file=sys.stderr,
            flush=True,
        )
        sys.exit(1)
    return segredo


def escolha_de_sala(sala: str, inicio: str, fim: str) -> str | Elicit[BaseModel]:
    """Resolver MRTR: se a sala estiver livre devolve o id; se ocupada, pede escolha por elicitation."""
    sala_info, dt_inicio, dt_fim = _validar_sala_e_intervalo(sala, inicio, fim)
    if not _conflitos_da_sala(sala, dt_inicio, dt_fim):
        return sala

    alternativas = _calcular_alternativas(sala_info, dt_inicio, dt_fim)
    if not alternativas:
        raise ToolError("Sem alternativas disponiveis no intervalo")

    schema_dinamico = create_model(
        "EscolhaDeSala",
        sala=(Literal[tuple(alternativas)], Field(description="Sala alternativa escolhida")),
    )
    return Elicit(
        "A sala pedida esta ocupada nesse intervalo. Escolha uma alternativa.",
        schema_dinamico,
    )


async def log_requests_middleware(
    ctx: ServerRequestContext[Any, Any], call_next: CallNext
) -> HandlerResult:
    meta = (ctx.params or {}).get("_meta") if isinstance(ctx.params, Mapping) else None
    traceparent = meta.get("traceparent") if isinstance(meta, Mapping) else None
    print(
        f"[mcp] method={ctx.method} id={ctx.request_id} traceparent={traceparent or '-'}",
        file=sys.stderr,
        flush=True,
    )
    return await call_next(ctx)


def criar_servidor() -> MCPServer:
    segredo = _carregar_segredo()
    server = MCPServer(
        name="central-de-salas",
        version="1.0.0",
        request_state_security=RequestStateSecurity(
            keys=[segredo],
            ttl=REQUEST_STATE_TTL_SECONDS,
        ),
    )
    # Inserir antes de RequestStateBoundary para registrar tambem requests rejeitados.
    server.middleware.insert(0, log_requests_middleware)

    @server.tool(description="Lista todas as salas com capacidade e recursos.")
    def listar_salas() -> ListaDeSalas:
        return ListaDeSalas(salas=[SalaOut(**s) for s in SALAS])

    @server.tool(description="Diz se uma sala esta livre no intervalo, e quais reservas conflitam.")
    def consultar_disponibilidade(sala: str, inicio: str, fim: str) -> Disponibilidade:
        _, dt_inicio, dt_fim = _validar_sala_e_intervalo(sala, inicio, fim)
        conflitos = _conflitos_da_sala(sala, dt_inicio, dt_fim)
        return Disponibilidade(
            sala=sala,
            livre=len(conflitos) == 0,
            conflitos=[
                ConflitoOut(
                    id=c["id"],
                    inicio=c["inicio"],
                    fim=c["fim"],
                    responsavel=c["responsavel"],
                )
                for c in conflitos
            ],
        )

    @server.tool(description="Reserva uma sala. Se o intervalo estiver ocupado, pergunta qual alternativa usar.")
    def reservar_sala(
        sala: str,
        inicio: str,
        fim: str,
        responsavel: str,
        escolha: Annotated[ElicitationResult[Any], Resolve(escolha_de_sala)],
    ) -> ReservaOut:
        if isinstance(escolha, DeclinedElicitation):
            return ReservaOut(reservado=False, motivo="recusado")
        if isinstance(escolha, CancelledElicitation):
            return ReservaOut(reservado=False, motivo="cancelado")
        if not isinstance(escolha, AcceptedElicitation):
            return ReservaOut(reservado=False, motivo="recusado")

        sala_final = escolha.data if isinstance(escolha.data, str) else escolha.data.sala
        _, dt_inicio, dt_fim = _validar_sala_e_intervalo(sala_final, inicio, fim)
        if _conflitos_da_sala(sala_final, dt_inicio, dt_fim):
            raise ToolError("Sem alternativas disponiveis no intervalo")

        criada = _criar_reserva(sala_final, inicio, fim, responsavel)
        return ReservaOut(
            reserva=criada["id"],
            reservado=True,
            sala=criada["sala"],
            inicio=criada["inicio"],
            fim=criada["fim"],
            responsavel=criada["responsavel"],
            politica=POLITICA_VERSAO,
            motivo=None,
        )

    @server.resource("politica://uso", mime_type="text/markdown")
    def ler_politica() -> str:
        return POLITICA_TEXTO

    return server


def main() -> None:
    host = os.environ.get("MCP_HOST", "127.0.0.1")
    port = int(os.environ.get("MCP_PORT", "7301"))
    path = os.environ.get("MCP_PATH", "/mcp")
    server = criar_servidor()
    asyncio.run(
        server.run_streamable_http_async(
            host=host,
            port=port,
            streamable_http_path=path,
            stateless_http=True,
            json_response=True,
        )
    )


if __name__ == "__main__":
    main()
