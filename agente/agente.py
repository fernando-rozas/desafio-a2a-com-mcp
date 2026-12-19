"""Agente A2A v1.0 com host MCP v2 por dentro (A Ponte - Central de Salas)."""

from __future__ import annotations

import asyncio
import json
import os
import secrets
import sys
from collections.abc import AsyncIterator, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Any

import mcp_types as types
import uvicorn
from mcp import Client
from mcp.shared.exceptions import MCPError
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse
from starlette.routing import Route

PROTOCOLO_MCP = "2026-07-28"
RESOURCE_POLITICA_URI = "politica://uso"
ESTADOS_TERMINAIS = frozenset({"TASK_STATE_COMPLETED", "TASK_STATE_CANCELED", "TASK_STATE_FAILED"})

AGENT_HOST = os.environ.get("AGENT_HOST", "127.0.0.1")
AGENT_PORT = int(os.environ.get("AGENT_PORT", "7300"))
AGENT_URL = os.environ.get("AGENT_URL", f"http://{AGENT_HOST}:{AGENT_PORT}/a2a")
MCP_URL = os.environ.get("MCP_URL", "http://127.0.0.1:7301/mcp")


@dataclass
class PausaMRTR:
    """Estado pausado associado a uma Task em TASK_STATE_INPUT_REQUIRED.

    Guarda o requestState de forma estritamente opaca: o agente nunca abre,
    interpreta ou expoe esse valor em qualquer resposta A2A.
    """

    tool_name: str
    arguments: dict[str, Any]
    input_key: str
    alternativas: list[str]
    request_state: str
    traceparent: str | None = None


@dataclass
class TaskA2A:
    id: str
    context_id: str
    state: str = "TASK_STATE_SUBMITTED"
    status_message: dict[str, Any] | None = None
    history: list[dict[str, Any]] = field(default_factory=list)
    artifacts: list[dict[str, Any]] = field(default_factory=list)
    traceparent: str | None = None

    def to_dict(self) -> dict[str, Any]:
        status: dict[str, Any] = {"state": self.state}
        if self.status_message is not None:
            status["message"] = self.status_message
        return {
            "id": self.id,
            "contextId": self.context_id,
            "status": status,
            "history": list(self.history),
            "artifacts": list(self.artifacts),
        }


def _novo_id(prefixo: str) -> str:
    return f"{prefixo}-{secrets.token_hex(6)}"


def _propagar_traceparent(recebido: str | None) -> str | None:
    """Mantem o mesmo trace-id recebido do cliente A2A com um span-id filho novo."""
    if not recebido:
        return None
    partes = recebido.strip().split("-")
    if len(partes) == 4 and len(partes[1]) == 32:
        return f"{partes[0]}-{partes[1]}-{secrets.token_hex(8)}-{partes[3]}"
    return recebido.strip()


def _meta_com_trace(traceparent: str | None) -> types.RequestParamsMeta | None:
    tp = _propagar_traceparent(traceparent)
    if not tp:
        return None
    return {"traceparent": tp}  # type: ignore[return-value]


def _extrair_texto_mensagem(mensagem: Mapping[str, Any]) -> str:
    partes = mensagem.get("parts") or []
    return " ".join(str(p.get("text", "")) for p in partes if isinstance(p, Mapping)).strip()


def _parse_pedido_reserva(texto: str) -> dict[str, str] | None:
    tokens = texto.strip().split()
    if not tokens or tokens[0].lower() != "reservar":
        return None
    campos: dict[str, str] = {}
    for token in tokens[1:]:
        if "=" not in token:
            return None
        chave, valor = token.split("=", 1)
        if not chave or not valor:
            return None
        campos[chave] = valor
    obrigatorios = ("sala", "inicio", "fim", "responsavel")
    if not all(k in campos for k in obrigatorios):
        return None
    return {k: campos[k] for k in obrigatorios}


def _parse_escolha(texto: str) -> str | None:
    texto = texto.strip()
    if not texto.startswith("escolha="):
        return None
    valor = texto.split("=", 1)[1].strip()
    return valor or None


def _extrair_alternativas(input_req: types.InputRequest) -> list[str]:
    params = input_req.params
    if not isinstance(params, types.ElicitRequestFormParams):
        return []
    schema = params.requested_schema or {}
    props = schema.get("properties") or {}
    campo_sala = props.get("sala") or {}
    if "enum" in campo_sala and isinstance(campo_sala["enum"], list):
        return [str(x) for x in campo_sala["enum"]]
    if "const" in campo_sala:
        return [str(campo_sala["const"])]
    return []


def _extrair_texto_tool(resultado: types.CallToolResult) -> str:
    blocos: list[str] = []
    for item in resultado.content:
        texto = getattr(item, "text", None)
        if texto is not None:
            blocos.append(str(texto))
    return " ".join(blocos).strip()


def _extrair_versao_politica(texto_politica: str) -> str:
    for linha in texto_politica.splitlines():
        linha = linha.strip()
        if linha.startswith("versao:"):
            return linha.split(":", 1)[1].strip()
    return ""


async def _elicitation_nao_automatica(
    _context: Any,
    _params: types.ElicitRequestParams,
) -> types.ErrorData:
    """Declaracao de capability de elicitation em form mode.

    O agente chama `client.session.call_tool(..., allow_input_required=True)`,
    entao o SDK nunca invoca este callback: o `InputRequiredResult` chega cru
    ate a ponte para pausar a Task A2A.
    """
    return types.ErrorData(
        code=types.INVALID_REQUEST,
        message="Elicitation deve ser resolvida via pausa de Task A2A",
    )


class PonteA2AMCP:
    """Orquestra o ciclo de vida das Tasks A2A e a comunicacao stateless com o servidor MCP."""

    def __init__(self, mcp_url: str) -> None:
        self._mcp_url = mcp_url
        self._client: Client | None = None
        self._descoberta_lock = asyncio.Lock()
        self._tools_descobertas: dict[str, types.Tool] = {}
        self._tool_reserva: str | None = None
        self._politica_versao: str | None = None
        self._tasks: dict[str, TaskA2A] = {}
        self._pausas: dict[str, PausaMRTR] = {}

    async def iniciar(self) -> None:
        client = Client(
            self._mcp_url,
            mode=PROTOCOLO_MCP,
            client_info=types.Implementation(name="agente-central-de-salas", version="1.0.0"),
            elicitation_callback=_elicitation_nao_automatica,
            elicitation_capabilities=types.ElicitationCapability(
                form=types.FormElicitationCapability(),
            ),
            cache=None,
            keep_open_on_network_error=True,
        )
        await client.__aenter__()
        self._client = client

    async def encerrar(self) -> None:
        if self._client is not None:
            await self._client.__aexit__(None, None, None)
            self._client = None

    async def _garantir_descoberta(self, traceparent: str | None) -> tuple[str, str]:
        """Descobre tools via `tools/list` e le `politica://uso` antes da primeira chamada."""
        if self._tool_reserva is not None and self._politica_versao is not None:
            return self._tool_reserva, self._politica_versao

        async with self._descoberta_lock:
            if self._tool_reserva is not None and self._politica_versao is not None:
                return self._tool_reserva, self._politica_versao

            assert self._client is not None
            session = self._client.session

            list_result = await session.list_tools(
                params=types.PaginatedRequestParams(_meta=_meta_com_trace(traceparent))
            )
            self._tools_descobertas = {t.name: t for t in list_result.tools}

            # Localiza a tool de reserva em runtime pelos parametros declarados no inputSchema.
            tool_reserva: str | None = None
            obrigatorios = {"sala", "inicio", "fim", "responsavel"}
            for tool in list_result.tools:
                req = set((tool.input_schema or {}).get("required") or [])
                if obrigatorios <= req:
                    tool_reserva = tool.name
                    break
            if tool_reserva is None:
                raise RuntimeError("Servidor MCP nao expoe tool de reserva com sala, inicio, fim e responsavel")

            res_result = await session.read_resource(
                RESOURCE_POLITICA_URI,
                meta=_meta_com_trace(traceparent),
            )
            texto_politica = ""
            if res_result.contents:
                primeiro = res_result.contents[0]
                texto_politica = getattr(primeiro, "text", "") or ""
            versao = _extrair_versao_politica(texto_politica)
            if not versao:
                raise RuntimeError("Nao foi possivel extrair a versao do resource politica://uso")

            self._tool_reserva = tool_reserva
            self._politica_versao = versao
            return tool_reserva, versao

    def _msg_agente(self, task: TaskA2A, texto: str) -> dict[str, Any]:
        msg = {
            "messageId": _novo_id("msg"),
            "role": "ROLE_AGENT",
            "parts": [{"text": texto}],
            "taskId": task.id,
            "contextId": task.context_id,
        }
        task.status_message = msg
        task.history.append(msg)
        return msg

    def _concluir_com_reserva(self, task: TaskA2A, dados: Mapping[str, Any], politica_versao: str) -> None:
        payload = {
            "reserva": dados.get("reserva"),
            "sala": dados.get("sala"),
            "inicio": dados.get("inicio"),
            "fim": dados.get("fim"),
            "responsavel": dados.get("responsavel"),
            "politica": politica_versao,
        }
        artifact = {
            "artifactId": _novo_id("art"),
            "name": "reserva",
            "parts": [{"text": json.dumps(payload, ensure_ascii=False)}],
        }
        task.artifacts = [artifact]
        task.state = "TASK_STATE_COMPLETED"
        self._msg_agente(
            task,
            f"Reserva {payload['reserva']} confirmada na {payload['sala']}.",
        )

    def _falhar_task(self, task: TaskA2A, motivo: str) -> None:
        task.state = "TASK_STATE_FAILED"
        self._msg_agente(task, motivo)

    def _pausar_task_por_input_required(
        self,
        task: TaskA2A,
        tool_name: str,
        arguments: dict[str, Any],
        resultado: types.InputRequiredResult,
        traceparent: str | None,
    ) -> None:
        """PONTE (ida): traduz `input_required` do MCP em pausa `TASK_STATE_INPUT_REQUIRED` do A2A."""
        pedidos = resultado.input_requests or {}
        if not pedidos or not resultado.request_state:
            self._falhar_task(task, "Resposta input_required invalida do servidor MCP.")
            return

        input_key, input_req = next(iter(pedidos.items()))
        alternativas = _extrair_alternativas(input_req)
        if not alternativas:
            self._falhar_task(task, "Servidor MCP nao forneceu alternativas validas na elicitation.")
            return

        self._pausas[task.id] = PausaMRTR(
            tool_name=tool_name,
            arguments=arguments,
            input_key=input_key,
            alternativas=alternativas,
            request_state=resultado.request_state,
            traceparent=traceparent,
        )
        task.state = "TASK_STATE_INPUT_REQUIRED"
        self._msg_agente(task, f"alternativas: {', '.join(alternativas)}")

    async def send_message(self, params: Mapping[str, Any], traceparent: str | None) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
        mensagem = params.get("message")
        if not isinstance(mensagem, Mapping):
            return None, {"code": -32602, "message": "Parametro 'message' obrigatorio."}

        task_id = mensagem.get("taskId") or params.get("taskId")
        if task_id is not None:
            return await self._continuar_task(str(task_id), dict(mensagem), traceparent)
        return await self._iniciar_task(dict(mensagem), traceparent)

    async def _iniciar_task(
        self, mensagem: dict[str, Any], traceparent: str | None
    ) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
        task = TaskA2A(
            id=_novo_id("task"),
            context_id=str(mensagem.get("contextId") or _novo_id("ctx")),
            state="TASK_STATE_SUBMITTED",
            traceparent=traceparent,
        )
        task.history.append(mensagem)
        self._tasks[task.id] = task

        # Transicao explicita: SUBMITTED -> WORKING
        task.state = "TASK_STATE_WORKING"

        texto = _extrair_texto_mensagem(mensagem)
        argumentos = _parse_pedido_reserva(texto)
        if argumentos is None:
            self._falhar_task(
                task,
                "Formato de pedido invalido. Use: reservar sala=<id> inicio=<iso8601> fim=<iso8601> responsavel=<nome>",
            )
            return {"task": task.to_dict()}, None

        try:
            tool_name, politica_versao = await self._garantir_descoberta(traceparent)
            assert self._client is not None
            resultado = await self._client.session.call_tool(
                tool_name,
                argumentos,
                meta=_meta_com_trace(traceparent),
                allow_input_required=True,
            )
        except MCPError as exc:
            self._falhar_task(task, exc.error.message)
            return {"task": task.to_dict()}, None
        except Exception as exc:
            print(f"[agente] erro inesperado ao chamar MCP: {exc}", file=sys.stderr, flush=True)
            self._falhar_task(task, "Erro ao comunicar com o servidor MCP.")
            return {"task": task.to_dict()}, None

        if isinstance(resultado, types.InputRequiredResult):
            self._pausar_task_por_input_required(task, tool_name, argumentos, resultado, traceparent)
            return {"task": task.to_dict()}, None

        if isinstance(resultado, types.CallToolResult):
            if resultado.is_error:
                self._falhar_task(task, _extrair_texto_tool(resultado))
                return {"task": task.to_dict()}, None

            dados = resultado.structured_content or {}
            if not dados.get("reservado", True):
                task.state = "TASK_STATE_CANCELED"
                self._msg_agente(task, str(dados.get("motivo") or "Reserva cancelada."))
                return {"task": task.to_dict()}, None

            self._concluir_com_reserva(task, dados, politica_versao)
            return {"task": task.to_dict()}, None

        self._falhar_task(task, "Resposta inesperada do servidor MCP.")
        return {"task": task.to_dict()}, None

    async def _continuar_task(
        self, task_id: str, mensagem: dict[str, Any], traceparent: str | None
    ) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
        task = self._tasks.get(task_id)
        if task is None:
            return None, {"code": -32001, "message": f"Task nao encontrada: {task_id}"}

        if task.state in ESTADOS_TERMINAIS:
            return None, {"code": -32002, "message": f"Task {task_id} ja esta em estado terminal ({task.state})."}

        pausa = self._pausas.get(task_id)
        if task.state != "TASK_STATE_INPUT_REQUIRED" or pausa is None:
            return None, {"code": -32602, "message": f"Task {task_id} nao aguarda entrada."}

        task.history.append(mensagem)
        texto = _extrair_texto_mensagem(mensagem)
        escolha = _parse_escolha(texto)

        if escolha is None or (escolha != "recusar" and escolha not in pausa.alternativas):
            task.state = "TASK_STATE_INPUT_REQUIRED"
            self._msg_agente(task, f"alternativas: {', '.join(pausa.alternativas)}")
            return {"task": task.to_dict()}, None

        # PONTE (volta): reenvia o tools/call com novo id JSON-RPC, inputResponses e requestState opaco.
        task.state = "TASK_STATE_WORKING"
        tp_efetivo = traceparent or pausa.traceparent or task.traceparent

        if escolha == "recusar":
            resposta_elicitacao = types.ElicitResult(action="decline")
        else:
            resposta_elicitacao = types.ElicitResult(action="accept", content={"sala": escolha})

        try:
            _, politica_versao = await self._garantir_descoberta(tp_efetivo)
            assert self._client is not None
            resultado = await self._client.session.call_tool(
                pausa.tool_name,
                pausa.arguments,
                input_responses={pausa.input_key: resposta_elicitacao},
                request_state=pausa.request_state,
                meta=_meta_com_trace(tp_efetivo),
                allow_input_required=True,
            )
        except MCPError as exc:
            self._pausas.pop(task_id, None)
            self._falhar_task(task, exc.error.message)
            return {"task": task.to_dict()}, None
        except Exception as exc:
            self._pausas.pop(task_id, None)
            print(f"[agente] erro inesperado no retry MCP: {exc}", file=sys.stderr, flush=True)
            self._falhar_task(task, "Erro ao retomar operacao no servidor MCP.")
            return {"task": task.to_dict()}, None

        self._pausas.pop(task_id, None)

        if isinstance(resultado, types.InputRequiredResult):
            self._pausar_task_por_input_required(task, pausa.tool_name, pausa.arguments, resultado, tp_efetivo)
            return {"task": task.to_dict()}, None

        if isinstance(resultado, types.CallToolResult):
            if resultado.is_error:
                self._falhar_task(task, _extrair_texto_tool(resultado))
                return {"task": task.to_dict()}, None

            dados = resultado.structured_content or {}
            if escolha == "recusar" or dados.get("reservado") is False:
                task.state = "TASK_STATE_CANCELED"
                self._msg_agente(task, "Reserva cancelada por recusa das alternativas.")
                return {"task": task.to_dict()}, None

            self._concluir_com_reserva(task, dados, politica_versao)
            return {"task": task.to_dict()}, None

        self._falhar_task(task, "Resposta inesperada do servidor MCP no retry.")
        return {"task": task.to_dict()}, None

    def get_task(self, params: Mapping[str, Any]) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
        task_id = params.get("id")
        if not task_id:
            return None, {"code": -32602, "message": "Parametro 'id' obrigatorio."}
        task = self._tasks.get(str(task_id))
        if task is None:
            return None, {"code": -32001, "message": f"Task nao encontrada: {task_id}"}
        return {"task": task.to_dict()}, None


def construir_agent_card() -> dict[str, Any]:
    return {
        "name": "Central de Salas",
        "description": "Reserva salas de reuniao da Hill Valley Tech.",
        "provider": {
            "organization": "Hill Valley Tech",
            "url": "https://hillvalley.example",
        },
        "version": "1.0.0",
        "supportedInterfaces": [
            {
                "url": AGENT_URL,
                "protocolBinding": "JSONRPC",
                "protocolVersion": "1.0",
            }
        ],
        "capabilities": {
            "streaming": False,
            "pushNotifications": False,
            "extendedAgentCard": False,
        },
        "defaultInputModes": ["text/plain"],
        "defaultOutputModes": ["text/plain"],
        "skills": [
            {
                "id": "reservar-sala",
                "name": "Reservar sala",
                "description": "Reserva uma sala em um intervalo. Se houver conflito, pergunta qual alternativa usar.",
                "tags": ["salas", "agenda"],
                "inputModes": ["text/plain"],
                "outputModes": ["text/plain"],
                "examples": [
                    "reservar sala=sala-garagem inicio=2026-11-03T14:00:00-03:00 fim=2026-11-03T15:00:00-03:00 responsavel=Marty"
                ],
            }
        ],
    }


def criar_app() -> Starlette:
    ponte = PonteA2AMCP(MCP_URL)

    @asynccontextmanager
    async def lifespan(_app: Starlette) -> AsyncIterator[None]:
        await ponte.iniciar()
        try:
            yield
        finally:
            await ponte.encerrar()

    async def agent_card(_request: Request) -> JSONResponse:
        return JSONResponse(construir_agent_card(), status_code=200)

    async def a2a_rpc(request: Request) -> JSONResponse:
        try:
            body = await request.json()
        except Exception:
            return JSONResponse(
                {"jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": "Parse error"}},
                status_code=400,
            )

        if not isinstance(body, Mapping) or body.get("jsonrpc") != "2.0" or "method" not in body:
            return JSONResponse(
                {
                    "jsonrpc": "2.0",
                    "id": body.get("id") if isinstance(body, Mapping) else None,
                    "error": {"code": -32600, "message": "Invalid Request"},
                },
                status_code=400,
            )

        req_id = body.get("id")
        method = body.get("method")
        params = body.get("params") or {}
        if not isinstance(params, Mapping):
            return JSONResponse(
                {"jsonrpc": "2.0", "id": req_id, "error": {"code": -32602, "message": "Invalid params"}},
                status_code=400,
            )

        traceparent = request.headers.get("traceparent")

        if method == "SendMessage":
            result, error = await ponte.send_message(params, traceparent)
        elif method == "GetTask":
            result, error = ponte.get_task(params)
        else:
            result, error = None, {"code": -32601, "message": f"Method not found: {method}"}

        if error is not None:
            return JSONResponse({"jsonrpc": "2.0", "id": req_id, "error": error}, status_code=200)
        return JSONResponse({"jsonrpc": "2.0", "id": req_id, "result": result}, status_code=200)

    return Starlette(
        routes=[
            Route("/.well-known/agent-card.json", agent_card, methods=["GET"]),
            Route("/a2a", a2a_rpc, methods=["POST"]),
        ],
        lifespan=lifespan,
    )


app = criar_app()


def main() -> None:
    uvicorn.run(app, host=AGENT_HOST, port=AGENT_PORT)


if __name__ == "__main__":
    main()
