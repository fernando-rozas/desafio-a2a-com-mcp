# A Ponte: um agente A2A com MCP por dentro

Entrega do desafio **A Ponte** (Hill Valley Tech — Central de Salas), composta por dois processos independentes em Python 3.10+:

- **`servidor-mcp/`**: servidor MCP v2 (`mcp==2.4.0`, especificação `2026-07-28`) em Streamable HTTP stateless (`/mcp`, porta `7301`), expondo as três tools (`listar_salas`, `consultar_disponibilidade`, `reservar_sala`), o resource `politica://uso` e o ciclo completo de MRTR (`input_required` + `requestState` selado com AES-256-GCM).
- **`agente/`**: agente determinístico (sem LLM) que atua como host/cliente MCP v2 por dentro e servidor A2A v1.0 por fora (`/.well-known/agent-card.json` e `/a2a`, porta `7300`), fazendo a ponte explícita de estado entre o `requestState` do MCP e a máquina de estados da Task A2A.

---

## Como rodar

Pré-requisito: **Python 3.10 ou superior**. Todos os comandos abaixo partem da raiz de um clone limpo do repositório.

### 1. Instalar dependências dos dois processos

```bash
# Ambiente do servidor MCP
python3 -m venv servidor-mcp/.venv
servidor-mcp/.venv/bin/pip install ./servidor-mcp

# Ambiente do agente A2A
python3 -m venv agente/.venv
agente/.venv/bin/pip install ./agente
```

### 2. Gerar `REQUEST_STATE_SECRET` e subir o servidor MCP (Terminal 1)

Gere uma chave aleatória com pelo menos 32 bytes e exporte na variável `REQUEST_STATE_SECRET` antes de subir o servidor (mantenha o terminal visível para acompanhar os logs de `stderr`):

```bash
export REQUEST_STATE_SECRET="$(python3 -c 'import secrets; print(secrets.token_hex(32))')"
servidor-mcp/.venv/bin/python servidor-mcp/servidor.py
```

O servidor sobe por padrão em `http://127.0.0.1:7301/mcp` (parametrizável por `MCP_HOST`, `MCP_PORT`, `MCP_PATH` e `DADOS_DIR`).

### 3. Subir o agente A2A (Terminal 2)

```bash
agente/.venv/bin/python agente/agente.py
```

O agente sobe por padrão em `http://127.0.0.1:7300`, expondo `GET /.well-known/agent-card.json` e `POST /a2a` (parametrizável por `AGENT_HOST`, `AGENT_PORT`, `AGENT_URL` e `MCP_URL`).

### 4. Executar o validador (Terminal 3)

Com os dois processos recém-iniciados:

```bash
python3 validador/validar.py --agente http://localhost:7300 --mcp http://localhost:7301
```

---

## Onde a ponte acontece

A ponte entre o MRTR do MCP e a máquina de estados da Task A2A acontece na classe `PonteA2AMCP` em `agente/agente.py`, usando chamadas cruas via `client.session.call_tool(..., allow_input_required=True)` para que o SDK não tente resolver a elicitation localmente. Na **ida**, quando `PonteA2AMCP._iniciar_task` (`agente/agente.py`, linhas 354-370) recebe um `InputRequiredResult` do servidor MCP, ele chama `PonteA2AMCP._pausar_task_por_input_required` (`agente/agente.py`, linhas 286-315), que extrai as alternativas do `requestedSchema`, guarda o `requestState` de forma opaca em `self._pausas[task.id]` (sem nunca expô-lo ao cliente A2A), coloca a Task em `TASK_STATE_INPUT_REQUIRED` e responde exatamente `alternativas: <ids>`. Na **volta**, quando o cliente A2A envia o `SendMessage` de continuação referenciando o `taskId`, `PonteA2AMCP._continuar_task` (`agente/agente.py`, linhas 389-460) valida a escolha contra o enum retornado, transita a Task para `TASK_STATE_WORKING` e chama novamente `self._client.session.call_tool(...)` (`agente/agente.py`, linhas 424-431) com um novo `id` JSON-RPC, enviando `input_responses` sob a mesma chave recebida em `inputRequests` e ecoando `pausa.request_state` sem modificação — convertendo `escolha=recusar` em `ElicitResult(action="decline")` (que termina em `TASK_STATE_CANCELED`) ou concluindo a Task em `TASK_STATE_COMPLETED` com o artifact `reserva`.

---

## Decisões técnicas

- **Proteção do `requestState`:** utilizada a política nativa do SDK MCP v2, `RequestStateSecurity` com `AESGCMRequestStateCodec` (`servidor-mcp/servidor.py`), que deriva uma chave AES-256-GCM via HKDF-SHA256 a partir da variável de ambiente `REQUEST_STATE_SECRET` (mínimo 32 bytes; o servidor recusa iniciar sem ela e não possui segredo hardcoded). O `RequestStateBoundary` sela e verifica integridade, autenticidade, expiração, audiência (`central-de-salas`) e vínculo criptográfico com método, tool e digest dos argumentos — rejeitando qualquer token adulterado, expirado ou com argumentos divergentes com `-32602`, enquanto mantém tokens válidos mesmo após reiniciar o servidor MCP.
- **Tempo de validade (TTL) do `requestState`:** configurado em **15 minutos (`900.0` segundos)** via `REQUEST_STATE_TTL_SECONDS`, dentro da janela exigida entre 5 e 30 minutos.
- **MRTR sem canal de volta:** a tool `reservar_sala` usa o mecanismo de resolver declarativo do SDK (`Annotated[ElicitationResult[Any], Resolve(escolha_de_sala)]` retornando `Elicit`), que no transporte stateless `2026-07-28` (`stateless_http=True`, `json_response=True`) encerra a resposta como `input_required`, valida a capability `elicitation.form` (devolvendo `-32021` com HTTP `400` quando ausente) e reconstrói a decisão no retry sem guardar estado de conversa no servidor.
- **Armazenamento das Tasks e do estado pausado no agente:** mantidos em memória na instância `PonteA2AMCP` em dois dicionários separados indexados por `task.id` — `self._tasks: dict[str, TaskA2A]` (estado público da Task A2A retornado em `SendMessage`/`GetTask`) e `self._pausas: dict[str, PausaMRTR]` (estado interno de retomada contendo o `requestState` opaco). Essa separação estrutural garante isolamento por Task em pausas simultâneas e impede que o `requestState` vaze em qualquer resposta A2A.
- **Descoberta em runtime e propagação de `traceparent`:** o agente mantém um `mcp.Client` em `mode="2026-07-28"` (declarando `{"elicitation": {"form": {}}}` e espelhando os headers `MCP-Protocol-Version`, `Mcp-Method` e `Mcp-Name`), descobre as tools via `tools/list` e lê a versão da política em `politica://uso` antes da primeira chamada `tools/call`, propagando o mesmo `trace-id` do header HTTP `traceparent` no `_meta` de cada request MCP. O middleware `log_requests_middleware` no servidor MCP registra método, `id` e `traceparent` de cada request no `stderr`.

---

## Saída do validador

```text
trace-id desta execucao: 9fab4af4cdb64558568f310c158e3554
procure esse valor no stderr do servidor MCP para conferir a propagacao do traceparent.

PASS 01 tools/list traz as tres tools
PASS 02 toda tool tem inputSchema de objeto
PASS 03 listar_salas devolve structuredContent e o mesmo JSON em texto
PASS 04 _meta sem protocolVersion devolve -32602 e HTTP 400
PASS 05 _meta sem clientCapabilities devolve -32602 e HTTP 400
PASS 06 tool inexistente e recusada, por -32602 ou por isError
PASS 07 resources/read de politica://uso devolve a politica
PASS 08 resources/read de URI inexistente devolve -32602
PASS 09 sala inexistente devolve isError com a mensagem exata
PASS 10 fora da janela devolve isError com a mensagem exata
PASS 11 duracao acima de 2h devolve isError com a mensagem exata
PASS 12 intervalo invertido devolve isError com a mensagem exata
PASS 13 conflito devolve input_required com inputRequests e requestState
PASS 14 a elicitation e form mode e oferece as alternativas na ordem certa
PASS 15 conflito sem a capability elicitation devolve -32021 e HTTP 400
PASS 16 retry com inputResponses e requestState conclui a reserva
PASS 17 requestState adulterado e rejeitado com -32602
PASS 18 argumentos adulterados no retry nao tomam efeito
PASS 19 recusa conclui sem reservar e sem isError
PASS 20 conflito sem alternativa possivel devolve isError com a mensagem exata

PASS 21 agent card responde 200 no well-known com JSON
PASS 22 o card declara a interface JSON-RPC com url e versao 1.0
PASS 23 o card declara a skill reservar-sala
PASS 24 SendMessage com sala livre conclui a Task
PASS 25 o artifact chama reserva e traz a versao da politica
PASS 26 GetTask devolve id, contextId e estado corrente
PASS 27 SendMessage com sala ocupada pausa a Task
PASS 28 a Task pausada lista as alternativas na ordem certa
PASS 29 escolha fora do enum mantem a Task pausada
PASS 30 a continuacao conclui a Task na sala escolhida
PASS 31 SendMessage em Task terminal e recusado
PASS 32 a recusa termina a Task em CANCELED
PASS 33 duas Tasks pausadas ao mesmo tempo concluem cada uma com a sua reserva
PASS 34 nenhuma resposta A2A carrega o requestState
PASS 35 sala inexistente termina a Task em FAILED com a mensagem da tool
PASS 36 o agente e deterministico: o mesmo pedido produz a mesma pausa

resumo: 36 passaram, 0 falharam, de 36 verificacoes
```
