# Acesso na medida: a esteira de acessos da Nimbus

Agente e API construídos com **Google ADK 2.2.0** para transformar pedidos de
RH em texto livre (admissão e desligamento) em mudanças de acesso nos quatro
sistemas simulados da Nimbus. O modelo apenas interpreta o pedido; a política
de `dados/politica.json` é aplicada em código e o fluxo garante idempotência,
paralelismo, aprovação humana para acessos sensíveis e trilha de auditoria.

---

## Arquitetura

### Visão geral dos módulos

| Arquivo | Responsabilidade |
|---|---|
| `app/config.py` | Lê `.env` sem sobrescrever o ambiente, resolve URLs da Nimbus, modelo Gemini e caminhos em `var/`. |
| `app/schemas.py` | Modelos Pydantic do pedido estruturado, pendências, respostas da API, acessos e resultados de operação. |
| `app/politica.py` | Carrega `dados/politica.json` e calcula em código os acessos de admissão e os recursos a revogar no desligamento; gera o e-mail corporativo. |
| `app/mcp_diretorio.py` | Cliente MCP Streamable HTTP para as ferramentas `listar_times`, `consultar_time`, `listar_cargos` e `consultar_colaborador`. A validação determinística e o agente passam pelo servidor MCP em `http://localhost:8765/mcp`. |
| `app/agentes.py` | Cria o `LlmAgent` interpretador com `output_schema=PedidoExtraido` e `McpToolset`. |
| `app/sistemas.py` | Cliente HTTP dos quatro sistemas da Nimbus com retry e idempotência/reconciliação por sistema. |
| `app/trilha.py` | Repositório SQLite (`var/esteira.db`: pedidos, pendências, acessos e trilha) com escritas serializadas, e o `TrilhaPlugin` do ADK. |
| `app/workflow.py` | Grafo `Workflow` do ADK com nós de código, agente interpretador, `RequestInput`, fan-out paralelo e `JoinNode`. |
| `app/execucao.py` | Monta `DatabaseSessionService`, `App` com plugins, `Runner`; inicia pedidos e retoma pedidos via `FunctionResponse`. |
| `app/api.py` | API FastAPI em `http://127.0.0.1:8000` com o contrato do enunciado. |

### O agente que lê o pedido

O único agente LLM é `interpretar`, criado em `app/agentes.py`
(`criar_agente_interpretador`, linhas 58–81):

```python
return LlmAgent(
    name="interpretar",
    model=model or config.gemini_model,
    description="Interpreta o pedido de RH em texto livre e o estrutura.",
    instruction=INSTRUCAO_INTERPRETAR,
    tools=ferramentas,
    output_schema=PedidoExtraido,
    mode="single_turn",
)
```

- `tools=[McpToolset(connection_params=StreamableHTTPConnectionParams(...), tool_filter=FERRAMENTAS_DIRETORIO)]`
  dá ao agente acesso somente leitura ao diretório pelo servidor MCP.
- `output_schema=PedidoExtraido` devolve `tipo`, `pessoa`, `time`, `cargo` e
  `nivel`; campos não informados ficam nulos.
- A instrução exige combinar o texto original, todo o histórico de
  perguntas/respostas e o último pedido extraído, preservando dados já
  informados e nunca inventando valores.
- A validação real de time, cargo, nível e colaborador é feita em seguida pelo
  nó de código `validar_diretorio`, também consultando o MCP. Assim a política e
  as decisões não dependem do que o modelo diz.
- `criar_agente_interpretador(usar_mcp=False)` permite separar a consulta MCP
  da extração estruturada caso um modelo específico tenha conflito entre tool
  calling e `output_schema`.

### Grafo do workflow

O grafo é montado em `construir_workflow` (`app/workflow.py`, linhas 162–800).
Estado persistido na sessão (chaves em `app/workflow.py:49-58`):

- `texto_original`: pedido original do RH (nunca é perdido no loop de perguntas);
- `historico_perguntas`: lista de `{campo, pergunta, resposta}`;
- `pedido_extraido`: última saída estruturada do agente;
- `pedido_estruturado`, `email_pessoa`, `gestor_time`;
- `plano_admissao`, `plano_desligamento`, `decisao_gestor`.

Fluxo principal:

```
START
  → preparar_contexto          (monta prompt com texto original + histórico + último extraído)
  → interpretar                (LlmAgent com output_schema + McpToolset)
  → registrar_pedido           (persiste extração na trilha e no pedido)
  → validar_diretorio          (consulta MCP; confere time/cargo/nível ou colaborador)
       ├─ falta/inválido ────→ perguntar (RequestInput, rerun_on_resume=True)
       │                         → registrar_resposta → preparar_contexto (loop)
       ├─ admissao ──────────→ admissao_planejar
       └─ desligamento ──────→ desligamento_planejar
```

**Ramo de admissão**

```
admissao_planejar  (política em código; separa não sensíveis e sensíveis)
  ├─ fan-out → prov_email_ns, prov_github_ns, prov_chat_ns, prov_nuvem_ns
  │              → juntar_ns (JoinNode)
  └─ fan-out → aprovar_sensiveis (RequestInput se houver sensíveis)
                 ├─ aprovado → prov_email_s, prov_github_s, prov_chat_s, prov_nuvem_s
                 │              → juntar_sensiveis (JoinNode) → pos_aprovacao
                 └─ sem_aprovacao (recusado ou sem sensíveis) → pos_aprovacao

juntar_ns + pos_aprovacao → concluir (JoinNode) → finalizar_admissao
```

**Ramo de desligamento**

```
desligamento_planejar (união de todos os times/canais/papéis da política)
  → fan-out → rev_email, rev_github, rev_chat, rev_nuvem
               → juntar_revogacoes (JoinNode) → finalizar_desligamento
```

Cada nó e seu papel:

- `preparar_contexto` (`app/workflow.py:184`): captura o texto inicial e monta o
  prompt acumulando original + histórico + último pedido extraído.
- `interpretar`: agente LLM descrito acima.
- `registrar_pedido` (`app/workflow.py:205`): normaliza a saída do agente,
  grava na trilha e no SQLite. O `TrilhaPlugin` não recebe a saída de um agente
  como saída de nó, por isso o pedido estruturado é registrado aqui.
- `validar_diretorio` (`app/workflow.py:232`): consulta o MCP, valida e
  canoniza time/cargo/nível (ou o colaborador no desligamento) e define a rota
  `perguntar`, `admissao` ou `desligamento`.
- `perguntar` (`app/workflow.py:346`, `rerun_on_resume=True`): emite
  `RequestInput` com `interrupt_id` novo e, na retomada, lê `ctx.resume_inputs`.
- `registrar_resposta` (`app/workflow.py:375`): acrescenta a resposta ao
  histórico e volta para `preparar_contexto`.
- `admissao_planejar` (`app/workflow.py:406`): aplica a política em código e
  salva o plano.
- `prov_*_ns` / `prov_*_s` (`_provisionar_sistema`, `app/workflow.py:428`):
  cada nó cuida de um sistema e de uma fase; os quatro rodam em ramos paralelos.
- `aprovar_sensiveis` (`app/workflow.py:507`, `rerun_on_resume=True`): pausa
  somente este ramo com `RequestInput` quando há acessos sensíveis; os ramos
  não sensíveis continuam até concluir. Na retomada lê a decisão booleana e
  roteia para `aprovado` ou `sem_aprovacao`.
- `juntar_ns`, `juntar_sensiveis`, `concluir`, `juntar_revogacoes`: `JoinNode`
  para aguardar todos os ramos antes de prosseguir.
- `pos_aprovacao` (`app/workflow.py:575`) e `finalizar_admissao`
  (`app/workflow.py:590`): registram o fechamento e marcam o pedido como
  `concluido`.
- `desligamento_planejar` (`app/workflow.py:604`) e `rev_*`
  (`_revogar_sistema`, `app/workflow.py:626`): revogam e-mail, times GitHub,
  canais de chat e atribuições de nuvem (listadas pelo próprio GET da nuvem).
- `finalizar_desligamento` (`app/workflow.py:720`): registra a conclusão do
  desligamento.

### Sessão, API e retomada

- `app/execucao.py` cria `DatabaseSessionService` com
  `var/adk_sessions.db` (`sqlite+aiosqlite`), `App(name="esteira_acessos",
  root_agent=workflow, plugins=[TrilhaPlugin(repositorio)])` e `Runner`.
- `iniciar_pedido` (`app/execucao.py:253`) gera o `pedido_id` (também é o
  `session_id`), cria a sessão, executa o workflow e procura um evento
  `adk_request_input` em `_extrair_pausa` (`app/execucao.py:49`). Se houver
  pausa, cria a pendência ativa e retorna `aguardando_resposta`.
- `retomar_pedido` (`app/execucao.py:302`) responde com
  `FunctionResponse(id=interrupt_id, name="adk_request_input", response=...)`.
  O `Runner` resolve o `invocation_id` pelo evento original, o workflow é
  reidratado a partir dos eventos persistidos e o nó com `rerun_on_resume=True`
  reexecuta lendo `ctx.resume_inputs`.
- A pendência antiga só é fechada/substituída em `aplicar_retomada`
  (`app/trilha.py:331`) **depois** que a retomada termina com sucesso, em
  transação `BEGIN IMMEDIATE`. Se o workflow fizer uma nova pergunta, a troca
  é atômica; se falhar, a pendência continua ativa.
- `app/api.py` expõe as rotas do contrato com `lifespan`:
  `POST /pedidos` (201), `POST /pedidos/{pedido_id}/respostas` (200/404/409/422),
  `GET /pedidos/{pedido_id}` (200/404) e `GET /pedidos/{pedido_id}/trilha`
  (200/404).

### Limitações do framework e contornos

- **Não existe `Parallel` no ADK 2.2.0** em `google.adk.workflow`
  (`ParallelAgent` está depreciado). O paralelismo foi feito com fan-out de
  arestas do `Workflow` (tuplas de destinos) e junção com `JoinNode`; dentro de
  cada nó de sistema, múltiplos recursos usam `asyncio.gather`.
- **`output_schema` + ferramentas no Gemini**: o ADK 2.2.0 em Google AI Studio
  usa o workaround `SetModelResponseTool`, acrescentando a ferramenta
  `set_model_response` e instruções automáticas (`_output_schema_processor.py`).
  O agente foi validado com `output_schema` + `McpToolset`; a opção
  `usar_mcp=False` existe como alternativa.
- **Saída de agente não chega ao plugin como saída de nó**: a trilha registra o
  pedido estruturado explicitamente no nó `registrar_pedido`, enquanto o
  `TrilhaPlugin` cobre eventos de agente, ferramentas e erros.
- **`DatabaseSessionService` exige `sqlalchemy[asyncio]`** (que instala
  `greenlet`); a dependência está fixada no `pyproject.toml`.

---

## Garantias

### 1. Quem decide acesso é a política

Implementação em código em `app/politica.py` (`Politica.calcular_acessos`,
linha 47) somando `todos`, `por_time[time]` e `por_nivel[nivel]` com
deduplicação, e `separar_acessos` (linha 78) marcando os sensíveis conforme o
bloco `sensiveis`:

```python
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
```

O nó `admissao_planejar` (`app/workflow.py:406`) chama `planejar_admissao` e
grava o plano na sessão; os nós de provisionamento só executam os itens desse
plano. O e-mail é gerado em `gerar_email` (`app/politica.py:160`) no padrão
`primeiro.ultimo@nimbus.dev`, minúsculo e sem acentos. O modelo não escolhe,
acrescenta nem remove acessos.

### 2. Nada sensível sem o gestor

- `aprovar_sensiveis` (`app/workflow.py:507`) emite `RequestInput` quando
  `plano.sensiveis` não é vazio, informando no payload o gestor (obtido do
  diretório via MCP) e os acessos sensíveis:

```python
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
```

- O fan-out de `admissao_planejar` (`app/workflow.py:736-800`) dispara os
  quatro ramos de `prov_*_ns` **em paralelo** com `aprovar_sensiveis`. O nó que
  pausa fica `WAITING`, mas os ramos irmãos terminam; por isso na resposta de
  `POST /pedidos` os não sensíveis já existem e os sensíveis ainda não.
- Na retomada, `aprovar_sensiveis` lê `ctx.resume_inputs` (`_valor_resposta` e
  `_aprovado_da_resposta`, `app/workflow.py:83-115`), grava `decisao_gestor` na
  trilha e só roteia para `prov_*_s` quando `aprovado` é `True`. Recusa roteia
  direto para `pos_aprovacao` e conclui sem erro.
- `execucao.retomar_pedido` só envia `FunctionResponse` com o `interrupt_id`
  persistido; a pendência ativa é substituída/fechada via
  `trilha.aplicar_retomada` somente após sucesso. Respostas repetidas para
  pendência já respondida recebem `409` (ver `app/execucao.py:302-374` e
  `app/trilha.py:331`).
- Sessão e pendência ficam em SQLite (`var/adk_sessions.db` e
  `var/esteira.db`), então o pedido sobrevive ao reinício da API enquanto
  espera resposta.

### 3. Cada acesso acontece uma vez só

Toda escrita passa por `app/sistemas.py` com retry e estratégia específica por
sistema; nenhuma repetição gera o efeito `duplicado`:

- **E-mail** (`provisionar_email`, `app/sistemas.py:292`): `201` é criado e
  `409` é tratado como `ja_existia`; após `grava_e_falha` (504) a repetição
  recebe `409`.
- **GitHub** (`provisionar_github`, `app/sistemas.py:488`): `PUT` idempotente;
  `ja_era_membro` diferencia criado de já existente.
- **Chat** (`provisionar_chat`, `app/sistemas.py:660`): pré-checagem GET e
  `Idempotency-Key` determinística por `pedido_id`/canal/e-mail
  (`chave_idempotencia_chat`, linha 50):

```python
registros = await self.listar_membros_chat(canal, ao_registrar=ao_registrar)
if any(r.get("email") == email for r in registros):
    ...  # devolve ja_existia sem POST
cabecalhos = {"Idempotency-Key": chave_idempotencia}
```

- **Nuvem** (`provisionar_nuvem`, `app/sistemas.py:876`): não há chave de
  idempotência, então o cliente faz pré-checagem GET e, após qualquer erro de
  rede ou `504` (`grava_e_falha`), reconcilia com GET antes de repetir o POST:

```python
if await self._existe_papel_nuvem(email, papel, ao_registrar=ao_registrar):
    return ResultadoOperacao(..., resultado="criado", detalhe={"reconciliado": True, ...})
```

- **Remoções** (`remover_email`, `remover_github`, `remover_chat`,
  `remover_nuvem`): repetir um DELETE gera `removido`/`nao_encontrado`, nunca
  `duplicado`, e o retry insiste em `503`/`504` até concluir.
- `ResultadoOperacao` e cada tentativa são registrados na trilha por
  `ao_registrar_chamada` (`app/workflow.py:174`).

### 4. Os quatro sistemas em paralelo

O grafo usa fan-out explícito para os quatro sistemas e `JoinNode` para a
junção (`app/workflow.py:736-800`):

```python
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
```

O `Workflow` agenda os nós disparados como tarefas assíncronas independentes;
`_provisionar_sistema` (`app/workflow.py:428-489`) também usa
`asyncio.gather` para mais de um recurso do mesmo sistema. O pedido só
conclui em `concluir` (JoinNode) e `finalizar_admissao` depois que
`juntar_ns` e `pos_aprovacao` terminam. No registro `/admin/registro`, as
escritas de sistemas diferentes apresentam intervalos sobrepostos.

### 5. Desligamento não deixa sobra

- `desligamento_planejar` (`app/workflow.py:604`) usa
  `planejar_desligamento` e `Politica.recursos_de_desligamento`
  (`app/politica.py:99`), que faz a união de **todos** os times, canais e
  papéis citados em qualquer bloco da política (inclusive sensíveis), mais os
  times obtidos do diretório via MCP. As remoções são sempre filtradas pelo
  e-mail da pessoa.
- `_revogar_sistema` (`app/workflow.py:626`) dispara os quatro ramos
  `rev_email`, `rev_github`, `rev_chat` e `rev_nuvem`. No ramo de nuvem, o
  código lista todas as atribuições atuais da pessoa via
  `GET /nuvem/papeis?email=...` e remove cada `id_atribuicao`, cobrindo também
  eventuais sobras fora do perfil original.
- Os ramos são unidos por `juntar_revogacoes` antes de
  `finalizar_desligamento`; cada remoção usa retry idempotente de
  `app/sistemas.py`, então indisponibilidade temporária não deixa acesso para
  trás. Outras pessoas não são afetadas porque todos os `DELETE` usam o e-mail
  da pessoa desligada.

### Trilha de auditoria

`RepositorioTrilha` (`app/trilha.py:104`) persiste em `var/esteira.db` as
tabelas `pedidos`, `pendencias`, `acessos` e `trilha`; escritas são
serializadas por `asyncio.Lock` e conexão `aiosqlite`. Os nós registram
explicitamente pedido extraído/validado, perguntas e respostas, decisão do
gestor, cada tentativa de chamada aos sistemas (`sistema_chamada`), acessos
criados/revogados e conclusão. `TrilhaPlugin` (`app/trilha.py:520`) complementa
com callbacks de agente, ferramentas MCP e erros. A trilha continua
consultável após reinício da API porque fica em SQLite.

---

## Como rodar

### Pré-requisitos

- Python 3.12 ou superior com `uv` instalado.
- Chave de API do Google AI Studio com acesso ao modelo Gemini escolhido.
- Portas livres: `8000` (API), `8100` (sistemas simulados) e `8765`
  (diretório MCP).

### Variáveis de ambiente

Copie `.env.example` para `.env` (o `.env` está no `.gitignore` e não deve ser
versionado):

```bash
cp .env.example .env
```

Variáveis:

| Variável | Descrição |
|---|---|
| `GEMINI_MODEL` | Modelo Gemini usado pelo agente interpretador (ex.: `gemini-3.5-flash-lite`; consulte os limites ativos no AI Studio). |
| `GOOGLE_API_KEY` | Chave do Google AI Studio. |
| `NIMBUS_SISTEMAS_URL` | URL dos sistemas simulados (padrão `http://localhost:8100`). |
| `NIMBUS_DIRETORIO_URL` | URL MCP do diretório (padrão `http://localhost:8765/mcp`). |

### Instalar dependências

```bash
uv sync
```

### Subir os serviços da Nimbus (terminais separados, na raiz)

```bash
uv run nimbus-sistemas
```

```bash
uv run nimbus-diretorio
```

### Subir a API

```bash
uv run nimbus-api
```

A API fica em `http://127.0.0.1:8000`. Comando equivalente:

```bash
uv run uvicorn app.api:app --host 127.0.0.1 --port 8000
```

### Rotas da API

```bash
# Abrir um pedido (201; os cinco campos: pedido_id, situacao, pendencia, pedido, acessos)
curl -X POST http://127.0.0.1:8000/pedidos \
  -H 'Content-Type: application/json' \
  -d '{"texto":"Admissão da Carla Mendes, engenheira de software plena no time de Risco, início em 10/03."}'

# Responder uma pendência (dado_faltante: {"texto":"..."} | aprovacao: {"aprovado":true|false})
curl -X POST http://127.0.0.1:8000/pedidos/<pedido_id>/respostas \
  -H 'Content-Type: application/json' \
  -d '{"pendencia_id":"<pendencia_id>","resposta":{"texto":"É do time de Dados"}}'

# Consultar pedido
curl http://127.0.0.1:8000/pedidos/<pedido_id>

# Consultar trilha de auditoria
curl http://127.0.0.1:8000/pedidos/<pedido_id>/trilha
```

### Conferir os sistemas simulados

```bash
uv run nimbus-verificar --pessoa carla.mendes@nimbus.dev \
  --time risco --cargo engenheiro-de-software --nivel pleno

uv run nimbus-verificar --pessoa beatriz.nunes@nimbus.dev \
  --time plataforma --cargo engenheiro-de-software --nivel senior --sem-sensiveis

uv run nimbus-verificar --pessoa marcos.vieira@nimbus.dev --desligado
```

### Arquivos gerados em tempo de execução

- `var/adk_sessions.db` — sessões e eventos do ADK (permite retomar pendências
  após reiniciar a API).
- `var/esteira.db` — pedidos, pendências, acessos e trilha de auditoria.
- `var/diretorio-consultas.log` — registro de cada consulta ao diretório via
  MCP.
