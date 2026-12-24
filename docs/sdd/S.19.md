# SDD S.19 — PoC da Fase 4: parte do Stint

Status: em implementação, **só a parte que vive no repositório do Stint**. A PoC em si (Telegram, fork do Qlawkus, Claude Code, Qwen4/LFM3, rodada real) depende de aprovações do §6 do SDD, de um download (fork do Qlawkus) e de um bot de teste, e não foi iniciada.

## O que existe

- **Pontos humanos no contrato (RF3, CA4).** Qualquer participante pode declarar `humanPoints: [{id, on, timeout, onTimeout}]`, com `on` em `plan | delivery | uncertainty | consultant`, `timeout` em duração ISO-8601 (por exemplo `PT30M`) e `onTimeout` em `deny | escalate | abort`. O parse falha fechado em forma inválida (`on` desconhecido, duração inválida ou zero, saída desconhecida, id repetido, chave desconhecida). Entra no `contentHash`.
- **`contract verify`:** `human-point-without-timeout` e `human-point-without-exit` (erro). Um ponto sem os dois fica recusado, com exit 1.
- **`contract diff`:** pede revisão se um ponto some ou se a espera cresce; encurtar não pede.
- **Revisão que expira (CA2, lado do Stint).** O `ResidentHandler` esperava a resposta de `input-required` sem olhar o prazo (defeito achado pelo teste). Agora a espera para no prazo da instância, cancela a task remota e devolve timeout; o cancelamento da instância também a interrompe. Teste: nunca reenvia a mensagem. Teste: task `failed` remota (o `NEEDS_REVIEW` do Qlawkus) vira erro, sem reexecução.
- **CA6 (limite de chamadas ao consultor):** já coberto pelo `EscalationGate` (SDD 4.9, `maxCalls`).

## Rodar a PoC pelos três caminhos (lado do Stint)

Cenário no repositório: `poc/` (`scenario.yaml`, `contract.yaml`, `answer.json`, `fixtures.json`). Uma task do `send-report` (`send-email`) é respondida pelo residente `ops-claw` por A2A; a decisão humana acontece **do lado do agente** (um cartão no Telegram): o Stint abre a task, vê `input-required` e **só espera** (`InputProvider.REMOTE`), consultando a task até o prazo. O prazo estoura → cancela a task remota e a task do Stint falha com timeout.

- **CLI:** `stint poc run poc/scenario.yaml [--json]` (exit 0 se a cadeia termina, 1 se não, 2 em uso errado).
- **UI:** `stint ui <workflows> --contract poc/contract.yaml --poc poc/scenario.yaml`. A UI continua só leitura: ela roda o cenário ao subir e **mostra** a linha do tempo (Simulação), com a task do residente marcada. Não há botão que inicie a PoC; a página só aparece depois que a cadeia termina.
- **API:** `Poc.run(Poc.Scenario.load(arquivo, System::getenv))` devolve a linha do tempo (a mesma do `simulate`) mais `audit` (o que o residente registrou, sem valores).

O token do par nunca vai no arquivo: `tokenEnv: STINT_PEER_TOKEN` nomeia a variável de ambiente (§6, RF8). Variável ausente → recusa antes de enviar qualquer coisa. A simulação não tem política que diga a sensibilidade dos dados, então o cenário declara `sensitivity` (padrão `internal`, dado sintético); acima do teto do residente o handler recusa.

Conferido à mão contra um servidor A2A falso em Python (fora do repositório): a CLI esperou ~4 s pela "decisão", fez uma `SendMessage` e 20 `GetTask`, todas com `Authorization: Bearer`, e a UI mostrou as cinco etapas. **Não** foi conferido contra o Qlawkus real: o `card` de `poc/contract.yaml` é um placeholder (`127.0.0.1:8090`) e o formato A2A segue o do SDD 4.8, não verificado contra um servidor A2A 1.0.

## Testes

`HumanPointsContractTest` 4; `ResidentHandlerTest` +4 (a2a total 36); `PocTest` 7 (API, CLI, token ausente, residente desconhecido, negação). CLI total 143. A UI da PoC não tem teste automatizado: só a conferência no navegador.

## O que não foi feito (depende de fora do repositório)

Conector `qlawkus-a2a` e cartões no Telegram (RF2, RF4), início determinístico por `/run` (RF1), pipeline de agentes com Claude Code, Qwen4 e LFM3 (RF6, RF7), traces (RF10), varredura de segredos (CA8), regressão do sandbox (CA10) e a rodada real. O contrato ainda não amarra um ponto humano a um step do workflow: hoje ele é declarado no participante, e quem o executa é o handler residente com o prazo da instância.

## Questões em aberto da S.19 §10, lidas no código do Qlawkus (22/12/2026)

Lido em `origin/main` do Qlawkus no commit `b059189` (o mesmo da análise), num worktree local `C:\dev\Qlawkus-a2a`, branch `stint-a2a-poc`. O clone original do Kayan (`C:\dev\Qlawkus`, `main` 653 commits atrás, 76 alterações locais) não foi alterado; só recebeu um `git fetch`. Nada vai para o repositório deles.

- **Aprovações existem no upstream** (`ApprovalService`, `ApprovalStore` com `find`/`transition`/`list`, cartões com botões no Telegram, `/approve` e `/deny`, `NEEDS_REVIEW` sem reexecutar). O clone antigo não as tinha.
- **Encaixe do conector (proposta, não implementada):** uma `OwnerAction` de nome `owner-action:stint-review`. O upstream a decide só pelo dono e **não acorda o modelo**. A skill `review` do conector abre o pedido com `ApprovalGate.requestOwnerAction(action, argumentos, previa, origem)`, com a origem apontando para o chat do dono, e o estado da task A2A sai do estado do pedido: `PENDING` → `input-required`; `EXECUTED` → `completed`; `DENIED` → `rejected`; `EXPIRED`, `FAILED` ou `NEEDS_REVIEW` → falha.
- **Cuidado do upstream:** `requestOwnerAction` é "para as frentes do próprio dono, nunca para uma tool"; o conector é código do fork, mas isso precisa ficar explícito. O prefixo `owner-action:` é recusado no caminho do modelo, então um prompt injection não forja o pedido.
- **Endpoint direto sem passar pelo modelo (RF1):** o REST existente é `/api/chat` e `/api/chat/sync` (passam pelo modelo). O conector terá a sua própria rota A2A autenticada por token de serviço; `/run` do Telegram ainda precisa ser lido em `messaging`.
- **Não confirmado:** SDK A2A (versão, licença, imagem nativa), suporte do `llama-server` ao `qwen4exp`, e se o Qlawkus builda aqui sem Docker.

## Conector A2A de teste no fork (22/12/2026)

Worktree `C:\dev\Qlawkus-a2a`, branch local `stint-a2a-poc` (commits `6199d254` testes e o seguinte, código), só no fork, sem push nem PR. Pacote `dev.omatheusmesmo.qlawkus.a2a` dentro de `client/runtime` (desvio da SDD, que previa uma extensão `qlawkus-a2a`: para um conector só de teste, a extensão Quarkus completa não se paga; o motivo fica aqui).

- `A2aReviewEndpoint`: JSON-RPC `SendMessage`/`GetTask`/`CancelTask` e o Agent Card. A skill `review` exige `input.summary`: o cartão do dono mostra o resumo, nunca o corpo do input (RF4). Token de serviço por `Authorization: Bearer` (comparação em tempo constante); sem token, nada é registrado.
- Estados: `PENDING` → `input-required`; `APPROVED`/`EXECUTING` → `working`; `EXECUTED` → `completed` com artefato `{decision: approved, requestId}`; `DENIED` → `rejected` (ou `canceled` se foi o `CancelTask`); `EXPIRED`/`FAILED`/`NEEDS_REVIEW` → `failed`, sem reexecutar.
- `StintReviewAction` (`owner-action:stint-review`): o upstream decide só pelo dono e não acorda o modelo. `ApprovalReviewDesk` liga ao `ApprovalService` real. `A2aResource`: `/.well-known/agent-card.json` e `/a2a`, **desligadas** a menos que `qlawkus.a2a.token` e `qlawkus.a2a.owner-chat-id` estejam definidos (o token vem de variável de ambiente).
- Testes: `A2aReviewEndpointTest` 12 (protocolo, com o Telegram mockado por uma mesa falsa) e `ApprovalReviewDeskTest` 4 (contra o `ApprovalService` real; o notificador que grava os cartões faz o papel do Telegram). Verdes. Não rodei a suíte inteira do Qlawkus nem subi a aplicação.
- **Não verificado:** o Telegram real, o `/run`, o container e o app completo do Qlawkus (precisa de Postgres; o Docker não sobe aqui). A suíte inteira do Qlawkus não foi rodada.

### Rodada com HTTP real, cartão mockado (22/12/2026)

`A2aHttpLiveTest` (em `client/deployment`) sobe a extensão real do Qlawkus (Quarkus 4.0.1, sem banco) na porta 8091 com `qlawkus.a2a.token` vindo de `STINT_PEER_TOKEN`. Com `-Dstint.live=true` o teste fica no ar e o Stint roda contra ele. O botão do Telegram foi substituído pela rota admin real, `POST /api/admin/approvals/{id}/approve|deny` (auth básica do teste).

- Verificado, aprovação: `stint poc run` enviou `SendMessage` com Bearer; o Qlawkus abriu a aprovação `owner-action:stint-review` com o texto "Stint review: Send the report - Weekly report (instance …)", sem o corpo; o Stint esperou em `input-required`; depois de `approve` a task virou `completed` com `{decision: approved, requestId}` e a cadeia terminou (send-report e archive-report `COMPLETED`). A aprovação ficou `EXECUTED`.
- Verificado, negação: depois de `deny` o Stint falhou a cadeia com "ops-claw rejected the task" (403).
- Verificado: o cartão do agente e a recusa sem chave por HTTP real.
- Ajustes que a rodada exigiu: o `answer.json` agora exige `{decision: approved}` (um `enum`, porque o `const` está fora do subconjunto do Stint); o workflow do exemplo não escreve `summary`, então a PoC usa a cópia `poc/workflows/send-report.yaml`, que acrescenta `summary` ao input da task `send-email`. O conector continua recusando task sem `summary`.
- Limite: o resultado `{decision, requestId}` não tem `messageId`; o `export` do workflow grava `messageId: null` no contexto. É um resto do exemplo de e-mail, não do conector.
- Continua não verificado: Telegram real, formato do A2A contra um servidor 1.0 de terceiros (o conector e o cliente seguem o mesmo vocabulário da SDD, escritos por nós).
