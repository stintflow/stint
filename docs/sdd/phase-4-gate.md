# Gate do PR da Fase 4 — checklist (preparado em 22/12/2026, PR **não aberto**)

PR da fase: "Fase 4 — stint CLI: contratos de coreografia, harness de agentes e steps lazy". Branch `phase-4/stint-cli` → `main`, a partir de `phase-3c/domain-bridge` @ `10266ee`. Abrir o PR, fazer merge e marcar Validado ou Mergeado são decisões do Kayan. Nada foi enviado ao remoto.

Este relatório separa o que foi **verificado nesta máquina** do que **só existe escrito**. Onde o Docker, um agente real, o Telegram ou o binário nativo seriam necessários, o item aparece como não verificado.

## 1. SDDs da fase
| SDD | Título | Estado no repositório | Pendência própria |
|---|---|---|---|
| 4.1 | `stint-cli`: lint, extract, graph | Implementado | CA4 (binário nativo): pendente, Docker |
| 4.2 | Contrato de coreografia: verify, diff, hash, AsyncAPI | Implementado | CA4: export AsyncAPI não validado por um parser; o contrato do cenário ainda não declara schemas de `data`; nativo pendente |
| 4.3 | `stint mcp`, `--json`, `fixHint`, `init --agents` | Implementado | Não testado com cliente MCP real (Claude Code, Codex, opencode); nativo pendente |
| 4.4 | `stint ui` (somente leitura) e `stint simulate` | Implementado | A UI não tem testes automatizados de JavaScript (as rotas têm); launchers AWS e Kubernetes aparecem como "não implementado" |
| 4.5 | Ferramentas dos steps no contrato | Implementado | `LangChain4jWorker` não valida `@Tool` contra `tools.inline`; só o `PublishHandler` lê escopo do contrato |
| 4.6 | `WorkerLauncher` e activation | **Parcial** | CA2 e os adapters AWS e Kubernetes (dependem de floci/Docker); `WorkerPool` como `eager`; `prewarm: next` não é executado |
| 4.7 | Harness de agentes de CLI | Implementado (blocos) | Nenhuma chamada real a Claude Code ou Codex; container não executado; adapters `copilot`/`opencode`; spans OpenTelemetry |
| 4.8 | Participantes residentes via A2A | Implementado (cliente, handler, rotas, contrato) | Sem SDK A2A de terceiros; formato do fio só segue o vocabulário da SDD, não foi contrastado com um servidor A2A 1.0 de terceiros; assinatura do card só confere presença; CA1 (OpenClaw real) não rodou |
| 4.9 | Subagentes, fan-out, escalonamento, modelos locais | Implementado em parte | CA6: nada contra `llama-server` ou Ollama reais; teto de custo do consultor (8d); `any`/`quorum(n)` sem teste de execução |
| 4.10 | Testes dentro do contrato | Implementado | O contrato product→architecture ainda não ganhou `tests`; nativo pendente |
| 4.11 | Workspace de código e fan-in | Implementado (blocos) | Só Windows nativo (git 2.46); sem limite de tamanho de patch; ligação com `contentHash` fica no harness |
| S.19 | PoC da fase | Parte do Stint **e** conector de teste no fork, com Telegram **mockado** | Telegram real, `/run`, container, agentes reais, traces e varredura de segredos: ver seção 4 |

No Notion, 4.7, 4.8, 4.9, 4.11 e S.19 constavam como "Rascunho" quando li as páginas (21/12/2026); não reli hoje nem alterei status nesta rodada. Por decisão do Kayan de 21/12/2026, os rascunhos foram tratados como aprovados.

## 2. Verificações técnicas (22/12/2026, esta máquina, sem Docker)
| Item | Estado | Evidência |
|---|---|---|
| `mvn -o test` do reator (módulos que compilam sem Docker) | **1013 de 1022 testes passam; 9 falham, todos em `stint-worker-langchain4j`** | log do build; as falhas já existem no commit base `10266ee` |
| Falhas em `stint-worker-langchain4j` | **Pré-existentes**: 8 falhas e 1 erro, iguais às da base, sem relação com a fase | confirmado na base `10266ee` em 21/12/2026 |
| ArchUnit | **Verde**: 41/41 | `ArchitectureTest` |
| `stint-cli` | **Verde**: 143 | testes do módulo |
| `stint-a2a` | **Verde**: 36 | testes do módulo |
| `stint-worker-agent` / `-agent-local` | **Verde**: 58 / 21 | testes dos módulos |
| `stint-worker-sdk` | **Verde**: 39 | testes do módulo |
| Exemplos `ai-worker`, `product-meeting` e `aws-conversations` | **Verde**: 59 no conjunto | rodados à parte, porque o reator os pulou depois da falha do módulo langchain4j |
| PoC do Stint (`PocTest`) | **Verde**: 7 | 3 jeitos: CLI, UI, API |
| Qlawkus, conector A2A de teste (fork) | **Verde**: 16 testes (12 de protocolo, 4 contra o `ApprovalService` real) e 3 de HTTP real | `C:\dev\Qlawkus-a2a`, branch local `stint-a2a-poc` |
| Testes de integração (`stint-integration-tests`, floci) | **Não rodaram**: exigem Docker, que não sobe aqui | — |
| Binário nativo (CA4 de 4.1, 4.2, 4.3, 4.10) | **Não verificado** | Docker/GraalVM |
| Nenhum provedor real, nenhuma chave real | Verde no código; a PoC usa só dados sintéticos e tokens por variável de ambiente | seção 4 |
| Wire | Não alterado pela fase | — |

Os testes de cada SDD foram escritos antes e commitados vermelhos, em commit separado do código (42 commits à frente de `phase-3c/domain-bridge`, todos locais).

## 3. A PoC (S.19), o que foi provado
Evidência em `docs/sdd/evidence/s19/` (5 prints e um README) e na seção "Rodada com HTTP real" de `docs/sdd/S.19.md`.

- **Rodada com aprovação:** `stint poc run` → conector A2A no Qlawkus (extensão real, HTTP real, porta 8091) → aprovação do dono → cadeia `send-report` → `send-email` → `report-sent` → `archive-report`, tudo `COMPLETED`. O texto mostrado ao dono era só o resumo, sem o corpo.
- **Rodada com negação:** a task terminou `failed` com "ops-claw rejected the task" (403) e a cadeia falhou.
- **Rodada com prazo estourado:** a decisão chegou depois dos 10 minutos; o Stint cancelou a task e o Qlawkus registrou `DENIED` por `a2a-cancel`.
- **Os três jeitos:** `stint poc run` (CLI), `stint ui … --poc` (UI) e `Poc.run(Poc.Scenario.load(...))` (API).
- **Limites da prova:** o botão do Telegram foi **substituído** pela rota admin real do Qlawkus; o Qlawkus completo não subiu (precisa de Postgres); o conector e o cliente A2A são ambos nossos, então a prova não valida o fio contra um servidor de terceiros.

## 4. Gates não técnicos e pendências da PoC (bloqueiam dado real, não o merge do código)
| Item | Estado |
|---|---|
| Regras do §6 da S.19 (só este PoC pode ter token de bot, chave de serviço local e chave do Claude Code; só em variável de ambiente ou cofre) | **Aprovado pelo Kayan**; nada de segredo entrou no repositório |
| Rodada com **Telegram real** | **Pendente**: falta o nome da variável do token (nunca o token), o chat id do dono e se o bot já existe |
| `/run` determinístico (RF1) | **Não feito** |
| Agentes reais (Claude Code, Qwen4, LFM3), traces (RF10), varredura de segredos (CA8), regressão do sandbox (CA10), isolamento em container (RF9) | **Não feitos** |
| O conector no fork é um pacote em `client/runtime`, **não** a extensão `qlawkus-a2a` que a SDD previa | Desvio registrado em `S.19.md`; nada será enviado ao upstream |
| Sandbox (consumidor externo) | Nenhuma alteração; o gate dele é do sandbox |

## 5. Achados abertos que pedem decisão ou SDD próprio
1. **Cartão do dono no Telegram não visto.** O texto exato que o Telegram mostraria não foi capturado, só o `preview` guardado na aprovação.
2. **Artefato do conector sem `messageId`.** `{decision, requestId}` não casa com o exemplo de e-mail; o `export` do workflow grava `messageId: null`. A PoC usa `poc/workflows/send-report.yaml`, uma cópia do exemplo com `summary`.
3. **`humanPoints` não ligado a um step.** O contrato declara `{id, on, timeout, onTimeout}`, mas a ligação a um step do workflow não existe.
4. **UI sem botão de start.** É somente leitura (regra da SDD 4.4); rodar a PoC pela UI acontece na subida. Um botão mudaria essa regra e precisa de decisão.
5. **Formato do A2A não confirmado.** SDK A2A (versão, licença, imagem nativa) e suporte do `llama-server` ao `qwen4exp` seguem sem confirmação.
6. **Launchers AWS e Kubernetes não implementados** (4.6); a UI os mostra como tal.
7. **Política do OpenShell é nossa** (formato de exportação próprio), sem conferência com o OpenShell real.
8. **TLS no servidor HTTP:** nenhum; a UI só aceita `Host` de loopback e só GET.
9. **Onda 0 de ferramentas** (AGENTS.md do repositório, subagentes, skills e hooks, decisão 5 do plano): **nunca tratada**.
10. **"A UI deu erro":** relato de 21/12 que não consegui reproduzir; aguarda o texto do erro.
11. Itens herdados das Fases 3a, 3b e 3c que seguem abertos (ver `phase-3a-gate.md` e `phase-3c-gate.md`): parecer do DPO e do jurídico, execução manual na AWS real, IP.

## 6. Efeitos colaterais fora do repositório (para você saber)
- **Fork do Qlawkus:** `C:\dev\Qlawkus` recebeu `git fetch` e um worktree novo, `C:\dev\Qlawkus-a2a`, com a branch local `stint-a2a-poc` (commits `6199d254`, `de3612dd` e `91980906`). A árvore de trabalho do seu clone não foi tocada; as 76 modificações suas seguem como estavam.
- **Downloads com a sua permissão:** cerca de 114 MB de dependências do Qlawkus e cerca de 10 MB do Quarkus 4.0.1 no `~/.m2`. Removi as pastas `0.11.2-SNAPSHOT` do Qlawkus; os artefatos do Quarkus 4.0.1 ficaram.
- **Nenhum processo meu segue rodando.**

## 7. Estado da branch
- 42 commits à frente de `phase-3c/domain-bridge`, mais o commit deste relatório; **nada enviado**. Push, PR e merge só com pedido explícito. O `README.md` modificado na árvore é seu e não foi tocado.

## 8. Itens para o texto do PR
- Resumo por SDD (tabela 1) e números do build (tabela 2, com as 9 falhas pré-existentes em destaque).
- A PoC (seção 3) com a ressalva obrigatória: **cartão do Telegram mockado; fio A2A não contrastado com servidor de terceiros; nenhum agente real executado**.
- Pendências da seção 4 e achados da seção 5; o aviso **"nenhum dado real antes do parecer do DPO e do jurídico"** herdado da Fase 3c.
- Prints em `docs/sdd/evidence/s19/`.
