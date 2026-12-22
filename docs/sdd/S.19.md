# SDD S.19 — PoC da Fase 4: parte do Stint

Status: em implementação, **só a parte que vive no repositório do Stint**. A PoC em si (Telegram, fork do Qlawkus, Claude Code, Qwen4/LFM3, rodada real) depende de aprovações do §6 do SDD, de um download (fork do Qlawkus) e de um bot de teste, e não foi iniciada.

## O que existe

- **Pontos humanos no contrato (RF3, CA4).** Qualquer participante pode declarar `humanPoints: [{id, on, timeout, onTimeout}]`, com `on` em `plan | delivery | uncertainty | consultant`, `timeout` em duração ISO-8601 (por exemplo `PT30M`) e `onTimeout` em `deny | escalate | abort`. O parse falha fechado em forma inválida (`on` desconhecido, duração inválida ou zero, saída desconhecida, id repetido, chave desconhecida). Entra no `contentHash`.
- **`contract verify`:** `human-point-without-timeout` e `human-point-without-exit` (erro). Um ponto sem os dois fica recusado, com exit 1.
- **`contract diff`:** pede revisão se um ponto some ou se a espera cresce; encurtar não pede.
- **Revisão que expira (CA2, lado do Stint).** O `ResidentHandler` esperava a resposta de `input-required` sem olhar o prazo (defeito achado pelo teste). Agora a espera para no prazo da instância, cancela a task remota e devolve timeout; o cancelamento da instância também a interrompe. Teste: nunca reenvia a mensagem. Teste: task `failed` remota (o `NEEDS_REVIEW` do Qlawkus) vira erro, sem reexecução.
- **CA6 (limite de chamadas ao consultor):** já coberto pelo `EscalationGate` (SDD 4.9, `maxCalls`).

## Testes

`HumanPointsContractTest` 4 (CLI total 130); `ResidentHandlerTest` +2 (a2a total 34).

## O que não foi feito (depende de fora do repositório)

Conector `qlawkus-a2a` e cartões no Telegram (RF2, RF4), início determinístico por `/run` (RF1), pipeline de agentes com Claude Code, Qwen4 e LFM3 (RF6, RF7), traces (RF10), varredura de segredos (CA8), regressão do sandbox (CA10) e a rodada real. O contrato ainda não amarra um ponto humano a um step do workflow: hoje ele é declarado no participante, e quem o executa é o handler residente com o prazo da instância.
