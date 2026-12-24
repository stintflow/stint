# Evidências da PoC (SDD S.19), 22/12/2026

Prints tirados com o Chrome em modo headless (script em CDP), contra a UI do Stint (`stint ui … --poc`) e o Qlawkus subido por `A2aHttpLiveTest` na porta 8091. O cartão do Telegram é **mockado**: a decisão do dono foi tomada pela rota admin real do Qlawkus (`POST /api/admin/approvals/{id}/approve|deny`).

| Arquivo | O que mostra |
|---|---|
| `01-ui-mapa.png` | Mapa da UI com o contrato da PoC. |
| `02-ui-participante-ops-claw.png` | O residente A2A `ops-claw` (card, skill, teto de sensibilidade, human point). |
| `03-ui-simulacao-cadeia-completa.png` | A cadeia real: `send-report` → `send-email` (tag "residente A2A", `COMPLETED`) → fato `report-sent` → `archive-report` → `archive-record`. |
| `04-qlawkus-aprovacoes.png` | As aprovações do Qlawkus (`owner-action:stint-review`): duas `EXECUTED` (aprovadas), uma `DENIED` pelo dono e uma `DENIED` por `a2a-cancel`, que é o Stint cancelando a task quando o prazo de 10 minutos estourou (a rodada em que a decisão chegou tarde demais). O `preview` traz só o resumo, nunca o corpo da mensagem. |
| `05-qlawkus-agent-card.png` | O Agent Card servido por HTTP real (`/.well-known/agent-card.json`). |

O que os prints **não** provam: Telegram real, container, e um servidor A2A de terceiros (o conector e o cliente são ambos nossos).
