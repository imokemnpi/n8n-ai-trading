# n8n-ai-trading

AI-driven automated trading tools, built with n8n, Claude and Codex.

Claude and Codex trade side by side on an MT4 demo account, review their own records, and improve by checking each other's methods. This is a personal experiment, not investment advice.

## Contents

| Where | Contents |
|---|---|
| `n8n-workflows/` | The n8n workflows (data intake every 5 minutes, direction forecast every 6 hours, daily results, weekend AI meeting, error log) |
| `app/` | The program that handles trading decisions, orders, records, reviews and meetings, and the template of the results page |
| `mcp/fx_analyzer_mcp/` | Receives market data from MT4 and provides it to the AIs |
| `deployment/` | Tools to run it with Docker |
| `tests/` | Tests |

## Not included

The AI instructions, connection details, certificates, trading records and MT4 files are not included, so it does not run as is. Create and configure the n8n connections (Discord and others) yourself. Addresses have been replaced with example values.
