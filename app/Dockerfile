FROM fx-analyzer-unified:practice2
COPY workflow_account.py workflow_broker.py workflow_api.py workflow_ai_trade.py workflow_ai_view.py workflow_experience.py workflow_runs.py workflow_forecast.py workflow_moves.py workflow_daily.py workflow_gmo.py workflow_whatif.py workflow_meeting.py workflow_compare.py runner.mjs /app/
COPY FX-AiTrade.HTML /app/templates/FX-AiTrade.HTML
COPY ea_endpoints.py /usr/local/lib/python3.12/site-packages/fx_analyzer_mcp/
RUN cd /app && python -c "import workflow_api, workflow_broker, workflow_moves, workflow_daily, workflow_gmo, workflow_whatif, workflow_meeting, workflow_compare, workflow_ai_trade, workflow_ai_view, workflow_runs, fx_analyzer_mcp.ea_endpoints" && node --check /app/runner.mjs
