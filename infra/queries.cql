SELECT usage_date, daily_cost_usd, observed_daily_cost_usd, requests, requests_coverage, cost_anomaly FROM org_daily_usage_by_service WHERE org_id = 'org_0lzjjege' AND service = 'compute' AND usage_month = '2025-08' AND usage_date >= '2025-08-01' AND usage_date <= '2025-08-07';

SELECT usage_date, genai_tokens, genai_tokens_coverage, carbon_kg, carbon_coverage FROM org_daily_usage_by_service WHERE org_id = 'org_253j2d54' AND service = 'genai' AND usage_month = '2025-08' LIMIT 7;
