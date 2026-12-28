%sql
CREATE OR REPLACE TABLE workspace.support_pulse.gold_ticket_ai AS
SELECT
  ticket_id,
  channel,
  priority,
  event_ts,
  body_redacted,
  ai_classify(
    body_redacted,
    '{"auth_sso": "Login, SSO, tokens", "billing": "Invoices, seats, charges", "product_bug": "Errors, timeouts, exports"}',
    MAP('version', '2.1', 'enableConfidenceScores', 'true')
  ) AS classification,
  ai_query(
    'databricks-meta-llama-3-3-70b-instruct',
    CONCAT(
      'Draft a 2-sentence support reply referencing ticket ', ticket_id,
      '. Do not invent policies or URLs. Issue: ', body_redacted
    )
  ) AS draft_reply
FROM workspace.support_pulse.silver_tickets;
