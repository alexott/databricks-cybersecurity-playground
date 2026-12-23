# Questions to threat analyst agent

My original questions

- What are the emerging threats and attacks reported in the last 4 weeks?
- How should we react to malicious powershell detected on the endpoint?
- How good is my coverage for detection of WSUS (CVE-2025-59287) vulnerability? Do we have all necessary data?
- How good is my coverage for detection of critical vulnerabilities identified in threat intel reports? Do we have all necessary data?

##  Demo questions ranked by likely "wow" payoff

### 1. Login-timeline investigation — best opener

> "A user account had a login from a new country at 03:14 last night. Show me everything that account did in the next hour and tell me whether the activity looks malicious."

- Tools: agent-lakewatch-gold-tables (authentication → account_change → user_access → process_activity → file_activity → network_activity), then   ir-playbooks for the verdict + next-step.
- Why it wows: The agent stitches a multi-table timeline that would take an analyst 15-20 minutes of pivoting in a SIEM. Live, time-bounded, and crisp.

### 2. Patch-priority list with internal exposure — vulnerability managers love this

> "Top 10 actively-exploited CVEs published this month, with our internal exposure for each. Rank by risk."

- Tools: agent-cves (ssvc_exploitation = 'active' + recent + LATERAL VIEW on affected_products), then agent-lakewatch-gold-tables.vulnerability_finding to count affected assets per CVE.
- Why it wows: Couples the new CVE space with your existing vulnerability telemetry. The output is a ranked, actionable patch list — exactly what a security leader needs from Monday morning.

  3. Phishing IR walkthrough + execute the discovery queries

> "A user just reported a phishing email at 09:47 today. Walk me through the response procedure, find any other recipients of the same message, and tell me whether anyone clicked the link."

- Tools: ir-playbooks (phishing playbook), agent-lakewatch-gold-tables (email_activity for co-recipients, http_activity for clicks).
- Why it wows: Two surface areas at once — guided procedure narrative AND the discovery queries an analyst would normally run separately. Pairs perfectly with your "malicious PowerShell" question to show the agent across both directions of IR.

  4. TTP-to-detection-coverage from a fresh report

> "A new threat actor campaign targeting financial services was reported recently. Extract their TTPs and tell me which we can already detect with our telemetry, which we can't, and what data we'd need to add."

- Tools: threat-intel-reports (TI extraction), agent-lakewatch-gold-tables (telemetry validation).
- Why it wows: Detection-engineering value loop in a single turn. Extends your WSUS-coverage question to a more general "any threat actor" scenario, which scales the wow across audience industries.

  5. IoC triage with a real IP

One of "185.220.101.42", "45.83.59.219", "5.181.234.18"

> "Has IP <real recent IP from agent-threat-intelligence-analysis> been seen in our environment in the past 30 days? What threat-intel sources flagged it and when?"

- Tools: agent-threat-intelligence-analysis (IoC enrichment), agent-lakewatch-gold-tables (network_activity / dns_activity / http_activity).
- Why it wows: Picks the IP live from the IoC feed and checks our environment in seconds — would normally require switching between three different consoles. Pick the IP just before the demo so it's concrete and current.

  6. Insider-threat / data-exfil hunt

> "Find users with more than 70% outbound email volume in the last 14 days. For the top 3, give me their authentication anomaly indicators and any unusual file activity over the same period."

- Tools: agent-lakewatch-gold-tables only (email_activity + authentication + file_activity).
- Why it wows: Single Genie room, three tables joined behind the scenes. Shows the depth of the gold-tables space — useful when the audience asks "but can it do something across many tables?"

## A few demo-mechanics tips

- Pre-pick a real IP for #5 (right before the demo) — concrete numbers make it sing.
- For #2 and #4, the "recommendation" payoff is what lands. If you can ask a follow-up like "give me the SQL to run as a scheduled detection" you get a second wow moment.
- #1 and #3 work as a pair — one inbound investigation (login), one inbound report (phishing). Together they cover both directions of an SOC's
day.
- Mix one of #1/#3 with #2 or #4 to demonstrate the agent across SOC operations + vuln management — broader audience appeal.

## Recommended demo flow

Pair them up to tell a 3-act story:

Act 1: "We have a problem" (detection / investigation)
- Demo #1 (suspicious login timeline) — "A user account had a login from a new country at 03:14..."
- or your existing question 2 (malicious PowerShell response)

Act 2: "We have intelligence" (external + internal correlation)
- Demo #3 (phishing IR walkthrough + discovery) — combines playbook + email_activity + http_activity
- Demo #4 (TTP-to-detection-coverage) — extends your existing coverage-gap pattern to any threat actor

Act 3: "We have a plan" (action / prioritization)
- Demo #2 (top actively-exploited CVEs + internal exposure) — ranked patch list
- or your existing question 4 (CVE coverage)

The audience walks away with the impression that the agent crosses the same five SOC surfaces (investigation, IR procedure, vuln management, detection engineering, threat-intel synthesis) in one consistent interface.
