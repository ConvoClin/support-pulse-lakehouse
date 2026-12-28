import json, random
from datetime import datetime, timedelta

rng = random.Random(42)
base_time = datetime(2026, 12, 1, 9, 0, 0)

samples = [
    ("TCK-101", "email", "high", "Cannot login after SSO reset. Contact alex.smith@example.com or 555-019-2834."),
    ("TCK-102", "chat", "medium", "Invoice #8841 shows double charge for seat license."),
    ("TCK-103", "web", "low", "Export CSV times out when filtering last 90 days."),
    ("TCK-104", "email", "high", "Webhook 500 errors started after token rotation. Call 555-234-8899."),
    ("TCK-105", "chat", "medium", "Need to add two analysts to billing group."),
]

rows = []
for i in range(200):
    tid, channel, prio, body = samples[i % len(samples)]
    ts = (base_time + timedelta(minutes=i * 7)).isoformat()
    if i % 25 == 0:
        # Duplicate with newer timestamp and updated text
        ts = (base_time + timedelta(days=2, minutes=i)).isoformat()
        body = body + " (Updated: still reproducing.)"
    if i % 40 == 0:
        body = "   "  # Quarantined: empty body
    if i % 55 == 0:
        ts = "not-a-timestamp"  # Quarantined: bad timestamp
    rows.append({
        "ticket_id": f"{tid}-{i // 5}" if i % 17 != 0 else tid,
        "channel": channel,
        "priority": prio,
        "updated_at": ts,
        "body": body,
    })

out_path = "/Volumes/workspace/support_pulse/raw_tickets/batch_001.jsonl"
with open(out_path, "w", encoding="utf-8") as f:
    for r in rows:
        f.write(json.dumps(r) + "\n")

print(f"Wrote {len(rows)} records to {out_path}")
