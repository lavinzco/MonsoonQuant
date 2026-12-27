"""python hype_report.py [events.jsonl]"""
import json
import sys
from collections import defaultdict, Counter
from hype_paper import DELAYS

groups = defaultdict(list)
health = None
for line in open(sys.argv[1] if len(sys.argv)>1 else "events.jsonl"):
    x = json.loads(line)
    if x["event"] == "health":
        health = x
    if "side" in x and "id" in x:
        groups[x["utc"][:10], x["side"]].append(x)
print("latest", health)
for key, rows in sorted(groups.items()):
    print(key, Counter(r["event"] for r in rows))
    for mode in ("maker", "taker"):
        trades = {d: {r["id"]: r for r in rows if r["event"]=="close"
                     and r["delay"]==d and r["mode"]==mode} for d in DELAYS}
        paired = set.intersection(*[set(v) for v in trades.values()])
        for d, group in trades.items():
            vals = list(group.values())
            print(mode,d,"n",len(vals),"net USD",round(sum(x["usd"] for x in vals),4),
                  "paired",len(paired),"paired mean bp",
                  round(sum(group[i]["net_bp"] for i in paired)/len(paired),3) if paired else None,
                  "late",sum("retry" in x for x in vals),Counter(x["exit_reason"] for x in vals))
