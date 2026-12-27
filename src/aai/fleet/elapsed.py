"""Elapsed-time accounting at the original target and at final closure."""

import json
from time import time_ns

from ..design import require


def observe(db, clock, now, *, final=False):
    """Count only generations closed by the reporting boundary, including after downtime."""
    target = clock["deadline_ns"]
    if "continuation" not in clock or (now < target and not final):
        return
    event = "elapsed final" if final else "elapsed milestone"
    if db.execute("select 1 from events where event=?", (event,)).fetchone():
        return
    through = now if final else target
    require(now >= through >= clock["start_ns"], "observation before start")
    counts = dict(
        db.execute(
            """select case when ended is null or ended>? then 'open' else status end,count(*)
           from attempts where started<=? group by 1""",
            (through, through),
        )
    )
    accepted = {
        k
        for (k,) in db.execute(
            "select distinct id from attempts where ended<=? and status='accepted'",
            (through,),
        )
    }
    tasks = {k for (k,) in db.execute("select id from tasks")}
    detail = {
        "run": clock["run"],
        "start_ns": clock["start_ns"],
        "through_ns": through,
        "observed_ns": now,
        "elapsed_ns": through - clock["start_ns"],
        "overrun_ns": max(0, now - target),
        "dispositions": counts,
        "accepted": len(accepted),
        "unfinished": sorted(tasks - accepted),
    }
    db.execute(
        "insert into events(at,event,detail) values(?,?,?)",
        (time_ns(), event, json.dumps(detail, sort_keys=True)),
    )
