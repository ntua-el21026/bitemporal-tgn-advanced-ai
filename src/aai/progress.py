"""Reconcile signed N03 attempts with durable per-request results."""

from collections import defaultdict

from .design import require


def attempts(journal, unit):
    """Separate abandoned attempts from a committed answer awaiting acknowledgment."""
    by_child = defaultdict(dict)
    for row in journal.attempts(unit):
        child, token, stage = row["child"], row["attempt"], row["stage"]
        history = by_child[child]
        require(
            row["key"] == unit.key
            and (
                (stage == "started" and token not in history)
                or (
                    stage in ("closed", "failed", "interrupted")
                    and token in history
                    and history[token]["stage"] == "started"
                )
            ),
            "invalid attempt history",
        )
        history[token] = row
    return by_child


def claims(history, files):
    """Match closed work exactly. A process may disappear just after a commit."""
    committed = {}
    for token, row in history.items():
        require(row["stage"] != "failed", "failed attempt requires disposition")
        for group in row["committed"]:
            require(
                group in files and group not in committed, "missing or duplicate commit"
            )
            committed[group] = token

    def check(group, token):
        require(
            token in history
            and committed.get(group, token) == token
            and (
                group in committed
                or history[token]["stage"] in ("started", "interrupted")
            ),
            "unknown producing attempt",
        )

    return check


def guard(journal, unit, ids):
    """Enforce the same failure and prefix rules on direct execution under the writer lock."""
    history = attempts(journal, unit)
    if unit.family == "isolated":
        return {
            g: claims(history[g], {g} if journal.path(unit, g).exists() else set())
            for g in ids
        }
    paths = list(journal.folder(unit).glob("*.group"))
    prefix = ids[: len(paths)]
    require(
        set(history) <= {None}
        and set(paths) == {journal.path(unit, i) for i in prefix},
        "gap in committed prefix",
    )
    check = claims(history[None], set(prefix))
    return dict.fromkeys(prefix, check)
