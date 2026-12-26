"""Scientific identities and dependencies for the issued diagnostic population."""

from collections import Counter
from dataclasses import dataclass
from itertools import product

from .design import require


@dataclass(frozen=True)
class Unit:
    dataset: str
    model: str
    training_seed: int
    arrival_seed: int | None
    regime: str
    family: str
    variant: str = ""
    parents: tuple[str, ...] = ()

    @property
    def member(self):
        return f"{self.dataset}/{self.model}/{self.training_seed}"

    @property
    def assignment(self):
        return f"{self.dataset}:{self.regime}:{self.arrival_seed or '-'}:{self.variant or '-'}"

    @property
    def key(self):
        return f"{self.member}:{self.family}:{self.regime}:{self.arrival_seed or '-'}:{self.variant or '-'}"

    @property
    def schedule(self):
        return self.family if self.family in ("isolated", "dense") else "original"


def _units(study):
    d = study.spec["diagnosis"]
    ext = d["extension"]
    for ds, model, seed in study.roster("diagnosis"):
        member = ds, model, seed
        controls = [
            Unit(*member, None if c == "no_delay" else d["tie_seed"], c, "controls")
            for c in d["baseline_controls"]
        ]
        yield from controls
        base = [
            Unit(*member, a, r, "original", parents=tuple(u.key for u in controls))
            for r, a in product(d["regimes"], d["arrival_seeds"])
        ]
        yield from base
        if member[:2] == (ext["dataset"], ext["model"]):
            for u in controls + base:
                for family in ("isolated", "dense"):
                    yield Unit(
                        *member, u.arrival_seed, u.regime, family, parents=(u.key,)
                    )
        special = d["special_cases"]
        if seed != special["training_seed"]:
            continue
        for name in ("one_factor", "intervention", "catalog"):
            s = special[name]
            if model in s["models"] and ds in s["datasets"]:
                a = special["arrival_seed"]
                anchor = next(
                    u for u in base if (u.arrival_seed, u.regime) == (a, s["regime"])
                )
                for variant in s.get("variants", [""]):
                    yield Unit(*member, a, anchor.regime, name, variant, (anchor.key,))


def plan(study):
    units = list(_units(study))
    index = {u.key: u for u in units}
    d = study.spec["diagnosis"]
    require(
        len(index) == len(units) == d["planning_rows"]
        and all(k in index for u in units for k in u.parents),
        "incomplete unit graph",
    )
    primary = [u for u in units if u.family == "original"]
    require(
        len({u.assignment for u in primary}) == d["unique_primary_mappings"]
        and set(Counter((u.dataset, u.model, u.regime) for u in primary).values())
        == {25}
        and sum(study.spec["streams"][u.dataset]["offered_queries"] for u in primary)
        == d["primary_offered_queries"],
        "primary support",
    )
    return index


def positions(study, unit, development=False):
    if development:
        original, union = (0, 12, 20), tuple(range(24))
    else:
        original = tuple(
            r["group_index"] for r in study.primary if r["dataset"] == unit.dataset
        )
        union = tuple(r["group_index"] for r in study.extension)
    if unit.family == "isolated":
        return tuple(i for i in union if i not in original)
    if unit.family == "dense":
        return union
    if unit.family == "catalog":
        return original[0], original[-1]
    return original


def ready(
    study,
    members,
    verified,
    finished_children,
    batch=8,
    *,
    development=False,
    withheld=(),
    selected=None,
):
    """Emit candidates for dispatch. Actual consumption authenticates parents again."""
    require(type(batch) is int and batch > 0, "batch size")
    units = plan(study)

    # First unlock the longest histories, then independent child batches.
    def priority(u):
        s = study.spec["streams"][u.dataset]
        return (
            -s["through_event"] * s["original_groups"],
            u.family != "controls",
            u.key,
        )

    for u in sorted(units.values(), key=priority):
        if (
            u.member not in members
            or u.key in verified
            or u.key in withheld
            or (selected is not None and u.key not in selected)
            or not set(u.parents) <= verified
        ):
            continue
        # Continuous requests retain a single owner and offer only their missing
        # suffix. An unavailable isolated request blocks just its own position.
        groups = [
            i
            for i in positions(study, u, development)
            if (u.key, i) not in finished_children and (u.key, i) not in withheld
        ]
        step = batch if u.family == "isolated" else len(groups)
        for i in range(0, len(groups), step or 1):
            yield {
                "key": u.key,
                "member": u.member,
                "assignment": u.assignment,
                "groups": groups[i : i + step],
                "estimated_requests": len(groups[i : i + step]),
            }
