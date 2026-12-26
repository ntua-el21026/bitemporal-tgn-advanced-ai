"""Retrospective checks for the author's N02 production schemas.

The accepted portable receipts describe historical observations. We independently
check their consistency here without importing a model or loading a checkpoint.
"""

import hashlib
import json
import math
import re
from dataclasses import dataclass

from .design import require


def digest(record: object) -> str:
    """Canonical identity of an N02 record, independent of its file encoding."""
    data = json.dumps(
        record, sort_keys=True, ensure_ascii=False, separators=(",", ":"), allow_nan=False
    )
    return hashlib.sha256(data.encode("utf-8")).hexdigest()


def pins(*values):
    require(all(re.fullmatch(r"[a-f0-9]{64}", v) for v in values), "malformed identity")


def fields(row: dict, **expected):
    for name, value in expected.items():
        require(type(row[name]) is type(value) and row[name] == value, f"mismatch in {name}")


def result(row: dict, schema: str, **expected):
    fields(
        row,
        schema=schema,
        result_id=digest({k: v for k, v in row.items() if k != "result_id"}),
        **expected,
    )


def numerical_class(env: dict, device: str):
    fields(
        env,
        device=device,
        dtype="float32",
        cpu_threads=1,
        interop_threads=1,
        deterministic_algorithms=True,
        tf32_cudnn=False,
        tf32_matmul=False,
    )
    require(
        all(env[k] for k in ("torch", "numpy", "python", "torch_geometric", "torch_scatter")),
        "runtime versions",
    )
    pins(env["uv_lock_sha256"])


def support(record: dict, events: int, directions: int):
    """Validation and held-out MRR both use physical-event mass."""
    eligible = record["eligible"]
    offered = events * directions
    require(type(eligible) is int and 0 <= eligible <= offered, "eligible support")
    fields(
        record,
        queries=offered,
        no_valid_negatives=offered - eligible,
        denominator=eligible / directions,
    )
    pins(record["layouts_sha256"], record["scored_rows_sha256"])
    total, value = record["weighted_sum"], record["mrr"]
    if eligible:
        require(
            type(total) in (float, int)
            and math.isfinite(total)
            and type(value) is float
            and 0 < value <= 1
            and value == total / record["denominator"],
            "weighted MRR",
        )
    else:
        require(value is None and total == 0, "undefined MRR")


@dataclass(frozen=True)
class Stream:
    name: str
    data: dict
    source: dict

    @property
    def directions(self):
        return 2 if self.name == "highschool2013" else 1

    def split(self, name):
        return next(r for r in self.data["splits"] if r["split"] == name)

    def groups(self, name):
        return next(r["groups"] for r in self.source["tables"]["splits"] if r["split"] == name)

    @property
    def test(self):
        s = self.split("test")
        return {k: s[k] for k in ("start_tick", "end_tick", "n", "mask_sha256")}

    def check_population(self):
        require(
            self.data["extent"] == "full"
            and self.data["dataset_variant_id"] == self.name + "-pcore-full-v1",
            "variant",
        )
        require(
            sorted(r["split"] for r in self.source["tables"]["splits"])
            == ["test", "train", "validation"],
            "partition",
        )
        for actual in self.source["tables"]["splits"]:
            split = self.split(actual["split"])
            fields(
                actual,
                events=split["n"],
                start_tick=split["start_tick"],
                end_tick=split["end_tick"],
            )
        require(
            self.split("train")["end_tick"] < self.split("validation")["start_tick"]
            and self.split("validation")["end_tick"] < self.test["start_tick"],
            "chronological split",
        )
        if self.directions == 2:
            require(
                self.split("validation")["end_tick"]
                <= self.test["start_tick"] - 20 * self.data["ticks_per_second"],
                "contact boundary",
            )
        pins(self.source["warmup_sha256"])

    def check_test(self, metric, reference=None):
        n = self.test["n"]
        support(metric, n, self.directions)
        width = min(101, self.data["catalog"]["n_destinations"] - (self.directions == 2))
        fields(
            metric,
            physical_events=n,
            groups=self.groups("test"),
            candidate_scores=width * n * self.directions,
        )
        if reference is not None:
            fields(
                metric, **{k: reference[k] for k in ("layouts_sha256", "eligible", "denominator")}
            )


@dataclass(frozen=True)
class Target:
    identity: str
    entry: dict
    route: dict
    freeze: str
    stream: Stream
    s0: str
    sources: dict
    refs: dict
    sizes: dict

    def check_recipe(self, pop):
        d, key = self.stream.data, self.identity
        phase = self.route["phase_devices"]
        binding = {"target": key, "plan_sha256": self.freeze, "device": phase["training"]}
        fields(
            pop,
            **binding,
            entry=self.entry,
            bindings=binding,
            validation_device=phase["validation"],
        )
        fields(self.route, data_binding=digest(d), extent="full", dataset=self.stream.name)
        fields(self.entry, route_contract=digest(self.route))
        require(digest(self.entry) == key, "frozen target")
        config = {
            k: pop[k] for k in ("operator", "schedule", "entry", "bindings", "validation_device")
        }
        f, split, op = pop["features"], pop["split"], pop["operator"]
        transform = digest({k: v for k, v in f.items() if k != "transform_id"})
        fields(
            pop["context"],
            configuration=digest(config),
            environment=digest(pop["runtime"]),
            features=transform,
            source=self.sources["training"],
            split=digest(split),
        )
        numerical_class(pop["runtime"], phase["training"])
        fields(op, **self.route["model_configuration"], ticks_per_second=d["ticks_per_second"])
        policy = self.route["feature_policy"]
        fields(
            f,
            transform_id=transform,
            variant=d["dataset_variant_id"],
            database_sha256=d["processed_sha256"],
            model=self.route["model"],
            transform=policy["transform"],
            output_width=policy["output_width"],
            source_width=policy["input_width"],
            release_at="observation only",
            processed_id=split["processed_id"],
        )
        tr, va = self.stream.split("train"), self.stream.split("validation")
        fields(
            split,
            variant=d["dataset_variant_id"],
            catalog_sha256=d["catalog_sha256"],
            database_sha256=d["processed_sha256"],
            train_mask=tr["mask_sha256"],
            validation_mask=va["mask_sha256"],
            warmup_events=tr["n"],
            validation_events=va["n"],
            warmup_groups=self.stream.groups("train"),
            validation_groups=self.stream.groups("validation"),
            orientations_per_validation_event=self.stream.directions,
        )
        fit = f["fit_event_ids"]
        if self.entry["route"] == "M0/wikipedia":
            cal = self.route["calibration"]
            fields(
                f,
                fit_partition="train",
                fit_input_sha256=cal["events_sha256"],
                fit_event_ids=cal["ordered_ids"],
                transform_id=self.route["transform_id"],
            )
            fields(
                cal,
                partition=f["fit_partition"],
                group_count=split["calibration_groups"],
                parent_mask=tr["mask_sha256"],
                event_count=len(fit),
            )
            fields(split, optimization_events=self.route["optimization_events_per_epoch"])
            require(
                fit
                and len(set(fit)) == len(fit)
                and f["parameters"]
                and split["calibration_groups"] > 0,
                "training PCA",
            )
            pins(f["fit_input_sha256"])
        else:
            require(
                not fit and f["fit_partition"] is None and split["calibration_groups"] == 0,
                "unexpected fitted features",
            )
        if self.route["model"] == "M2":
            fields(op["scaler"], provenance="bounded chronological training only")
            pins(op["scaler"]["fit_input_sha256"])
        fields(
            split,
            optimization_groups=split["warmup_groups"] - split["calibration_groups"],
            optimization_events=tr["n"] - len(fit),
        )
        sched = pop["schedule"]
        fields(
            sched,
            seed=self.entry["training_seed"],
            optimizer="Adam",
            groups_per_step=4,
            epoch_ceiling=10,
            dtype="float32",
            validation_chunk_size=32,
            train_groups=split["optimization_groups"],
            validation_groups=split["validation_groups"],
            search_budget=1,
        )
        fields(
            sched["early_stopping"],
            patience_epochs=1,
            mode="maximize",
            tie_break="earliest completed optimizer step",
        )

    def selection(self, docs):
        pop, train, chosen = docs["population"], docs["training"], docs["selection"]
        self.check_recipe(pop)
        refs = self.refs["training"]
        result(
            train,
            "n02-11-trained-target-v2",
            target=self.identity,
            plan_sha256=self.freeze,
            status="passed",
            device=pop["device"],
            population_sha256=refs["population"],
            context=pop["context"],
            split=pop["split"],
            selection_candidate_sha256=refs["selection_candidate"],
        )
        omitted = {
            "schema",
            "status",
            "result_id",
            "assessment_process",
            "selection_candidate_sha256",
            "selected_replay",
        }
        require(
            docs["selection_candidate"] == {k: v for k, v in train.items() if k not in omitted},
            "unmatched candidate",
        )
        fields(
            chosen,
            schema="n02-portable-selection-v1",
            target=self.identity,
            plan_sha256=self.freeze,
            freeze_sha256=self.freeze,
            result_sha256=refs["training"],
            selected_file_sha256=refs["selected_weights"],
            trainer_process=train["trainer_process"],
            assessment_process=train["assessment_process"],
            population_sha256=refs["population"],
            outcome_sha256=refs["supervisor"],
            supervisor_sha256=refs["supervisor"],
        )
        require(chosen["trainer_process"] != chosen["assessment_process"], "separate assessment")
        for process in (chosen["trainer_process"], chosen["assessment_process"]):
            require(
                set(process) == {"pid", "start_ticks"}
                and all(type(v) is int and v > 0 for v in process.values()),
                "invalid process",
            )
        supervisor = docs["supervisor"]
        fields(
            supervisor,
            schema="n02-portable-role-supervision-v1",
            target=self.identity,
            plan_sha256=self.freeze,
            source_sha256=self.sources["training"],
            training=dict(train["trainer_process"], exit_code=76),
            assessment=dict(train["assessment_process"], exit_code=0),
        )
        fields(
            supervisor["targets"][self.identity], status="passed", result_sha256=refs["training"]
        )
        marker = train["selected"]
        require(docs["selected_marker"] == marker, "checkpoint marker")
        fields(
            marker,
            schema="selected-weights-v1",
            complete=True,
            context=pop["context"],
            optimizer_step=train["selected_step"],
            sha256=refs["selected_weights"],
            bytes=self.sizes[refs["selected_weights"]],
        )
        pins(marker["state_sha256"])
        return checked_epoch(train, pop["validation_device"])

    def inference(self, docs: dict, stage: str):
        """Join each receipt to the exact task, selected weights, environment and test partition."""
        env = docs[stage + "_environment"]
        phases = self.route["phase_devices"]
        device = phases["frozen"]
        require(device == phases["s0"] == phases["replay"], "frozen device")
        numerical_class(env, device)
        tr = self.refs["training"]
        result(
            docs[stage],
            {"s0": "n02-12-s0-v1", "pcore": "n02-13-pcore-v1"}[stage],
            plan_sha256=self.freeze,
            target=self.identity,
            s0_target=self.s0,
            route=self.entry["route"],
            training_seed=self.entry["training_seed"],
            training_result_sha256=tr["training"],
            training_selection_sha256=tr["selection"],
            training_source_sha256=self.sources["training"],
            source_sha256=self.sources[stage],
            weights_sha256=docs["training"]["weights_sha256"],
            selected_checkpoint_sha256=tr["selected_weights"],
            dataset_sha256=self.stream.data["processed_sha256"],
            feature_transform_id=docs["population"]["features"]["transform_id"],
            device=device,
            environment_sha256=digest(env),
            test=self.stream.test,
        )

    def warm_state(self, docs):
        self.inference(docs, "s0")
        state = docs["s0"]
        tr, va = self.stream.split("train"), self.stream.split("validation")
        order = self.stream.source["warmup_sha256"]
        fields(
            state["warmup"],
            train_mask=tr["mask_sha256"],
            validation_mask=va["mask_sha256"],
            events=tr["n"] + va["n"],
            groups=self.stream.groups("train") + self.stream.groups("validation"),
            end_tick=va["end_tick"],
            ordered_ids_sha256=order,
        )
        snap = self.refs["s0"]["snapshot"]
        fields(
            state["snapshot"],
            state_sha256=state["restored_state_sha256"],
            sha256=snap,
            bytes=self.sizes[snap],
        )
        fields(
            state["inference_manifest"],
            schema="frozen-inference-s0-v1",
            complete=True,
            mode="evaluation",
            owner="frozen-inference",
            selected_weights_sha256=state["weights_sha256"],
            feature_transform_id=state["feature_transform_id"],
            warmup_order_sha256=order,
            state_schema_id="complete-torch-frozen-state-v1",
            snapshot_sha256=snap,
            snapshot_bytes=self.sizes[snap],
        )
        witness = state["continuation"]
        n = self.stream.source["first_test_group_events"]
        require(n > 0, "empty continuation")
        fields(witness, groups=1, events=n, queries=n * self.stream.directions)
        pins(
            state["restored_state_sha256"],
            witness["post_state_sha256"],
            witness["scored_rows_sha256"],
        )

    def prediction(self, docs, reference):
        self.inference(docs, "pcore")
        pred = docs["pcore"]
        fields(
            pred,
            s0_receipt_sha256=self.refs["s0"]["s0"],
            snapshot_sha256=self.refs["s0"]["snapshot"],
            environment_sha256=docs["s0"]["environment_sha256"],
        )
        rows = self.refs["pcore"]["rows"]
        fields(pred["rows"], sha256=rows, bytes=self.sizes[rows])
        self.stream.check_test(pred["metrics"], reference)


def checked_epoch(train: dict, device: str) -> int:
    """Read the recorded step and verify its location, full denominators and stopping rule."""
    split, history = train["split"], train["validation"]
    steps = (split["optimization_groups"] + 3) // 4
    require(steps > 0 and 1 <= len(history) <= 10, "validation horizon")
    recorded, rem = divmod(train["selected_step"], steps)
    require(rem == 0 and 1 <= recorded <= len(history), "selection step")
    for number, epoch in enumerate(history, start=1):
        support(epoch, split["validation_events"], split["orientations_per_validation_event"])
        require(epoch["eligible"] > 0, "empty validation")
        fields(
            epoch,
            metric="pcore-full-validation-sampled-mrr-v1",
            device=device,
            step=number * steps,
            warmup_mask=split["train_mask"],
            validation_mask=split["validation_mask"],
            layouts_sha256=history[0]["layouts_sha256"],
            eligible=history[0]["eligible"],
            denominator=history[0]["denominator"],
        )
        pins(epoch["weights_sha256"])
    require(len(history) == min(recorded + 1, 10), "patience")
    scores = [row["mrr"] for row in history]
    require(
        all(scores[i] > scores[i - 1] for i in range(1, recorded))
        and scores[-1] <= scores[recorded - 1],
        "earliest maximum",
    )
    selected = history[recorded - 1]
    fields(
        train,
        selected_mrr=selected["mrr"],
        selected_replay=selected,
        weights_sha256=selected["weights_sha256"],
        completed_epochs=len(history),
        optimizer_steps=history[-1]["step"],
        training_events=len(history) * split["optimization_events"],
    )
    return recorded
