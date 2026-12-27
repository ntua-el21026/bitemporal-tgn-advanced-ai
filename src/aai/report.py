"""Portable display helpers and fresh-kernel reporting. No predictor imports."""

import argparse
import csv
import io
import os
import sys
from html import escape
from pathlib import Path
from tempfile import NamedTemporaryFile, TemporaryDirectory

from .design import require


def read_table(folder, name, fields, key):
    """Refuse a malformed table. Let an absent exhibit leave the others usable."""
    path = folder / f"{name}.csv"
    if not path.exists():
        note(
            f"{name}.csv unavailable. No observations from this table can be displayed."
        )
        return []
    with path.open(encoding="utf-8", newline="") as stream:
        reader = csv.DictReader(stream, strict=True)
        header = reader.fieldnames or []
        require(
            len(set(header)) == len(header) and set(fields.split()) <= set(header),
            f"{name} schema",
        )
        rows = list(reader)
    require(all(None not in row and None not in row.values() for row in rows), name)
    if not rows:
        note(f"{name}.csv contains no observations. This comparison is unavailable.")
    ids = [tuple(row[k] for k in key.split()) for row in rows]
    require(len(set(ids)) == len(ids), f"duplicate {name} rows")
    return rows


def note(text):
    from IPython.display import Markdown, display

    display(Markdown(text))


def execution_note():
    note(
        "**Single-operator study.** One investigator oversees execution and custody. "
        "A rule-based service checks primary assignments. The computational checks "
        "provide no external attestation of storage isolation."
    )


def table(headers, rows, caption=None):
    """Compact, escaped HTML with explicit headings and no implicit truncation."""
    from IPython.display import HTML, display

    rows = list(rows)
    if not rows:
        return
    head = "".join(f'<th scope="col">{escape(h)}</th>' for h in headers)
    lines = []
    for row in rows:
        require(len(row) == len(headers), "table width")
        cells = "".join(f"<td>{escape(str(x))}</td>" for x in row)
        lines.append("<tr>" + cells + "</tr>")
    label = f"<caption>{escape(caption)}</caption>" if caption else ""
    display(
        HTML(
            '<table style="font-size:13px;font-variant-numeric:tabular-nums">'
            f"{label}<thead><tr>{head}</tr></thead><tbody>{''.join(lines)}</tbody></table>"
        )
    )


def exhibit(fig, folder, name, description):
    """Export a stable vector file and embed a self-contained review image."""
    from IPython.display import Image, display
    from matplotlib import rc_context

    data = io.BytesIO()
    with rc_context({"svg.hashsalt": "AAI-A-1.0", "svg.fonttype": "none"}):
        fig.savefig(
            data,
            format="svg",
            bbox_inches="tight",
            metadata={"Date": None, "Title": name, "Description": description},
        )
    path = folder / (name + ".svg")
    # Matplotlib leaves a space before newlines inside multiline path data.
    svg = data.getvalue().replace(b" \n", b"\n")
    if not path.exists() or path.read_bytes() != svg:
        with NamedTemporaryFile(dir=folder, delete=False) as tmp:
            tmp.write(svg)
        Path(tmp.name).replace(path)
    raster = io.BytesIO()
    fig.savefig(raster, format="png", dpi=155, bbox_inches="tight")
    display(Image(data=raster.getvalue(), width=880, alt=description))


def withdraw(folder, name):
    """Replace only a previous generated export if the supporting table disappears."""
    path = folder / (name + ".svg")
    if path.is_file() and f"<dc:title>{name}</dc:title>" in path.read_text():
        with NamedTemporaryFile(mode="w", dir=folder, delete=False) as tmp:
            tmp.write(
                '<svg xmlns="http://www.w3.org/2000/svg" width="520" height="48">'
                f'<text x="10" y="30">{name} unavailable. Supporting evidence missing.</text></svg>\n'
            )
        Path(tmp.name).replace(path)


def execute():
    import nbformat
    from nbclient import NotebookClient
    from traitlets.config import Config

    parser = argparse.ArgumentParser(
        description="Execute course reports from the repository root"
    )
    parser.add_argument("--review", type=Path, required=True)
    parser.add_argument("--only", choices=["01", "02", "03", "04"])
    args = parser.parse_args()
    folder = args.review.resolve()
    if folder.is_relative_to(Path.cwd().resolve()):
        parser.error("Use a controlled review directory outside the checkout")
    os.umask(0o077)
    folder.mkdir(mode=0o700, parents=True, exist_ok=True)
    # The stock python3 kernelspec resolves python on PATH.
    os.environ["PATH"] = (
        str(Path(sys.executable).parent) + os.pathsep + os.environ["PATH"]
    )
    for stem in (
        "01_data_and_oracle",
        "02_models_and_validation",
        "03_failure_modes",
        "04_recovery_and_synthesis",
    ):
        if args.only and not stem.startswith(args.only):
            continue
        nb = nbformat.read(Path("notebooks") / (stem + ".ipynb"), as_version=4)
        nbformat.validate(nb)
        require(
            all(
                c.execution_count is None and not c.outputs
                for c in nb.cells
                if c.cell_type == "code"
            ),
            stem,
        )
        with TemporaryDirectory() as runtime:
            config = Config()
            if os.name == "posix":
                config.KernelManager.transport = "ipc"
                config.KernelManager.ip = str(Path(runtime) / "kernel")
            client = NotebookClient(
                nb,
                kernel_name="python3",
                timeout=120,
                record_timing=False,
                config=config,
            )
            client.execute(cwd=str(Path.cwd()))
        nbformat.validate(nb)
        with NamedTemporaryFile(
            mode="w", encoding="utf-8", dir=folder, delete=False
        ) as tmp:
            nbformat.write(nb, tmp)
        Path(tmp.name).replace(folder / (stem + "_report.ipynb"))
        print(stem, "executed and validated")


if __name__ == "__main__":
    execute()
