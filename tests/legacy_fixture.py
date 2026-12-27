"""Generate a small physical predecessor in the selected isolated v1 interpreter."""

import json
import os
import subprocess
import sys
from pathlib import Path

from aai.fleet import legacy


def generate(source, root):
    root.mkdir(mode=0o700)
    env = {
        k: v
        for k, v in os.environ.items()
        if not k.startswith(("PYTHON", "AAI_SCAN_")) or k == "PYTHONHASHSEED"
    }
    capture = """
import sys
from pathlib import Path
src, root = map(Path, sys.argv[1:])
sys.path.insert(0,str(src/"src"))
__package__="aai.fleet"
"""
    operation = """
from aai.admission import generated
from aai.worker import Worker
from aai.fleet import budget, graph
from aai.plan import Unit
from aai.journal import Journal
import json

study=read_design()
j=Journal(root,"development",create=True)
manifest={}
jobs=graph.compile_plan(True)
for ds, model in (("collegemsg","M1"), ("mooc","M1"), ("mooc","M2")):
    case=generated(model,ds)
    reader=Worker(study,case,j)
    if ds=="collegemsg":
        units=[reader.units[k] for k,t in jobs.items() if t["family"] in ("original","controls")]
    else:
        units=[Unit(ds,model,27611,None,"no_delay","controls")]
    cache={}
    for unit in units:
        if ds=="mooc":
            save=j.save
            def interrupted(*a,**kw):
                save(*a,**kw)
                raise KeyboardInterrupt
            j.save=interrupted
            try:
                reader.execute(unit)
            except KeyboardInterrupt:
                pass
            finally:
                j.save=save
        else:
            reader.execute(unit)
        expected={i:j.load(unit,i)[2] for i in reader.frame(unit).positions if j.path(unit,i).exists()}
        manifest[unit.key]=export(reader,unit,expected,cache,witness=(ds=="mooc"))
print(json.dumps(dict(code=budget.code(),producer=budget.producer(),units=manifest)))
"""
    result = subprocess.run(
        [sys.executable, "-sPB", "-", source, root],
        env=env,
        cwd=source,
        input=(capture + Path(legacy.__file__).read_text() + operation).encode(),
        stdout=subprocess.PIPE,
        timeout=90,
        check=True,
    )
    data = json.loads(result.stdout)
    data["source"] = legacy.source_pin(source)
    return data
