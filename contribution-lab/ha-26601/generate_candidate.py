"""Extract the exact candidate code from the checked-out fork and build release patch."""
import ast
from pathlib import Path

root = Path(__file__).resolve().parents[2]
source = (root / "airflow-core/src/airflow/executors/base_executor.py").read_text()
tree = ast.parse(source)
cls = next(n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == "BaseExecutor")
prop = next(n for n in cls.body if isinstance(n, ast.FunctionDef) and n.name == "_statsd_scheduler_id")
emit = next(n for n in cls.body if isinstance(n, ast.FunctionDef) and n.name == "_emit_metrics")
addition = emit.body[-1]
assert isinstance(addition, ast.If) and "_statsd_scheduler_id" in ast.unparse(addition)
lines = source.splitlines(keepends=True)
helper = "".join(lines[prop.decorator_list[0].lineno-1:prop.end_lineno]) + "\n\n"
extra = "".join(lines[addition.lineno-1:addition.end_lineno]) + "\n\n"
config = (root / "airflow-core/src/airflow/config_templates/config.yml").read_text()
start = config.index("    statsd_scheduler_id:\n")
end = config.index("    stat_name_handler:\n", start)
cfg = config[start:end]
script = """from pathlib import Path
import airflow
root = Path(airflow.__file__).parent
p = root / 'executors/base_executor.py'
s = p.read_text()
a = '    def _emit_metrics(self, open_slots, num_running_tasks, num_queued_tasks):'
b = '    def trigger_workloads(self, open_slots: int) -> None:'
assert s.count(a) == 1 and s.count(b) == 1 and '_statsd_scheduler_id' not in s
s = s.replace('import logging\\n','import logging\\nimport re\\n',1)
s = s.replace(a, HELPER+a,1).replace(b, EXTRA+b,1)
compile(s,str(p),'exec')
p.write_text(s)
cfg = root / 'config_templates/config.yml'
s = cfg.read_text()
assert s.count('    stat_name_handler:\\n') == 1
cfg.write_text(s.replace('    stat_name_handler:\\n', CFG+'    stat_name_handler:\\n',1))
"""
Path(__file__).with_name("candidate-install.py").write_text(
    f"HELPER = {helper!r}\nEXTRA = {extra!r}\nCFG = {cfg!r}\n" + script
)
