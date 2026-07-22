"""
PARP pipegate.Tool and pipegate.GateTransport implementations.

Each class in this package directly owns its stage logic — there is no
separate "stage file" layer. Register them with the pipeline:

    Pipeline.from_yaml("parp/pipeline.yaml")
        .register_trigger(TriageTool())
        .register(LeadershipGate(...))
        .register(ContextTool())
        .register(PlannerTool())
        .register(CodeGenTool())
        .register(PRCreatorTool())
        .register(PARPSlackGate(...))

No ClassifierTool — triage qualifies every job before it enters Part 2.
"""
from parp.triage import TriageTool
from parp.tools.context import ContextTool
from parp.tools.plan import PlannerTool
from parp.tools.codegen import CodeGenTool
from parp.tools.create_pr import PRCreatorTool
from parp.tools.approval_gate import PARPSlackGate
from parp.tools.leadership_gate import LeadershipGate

__all__ = [
    "TriageTool",
    "ContextTool",
    "PlannerTool",
    "CodeGenTool",
    "PRCreatorTool",
    "PARPSlackGate",
    "LeadershipGate",
]
