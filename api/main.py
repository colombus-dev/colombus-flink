import asyncio
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from typing import Literal

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from pyflink.table import TableEnvironment

import api.flink_engine

# Keep all flink tasks on one thread to prevent planner state crashes.
flink_executor: ThreadPoolExecutor | None = None
t_env: TableEnvironment | None = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global flink_executor, t_env
    flink_executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="flink")
    loop = asyncio.get_running_loop()
    t_env = await loop.run_in_executor(
        flink_executor, api.flink_engine.create_table_env
    )
    yield
    flink_executor.shutdown(wait=False)
    flink_executor = None
    t_env = None


app = FastAPI(lifespan=lifespan)


class PatternMetaCharacters(BaseModel):
    startsWith: bool
    endsWith: bool
    negate: bool


class PatternMetaInstruction(BaseModel):
    algoFamily: str | None = None
    algoName: str | None = None
    library: str | None = None
    function: str | None = None


class PatternGroup(BaseModel):
    name: str
    steps: list[str]
    multiplicity: Literal["*", "+", "1"]
    metaCharacters: PatternMetaCharacters
    metaInstructions: list[PatternMetaInstruction] | None = None


class ExecuteRequest(BaseModel):
    project_id: str
    pattern: list[PatternGroup]


def meta_instruction_condition(var: str, mi: PatternMetaInstruction) -> str:
    checks = [
        f"ARRAY_CONTAINS({var}.`{field.lower()}`, {api.flink_engine.sql_literal(value)})"
        for field, value in mi.model_dump(exclude_none=True).items()
    ]
    return " AND ".join(checks)


def clause_from_groups(groups: list[PatternGroup]) -> tuple[str, list[str]]:
    if not groups:
        raise ValueError("pattern must have at least one group")

    var_names = [f"G{i}" for i in range(len(groups))]
    pattern_tokens = []
    define_lines = []

    for i, (var, group) in enumerate(zip(var_names, groups)):
        if group.metaCharacters.startsWith and i != 0:
            raise ValueError("startsWith is only valid on the first group")
        if group.metaCharacters.endsWith and i != len(groups) - 1:
            raise ValueError("endsWith is only valid on the last group")
        if (
            group.metaCharacters.startsWith or group.metaCharacters.endsWith
        ) and group.multiplicity == "*":
            raise ValueError(
                "startsWith/endsWith cannot be combined with multiplicity '*'"
            )

        suffix = "" if group.multiplicity == "1" else group.multiplicity
        if not group.steps and suffix:
            suffix += "?"
        pattern_tokens.append(f"{var}{suffix}")

        if not group.steps:
            condition = "TRUE"
        else:
            condition = " OR ".join(
                f"{var}.name = {api.flink_engine.sql_literal(step)}"
                for step in group.steps
            )
            if group.metaCharacters.negate:
                condition = f"NOT ({condition})"

        extra_conditions = []
        if group.multiplicity == "1":
            extra_conditions = [
                meta_instruction_condition(var, mi)
                for mi in (
                    group.metaInstructions if group.metaInstructions is not None else []
                )
                if mi.model_dump(exclude_none=True)
            ]
        if group.metaCharacters.startsWith:
            extra_conditions.append(f"{var}.`position` = 0")
        if group.metaCharacters.endsWith:
            extra_conditions.append(f"{var}.`position` = {var}.max_position")

        define_lines.append(
            " AND ".join([f"({condition})"] + [f"({c})" for c in extra_conditions])
        )
        define_lines[-1] = f"{var} AS {define_lines[-1]}"

    if pattern_tokens[-1][-1] in "+*":
        pattern_tokens[-1] += "?"

    pattern = " ".join(pattern_tokens)
    clause = api.flink_engine.build_clause(pattern, define_lines, var_names)
    return clause, var_names


@app.get("/health")
def health():
    return "ok"


@app.post("/execute")
async def execute(request: ExecuteRequest):
    assert flink_executor is not None
    assert t_env is not None
    try:
        clause, group_vars = clause_from_groups(request.pattern)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))

    # Run tasks in background threads to keep the server responsive.
    loop = asyncio.get_running_loop()
    profiles = await loop.run_in_executor(
        None, api.flink_engine.resolve_profiles, request.project_id
    )
    result = await loop.run_in_executor(
        flink_executor,
        api.flink_engine.run,
        t_env,
        clause,
        request.project_id,
        profiles,
        group_vars,
    )
    if result.get("error") is not None:
        raise HTTPException(status_code=500, detail="Flink query failed.")
    result["group_vars"] = group_vars
    return result
