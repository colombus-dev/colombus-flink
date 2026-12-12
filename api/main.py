import asyncio
import logging
import re
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from typing import Annotated

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, ConfigDict, Field
from pyflink.table import TableEnvironment

import api.flink_engine

logger = logging.getLogger(__name__)

# Keep all flink tasks on one thread to prevent planner state crashes.
flink_executor: ThreadPoolExecutor | None = None
t_env: TableEnvironment | None = None

ALLOWED_PATTERN = re.compile(r"[\w\s!()|*+?{},]+")
TERM = re.compile(r"(?P<negate>!?)(?P<name>[A-Za-z_]\w*)")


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

Values = str | Annotated[list[str], Field(min_length=1)] | None


class Filter(BaseModel):
    model_config = ConfigDict(extra="forbid")

    step: Values = None
    library: Values = None
    function: Values = None
    algorithm_family: Values = None
    algorithm_name: Values = None
    metric: Values = None
    data_action: Values = None
    composite_action: Values = None


class ExecuteRequest(BaseModel):
    project_id: int
    filters: dict[str, Filter]
    pattern: str


class Match(BaseModel):
    id: int
    name: str
    occurrences: int


def condition_from_filter(variable: str, definition: Filter) -> str:
    conditions = []
    for column, value in definition.model_dump(exclude_none=True).items():
        values = [value] if isinstance(value, str) else value
        literals = ", ".join(api.flink_engine.sql_literal(v) for v in values)
        if len(values) == 1:
            conditions.append(f"{variable}.`{column}` = {literals}")
        else:
            conditions.append(f"{variable}.`{column}` IN ({literals})")
    return " AND ".join(conditions) if len(conditions) > 0 else "TRUE"


def clause_from_pattern(
    filters: dict[str, Filter], pattern: str
) -> tuple[str, set[str]]:
    pattern = pattern.strip()
    starts = pattern.startswith("^")
    ends = pattern.endswith("$")
    body = pattern.removeprefix("^").removesuffix("$")
    if ALLOWED_PATTERN.fullmatch(body) is None:
        raise ValueError("pattern contains unsupported characters")

    define_lines: list[str] = []

    def define_variable(term: re.Match[str]) -> str:
        filter_name = term["name"]
        if filter_name not in filters:
            raise ValueError(f"pattern uses undefined filter {filter_name!r}")
        variable = f"T{len(define_lines)}"
        condition = condition_from_filter(variable, filters[filter_name])
        if term["negate"] == "!":
            condition = f"NOT COALESCE(({condition}), FALSE)"
        define_lines.append(f"{variable} AS {condition}")
        return variable

    flink_pattern = TERM.sub(define_variable, body).strip()
    if len(define_lines) == 0 or "!" in flink_pattern:
        raise ValueError("pattern must contain at least one valid term")
    if flink_pattern[-1] in "+*":
        # Flink doesn't allow a greedy quantifier at the end of a pattern. Or else it can't know when to stop matching.
        logger.warning(
            f"detected a greedy quantifier at the end, which is unsupported, changed it to reluctant"
        )
        flink_pattern += "?"

    anchors: set[str] = set()
    if starts:
        define_lines[0] += " AND T0.id = T0.first_id"
        anchors.add("first")
    if ends:
        last_variable = f"T{len(define_lines) - 1}"
        define_lines[-1] += f" AND {last_variable}.id = {last_variable}.last_id"
        anchors.add("last")

    clause = api.flink_engine.build_clause(flink_pattern, define_lines)
    return clause, anchors


FLINK_PLAN_ERROR = re.compile(
    r"org\.apache\.flink\.table\.api\.(?:ValidationException|TableException): (.+)"
)


def validation_detail(error: Exception) -> str | None:
    found = FLINK_PLAN_ERROR.search(str(error))
    return None if found is None else found.group(1)


@app.get("/health")
def health():
    return "ok"


@app.post("/execute")
async def execute(request: ExecuteRequest) -> list[Match]:
    assert flink_executor is not None
    assert t_env is not None
    try:
        clause, anchors = clause_from_pattern(request.filters, request.pattern)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))

    # Run tasks in background threads to keep the server responsive.
    loop = asyncio.get_running_loop()
    try:
        rows = await loop.run_in_executor(
            flink_executor,
            api.flink_engine.run,
            t_env,
            clause,
            request.project_id,
            anchors,
        )
    except Exception as e:
        detail = validation_detail(e)
        if detail is None:
            raise
        raise HTTPException(status_code=400, detail=detail)
    return [
        Match(id=profile_id, name=profile_name, occurrences=count)
        for profile_id, profile_name, count in rows
    ]
