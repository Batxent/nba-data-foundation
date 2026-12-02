"""Optional local read API. Multiple workers can open the same immutable release."""

from datetime import date, datetime
from typing import Annotated, Any
from pathlib import Path

from fastapi import Depends, FastAPI, HTTPException, Query
from pydantic import BaseModel

from .catalog import Catalog, GameScope, API_VERSION
from .release import frozen


class Discovery(BaseModel):
    api_version: int
    release_id: str
    datasets: list[str]


class Column(BaseModel):
    name: str
    type: str
    nullable: bool
    description: str | None


class Dataset(BaseModel):
    api_version: int
    release_id: str
    dataset: str
    grain: str
    key: list[str]
    order_by: list[str]
    game_scoped: bool
    storage: str
    rows: int | None
    joins: list[dict[str, str]]
    fields: list[Column]


class File(BaseModel):
    partition: str
    path: str
    rows: int
    sha256: str


class PartitionPlan(BaseModel):
    api_version: int
    release_id: str
    dataset: str
    files: list[File]


class Observation(BaseModel):
    provider: str | None
    locator: str
    received_at: datetime | None


class SourceRevision(BaseModel):
    release_id: str
    source_sha256: str
    observations: list[Observation]


class Preview(BaseModel):
    release_id: str
    dataset: str
    rows: list[dict[str, Any]]


class Coverage(BaseModel):
    release_id: str
    dataset: str
    source: str
    scope: dict[str, str]
    expected: int
    applicable_assessed: int
    counts: dict[str, int]


def game_scope(
    season: str | None = None,
    stage: str | None = None,
    game_id: str | None = None,
    start: date | None = None,
    end: date | None = None,
):
    try:
        return GameScope(
            season=season, stage=stage, game_id=game_id, start=start, end=end
        )
    except ValueError as exc:
        raise HTTPException(422, str(exc)) from exc


def create_app(warehouse, version=None):
    warehouse = Path(warehouse)
    release_id, _ = frozen(warehouse, version)
    app = FastAPI(
        title="NBA Data Foundation",
        version="1",
        description="Read a pinned local release. Dates refer to Eastern game dates. Use partition plans for bulk reads.",
    )

    @app.get("/v1/catalog", operation_id="discoverCatalog", response_model=Discovery)
    def discover():
        with Catalog(warehouse, release_id) as cat:
            return dict(
                api_version=API_VERSION, release_id=release_id, datasets=cat.datasets()
            )

    @app.get(
        "/v1/datasets/{dataset}", operation_id="describeDataset", response_model=Dataset
    )
    def describe(dataset: str):
        with Catalog(warehouse, release_id) as cat:
            if dataset not in cat.datasets():
                raise HTTPException(404, "Unknown dataset")
            return cat.describe(dataset)

    @app.get(
        "/v1/datasets/{dataset}/preview",
        operation_id="previewDataset",
        response_model=Preview,
    )
    def preview(
        dataset: str,
        scope: Annotated[GameScope, Depends(game_scope)],
        field: Annotated[
            list[str] | None, Query(description="Repeat to project fields in order")
        ] = None,
        limit: Annotated[int, Query(ge=1, le=100)] = 20,
    ):
        with Catalog(warehouse, release_id) as cat:
            if dataset not in cat.datasets():
                raise HTTPException(404, "Unknown dataset")
            try:
                rows = cat.scan(dataset, columns=field, scope=scope).preview(limit)
            except ValueError as exc:
                raise HTTPException(422, str(exc)) from exc
            return dict(release_id=release_id, dataset=dataset, rows=rows)

    @app.get(
        "/v1/datasets/{dataset}/partitions",
        operation_id="getPartitionPlan",
        response_model=PartitionPlan,
    )
    def partitions(dataset: str):
        with Catalog(warehouse, release_id) as cat:
            if dataset not in cat.datasets():
                raise HTTPException(404, "Unknown dataset")
            try:
                return cat.partitions(dataset)
            except ValueError as exc:
                raise HTTPException(422, str(exc)) from exc

    @app.get(
        "/v1/sources/{digest}",
        operation_id="getSourceRevision",
        response_model=SourceRevision,
    )
    def source_revision(digest: str):
        with Catalog(warehouse, release_id) as cat:
            try:
                return cat.source(digest)
            except ValueError as exc:
                raise HTTPException(422, str(exc)) from exc
            except KeyError as exc:
                raise HTTPException(404, "Unknown source revision") from exc

    @app.get("/v1/coverage", operation_id="measureCoverage", response_model=Coverage)
    def coverage(
        dataset: str, source: str, scope: Annotated[GameScope, Depends(game_scope)]
    ):
        with Catalog(warehouse, release_id) as cat:
            return cat.coverage(dataset, source, scope)

    return app
