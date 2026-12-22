"""NAMING.md, by the cases every implementation shares, and the published schema of the custom facet."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from ddl_harvester.domain.naming import dataset_name, dataset_namespace, match_key, resolve_name, short_name
from ddl_harvester.exporters.openlineage import _CONSTRAINTS_SCHEMA

SPEC = Path(__file__).parents[2] / "spec"
CASES: dict[str, list[dict[str, Any]]] = json.loads((SPEC / "naming-cases.json").read_text(encoding="utf-8"))


@pytest.mark.parametrize("case", CASES["identity"], ids=lambda c: c["name"])
def test_identity(case: dict[str, Any]) -> None:
    scheme, database = case["scheme"], case["database"]
    assert dataset_namespace(scheme, host=case["host"], port=case["port"], database=database) == case["namespace"]
    assert dataset_name(scheme, case["table"], schema=case["schema"], database=database) == case["name"]


@pytest.mark.parametrize("case", CASES["short"], ids=lambda c: c["name"])
def test_short_name(case: dict[str, Any]) -> None:
    assert short_name(case["namespace"], case["name"]) == case["short"]


@pytest.mark.parametrize("case", CASES["same"], ids=lambda c: c["b"])
def test_matching(case: dict[str, Any]) -> None:
    assert (match_key(case["a"]) == match_key(case["b"])) is case["same"]


@pytest.mark.parametrize("case", CASES["resolve"], ids=lambda c: f"{c['name']}-{len(c['known'])}")
def test_incomplete_names(case: dict[str, Any]) -> None:
    assert resolve_name(case["name"], case["known"]) == case["resolved"]


def test_the_facet_points_at_its_published_schema() -> None:
    schema = json.loads((SPEC / "facets" / "DdlConstraintsDatasetFacet.json").read_text(encoding="utf-8"))
    assert f"{schema['$id']}#/$defs/DdlConstraintsDatasetFacet" == _CONSTRAINTS_SCHEMA
