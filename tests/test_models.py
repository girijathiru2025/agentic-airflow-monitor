"""The schema Claude is sent must define every category, not just name it."""
from typing import get_args

from agent.models import CATEGORY_DEFINITIONS, Diagnosis, RootCauseCategory


def test_every_category_is_defined_in_the_schema():
    assert set(CATEGORY_DEFINITIONS) == set(get_args(RootCauseCategory))
    sent = Diagnosis.model_json_schema()["properties"]["category"]["description"]
    for name, meaning in CATEGORY_DEFINITIONS.items():
        assert f"{name}: {meaning}" in sent
