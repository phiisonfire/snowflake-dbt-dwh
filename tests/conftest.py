import json
import sqlite3

import pytest
from pyiceberg.catalog.sql import SqlCatalog


@pytest.fixture
def sample_dir(tmp_path):
    sample = tmp_path / "sample"
    sample.mkdir()
    with sqlite3.connect(sample / "history.sqlite") as connection:
        for resource in ("Patient", "Observation", "Condition", "MedicationRequest"):
            connection.execute(
                f'CREATE TABLE "{resource}_History" (id text, version_id text, content text)'
            )
        for n in range(2):
            patient = f"source-patient-{n}"
            subject = {"reference": f"Patient/{patient}"}
            bodies = [
                {
                    "resourceType": "Patient",
                    "id": patient,
                    "birthDate": "1980-05-02",
                    "gender": "female",
                },
                {
                    "resourceType": "Condition",
                    "id": f"condition-{n}",
                    "subject": subject,
                    "code": {"text": f"sample diagnosis {n}"},
                },
                {
                    "resourceType": "MedicationRequest",
                    "id": f"medication-{n}",
                    "subject": subject,
                    "medicationCodeableConcept": {"text": f"sample drug {n}"},
                },
            ]
            for visit in range(3):
                for code, value, unit in (
                    ("8302-2", 170, "cm"),
                    ("29463-7", 70 + visit, "kg"),
                ):
                    bodies.append(
                        {
                            "resourceType": "Observation",
                            "id": f"obs-{n}-{visit}-{code}",
                            "subject": subject,
                            "effectiveDateTime": f"2026-01-{visit + 1:02d}T09:00:00Z",
                            "code": {
                                "coding": [{"system": "http://loinc.org", "code": code}]
                            },
                            "valueQuantity": {"value": value, "unit": unit},
                        }
                    )
            for body in bodies:
                connection.execute(
                    f'INSERT INTO "{body["resourceType"]}_History" VALUES (?,?,?)',
                    (body["id"], "v1", json.dumps(body)),
                )
    return sample


@pytest.fixture(params=["pyarrow", "fsspec"])
def catalog(tmp_path, request):
    warehouse = tmp_path / "warehouse"
    warehouse.mkdir()
    properties = {}
    if request.param == "fsspec":
        properties["py-io-impl"] = "pyiceberg.io.fsspec.FsspecFileIO"
    return SqlCatalog(
        "test",
        uri=f"sqlite:///{tmp_path / 'catalog.db'}",
        warehouse=warehouse.as_uri(),
        **properties,
    )
