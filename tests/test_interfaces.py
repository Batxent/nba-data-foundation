import importlib.util
import tempfile
import unittest
from pathlib import Path
from nba_foundation import Catalog, build
from nba_foundation.demo import demo
from nba_foundation.ingest import Partition, input_contract


class Interfaces(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        demo(self.root / "inputs")
        self.wh = self.root / "wh"
        self.version = build(self.root / "inputs", self.wh)

    def test_adapter_contract_matches_original_grains(self):
        spec = input_contract("coverage")
        self.assertIn("verified", spec["properties"]["status"]["enum"])
        self.assertIn("dataset", spec["required"])
        with self.assertRaises(ValueError):
            Partition(self.root, "../bad")
        with Partition(self.root / "adapter", "season") as part:
            with self.assertRaises(ValueError):
                part.put("games", dict(typo_field=True))

    @unittest.skipUnless(importlib.util.find_spec("pyarrow"), "arrow extra")
    def test_arrow_batch_limits(self):
        with (
            Catalog(self.wh) as cat,
            cat.scan("events", columns=["period"]).batches(2) as reader,
        ):
            self.assertEqual([batch.num_rows for batch in reader], [2, 2])
            self.assertEqual(reader.schema.names, ["period"])

    @unittest.skipUnless(
        importlib.util.find_spec("fastapi") and importlib.util.find_spec("httpx"),
        "api extra",
    )
    def test_ai_client_discovers_and_reads_one_release(self):
        from fastapi.testclient import TestClient
        from nba_foundation.api import create_app

        with TestClient(create_app(self.wh)) as api:
            index = api.get("/v1/catalog").json()
            self.assertEqual(index["release_id"], self.version)
            self.assertIn("datasets", index)
            self.assertEqual(api.get("/v1/datasets/unknown").status_code, 404)
            self.assertEqual(
                api.get("/v1/datasets/events/preview?limit=101").status_code, 422
            )
            page = api.get(
                "/v1/datasets/events/preview",
                params=[("game_id", "demo-1"), ("field", "period"), ("limit", "1")],
            ).json()
            self.assertEqual(page["rows"], [{"period": 1}])
            self.assertEqual(page["release_id"], self.version)
            self.assertEqual(
                api.get(
                    "/v1/coverage", params={"dataset": "events", "source": "synthetic"}
                ).json()["expected"],
                2,
            )
            schema = api.get("/openapi.json").json()
            self.assertEqual(
                schema["paths"]["/v1/datasets/{dataset}/preview"]["get"]["operationId"],
                "previewDataset",
            )
