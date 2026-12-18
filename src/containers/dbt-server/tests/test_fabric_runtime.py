import os
import sys
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from services import fabric


class FabricRuntimePinTest(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch("services.fabric._env_base", return_value="https://example.invalid/environment"))
        self.enterContext(patch("services.fabric._fabric_headers", return_value={}))
        self.request = self.enterContext(patch("services.fabric._fabric_req"))
        self.properties = {"spark.openivm.enabled": "true"}
        self.initial = Mock(status_code=200)
        self.initial.json.return_value = {"runtimeVersion": "2.0"}
        self.updated = Mock(status_code=200)
        self.retention = [{"key": k, "value": v} for k, v in fabric.SPARK_UI_RETENTION.items()]
        self.updated.json.return_value = {"runtimeVersion": "1.3", "sparkProperties": [
            {"key": "spark.openivm.enabled", "value": "true"}
        ] + self.retention}
        self.request.side_effect = [self.initial, Mock(status_code=200), self.updated]

    def test_schema_creation_payload_is_opt_in(self):
        self.request.side_effect = None
        self.request.return_value = Mock(status_code=201, text='ok')
        self.request.return_value.json.return_value = {'id':'lake'}
        fabric._create_item('lakehouses', 'ordinary')
        self.assertEqual(self.request.call_args.kwargs['json'], {'displayName':'ordinary'})
        fabric._create_item('lakehouses', 'workload', creation_payload={'enableSchemas':True})
        self.assertEqual(self.request.call_args.kwargs['json'],
                         {'displayName':'workload', 'creationPayload':{'enableSchemas':True}})

    def test_pin_uses_stable_contract_and_verifies_properties(self):
        fabric._stage_spark_compute(self.properties)
        args, kwargs = self.request.call_args_list[1]
        self.assertEqual(args[0], "PATCH")
        self.assertEqual(kwargs["params"], {"beta": "false"})
        self.assertEqual(kwargs["json"], {"runtimeVersion": "1.3", "sparkProperties": [
            {"key": "spark.openivm.enabled", "value": "true"}
        ] + self.retention})
        self.assertEqual(self.request.call_count, 3)

    def test_executor_allocation_is_staged_and_verified(self):
        allocation = {"enabled": True, "minExecutors": 4, "maxExecutors": 9}
        self.enterContext(patch.dict(os.environ, {"FABRIC_SPARK_EXECUTOR_RANGE": "[4,9]"}))
        self.updated.json.return_value["dynamicExecutorAllocation"] = allocation.copy()
        fabric._stage_spark_compute(self.properties)
        payload = self.request.call_args_list[1].kwargs["json"]
        self.assertEqual(payload["dynamicExecutorAllocation"], allocation)

    def test_executor_allocation_drift_is_rejected(self):
        self.enterContext(patch.dict(os.environ, {"FABRIC_SPARK_EXECUTOR_RANGE": "[4,9]"}))
        self.updated.json.return_value["dynamicExecutorAllocation"] = {
            "enabled": True, "minExecutors": 1, "maxExecutors": 9,
        }
        with self.assertRaisesRegex(RuntimeError, "executor allocation pin not applied"):
            fabric._stage_spark_compute(self.properties)

    def test_inverted_executor_range_is_rejected_before_api_call(self):
        self.enterContext(patch.dict(os.environ, {"FABRIC_SPARK_EXECUTOR_RANGE": "[9,4]"}))
        with self.assertRaisesRegex(ValueError, "requires positive"):
            fabric._stage_spark_compute(self.properties)
        self.request.assert_not_called()

    def test_shuffle_override_is_staged_and_verified_for_both_environments(self):
        self.enterContext(patch.dict(os.environ, {"FABRIC_SPARK_SHUFFLE_PARTITIONS": "256"}))
        shuffle = {"key": "spark.sql.shuffle.partitions", "value": "256"}
        for properties in ({}, self.properties):
            with self.subTest(properties=properties):
                self.request.reset_mock()
                self.updated.json.return_value["sparkProperties"] = [
                    {"key": k, "value": v} for k, v in properties.items()] + self.retention + [shuffle]
                self.request.side_effect = [self.initial, Mock(status_code=200), self.updated]
                fabric._stage_spark_compute(properties)
                staged = self.request.call_args_list[1].kwargs["json"]["sparkProperties"]
                self.assertIn(shuffle, staged)
                self.assertNotIn("spark.sql.shuffle.partitions", properties)

    def test_shuffle_override_drift_is_rejected(self):
        self.enterContext(patch.dict(os.environ, {"FABRIC_SPARK_SHUFFLE_PARTITIONS": "256"}))
        self.updated.json.return_value["sparkProperties"].append(
            {"key": "spark.sql.shuffle.partitions", "value": "200"})
        with self.assertRaisesRegex(RuntimeError, "spark.sql.shuffle.partitions"):
            fabric._stage_spark_compute(self.properties)

    def test_invalid_shuffle_override_is_rejected_before_api_call(self):
        self.enterContext(patch.dict(os.environ, {"FABRIC_SPARK_SHUFFLE_PARTITIONS": "0"}))
        with self.assertRaisesRegex(ValueError, "positive integer"):
            fabric._stage_spark_compute(self.properties)
        self.request.assert_not_called()

    def test_runtime_drift_is_rejected(self):
        self.updated.json.return_value["runtimeVersion"] = "2.0"
        with self.assertRaisesRegex(RuntimeError, "runtime pin not applied"):
            fabric._stage_spark_compute(self.properties)

    def test_missing_or_wrong_property_is_rejected(self):
        self.updated.json.return_value["sparkProperties"] = []
        with self.assertRaisesRegex(RuntimeError, "Spark properties not applied"):
            fabric._stage_spark_compute(self.properties)

    def test_baseline_also_pins_runtime_and_requires_publish_success(self):
        stage = self.enterContext(patch("services.fabric._stage_spark_compute"))
        self.request.side_effect = None
        self.request.return_value = Mock(status_code=400)
        with self.assertRaisesRegex(RuntimeError, "baseline environment publish failed"):
            fabric.publish_empty_environment()
        stage.assert_called_once_with({})

    def test_async_compute_update_is_awaited_before_readback(self):
        poll = self.enterContext(patch("services.fabric._lro_poll"))
        self.request.side_effect = [self.initial, Mock(status_code=202, headers={"Location": "https://example.invalid/operation"}), self.updated]
        fabric._stage_spark_compute(self.properties)
        poll.assert_called_once_with("https://example.invalid/operation")
