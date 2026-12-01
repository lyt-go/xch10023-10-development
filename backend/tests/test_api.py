"""Verify the same contracts served by uvicorn, using an isolated registry and queue."""

import os
from pathlib import Path
import sqlite3
import tempfile
import threading
import unittest
from unittest.mock import patch

from app import dispatch_feature
from app.dispatch_feature import (
    Delivery,
    Lease,
    Receipt,
    Revocation,
    acknowledge,
    claim,
    enqueue,
    find_revocation,
    get_revocation,
    jobs,
    revoke_delivery,
)
from app.intake_fields import PAYLOADS
from fastapi import HTTPException, Response
from pydantic import ValidationError


class DispatchTests(unittest.TestCase):
    def setUp(self):
        temp = self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(
            patch.dict(os.environ, {"DISPATCH_DB": str(Path(temp) / "deliveries.db")})
        )

    def test_acknowledgement_and_replay(self):
        delivery = Delivery(reference="example", message="检查回执")
        original = enqueue(delivery)
        lease = claim(Lease(worker="one"))
        self.assertEqual(lease["id"], original["id"])
        with self.assertRaises(HTTPException) as error:
            acknowledge(original["id"], Receipt(token="stale"))
        self.assertEqual(error.exception.status_code, 409)
        acknowledge(original["id"], Receipt(token=lease["token"]))
        self.assertEqual(enqueue(delivery)["state"], "已完成")
        self.assertEqual(len(jobs()), 1)

    def test_field_contracts_match_openapi(self):
        for key, model in PAYLOADS.items():
            with self.subTest(key=key):
                schema = model.model_json_schema()
                values = {field: "记录" for field in schema["required"]}
                self.assertEqual(
                    model(**values).model_dump(by_alias=True, exclude_none=True), values
                )
                with self.assertRaises(ValidationError):
                    model(**(values | {"未知字段": "无效"}))
                with self.assertRaises(ValidationError):
                    model()


class RevocationTests(unittest.TestCase):
    def setUp(self):
        self.temp = self.enterContext(tempfile.TemporaryDirectory())
        self.db_path = str(Path(self.temp) / "deliveries.db")
        self.enterContext(patch.dict(os.environ, {"DISPATCH_DB": self.db_path}))

    def assert_http_error(self, callable_, status, *words):
        with self.assertRaises(HTTPException) as error:
            callable_()
        self.assertEqual(error.exception.status_code, status)
        detail = error.exception.detail
        for word in words:
            self.assertIn(word, detail)
        return detail

    def test_source_domain_holds_unique_credential_and_blocks_dispatch(self):
        enqueue(Delivery(source_domain="A域", reference="D10", message="原始排期"))
        result = revoke_delivery(
            Revocation(source_domain="A域", reference="D10"), Response()
        )
        self.assertEqual(result["state"], "已撤销")
        self.assertEqual(result["qualification"]["holder"], "A域")
        # 原投递未走的去向：撤销后消费节点派发停止。
        self.assertEqual(result["disposition"]["consumer_dispatch"], "已停止")

        # 重复撤回只保留一份凭证：返回同一个 credential，标记为非新建。
        replay = revoke_delivery(
            Revocation(source_domain="A域", reference="D10"), Response()
        )
        self.assertFalse(replay["created"])
        self.assertEqual(replay["credential"], result["credential"])

        with sqlite3.connect(self.db_path) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM revocations").fetchone()[0], 1)
            self.assertEqual(
                db.execute("SELECT revoked FROM deliveries WHERE reference='D10'").fetchone()[0], 1
            )

        # 领取辨认撤销凭证：成功撤销后不能向消费节点派发该投递。
        detail = self.assert_http_error(
            lambda: claim(Lease(worker="node-01")), 409, "撤销", "凭证", "来源域"
        )
        self.assertIn("不能再领取", detail)
        # 完成回执同样不再受理。
        self.assert_http_error(
            lambda: acknowledge(1, Receipt(token="anything")), 409, "撤销"
        )

        # 凭证反查原投递未走的去向。
        view = get_revocation(result["credential"], source_domain="A域")
        self.assertEqual(view["reference"], "D10")
        self.assertEqual(view["disposition"]["final_state"], "已撤销")
        by_ref = find_revocation(source_domain="A域", reference="D10")
        self.assertEqual(by_ref["credential"], result["credential"])

    def test_other_domains_cannot_see_or_change_revocation(self):
        enqueue(Delivery(source_domain="A域", reference="D10", message="A的排期"))
        enqueue(Delivery(source_domain="B域", reference="D10", message="B的排期"))
        result = revoke_delivery(
            Revocation(source_domain="A域", reference="D10"), Response()
        )

        # B 域拿着相同业务编号：看不到 A 域的撤销，也不能替它撤销。
        self.assert_http_error(
            lambda: find_revocation(source_domain="B域", reference="D10"), 404
        )
        self.assert_http_error(
            lambda: get_revocation(result["credential"], source_domain="B域"), 404
        )
        b_attempt = revoke_delivery(
            Revocation(source_domain="B域", reference="D10"), Response()
        )
        self.assertTrue(b_attempt["created"])
        self.assertNotEqual(b_attempt["credential"], result["credential"])

        # 两域各自只查得到自己的凭证，A 的撤销结果不被 B 的同编号记录干扰。
        self.assertEqual(
            get_revocation(result["credential"], source_domain="A域")["source_domain"],
            "A域",
        )
        self.assertEqual(
            find_revocation(source_domain="B域", reference="D10")["credential"],
            b_attempt["credential"],
        )
        with sqlite3.connect(self.db_path) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM revocations").fetchone()[0], 2)

    def test_claim_wins_when_node_holds_active_lease(self):
        enqueue(Delivery(source_domain="A域", reference="D10", message="原始排期"))
        lease = claim(Lease(worker="node-01"))

        # 租约有效期间来源域撤销：执行资格归节点，答复说清还能由谁继续办理。
        detail = self.assert_http_error(
            lambda: revoke_delivery(
                Revocation(source_domain="A域", reference="D10"), Response()
            ),
            409,
            "node-01",
            "租约",
        )
        self.assertIn("完成回执", detail)
        with sqlite3.connect(self.db_path) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM revocations").fetchone()[0], 0)

        # 租约失效后撤销可以生效，而该投递不再派发。
        with patch.object(dispatch_feature.time, "time", return_value=lease["expires"] + 1):
            result = revoke_delivery(
                Revocation(source_domain="A域", reference="D10"), Response()
            )
        self.assertTrue(result["created"])
        self.assertIn("node-01", result["disposition"]["last_worker"])

    def test_concurrent_revoke_and_claim_leave_single_qualification(self):
        for round_no in range(5):
            reference = f"R{round_no}"
            enqueue(Delivery(source_domain="A域", reference=reference, message="并发场景"))
            start = threading.Barrier(2)
            outcomes = {}

            def run_revoke():
                start.wait()
                try:
                    outcomes["revoke"] = (
                        201,
                        revoke_delivery(
                            Revocation(source_domain="A域", reference=reference), Response()
                        )["credential"],
                    )
                except HTTPException as exc:
                    outcomes["revoke"] = (exc.status_code, exc.detail)

            def run_claim():
                start.wait()
                try:
                    lease = claim(Lease(worker="node-01"))
                    outcomes["claim"] = (200, lease["token"])
                except HTTPException as exc:
                    outcomes["claim"] = (exc.status_code, exc.detail)

            threading.Thread(target=run_revoke).start()
            threading.Thread(target=run_claim).start()
            for thread in [t for t in threading.enumerate() if t is not threading.main_thread()]:
                thread.join(timeout=30)
            self.assertEqual(len(outcomes), 2, "两个入口都必须给出答复")

            revoke_status, revoke_payload = outcomes["revoke"]
            claim_status, claim_payload = outcomes["claim"]
            if revoke_status == 201:
                # 撤销先拿到资格：领取必须失败，且答复指向来源域凭证。
                self.assertEqual(claim_status, 409)
                self.assertIn("撤销", claim_payload)
                self.assertIn("来源域", claim_payload)
                view = find_revocation(source_domain="A域", reference=reference)
                self.assertEqual(view["credential"], revoke_payload)
            else:
                # 领取先拿到资格：撤销必须 409，并指明由节点继续办理。
                self.assertEqual(revoke_status, 409)
                self.assertEqual(claim_status, 200)
                self.assertIn("node-01", revoke_payload)

        with sqlite3.connect(self.db_path) as db:
            # 同一未处理件并发撤回后只保留一份凭证（每轮至多一条）。
            self.assertLessEqual(
                db.execute("SELECT COUNT(*) FROM revocations").fetchone()[0], 5
            )

    def test_revoked_delivery_does_not_block_later_jobs(self):
        enqueue(Delivery(source_domain="A域", reference="OLD", message="先登记后撤销"))
        enqueue(Delivery(source_domain="A域", reference="NEW", message="仍需派发"))
        revoke_delivery(Revocation(source_domain="A域", reference="OLD"), Response())

        lease = claim(Lease(worker="node-02"))
        self.assertEqual(lease["reference"], "NEW")
        self.assertEqual(lease["qualification"]["holder"], "node-02")

    def test_concurrent_duplicate_revocation_keeps_one_credential(self):
        enqueue(Delivery(source_domain="A域", reference="D10", message="并发重复撤回"))
        start = threading.Barrier(2)
        results = []

        def run():
            start.wait()
            results.append(
                revoke_delivery(
                    Revocation(source_domain="A域", reference="D10"), Response()
                )
            )

        threads = [threading.Thread(target=run) for _ in range(2)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=30)

        self.assertEqual(len(results), 2)
        self.assertEqual(results[0]["credential"], results[1]["credential"])
        created = [r["created"] for r in results]
        self.assertEqual(sorted(created), [False, True])
        with sqlite3.connect(self.db_path) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM revocations").fetchone()[0], 1)
