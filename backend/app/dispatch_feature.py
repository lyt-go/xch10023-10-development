"""Durable handoff queue. Each acquisition, revocation and acknowledgement is a single transaction."""

from contextlib import contextmanager
import os
from pathlib import Path
import sqlite3
import time
from typing import Annotated
from uuid import uuid4

from fastapi import APIRouter, HTTPException, Query, Response
from pydantic import BaseModel, Field

router = APIRouter(prefix="/api/dispatch", tags=["投递"])

DEFAULT_DOMAIN = "default"
LEASE_SECONDS = 60


class Delivery(BaseModel):
    source_domain: str = Field(default=DEFAULT_DOMAIN, min_length=1, max_length=100, pattern=r"\S")
    reference: str = Field(min_length=1, max_length=100, pattern=r"\S")
    message: str = Field(min_length=1, max_length=2000, pattern=r"\S")


class Lease(BaseModel):
    worker: str = Field(min_length=1, max_length=100, pattern=r"\S")


class Receipt(BaseModel):
    token: str = Field(min_length=1, max_length=100)


class Revocation(BaseModel):
    source_domain: str = Field(min_length=1, max_length=100, pattern=r"\S")
    reference: str = Field(min_length=1, max_length=100, pattern=r"\S")
    reason: str | None = Field(default=None, max_length=500)


@contextmanager
def database():
    path = Path(os.environ.get("DISPATCH_DB", "runtime/dispatch.sqlite3"))
    path.parent.mkdir(parents=True, exist_ok=True)
    # isolation_level=None：自动提交模式，事务完全由显式 BEGIN/COMMIT 管理，
    # 避免传统模式下 SELECT/PRAGMA 隐式开启事务导致的“事务套事务”。
    conn = sqlite3.connect(path, timeout=10, isolation_level=None)
    conn.row_factory = sqlite3.Row
    try:
        # 建表/旧库迁移在自动提交模式下逐条生效（DDL 自动提交）。
        _ensure_schema(conn)
        # 写事务立即加库级保留锁：撤销与领取在同一时刻只能有一个入口拿到资格。
        conn.execute("BEGIN IMMEDIATE")
        try:
            yield conn
        except Exception:
            conn.rollback()
            raise
        else:
            conn.commit()
    finally:
        conn.close()


def _ensure_schema(conn):
    """建表并把只有 reference 唯一约束的旧库迁移到按来源域隔离的新结构。"""
    conn.execute(
        "CREATE TABLE IF NOT EXISTS deliveries ("
        "id INTEGER PRIMARY KEY, source_domain TEXT NOT NULL DEFAULT 'default',"
        " reference TEXT NOT NULL, message TEXT NOT NULL, worker TEXT, token TEXT,"
        " expires REAL, done INTEGER NOT NULL DEFAULT 0, revoked INTEGER NOT NULL DEFAULT 0,"
        " UNIQUE(source_domain, reference))"
    )
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(deliveries)")}
    if {"source_domain", "revoked"} - columns:
        conn.execute(
            "CREATE TABLE deliveries_new ("
            "id INTEGER PRIMARY KEY, source_domain TEXT NOT NULL DEFAULT 'default',"
            " reference TEXT NOT NULL, message TEXT NOT NULL, worker TEXT, token TEXT,"
            " expires REAL, done INTEGER NOT NULL DEFAULT 0, revoked INTEGER NOT NULL DEFAULT 0,"
            " UNIQUE(source_domain, reference))"
        )
        conn.execute(
            "INSERT INTO deliveries_new(id, source_domain, reference, message, worker, token, expires, done)"
            " SELECT id, 'default', reference, message, worker, token, expires, done FROM deliveries"
        )
        conn.execute("DROP TABLE deliveries")
        conn.execute("ALTER TABLE deliveries_new RENAME TO deliveries")
    conn.execute(
        "CREATE TABLE IF NOT EXISTS revocations ("
        "id INTEGER PRIMARY KEY, delivery_id INTEGER NOT NULL UNIQUE,"
        " source_domain TEXT NOT NULL, credential TEXT NOT NULL UNIQUE,"
        " reason TEXT, created_at REAL NOT NULL,"
        " FOREIGN KEY(delivery_id) REFERENCES deliveries(id))"
    )


def public(row):
    state = (
        "已撤销"
        if row["revoked"]
        else "已完成"
        if row["done"]
        else "执行中"
        if (row["expires"] or 0) > time.time()
        else "待领取"
    )
    return dict(
        id=row["id"],
        source_domain=row["source_domain"],
        reference=row["reference"],
        message=row["message"],
        state=state,
        worker=row["worker"],
    )


def _revocation_view(row, *, created=None, message=None):
    """撤销凭证视图：内含原投递未走的去向，只向归属来源域开放。"""
    view = dict(
        credential=row["credential"],
        source_domain=row["source_domain"],
        reference=row["d_reference"],
        delivery_id=row["delivery_id"],
        state="已撤销",
        reason=row["reason"],
        created_at=row["created_at"],
        qualification=dict(
            type="revocation",
            holder=row["source_domain"],
            active=True,
        ),
        disposition=dict(
            final_state="已撤销",
            ever_dispatched_to_consumer=bool(row["d_worker"]),
            last_worker=row["d_worker"],
            consumer_dispatch="已停止",
            note="撤销生效后该投递不再派发给任何消费节点",
        ),
    )
    if created is not None:
        view["created"] = created
    if message is not None:
        view["message"] = message
    return view


def _load_revocation(conn, *, credential=None, source_domain=None, reference=None):
    if credential is not None:
        sql = (
            "SELECT r.*, d.reference AS d_reference, d.worker AS d_worker"
            " FROM revocations r JOIN deliveries d ON d.id = r.delivery_id"
            " WHERE r.credential = ?"
        )
        params = (credential,)
    else:
        sql = (
            "SELECT r.*, d.reference AS d_reference, d.worker AS d_worker"
            " FROM revocations r JOIN deliveries d ON d.id = r.delivery_id"
            " WHERE r.source_domain = ? AND d.reference = ?"
        )
        params = (source_domain, reference)
    return conn.execute(sql, params).fetchone()


@router.post("/jobs")
def enqueue(item: Delivery):
    with database() as conn:
        conn.execute(
            "INSERT INTO deliveries(source_domain,reference,message) VALUES(?,?,?)"
            " ON CONFLICT(source_domain,reference) DO NOTHING",
            (item.source_domain, item.reference, item.message),
        )
        row = conn.execute(
            "SELECT * FROM deliveries WHERE source_domain=? AND reference=?",
            (item.source_domain, item.reference),
        ).fetchone()
        if row["message"] != item.message:
            raise HTTPException(409, "该业务编号已用于另一条消息")
        return public(row)


@router.get("/jobs")
def jobs(source_domain: Annotated[str | None, Query(min_length=1)] = None):
    with database() as conn:
        if source_domain is None:
            rows = conn.execute("SELECT * FROM deliveries ORDER BY id DESC LIMIT 100")
        else:
            rows = conn.execute(
                "SELECT * FROM deliveries WHERE source_domain=? ORDER BY id DESC LIMIT 100",
                (source_domain,),
            )
        return [public(row) for row in rows]


@router.post("/claim")
def claim(item: Lease):
    with database() as conn:
        now = time.time()
        row = conn.execute(
            "SELECT * FROM deliveries WHERE done=0 AND revoked=0 AND COALESCE(expires,0)<=?"
            " ORDER BY id LIMIT 1",
            (now,),
        ).fetchone()
        if row is None:
            # 只有队首（最旧的未完成且租约未生效投递）是撤销件时才算被堵住，
            # 避免已撤销件挡住后面仍可领取的投递。
            blocked = conn.execute(
                "SELECT * FROM deliveries WHERE done=0 AND COALESCE(expires,0)<=?"
                " ORDER BY id LIMIT 1",
                (now,),
            ).fetchone()
            if blocked is not None and blocked["revoked"]:
                raise HTTPException(
                    409,
                    f"投递 {blocked['reference']} 已被来源域 {blocked['source_domain']} 撤销，"
                    "消费节点不能再领取该投递；后续由该来源域凭撤销凭证继续办理",
                )
            raise HTTPException(409, "暂时没有可领取的投递")
        token = uuid4().hex
        expires = now + LEASE_SECONDS
        conn.execute(
            "UPDATE deliveries SET worker=?,token=?,expires=? WHERE id=?",
            (item.worker, token, expires, row["id"]),
        )
        return dict(
            id=row["id"],
            token=token,
            expires=expires,
            source_domain=row["source_domain"],
            reference=row["reference"],
            qualification=dict(
                type="lease",
                holder=item.worker,
                active=True,
            ),
        )


@router.post("/jobs/{job_id}/ack")
def acknowledge(job_id: int, receipt: Receipt):
    with database() as conn:
        row = conn.execute("SELECT * FROM deliveries WHERE id=?", (job_id,)).fetchone()
        if row is None:
            raise HTTPException(404, "投递不存在")
        if row["revoked"]:
            raise HTTPException(409, "投递已被来源域撤销，完成回执不再受理")
        if row["token"] != receipt.token or (
            not row["done"] and row["expires"] <= time.time()
        ):
            raise HTTPException(409, "租约已失效，重新领取后确认")
        conn.execute("UPDATE deliveries SET done=1 WHERE id=?", (job_id,))
        return dict(id=job_id, state="已完成")


@router.post("/revocations")
def revoke_delivery(item: Revocation, response: Response):
    """来源域撤销自己登记的投递，返回唯一一份撤销凭证。"""
    with database() as conn:
        row = conn.execute(
            "SELECT * FROM deliveries WHERE source_domain=? AND reference=?",
            (item.source_domain, item.reference),
        ).fetchone()
        if row is None:
            # 他域编号或不存在的编号一律 404，不泄露任何投递信息。
            raise HTTPException(404, "该来源域下不存在此业务编号的投递")

        existing = conn.execute(
            "SELECT * FROM revocations WHERE delivery_id=?", (row["id"],)
        ).fetchone()
        if existing is not None:
            # 并发/重复撤回只保留一份凭证：幂等返回原凭证。
            joined = _load_revocation(conn, credential=existing["credential"])
            response.status_code = 200
            return _revocation_view(
                joined,
                created=False,
                message="该投递已存在撤销凭证，返回唯一有效凭证",
            )

        if row["done"]:
            raise HTTPException(409, f"投递 {item.reference} 已完成，不能撤销")
        if (row["expires"] or 0) > time.time():
            raise HTTPException(
                409,
                f"投递 {item.reference} 已被消费节点 {row['worker']} 领取且租约有效，"
                "执行资格当前归该节点，撤销未生效；可由该节点提交完成回执，"
                "或待租约失效后由来源域重新申请撤销",
            )

        credential = uuid4().hex
        conn.execute(
            "INSERT INTO revocations(delivery_id,source_domain,credential,reason,created_at)"
            " VALUES(?,?,?,?,?)",
            (row["id"], item.source_domain, credential, item.reason, time.time()),
        )
        conn.execute("UPDATE deliveries SET revoked=1 WHERE id=?", (row["id"],))
        joined = _load_revocation(conn, credential=credential)
        response.status_code = 201
        return _revocation_view(
            joined,
            created=True,
            message=(
                f"来源域 {item.source_domain} 已撤销投递 {item.reference}，撤销凭证生效；"
                "该投递不会再派发给消费节点，后续凭凭证由来源域办理"
            ),
        )


@router.get("/revocations")
def find_revocation(
    source_domain: str = Query(..., min_length=1),
    reference: str = Query(..., min_length=1),
):
    """按来源域与业务编号反查撤销凭证；他域查询拿不到任何结果。"""
    with database() as conn:
        row = _load_revocation(conn, source_domain=source_domain, reference=reference)
        if row is None:
            raise HTTPException(404, "该来源域下没有此业务编号的撤销凭证")
        return _revocation_view(row)


@router.get("/revocations/{credential}")
def get_revocation(
    credential: str,
    source_domain: str = Query(..., min_length=1),
):
    """凭撤销凭证反查原投递的去向；凭证不属于该来源域时按不存在处理。"""
    with database() as conn:
        row = _load_revocation(conn, credential=credential)
        if row is None or row["source_domain"] != source_domain:
            raise HTTPException(404, "撤销凭证不存在或不属于该来源域")
        return _revocation_view(row)
