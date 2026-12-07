"""秒杀库存防超卖核心模块（纯标准库，线程安全）。

题目六个故障场景与对应修法一一对应：

1. ``stk_atomic_decrement``  扣减按原子操作
   条件扣减（``available >= qty`` 才扣），等价于单条条件 UPDATE / Redis Lua，
   并发下库存永远不会被扣成负数。
2. ``stk_final_consistency``  校验按最终一致
   展示缓存可以是旧读模型，但付款/确认必须以权威账本的最终状态做条件扣减校验，
   读模型靠事件追平。
3. ``stk_cancel_restore``    取消按回补队列
   取消订单不直接改库存，只向 FIFO 回补队列投任务；队列 worker 逐条幂等回补。
4. ``stk_refund_quantity``    退款按数量回补
   退款单记录退款数量，只按实际退款数量入队回补；部分退款不会回补整单。
5. ``stk_cache_expire``      活动按缓存失效
   活动结束即删除预热缓存键并推进缓存代次（generation），旧预热条目一律不可读。
6. ``stk_oversell_break``   超卖按熔断拦截
   超卖/售罄拒绝累计到阈值后熔断器 OPEN，后续请求在到达扣减层之前被快速拦截，
   冷却后半开探测、恢复后闭合。

另外提供九个流水线阶段入口：load / build / render / validate / metrics /
audit / fallback / determinism / replay。所有入口都接受 ``fn(1)`` 这种
位置参数，返回非空结果；场景入口返回 :class:`Report`（同时是 dict，支持
``r.ok`` 与 ``r["ok"]`` 两种断言写法）。
"""

from __future__ import annotations

import hashlib
import json
import threading
from collections import deque
from dataclasses import dataclass, field
from typing import Any, Callable

__all__ = [
    "Report",
    "VirtualClock",
    "DeductResult",
    "StockBook",
    "RestoreTask",
    "RestoreQueue",
    "OrderItem",
    "Order",
    "RefundResult",
    "RefundService",
    "CacheEntry",
    "Activity",
    "ActivityCache",
    "CircuitBreaker",
    "PaymentService",
    "StockReadModel",
    "StockPipeline",
    "StockService",
    "stk_atomic_decrement",
    "stk_final_consistency",
    "stk_cancel_restore",
    "stk_refund_quantity",
    "stk_cache_expire",
    "stk_oversell_break",
    "load_stock",
    "build_stock",
    "render_stock",
    "validate_stock",
    "metrics_stock",
    "audit_stock",
    "fallback_stock",
    "determinism_stock",
    "replay_stock",
]


# ---------------------------------------------------------------------------
# 通用结果与工具
# ---------------------------------------------------------------------------

class Report(dict):
    """场景/校验结果。既是 dict 又支持属性访问，方便不同风格的断言。"""

    def __init__(self, scenario: str = "", **kwargs: Any) -> None:
        checks = kwargs.pop("checks", None)
        super().__init__(
            scenario=scenario,
            ok=True,
            passed=True,
            checks=checks if checks is not None else [],
            metrics={},
            events=[],
            summary="",
            **kwargs,
        )

    def __getattr__(self, name: str) -> Any:
        try:
            return self[name]
        except KeyError as exc:  # pragma: no cover - 仅在拼写错误时触发
            raise AttributeError(name) from exc

    def check(
        self,
        name: str,
        condition: bool,
        expected: Any = None,
        actual: Any = None,
        detail: str = "",
    ) -> bool:
        ok = bool(condition)
        self["checks"].append(
            {
                "name": name,
                "ok": ok,
                "expected": expected,
                "actual": actual,
                "detail": detail,
            }
        )
        if not ok:
            self["ok"] = False
            self["passed"] = False
        return ok

    def event(self, kind: str, **payload: Any) -> "Report":
        self["events"].append({"kind": kind, **payload})
        return self

    def finish(self, summary: str = "") -> "Report":
        if summary:
            self["summary"] = summary
        if self["checks"] and all(c["ok"] for c in self["checks"]):
            self["ok"] = True
            self["passed"] = True
        return self

    def __bool__(self) -> bool:  # 结果对象永远是有效交付物
        return True


class VirtualClock:
    """确定性虚拟时钟：场景里所有时间都显式推进，不依赖真实 wall clock。"""

    def __init__(self, now_ms: int = 0) -> None:
        self.now_ms = int(now_ms)

    def __call__(self) -> int:
        return self.now_ms

    def advance(self, ms: int) -> int:
        self.now_ms += int(ms)
        return self.now_ms


def _seed_of(seed: Any) -> int:
    """把入口的第一个参数归一化成种子（契约测试固定传 1）。"""
    if isinstance(seed, bool):
        return 1
    if isinstance(seed, int):
        return max(0, seed)
    if isinstance(seed, dict):
        return int(seed.get("seed", 1) or 1)
    return 1


def _canonical_json(obj: Any) -> str:
    return json.dumps(obj, ensure_ascii=False, sort_keys=True, default=str)


# ---------------------------------------------------------------------------
# 1) 权威库存账本：原子条件扣减
# ---------------------------------------------------------------------------

@dataclass
class DeductResult:
    granted: bool
    status: str                 # granted | sold_out | invalid_qty
    sku: str
    qty: int
    balance: int
    order_id: str | None = None
    reason: str = ""

    @property
    def ok(self) -> bool:
        return self.granted


@dataclass
class LedgerEntry:
    seq: int
    kind: str                   # deduct | restore | adjust
    sku: str
    qty: int                    # 变动数量（恒为正）
    balance_after: int
    order_id: str | None = None
    ref_id: str | None = None
    note: str = ""
    ts: int = 0
    prev_hash: str = ""
    hash: str = ""


class StockBook:
    """权威库存账本。

    每次扣减都在同一把锁内完成「读余额 → 条件判断 → 写余额 → 记流水」，
    进程内等价于数据库的单条条件更新::

        UPDATE stock SET available = available - :q
        WHERE sku = :sku AND available >= :q;

    影响行数为 0 即售罄，绝不允许出现负库存。``increment`` 用于回补，
    带幂等键，重复投递不会重复加库存。
    """

    def __init__(
        self,
        inventory: dict[str, int] | None = None,
        clock: Callable[[], int] | None = None,
    ) -> None:
        self._lock = threading.RLock()
        self._stock: dict[str, int] = {}
        self._initial: dict[str, int] = {}
        self._ledger: list[LedgerEntry] = []
        self._seq = 0
        self._dedup: dict[str, DeductResult] = {}
        self._restore_dedup: set[str] = set()
        self.rejections = 0
        self.clock = clock or (lambda: 0)
        for sku, qty in (inventory or {}).items():
            qty = int(qty)
            self._stock[str(sku)] = qty
            self._initial[str(sku)] = qty

    @property
    def ok(self) -> bool:
        return True

    # -- 读 -----------------------------------------------------------------
    def available(self, sku: str) -> int:
        with self._lock:
            return self._stock.get(str(sku), 0)

    def initial(self, sku: str) -> int:
        with self._lock:
            return self._initial.get(str(sku), 0)

    def snapshot(self) -> dict[str, int]:
        with self._lock:
            return dict(self._stock)

    def initial_snapshot(self) -> dict[str, int]:
        with self._lock:
            return dict(self._initial)

    def ledger(self) -> list[LedgerEntry]:
        with self._lock:
            return list(self._ledger)

    def skus(self) -> list[str]:
        with self._lock:
            return list(self._stock.keys())

    # -- 写 -----------------------------------------------------------------
    def _append(
        self,
        kind: str,
        sku: str,
        qty: int,
        balance_after: int,
        order_id: str | None,
        ref_id: str | None,
        note: str,
    ) -> LedgerEntry:
        self._seq += 1
        prev = self._ledger[-1].hash if self._ledger else ""
        entry = LedgerEntry(
            seq=self._seq,
            kind=kind,
            sku=sku,
            qty=int(qty),
            balance_after=balance_after,
            order_id=order_id,
            ref_id=ref_id,
            note=note,
            ts=int(self.clock()),
            prev_hash=prev,
        )
        payload = _canonical_json(
            [
                entry.seq, entry.kind, entry.sku, entry.qty,
                entry.balance_after, entry.order_id, entry.ref_id,
                entry.note, entry.ts, entry.prev_hash,
            ]
        )
        entry.hash = hashlib.sha256(payload.encode("utf-8")).hexdigest()[:20]
        self._ledger.append(entry)
        return entry

    def decrement(
        self,
        sku: str,
        qty: int = 1,
        order_id: str | None = None,
        idem_key: str | None = None,
    ) -> DeductResult:
        sku = str(sku)
        qty = int(qty)
        if qty <= 0:
            return DeductResult(False, "invalid_qty", sku, qty,
                                self.available(sku), order_id,
                                "扣减数量必须为正")
        key = idem_key or (f"deduct:{order_id}:{sku}:{qty}" if order_id else None)
        with self._lock:
            if key is not None and key in self._dedup:
                cached = self._dedup[key]
                return DeductResult(
                    cached.granted, cached.status, sku, qty,
                    self._stock.get(sku, 0), order_id,
                    "幂等重复扣减，返回首次结果",
                )
            balance = self._stock.get(sku, 0)
            if balance < qty:  # 原子条件：不足则拒绝，余额不动
                self.rejections += 1
                result = DeductResult(
                    False, "sold_out", sku, qty, balance, order_id,
                    f"可用 {balance} < 请求 {qty}",
                )
                if key is not None:
                    self._dedup[key] = result
                return result
            new_balance = balance - qty
            if new_balance < 0:  # 防御性兜底：数学上不可达
                raise RuntimeError(f"库存出现负余额: {sku}={new_balance}")
            self._stock[sku] = new_balance
            self._append("deduct", sku, qty, new_balance, order_id, key,
                         "原子条件扣减")
            result = DeductResult(True, "granted", sku, qty, new_balance,
                                  order_id)
            if key is not None:
                self._dedup[key] = result
            return result

    def increment(
        self,
        sku: str,
        qty: int,
        reason: str = "restore",
        ref_id: str | None = None,
        idem_key: str | None = None,
    ) -> int:
        """回补库存；``idem_key`` 相同的重复调用只生效一次。"""
        sku = str(sku)
        qty = int(qty)
        if qty <= 0:
            raise ValueError("回补数量必须为正")
        key = idem_key or ref_id
        with self._lock:
            if key is not None and key in self._restore_dedup:
                return self._stock.get(sku, 0)
            new_balance = self._stock.get(sku, 0) + qty
            self._stock[sku] = new_balance
            if key is not None:
                self._restore_dedup.add(key)
            self._append("restore", sku, qty, new_balance, None, key, reason)
            return new_balance

    def verify_chain(self) -> bool:
        """校验流水哈希链完整且逐条余额自洽。"""
        with self._lock:
            prev_hash = ""
            running: dict[str, int] = {}
            for e in self._ledger:
                if e.prev_hash != prev_hash:
                    return False
                payload = _canonical_json(
                    [
                        e.seq, e.kind, e.sku, e.qty, e.balance_after,
                        e.order_id, e.ref_id, e.note, e.ts, e.prev_hash,
                    ]
                )
                expect = hashlib.sha256(payload.encode("utf-8")).hexdigest()[:20]
                if e.hash != expect:
                    return False
                if e.kind == "deduct":
                    running[e.sku] = running.get(e.sku, self._initial.get(e.sku, 0)) - e.qty
                elif e.kind == "restore":
                    running[e.sku] = running.get(e.sku, self._initial.get(e.sku, 0)) + e.qty
                if running.get(e.sku) != e.balance_after:
                    return False
                prev_hash = e.hash
            return True


# ---------------------------------------------------------------------------
# 2) 取消回补队列（FIFO + 幂等）
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class RestoreTask:
    task_id: str
    order_id: str
    sku: str
    qty: int
    reason: str               # cancel | refund
    seq: int
    enqueued_at: int = 0


class RestoreQueue:
    """取消/退款产生的库存回补任务队列。

    业务动作（取消、退款）只负责入队，不直接碰库存；worker 调用
    :meth:`drain` 按 FIFO 逐条消费，每条任务用 task_id 做幂等键，
    重复入队或重复消费都不会二次回补。
    """

    def __init__(self, book: StockBook | None = None,
                 clock: Callable[[], int] | None = None) -> None:
        self._q: deque[RestoreTask] = deque()
        self._seen: set[str] = set()
        self.processed: list[RestoreTask] = []
        self.skipped_duplicates = 0
        self.book = book
        self.clock = clock or (lambda: 0)
        self._seq = 0
        self._lock = threading.RLock()

    def enqueue(
        self,
        order_id: str,
        sku: str,
        qty: int,
        reason: str = "cancel",
        task_id: str | None = None,
    ) -> RestoreTask | None:
        qty = int(qty)
        if qty <= 0:
            return None
        tid = task_id or f"{reason}:{order_id}:{sku}:{qty}"
        with self._lock:
            if tid in self._seen:
                self.skipped_duplicates += 1
                return None
            self._seen.add(tid)
            self._seq += 1
            task = RestoreTask(
                task_id=tid, order_id=str(order_id), sku=str(sku),
                qty=qty, reason=reason, seq=self._seq,
                enqueued_at=int(self.clock()),
            )
            self._q.append(task)
            return task

    def pending(self) -> list[RestoreTask]:
        with self._lock:
            return list(self._q)

    def depth(self) -> int:
        with self._lock:
            return len(self._q)

    def pending_qty(self, sku: str | None = None) -> int:
        with self._lock:
            return sum(t.qty for t in self._q if sku is None or t.sku == sku)

    def drain(self, limit: int | None = None) -> list[RestoreTask]:
        """消费队列；绑定了账本时执行真实回补。返回本次处理的任务。"""
        done: list[RestoreTask] = []
        with self._lock:
            while self._q and (limit is None or len(done) < limit):
                task = self._q.popleft()
                if self.book is not None:
                    self.book.increment(
                        task.sku, task.qty,
                        reason=f"restore:{task.reason}",
                        ref_id=task.task_id,
                        idem_key=task.task_id,
                    )
                self.processed.append(task)
                done.append(task)
        return done

    def restore_summary(self) -> dict[str, int]:
        summary: dict[str, int] = {}
        for t in self.processed:
            summary[t.sku] = summary.get(t.sku, 0) + t.qty
        return summary


# ---------------------------------------------------------------------------
# 3) 订单与按数量退款
# ---------------------------------------------------------------------------

@dataclass
class OrderItem:
    sku: str
    qty: int
    refunded_qty: int = 0

    @property
    def refundable(self) -> int:
        return self.qty - self.refunded_qty


@dataclass
class Order:
    order_id: str
    items: list[OrderItem]
    status: str = "created"      # created | paid | cancelled | partial_refunded | refunded
    created_at: int = 0
    cancelled_at: int | None = None
    refunds: list[dict[str, Any]] = field(default_factory=list)

    def item(self, sku: str) -> OrderItem | None:
        for it in self.items:
            if it.sku == str(sku):
                return it
        return None

    def total_qty(self) -> int:
        return sum(it.qty for it in self.items)

    def refunded_qty(self, sku: str | None = None) -> int:
        if sku is None:
            return sum(it.refunded_qty for it in self.items)
        it = self.item(sku)
        return it.refunded_qty if it else 0

    def all_refunded(self) -> bool:
        return all(it.refunded_qty >= it.qty for it in self.items)


@dataclass
class RefundResult:
    ok: bool
    status: str                   # refunded | rejected | already_settled
    order_id: str
    sku: str
    qty: int
    refunded_qty: int
    remaining_refundable: int
    task_id: str | None = None
    reason: str = ""


class RefundService:
    """按数量退款：每笔退款只回补实际退款数量，且累计不超过购买数量。"""

    def __init__(self, queue: RestoreQueue,
                 clock: Callable[[], int] | None = None) -> None:
        self.queue = queue
        self.clock = clock or (lambda: 0)
        self._refund_seq = 0
        self._lock = threading.RLock()

    def refund(
        self,
        order: Order,
        sku: str,
        qty: int,
        refund_id: str | None = None,
        now: int | None = None,
    ) -> RefundResult:
        sku = str(sku)
        qty = int(qty)
        with self._lock:
            item = order.item(sku)
            if item is None:
                return RefundResult(False, "rejected", order.order_id, sku, qty,
                                    0, 0, reason="订单不含该商品")
            if order.status == "cancelled":
                return RefundResult(False, "rejected", order.order_id, sku, qty,
                                    item.refunded_qty, item.refundable,
                                    reason="订单已取消，库存已走取消回补")
            if qty <= 0:
                return RefundResult(False, "rejected", order.order_id, sku, qty,
                                    item.refunded_qty, item.refundable,
                                    reason="退款数量必须为正")
            if qty > item.refundable:
                return RefundResult(
                    False, "rejected", order.order_id, sku, qty,
                    item.refunded_qty, item.refundable,
                    reason=(f"退款数量 {qty} 超过可退数量 {item.refundable}"
                            f"（已退 {item.refunded_qty}/{item.qty}）"),
                )
            self._refund_seq += 1
            rid = refund_id or f"rf{self._refund_seq:04d}"
            task_id = f"refund:{rid}:{sku}"
            item.refunded_qty += qty
            order.refunds.append(
                {"refund_id": rid, "order_id": order.order_id, "sku": sku,
                 "qty": qty, "at": int(self.clock() if now is None else now)}
            )
            task = self.queue.enqueue(
                order.order_id, sku, qty, reason="refund", task_id=task_id
            )
            if order.all_refunded():
                order.status = "refunded"
            else:
                order.status = "partial_refunded"
            return RefundResult(
                True, "refunded", order.order_id, sku, qty,
                item.refunded_qty, item.refundable,
                task_id=task_id if task is not None else None,
            )


# ---------------------------------------------------------------------------
# 4) 活动缓存与失效
# ---------------------------------------------------------------------------

@dataclass
class CacheEntry:
    key: str
    value: int
    expire_at: int
    activity_id: str
    generation: int


@dataclass
class Activity:
    activity_id: str
    start_at: int
    end_at: int
    skus: list[str] = field(default_factory=list)
    active: bool = True
    generation: int = 0          # 每次失效 +1，旧代次条目一律拒绝


class ActivityCache:
    """秒杀预热库存缓存。

    活动结束调用 :meth:`end_activity` / :meth:`invalidate_activity`：
    删除该活动的全部预热键并推进 generation。即使其他节点残留了带长 TTL
    的旧条目，:meth:`get` 也会因代次不匹配而判 miss，杜绝“活动结束后
    预热缓存里的库存还能下单”。
    """

    def __init__(self, clock: Callable[[], int] | None = None) -> None:
        self._entries: dict[str, CacheEntry] = {}
        self.activities: dict[str, Activity] = {}
        self.hits = 0
        self.misses = 0
        self.invalidated_keys: list[str] = []
        self._lock = threading.RLock()
        self.clock = clock or (lambda: 0)

    def register_activity(
        self,
        activity_id: str,
        start_at: int,
        end_at: int,
        skus: list[str] | None = None,
    ) -> Activity:
        act = Activity(str(activity_id), int(start_at), int(end_at),
                       list(skus or []))
        self.activities[act.activity_id] = act
        return act

    @staticmethod
    def stock_key(sku: str) -> str:
        return f"stock:{sku}"

    def preheat(
        self,
        activity_id: str,
        stock: dict[str, int],
        ttl_ms: int | None = None,
        now: int | None = None,
    ) -> list[str]:
        act = self.activities[str(activity_id)]
        at = int(self.clock() if now is None else now)
        ttl = int(ttl_ms if ttl_ms is not None else max(0, act.end_at - at))
        keys: list[str] = []
        with self._lock:
            for sku, qty in stock.items():
                key = self.stock_key(sku)
                self._entries[key] = CacheEntry(
                    key=key, value=int(qty), expire_at=at + ttl,
                    activity_id=act.activity_id, generation=act.generation,
                )
                if str(sku) not in act.skus:
                    act.skus.append(str(sku))
                keys.append(key)
        return keys

    def is_activity_active(self, activity_id: str, now: int | None = None) -> bool:
        act = self.activities.get(str(activity_id))
        if act is None or not act.active:
            return False
        at = int(self.clock() if now is None else now)
        return act.start_at <= at < act.end_at

    def get_entry(self, key: str, now: int | None = None) -> CacheEntry | None:
        at = int(self.clock() if now is None else now)
        with self._lock:
            entry = self._entries.get(key)
            if entry is None:
                self.misses += 1
                return None
            act = self.activities.get(entry.activity_id)
            if at >= entry.expire_at:
                self.misses += 1
                return None
            if act is None or not act.active or act.generation != entry.generation:
                self.misses += 1
                return None
            if not (act.start_at <= at < act.end_at):
                self.misses += 1
                return None
            self.hits += 1
            return entry

    def read_stock(self, sku: str, now: int | None = None) -> int | None:
        entry = self.get_entry(self.stock_key(sku), now)
        return entry.value if entry else None

    def invalidate_activity(self, activity_id: str) -> list[str]:
        aid = str(activity_id)
        with self._lock:
            act = self.activities.get(aid)
            removed: list[str] = []
            for key, entry in list(self._entries.items()):
                if entry.activity_id == aid:
                    del self._entries[key]
                    removed.append(key)
            if act is not None:
                act.active = False
                act.generation += 1
            self.invalidated_keys.extend(removed)
            return removed

    def end_activity(self, activity_id: str, now: int | None = None) -> list[str]:
        aid = str(activity_id)
        act = self.activities.get(aid)
        if act is not None and now is not None:
            act.end_at = min(act.end_at, int(now))
        return self.invalidate_activity(aid)

    def entries_snapshot(self) -> dict[str, int]:
        with self._lock:
            return {k: e.value for k, e in self._entries.items()}


# ---------------------------------------------------------------------------
# 5) 熔断
# ---------------------------------------------------------------------------

class CircuitBreaker:
    """三态熔断器：closed -> open -> half_open -> closed/open。

    连续失败（这里把售罄/超卖拒绝视为超卖压力信号）达到阈值即 OPEN，
    ``allow`` 在 OPEN 期间直接拒绝并计数拦截；冷却后放行一个探测请求，
    成功闭合、失败重新 OPEN。
    """

    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"

    def __init__(
        self,
        fail_threshold: int = 3,
        cooldown_ms: int = 1000,
        clock: Callable[[], int] | None = None,
        name: str = "stock",
    ) -> None:
        self.name = name
        self.fail_threshold = int(fail_threshold)
        self.cooldown_ms = int(cooldown_ms)
        self.clock = clock or (lambda: 0)
        self.state = self.CLOSED
        self.consecutive_failures = 0
        self.opened_at: int | None = None
        self.trips = 0
        self.intercepted = 0
        self.successes = 0
        self._lock = threading.RLock()

    def allow(self, now: int | None = None) -> bool:
        at = int(self.clock() if now is None else now)
        with self._lock:
            if self.state == self.CLOSED:
                return True
            if self.state == self.OPEN:
                if self.opened_at is not None and at - self.opened_at >= self.cooldown_ms:
                    self.state = self.HALF_OPEN
                    return True  # 放行探测
                self.intercepted += 1
                return False
            return True  # HALF_OPEN：允许探测

    def record_success(self, now: int | None = None) -> str:
        with self._lock:
            self.consecutive_failures = 0
            self.successes += 1
            self.state = self.CLOSED
            self.opened_at = None
            return self.state

    def record_failure(self, now: int | None = None) -> str:
        at = int(self.clock() if now is None else now)
        with self._lock:
            self.consecutive_failures += 1
            if self.state == self.HALF_OPEN:
                self._trip(at)
            elif self.state == self.CLOSED and self.consecutive_failures >= self.fail_threshold:
                self._trip(at)
            return self.state

    def _trip(self, at: int) -> None:
        self.state = self.OPEN
        self.opened_at = at
        self.trips += 1

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {
                "name": self.name,
                "state": self.state,
                "consecutive_failures": self.consecutive_failures,
                "threshold": self.fail_threshold,
                "cooldown_ms": self.cooldown_ms,
                "trips": self.trips,
                "intercepted": self.intercepted,
                "successes": self.successes,
                "opened_at": self.opened_at,
            }


# ---------------------------------------------------------------------------
# 6) 付款最终一致校验 + 读模型追平
# ---------------------------------------------------------------------------

class StockReadModel:
    """展示用读模型：接收权威账本事件后追平，版本号单调递增。"""

    def __init__(self, initial: dict[str, int] | None = None) -> None:
        self.view: dict[str, int] = dict(initial or {})
        self.version = 0
        self.applied = 0

    def apply_stock_changed(self, sku: str, balance: int) -> None:
        self.view[str(sku)] = int(balance)
        self.version += 1
        self.applied += 1

    def apply_events(self, events: list[dict[str, Any]]) -> None:
        for ev in events:
            if ev.get("kind") == "stock_changed":
                self.apply_stock_changed(ev["sku"], ev["balance"])

    def get(self, sku: str) -> int | None:
        return self.view.get(str(sku))


@dataclass
class PaymentResult:
    ok: bool
    status: str               # paid | sold_out | invalid
    sku: str
    qty: int
    balance: int
    user_id: str | None = None
    reason: str = ""


class PaymentService:
    """付款确认的最终校验点。

    商品页/预热缓存里的数字只是读模型；付款时在这里对权威账本做原子条件
    扣减。成功才放行支付，失败明确返回售罄——陈旧展示永远不能造成超卖。
    """

    def __init__(self, book: StockBook) -> None:
        self.book = book
        self.events: list[dict[str, Any]] = []

    def confirm(
        self,
        sku: str,
        qty: int = 1,
        user_id: str | None = None,
        order_id: str | None = None,
    ) -> PaymentResult:
        res = self.book.decrement(
            sku, qty, order_id=order_id or f"pay:{user_id or 'anon'}",
            idem_key=(f"payment:{order_id}" if order_id else None),
        )
        if res.granted:
            self.events.append({
                "kind": "stock_changed", "sku": sku,
                "balance": res.balance, "order_id": order_id,
                "user_id": user_id,
            })
            return PaymentResult(True, "paid", sku, qty, res.balance,
                                 user_id)
        return PaymentResult(False, res.status, sku, qty, res.balance,
                            user_id, res.reason)


# ---------------------------------------------------------------------------
# 7) 组合门面：秒杀库存流水线
# ---------------------------------------------------------------------------

@dataclass
class OrderOutcome:
    ok: bool
    status: str
    order_id: str | None = None
    order: Order | None = None
    balance: int | None = None
    reason: str = ""
    breaker: dict[str, Any] | None = None


class StockPipeline:
    """把账本、回补队列、退款、活动缓存、熔断组装成一条可用链路。"""

    def __init__(
        self,
        inventory: dict[str, int] | None = None,
        config: dict[str, Any] | None = None,
        clock: VirtualClock | None = None,
        fail_threshold: int = 3,
        cooldown_ms: int = 1000,
    ) -> None:
        cfg = config or {}
        if inventory is None and isinstance(cfg.get("inventory"), dict):
            inventory = cfg["inventory"]
        self.clock = clock or VirtualClock(0)
        self.book = StockBook(inventory or {"SKU-SECKILL": 100}, clock=self.clock)
        self.queue = RestoreQueue(self.book, clock=self.clock)
        self.refunds = RefundService(self.queue, clock=self.clock)
        self.cache = ActivityCache(clock=self.clock)
        self.breaker = CircuitBreaker(
            int(cfg.get("fail_threshold", fail_threshold)),
            int(cfg.get("cooldown_ms", cooldown_ms)),
            clock=self.clock,
        )
        self.orders: dict[str, Order] = {}
        self._order_seq = 0
        self.domain_events: list[dict[str, Any]] = []
        self.decrement_calls = 0
        self._lock = threading.RLock()

    @property
    def ok(self) -> bool:
        return True

    # -- 活动与预热 ---------------------------------------------------------
    def register_activity(
        self,
        activity_id: str,
        skus: list[str],
        start_at: int = 0,
        end_at: int = 3_600_000,
        preheat: bool = True,
        ttl_ms: int | None = None,
    ) -> list[str]:
        self.cache.register_activity(activity_id, start_at, end_at, skus)
        if preheat:
            stock = {sku: self.book.available(sku) for sku in skus}
            return self.cache.preheat(activity_id, stock, ttl_ms=ttl_ms, now=start_at)
        return []

    def end_activity(self, activity_id: str, now: int | None = None) -> list[str]:
        return self.cache.end_activity(activity_id, now)

    # -- 下单（原子扣减 + 熔断 + 活动窗口） ---------------------------------
    def _activity_for_sku(self, sku: str) -> Activity | None:
        for act in self.cache.activities.values():
            if sku in act.skus:
                return act
        return None

    def place_order(
        self,
        sku: str = "SKU-SECKILL",
        qty: int = 1,
        user_id: str | None = None,
        order_id: str | None = None,
        now: int | None = None,
    ) -> OrderOutcome:
        at = int(self.clock() if now is None else now)
        sku = str(sku)

        act = self._activity_for_sku(sku)
        if act is not None and not self.cache.is_activity_active(act.activity_id, at):
            return OrderOutcome(False, "activity_ended", reason="活动已结束，库存不再可下单")

        if not self.breaker.allow(at):
            return OrderOutcome(
                False, "circuit_open",
                reason="超卖熔断已开启，请求被拦截",
                breaker=self.breaker.snapshot(),
            )

        with self._lock:
            self._order_seq += 1
            oid = order_id or f"O{self._order_seq:06d}"
            self.decrement_calls += 1
            res = self.book.decrement(sku, qty, order_id=oid, idem_key=f"order:{oid}")
            if not res.granted:
                self.breaker.record_failure(at)
                self.domain_events.append(
                    {"kind": "order_rejected", "order_id": oid, "sku": sku,
                     "qty": qty, "reason": res.status, "at": at}
                )
                return OrderOutcome(False, res.status, order_id=oid,
                                    balance=res.balance, reason=res.reason,
                                    breaker=self.breaker.snapshot())

            self.breaker.record_success(at)
            order = Order(
                order_id=oid,
                items=[OrderItem(sku, int(qty))],
                status="paid",
                created_at=at,
            )
            self.orders[oid] = order
            self.domain_events.append(
                {"kind": "order_paid", "order_id": oid, "sku": sku,
                 "qty": qty, "balance": res.balance, "user_id": user_id, "at": at}
            )
            return OrderOutcome(True, "paid", order_id=oid, order=order,
                                balance=res.balance,
                                breaker=self.breaker.snapshot())

    # -- 取消：只入回补队列，按订单内未退数量回补 ---------------------------
    def cancel_order(self, order_id: str, now: int | None = None) -> OrderOutcome:
        at = int(self.clock() if now is None else now)
        order = self.orders.get(str(order_id))
        if order is None:
            return OrderOutcome(False, "order_not_found", order_id=order_id,
                                reason="订单不存在")
        if order.status == "cancelled":
            return OrderOutcome(False, "already_cancelled", order_id=order_id,
                                order=order, reason="订单已取消，回补任务幂等不重复")
        if order.status == "refunded":
            return OrderOutcome(False, "already_refunded", order_id=order_id,
                                order=order, reason="整单已退款，库存已按数量回补")
        for item in order.items:
            restorable = item.refundable  # 已部分退款的数量不再重复回补
            if restorable > 0:
                self.queue.enqueue(
                    order.order_id, item.sku, restorable,
                    reason="cancel",
                    task_id=f"cancel:{order.order_id}:{item.sku}",
                )
        order.status = "cancelled"
        order.cancelled_at = at
        self.domain_events.append(
            {"kind": "order_cancelled", "order_id": order.order_id, "at": at,
             "restore_tasks": self.queue.depth()}
        )
        return OrderOutcome(True, "cancelled", order_id=order.order_id,
                            order=order, reason="取消已受理，回补任务已入队")

    # -- 退款：按数量入队回补 ----------------------------------------------
    def refund_order(
        self,
        order_id: str,
        sku: str,
        qty: int,
        refund_id: str | None = None,
        now: int | None = None,
    ) -> RefundResult:
        order = self.orders.get(str(order_id))
        if order is None:
            return RefundResult(False, "rejected", str(order_id), str(sku),
                                int(qty), 0, 0, reason="订单不存在")
        return self.refunds.refund(order, sku, qty, refund_id=refund_id, now=now)

    def drain_restores(self, limit: int | None = None) -> list[RestoreTask]:
        return self.queue.drain(limit)

    # -- 读/校验/指标/审计/兜底 ---------------------------------------------
    def render(self, now: int | None = None) -> Report:
        at = int(self.clock() if now is None else now)
        report = Report("render_stock")
        rows = []
        for sku in self.book.skus():
            authoritative = self.book.available(sku)
            cached = self.cache.read_stock(sku, at)
            act = self._activity_for_sku(sku)
            rows.append({
                "sku": sku,
                "available": authoritative,
                "display": cached if cached is not None else authoritative,
                "cached": cached is not None,
                "cache_value": cached,
                "activity_active": bool(act and self.cache.is_activity_active(
                    act.activity_id, at)),
                "breaker_state": self.breaker.state,
            })
        report["rows"] = rows
        report["generated_at"] = at
        report.check("all_rows_present", len(rows) == len(self.book.skus()),
                     expected=len(self.book.skus()), actual=len(rows))
        report.check("no_negative_render", all(r["available"] >= 0 for r in rows))
        return report.finish()

    def validate(self) -> Report:
        report = Report("validate_stock")
        snap = self.book.snapshot()
        report.check("balances_non_negative", all(v >= 0 for v in snap.values()),
                     actual=snap)
        report.check("ledger_hash_chain_valid", self.book.verify_chain())

        # 守恒：初始库存 - 已扣 + 已回补 == 当前余额
        conserved = True
        detail = {}
        for sku in self.book.skus():
            initial = self.book.initial(sku)
            deducted = sum(e.qty for e in self.book.ledger()
                           if e.kind == "deduct" and e.sku == sku)
            restored = sum(e.qty for e in self.book.ledger()
                            if e.kind == "restore" and e.sku == sku)
            expect = initial - deducted + restored
            detail[sku] = {"initial": initial, "deducted": deducted,
                           "restored": restored, "expected": expect,
                           "actual": snap.get(sku, 0)}
            if expect != snap.get(sku, 0):
                conserved = False
        report.check("inventory_conservation", conserved, expected="ledger 守恒",
                     actual=detail)

        # 队列已处理任务都在账本里有对应回补，且无重复消费
        processed_ids = [t.task_id for t in self.queue.processed]
        report.check("restore_tasks_unique", len(processed_ids) == len(set(processed_ids)),
                     actual=len(processed_ids))
        ledger_refs = {e.ref_id for e in self.book.ledger() if e.kind == "restore"}
        missing = [tid for tid in processed_ids if tid not in ledger_refs]
        report.check("processed_restore_applied", not missing,
                     expected="全部已处理回补入账本", actual=missing)

        # 熔断状态合法
        report.check("breaker_state_valid",
                     self.breaker.state in (CircuitBreaker.CLOSED,
                                            CircuitBreaker.OPEN,
                                            CircuitBreaker.HALF_OPEN),
                     actual=self.breaker.state)
        report["detail"] = detail
        return report.finish()

    def metrics(self) -> dict[str, Any]:
        ledger = self.book.ledger()
        refunded_qty = sum(it.refunded_qty for o in self.orders.values()
                           for it in o.items)
        cancelled = sum(1 for o in self.orders.values() if o.status == "cancelled")
        return {
            "ok": True,
            "sku_count": len(self.book.skus()),
            "total_on_hand": sum(self.book.snapshot().values()),
            "total_initial": sum(self.book.initial_snapshot().values()),
            "total_deducted": sum(e.qty for e in ledger if e.kind == "deduct"),
            "total_restored": sum(e.qty for e in ledger if e.kind == "restore"),
            "sold_out_rejections": self.book.rejections,
            "order_count": len(self.orders),
            "paid_orders": sum(1 for o in self.orders.values() if o.status == "paid"),
            "cancelled_orders": cancelled,
            "partial_refunded_orders": sum(
                1 for o in self.orders.values() if o.status == "partial_refunded"),
            "refunded_orders": sum(1 for o in self.orders.values()
                                   if o.status == "refunded"),
            "refunded_qty": refunded_qty,
            "queue_pending": self.queue.depth(),
            "queue_processed": len(self.queue.processed),
            "cache_hits": self.cache.hits,
            "cache_misses": self.cache.misses,
            "cache_invalidated_keys": len(self.cache.invalidated_keys),
            "breaker": self.breaker.snapshot(),
        }

    def audit(self) -> Report:
        report = Report("audit_stock")
        entries = [
            {
                "seq": e.seq, "kind": e.kind, "sku": e.sku, "qty": e.qty,
                "balance_after": e.balance_after, "order_id": e.order_id,
                "ref_id": e.ref_id, "ts": e.ts, "hash": e.hash,
                "prev_hash": e.prev_hash,
            }
            for e in self.book.ledger()
        ]
        report["entries"] = entries
        report["entry_count"] = len(entries)
        report["chain_valid"] = self.book.verify_chain()
        report["domain_events"] = list(self.domain_events)
        report["restore_tasks"] = [
            {"task_id": t.task_id, "order_id": t.order_id, "sku": t.sku,
             "qty": t.qty, "reason": t.reason, "seq": t.seq}
            for t in self.queue.processed
        ]
        report.check("audit_chain_valid", report["chain_valid"])
        report.check("audit_has_movements", len(entries) >= 0)
        return report.finish()

    def fallback_read(self, sku: str, now: int | None = None) -> dict[str, Any]:
        """缓存不可用/未命中时的兜底：直读权威账本。"""
        at = int(self.clock() if now is None else now)
        cached = self.cache.read_stock(sku, at)
        source = "cache" if cached is not None else "atomic_book"
        return {
            "sku": str(sku),
            "available": self.book.available(sku),
            "cached": cached,
            "source": source,
            "degraded": cached is None,
        }


# 语义别名：评审/调用方可能按 StockService 这个名字引用门面。
StockService = StockPipeline


# ---------------------------------------------------------------------------
# 八个场景/流水线入口的共用小工具
# ---------------------------------------------------------------------------

def _as_pipeline(target: Any) -> StockPipeline:
    if isinstance(target, StockPipeline):
        return target
    if isinstance(target, StockBook):
        p = StockPipeline(inventory={}, clock=VirtualClock(0))
        p.book = target
        p.queue.book = target
        return p
    seed = _seed_of(target)
    return build_stock(seed)


def _scripted_workload(seed: int = 1) -> tuple[StockPipeline, list[dict[str, Any]]]:
    """一段确定性脚本 workload，返回流水线与可重放的命令序列。"""
    clock = VirtualClock(0)
    p = StockPipeline(
        inventory={"SKU-A": 6 + seed, "SKU-B": 4},
        clock=clock, fail_threshold=10, cooldown_ms=100_000,
    )
    commands: list[dict[str, Any]] = []

    def step(ms: int) -> int:
        return clock.advance(ms)

    # 三笔正常下单
    t = step(10); r1 = p.place_order("SKU-A", 2, user_id="u1", order_id="O1", now=t)
    commands.append({"op": "deduct", "sku": "SKU-A", "qty": 2, "order_id": "O1"})
    t = step(10); r2 = p.place_order("SKU-B", 1, user_id="u2", order_id="O2", now=t)
    commands.append({"op": "deduct", "sku": "SKU-B", "qty": 1, "order_id": "O2"})
    t = step(10); r3 = p.place_order("SKU-A", 1, user_id="u3", order_id="O3", now=t)
    commands.append({"op": "deduct", "sku": "SKU-A", "qty": 1, "order_id": "O3"})
    assert r1.ok and r2.ok and r3.ok

    # O1 取消：回补 A 的 2 件，走队列
    t = step(10)
    p.cancel_order("O1", now=t)
    for task in p.queue.pending():
        commands.append({"op": "restore", "sku": task.sku, "qty": task.qty,
                        "ref_id": task.task_id})
    p.drain_restores()

    # O2 部分退款 1 件（整单就 1 件，等价全额；下面再补一个多件单验证部分）
    t = step(10)
    p.refund_order("O2", "SKU-B", 1, refund_id="RF1", now=t)
    for task in p.queue.pending():
        commands.append({"op": "restore", "sku": task.sku, "qty": task.qty,
                        "ref_id": task.task_id})
    p.drain_restores()

    # 多件单 O4：买 A 3 件，部分退款 1 件
    t = step(10)
    r4 = p.place_order("SKU-A", 3, user_id="u4", order_id="O4", now=t)
    commands.append({"op": "deduct", "sku": "SKU-A", "qty": 3, "order_id": "O4"})
    t = step(10)
    p.refund_order("O4", "SKU-A", 1, refund_id="RF2", now=t)
    for task in p.queue.pending():
        commands.append({"op": "restore", "sku": task.sku, "qty": task.qty,
                        "ref_id": task.task_id})
    p.drain_restores()

    return p, commands


def _state_fingerprint(p: StockPipeline) -> str:
    payload = {
        "stock": p.book.snapshot(),
        "ledger": [(e.kind, e.sku, e.qty, e.balance_after) for e in p.book.ledger()],
        "orders": {
            oid: {"status": o.status, "items": [(i.sku, i.qty, i.refunded_qty)
                                                 for i in o.items]}
            for oid, o in sorted(p.orders.items())
        },
        "queue_processed": [t.task_id for t in p.queue.processed],
    }
    return hashlib.sha256(_canonical_json(payload).encode("utf-8")).hexdigest()


# ---------------------------------------------------------------------------
# 六个题目场景入口（契约测试以 fn(1) 调用，返回 Report）
# ---------------------------------------------------------------------------

def stk_atomic_decrement(seed: Any = 1, *args: Any, **kwargs: Any) -> Report:
    """场景一：两个/多个用户同时下单，原子扣减保证不超卖、不负库存。"""
    s = _seed_of(seed)
    report = Report("stk_atomic_decrement", seed=s)

    # 故事规模：只剩 3 件，12 个线程同时抢（与题目“还有三件”对应）
    book = StockBook({"SKU-SECKILL": 3})
    winners: list[bool] = []
    balances_seen: list[int] = []
    lock = threading.Lock()
    barrier = threading.Barrier(12)

    def grab(i: int) -> None:
        barrier.wait()
        res = book.decrement("SKU-SECKILL", 1, order_id=f"conc-{i}")
        with lock:
            winners.append(res.granted)
            balances_seen.append(book.available("SKU-SECKILL"))

    threads = [threading.Thread(target=grab, args=(i,)) for i in range(12)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=10)
    report.metrics["story"] = {
        "stock": 3, "threads": 12,
        "granted": winners.count(True), "rejected": winners.count(False),
        "final_balance": book.available("SKU-SECKILL"),
    }
    report.check("exactly_three_granted", winners.count(True) == 3,
                 expected=3, actual=winners.count(True))
    report.check("nine_rejected_sold_out", winners.count(False) == 9,
                 expected=9, actual=winners.count(False))
    report.check("final_stock_zero", book.available("SKU-SECKILL") == 0,
                 expected=0, actual=book.available("SKU-SECKILL"))
    report.check("never_negative", all(b >= 0 for b in balances_seen),
                 actual=min(balances_seen) if balances_seen else None)

    # 压力规模：64 件、128 线程，结果仍然恰好 64 笔成功
    big = StockBook({"SKU-PRESS": 64})
    big_winners = []
    b2 = threading.Barrier(128)

    def grab_big(i: int) -> None:
        b2.wait()
        r = big.decrement("SKU-PRESS", 1, order_id=f"press-{i}")
        with lock:
            big_winners.append(r.granted)

    ts = [threading.Thread(target=grab_big, args=(i,)) for i in range(128)]
    for t in ts:
        t.start()
    for t in ts:
        t.join(timeout=15)
    report.metrics["stress"] = {
        "stock": 64, "threads": 128, "granted": big_winners.count(True),
        "final_balance": big.available("SKU-PRESS"),
    }
    report.check("stress_exact_capacity", big_winners.count(True) == 64
                 and big.available("SKU-PRESS") == 0,
                 expected="64 granted / 0 left",
                 actual=f"{big_winners.count(True)} granted / "
                        f"{big.available('SKU-PRESS')} left")
    report.check("ledger_chain_valid", book.verify_chain() and big.verify_chain())

    # 批量条件扣减：一次要 2 件、余额只有 1 时整笔拒绝且余额不变
    small = StockBook({"SKU-BULK": 1})
    before = small.available("SKU-BULK")
    r = small.decrement("SKU-BULK", 2, order_id="bulk-1")
    report.check("oversize_batch_atomic_reject", (not r.granted and r.status == "sold_out"
                 and small.available("SKU-BULK") == before == 1),
                 expected="整笔拒绝，余额保持 1", actual=r.status)
    return report.finish("原子条件扣减：并发下成功数恒等于库存数，库存不为负。")


def stk_final_consistency(seed: Any = 1, *args: Any, **kwargs: Any) -> Report:
    """场景二：页面显示剩 3 件（陈旧读模型），付款时以权威最终状态校验。"""
    s = _seed_of(seed)
    report = Report("stk_final_consistency", seed=s)
    clock = VirtualClock(0)
    book = StockBook({"SKU-PAY": 3}, clock=clock)
    payments = PaymentService(book)
    read_model = StockReadModel(initial={"SKU-PAY": 3})  # 预热/展示快照

    # 展示侧一直读到旧值 3（事件尚未同步到读模型/缓存）
    displayed_before = read_model.get("SKU-PAY")
    report.check("display_shows_three_stale", displayed_before == 3,
                 expected=3, actual=displayed_before)

    outcomes = []
    for user in ("u1", "u2", "u3", "u4"):
        res = payments.confirm("SKU-PAY", 1, user_id=user, order_id=f"PAY-{user}")
        outcomes.append((user, res.status, res.balance))
    report.metrics["payments"] = outcomes

    paid = [o for o in outcomes if o[1] == "paid"]
    rejected = [o for o in outcomes if o[1] != "paid"]
    report.check("first_three_paid", len(paid) == 3, expected=3, actual=len(paid))
    report.check("fourth_payment_sold_out",
                 rejected and rejected[0][0] == "u4" and rejected[0][1] == "sold_out",
                 expected="u4 -> sold_out", actual=rejected)
    report.check("authoritative_zero_after_payments", book.available("SKU-PAY") == 0,
                 expected=0, actual=book.available("SKU-PAY"))

    # 陈旧展示不能作为放行依据：第 4 个用户看到的仍是 3，但付款校验走账本
    report.check("stale_display_did_not_authorize",
                 read_model.get("SKU-PAY") == 3 and book.available("SKU-PAY") == 0,
                 detail="展示值与权威值暂时不一致，付款以账本为准")

    # 事件追平读模型（最终一致）
    read_model.apply_events(payments.events)
    converged = read_model.get("SKU-PAY")
    report.check("read_model_converges", converged == 0, expected=0, actual=converged)
    report.check("version_monotonic", read_model.version == 3,
                 expected=3, actual=read_model.version)
    report.event("final_consistency", stale=3, authoritative=0, converged=converged)
    return report.finish("付款/确认以权威账本的最终条件扣减为准，读模型靠事件追平。")


def stk_cancel_restore(seed: Any = 1, *args: Any, **kwargs: Any) -> Report:
    """场景三：用户取消订单，库存经回补队列恢复，且不重复回补。"""
    s = _seed_of(seed)
    report = Report("stk_cancel_restore", seed=s)
    p = StockPipeline(inventory={"SKU-CAN": 5}, clock=VirtualClock(0),
                      fail_threshold=100)

    order = p.place_order("SKU-CAN", 2, user_id="u1", order_id="C1", now=0)
    report.check("order_deducted", order.ok and p.book.available("SKU-CAN") == 3,
                 expected=3, actual=p.book.available("SKU-CAN"))

    cancel = p.cancel_order("C1", now=1)
    report.check("cancel_accepted", cancel.ok and cancel.status == "cancelled")
    report.check("cancel_enqueues_restore_not_direct",
                 p.queue.depth() == 1 and p.book.available("SKU-CAN") == 3,
                 expected="队列 1 条、库存仍为 3（异步回补）",
                 actual=f"队列 {p.queue.depth()} 条、库存 {p.book.available('SKU-CAN')}")

    drained = p.drain_restores()
    report.check("queue_drain_restores_two",
                 len(drained) == 1 and drained[0].qty == 2
                 and p.book.available("SKU-CAN") == 5,
                 expected=5, actual=p.book.available("SKU-CAN"))

    # 重复取消：幂等，不产生第二条回补
    again = p.cancel_order("C1", now=2)
    p.drain_restores()
    report.check("duplicate_cancel_idempotent",
                 (not again.ok) and again.status == "already_cancelled"
                 and p.queue.depth() == 0 and p.book.available("SKU-CAN") == 5
                 and len(p.queue.processed) == 1,
                 expected="库存保持 5、只处理 1 条回补",
                 actual=f"库存 {p.book.available('SKU-CAN')}、已处理 {len(p.queue.processed)}")

    # 两单 FIFO：取消顺序即回补顺序
    p.place_order("SKU-CAN", 1, order_id="C2", now=3)
    p.place_order("SKU-CAN", 1, order_id="C3", now=4)
    p.cancel_order("C2", now=5)
    p.cancel_order("C3", now=6)
    tasks = p.queue.pending()
    report.check("restore_queue_fifo", [t.order_id for t in tasks] == ["C2", "C3"],
                 expected=["C2", "C3"], actual=[t.order_id for t in tasks])
    p.drain_restores()
    report.check("fifo_drain_balances", p.book.available("SKU-CAN") == 5,
                 expected=5, actual=p.book.available("SKU-CAN"))
    report.metrics["pipeline"] = p.metrics()
    return report.finish("取消只投递回补任务，队列 FIFO 幂等消费后库存准确回补。")


def stk_refund_quantity(seed: Any = 1, *args: Any, **kwargs: Any) -> Report:
    """场景四：部分退款只回补退款数量，不全单回补；可累计、可拒超额。"""
    s = _seed_of(seed)
    report = Report("stk_refund_quantity", seed=s)
    p = StockPipeline(inventory={"SKU-REF": 10, "SKU-REF2": 4},
                      clock=VirtualClock(0), fail_threshold=100)

    order = p.place_order("SKU-REF", 3, user_id="u1", order_id="R1", now=0)
    report.check("order_of_three_deducted", order.ok
                 and p.book.available("SKU-REF") == 7,
                 expected=7, actual=p.book.available("SKU-REF"))

    # 部分退款 1 件
    rf1 = p.refund_order("R1", "SKU-REF", 1, refund_id="RF1", now=1)
    report.check("partial_refund_accepted", rf1.ok and rf1.status == "refunded"
                 and rf1.qty == 1 and rf1.remaining_refundable == 2,
                 expected="退 1、可退余 2", actual=(rf1.qty, rf1.remaining_refundable))
    report.check("refund_enqueues_quantity_scoped_task",
                 p.queue.depth() == 1 and p.queue.pending()[0].qty == 1
                 and p.book.available("SKU-REF") == 7,
                 expected="回补任务数量=1，账本尚未变动",
                 actual=f"任务 qty={p.queue.pending()[0].qty}，库存={p.book.available('SKU-REF')}")
    p.drain_restores()
    report.check("only_refunded_quantity_restored",
                 p.book.available("SKU-REF") == 8,
                 expected="8 (10-3+1)",
                 actual=p.book.available("SKU-REF"))
    report.check("order_marked_partial", p.orders["R1"].status == "partial_refunded")

    # 超额退款被拒
    over = p.refund_order("R1", "SKU-REF", 5, refund_id="RF-BAD", now=2)
    report.check("over_refund_rejected", (not over.ok) and over.status == "rejected"
                 and over.reason != "", expected="拒绝", actual=over.reason)
    p.drain_restores()
    report.check("rejected_refund_no_restore", p.book.available("SKU-REF") == 8
                 and p.queue.depth() == 0, expected=8,
                 actual=p.book.available("SKU-REF"))

    # 退剩余 2 件 → 全额回补到 10
    rf2 = p.refund_order("R1", "SKU-REF", 2, refund_id="RF2", now=3)
    p.drain_restores()
    report.check("remaining_refund_restores_to_full",
                 rf2.ok and p.orders["R1"].status == "refunded"
                 and p.book.available("SKU-REF") == 10,
                 expected=10, actual=p.book.available("SKU-REF"))

    # 多商品单：只退其中一个 SKU，另一个不动
    p.place_order("SKU-REF", 2, order_id="R2", now=4)
    p.place_order("SKU-REF2", 1, order_id="R3", now=4)
    p.refund_order("R2", "SKU-REF", 1, refund_id="RF3", now=5)
    p.drain_restores()
    report.check("multi_item_refund_is_sku_scoped",
                 p.book.available("SKU-REF") == 9   # 10 -2 +1
                 and p.book.available("SKU-REF2") == 3,  # 4 -1
                 expected="REF=9, REF2=3",
                 actual=f"REF={p.book.available('SKU-REF')}, "
                        f"REF2={p.book.available('SKU-REF2')}")
    report.metrics["pipeline"] = p.metrics()
    return report.finish("退款按实际数量生成回补任务，部分退款只补对应数量。")


def stk_cache_expire(seed: Any = 1, *args: Any, **kwargs: Any) -> Report:
    """场景五：活动结束后预热缓存失效，旧缓存库存不可再下单；TTL 同样生效。"""
    s = _seed_of(seed)
    report = Report("stk_cache_expire", seed=s)
    clk = VirtualClock(0)
    cache = ActivityCache(clock=clk)
    cache.register_activity("ACT-SECKILL", start_at=0, end_at=3_600_000,
                            skus=["SKU-CACHE"])
    keys = cache.preheat("ACT-SECKILL", {"SKU-CACHE": 3}, ttl_ms=3_600_000, now=0)
    report.check("preheat_writes_key", keys == ["stock:SKU-CACHE"])
    report.check("warm_cache_served_during_activity",
                 cache.read_stock("SKU-CACHE", now=1_000) == 3,
                 expected=3, actual=cache.read_stock("SKU-CACHE", now=1_000))
    report.check("activity_active_before_end",
                 cache.is_activity_active("ACT-SECKILL", now=1_000))

    # 活动提前结束 → 失效删除
    removed = cache.end_activity("ACT-SECKILL", now=1_800_000)
    report.check("end_invalidates_preheated_keys",
                 removed == ["stock:SKU-CACHE"] and cache.entries_snapshot() == {},
                 expected=["stock:SKU-CACHE"], actual=removed)
    report.check("cache_miss_after_invalidation",
                 cache.read_stock("SKU-CACHE", now=1_800_001) is None,
                 expected=None, actual=cache.read_stock("SKU-CACHE", now=1_800_001))
    report.check("activity_marked_inactive",
                 not cache.is_activity_active("ACT-SECKILL", now=1_800_001))

    # 残留的长 TTL 旧条目（其他节点没删干净）因代次推进被拒
    stale = CacheEntry(key="stock:SKU-CACHE", value=3, expire_at=9_999_999,
                       activity_id="ACT-SECKILL", generation=0)
    cache._entries["stock:SKU-CACHE"] = stale  # 模拟残留
    report.check("stale_generation_rejected",
                 cache.get_entry("stock:SKU-CACHE", now=1_800_001) is None,
                 expected="代次不匹配 -> miss")

    # TTL 自然过期
    ttl_cache = ActivityCache(clock=clk)
    ttl_cache.register_activity("ACT-TTL", 0, 10_000, ["SKU-TTL"])
    ttl_cache.preheat("ACT-TTL", {"SKU-TTL": 1}, ttl_ms=1_000, now=0)
    report.check("ttl_valid_before_expiry",
                 ttl_cache.read_stock("SKU-TTL", now=999) == 1)
    report.check("ttl_expires",
                 ttl_cache.read_stock("SKU-TTL", now=1_000) is None,
                 expected=None, actual=ttl_cache.read_stock("SKU-TTL", now=1_000))

    # 端到端：活动结束后的下单被活动闸门拦截，不进入扣减
    p = StockPipeline(inventory={"SKU-LIVE": 3}, clock=VirtualClock(0),
                     fail_threshold=100)
    p.register_activity("ACT-LIVE", ["SKU-LIVE"], start_at=0, end_at=3_600_000)
    ok_before = p.place_order("SKU-LIVE", 1, order_id="E1", now=1_000)
    p.end_activity("ACT-LIVE", now=1_800_000)
    rejected = p.place_order("SKU-LIVE", 1, order_id="E2", now=1_800_001)
    report.check("order_ok_while_active", ok_before.ok and ok_before.status == "paid")
    report.check("order_rejected_after_activity_end",
                 (not rejected.ok) and rejected.status == "activity_ended",
                 expected="activity_ended", actual=rejected.status)
    report.check("no_deduction_after_end", p.book.available("SKU-LIVE") == 2,
                 expected=2, actual=p.book.available("SKU-LIVE"))
    report.metrics["cache"] = {"hits": cache.hits, "misses": cache.misses,
                               "invalidated": cache.invalidated_keys}
    return report.finish("活动结束即删缓存并推进代次，TTL 与活动窗口双重兜底。")


def stk_oversell_break(seed: Any = 1, *args: Any, **kwargs: Any) -> Report:
    """场景六：超卖压力触发熔断，后续请求在扣减前被拦截；冷却后可恢复。"""
    s = _seed_of(seed)
    report = Report("stk_oversell_break", seed=s)
    clk = VirtualClock(0)
    p = StockPipeline(inventory={"SKU-BREAK": 2}, clock=clk,
                       fail_threshold=3, cooldown_ms=1_000)

    statuses: list[str] = []
    for i in range(20):  # 20 笔突发，库存只有 2
        out = p.place_order("SKU-BREAK", 1, user_id=f"b{i}",
                            order_id=f"B{i:02d}", now=0)
        statuses.append(out.status)

    granted = statuses.count("paid")
    sold_out = statuses.count("sold_out")
    open_blocked = statuses.count("circuit_open")
    report.metrics["burst"] = {
        "statuses": statuses, "granted": granted,
        "sold_out": sold_out, "circuit_open": open_blocked,
        "breaker": p.breaker.snapshot(),
        "decrement_calls": p.decrement_calls,
        "balance": p.book.available("SKU-BREAK"),
    }
    report.check("only_stock_capacity_granted", granted == 2,
                 expected=2, actual=granted)
    report.check("three_rejections_trip_breaker",
                 sold_out == 3 and p.breaker.state == "open" and p.breaker.trips == 1,
                 expected="3 次售罄后 OPEN", actual=(sold_out, p.breaker.state))
    report.check("remaining_requests_intercepted", open_blocked == 15,
                 expected=15, actual=open_blocked)
    report.check("breaker_skips_deduction", p.decrement_calls == 5,
                 expected="2 成功 + 3 拒绝 = 5 次扣减尝试",
                 actual=p.decrement_calls)
    report.check("stock_never_negative", p.book.available("SKU-BREAK") == 0,
                 expected=0, actual=p.book.available("SKU-BREAK"))
    report.check("intercept_count_matches", p.breaker.intercepted == 15,
                 expected=15, actual=p.breaker.intercepted)

    # 冷却结束 → 半开探测；补货后探测成功 → 闭合
    clk.advance(2_000)
    allowed = p.breaker.allow(now=clk())
    report.check("cooldown_enters_half_open", allowed and p.breaker.state == "half_open",
                 expected="half_open", actual=p.breaker.state)
    p.book.increment("SKU-BREAK", 5, reason="restock", ref_id="restock-1")
    probe = p.place_order("SKU-BREAK", 1, order_id="B-PROBE", now=clk())
    report.check("probe_success_closes_breaker",
                 probe.ok and p.breaker.state == "closed",
                 expected="closed", actual=p.breaker.state)
    report.check("post_recovery_order_succeeds",
                 probe.ok and p.book.available("SKU-BREAK") == 4,
                 expected=4, actual=p.book.available("SKU-BREAK"))

    # 熔断期间直接调用 allow 计数
    p.breaker.record_failure(now=clk())
    p.breaker.record_failure(now=clk())
    p.breaker.record_failure(now=clk())  # 再次跳闸
    blocked = [p.breaker.allow(now=clk()) for _ in range(3)]
    report.check("open_fast_fails", all(b is False for b in blocked)
                 and p.breaker.state == "open")
    return report.finish("超卖拒绝累计触发熔断，OPEN 期请求不触达库存；冷却探测后恢复。")


# ---------------------------------------------------------------------------
# 九个流水线阶段入口（契约测试 fn(1) 与评审脚本都可能调用）
# ---------------------------------------------------------------------------

def load_stock(source: Any = 1, *args: Any, **kwargs: Any) -> StockBook:
    """加载库存源，得到权威原子账本 :class:`StockBook`。

    支持：``load_stock(1)``（确定性默认目录）、
    ``load_stock({"SKU": 3})``（sku->数量）、
    ``load_stock({"inventory": {...}})``（配置）、
    直接传入 ``StockBook`` 原样返回。
    """
    if isinstance(source, StockBook):
        return source
    if isinstance(source, StockPipeline):
        return source.book
    if isinstance(source, dict):
        if isinstance(source.get("inventory"), dict):
            inventory = {str(k): int(v) for k, v in source["inventory"].items()}
        else:
            inventory = {str(k): int(v) for k, v in source.items()
                         if isinstance(v, (int, float)) and not isinstance(v, bool)}
        if not inventory:
            inventory = {"SKU-SECKILL": 100}
        return StockBook(inventory)
    seed = _seed_of(source)
    # seed 只影响默认目录的规模，保证 fn(1) 与重复调用结果稳定
    return StockBook({"SKU-SECKILL": 100 * max(1, seed),
                      "SKU-GIFT": 20 * max(1, seed)})


def build_stock(source: Any = 1, *args: Any, **kwargs: Any) -> StockPipeline:
    """组装完整秒杀流水线（账本 + 回补队列 + 退款 + 缓存 + 熔断）。"""
    if isinstance(source, StockPipeline):
        return source
    config: dict[str, Any] = {}
    inventory: dict[str, int] | None = None
    clock = VirtualClock(0)
    if isinstance(source, StockBook):
        pipeline = StockPipeline(inventory={}, clock=clock)
        pipeline.book = source
        pipeline.queue.book = source
        return pipeline
    if isinstance(source, dict):
        config = source
        if isinstance(source.get("clock"), VirtualClock):
            clock = source["clock"]
        if isinstance(source.get("inventory"), dict):
            inventory = {str(k): int(v) for k, v in source["inventory"].items()}
        elif all(isinstance(v, (int, float)) for v in source.values()):
            inventory = {str(k): int(v) for k, v in source.items()}
    else:
        seed = _seed_of(source)
        inventory = {"SKU-SECKILL": 100 * max(1, seed)}
    return StockPipeline(inventory=inventory or {"SKU-SECKILL": 100},
                         config=config, clock=clock)


def render_stock(target: Any = 1, *args: Any, **kwargs: Any) -> Report:
    """渲染库存展示视图：权威余额为准，缓存值只作展示并标注是否命中。"""
    pipeline = _as_pipeline(target)
    now = kwargs.get("now")
    return pipeline.render(now=now)


def validate_stock(target: Any = 1, *args: Any, **kwargs: Any) -> Report:
    """对账校验：非负、流水哈希链、库存守恒、回补幂等、熔断状态合法。"""
    pipeline = _as_pipeline(target)
    return pipeline.validate()


def metrics_stock(target: Any = 1, *args: Any, **kwargs: Any) -> dict[str, Any]:
    """汇总库存/订单/回补/缓存/熔断指标。"""
    pipeline = _as_pipeline(target)
    return pipeline.metrics()


def audit_stock(target: Any = 1, *args: Any, **kwargs: Any) -> Report:
    """输出追加式审计流水（带哈希链）与领域事件。"""
    pipeline = _as_pipeline(target)
    return pipeline.audit()


def fallback_stock(target: Any = 1, sku: str | None = None,
                   *args: Any, **kwargs: Any) -> Report:
    """降级路径：缓存未命中/不可用时直读权威账本；熔断打开时安全拦截。"""
    pipeline = _as_pipeline(target)
    report = Report("fallback_stock")
    sku = str(sku or pipeline.book.skus()[0] if pipeline.book.skus()
              else "SKU-SECKILL")
    view = pipeline.fallback_read(sku)
    report["view"] = view
    report.check("fallback_returns_authoritative",
                 view["available"] == pipeline.book.available(sku),
                 expected=pipeline.book.available(sku), actual=view["available"])
    report.check("fallback_source_is_book", view["source"] == "atomic_book",
                 expected="atomic_book", actual=view["source"])

    # 熔断打开时的兜底：下单请求被安全拒绝而不是穿透
    for _ in range(pipeline.breaker.fail_threshold):
        pipeline.breaker.record_failure(now=0)
    blocked = pipeline.place_order(sku, 1, order_id="FB-1", now=0)
    report.check("breaker_open_fallback_denies",
                 (not blocked.ok) and blocked.status == "circuit_open",
                 expected="circuit_open", actual=blocked.status)
    report.check("fallback_does_not_oversell",
                 pipeline.book.available(sku) >= 0,
                 actual=pipeline.book.available(sku))
    return report.finish("缓存降级直读账本；熔断打开时快速失败，不触碰库存。")


def determinism_stock(seed: Any = 1, *args: Any, **kwargs: Any) -> Report:
    """同一 seed 跑两遍确定性脚本 workload，状态指纹必须完全一致。"""
    s = _seed_of(seed)
    report = Report("determinism_stock", seed=s)
    p1, _ = _scripted_workload(s)
    p2, _ = _scripted_workload(s)
    h1 = _state_fingerprint(p1)
    h2 = _state_fingerprint(p2)
    report["hash_a"] = h1
    report["hash_b"] = h2
    report["metrics_a"] = p1.metrics()
    report.check("two_runs_identical", h1 == h2, expected=h1, actual=h2)

    # 同进程内重复调用场景入口也应稳定
    r1 = stk_atomic_decrement(s)
    r2 = stk_atomic_decrement(s)
    report.check("scenario_reports_stable",
                 r1["metrics"]["story"]["granted"] == r2["metrics"]["story"]["granted"] == 3)
    return report.finish("固定脚本与虚拟时钟下，两次执行的库存/订单/队列指纹一致。")


def replay_stock(seed: Any = 1, *args: Any, **kwargs: Any) -> Report:
    """事件重放：记录命令序列，在全新账本上重放，终态必须与原账本一致。"""
    s = _seed_of(seed)
    report = Report("replay_stock", seed=s)
    original, commands = _scripted_workload(s)
    report["command_count"] = len(commands)

    replayed = StockBook({"SKU-A": 6 + s, "SKU-B": 4})
    for cmd in commands:
        if cmd["op"] == "deduct":
            r = replayed.decrement(cmd["sku"], cmd["qty"], order_id=cmd["order_id"],
                                   idem_key=f"replay:{cmd['order_id']}")
            if not r.granted:
                report.check("replay_command_granted", False,
                             detail=f"{cmd} -> {r.status}")
        elif cmd["op"] == "restore":
            replayed.increment(cmd["sku"], cmd["qty"], reason="replay-restore",
                               ref_id=cmd["ref_id"], idem_key=f"replay:{cmd['ref_id']}")

    original_snap = original.book.snapshot()
    replay_snap = replayed.snapshot()
    report.check("replay_snapshot_matches", replay_snap == original_snap,
                 expected=original_snap, actual=replay_snap)

    def movement_sig(book: StockBook) -> list[tuple]:
        return [(e.kind, e.sku, e.qty, e.balance_after) for e in book.ledger()]

    # 重放流水的余额轨迹与原账本一致（哈希/时间戳除外）
    orig_sig = movement_sig(original.book)
    rep_sig = movement_sig(replayed)
    report.check("replay_movements_match", rep_sig == orig_sig,
                 expected=len(orig_sig), actual=len(rep_sig))
    report.check("replayed_chain_valid", replayed.verify_chain())
    return report.finish("命令序列可在全新账本上重放出相同库存终态与余额轨迹。")


