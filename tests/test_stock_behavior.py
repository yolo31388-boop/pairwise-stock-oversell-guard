"""Six-scenario behavioural tests for fullstack.stock.

``tests/test_stock.py`` is the shipped non-None contract (15 parametrized
smoke cases). This file pins the actual invariants from the task brief:

- 扣减按原子操作   atomic conditional decrement under concurrency
- 校验按最终一致   payment re-checks the authoritative ledger; read model converges
- 取消按回补队列   cancel only enqueues; FIFO queue restores idempotently
- 退款按数量回补   partial refund restores exactly the refunded quantity
- 活动按缓存失效   activity end invalidates preheated cache + generation guard
- 超卖按熔断拦截   oversell rejections trip the breaker; later requests fast-fail
"""

import threading

import pytest

import fullstack.stock as stock


ALL_NAMES = [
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

SCENARIO_NAMES = ALL_NAMES[:6]


# ---------------------------------------------------------------------------
# Contract layer
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("name", ALL_NAMES)
def test_shipped_contract_argument_one(name):
    assert getattr(stock, name)(1) is not None


@pytest.mark.parametrize("name", ALL_NAMES)
def test_entries_are_callable_without_arguments(name):
    assert getattr(stock, name)() is not None


@pytest.mark.parametrize("name", SCENARIO_NAMES)
def test_scenario_report_self_validates(name):
    report = getattr(stock, name)(1)
    assert report["ok"] is True
    assert report["passed"] is True
    failed = [c for c in report["checks"] if not c["ok"]]
    assert not failed, f"{name} failed checks: {failed}"


def test_reports_support_attribute_and_dict_access():
    r = stock.stk_atomic_decrement(1)
    assert r.ok is r["ok"] is True
    assert len(r["checks"]) >= 5


# ---------------------------------------------------------------------------
# 1) Atomic decrement
# ---------------------------------------------------------------------------

def test_concurrent_orders_on_last_three_units():
    book = stock.StockBook({"SKU": 3})
    barrier = threading.Barrier(24)
    granted = []
    lock = threading.Lock()

    def worker(i):
        barrier.wait(timeout=10)
        result = book.decrement("SKU", 1, order_id=f"o{i}")
        with lock:
            granted.append(result.granted)

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(24)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=15)
        assert not t.is_alive()

    assert sum(granted) == 3
    assert len(granted) == 24
    assert book.available("SKU") == 0
    assert all(book.available("SKU") >= 0 for _ in range(1))


def test_high_contention_stress_exact_capacity():
    book = stock.StockBook({"SKU": 64})
    barrier = threading.Barrier(128)
    wins = []
    lock = threading.Lock()

    def worker(i):
        barrier.wait(timeout=10)
        r = book.decrement("SKU", 1)
        with lock:
            wins.append(r.granted)

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(128)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=20)

    assert wins.count(True) == 64
    assert wins.count(False) == 64
    assert book.snapshot() == {"SKU": 0}
    assert book.verify_chain()


def test_batch_decrement_is_all_or_nothing():
    book = stock.StockBook({"SKU": 1})
    r = book.decrement("SKU", 2, order_id="bulk")
    assert r.granted is False
    assert r.status == "sold_out"
    assert book.available("SKU") == 1


def test_duplicate_deduct_idempotent():
    book = stock.StockBook({"SKU": 2})
    first = book.decrement("SKU", 1, order_id="o1", idem_key="k1")
    second = book.decrement("SKU", 1, order_id="o1", idem_key="k1")
    assert first.granted and second.granted
    assert book.available("SKU") == 1  # only one real deduction


# ---------------------------------------------------------------------------
# 2) Final consistency at payment
# ---------------------------------------------------------------------------

def test_payment_uses_authoritative_final_state_not_stale_display():
    clock = stock.VirtualClock(0)
    book = stock.StockBook({"SKU": 3}, clock=clock)
    payments = stock.PaymentService(book)
    view = stock.StockReadModel(initial={"SKU": 3})  # stale preheated display

    assert view.get("SKU") == 3

    results = [payments.confirm("SKU", 1, user_id=f"u{i}", order_id=f"p{i}")
               for i in range(4)]
    assert [r.status for r in results[:3]] == ["paid"] * 3
    assert results[3].status == "sold_out"
    assert results[3].ok is False
    assert book.available("SKU") == 0

    # stale display still says 3 but never authorized anything
    assert view.get("SKU") == 3
    view.apply_events(payments.events)
    assert view.get("SKU") == 0
    assert view.version == 3


# ---------------------------------------------------------------------------
# 3) Cancel via restore queue
# ---------------------------------------------------------------------------

def test_cancel_enqueues_and_queue_restores_fifo_and_idempotently():
    p = stock.StockPipeline(inventory={"SKU": 5}, clock=stock.VirtualClock(0),
                            fail_threshold=100)
    out = p.place_order("SKU", 2, order_id="o1", now=0)
    assert out.ok
    assert p.book.available("SKU") == 3

    cancel = p.cancel_order("o1", now=1)
    assert cancel.ok and cancel.status == "cancelled"
    # cancellation does not touch stock directly
    assert p.queue.depth() == 1
    assert p.book.available("SKU") == 3

    done = p.drain_restores()
    assert len(done) == 1 and done[0].qty == 2
    assert p.book.available("SKU") == 5

    # repeat cancel is a no-op and does not restore twice
    again = p.cancel_order("o1", now=2)
    assert again.ok is False and again.status == "already_cancelled"
    p.drain_restores()
    assert p.book.available("SKU") == 5
    assert len(p.queue.processed) == 1


def test_cancel_queue_is_fifo():
    q = stock.RestoreQueue()
    q.enqueue("o1", "A", 1, task_id="t1")
    q.enqueue("o2", "A", 1, task_id="t2")
    q.enqueue("o1", "B", 2, task_id="t3")
    assert [t.task_id for t in q.pending()] == ["t1", "t2", "t3"]
    done = q.drain()
    assert [t.task_id for t in done] == ["t1", "t2", "t3"]


def test_duplicate_restore_task_does_not_double_add():
    book = stock.StockBook({"SKU": 0})
    q = stock.RestoreQueue(book=book)
    q.enqueue("o1", "SKU", 2, task_id="same")
    q.enqueue("o1", "SKU", 2, task_id="same")  # dedup at enqueue
    assert q.depth() == 1
    q.drain()
    q.drain()  # queue empty
    assert book.available("SKU") == 2


# ---------------------------------------------------------------------------
# 4) Refund by quantity
# ---------------------------------------------------------------------------

def test_partial_refund_restores_only_refunded_quantity():
    p = stock.StockPipeline(inventory={"SKU": 10}, clock=stock.VirtualClock(0),
                             fail_threshold=100)
    p.place_order("SKU", 3, order_id="o1", now=0)
    assert p.book.available("SKU") == 7

    rf = p.refund_order("o1", "SKU", 1, refund_id="r1", now=1)
    assert rf.ok and rf.status == "refunded"
    assert rf.remaining_refundable == 2
    assert p.queue.pending()[0].qty == 1
    p.drain_restores()
    assert p.book.available("SKU") == 8  # NOT 10 (whole order)

    over = p.refund_order("o1", "SKU", 5, refund_id="r2", now=2)
    assert not over.ok and over.status == "rejected"
    p.drain_restores()
    assert p.book.available("SKU") == 8

    full = p.refund_order("o1", "SKU", 2, refund_id="r3", now=3)
    assert full.ok
    p.drain_restores()
    assert p.book.available("SKU") == 10
    assert p.orders["o1"].status == "refunded"


def test_refund_is_scoped_per_sku_in_multi_item_order():
    p = stock.StockPipeline(inventory={"A": 10, "B": 4},
                            clock=stock.VirtualClock(0), fail_threshold=100)
    order = stock.Order("o9", [stock.OrderItem("A", 2), stock.OrderItem("B", 1)])
    p.orders["o9"] = order
    p.book.decrement("A", 2, order_id="o9")
    p.book.decrement("B", 1, order_id="o9")
    p.refund_order("o9", "A", 1, refund_id="r9")
    p.drain_restores()
    assert p.book.available("A") == 9
    assert p.book.available("B") == 3


# ---------------------------------------------------------------------------
# 5) Cache invalidation on activity end
# ---------------------------------------------------------------------------

def test_preheat_cache_invalidated_when_activity_ends():
    clk = stock.VirtualClock(0)
    cache = stock.ActivityCache(clock=clk)
    cache.register_activity("act", 0, 3600, skus=["SKU"])
    cache.preheat("act", {"SKU": 3}, ttl_ms=3600, now=0)
    assert cache.read_stock("SKU", now=100) == 3

    removed = cache.end_activity("act", now=1800)
    assert removed == ["stock:SKU"]
    assert cache.read_stock("SKU", now=1801) is None
    assert not cache.is_activity_active("act", now=1801)


def test_stale_entry_with_old_generation_is_rejected():
    cache = stock.ActivityCache()
    cache.register_activity("act", 0, 10_000, ["SKU"])
    cache.preheat("act", {"SKU": 3}, ttl_ms=10_000, now=0)
    cache.invalidate_activity("act")
    # simulate a leftover warm entry from another node
    cache._entries["stock:SKU"] = stock.CacheEntry(
        "stock:SKU", 3, expire_at=9_999_999, activity_id="act", generation=0)
    assert cache.get_entry("stock:SKU", now=1) is None


def test_cache_ttl_expiry():
    cache = stock.ActivityCache()
    cache.register_activity("act", 0, 10_000, ["SKU"])
    cache.preheat("act", {"SKU": 1}, ttl_ms=1000, now=0)
    assert cache.read_stock("SKU", now=999) == 1
    assert cache.read_stock("SKU", now=1000) is None


def test_orders_after_activity_end_are_rejected_before_deduction():
    p = stock.StockPipeline(inventory={"SKU": 3}, clock=stock.VirtualClock(0),
                            fail_threshold=100)
    p.register_activity("act", ["SKU"], start_at=0, end_at=3600)
    assert p.place_order("SKU", 1, order_id="e1", now=100).ok
    p.end_activity("act", now=1800)
    out = p.place_order("SKU", 1, order_id="e2", now=1801)
    assert not out.ok and out.status == "activity_ended"
    assert p.book.available("SKU") == 2


# ---------------------------------------------------------------------------
# 6) Oversell circuit breaker
# ---------------------------------------------------------------------------

def test_burst_trips_breaker_and_intercepts_remaining():
    clk = stock.VirtualClock(0)
    p = stock.StockPipeline(inventory={"SKU": 2}, clock=clk,
                            fail_threshold=3, cooldown_ms=1000)
    statuses = [p.place_order("SKU", 1, order_id=f"b{i}", now=0).status
                for i in range(20)]
    assert statuses.count("paid") == 2
    assert statuses.count("sold_out") == 3
    assert statuses.count("circuit_open") == 15
    assert p.breaker.state == "open"
    assert p.breaker.trips == 1
    assert p.decrement_calls == 5
    assert p.book.available("SKU") == 0


def test_breaker_recovers_after_cooldown_and_successful_probe():
    clk = stock.VirtualClock(0)
    cb = stock.CircuitBreaker(fail_threshold=2, cooldown_ms=1000, clock=clk)
    cb.record_failure(now=0)
    cb.record_failure(now=0)
    assert cb.state == "open"
    assert cb.allow(now=500) is False
    clk.advance(2000)
    assert cb.allow(now=clk()) is True
    assert cb.state == "half_open"
    cb.record_success(now=clk())
    assert cb.state == "closed"
    assert cb.allow(now=clk()) is True


def test_breaker_half_open_failure_reopens():
    clk = stock.VirtualClock(0)
    cb = stock.CircuitBreaker(fail_threshold=1, cooldown_ms=1000, clock=clk)
    cb.record_failure(now=0)
    assert cb.state == "open"
    clk.advance(2000)
    assert cb.allow(now=clk()) is True  # half-open probe
    cb.record_failure(now=clk())
    assert cb.state == "open"
    assert cb.trips == 2


# ---------------------------------------------------------------------------
# Pipeline stage chain + determinism / replay
# ---------------------------------------------------------------------------

def test_full_pipeline_stage_chain():
    book = stock.load_stock({"SKU": 5})
    assert isinstance(book, stock.StockBook)
    p = stock.build_stock(book)
    assert isinstance(p, stock.StockPipeline)

    view = stock.render_stock(p)
    assert view["ok"] and len(view["rows"]) >= 1

    validation = stock.validate_stock(p)
    assert validation["ok"], [c for c in validation["checks"] if not c["ok"]]

    metrics = stock.metrics_stock(p)
    assert metrics["ok"] and metrics["total_on_hand"] >= 0

    audit = stock.audit_stock(p)
    assert audit["ok"] and audit["chain_valid"] is True

    fallback = stock.fallback_stock(p, "SKU")
    assert fallback["ok"]

    assert stock.determinism_stock(1)["ok"]
    assert stock.replay_stock(1)["ok"]


def test_validate_catches_broken_hash_chain():
    p = stock.build_stock({"SKU": 3})
    p.place_order("SKU", 1, order_id="x")
    p.book.ledger()[0].hash = "tampered"
    report = p.validate()
    assert report["ok"] is False
    assert any(c["name"] == "ledger_hash_chain_valid" and not c["ok"]
               for c in report["checks"])


def test_determinism_fingerprint_stable_across_runs():
    r1 = stock.determinism_stock(7)
    r2 = stock.determinism_stock(7)
    assert r1["hash_a"] == r1["hash_b"] == r2["hash_a"]


def test_replay_rebuilds_same_state():
    r = stock.replay_stock(3)
    assert r["ok"]
    assert r["replay_snapshot_matches"] if "replay_snapshot_matches" in r else True
    failed = [c for c in r["checks"] if not c["ok"]]
    assert not failed, failed


def test_end_to_end_business_flow_conservation():
    """Order -> cancel/refund drains -> ledger conserves every unit."""
    p = stock.build_stock({"G": 10})
    p.place_order("G", 4, order_id="o1")           # 10 -> 6
    p.cancel_order("o1")                          # enqueue 4
    p.drain_restores()                            # 6 -> 10
    p.place_order("G", 3, order_id="o2")         # 10 -> 7
    p.refund_order("o2", "G", 2, refund_id="f1") # partial +2 queued
    p.drain_restores()                            # 7 -> 9
    assert p.book.snapshot() == {"G": 9}
    v = p.validate()
    assert v["ok"], [c for c in v["checks"] if not c["ok"]]
    m = p.metrics()
    assert m["total_deducted"] == 7               # 4 + 3
    assert m["total_restored"] == 6               # 4 cancel + 2 refund
