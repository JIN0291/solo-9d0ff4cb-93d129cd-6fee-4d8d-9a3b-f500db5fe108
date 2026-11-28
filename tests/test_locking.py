"""锁粒度回归测试：改表复算 / plan_delay 等待不得阻塞接入与结束。

这些测试用“被拉长的求解器”制造可观测的临界区，断言接入/结束在
复算窗口与延迟窗口内都能立即完成，而不是等待枚举求解结束。
"""

from __future__ import annotations

import threading
import time

import app.ecmp as ecmp
from app.ecmp import (
    DEFAULT_TABLE,
    MAX_EFFECT_ATTEMPTS,
    SwitchState,
    solve_table,
)


# 人为把每次枚举求解拉长到半秒，使“求解是否持连接锁”可被计时观测。
SOLVE_SECONDS = 0.4


class SlowSolve:
    """上下文管理器：期间把模块级 solve_table 替换为慢版本并记录调用。"""

    def __init__(self) -> None:
        self._orig = ecmp.solve_table
        self._guard = threading.Lock()
        self.starts: list[int] = []

    def __enter__(self) -> "SlowSolve":
        orig = self._orig
        guard = self._guard
        starts = self.starts

        def slow(matrix, targets, mode="exact"):
            with guard:
                starts.append(len(starts) + 1)
            time.sleep(SOLVE_SECONDS)
            return orig(matrix, targets, mode)

        ecmp.solve_table = slow
        return self

    def __exit__(self, *exc) -> None:
        ecmp.solve_table = self._orig

    def wait_for_nth(self, nth: int, timeout: float = 5.0) -> None:
        deadline = time.perf_counter() + timeout
        while time.perf_counter() < deadline:
            with self._guard:
                if len(self.starts) >= nth:
                    return
            time.sleep(0.005)
        raise AssertionError(f"solve #{nth} never started; saw {self.starts}")


def test_effect_time_recompute_does_not_block_attach():
    """阻塞一：生效提交前的复算在连接锁外，接入不必等待求解。"""
    state = SwitchState()
    state.attach("c1", 0)

    with SlowSolve() as slow:
        t = threading.Thread(target=state.rebalance, args=([4, 2, 2],))
        t.start()
        try:
            slow.wait_for_nth(2)  # 第 2 次求解 = 生效口径复算
            time.sleep(0.05)      # 确保已进入求解体

            t0 = time.perf_counter()
            conn, created = state.attach("c2", 1)
            elapsed = time.perf_counter() - t0

            assert created is True
            # 求解窗口长 0.4s；接入若被连接锁挡住至少要等近 0.4s。
            assert elapsed < SOLVE_SECONDS / 4, elapsed
            assert conn.egress_port == DEFAULT_TABLE[1]
        finally:
            t.join()


def test_effect_time_recompute_does_not_block_end():
    """阻塞一（结束侧）：复算期间结束连接同样立即生效。"""
    state = SwitchState()
    state.attach("c1", 0)
    state.attach("victim", 2)

    with SlowSolve() as slow:
        t = threading.Thread(target=state.rebalance, args=([4, 2, 2],))
        t.start()
        try:
            slow.wait_for_nth(2)
            time.sleep(0.05)

            t0 = time.perf_counter()
            ended = state.end_connection("victim")
            elapsed = time.perf_counter() - t0

            assert ended.connection_id == "victim"
            assert elapsed < SOLVE_SECONDS / 4, elapsed
            assert state.connection_count() == 1
        finally:
            t.join()


def test_parallel_delayed_trials_do_not_block_attach_or_end():
    """阻塞二：多笔带 plan_delay 的试算并发，接入/结束仍即时完成。

    延迟与每笔试算的复算都不在连接锁内，因此即使多笔请求串行排队
    做复算，连接操作也不会被拖住。
    """
    state = SwitchState()
    state.attach("c1", 0)
    state.attach("victim", 3)
    n_trials = 4
    barrier = threading.Barrier(n_trials + 1)

    with SlowSolve() as slow:
        def trial(_):
            barrier.wait()
            state.rebalance(
                [4, 2, 2],
                dry_run=True,
                plan_delay_seconds=SOLVE_SECONDS,
            )

        threads = [
            threading.Thread(target=trial, args=(i,)) for i in range(n_trials)
        ]
        for t in threads:
            t.start()
        barrier.wait()
        try:
            # 等到最后一笔试算也进入复算阶段（每笔 2 次求解）。
            slow.wait_for_nth(2 * n_trials - 1)
            time.sleep(0.05)

            t0 = time.perf_counter()
            _, created = state.attach("c2", 1)
            attach_elapsed = time.perf_counter() - t0

            t1 = time.perf_counter()
            state.end_connection("victim")
            end_elapsed = time.perf_counter() - t1

            assert created is True
            assert attach_elapsed < SOLVE_SECONDS / 4, attach_elapsed
            assert end_elapsed < SOLVE_SECONDS / 4, end_elapsed
        finally:
            for t in threads:
                t.join()

    # 试算全部 dry_run，在用桶表不应被改动
    assert state.current_table() == tuple(DEFAULT_TABLE)


def test_equal_total_count_swap_is_judged_on_changed_connections():
    """一进一出、连接总数不变，也必须按变化后的连接重新判定。

    初始两条连接分别固化在 bucket0 / bucket1；结束 bucket1 的连接并在
    bucket0 再接入一条后，连接总数仍是 2，但目标 [4,1,3] 的最少例外
    由 1 变为 0，cap=0 的闸门判定随之翻转。
    """
    state = SwitchState(initial_table=[1] * 8)
    state.attach("A", 0)
    state.attach("B", 1)
    targets = [4, 1, 3]

    first = state.rebalance(targets, exception_cap=0)
    assert first["effect_connections"] == 2
    assert first["minimum_exceptions"] == 1
    assert first["status"] == "cap_exceeded"
    assert state.current_table() == (1,) * 8  # 超限保留原表

    # 一进一出：总数仍为 2，但两条连接现在都固化在 bucket0。
    state.end_connection("B")
    state.attach("C", 0)
    assert state.connection_count() == 2

    second = state.rebalance(targets, exception_cap=0)
    assert second["effect_connections"] == 2  # 总数没变
    assert second["minimum_exceptions"] == 0  # 判定依据已是新连接集合
    assert second["status"] == "applied"
    assert second["in_use_table"] == second["candidate_table"]


def test_response_minimum_and_snapshot_come_from_same_judgement():
    """最少例外数、例外矩阵与连接快照必须取自同一次生效判定。"""
    state = SwitchState(initial_table=[1] * 8)
    for b in range(8):
        state.attach(f"old-{b}", b)

    def swap_one_in_one_out():
        # 选表窗口内一进一出：总数保持 8，但分布改变
        state.end_connection("old-3")
        state.attach("new-3", 0)

    out = state.rebalance(
        [4, 2, 2], exception_cap=100, plan_hook=swap_one_in_one_out
    )

    # 回带快照与矩阵描述的连接集合必须一致（同一次判定）
    matrix_total = sum(sum(row) for row in out["exception_matrix"])
    assert matrix_total == out["effect_connections"]
    assert len(out["connections"]) == out["effect_connections"]

    # 用响应回带的矩阵独立复算，必须等于响应声明的最少例外
    independently = solve_table(out["exception_matrix"], [4, 2, 2])
    assert independently.exceptions == out["minimum_exceptions"]
    # 回带连接按候选表打分也得到同一个数
    scored = sum(
        1
        for c in out["connections"]
        if c["egress_port"] != out["candidate_table"][c["bucket"]]
    )
    assert scored == out["minimum_exceptions"]


def test_occ_retry_recomputes_when_connections_change_during_solve():
    """锁外求解结束到提交复核之间连接发生变化：版本复核必须检测到并重算。

    用一个栅栏让“生效求解返回后、提交复核前”恰好发生一次一进一出，
    验证状态版本号复核失效后重拍快照重解，最终结果仍对最新连接最优。
    """
    state = SwitchState(initial_table=[1] * 8)
    for i in range(8):
        state.attach(f"c{i}", i)

    orig_solve = ecmp.solve_table
    entered = threading.Event()
    release = threading.Event()
    mutated = threading.Event()
    call_index = {"n": 0}
    call_lock = threading.Lock()

    def slow_effect_solve(matrix, targets, mode="exact"):
        with call_lock:
            call_index["n"] += 1
            is_effect_solve = call_index["n"] >= 2  # 第 1 次是选表演示求解
        result = orig_solve(matrix, targets, mode)
        # 只在第一次“生效求解”上同步，制造“求解后、提交复核前”的变动
        if is_effect_solve and not mutated.is_set():
            entered.set()
            release.wait(timeout=5)
        return result

    def mutate_between_solve_and_commit():
        entered.wait(timeout=5)
        state.attach("intruder", 0)
        state.end_connection("intruder")
        mutated.set()
        release.set()

    ecmp.solve_table = slow_effect_solve
    mutator = threading.Thread(target=mutate_between_solve_and_commit)
    mutator.start()
    try:
        out = state.rebalance([4, 2, 2], exception_cap=10_000)
    finally:
        ecmp.solve_table = orig_solve
        mutator.join(timeout=5)

    assert state.effect_retry_count >= 1
    # 一进一出后连接数回到 8，结果仍须对当前连接自证最优
    assert out["effect_connections"] == 8
    independent = solve_table(state.exception_matrix(), [4, 2, 2])
    assert out["minimum_exceptions"] == independent.exceptions


def test_bounded_fallback_terminates_under_pathological_churn():
    """持续喧嚣使乐观复核不断失败时，兜底持锁求解仍能终止且最优。"""
    state = SwitchState(initial_table=[1] * 8)
    for i in range(8):
        state.attach(f"c{i}", i)

    orig_solve = ecmp.solve_table

    def slow_solve(matrix, targets, mode="exact"):
        time.sleep(0.03)
        return orig_solve(matrix, targets, mode)

    ecmp.solve_table = slow_solve
    stop = threading.Event()

    def churner():
        k = 0
        while not stop.is_set():
            cid = f"x{k}"
            k += 1
            state.attach(cid, k % 8)
            state.end_connection(cid)

    t = threading.Thread(target=churner)
    t.start()
    try:
        out = state.rebalance([4, 2, 2], exception_cap=10_000)
    finally:
        stop.set()
        t.join()
        ecmp.solve_table = orig_solve

    # 至少打满若干次乐观重试，最后由兜底成功提交
    assert state.effect_retry_count >= MAX_EFFECT_ATTEMPTS - 2
    independent = solve_table(state.exception_matrix(), [4, 2, 2])
    assert out["minimum_exceptions"] == independent.exceptions
    if out["applied"]:
        counts = [0, 0, 0]
        for p in out["in_use_table"]:
            counts[p] += 1
        assert counts == [4, 2, 2]
    # 喧嚣只做一进一出，预置 8 条连接原样保留
    assert state.connection_count() == 8
