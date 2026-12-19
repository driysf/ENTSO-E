import json
import logging
import threading
from pathlib import Path
from typing import Any

import pytest
from eurogrid_streaming.bronze.job import watch
from eurogrid_streaming.bronze.memory import jvm_memory, memory_summary, resident_bytes
from py4j.protocol import Py4JError

MIB = 2**20


class FakeBeans:
    """The beans of a JVM with 1 GiB of heap, as `JvmMBeans` reads them."""

    def __init__(self) -> None:
        usage = {"used": 700 * MIB, "committed": 1024 * MIB, "max": 1024 * MIB}
        self.values: dict[tuple[str, str], Any] = {
            ("java.lang:type=Memory", "HeapMemoryUsage"): usage,
            ("java.lang:type=Memory", "NonHeapMemoryUsage"): {"committed": 200 * MIB},
            ("java.lang:type=Runtime", "Pid"): 9,
            ("java.nio:type=BufferPool,name=direct", "MemoryUsed"): 3 * MIB,
            ("java.lang:type=Threading", "ThreadCount"): 234,
        }
        pools = {
            "G1 Eden Space": ("HEAP", 0),
            "G1 Old Gen": ("HEAP", 300 * MIB),
            "G1 Survivor Space": ("HEAP", 10 * MIB),
            "Metaspace": ("NON_HEAP", None),
        }
        for pool, (kind, after_gc) in pools.items():
            name = f"java.lang:type=MemoryPool,name={pool}"
            self.values[name, "Type"] = kind
            self.values[name, "CollectionUsage"] = None if after_gc is None else {"used": after_gc}

    def attribute(self, name: str, attribute: str) -> Any:
        return self.values[name, attribute]

    def names(self, pattern: str) -> list[str]:
        prefix = pattern.removesuffix("*")
        return sorted({name for name, _ in self.values if name.startswith(prefix)})


def proc(tmp_path: Path, sizes_kb: dict[int, int]) -> list[Path]:
    for pid, size in sizes_kb.items():
        (tmp_path / str(pid)).mkdir()
        (tmp_path / str(pid) / "status").write_text(f"Name:\tx\nVmRSS:\t {size} kB\nThreads:\t1\n")
    (tmp_path / "77").mkdir()  # a process that ended while it was read
    return sorted(tmp_path.iterdir())


def test_the_heap_after_gc_adds_up_the_heap_pools_only() -> None:
    memory = jvm_memory(FakeBeans())

    assert memory["heap_after_gc_bytes"] == 310 * MIB
    assert memory["heap_used_bytes"] == 700 * MIB
    assert (memory["non_heap_committed_bytes"], memory["direct_bytes"]) == (200 * MIB, 3 * MIB)
    assert (memory["pid"], memory["threads"]) == (9, 234)


def test_resident_memory_comes_from_proc_and_skips_ended_processes(tmp_path: Path) -> None:
    assert resident_bytes(proc(tmp_path, {9: 2048, 266: 1024})) == {9: 2 * MIB, 266: MIB}


def test_the_summary_splits_the_jvm_from_the_python_processes(tmp_path: Path) -> None:
    processes = proc(tmp_path, {9: 1800 * 1024, 7: 130 * 1024, 266: 110 * 1024})

    summary = memory_summary(FakeBeans(), lambda: processes)

    assert summary["jvm_rss_bytes"] == 1800 * MIB
    assert summary["jvm_outside_heap_bytes"] == (1800 - 1024) * MIB
    assert summary["python_rss_bytes"] == 240 * MIB
    assert "pid" not in summary


def test_watch_logs_the_memory_and_carries_on_when_it_cannot_be_read(
    caplog: pytest.LogCaptureFixture,
) -> None:
    calls = []

    def memory() -> dict[str, int]:
        calls.append(1)
        if len(calls) == 2:
            raise Py4JError("the gateway is busy")
        if len(calls) == 3:
            stop.set()
        return {"heap_after_gc_bytes": len(calls)}

    stop = threading.Event()
    with caplog.at_level(logging.INFO):
        watch([], stop, once=False, every_s=0.01, memory=memory, memory_every_s=0)

    lines = [r.getMessage() for r in caplog.records if r.getMessage().startswith("memory ")]
    assert [json.loads(line.removeprefix("memory ")) for line in lines] == [
        {"heap_after_gc_bytes": 1},
        {"heap_after_gc_bytes": 3},
    ]
    assert "Could not read the memory: the gateway is busy" in caplog.text
