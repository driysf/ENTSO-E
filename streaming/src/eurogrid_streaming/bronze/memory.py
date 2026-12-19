"""Where the job's memory goes, logged once a minute next to the batches (ADR 0010).

The container's total hides what grows. The JVM fills its heap up to the limit before it collects,
so the heap that counts is what is left after the last collection. Outside the heap, the JVM holds
RocksDB, its classes, compiled code, thread stacks and buffers; the Python workers come on top.
"""

from collections.abc import Callable, Iterable
from pathlib import Path
from typing import Any, Protocol

from pyspark.sql import SparkSession


class MBeans(Protocol):
    """The JVM's management beans: what it reports about itself."""

    def attribute(self, name: str, attribute: str) -> Any:
        """Return one attribute of a bean."""

    def names(self, pattern: str) -> list[str]:
        """Return the names of the beans that match a pattern."""


class JvmMBeans:
    """Reads the beans of Spark's JVM through py4j.

    py4j cannot call the server's own class, which Java does not export, so the calls go through
    the public interface that it implements.
    """

    def __init__(self, spark: SparkSession) -> None:
        gateway = spark.sparkContext._gateway
        if gateway is None:
            raise RuntimeError("Spark has no JVM")
        self._gateway = gateway
        self._jvm = gateway.jvm
        self._server = self._jvm.java.lang.management.ManagementFactory.getPlatformMBeanServer()
        connection = self._jvm.java.lang.Class.forName("javax.management.MBeanServerConnection")
        self._get = connection.getMethod("getAttribute", self._classes("ObjectName", "lang"))
        self._query = connection.getMethod("queryNames", self._classes("ObjectName", "QueryExp"))

    def _classes(self, *names: str) -> Any:
        full = {"lang": "java.lang.String"}
        array = self._gateway.new_array(self._jvm.java.lang.Class, len(names))
        for index, name in enumerate(names):
            array[index] = self._jvm.java.lang.Class.forName(
                full.get(name, f"javax.management.{name}")
            )
        return array

    def _call(self, method: Any, first: str, second: Any) -> Any:
        arguments = self._gateway.new_array(self._jvm.java.lang.Object, 2)
        arguments[0] = self._jvm.javax.management.ObjectName(first)
        arguments[1] = second
        return method.invoke(self._server, arguments)

    def attribute(self, name: str, attribute: str) -> Any:
        return self._call(self._get, name, attribute)

    def names(self, pattern: str) -> list[str]:
        return [str(name.toString()) for name in self._call(self._query, pattern, None)]


def jvm_memory(beans: MBeans) -> dict[str, int]:
    """Heap after the last collection, the heap as a whole, and what the JVM uses beside it."""
    heap = beans.attribute("java.lang:type=Memory", "HeapMemoryUsage")
    non_heap = beans.attribute("java.lang:type=Memory", "NonHeapMemoryUsage")
    after_gc = 0
    for pool in beans.names("java.lang:type=MemoryPool,name=*"):
        if beans.attribute(pool, "Type") == "HEAP":
            collected = beans.attribute(pool, "CollectionUsage")
            after_gc += collected.get("used") if collected is not None else 0
    return {
        "pid": int(beans.attribute("java.lang:type=Runtime", "Pid")),
        "heap_after_gc_bytes": after_gc,
        "heap_used_bytes": heap.get("used"),
        "heap_committed_bytes": heap.get("committed"),
        "heap_max_bytes": heap.get("max"),
        "non_heap_committed_bytes": non_heap.get("committed"),
        "direct_bytes": int(beans.attribute("java.nio:type=BufferPool,name=direct", "MemoryUsed")),
        "threads": int(beans.attribute("java.lang:type=Threading", "ThreadCount")),
    }


def resident_bytes(processes: Iterable[Path]) -> dict[int, int]:
    """Resident memory of each process, from the `status` files under /proc."""
    sizes = {}
    for process in processes:
        try:
            status = (process / "status").read_text(encoding="utf-8")
        except OSError:  # the process has ended
            continue
        for line in status.splitlines():
            if line.startswith("VmRSS:"):
                sizes[int(process.name)] = int(line.split()[1]) * 1024
    return sizes


def memory_summary(
    beans: MBeans, processes: Callable[[], Iterable[Path]] = lambda: Path("/proc").glob("[0-9]*")
) -> dict[str, int]:
    """The JVM's numbers, its resident memory, and that of everything else in the container.

    `jvm_outside_heap_bytes` is RocksDB, classes, compiled code, thread stacks and buffers, plus
    what the C allocator keeps.
    """
    jvm = jvm_memory(beans)
    pid = jvm.pop("pid")
    sizes = resident_bytes(processes())
    jvm_rss = sizes.get(pid, 0)
    return {
        **jvm,
        "jvm_rss_bytes": jvm_rss,
        "jvm_outside_heap_bytes": max(jvm_rss - jvm["heap_committed_bytes"], 0),
        "python_rss_bytes": sum(size for process, size in sizes.items() if process != pid),
    }
