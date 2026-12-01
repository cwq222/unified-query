# RoaringBitmap batch insertion

Scala and Python stream integer IDs from bitmaps into batches, but their contracts differ:

| SDK | Bitmap | Default batch size | Default parallelism | Result | Creates table |
| --- | --- | --- | --- | --- | --- |
| Scala | `org.roaringbitmap.RoaringBitmap` | 1000 | 4 | `(database, table, count)` | Yes |
| Python | `pyroaring.BitMap` | 10000 | 1 | `(count, duration_ms)` | No |

Doris, ClickHouse, MySQL, and PostgreSQL support batch writes. Hive rejects them. ClickHouse does not guarantee transaction rollback. The source signatures are authoritative for defaults.

## Scala

```scala
def insertRoaringBitmapAsync(
  engine: Engine,
  database: String,
  tableName: String,
  bitmap: org.roaringbitmap.RoaringBitmap,
  batchSize: Int = 1000,
  parallelism: Int = 4
)(implicit ec: ExecutionContext): Future[(String, String, Long)]
```

The method calls `createTableAsync` to create or reuse the ID table before insertion.

```scala
import com.portofino.unifiedquery.connector.DorisEngine
import com.portofino.unifiedquery.utils.EngineUtils
import org.roaringbitmap.RoaringBitmap

import scala.concurrent.ExecutionContext.Implicits.global
import scala.util.{Failure, Success}

val bitmap = new RoaringBitmap()
(1 to 10000).foreach(bitmap.add)

val insertFuture = EngineUtils.insertRoaringBitmapAsync(
  DorisEngine,
  "application",
  "active_user_ids",
  bitmap
)

insertFuture.onComplete {
  case Success((database, table, count)) =>
    println(s"Inserted $count rows into $database.$table")
  case Failure(error) =>
    error.printStackTrace()
}
```

At a synchronous boundary, unpack the result tuple:

```scala
import scala.concurrent.Await
import scala.concurrent.duration._

val (database, table, insertedCount) = Await.result(insertFuture, 10.minutes)
```

`case Success(count)` binds the entire tuple, not a numeric count.

## Python

```python
def insert_roaring_bitmap(
    database: str,
    table_name: str,
    bitmap,
    batch_size: int = 10000,
    parallelism: int = 1,
) -> tuple[int, float]
```

The target table must already exist and contain an `id` column:

```python
from pyroaring import BitMap

bitmap = BitMap(range(1, 10001))

inserted, duration_ms = connector.insert_roaring_bitmap(
    "application",
    "active_user_ids",
    bitmap,
)
```

An empty bitmap returns `(0, 0.0)`. The method delegates to `insert_batch`; parallel tasks borrow their own connections.

## Batch sizing and failures

Batch size and parallelism must be positive. Start with the defaults and tune for database packet limits, pool capacity, row size, network latency, throughput, and retry/idempotency requirements.

Doris, MySQL, and PostgreSQL use transactions according to their engine capabilities. ClickHouse does not use JDBC transactions, so successful batches may remain after a later failure. Hive rejects batch writes before connecting. Parallel failures end aggregation but do not imply previously committed batches were rolled back. Choose duplicate-handling and retry strategies explicitly and verify results when needed.

Scala creates or reuses an ID table. For custom partitioning, engine, indexes, TTL, or replicas, create the table with reviewed DDL first and confirm reuse does not alter it. Python never creates the target table automatically. Validate externally supplied identifiers.

## Resources and validation

Scala borrows connections from `ConnectionPools`; close pools with `EngineUtils.closeAllPools()` on shutdown. Python returns borrowed connections during each call; close the global or owned pools on shutdown. Limit parallelism to database and pool capacity and keep credentials and data out of error logs.

Test empty bitmaps, partial batches, invalid sizes and parallelism, Hive rejection, successful counts against cardinality, and resource cleanup after failure. Validate database behavior against real infrastructure; do not rerun long suites solely for documentation changes.

## Related documentation

- [Scala API](../api/scala-api.md)
- [Python API](../api/python-api.md)
- [Connection pools](connection-pool.md)
- [Compatibility matrix](../compatibility-matrix.md)
