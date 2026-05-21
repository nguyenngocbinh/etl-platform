---
description: "Use when creating or evolving the etl ETL project. Covers project structure, top-down implementation steps, ETL class and function design, DB2 or SQL Server dialect handling, daily sync, deduplication, streaming extraction, metadata formatting, parallel load, logging, and feature-by-feature git commits."
name: "ETL Top Down Delivery"
applyTo: "etl/**/*.py, etl/**/*.yaml, etl/**/*.yml, etl/pyproject.toml, etl/README.md"
---

# ETL Top-Down Delivery Guide

## Mục tiêu

- Xây dựng `etl` theo hướng top-down: bắt đầu từ flow end-to-end, sau đó mới đi sâu vào từng service và chiến lược xử lý.
- Giữ `src/etl.py` là orchestration layer, không để file này trở thành nơi chứa toàn bộ logic SQL, transform, dedup và load.
- Mỗi lần thêm tính năng phải đi theo vertical slice hoàn chỉnh: code, test, config mẫu, log cần thiết và một git commit riêng.
- Chỉ grow hệ thống theo phần đang cần dùng; tránh dựng trước các abstraction chưa có use case rõ ràng.

## Phạm vi version hiện tại

- Source và target hiện cần hỗ trợ rõ ràng cho `DB2 v11.5.9.0` và `Microsoft SQL Server 2016 SP2 13.0.5026.0`.
- Với Db2 11.5, ưu tiên cú pháp chuẩn `OFFSET ... ROWS FETCH NEXT ... ROWS ONLY`; không dùng `LIMIT` dù Db2 có hỗ trợ vì IBM xem đó là cú pháp tương thích, không nên dùng cho thiết kế chuẩn.
- Với SQL Server 2016 SP2, `OFFSET/FETCH` là hợp lệ, nhưng paging chỉ ổn định khi `ORDER BY` là duy nhất và dữ liệu nền không thay đổi giữa các request.
- Với SQL Server 2016 SP2, metadata cột nên lấy từ `sys.columns` kết hợp `sys.types`; không dựa vào `INFORMATION_SCHEMA` khi cần metadata đầy đủ hoặc metadata liên quan tới hidden, temporal, masked, encrypted columns.

## Cấu trúc dự án hiện tại

```text
etl/
├─ README.md
├─ pyproject.toml
├─ .env.example
├─ configs/
│  ├─ logging.yaml
│  ├─ pipeline_manifest.yaml        ← khai báo groups + run_order + depends_on
│  ├─ db2_source.yaml               ← connection DB2 nguồn  (password = ${ENV})
│  ├─ db2_target.yaml               ← connection DB2 đích
│  ├─ sqlserver_source.yaml         ← connection SQL Server nguồn
│  ├─ sqlserver_target.yaml         ← connection SQL Server đích
│  └─ pipelines/                    ← 1 file YAML = 1 bảng
│     ├─ ifrs9_cust_info.yaml
│     ├─ TBL_MAN_CUS_RATING.yaml
│     └─ ...                        ← ~20 pipeline configs
├─ docs/
│  ├─ quick-start-single-table.md   ← hướng dẫn date_sync + full_reload
│  ├─ pipeline-manifest-guide.md
│  ├─ db2-to-mssql.md
│  └─ mssql-to-db2.md
├─ src/
│  ├─ main.py                       ← CLI: chạy 1 pipeline đơn
│  ├─ run_group.py                  ← CLI: chạy theo group từ manifest
│  ├─ etl.py                        ← orchestrator (không chứa SQL hay pandas)
│  ├─ core/                         ← contracts + pure models; không import gì từ project
│  │  ├─ constants.py               ← vendor, strategy, sync_mode, compare_mode strings
│  │  ├─ exceptions.py
│  │  ├─ interfaces.py              ← IDialect, IStreamingStrategy, ISourceReader, ITargetWriter
│  │  └─ models.py                  ← QueryContext, SyncResult, ColumnMetadata, PrimaryKeyInfo
│  ├─ config/
│  │  ├─ loader.py                  ← parse YAML → dataclass, resolve ${ENV}
│  │  └─ settings.py                ← PipelineConfig, ConnectionSettings, SyncConfig, ...
│  ├─ logging_ext/
│  │  ├─ context.py                 ← contextvars: pipeline_name, sync_date, chunk_index
│  │  └─ logger.py                  ← ETLContextFilter, configure_logging, auto-mkdir logs/
│  ├─ db/
│  │  ├─ connection_manager.py      ← mở/đóng conn; detect named instance MSSQL
│  │  ├─ schema/
│  │  │  └─ metadata.py             ← SYSCAT.COLUMNS (DB2) / sys.columns+sys.types (MSSQL)
│  │  ├─ repositories/
│  │  │  ├─ source_reader.py        ← execute SELECT, yield raw rows
│  │  │  └─ target_writer.py        ← DELETE / INSERT (executemany) / TRUNCATE
│  │  └─ dialects/
│  │     ├─ base.py                 ← OFFSET/FETCH dùng được cả 2 vendor
│  │     ├─ db2.py                  ← " quoting, COUNT(*), DATE()
│  │     └─ sqlserver.py            ← [] quoting, COUNT_BIG(), CAST(AS DATE)
│  ├─ sql/
│  │  ├─ pagination.py              ← OFFSET/FETCH clause, ROW_NUMBER subquery
│  │  ├─ predicates.py              ← date_range_predicate, pk_not_null_predicate
│  │  └─ query_builder.py           ← build_extract_query, build_count_query
│  ├─ services/
│  │  ├─ date_sync_service.py       ← so sánh COUNT source vs target → list[date]
│  │  ├─ dedup_service.py
│  │  ├─ extract_service.py         ← stream_by_date() + stream_all() (full_reload)
│  │  ├─ load_service.py            ← delete_target_date, load_batches, truncate_target
│  │  └─ transform_service.py
│  ├─ streaming/
│  │  ├─ chunk_reader.py            ← resolve strategy name → delegate
│  │  └─ strategies/
│  │     ├─ keyset.py               ← WHERE pk > last_value (cần index tốt)
│  │     ├─ modulo.py               ← WHERE pk % workers = index (parallel)
│  │     └─ row_number.py           ← ROW_NUMBER() OVER (ORDER BY ...) (composite PK)
│  ├─ transforms/                   ← pandas only; không import db/
│  │  ├─ date_normalizer.py
│  │  ├─ datetime_sanitizer.py
│  │  ├─ duplicate_handler.py
│  │  └─ type_formatter.py
│  └─ utils/
│     ├─ chunks.py
│     ├─ dataframe.py
│     └─ dates.py
├─ tests/
│  ├─ fixtures/common.py            ← mock connections, shared helpers
│  ├─ unit/                         ← 130 tests; không cần DB thật
│  │  ├─ db/                        ← dialect, target_writer, metadata
│  │  ├─ services/                  ← date_sync, load_service
│  │  ├─ sql/                       ← query_builder, pagination
│  │  ├─ streaming/                 ← 3 strategies
│  │  ├─ transforms/                ← date_normalizer, sanitizer, type_formatter, dedup
│  │  └─ test_run_group.py          ← manifest parsing, dependency order
│  └─ integration/                  ← smoke tests (cần DB thật)
└─ logs/
   └─ etl.log                       ← auto-created bởi configure_logging()
```

**Nguyên tắc phụ thuộc giữa các package:**
`core/` ← `sql/` ← `db/` ← `services/` ← `etl.py`
`transforms/` chỉ import `core/` và stdlib — không import `db/`.

- Cấu trúc trên là application layout thực dụng cho ETL nội bộ. Nếu dự án cần đóng gói theo chuẩn PyPA `src layout`, mã importable nên nằm trong một package con dưới `src/` thay vì để module rời trực tiếp trong `src/`.

## Nguyên tắc thiết kế top-down

- Luôn định nghĩa flow công khai trước: `main.py` gọi `ETL.run(...)`, `ETL.run(...)` điều phối toàn bộ quy trình theo ngày.
- Sau khi flow trên cùng đã rõ, mới tách các service phục vụ từng bước nhỏ hơn.
- Mọi khác biệt giữa DB2 và SQL Server phải nằm trong dialect layer, không rải điều kiện `if source_db == ...` khắp codebase.
- Query động phải đi qua `query_builder.py` và `pagination.py`, không ghép SQL trực tiếp trong `ETL` hoặc service orchestration.
- Chuẩn hóa ngày, lọc dữ liệu lỗi, khử trùng lặp, format kiểu dữ liệu và sanitize datetime là các bước transform độc lập, test được riêng.
- Streaming strategy phải là pluggable class; thêm chiến lược mới không làm thay đổi public API của `ETL`.
- Logging phải có ngữ cảnh tối thiểu: `pipeline_name`, `source_table`, `target_table`, `sync_date`, `chunk_index`, `batch_index` khi phù hợp.
- Pagination theo `OFFSET/FETCH` hoặc `ROW_NUMBER()` chỉ được xem là hợp lệ khi có `ORDER BY` xác định duy nhất từng dòng; nếu không, phải thêm tie-breaker hoặc chuyển sang keyset pagination.
- Mọi query có tham số ngày, khóa chính hoặc giới hạn phân trang phải dùng parameter binding; chỉ dùng literal khi bất khả kháng, và khi đó phải dùng định dạng ISO an toàn.
- Logging nên dùng module-level logger kết hợp `LoggerAdapter`, filter hoặc `contextvars` để gắn ngữ cảnh theo run; không truyền logger object qua mọi class chỉ để thêm context.

## Public API hiện tại

```python
class ETL:
    def __init__(
        self,
        connection_manager,
        date_sync_service,
        extract_service,
        transform_service,
        dedup_service,
        load_service,
        metadata_reader,
    ): ...

    def run(self, pipeline_config, candidate_dates, *, only_last_day_of_month: bool = False) -> list[SyncResult]:
        # Route: nếu sync_mode == full_reload → _run_full_reload()
        # Ngược lại: date_sync loop → _get_sync_dates() → _run_single_date()
        ...

    def _get_sync_dates(self, pipeline_config, candidate_dates, only_last_day_of_month: bool) -> list[date]: ...
    def _run_single_date(self, pipeline_config, sync_date) -> SyncResult: ...
    def _run_full_reload(self, pipeline_config) -> SyncResult: ...   # TRUNCATE + stream_all + load
```

```python
class DateSyncService:
    # Chỉ dùng cho sync_mode = date_sync
    def get_dates_to_sync(self, source_conn, target_conn, source_dialect, target_dialect,
                          pipeline_config, candidate_dates) -> list[date]: ...


class ExtractService:
    def stream_by_date(self, source_conn, dialect, pipeline_config, sync_date) -> Iterator[DataFrame]:
        # date_column bắt buộc phải có (date_sync mode)
        ...

    def stream_all(self, source_conn, dialect, pipeline_config) -> Iterator[DataFrame]:
        # full_reload mode: SELECT * FROM table không có WHERE date
        ...


class TransformService:
    def normalize_dates(self, dataframe, pipeline_config) -> DataFrame: ...
    def sanitize_datetimes(self, dataframe, target_columns) -> DataFrame: ...
    def format_for_target(self, dataframe, target_columns) -> DataFrame: ...


class DedupService:
    def deduplicate(self, dataframe, pipeline_config) -> DedupResult: ...


class LoadService:
    def delete_target_date(self, target_conn, pipeline_config, sync_date) -> int: ...
    def load_batches(self, dataframe, pipeline_config, target_columns, *, max_workers: int = 1) -> int: ...
    def truncate_target(self, target_conn, pipeline_config) -> None: ...   # full_reload mode
```

### Sync mode trong pipeline config

```yaml
sync:
  sync_mode: date_sync    # mặc định — sync theo từng ngày, yêu cầu extraction.date_column
  # hoặc
  sync_mode: full_reload  # TRUNCATE target rồi INSERT toàn bộ; date_column không cần
```

- `date_sync`: `PipelineConfig.__post_init__` raise `ConfigError` nếu `extraction.date_column` bị bỏ qua.
- `full_reload`: `extraction.date_column = None` hợp lệ; `build_extract_query` bỏ qua date predicate → `SELECT * FROM table`.
- `QueryContext.date_column` và `QueryContext.sync_date` là `Optional` — `None` khi full_reload.
- `SyncResult.sync_date` là `Optional[date]` — `None` cho full_reload run.

## Thiết kế class và trách nhiệm

### `src/etl.py`

- `ETL` chỉ orchestration.
- Không chứa SQL vendor-specific.
- Không chứa logic `pandas` chi tiết ngoài việc gọi service phù hợp.
- Flow chuẩn: detect source dialect, xác định ngày cần sync, lặp từng ngày, delete target cũ, extract, normalize, dedup, sanitize, format, load, log kết quả.

### `src/db/connection_manager.py`

- Tạo và quản lý kết nối source, target.
- Nhận vendor từ config để resolve dialect DB2 hoặc SQL Server; có thể mở rộng auto-detect ở phase hardening.
- Trả về dialect adapter phù hợp để service khác dùng mà không cần biết chi tiết vendor.

### `src/db/dialects/*.py`

- Chứa cú pháp SQL đặc thù cho DB2 và SQL Server.
- Nên có interface thống nhất cho các việc: quote identifier, build date cast, build pagination clause, build row number wrapper, build keyset predicate.

### `src/sql/query_builder.py`

- Build danh sách cột select.
- Build điều kiện lọc theo ngày.
- Build điều kiện primary key not null.
- Phối hợp với pagination strategy để sinh câu truy vấn extract hoàn chỉnh.

### `src/services/date_sync_service.py`

- So sánh source và target theo từng ngày.
- Trên SQL Server, dùng `COUNT_BIG` thay vì `COUNT` cho các bảng có khả năng vượt ngưỡng `int`.
- Hỗ trợ `count(distinct primary_key)` khi cần bỏ ảnh hưởng duplicate.
- Nếu primary key là composite key, không giả định có thể dùng trực tiếp `COUNT(DISTINCT ...)`; thay vào đó phải build `SELECT COUNT(*) FROM (SELECT DISTINCT ...)` theo cú pháp phù hợp cho từng dialect.
- Hỗ trợ `count(*)` khi business rule yêu cầu đếm tổng bản ghi.
- Có bộ lọc chỉ lấy ngày cuối tháng nếu config hoặc tham số run yêu cầu.
- Mặc định coi compare-by-count là heuristic rẻ. Nếu cần phát hiện thay đổi dữ liệu khi count không đổi, phải mở rộng compare mode bằng watermark, checksum hoặc hash.

### `src/transforms/date_normalizer.py`

- Chuẩn hóa cột ngày từ `datetime`, `date`, chuỗi hoặc số `yyyymmdd`.
- Loại các dòng có ngày không hợp lệ.
- Không phụ thuộc vào dialect database.

### `src/services/dedup_service.py`

- Ưu tiên deduplicate theo primary key.
- Nếu không có primary key, fallback theo cấu hình hoặc tập cột nghiệp vụ.
- Trả về cả dataframe đã khử trùng lặp và thống kê số dòng bị loại.

### `src/db/schema/metadata.py` và `src/transforms/type_formatter.py`

- Lấy metadata cột của bảng đích.
- Với Db2, ưu tiên `SYSCAT.COLUMNS`.
- Với SQL Server, ưu tiên `sys.columns` kết hợp `sys.types`; chỉ dùng `INFORMATION_SCHEMA` cho các trường hợp metadata tối giản.
- Map kiểu dữ liệu nguồn sang kiểu đích.
- Mặc định loại các cột hidden hoặc system-managed khỏi danh sách insert, trừ khi config yêu cầu rõ.
- Format dữ liệu trước khi insert để giảm lỗi runtime khi load.

### `src/transforms/datetime_sanitizer.py`

- Chặn các giá trị datetime vượt phạm vi mà SQL Server `datetime` chấp nhận.
- Không áp dụng ngưỡng `1753-01-01` một cách mù quáng cho mọi cột thời gian; nếu cột đích là `datetime2`, phải dùng range theo metadata thực tế của `datetime2`.
- Ưu tiên insert bằng parameter binding. Nếu phải build literal, dùng ISO 8601 để tránh phụ thuộc `SET DATEFORMAT` hoặc `SET LANGUAGE`.
- Sửa hoặc null hóa theo rule cấu hình.

### `src/streaming/strategies/*.py`

- `KeysetPaginationStrategy`: là lựa chọn mặc định khi có khóa tăng dần ổn định và index tốt.
- `RowNumberPaginationStrategy`: chỉ dùng khi có thứ tự sắp xếp xác định duy nhất; phải có test bảo vệ trường hợp duplicate sort key.
- `ModuloPaginationStrategy`: dùng khi cần chia tập dữ liệu thành nhiều phần song song trên một khóa số ổn định; đây là chiến lược partitioning, không phải cơ chế ordering.
- Với Db2 11.5 và SQL Server 2016, nếu triển khai chiến lược offset-based thì phải phát SQL theo cú pháp chuẩn `OFFSET/FETCH` của từng dialect và luôn kèm `ORDER BY` duy nhất.
- Mọi strategy phải cùng interface để `ExtractService` chọn theo config.

### `src/services/load_service.py`

- Xóa dữ liệu cũ trên target theo từng ngày trước khi load lại (`date_sync` mode).
- Với `full_reload` mode: gọi `truncate_target()` thay vì `delete_target_date()`.
- Chia dataframe thành batch.
- Dùng `ThreadPoolExecutor` để insert song song theo batch.
- Mỗi worker phải tự lấy connection hoặc cursor riêng; không chia sẻ DBAPI connection hoặc cursor giữa các thread.
- Gom kết quả bằng `as_completed` hoặc cơ chế tương đương; không chờ `future.result()` lồng bên trong task của worker.
- Gom lỗi theo batch và log rõ batch nào thất bại.

## Thứ tự triển khai bắt buộc theo vertical slice

1. Bootstrap project skeleton, config models, logger, `ETL.run()` rỗng nhưng chạy được.
   Commit gợi ý: `feat(etl): bootstrap project skeleton and orchestration flow`

2. Thêm `ConnectionManager`, source dialect resolution (config-driven) và base dialect interface.
    Commit gợi ý: `feat(db): add connection manager and source dialect resolution`

3. Thêm `DateSyncService` để xác định ngày cần sync bằng count an toàn theo vendor trước.
   Commit gợi ý: `feat(sync): compare source and target counts by date`

4. Mở rộng `DateSyncService` để hỗ trợ `count(distinct pk)`, composite primary key và filter ngày cuối tháng.
   Commit gợi ý: `feat(sync): support distinct primary key counts and month-end filter`

5. Thêm `QueryBuilder` và extract theo ngày bằng chunk reader cơ bản, có contract rõ về `ORDER BY` ổn định.
   Commit gợi ý: `feat(extract): add date-based extraction and chunked reads`

6. Thêm `DateNormalizer` và loại dòng ngày lỗi.
   Commit gợi ý: `feat(transform): normalize business date and drop invalid rows`

7. Thêm `DedupService`, ưu tiên theo primary key.
   Commit gợi ý: `feat(transform): deduplicate rows by primary key`

8. Thêm delete target theo ngày và load batch tuần tự để chốt flow end-to-end đơn giản trước.
   Commit gợi ý: `feat(load): replace target partition by sync date`

9. Thêm metadata reader theo catalog chính thống, type formatter và datetime sanitizer theo đúng target type.
   Commit gợi ý: `feat(load): format target data types and sanitize datetime values`

10. Nâng load sang `ThreadPoolExecutor` để insert song song theo batch với connection riêng cho từng worker.
    Commit gợi ý: `feat(load): parallelize batch inserts with thread pool`

11. Thêm các streaming strategy `keyset`, `row_number`, `modulo` sau khi flow nền đã ổn định và đã có test cho deterministic ordering.
    Commit gợi ý: `feat(streaming): add keyset row-number and modulo pagination strategies`

- Nếu load đầu tiên đi thẳng vào bảng đích thật với schema nhạy về kiểu dữ liệu hoặc datetime, cân nhắc kéo bước 9 lên trước bước 8.

12. Bổ sung log đầy đủ cho query, extract, delete, dedup, load và error handling.
    Commit gợi ý: `feat(logging): enrich ETL execution logs and error context`

## Quy tắc khi thêm feature mới

- Không triển khai đồng thời nhiều feature lớn trong một thay đổi.
- Mỗi feature phải đi qua đủ chu trình: thiết kế interface, code tối thiểu chạy được, test hẹp, sau đó mới mở rộng.
- Nếu cần refactor để chuẩn bị cho feature mới, tách refactor thành commit riêng trước feature commit.
- Không viết abstraction mới nếu chưa có ít nhất một call path thật trong `ETL.run()` cần tới nó.
- Ưu tiên hoàn thành một luồng chạy đơn giản end-to-end trước, sau đó mới tối ưu hiệu năng và song song hóa.

## Quy tắc test và validation cho từng commit

- Mỗi commit phải có ít nhất một validation hẹp cho phần vừa thêm: unit test, integration test nhỏ hoặc smoke test có log rõ ràng.
- `tests/unit/` ưu tiên cho query builder, date normalizer, dedup, datetime sanitizer, pagination strategy.
- `tests/integration/` dùng cho flow DB2 hoặc SQL Server giả lập, hoặc kiểm tra orchestration end-to-end theo một ngày.
- Thêm test riêng cho các case dễ sai theo version hiện tại: composite primary key distinct count, `COUNT_BIG` path trên SQL Server, non-unique ordering trong paging, `datetime` so với `datetime2`.
- Không thêm feature mới khi feature trước chưa có kiểm chứng tối thiểu.
- Cập nhật `TODOS.md` ngay khi một bước được bắt đầu, hoàn tất hoặc bị block để giữ roadmap nhất quán với code thực tế.

## Những hành vi cần tránh

- Không để `ETL` trực tiếp thao tác `pandas` phức tạp và SQL string cùng lúc.
- Không hard-code cú pháp DB2 hoặc SQL Server trong service nghiệp vụ.
- Không trộn dedup, date normalization và type formatting vào một hàm lớn.
- Không thêm tối ưu song song quá sớm khi chưa có flow tuần tự ổn định.
- Không gom nhiều feature vào một git commit kiểu “big bang”.
- Không dùng `INFORMATION_SCHEMA` của SQL Server cho metadata đầy đủ khi cần hidden, temporal, encryption hoặc type detail.
- Không dùng `LIMIT` cho Db2 trong code chính thức của dự án.
- Không dùng `OFFSET/FETCH` hoặc `ROW_NUMBER()` trên một `ORDER BY` không duy nhất rồi kỳ vọng kết quả ổn định.
- Không chia sẻ một connection hoặc cursor DB giữa nhiều worker thread.

## Khi cần mở rộng thêm

- Nếu thêm database source mới, chỉ mở rộng dialect layer và các test liên quan.
- Nếu thêm chiến lược phân trang mới, cài đặt theo interface strategy hiện có và thêm test riêng cho SQL phát sinh.
- Nếu thay đổi rule duplicate, xử lý trong `DedupService` hoặc `duplicate_handler.py`, không chèn logic rẽ nhánh rải rác trong flow tổng.
- Nếu compare-by-count không còn đủ chính xác, thêm compare mode mới thay vì nhồi thêm nhánh xử lý vào `DateSyncService` hiện tại.
