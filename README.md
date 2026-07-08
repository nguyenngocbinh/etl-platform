# ETL Platform

Nền tảng ETL theo kiến trúc module, định hướng plugin, hỗ trợ nhiều hệ quản trị CSDL và nhiều chiến lược extract/load.

## Cấu trúc chính

- `src/core`: kiểu dữ liệu, contract, exception dùng chung.
- `src/config`: nạp/resolve/validate cấu hình pipeline.
- `src/execution`: engine thực thi DAG task ETL.
- `src/plugins`: plugin dialect, streaming strategy, transform, validation.
- `src/observability`: logging, metrics, tracing, alert.
- `src/state`: quản lý checkpoint và trạng thái pipeline run.

## Chạy nhanh local

```bash
python -m src.main
```

## Gợi ý bước tiếp theo

1. Hoàn thiện schema cấu hình trong `src/config/schemas`.
2. Cài đặt `ExecutionEngine` và task lifecycle.
3. Bổ sung unit test cho mỗi module trong `tests/unit`.
