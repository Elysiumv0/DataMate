# DataMate V2 — Kiến trúc Production (Self-Hosted Multi-Industry SaaS)

> **Trạng thái:** Kiến trúc V2 đã chốt dựa trên phân tích thực nghiệm toàn bộ `train.zip` (30 doanh nghiệp, 128 file dữ liệu, 3.000 câu hỏi).
> **Nguyên tắc cốt lõi:** Riêng tư dữ liệu tuyệt đối (self-hosted), đa ngành (không khóa cứng intent), chuẩn Data Engineering Medallion có khả năng scale ngang và giám sát đầy đủ (Observability & Lineage).

---

## 1. Mục tiêu sản phẩm & Cầu nối SaaS ↔ Benchmark

| Chiều thiết kế | Quyết định V2 | Lý do thực nghiệm |
|---|---|---|
| **Phạm vi ngành** | Đa ngành (F&B, tạp hóa, nhà thuốc, VLXD, phòng khám, trường học, văn phòng...) | >80% câu hỏi trong `train.zip` vượt xa 4 intent bán hàng cơ bản; QueryPlan đóng cứng không scale sang ngành mới. |
| **Riêng tư dữ liệu** | **100% Self-Hosted** (không gửi dữ liệu thô ra LLM API bên thứ ba) | Dữ liệu doanh thu, công nợ, khách hàng, giá vốn nhạy cảm cao. |
| **Chế độ vận hành** | **1 lõi duy nhất, 2 chế độ nạp `WorkspaceProfile`:**<br>• *SaaS Mode:* Agent đề xuất profile → chủ doanh nghiệp duyệt/sửa 1 lần.<br>• *Benchmark Mode:* Tự nạp từ `README.md` + `rulebook.md` + `calendar.csv`. | Giữ nguyên UX an toàn (approve-once) khi ra sản phẩm thật, đồng thời benchmark tự động được trên `train`/`public_test`/`private_test`. |
| **Độ tin cậy** | Trả lời có căn cứ (`evidence` + `lineage_id`), tách rõ `answered` / `unanswerable` / `clarification_required` / `abstain` / `technical_error` | Metric PA (+1 / 0 / -1) phản ánh đúng thực tế SaaS: trả lời sai gây mất niềm tin lớn hơn hỏi lại hoặc từ chối có lý do. |

---

## 2. Kiến trúc tổng thể (Modular Monolith → Scale-out Ready)

```mermaid
flowchart LR
    U["Tenant Upload<br/>(CSV / XLSX / SQLite)"] --> CP["Control Plane<br/>Idempotent State Machine"]
    CP --> B["Bronze Tier<br/>Raw Immutable + SHA-256<br/>(LocalFS / S3-MinIO)"]
    B --> S["Silver Tier<br/>Clean & Typed Parquet<br/>+ Quarantine Dead-Letter"]
    S --> DQ["DQ & Drift Gate<br/>Row Conservation + Alerts"]
    DQ --> G["Gold Tier<br/>Read-Only DuckDB<br/>+ Entity Search Index"]
    G --> WP["WorkspaceProfile<br/>(Approve-Once / Rulebook)"]
    WP --> AG["Self-Hosted Agent<br/>Explore -> Code/SQL -> Verify<br/>(Qwen3.5-9B Dev / Qwen4-35B-A3B Prod)"]
    AG <--> SB["Isolated Read-Only Sandbox<br/>(DuckDB + Python, No Net)"]
    AG --> OUT["Typed Answer + Evidence<br/>+ End-to-End Lineage"]

    CP -.-> OBS["Observability Plane<br/>PII-Scrubbed JSON Logs + Trace ID<br/>Prometheus Metrics + Lineage DB"]
    DQ -.-> OBS
    AG -.-> OBS
```

### Tách biên hạ tầng để scale không cần viết lại nghiệp vụ

| Thành phần | Giai đoạn 1 (Dev / Pilot) | Giai đoạn Scale (Multi-Tenant SaaS) | Giao diện trừu tượng |
|---|---|---|---|
| **Object Storage (Bronze/Silver/Gold)** | `LocalObjectStore` (atomic write, path-safe) | S3 / MinIO (mỗi `workspace_id` một prefix riêng) | `datamate.storage.ObjectStore` |
| **Metadata, Lineage & DQ Catalog** | `SQLiteCatalogStore` (WAL mode, tenant-scoped) | PostgreSQL (RLS theo `workspace_id`) | `datamate.storage.CatalogStore` |
| **Job Orchestration** | In-process idempotent runner | Redis + Celery / Temporal / K8s Jobs | `IngestPipeline` state machine |
| **LLM Inference** | `Qwen3.5-9B` (Q4/Q8) qua vLLM / Ollama | `Qwen4-35B-A3B` (INT4/FP8) qua vLLM cluster | OpenAI-compatible `ModelClient` |

---

## 3. Pipeline Data Engineering chuẩn Medallion (Triển khai chi tiết)

Dựa trên khảo sát thực tế 128 file của `train.zip`, tầng Data Engineering phải giải quyết tất định 8 nhóm dữ liệu bẩn phổ biến của SME Việt Nam **trước khi Agent chạm vào dữ liệu**:

### 3.1. State Machine bất biến & Idempotent
Mỗi lần ingest tạo `job_id` và tính `idempotency_key = sha256(workspace_id + sorted(file_sha256) + parser_version)`:
`UPLOADED → VALIDATING → BRONZE_STORED → SILVER_PARSED → DQ_CHECKED → GOLD_MATERIALIZED → READY` *(hoặc `FAILED` có mã lỗi rõ ràng)*.
Upload trùng bộ file cùng `parser_version` trả lại ngay `snapshot_id` cũ (zero redundant compute).

### 3.2. Tầng Bronze (Raw Immutable & Security Guard)
- Kiểm tra giới hạn kích thước file (`max_file_size_bytes`), chống zip-bomb trên `.xlsx` (`max_zip_uncompressed_bytes`), chống path traversal, không chạy macro/formula động.
- Lưu nguyên bản file gốc kèm `SHA-256` vào `workspaces/{workspace_id}/bronze/{snapshot_id}/...`.
- Xử lý giải mã tên file tiếng Việt trong archive (UTF-8 / CP437 fallback).

### 3.3. Tầng Silver (Messy-Data Normalization + Quarantine Dead-Letter)
1. **Đọc đa nguồn hiệu năng cao:**
   - `.xlsx`: dùng `python-calamine` (Rust engine, nhanh gấp 10–30 lần openpyxl), fallback `openpyxl` read-only.
   - `.csv`: tự nhận diện UTF-8-BOM / UTF-8 / CP1252 và delimiter (`,`, `;`, `\t`).
   - `.sqlite`: kết nối chế độ `mode=ro` immutable, cấm load extension, đọc trực tiếp toàn bộ bảng người dùng.
2. **Phát hiện vùng bảng thật (Header & Preamble Detection):**
   - Quét tối đa 25 dòng đầu để bỏ banner công ty, dòng lọc trạng thái (`['Trạng thái đơn hàng', 'Đặt hàng (Đã duyệt)']`), và header phân nhóm 2 tầng (`['Hàng', '', '', 'Tiền', '', '', 'Đơn']`) — xuất hiện ở 28/107 file `.xlsx` trong `train.zip`.
   - Loại bỏ dòng trống và dòng tổng cộng cuối bảng (`^Tổng cộng:?$`, `^Total:?$`) nhưng **không xóa nhầm** tên sản phẩm chứa từ "Total" (như `"Bay thợ hồ Total 160mm"`).
3. **Tự động hợp nhất bảng tách mảnh (Schema-Aware Coalescing):**
   - Hợp nhất các sheet theo tháng trong cùng 1 workbook (`T01_2025..T12_2025`, `04.2025..`, `Thang 02 2026`) VÀ các file tách phần (`_1`, `_2`, `_2025`, `_2026`) khi tập cột chuẩn hóa trùng khớp (≥85% overlap).
   - Giữ riêng từng bảng khi các sheet trong cùng workbook là các thực thể khác nhau (`DanhSachHoaDon`, `DanhSachSanPham`, `BaoCaoTonKho`...).
   - Luôn gắn cột lineage `_source_file`, `_source_sheet` để truy vết từng dòng.
4. **Forward-Fill an toàn cho dòng lặp theo nhóm đơn:**
   - Chỉ kích hoạt khi tồn tại cột khóa nhóm (`ma_don_hang`, `ma_hoa_don`, `ma_bill`, `ma_phieu`...) có mẫu điền ở dòng đầu đơn và để trống ở các dòng hàng tiếp theo (5%–85% trống).
   - Chỉ forward-fill các cột cấp đơn (có tỷ lệ có giá trị cao ở dòng đầu nhóm và trống ở dòng tiếp theo); **tuyệt đối không** forward-fill cột thưa (như `email`, `ghi_chu`, `hinh_anh`, `bao_hanh`). Ghi nhận số ô đã fill vào `ColumnProfile`.
5. **Chuẩn hóa kiểu dữ liệu tiếng Việt & Tách đơn vị dính số:**
   - **Unicode:** NFC normalization + bỏ zero-width/NBSP cho mọi ô văn bản.
   - **Tiền & Số bẩn:** parse thống nhất `"35,000"`, `"53.500đ"`, `"-53.500đ"`, `"39k"`, `"(50,000)"`, `"1.500.000 VNĐ"`.
   - **Số lượng dính đơn vị** (ví dụ `"3 chai"` lẫn với `4.0` trong cùng cột): tách số vào cột chính và tự sinh cột phụ `<col>__unit` để không mất thông tin đơn vị.
   - **Ngày & Thời gian:** `dd/mm/yyyy`, `yyyy-mm-dd`, datetime gốc từ Excel, và `dd/mm` không ghi năm → tự nội suy năm từ tên sheet/file (đúng quy ước sổ bán hàng theo tháng).
6. **Quarantine Dead-Letter & Row Conservation:**
   - Dòng bị hỏng parse nghiêm trọng (ô số/ngày không parse được thành rác) được đẩy sang bảng `quarantine/<table_name>.parquet` kèm cột `_quarantine_reason` thay vì làm sập job hoặc âm thầm mất dữ liệu.
   - Kiểm chứng bất biến kế toán dòng (**Row Conservation**):
     `bronze_raw_rows == header_and_preamble + blank_rows + subtotal_rows + quarantined_rows + silver_valid_rows`.

### 3.4. Tầng DQ & Schema Drift Gate
- Kiểm tra tỷ lệ `quarantine_ratio` (cảnh báo khi >2%), tỷ lệ `parse_error_ratio` theo từng cột, cột rỗng 100%, phát hiện khoảng thời gian phủ dữ liệu (`date_coverage_min..max`).
- So sánh `schema_hash` và danh sách cột/kiểu dữ liệu với snapshot liền trước của cùng `workspace_id` để phát hiện **Schema Drift** (`table_added`, `table_removed`, `column_added`, `column_removed`, `type_changed`).

### 3.5. Tầng Gold (Read-Only DuckDB + Entity Search Index)
- Tạo file DuckDB snapshot (`gold/workspace.duckdb`) với View trỏ tới từng bảng Silver Parquet (và bảng Quarantine để audit).
- Tự động xây bảng **`_dm_entity_index`** chứa các giá trị thực thể rời rạc (tên sản phẩm, mã hàng, nhóm hàng, tên khách, hoạt chất, kênh bán, trạng thái đơn...) kèm cột **`folded_value`** (bỏ dấu tiếng Việt, chữ thường) để Agent tra cứu chính xác tên có dấu từ câu hỏi không dấu/gõ lỗi Telex.

---

## 4. Chiến lược Model Self-Host & Đánh giá dữ liệu `train.zip`

### 4.1. Lộ trình Model (OpenAI-compatible `ModelClient`)
- **Giai đoạn Dev & Local/Colab Testing:** **`Qwen3.5-9B`**
  - ~9.7B tham số, native context 262k, multimodal.
  - Quant **Q4_K_M** chỉ tốn **~5.5 GB VRAM** (chạy mượt trên GPU 8GB / Colab T4 16GB ở context 32k); **Q8_0** tốn ~11 GB VRAM (chạy tốt trên GPU 16GB).
  - Đủ mạnh cho vòng lặp dev, debug prompt/tool-calling, và đo baseline PA nhanh với chi phí thấp.
- **Giai đoạn Production Multi-Tenant:** **`Qwen4-35B-A3B`** (MoE: 35B tổng / **3B active**)
  - Tốc độ sinh token ngang model 3B nhưng năng lực reasoning/coding tầm 35B, có `reasoning_effort` điều chỉnh theo độ khó câu hỏi.
  - Deploy qua **vLLM** (`INT4/NVFP4` trên 1 GPU 40–48GB VRAM hoặc `FP8` trên 1 GPU 80GB VRAM, giới hạn `--max-model-len 32768`, bật `--kv-cache-dtype fp8`, Host RAM ≥64GB cho bảng N-gram embedding).

### 4.2. Dữ liệu `train.zip` đã đủ để model học chưa?
- **Đã đủ để làm Benchmark nội bộ nghiêm ngặt:** 3.000 câu hỏi trên 30 doanh nghiệp → chia cứng **24 doanh nghiệp (~2.400 câu) làm Dev** và **6 doanh nghiệp (~600 câu) làm Internal Holdout** (chia theo `business_id`, cân bằng giữa `.xlsx`/`.csv`/`.sqlite`/mixed, không rò rỉ schema giữa dev và holdout).
- **Chưa nên (và chưa đủ để) fine-tune model thành một "mô hình đa ngành tổng quát":**
  1. `train.zip` chỉ có **đáp án cuối (`answers.jsonl`)**, **không có chuỗi suy luận / câu SQL / code chuẩn (gold trajectories)** để supervised fine-tuning trực tiếp.
  2. 30 doanh nghiệp tập trung vào một số nhóm ngành nhất định; fine-tune sớm dễ gây **overfit vào quy tắc của `rulebook.md` cuộc thi** và làm hỏng khả năng tuân theo định nghĩa riêng của khách hàng SaaS mới.
  3. **Lưu ý bản quyền:** Cần kiểm tra điều khoản sử dụng dữ liệu Zalo AI Challenge trước khi đưa vào trọng số model thương mại.
- **Chiến lược đúng:** Đạt độ chính xác cao trước bằng **Data Engineering sạch + Entity Search Tool + Sandboxed Code/SQL Agent + Verifier** với model gốc (`Qwen3.5-9B` → `Qwen4-35B-A3B`). Sau khi đo baseline PA trên 6 shop holdout, chỉ cân nhắc **Rejection-Sampling SFT / GRPO** (tự sinh trajectory đúng trên 24 shop dev + dữ liệu synthetic đa ngành mới) nếu lỗi thực sự nằm ở model chứ không phải ở tầng DE/Verifier.

---

## 5. Observability, Monitoring & Bảo mật

- **Structured JSON Logging + Trace Propagation (`datamate.observability.logging`):** Mọi log bắt buộc gắn `trace_id`, `workspace_id`, `job_id`, `snapshot_id`. Bộ lọc `_scrub_sensitive_fields` tự động che (`[REDACTED]`) mọi trường nhạy cảm (PII, `raw_row`, `cell_value`, `phone`, `cccd`, `email`, `address`, secrets).
- **Prometheus Metrics (`datamate.observability.metrics`):**
  - `datamate_ingest_jobs_total{status,workspace_id}`
  - `datamate_ingest_duration_seconds{stage}`
  - `datamate_rows_processed_total{tier}` (`bronze`, `silver`, `quarantine`, `dropped_subtotal`, `dropped_blank`)
  - `datamate_dq_alerts_total{severity,code}`
  - `datamate_schema_drift_events_total{drift_type}`
- **End-to-End Lineage (`CatalogStore`):** Lưu trọn chuỗi bất biến `job_id → trace_id → bronze_files(sha256) → silver_tables(parquet + schema_hash + row_conservation) → dq_report → gold_duckdb`.

---

## 6. Cấu trúc Repository

```text
DataMate/
├── docs/
│   └── production-blueprint.md
├── pyproject.toml
├── src/datamate/
│   ├── config.py                     # Resource limits, ModelConfig, paths
│   ├── observability/
│   │   ├── logging.py                # Structlog JSON + trace_id + PII scrubber
│   │   └── metrics.py                # Prometheus-compatible metrics registry
│   ├── storage/
│   │   ├── object_store.py           # ObjectStore protocol + LocalObjectStore (S3-ready)
│   │   └── catalog_store.py          # CatalogStore protocol + SQLiteCatalogStore (Postgres-ready)
│   ├── de/
│   │   ├── contracts.py              # Pydantic contracts (Bronze/Silver/DQ/Manifest)
│   │   ├── normalizers.py            # VN NFC/fold, messy numbers/dates, header/subtotal detect
│   │   ├── readers.py                # Safe CSV, XLSX (calamine/openpyxl + zip-bomb guard), SQLite
│   │   ├── silver_transform.py       # Coalescing, safe forward-fill, typing, quarantine, conservation
│   │   ├── dq.py                     # Automated DQ alerts & Schema Drift detection
│   │   ├── gold.py                   # Read-only DuckDB materializer & Entity Search Index
│   │   └── pipeline.py               # Idempotent State-Machine Ingest Orchestrator
│   └── cli/
│       └── ingest_cli.py             # CLI ingest & diagnostics
└── tests/
    ├── test_normalizers.py
    ├── test_pipeline_messy.py
    └── test_observability_lineage.py
```

---

## 7. Lộ trình triển khai theo cổng kiểm chứng (Gates)

- **Gate 1 (Đang làm) — Data Engineering Core & Observability:** Chạy ingest thành công 30/30 doanh nghiệp trong `train.zip`, đảm bảo 100% `row_conservation`, ghi nhận DQ alerts, phát hiện schema drift, sinh Entity Index và export Prometheus metrics.
- **Gate 2 — Evaluation Harness & Benchmark Split:** Chia cứng 24 dev / 6 holdout theo `business_id`, cài đặt bộ chấm điểm chuẩn PA (khớp đủ 8 kiểu đáp án + alias + làm tròn + thứ tự list/table).
- **Gate 3 — Sandboxed Code/SQL Agent (`Qwen3.5-9B` Dev → `Qwen4-35B-A3B` Prod):** Vòng lặp Explore → Code/SQL → Verify trên DuckDB read-only + Entity Search Tool + Calendar Tool + Verifier guardrails.
- **Gate 4 — SaaS API & Approve-Once UI:** FastAPI adapter mỏng, async worker queue, UI duyệt `WorkspaceProfile` và xem `DQReport` / `Evidence Lineage`.
