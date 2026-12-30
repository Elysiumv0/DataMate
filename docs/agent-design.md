# DataMate — Thiết kế Kiến trúc Agent Production (`docs/agent-design.md`)

> **TARGET DESIGN — chưa phải trạng thái triển khai.** Tài liệu này mô tả kiến trúc đích, không phải biên bản năng lực hiện có. Cụ thể, **parameterized Trusted Asset fast path**, **negative-guard routing**, **parallel GROUND** và **`max_wall_time_s = 30`** là mục tiêu thiết kế; implementation hiện tại chưa triển khai đầy đủ các cơ chế này. Đối chiếu code và acceptance gates tại [Production Gap Analysis — audit 2026-12-16](agent-production-gap-analysis.md).

> **Mục tiêu:** Thiết kế chi tiết hệ thống Analytical Agent chạy trên nền **Gold DuckDB + Semantic Model** cho sản phẩm SaaS đa ngành, 100% self-hosted (`Qwen3.5-9B` lúc dev trên Colab → `Qwen4-35B-A3B` lúc production), tích hợp đủ **10 mảng Agent Engineering** và các mẫu thiết kế thực chiến từ **Snowflake Cortex Analyst, Databricks Genie, Uber QueryGPT, Pinterest và Wren AI**.

---

## 1. Hợp đồng đầu ra chuẩn SaaS (`AgentResponse`)

Sản phẩm **không** trả về một giá trị JSON cụt như cuộc thi. Mọi câu hỏi đều trả về `AgentResponse` có cấu trúc, tái lập và kiểm chứng được:

```json
{
  "trace_id": "tr_9a81f2c3...",
  "workspace_id": "biz_108",
  "snapshot_id": "snap_4b7e91...",
  "status": "answered",
  "answer": {
    "value_type": "number",
    "value": 48250000,
    "unit": "VND",
    "formatted": "48.250.000 đ"
  },
  "period": {
    "start_date": "2026-08-01",
    "end_date": "2026-08-27",
    "as_of_date": "2026-08-27",
    "label": "Tháng 8/2026 (tính đến 27/08/2026)"
  },
  "freshness": {
    "workspace_date_min": "2025-01-01",
    "workspace_date_max": "2026-08-27",
    "partial_period_warning": false
  },
  "applied_rules": [
    "Bỏ đơn huỷ và đơn trả hàng (kể cả trả một phần)",
    "Doanh thu = tổng thành tiền dòng hàng sau giảm giá dòng, không trừ voucher đơn, không VAT/ship"
  ],
  "evidence": {
    "engine": "duckdb_sql",
    "code": "SELECT SUM(ct.thanh_tien) ...",
    "tables_used": ["danh_sach_hoa_don", "danh_sach_hoa_don_chi_tiet"],
    "row_count_scanned": 12480,
    "dedup_view_used": false,
    "lineage_id": "lin_7c12a0..."
  },
  "clarification": null,
  "missing_data_detail": null,
  "versions": {
    "parser_version": "de-v0.1.0",
    "semantic_model_version": "mdl-v0.1",
    "profile_version": "wp-v1",
    "prompt_version": "agent-v0.1",
    "model_id": "Qwen/Qwen3.5-9B"
  }
}
```

Các trạng thái `status` hợp lệ:
- `answered`: Có đủ dữ liệu, đã qua Verifier và có `evidence` đầy đủ.
- `missing_data`: Dữ liệu không đủ để trả lời (thiếu cột/bảng, ngoài khoảng ngày `workspace_date_min..max`, hoặc câu hỏi chủ quan) — kèm `missing_data_detail` chỉ rõ thiếu gì để khách bổ sung.
- `clarification_required`: Câu hỏi mơ hồ có >=2 cách hiểu hợp lý (chế độ SaaS) — kèm danh sách lựa chọn cụ thể.
- `abstained`: Hệ thống không đạt ngưỡng tin cậy sau retry / Verifier phát hiện mâu thuẫn (không đoán bừa).
- `technical_error`: Lỗi hạ tầng/timeout có mã lỗi an toàn (không bao giờ đánh đồng với `missing_data` hay `0`).

---

## 2. Kiến trúc Orchestration (Hybrid Agentic FSM — Mức tự chủ 3/5)

```mermaid
flowchart TD
    IN["Question + as_of_date + WorkspaceProfile"] --> S1["1. TRIAGE & GUARD<br/>Check Negative Guardrails<br/>+ Trusted Asset Match"]
    S1 -->|"Hit Negative Guardrail"| MD["missing_data"]
    S1 -->|"Hit Trusted Asset"| TA["Execute Parameterized SQL<br/>(1-step fast path)"]
    S1 -->|"Ad-hoc Analytical Query"| S2["2. GROUND (Parallel)<br/>resolve_time_window (Python/calendar)<br/>+ resolve_entity (_dm_entity_index)"]
    S2 --> S3["3. COMPUTE<br/>Generate DuckDB SQL / Python<br/>-> SQL AST Validator (sqlglot)<br/>-> Read-only Sandbox (retry <= 2)"]
    TA --> S4
    S3 --> S4["4. VERIFY & CALIBRATE<br/>Coverage Guard + Fan-out Check<br/>+ Entity/Unit/Format Sanity"]
    S4 -->|"Pass"| ANS["5. FORMAT<br/>AgentResponse + Evidence + Trace"]
    S4 -->|"Fail & Retries Left"| S3
    S4 -->|"Fail & Out of Budget"| AB["abstained (Eval) /<br/>clarification_required (SaaS)"]
```

- **Tự xây FSM gọn (~250 dòng)**, mục tiêu **2–3 LLM calls/câu** (theo quy luật $p^n$, giữ chuỗi ngắn để tối đa hóa `pass^k`).
- **Ngân sách cứng ở Harness:** `max_steps = 6`, `max_llm_calls = 5`, `max_code_retries = 2`, `max_wall_time_s = 30`.

---

## 3. Bộ 5 Tools kiểm soát (Tool Engineering + Big Tech Guardrails)

Mọi tool đều **100% read-only**, có **Pydantic strict schema validation**, **idempotent**, và hỗ trợ **parallel tool calls**:

| Tool | Vai trò | Guardrail bắt buộc |
|---|---|---|
| `inspect_schema(tables?)` | Đọc `_dm_table_catalog`, `_dm_semantic_tables`, `_dm_semantic_relationships` | Chỉ xem bảng thuộc đúng `(workspace_id, snapshot_id)` |
| `resolve_entity(query, table?, column?, limit=10)` | Tìm thực thể trên `_dm_entity_index` theo `folded_value` (bỏ dấu + token overlap) | Chống LLM bịa chuỗi `WHERE` khi câu hỏi không dấu / sai Telex |
| `resolve_time_window(intent, as_of_date, params)` | Tính tất định `[start, end]` và kỳ so sánh từ Python + `calendar.csv` (tuần T2–CN, MTD cùng số ngày, Tết âm lịch) | Loại bỏ 100% lỗi LLM tự tính lịch |
| `run_duckdb_sql(sql)` | Chạy SQL trên Gold DuckDB | **SQL AST Validator (`sqlglot`)** chặn DDL/DML/external access + cảnh báo **fan-out join** dựa trên `_dm_semantic_relationships` + `read_only=True`, `enable_external_access=false`, `memory_limit='512MB'`, `limit <= 100` dòng trả context |
| `run_python_sandbox(code)` | Chạy thuật toán nhiều bước (công nợ theo lần thu, lô gần hết hạn, hiệu ứng tăng giá) | Subprocess cô lập, không mạng, cấm `os/subprocess/socket/write`, chỉ cấp kết nối DuckDB read-only, timeout cứng 10s |

---

## 4. Semantic Layer, Trusted Assets & Context Engineering

1. **Prefix Caching cho vLLM (`Qwen3.5-9B` / `Qwen4-35B-A3B`):**
   - *Static Prefix (cache theo workspace + snapshot):* System instructions + 5 Tool schemas + `WorkspaceProfile` + Compact `semantic_model.yaml` (bảng, role, grain, PK, relationships, `negative_guardrails`, `date_coverage`).
   - *Dynamic Suffix:* Câu hỏi + `as_of_date` + kết quả tool đã nén.
2. **Context Compression:** Kết quả SQL >50 dòng nén thành `head(20) + tail(5) + total_rows + numeric summary`; traceback chỉ giữ 3 dòng gốc.
3. **Trusted Assets / Verified Query Repository (VQR — học từ Snowflake & Databricks):**
   - Lưu riêng theo `workspace_id`: các mẫu `(intent_signature, parameterized_sql, verified_by, snapshot_schema_hash)`.
   - Khi schema thay đổi (Schema Drift), các Trusted Assets liên quan tự động bị gắn cờ `needs_reverification` để không chạy sai âm thầm.

---

## 5. Memory, State, Security & Observability

- **Execution State & Checkpointing:** `AgentExecutionState` lưu theo từng bước trong `CatalogStore` để audit/replay; tách biệt với Long-Term Semantic Memory (`WorkspaceProfile` + `TrustedAssets` theo `workspace_id`).
- **Security (Code-enforced):**
  - Bọc `README.md` và mọi cell value trong thẻ `<untrusted_data>` chống prompt injection.
  - Mỗi phiên chỉ mount đúng 1 file Gold DuckDB của tenant hiện tại (Tenant Isolation cứng).
  - Verifier độc lập bằng code Python là cửa cuối cùng — LLM không tự quyết định bỏ qua cảnh báo `date_coverage` hay `missing_data`.
- **Waterfall Span Tracing (`datamate.eval.trace`):**
  - Ghi span chi tiết cho từng giai đoạn (`triage → llm_1 → tool:resolve_time → tool:resolve_entity → llm_2 → sql_ast_check → tool:run_duckdb_sql → verifier → format`) gồm `duration_ms`, `tokens_in`, `tokens_out`, `status`, `error_code`.
  - Xuất JSONL trace (tương thích Langfuse / Arize Phoenix / Grafana Tempo) + Prometheus metrics + PII scrubber.

---

## 6. Chiến lược chạy Dev (Local CPU) vs Inference thật (Colab GPU)

- **Máy local (CPU, 0 VRAM):**
  - Chạy toàn bộ unit tests, DE pipeline, SQL AST Validator, Sandbox, Verifier, Production Eval Harness (`src/datamate/eval/`), và end-to-end tests với `MockModelClient`.
- **Google Colab (GPU T4 16GB / L4 / A100):**
  - Chạy 1 notebook mỏng: khởi động `vLLM` phục vụ `Qwen/Qwen3.5-9B` (Q4/AWQ hoặc FP8 tùy GPU, `--enable-prefix-caching`, `--max-model-len 32768`), rồi gọi `datamate-eval` chạy trên split **24 Dev / 6 Holdout** và tải về báo cáo `ProductionScorecard` + `traces.jsonl` để phân tích lỗi trên máy local.

---

## 7. Production Evaluation Scorecard (Thay cho PA cuộc thi)

Đánh giá đa chiều trên **3 tầng**:
1. **Outcome Metrics:** Selective Accuracy (Exact Match + Tolerance Match ≤0,1% / ≤1 đồng), Answerable Coverage, False-Answer / Hallucination Rate (FAR), Missing-Data Detection Recall & Precision, Weighted Severity Error.
2. **Trajectory & Process Metrics:** Tool Error Rate, Recovery Rate, Policy Compliance (`as_of_date`, `read_only`, `evidence_grounded`), Avg LLM Steps/Query.
3. **Consistency & Ops SLO:** `pass@k` và **`pass^k`** (với `k=3` trên holdout), Latency p50/p95, Tokens & GPU-seconds/query, phân nhóm lỗi tự động theo tầng (*DE / Entity / Time / SQL-Logic / Verifier / Runtime*).
