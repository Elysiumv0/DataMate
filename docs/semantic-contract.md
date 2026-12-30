# Workspace Semantic Contract

DataMate không giả định mọi cửa hàng dùng chung định nghĩa “doanh thu”, “bán chạy”, “công nợ” hay “đợt giao”. Mỗi workspace có thể có một **Semantic Contract** được version hóa và gắn với `schema_hash`.

## Nguyên tắc

1. **Draft không phải trusted rule.** Draft chỉ chứa các open question cần onboarding; rule nháp không được đưa vào phần approved context.
2. **Approve once.** Khi người dùng trả lời một open question, câu trả lời trở thành rule mới, contract tăng version và câu hỏi đó bị xóa.
3. **Không tự động approve hàng loạt.** Khi resolve một draft, các rule nháp khác không được mang vào contract approved.
4. **Schema drift vô hiệu hóa contract tại runtime.** `answer_question()` chỉ load contract có đúng `schema_hash`; cần review khi schema thay đổi.
5. **Cache theo contract version.** Đổi `wp-v1` → `wp-v2` làm cache key thay đổi, tránh trả lại kết quả theo nghiệp vụ cũ.
6. **Lưu lịch sử.** Active profile nằm ở `workspace_profiles`; lịch sử bất biến theo `(workspace_id, schema_hash, contract_version)` nằm ở `workspace_profile_versions`.

## Flow chạy

```text
Draft + open questions
  → câu hỏi liên quan và các lựa chọn làm thay đổi đáp án
  → clarification_required trước SQL
  → người dùng chọn/xác nhận
  → approved rule + contract version mới
  → các câu hỏi sau dùng rule, không hỏi lại
```

Nếu không có open question phù hợp và trường hợp ít rủi ro, model có thể dùng mặc định nhưng phải ghi giả định trong `applied_rules`. Nếu thiếu dữ liệu thay vì thiếu định nghĩa, response phải là `missing_data`.

### Hard preflight gate

Khi contract có open questions, FSM chạy một `llm:semantic_preflight` **không cấp SQL/Python tool**:

- `clarification_required` hoặc output không hợp lệ → return ngay, `tool_calls=0`.
- `semantic_clear` khi open question không liên quan → mở compute tools và loại open question khỏi context của phần tính toán để tránh hỏi lặp lại.

Như vậy việc model tự chạy SQL để “tham khảo” trước khi hỏi không thể xảy ra trong đường draft này. Preflight chỉ thêm một LLM call khi workspace còn open questions.

## Ví dụ tích hợp

```python
from datamate.agent.orchestrator.fsm import DataMateAgent
from datamate.infra.memory.store import (
    AgentMemoryStore,
    WorkspaceOpenQuestion,
    WorkspaceProfile,
)

memory = AgentMemoryStore(".datamate/memory.sqlite")
agent = DataMateAgent(model_client=model_client, memory_store=memory)

agent.upsert_semantic_contract(
    WorkspaceProfile(
        workspace_id="biz_001",
        schema_hash=manifest.schema_hash,
        status="draft",
        open_questions=[
            WorkspaceOpenQuestion(
                question_id="ranking_metric",
                question="'Bán chạy nhất' được tính theo đại lượng nào?",
                options=["quantity_base_unit", "revenue", "order_count"],
                topics=["bán chạy", "xếp hạng sản phẩm"],
            )
        ],
    )
)

# Sau khi UI thu thập câu trả lời của chủ cửa hàng:
contract = agent.resolve_semantic_question(
    workspace_id="biz_001",
    schema_hash=manifest.schema_hash,
    question_id="ranking_metric",
    answer_rule="Bán chạy xếp theo số lượng quy về đơn vị cơ bản, không theo doanh thu.",
)
assert contract.profile_version == "wp-v2"
```

Mỗi lần gọi `answer_question()` phải truyền `schema_hash=manifest.schema_hash` và dùng cùng `memory_store`. Response trả về `versions.profile_version` để audit contract đã áp dụng.

Eval runner có thể load cùng store bằng:

```powershell
python evals/run_colab_eval.py ... --memory-db .datamate/memory.sqlite
```

## Grounding và dedup liên quan

- SQL evidence chỉ chứa hằng số và có `tables_used=[]` bị verifier từ chối với `UNGROUNDED_SQL_NO_TABLE`.
- `ma_phieu`/`so_phieu` được phân loại theo vai trò bảng: order key trong bảng bán hàng, purchase key trong bảng nhập hàng. Exact export duplicates ở bảng bán hàng vì vậy có `_dm_dedup_*` tương ứng.
- `de-v0.1.1` tránh reuse snapshot tạo bởi semantic inference cũ.

## Giới hạn hiện tại

- LLM quyết định một open question có liên quan và material đến câu hỏi hay không; orchestrator không dùng regex câu hỏi để ép clarify mọi trường hợp.
- Contract nên chứa quy ước nghiệp vụ ngắn gọn, không chứa SQL tùy ý. SQL được xác minh nên đi qua Trusted Asset flow riêng.
- UI onboarding chưa nằm trong scope; core đã cung cấp store, versioning, rendering, clarification response và resolution API để UI/API gọi.

## Kiểm chứng

- `31/31` automated tests passed.
- Real Qwen4/NIM draft smoke: `clarification_required`, 1 preflight LLM call, 0 tool calls.
- Sau approve: `wp-v2`, 2 LLM calls, 1 SQL call, đúng sản phẩm theo số lượng và dùng dedup view.
- Regression `q_01b914589609`: trả đúng `730984600`, evidence đọc `_dm_dedup_so_ban_hang`, 0 tool error; artifact ở `runs/qwen4_nim_dedupfix_q01b_v10/`.
