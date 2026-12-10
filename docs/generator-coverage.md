# Synthetic generator v2 — coverage theo Caremate DWH requirements

Đối chiếu [medplum-dwh-reqs.md](medplum-dwh-reqs.md). Output vẫn là Iceberg trên S3
hoặc local. Tài liệu requirements được dùng làm hợp đồng dữ liệu/scenario;
không chuyển kiến trúc sang Snowflake internal stage.

## Cách chạy

```bash
uv run medplum-synthetic --catalog-config configs/catalog.glue.toml \
  --namespace caremate_synthetic_v2 --run-id caremate-cases-01 \
  --profile requirements --edge-cases \
  --patients 10 --projects 2 --clinics-per-project 2 \
  --days 14 --visits 3 --verify
```

Đổi sang catalog.local.toml để chạy cùng pipeline local. Dùng namespace mới cho
v2; không dùng lại bảng v1 với semantics destroy marker. Run đã có checkpoint
không thể thay đổi settings/sample/source plan; dùng run ID mới cho dataset mới.
Việc bỏ cấu hình mô phỏng cửa sổ làm thay đổi plan fingerprint; các run đã có
checkpoint từ phiên bản trước cần run ID mới.

## Source / synchronization fixtures

| Requirement | Fixture / kiểm chứng | Phạm vi |
| --- | --- | --- |
| WH-REQ-2 | History năm cột, metadata nhất quán; fixture late/out-of-order giữ timestamp gốc | Generator cung cấp input; cửa sổ đọc và incremental capture thuộc downstream |
| WH-REQ-3 | Duplicate delivery, immutable version keys; checkpoint sau data commit; restart giữa commit boundaries | Iceberg integration tests trên PyArrow và Fsspec; watermark/overlap của pipeline kiểm thử ở downstream |
| WH-REQ-4 | Empty TEXT chuyển thành tombstone; project lấy từ main khi JSON thiếu; missing tenant bị reject | Source normalization trước FileIO |
| WH-REQ-5 | Expunge 0 history rows, exact project/type/id scope, deletion feed + ACK, stale replay/backfill bị chặn | Snapshot hiện tại của Iceberg |
| WH-REQ-6 | Known secret paths được redact, secret canaries không ra files; excluded types và Binary bytes bị loại | Fixtures có secret giả; không phải DLP cho mọi dạng secret trong source code |
| WH-REQ-7 | Backfill bound inclusive; include/exclude mutually exclusive; default sensitive types luôn bị loại | CLI + Settings validation |
| WH-REQ-8 | JSON execution logs gồm batch, counts, duration, outcome; AuditEvent data fixture không có clinical payload | Chưa ghi AuditEvent thật vào application database |
| WH-REQ-9 | Exact history/content oracle, current state, deletion feed/ACK; source/main vs warehouse/current reconciliation, ngưỡng drift 0.1% | Metrics Iceberg, chưa có nightly scheduler/notification service |
| WH-REQ-11 | Nhiều Organization trong cùng project, meta.compartment; fixture missing clinic/orphan | Input cho row-access tests; không tự tạo Snowflake policies |

Late delivery được biểu diễn bằng thời điểm delivery/commit của event muộn hơn
`last_updated`. Generator ghi event theo thời điểm delivery đó, giữ nguyên timestamp
gốc, kể cả khi phiên bản mới đã được ghi trước. `--sync-minutes` chỉ chia batch ghi
Iceberg; generator không lọc theo watermark hay tự phục hồi late events.
Snowflake/dbt downstream chịu trách nhiệm incremental capture, overlap/lag,
deduplication và reconciliation/backfill. `--verify` và `generator_reconciliation`
chỉ kiểm chứng output của generator so với source fixtures, không chạy phục hồi
late events cho downstream.

## Hard delete / purge

| Case | Expected result |
| --- | --- |
| Nhiều update rồi expunge | Mọi version bị xóa, không giữ marker trong history |
| Soft delete rồi expunge | Soft delete chỉ thêm history tombstone; expunge có deletion row và xóa cả tombstone |
| Soft delete rồi restore | Latest version sống; không sinh hard-delete event |
| Create/expunge trước sync đầu, history commit đến muộn | Không có payload xuất hiện sau deletion |
| Duplicate delivery của deletion | Một feed row cho seq; ACK idempotent |
| Xóa resource không có ở sink | No-op trên history nhưng deletion được ACK |
| DELETE không khớp dòng nào ở source | Không sinh deletion event, đúng hành vi AFTER DELETE FOR EACH ROW |
| Seq N+1 commit trước seq N | Cả hai được xử lý theo event ACK, không dùng seq watermark |
| Rollback deletion | Không sinh deletion row; resource sống; có gap sequence |
| Cùng ID khác project/type | Chỉ đúng khóa được xóa |
| Patient erasure | Patient và tập Encounter/Condition/Observation/MedicationRequest/DiagnosticReport phụ thuộc bị xóa |
| Backfill/replay sau erasure | Version cũ bị chặn, không tái sinh resource |
| Marker giả gắn tag destroy nhưng còn payload | Bị reject trước FileIO, không có ngoại lệ bypass replay guard |
| History purge | Không tạo resource deletion row; xóa <= cutoff trong đúng project/type |
| Boundary cutoff | Before/equal bị xóa, after sống; stale history replay bị chặn |
| Crash sau feed commit, trước intent | Restart dựng lại intent từ feed |
| Crash sau data delete, trước ACK/checkpoint | Retry hoàn tất ACK; dữ liệu không tái xuất hiện |
| Đọc snapshot trước xóa | Vẫn có thể thấy data cũ: negative test nhắc rõ chưa physical erasure |

Sequence dùng segment xác định theo run/seed để các fixture độc lập cùng dùng
một catalog, không phải PostgreSQL bigserial thật. Tập phụ thuộc của patient
erasure được fixture xác định trước; generator không suy ra cascade pháp lý từ
mọi FHIR reference. Erased IDs không được tái sử dụng; resource mới cần ID mới.

## Analytics fixture profile (§6–7)

| Domain | Dữ liệu / trạng thái |
| --- | --- |
| Operations / doctor / appointment | Encounter, PractitionerRole, Location, HealthcareService; Appointment booked/arrived/fulfilled/no-show/cancel/reschedule; Schedule/Slot; Queue waiting/called/in-service/completed |
| Revenue | Invoice draft/issued/balanced, payment succeeded/failed, Claim/ClaimResponse accepted/denied, payer/Coverage/InsurancePlan, Plan/PlanSubscription |
| Growth / loyalty | Registration cohorts, revisits, PointEvent earned/redeemed, PatientPoint, Reward, BroadcastMessage; days >= 370 có cohort chỉ khám lúc đầu kỳ |
| Engagement | DeviceToken, NotificationMessage sent/delivered/opened, Communication, SmartHealthLink/Access, AuditEvent fixture |
| Data quality | Uncoded Observation, missing compartment, orphan subject, source rejection reason codes, reconciliation drift |
| Lab | ServiceRequest → Specimen collected/rejected/recollected → HbA1c Observation → DiagnosticReport, AlertEvent |
| Pharmacy | Prescription có/không dispense, MedicationDispense/Administration |
| Procedure / quality | Completed/cancelled Procedure với planned/actual period và location; diabetes/HbA1c fixture; vaccination có/không hoàn tất |
| Trials / emergency | ResearchStudy/Subject candidate→eligible→on-study; eligibility, SAE, AEBatch/Detail; Ambulance/CallRequest requested→dispatched→arrived |

Custom Caremate types (Queue, payment/subscription/loyalty/engagement/trial/ambulance
types) là **fixture contracts** vì repository này chưa có schemas của application
fork. Chúng có refs, status và timestamps để phát triển analytics; chưa tuyên bố
có thể import nguyên trạng vào FHIR API. Fixtures không thay thế định nghĩa KPI,
CQL Measures, clinical validation hoặc số liệu dân số thực tế. Sample clinical
cohort chỉ có 100 patient; mở rộng số patient tái sử dụng template.

## Phần thuộc integration/SOP, không phải generator

Generator hỗ trợ patient CRUD qua `--mode incremental --change-id N` sau initial
load. Cấu hình, checkpoint và retry được lưu qua các lần gọi job. Xem
[cách chạy và giới hạn](../README.md#initial-load-và-các-đợt-crud-tiếp-theo).
Patient mới ở incremental chưa tự sinh các workflow Wave 1/2 bên trên.

- WH-REQ-1: BullMQ, opt-in flag, distributed run lock.
- Watermark, cửa sổ overlap/lag và xử lý late events qua reconciliation/backfill
  trong data pipeline Snowflake/dbt downstream.
- PostgreSQL triggers/transaction rollback thật và replica failover.
- Snowflake PUT/COPY/MERGE, Dynamic Tables, dbt models, security policies và BI.
- Load/throughput/cost/CPU/freshness benchmarks trên hạ tầng thực tế.
- Physical erasure: rewrite files có payload, expire snapshots, cleanup object
  versions/backups/stages/clones, và cửa sổ Time Travel/Fail-safe theo table type.

Generator không tự xóa snapshot/files hoặc thay đổi retention của bucket. Không
coi `complete=true`, 0 live rows hoặc một ACK là chứng nhận GDPR erasure. Có thể
dùng dữ liệu này để kiểm thử SOP đó khi hạ tầng đích đã được triển khai.
