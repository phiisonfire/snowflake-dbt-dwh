# Medplum synthetic data → Iceberg

Python job sinh FHIR resource histories từ bộ Medplum synthetic sample và ghi
Apache Iceberg v2. Có thể chạy local hoặc ghi vào **S3 bucket thông thường + AWS
Glue catalog**. Cũng có cấu hình mẫu cho Iceberg REST catalog.

Job mô phỏng đầu ra warehouse sync, không cần dựng application hay PostgreSQL.
Không tạo S3 bucket, Snowflake database hay Medplum private listing.

**Generator v2:** dùng namespace mới, ví dụ `caremate_synthetic_v2`. Job không
migrate/xóa các bảng v1. Expunge theo hợp đồng Caremate để lại **0 dòng** của
resource trong history; deletion log giữ dấu vết riêng. Xem
[ma trận coverage theo requirements](docs/generator-coverage.md).

## Chạy profile requirements

```bash
uv run medplum-synthetic \
  --namespace caremate_synthetic_v2 --run-id requirements-demo-01 \
  --profile requirements --patients 10 --projects 2 --clinics-per-project 2 \
  --days 14 --visits 3 --edge-cases --verify
```

Thêm `--catalog-config configs/catalog.glue.toml` để giữ nguyên output là các
bảng Iceberg trên S3. Có thể thêm `--dry-run` trước khi ghi dữ liệu. `core` là
profile mặc định nhỏ gọn; `requirements` bổ sung fixture nghiệp vụ Wave 1/2:
appointment/no-show/cancel/reschedule, queue, billing/claims, loyalty, engagement,
lab/specimen, pharmacy, procedure, vaccination, trials/SAE và emergency.
Các type riêng của Caremate là fixture contracts, chưa được kiểm chứng với schema
thực tế của fork. Muốn có dữ liệu cohort/churn dài hạn, dùng `--days 400`;
profile này có nhóm patient chỉ khám lúc đầu kỳ để kiểm thử churn 12 tháng.

Generator ghi các phiên bản theo thời điểm delivery/commit đã sinh, giữ nguyên
`last_updated` và `content.meta.lastUpdated` gốc, kể cả khi phiên bản cũ đến sau
phiên bản mới. `--edge-cases` cung cấp fixture late/out-of-order và duplicate delivery
để kiểm thử downstream. Watermark, overlap/lag, incremental capture và phục hồi
late events qua reconciliation/backfill thuộc data pipeline dùng Snowflake và dbt.
`--sync-minutes 1440` là mặc định cho replay nhanh; dùng 60 hoặc 5 để chia batch
theo giờ hoặc 5 phút. Tham số này chỉ điều khiển batch ghi Iceberg.

`--backfill-start '2026-01-02T00:00:00Z'` giới hạn lịch sử (inclusive).
`--include-types 'Patient,Observation'` hoặc `--exclude-types 'Binary,Bot'` lọc
resource types; không được đặt cả hai. Các type nhạy cảm mặc định Login,
UserSecurityRequest, JsonWebKey, AsyncJob luôn bị loại, kể cả khi được yêu cầu include.

## Dữ liệu đầu ra

Trong profile `core`, mỗi loại resource có một bảng: `patient_history`, `observation_history`,
`encounter_history`, `condition_history`, `servicerequest_history`,
`diagnosticreport_history`, `task_history`, `medicationrequest_history`,
`practitioner_history`, `organization_history`, `project_history`.

| Cột | Iceberg type | Ý nghĩa |
| --- | --- | --- |
| `id` | string chứa UUID | Resource ID, giữ nguyên qua các phiên bản |
| `version_id` | string chứa UUID | ID riêng của mỗi phiên bản |
| `content` | string chứa JSON | Toàn bộ resource cho phiên bản đó |
| `last_updated` | timestamptz, microseconds | Khớp `content.meta.lastUpdated` |
| `project_id` | string chứa UUID | Tenant, khớp `content.meta.project` |

Đây là history, không phải bảng chỉ giữ current state. Khóa phiên bản là
`(project_id, id, version_id)` trong mỗi bảng. Bảng được partition theo project
và tháng của `last_updated`.

[Medplum mô tả cùng năm cột và history semantics](https://www.medplum.com/docs/analytics/snowflake).
Khác biệt biểu diễn: job lưu UUID dưới dạng string và JSON dưới dạng string trong
Iceberg, tương tự sample export. Trong Snowflake/dbt, dùng `PARSE_JSON(content)`
để có `VARIANT`; job không tự tạo các view `SHARE_REDACTED` của Medplum.

Các bảng bổ sung không thuộc clinical history sources:

| Bảng | Mục đích |
| --- | --- |
| `caremate_warehouse_deletion` | `seq, resource_type, id, project_id, deleted_at`, đúng deletion-feed contract |
| `generator_batches` | Plan fingerprint và completed batches |
| `generator_controls` | Durable intent, resource erasure fences và retention cutoffs |
| `generator_deliveries` | Xác nhận từng deletion/retention event sau khi ghi sink thành công |
| `generator_cases` | Scenario/outcome/reason code, không lưu source payload bị lỗi hoặc secret |
| `generator_reconciliation` | Đối soát số live resources của main/source và history/current |
| `generator_changes` | Cấu hình, fingerprint và trạng thái từng đợt CRUD; không lưu source payload |

Deletion sequence được cấp một segment xác định theo run ID/seed, mô phỏng sequence
allocation; không phải sequence phát bởi PostgreSQL thật. Job không dùng MAX(seq)
làm checkpoint. Sequence thấp commit sau sequence cao vẫn được xử lý. Các control
tables không được thêm vào pipeline sinh clinical marts.

## Bắt đầu local

Cần Python 3.12+, `uv` và sample tại
`data/Medplum_Synthetic_Data_Sample/history.sqlite`.

```bash
uv sync --locked

# Xem plan, không ghi files/catalog và không gọi AWS.
uv run medplum-synthetic --patients 10 --projects 2 --days 14 \
  --visits 3 --edge-cases --dry-run

# Ghi bảng Iceberg thật vào local warehouse; kiểm tra số dòng cuối cùng.
uv run medplum-synthetic --namespace caremate_synthetic_v2 --run-id local-demo-v2 \
  --patients 10 --projects 2 --days 14 --visits 3 --edge-cases --verify
```

Catalog SQLite nằm tại `data/iceberg-catalog.db`; data/metadata/manifest files
nằm dưới `data/iceberg-warehouse/`. Đây là Iceberg catalog và tables thật, không
phải chỉ xuất một thư mục Parquet. Toàn bộ `data/` đã được gitignore.

Mặc định một batch tương ứng một ngày **mô phỏng**, không có chờ wall-clock, để
backfill nhanh và hạn chế small files. Muốn mô phỏng lịch sync 5 phút:

```bash
uv run medplum-synthetic --namespace caremate_synthetic_v2 --run-id five-minute-v2 \
  --patients 10 --projects 2 --days 14 --visits 3 --sync-minutes 5
```

`--sleep-seconds 300` thêm khoảng chờ giữa các batch có dữ liệu; job không tạo
commit cho khoảng trống. Đây là replay hữu hạn, không phải daemon sinh dữ liệu
vô hạn. Có thể chạy theo scheduler với `--max-batches` để tiến dần trong cùng plan.

## Initial load và các đợt CRUD tiếp theo

`--mode initial` (mặc định) nạp dataset history ban đầu. Sau khi hoàn tất, dùng
`--mode incremental --change-id 1`, rồi `2`, `3`… để thay đổi cùng dataset.
Giữ nguyên namespace, run ID, sample và mọi tham số tạo initial plan (profile,
seed, patients, days, visits, sync-minutes, filters và edge-cases). Run đã hoàn
tất từ trước cũng tiếp tục được nếu initial fingerprint vẫn khớp.

```bash
# Đặt các biến AWS và SYNTHETIC_WAREHOUSE trước, như hướng dẫn bên dưới.
job_args=(
  --catalog-config configs/catalog.glue.toml
  --namespace caremate_crud_demo --run-id crud-demo-01
  --seed 42 --profile requirements
  --patients 10 --projects 2 --clinics-per-project 2
  --days 14 --visits 3 --sync-minutes 1440
)

# Nạp initial history.
uv run medplum-synthetic "${job_args[@]}" --mode initial --verify

# Đợt CRUD đầu tiên; chạy lại cùng lệnh là retry/resume, không tạo thêm thay đổi.
uv run medplum-synthetic "${job_args[@]}" \
  --mode incremental --change-id 1 --verify

# Đợt mới dựa trên trạng thái sau đợt 1.
uv run medplum-synthetic "${job_args[@]}" \
  --mode incremental --change-id 2 --verify
```

Incremental hiện mô phỏng CRUD ở mức **Patient**:

| Tham số | Mặc định | Hành vi |
| --- | --- | --- |
| `--create-patients` | 2 | Tạo patient IDs mới, kế thừa project/clinic/provider từ patient template đang sống |
| `--update-patients` | 1 | Đổi email synthetic của patient đang sống, giữ ID và thêm version mới |
| `--soft-delete-patients` | 1 | Thêm tombstone `meta.deleted=true` cho patient đang sống |
| `--expunge-patients` | 1 | Xóa mọi version của patient và các resource có reference phụ thuộc trong cùng tenant; ghi deletion feed và ACK |

Update/soft delete/expunge chọn các patient khác nhau từ trạng thái trước đợt
thay đổi. Mặc định cần ít nhất 3 patient đang sống. Các count có thể bằng 0,
nhưng mỗi đợt phải có ít nhất một thay đổi. Patient mới chỉ có demographics;
chưa tự sinh thêm lượt khám, billing hoặc workflow requirements cho patient mới.
Cascade đi theo các reference tương đối `Type/id` của generator, không thay thế
quy tắc cascade nghiệp vụ của ứng dụng thật.

Mỗi đợt dùng thời gian mô phỏng sau mốc kết thúc initial plan hoặc event cuối
trước đó một ngày, không lấy wall clock. Downstream vẫn xử lý late events.

`generator_changes` lưu spec và plan hash trước khi ghi data, chuyển `pending`
sang `complete` sau khi hoàn tất. Restart tái dựng đúng plan từ initial facts và
specs đã lưu, không suy đoán từ bảng đang ghi dở. Phải hoàn tất đợt trước trước
khi chạy đợt tiếp theo; không bỏ số hoặc retry mã cũ khi mã mới hơn đã bắt đầu.
Có thể đổi CRUD counts cho mã mới, nhưng retry cùng mã phải giữ counts cũ.
Sau khi đã có CRUD, dùng incremental với mã mới nhất thay vì chạy lại initial.

`--verify` kiểm tra trạng thái tích lũy sau initial và tất cả các đợt CRUD.
`--dry-run` của initial vẫn offline; incremental cần đọc catalog/checkpoints/
journal để preview nhưng không ghi bảng hoặc checkpoint. Chỉ chạy một writer
trong namespace tại một thời điểm. Không xóa thủ công S3 files hay journal để reset.

## Chạy lên S3 + Glue

Chuẩn bị S3 prefix riêng cho synthetic data, region, và AWS profile hoặc runtime
role. Job dùng credential provider chain của AWS/PyIceberg; không truyền access
key/secret vào command hay commit credentials.

```bash
export SYNTHETIC_WAREHOUSE='s3://YOUR_BUCKET/medplum-synthetic/'
export AWS_REGION='YOUR_REGION'
export AWS_PROFILE='YOUR_PROFILE'  # Bỏ dòng này nếu dùng runtime role.

uv run medplum-synthetic \
  --catalog-config configs/catalog.glue.toml \
  --namespace caremate_synthetic_v2 \
  --run-id aws-demo-v2 --seed 42 --profile requirements \
  --patients 100 --projects 2 --days 30 --visits 3 \
  --edge-cases --verify
```

Namespace là Glue database; job tạo nếu chưa có. Principal cần quyền Glue đọc/tạo
database, đọc/tạo/cập nhật table; S3 list bucket trong prefix, đọc/ghi objects của
warehouse; và quyền KMS phù hợp nếu bucket dùng SSE-KMS. Không cần Glue ETL job.
IAM và Lake Formation, nếu bật, phải cùng cho phép truy cập. Job không tự thay đổi
permissions của tài khoản.

Khuyến nghị bucket private, Block Public Access, encryption at rest và TLS;
giới hạn quyền trong đúng prefix/catalog database. Bật access logging, CloudTrail
data events và CloudWatch metrics khi cần theo dõi lần chạy AWS; mã hóa nơi lưu
logs. Xem [S3 security](https://docs.aws.amazon.com/AmazonS3/latest/userguide/security-best-practices.html)
và [monitoring](https://docs.aws.amazon.com/AmazonS3/latest/userguide/monitoring-overview.html).

Chi phí gồm S3 storage/requests và Glue Data Catalog. Batch nhỏ tạo thêm data,
metadata và manifest files; bắt đầu với batch theo ngày để thử nghiệm. Đọc dữ liệu
qua Snowflake phát sinh compute riêng. Job không bật các dịch vụ logging tính
phí hoặc tự tạo tài nguyên ngoài namespace/tables đã cấu hình.

Với REST catalog, dùng `configs/catalog.rest.example.toml`, cấu hình endpoint,
warehouse và authentication tương ứng trong PyIceberg. Một số server dùng
warehouse identifier thay vì S3 URI; điền theo catalog thực tế. Không lưu token
vào repository. Tham khảo [PyIceberg configuration](https://py.iceberg.apache.org/configuration/).

## Sinh dữ liệu như thế nào?

- Đọc sample ở chế độ read-only; không sửa input.
- Tạo tenant/project, organization và practitioner có ID mới.
- Giữ cohort lâm sàng theo từng patient của sample: demographics, mã diagnosis,
  medication và các nhóm measurements. Tạo tên synthetic và địa chỉ email
  `example.invalid`, không sao chép danh tính hoặc references của sample.
- Tạo Encounter, yêu cầu đánh giá dấu hiệu sinh tồn, Task, Observation và report
  có references cùng tenant. Encounter đi từ `in-progress` đến `finished`;
  order/task hoàn tất; observation/report đi từ preliminary đến final; có một
  số administrative amendments và demographic updates.
- Giữ các measurements theo cùng patient/thời điểm để bảo toàn quan hệ có sẵn
  giữa chiều cao/cân nặng/BMI; dùng các panel liên tiếp để có longitudinal data.
- Mỗi update thêm một UUID version mới; các metadata của dòng và JSON khớp nhau.
- Run ID + seed xác định identities; cấu hình, sample fingerprint và model
  version được dùng để khóa plan khi resume.

**Giới hạn:** sample chỉ có 100 patient và Observations là vital signs. Tăng số
patient sẽ tái sử dụng cohort/template; số visits vượt số panel có sẵn sẽ lặp
panel. Profile requirements thêm lab/specimen riêng bằng fixture, không gắn
Specimen vào các phép đo vital signs.
Đây là dữ liệu phục vụ analytics/pipeline testing, chưa phải mô hình clinical hay
population distribution đã được thẩm định. Không clone toàn bộ 24 resource types
và không tái tạo internal main-table schema của application.

## Edge cases và xóa dữ liệu

`--edge-cases` thêm resource riêng cho từng kịch bản:

| Kịch bản | Đầu ra mong đợi |
| --- | --- |
| Soft delete | Source `content=''` + main.projectId được normalize thành tombstone, không sinh deletion event |
| Restore | Thêm phiên bản mới sau tombstone |
| Expunge | Xóa mọi phiên bản, không giữ destroy marker; 0 dòng trong snapshot hiện tại |
| Patient erasure | Xóa patient và tập resource phụ thuộc đã xác định, từng type có deletion event |
| Expunge trước lần sync đầu | Payload đến sau deletion vẫn bị chặn |
| Sequence / rollback | Sequence commit sai thứ tự; gap do rollback; không sinh deletion row cho rollback |
| Scope | Cùng ID ở project/type khác không bị xóa nhầm |
| Stale replay sau expunge | Bản ghi cũ bị chặn bởi durable control |
| History retention | Xóa `Condition` history của project đầu tiên, kiểm tra trước/đúng/sau cutoff |
| Stale replay sau retention | Bản ghi hết hạn không được nạp lại |
| Duplicate/late delivery | Không nhân phiên bản; `last_updated` gốc không đổi |
| Source defects | Quarantine reason codes cho JSON lỗi, thiếu project, destroy marker giả; không ghi payload lỗi ra Iceberg |
| Redaction / exclusions | Secret canaries bị loại trước khi ghi; Binary.data và excluded types không vào history |
| Data quality | Có fixture thiếu clinic compartment, thiếu code và orphan reference |

History-only retention có thể xóa cả phiên bản cuối nếu resource không có update
sau cutoff. Khi đó không thể suy ra trạng thái main table chỉ từ history còn lại.
Đây là hành vi cố ý của phép DELETE theo cutoff, không phải resource expunge.

Deletion log và controls được ghi trước thao tác xóa. ACK theo event được ghi sau
tất cả table commits, rồi mới checkpoint batch. Nếu crash sau khi log đã commit
nhưng intent chưa ghi, writer tái dựng intent từ log khi restart. Khi crash giữa
batch, chạy lại giữ nguyên cấu hình để tiếp tục.
Các resource bị expunge không được tái sử dụng ID; dữ liệu mới cần ID mới.

Xóa ở đây là **logical removal khỏi snapshot hiện tại**. Job không tự expire
Iceberg snapshots, rewrite shared files, dọn object versions/backups, hay chứng
nhận GDPR erasure. Data cũ có thể còn trong snapshot/file trước đó. Physical
erasure cần maintenance/SOP riêng; xem [Iceberg maintenance](https://iceberg.apache.org/docs/latest/maintenance/).
Job hiện không triển khai PostgreSQL trigger/outbox vì đầu vào là generator trực
tiếp, không phải application database.

## Resume và kiểm tra

```bash
# Chỉ ghi hai batch chưa hoàn thành.
uv run medplum-synthetic --namespace caremate_synthetic_v2 --run-id resume-demo-v2 \
  --patients 10 --projects 2 --days 14 --edge-cases --max-batches 2

# Giữ nguyên mọi tham số dữ liệu, tiếp tục các batch còn lại.
uv run medplum-synthetic --namespace caremate_synthetic_v2 --run-id resume-demo-v2 \
  --patients 10 --projects 2 --days 14 --edge-cases --verify

uv run pytest -q
uv run ruff check src tests
```

Một writer cho mỗi namespace tại một thời điểm. Atomicity là theo table, không
phải toàn bộ namespace; downstream có thể thấy batch chưa hoàn thành cho tới khi
checkpoint được ghi. Lập lịch downstream sau khi job hoàn tất; chưa có manifest
snapshot IDs để đọc một boundary đồng nhất trong lúc job đang chạy. Generator
không hỗ trợ parallel writers vào cùng namespace.

Chạy lại completed plan là no-op. Thay đổi dữ liệu/cấu hình với cùng run ID bị
từ chối; dùng run ID mới để tạo dataset mới. Các run có project/resource IDs riêng
và có thể chung namespace. Job từ chối sửa table không có ownership marker của
generator. `--verify` đối soát chính xác keys, timestamps, JSON payload và
current state với reference oracle từ source facts; kiểm tra deletion feed và
ACK. Trùng số dòng nhưng sai payload cũng bị phát hiện. Nó lưu reconciliation
và in chênh lệch lớn hơn 0.1% giữa live main/source và live history/current.
`--edge-cases` có history purge làm mất latest version của một số resource, nên
source/main drift là fixture dự kiến và được báo rõ; `complete=true` chỉ xác nhận
job đã xử lý hết plan, không có nghĩa mọi chỉ số DQ đều bằng 0.

Trong Snowflake, sau khi đăng ký Iceberg catalog/tables, có thể tạo current view:

```sql
with latest as (
    select id, version_id, project_id, last_updated,
           parse_json(content) as resource
    from <database>.<namespace>.patient_history
    qualify row_number() over (
        partition by project_id, id order by last_updated desc
    ) = 1
)
select * from latest
where coalesce(resource:meta:deleted::boolean, false) = false;
```

Luôn chọn latest trước khi loại soft-delete tombstone. Generator tạo thứ tự
timestamp rõ ràng cho từng resource; với source thực tế có timestamp bằng nhau,
cần quy tắc thứ tự bổ sung từ source thay vì sắp UUID version.
