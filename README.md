# Medplum synthetic data → Iceberg

Python job sinh FHIR resource histories từ bộ Medplum synthetic sample và ghi
Apache Iceberg v2. Có thể chạy local hoặc ghi vào **S3 bucket thông thường + AWS
Glue catalog**. Cũng có cấu hình mẫu cho Iceberg REST catalog.

Job mô phỏng đầu ra warehouse sync, không cần dựng application hay PostgreSQL.
Không tạo S3 bucket, Snowflake database hay Medplum private listing.

## Dữ liệu đầu ra

Mỗi loại resource có một bảng: `patient_history`, `observation_history`,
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

Hai bảng `generator_batches`, `generator_controls` là metadata riêng của job,
không đưa vào dbt clinical sources. Chúng chứa checkpoint và replay guards cho
expunge/retention, không chứa bản sao clinical payload.

## Bắt đầu local

Cần Python 3.12+, `uv` và sample tại
`data/Medplum_Synthetic_Data_Sample/history.sqlite`.

```bash
uv sync --locked

# Xem plan, không ghi files/catalog và không gọi AWS.
uv run medplum-synthetic --patients 10 --projects 2 --days 14 \
  --visits 3 --edge-cases --dry-run

# Ghi bảng Iceberg thật vào local warehouse; kiểm tra số dòng cuối cùng.
uv run medplum-synthetic --run-id local-demo-v1 \
  --patients 10 --projects 2 --days 14 --visits 3 --edge-cases --verify
```

Catalog SQLite nằm tại `data/iceberg-catalog.db`; data/metadata/manifest files
nằm dưới `data/iceberg-warehouse/`. Đây là Iceberg catalog và tables thật, không
phải chỉ xuất một thư mục Parquet. Toàn bộ `data/` đã được gitignore.

Mặc định một batch tương ứng một ngày **mô phỏng**, không có chờ wall-clock, để
backfill nhanh và hạn chế small files. Muốn mô phỏng lịch sync 5 phút:

```bash
uv run medplum-synthetic --run-id five-minute-v1 \
  --patients 10 --projects 2 --days 14 --visits 3 --sync-minutes 5
```

`--sleep-seconds 300` thêm khoảng chờ giữa các batch có dữ liệu; job không tạo
commit cho khoảng trống. Đây là replay hữu hạn, không phải daemon sinh dữ liệu
vô hạn. Có thể chạy theo scheduler với `--max-batches` để tiến dần trong cùng plan.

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
  --namespace medplum_synthetic \
  --run-id aws-demo-v1 --seed 42 \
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
panel. Job không tự tạo xét nghiệm máu hoặc Specimen cho các phép đo vital signs.
Đây là dữ liệu phục vụ analytics/pipeline testing, chưa phải mô hình clinical hay
population distribution đã được thẩm định. Không clone toàn bộ 24 resource types
và không tái tạo internal main-table schema của application.

## Edge cases và xóa dữ liệu

`--edge-cases` thêm resource riêng cho từng kịch bản:

| Kịch bản | Đầu ra mong đợi |
| --- | --- |
| Soft delete | Thêm tombstone tối thiểu với `meta.deleted: true`, giữ history cũ |
| Restore | Thêm phiên bản mới sau tombstone |
| Expunge | Xóa mọi payload version của resource khỏi snapshot hiện tại; chỉ giữ destroy marker tối thiểu |
| Stale replay sau expunge | Bản ghi cũ bị chặn bởi durable control |
| History retention | Xóa `Condition` history của project đầu tiên với `last_updated <= cutoff` |
| Stale replay sau retention | Bản ghi hết hạn không được nạp lại |
| Duplicate/late delivery | Không nhân phiên bản; `last_updated` gốc không đổi |

History-only retention có thể xóa cả phiên bản cuối nếu resource không có update
sau cutoff. Khi đó không thể suy ra trạng thái main table chỉ từ history còn lại.
Đây là hành vi cố ý của phép DELETE theo cutoff, không phải resource expunge.

Controls được ghi trước thao tác xóa. Checkpoint được commit sau tất cả table
commits của batch. Khi crash giữa batch, chạy lại giữ nguyên cấu hình để tiếp tục.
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
uv run medplum-synthetic --run-id resume-demo-v1 \
  --patients 10 --projects 2 --days 14 --edge-cases --max-batches 2

# Giữ nguyên mọi tham số dữ liệu, tiếp tục các batch còn lại.
uv run medplum-synthetic --run-id resume-demo-v1 \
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
generator. `--verify` kiểm tra số dòng theo từng history table/project của run;
tests kiểm tra thêm identity, metadata, references, deletes, replay và resume.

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
