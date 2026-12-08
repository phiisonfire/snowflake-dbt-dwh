Image  # Snowflake Data Warehouse — Approach, Design and Roadmap
 
**Module:** [24 CQL & SQL Analytics](../README.md) · **Type:** Plan · **Status:** Proposed · **Last reviewed:** 2026-12-01
**Backend (planned):** `packages/server/src/warehouse/`, migration `packages/server/src/migrations/schema-caremate/vN.ts`
**Warehouse (planned):** `packages/caremate-warehouse/` (dbt project + Snowflake DDL)

 
This is a design with no code yet. It explains what Medplum documents for analytics, why its two pages differ, and how Caremate can build the same thing for Snowflake, including what happens after the data lands: models, reports and governance.
 
---
 
## 1. Summary
 
| Question | Answer |
|---|---|
| What Medplum offers | A *Data Warehouse Connector* that copies every FHIR resource version into open *Apache Iceberg* tables (Amazon S3 Tables) on a schedule. Snowflake and Redshift both read those tables. Same five columns, same history semantics. Only the sharing and query layer differs. |
| Can Caremate turn it on? | *No.* The sync worker is *Medplum Enterprise and closed-source*: the public medplum/medplum repo has only the docs (dataWarehouse appears only under packages/docs/). Caremate is a self-hosted fork (server 5.1.😎 running on *Linode, not AWS*, so S3 Tables and Lake Formation are not available either. |
| Recommendation | Build a small *Caremate warehouse sync worker* (BullMQ job, opt-in flag warehouseEnabled). It reads the read replica's *_History tables incrementally, writes gzipped NDJSON to a *Snowflake internal stage*, and runs COPY + MERGE into raw tables that keep *Medplum's five-column contract* (id, version_id, content, last_updated, project_id). Then transform in Snowflake with *dbt* (Dynamic Tables) into current-state, dimensional and report-mart layers. Keeping the contract means Medplum's query patterns work unchanged, and switching to the official connector later (if Caremate buys Enterprise or moves to AWS) only changes the loader. |
| Effort | About 10–12 weeks for 1 backend dev, 1 data engineer and 0.5 BI analyst, from Phase 0 to the first production dashboards (see §9). |
 
---
 
## 2. The two Medplum pages and how they differ
 
Sources: [Analytics](https://www.medplum.com/docs/analytics), [Snowflake](https://www.medplum.com/docs/analytics/snowflake), [Amazon Redshift](Amazon Redshift | Medplum), [server config `dataWarehouse`](Server Config | Medplum).
 
### 2.1 What is the same (the shared pipeline)
 
Postgres read replica ──(sync worker, BullMQ cron, incremental)──► Iceberg tables in Amazon S3 Tables
                                                                     │
                                       ┌─────────────────────────────┼──────────────────────────┐
                                  Snowflake                     Redshift                Spark / EMR / Trino
                         (Secure Data Sharing listing)   (Lake Formation + Glue link)
 
- The worker reads readonlyDatabase (falling back to database) so production traffic is not slowed. It syncs every {ResourceType}_History table and writes only versions that changed since the last run.
- *One history table per resource type* (patient_history, observation_history, …), with five columns: id, version_id, content (full FHIR JSON), last_updated, project_id.
- *History, not current state*: every version is a row. A deletion is a tombstone version with meta.deleted. Consumers build *_current views themselves with a ROW_NUMBER() over id.
- *JSON, not flattened*: FHIR is deeply nested and sparse. Flattening at export would either lose data or create thousands of mostly empty columns. Flattening happens in views, so changing it never needs a re-export.
- *Not real time*: the schedule is configurable (every 5 minutes up to hourly; hourly is the suggested default). Bots and Subscriptions handle anything that must react within seconds.
- *One-way only.* Binary bytes are not copied (only the Binary JSON). *AccessPolicy does not apply*: the warehouse is a full PHI replica of the named projects. Warehouse roles and grants become the only control.
- Config: dataWarehouse { enabled, cron, destination: s3tables|local, awsS3TableArn, namespace, localBasePath, startDate }. The local destination writes one Parquet file per history table. DuckDB does the writing.
 
### 2.2 What differs
 
| Aspect | Snowflake page | Redshift page | Why |
|---|---|---|---|
| How data reaches you | Medplum publishes a *private listing* through Snowflake Secure Data Sharing. Accepting it creates an imported database. | Medplum grants your *IAM role* read access through *AWS RAM + Lake Formation*. You create a Glue resource link and a Redshift database from the link ARN. | Each page uses its platform's own sharing mechanism. Snowflake shares between accounts at the platform level, across clouds. AWS controls access through IAM, Glue and Lake Formation. |
| Who can query | Any Snowflake role you grant on the imported database. | *Federated IAM identities only.* Local Redshift password users cannot query. | Lake Formation grants are made to IAM principals. |
| Project boundary | Only the projects you name are mapped into the share. | A Lake Formation **row filter on project_id** is the security boundary. | Different enforcement points. |
| Redaction | A single SHARE_REDACTED schema, where secrets are removed from content. | You choose *raw or redacted*. Redacted uses late-binding views with OBJECT_TRANSFORM (6 fields). Athena can only use raw. | Redshift reads Iceberg in place, so redaction has to be a query-time view. Snowflake bakes it into the shared views. |
| content type | VARIANT: query it directly with content:field::type. | string: you need JSON_PARSE (redacted views already return SUPER), plus case-sensitive identifiers for camelCase fields. | Native semi-structured types differ. |
| Current-version SQL | QUALIFY row_number() … = 1 | Subquery plus WHERE rn = 1 (Redshift has no QUALIFY). Views use WITH NO SCHEMA BINDING. | SQL dialects differ. |
| Unnesting arrays | LATERAL FLATTEN(input => …) | FROM t, t.content.identifier AS i (PartiQL) | SQL dialects differ. |
| Data location | Snowflake reads Iceberg via the share. Match the region to avoid transfer cost. | Reads in place inside AWS. No copy in a bucket you manage. | Redshift sits next to S3 Tables. |
 
*In short:* the two pages describe one pipeline with two front doors. The Iceberg tables are open so that any engine can read them. The Snowflake page is about data sharing and VARIANT SQL. The Redshift page is about AWS identity plumbing and `SUPER`/PartiQL SQL. For Caremate the choice of front door is already made (Snowflake). The real problem is that the shared pipeline does not exist outside Medplum Enterprise.
 
---
 
## 3. Caremate starting point (verified in code, 2026-12-01)
 
| Fact | Where | Consequence for the design |
|---|---|---|
| "{Type}_History" has only versionId (PK), id, content (TEXT), lastUpdated. No projectId. | packages/server/src/migrations/schema/v1.ts | Take project_id from content.meta.project. For tombstones, take it from the main table's projectId column. |
| Delete = a history row with content = ''. The main row stays with deleted = true and keeps projectId. | packages/server/src/fhir/repo.ts (delete path, ~L1383–1408) | Turn an empty content into a tombstone {"resourceType","id","meta":{"deleted":true,"lastUpdated"}} so Medplum's meta.deleted filter works. |
| $expunge hard-deletes history and main rows. History purge deletes _History rows by date. | repo.ts ~L1505, ~L1536 | Incremental reads *cannot see hard deletes*. A deletion log is needed (§5.4), which is also how GDPR erasure reaches Snowflake. |
| readonlyDatabase config exists. | packages/server/src/config/types.ts | Read from the replica, never the primary. |
| 11 flattened SQL views already exist (analytics.patient, encounter, observation, condition, appointment, procedure, immunization, medication_request, care_plan, task, research_subject). | packages/server/src/migrations/schema-caremate/v30.ts, [specs/08](../specs/08-sql-query-schema.md) | Reuse their column choices as the first Snowflake staging models, so both systems give the same answer. |
| Reporting = 6 Looker Studio iframes (Activity, Analytics, Doctor, E-commerce, Marketing, Performance). No server code. | [13-reporting requirements](../../13-reporting/requirements.md) | The first marts should feed these 6 dashboards. |
| Clinic tenancy = Organization compartments, set up by hand. | [ADR 0017](../../../adr/0017-clinic-tenancy-by-accesspolicy-compartments.md) | Snowflake row access must use project_id *and* meta.compartment (Organization), or warehouse users see every clinic. |
| Opt-in flags for AI/analytics. | [ADR 0008](../../../adr/0008-opt-in-feature-flags-for-ai-and-analytics.md), caremate-config.ts | New flag warehouseEnabled, off by default. |
| Server deploys to Linode via Ansible on every push to main. | CLAUDE.md, ADR 0016 | No AWS PrivateLink. Egress goes over TLS to the public Snowflake endpoint, locked down by a network policy and key-pair auth. |
 
---
 
## 4. Options considered
 
| # | Option | Pros | Cons | Verdict |
|---|---|---|---|---|
| A | *Buy Medplum Enterprise* connector (S3 Tables → Snowflake share) | Zero code. Official. | Needs AWS (S3 Tables) and an Enterprise licence. Hosted-service oriented. Caremate is a self-hosted fork on Linode. | Revisit if Caremate moves to AWS or Medplum Cloud. |
| B | *Caremate sync worker → Snowflake internal stage → COPY/MERGE* | Small (~400 LOC). No new infrastructure (Snowflake stores the files). Same table contract as A. Full control over redaction, erasure and tenancy. | We own the code. Data lands in Snowflake-native tables, not open Iceberg. | *Recommended.* |
| C | Sync worker writes Iceberg/Parquet (DuckDB) to Linode Object Storage; Snowflake externally managed Iceberg tables | Open format and multi-engine, exactly like Medplum. | Needs an Iceberg catalog, an S3-compatible external volume (check Snowflake support for your region and edition), DuckDB native binary, and more operations work. | Phase 4 option if a second engine is needed. |
| D | Postgres logical-replication CDC tool (Snowflake Openflow PostgreSQL connector, Fivetran, Airbyte, Debezium) | No app code. Near real time. | Needs wal_level=logical on prod and a replication slot (WAL-bloat risk). Copies ~150 _History tables raw with '' tombstones and no project. Third-party SaaS touches PHI (needs a BAA). Expunge semantics still need handling. | Good if the team prefers buying to building. Same downstream design. |
| E | Bulk FHIR $export (_since) → NDJSON → load | Already in the fork (fhir/operations/export.ts). | Current versions only (no history), deletes are not reported, heavy on the primary. | Use for a *Phase 0 proof of concept* only. |
 
---
 
## 5. Target design
 
### 5.1 Architecture
 
mermaid
flowchart LR
  subgraph Linode["Caremate (Linode)"]
    PG[(Postgres primary)] -->|streaming replication| RO[(Read replica)]
    PG -->|AFTER DELETE triggers| DL[(caremate_warehouse_deletion)]
    W[BullMQ job<br/>warehouse-sync] -->|SELECT changed versions| RO
    W -->|read deletions| DL
    W -->|watermarks| ST[(caremate_warehouse_sync_state)]
  end
  W -->|PUT *.ndjson.gz over TLS, key-pair auth| STG[[Snowflake internal stage]]
  subgraph SF["Snowflake (Business Critical, SE-Asia region)"]
    STG -->|COPY INTO| LND[RAW.landing_*]
    LND -->|MERGE on version_id| RAW[RAW.&lt;type&gt;_history<br/>5-col contract]
    RAW -->|dbt dynamic tables| CUR[STAGING.&lt;type&gt;_current + flattened stg_*]
    CUR --> CORE[CORE dims & facts]
    CORE --> MART[MARTS per report]
    CORE --> DEID[DEID research views]
  end
  MART --> BI[Looker Studio / Streamlit / Power BI]
  DEID --> ML[Snowpark ML, SAE model, Cortex Analyst]
  ML -.->|write results back via FHIR API| W2[Bot / $operation]
 
### 5.2 Pipeline steps (one run)
 
| # | Step | Detail |
|---|---|---|
| 1 | *Schedule* | A BullMQ repeatable job warehouse-sync, cron warehouseCron (default 0 * * * *), concurrency 1 (a BullMQ job ID lock means runs never overlap). Registered in registerCaremateRoutes() only when warehouseEnabled. |
| 2 | *Plan* | For each resource type (from getResourceTypes() minus the exclude list), read the watermark wm from caremate_warehouse_sync_state. Run window = (wm − overlap, now − lag], with overlap = 10 min and lag = 2 min. The lag covers transactions that are slow to commit and stamped lastUpdated before committing. The overlap repeats some rows, which MERGE removes. |
| 3 | *Extract* | SELECT h."versionId", h.id, h.content, h."lastUpdated", r."projectId", r.compartments FROM "<T>_History" h LEFT JOIN "<T>" r ON r.id = h.id WHERE h."lastUpdated" > $1 AND h."lastUpdated" <= $2 ORDER BY h."lastUpdated", streamed with a cursor in 50k-row batches from the *read replica*. |
| 4 | *Transform (minimal)* | Parse content. If it is empty, emit a tombstone. Set project_id = content.meta.project ?? r.projectId. *Redact* secrets (User.passwordHash, mfaSecret, ClientApplication.secret, IdentityProvider.clientSecret, Project.secret, systemSecret, plus Caremate secrets: Stripe and lab integration keys stored in Project.secret`/Bot`). Drop excluded types (Login, UserSecurityRequest, JsonWebKey, AsyncJob, Binary content bytes are never present anyway). Do *no other flattening*. |
| 5 | *Write* | Write gzipped NDJSON (one line per version) to a scratch dir, one file per type per ~100 MB, then PUT file://… @RAW.caremate_stage/<run_id>/<type>/ with snowflake-sdk. |
| 6 | *Load* | COPY INTO RAW.landing_<type> FROM @…/<run_id>/<type>/ FILE_FORMAT=(TYPE=JSON) ON_ERROR=ABORT_STATEMENT, then MERGE INTO RAW.<type>_history t USING landing … ON t.version_id = s.version_id WHEN NOT MATCHED THEN INSERT …, then TRUNCATE landing and REMOVE @stage/<run_id>/. |
| 7 | *Hard deletes* | Read caremate_warehouse_deletion rows after the last processed sequence number. DELETE FROM RAW.<type>_history WHERE id IN (…). Downstream dynamic tables follow automatically. |
| 8 | *Commit* | Only after Snowflake confirms, advance wm per type and the deletion sequence in Postgres. A failed run leaves them unchanged, and the next run repeats the work safely because MERGE is idempotent. |
| 9 | *Report* | Write one AuditEvent per run (type counts, durations, run id, *no PHI*). Log resource types and counts only. Expose metrics (rows, lag, failures). An alert fires when lag exceeds 2× the cron interval. |
| 10 | *Transform in Snowflake* | dbt models materialised as *Dynamic Tables* (TARGET_LAG = '1 hour' or DOWNSTREAM) refresh STAGING → CORE → MARTS without an external orchestrator. dbt tests run in CI and in a nightly Snowflake Task. |
 
*Backfill:* the same job with wm = warehouseStartDate (or epoch) runs in pages per type. Put AuditEvent on a separate, lower-priority schedule, as Medplum advises, because it is usually the largest table.
 
### 5.3 Planned configuration (caremate-config.ts)
 
Shape mirrors upstream dataWarehouse so a later swap is easy:
 
warehouseEnabled?: boolean;            // off by default (ADR 0008)
warehouseCron?: string;                // '0 * * * *'
warehouseStartDate?: string;           // ISO 8601 lower bound for backfill
warehouseIncludeTypes?: string[];      // include OR exclude, not both (validated at startup)
warehouseExcludeTypes?: string[];      // default: Login, UserSecurityRequest, JsonWebKey, AsyncJob
snowflakeAccount?: string;             // ORGNAME-ACCOUNT_NAME
snowflakeUser?: string;                // service user, TYPE=SERVICE
snowflakePrivateKey?: string;          // key-pair auth; from secrets, never logged
snowflakeRole?: string;                // CAREMATE_LOADER
snowflakeWarehouse?: string;           // LOAD_WH
snowflakeDatabase?: string;            // CAREMATE_RAW
 
### 5.4 Hard-delete capture (expunge, purge, GDPR erasure)
 
A Caremate migration adds caremate_warehouse_deletion(seq bigserial, resource_type text, id uuid, project_id uuid, deleted_at timestamptz) and one generic AFTER DELETE … FOR EACH ROW trigger function attached to every resource main table. Soft deletes keep the main row, so a main-table DELETE happens only on expunge. History purge (DELETE FROM "<T>_History" WHERE lastUpdated <= …) is a retention action. Mirror it in Snowflake with a matching retention DELETE rather than row by row. This needs no change to upstream repo.ts (ADR 0004). On the Snowflake side, set DATA_RETENTION_TIME_IN_DAYS = 1 on RAW and remember that *Fail-safe keeps deleted data for 7 more days* on permanent tables. Record that in the erasure SOP, or use transient tables for RAW (no Fail-safe, but no recovery either).
 
### 5.5 Snowflake layout
 
| Database.Schema | Contents | Built by | Who reads |
|---|---|---|---|
| CAREMATE_RAW.FHIR | <type>_history (5 columns), landing_<type>, stage caremate_stage | Sync worker | CAREMATE_LOADER, CAREMATE_TRANSFORMER only |
| CAREMATE.STAGING | <type>_current (latest non-deleted version) and stg_<type> (flattened, typed, one row per resource) | dbt | Transformer, data engineers |
| CAREMATE.CORE | Conformed star schema (§6.2) | dbt | Analysts (with row access policy) |
| CAREMATE.MARTS | One schema per domain (ops, clinical, rcm, trials, engagement), report-shaped aggregates | dbt | BI tools, report viewers |
| CAREMATE.DEID | De-identified views: hashed IDs, dates shifted per patient, ages capped at 90, no names, addresses, phones, identifiers or free text | dbt | Research, ML, Cortex |
| CAREMATE.SANDBOX_<user> | Personal scratch space | — | Owner |
 
Warehouses: LOAD_WH (XS, auto-suspend 60 s), TRANSFORM_WH (S), BI_WH (XS–S, multi-cluster only if needed). Each has a resource monitor with a monthly credit cap.
 
Core DDL:
 
create table CAREMATE_RAW.FHIR.patient_history (
  id           varchar   not null,
  version_id   varchar   not null,
  content      variant   not null,
  last_updated timestamp_tz not null,
  project_id   varchar,
  _loaded_at   timestamp_tz default current_timestamp()
) cluster by (to_date(last_updated));
 
-- STAGING: current state (Medplum pattern, as a dynamic table)
create or replace dynamic table CAREMATE.STAGING.patient_current
  target_lag = '1 hour' warehouse = TRANSFORM_WH as
select id, version_id, last_updated, project_id, content as resource
from CAREMATE_RAW.FHIR.patient_history
qualify row_number() over (partition by id order by last_updated desc, version_id desc) = 1;
-- consumers filter: where resource:meta:deleted is null
 
-- STAGING: flattened
select id, project_id,
       resource:birthDate::date            as birth_date,
       resource:gender::string             as gender,
       resource:managingOrganization:reference::string as managing_org_ref,
       resource:meta:compartment           as compartments
from CAREMATE.STAGING.patient_current
where resource:meta:deleted is null;
 
### 5.6 Security and governance (Snowflake is a PHI system)
 
- *Edition and contract:* Snowflake *Business Critical* (required for HIPAA PHI) with a signed BAA. Region in South-East Asia. Confirm cross-border transfer rules with legal (e.g. Vietnam Decree 13/2023 and the Personal Data Protection Law if patients are in Vietnam; GDPR for EU data subjects).
- *Authentication:* SSO (SAML/OIDC) and MFA for people. A key-pair service user (TYPE = SERVICE) for the loader. A network policy that allows only Linode egress IPs for the service user.
- *RBAC:* CAREMATE_LOADER (write RAW only) → CAREMATE_TRANSFORMER (read RAW, write STAGING/CORE/MARTS/DEID) → ANALYST_PHI (CORE/MARTS with row access policy) → ANALYST_DEID (DEID only) → REPORT_VIEWER (MARTS aggregates). Never grant RAW to people.
- *Tenancy:* a row access policy on every CORE and MARTS table, driven by a mapping table GOV.user_scope(role_or_user, project_id, organization_id). Rows match on project_id and on the patient's Organization compartment, the same model as ADR 0017.
- *Masking:* tag PHI columns (PHI = 'direct' | 'quasi') and attach tag-based masking policies. Names, phone, email, address and identifiers are masked unless the role is ANALYST_PHI.
- *Audit:* ACCOUNT_USAGE.ACCESS_HISTORY and LOGIN_HISTORY, reviewed monthly, with access recertification each quarter.
- *Egress to BI:* Looker Studio pulls data into Google. Give it *aggregated or de-identified marts only*. Patient-level drill-down stays in Snowflake (Streamlit in Snowflake) or a BI tool under BAA.
 
---
 
## 6. After the data lands: what to build in Snowflake
 
### 6.1 Layers and their purpose
 
1. *RAW (history, append-only)*: audit trail and time travel over FHIR. It answers questions like "what did the record say on date X?" and "when was this deleted?".
2. **STAGING (_current + stg_*)**: one clean, typed row per live resource. Code columns are pre-extracted (LOINC, SNOMED, ICD-10, RxNorm) through LATERAL FLATTEN over coding.
3. *CORE (Kimball star schema)*: conformed dimensions and facts that every report shares. This is where the business definitions live, once ("active patient", "visit", "no-show").
4. *MARTS*: wide, pre-aggregated tables, one per dashboard, so BI stays fast and cheap.
5. *DEID*: the research and ML surface.
6. *Semantic layer*: a YAML semantic model over CORE and MARTS for Snowflake *Cortex Analyst* (natural-language → SQL). Agent Studio could call it. Route model calls according to the conduit policy (ADR 0018).
 
### 6.2 Core model (first version)
 
| Dimension | Grain | Source |
|---|---|---|
| dim_patient | patient (SCD2 from history) | Patient |
| dim_practitioner | practitioner | Practitioner, PractitionerRole |
| dim_organization | clinic / hospital / department | Organization (compartment tenant) |
| dim_location, dim_healthcare_service | location / service | Location, HealthcareService |
| dim_code | code system + code + display (+ VI display) | CodeSystem/ValueSet, distinct codings |
| dim_date, dim_time | day / minute | generated |
| dim_payer, dim_plan | payer, coverage plan | Organization, Coverage, InsurancePlan |
 
| Fact | Grain | Source |
|---|---|---|
| fct_encounter | encounter (class, LOS, discharge disposition) | Encounter |
| fct_appointment | appointment (booked→arrived→fulfilled / no-show / cancelled, lead time) | Appointment, Slot |
| fct_queue_event | queue ticket status change (wait and service times) | Caremate queue resource + history |
| fct_observation | observation (LOINC, numeric value, unit, abnormal flag) | Observation |
| fct_diagnosis | condition per encounter | Condition, Encounter.diagnosis |
| fct_lab_order | service request → specimen → report (turnaround time) | ServiceRequest, Specimen, DiagnosticReport |
| fct_medication | prescription / dispense / administration | MedicationRequest, MedicationDispense, MedicationAdministration |
| fct_procedure, fct_surgery | procedure / OT case (scheduled vs actual) | Procedure, OT resources (module 17) |
| fct_bed_day | patient-day in inpatient care | Encounter.location history (module 18) |
| fct_immunization | dose | Immunization |
| fct_claim, fct_payment | claim line / payment | Claim, ClaimResponse, ExplanationOfBenefit, PaymentReconciliation, Stripe-linked Invoice |
| fct_trial_subject, fct_adverse_event | subject status / SAE | ResearchSubject, AdverseEvent, AEBatch, AEBatchDetail |
| fct_notification, fct_portal_activity | push or engagement event | Communication, AuditEvent (aggregated only) |
 
### 6.3 Data quality (dbt tests, run every load)
 
- unique and not_null on version_id (RAW) and id (STAGING).
- *Reconciliation:* the row count per type per project in _current equals SELECT count(*) FROM "<T>" WHERE deleted = false on the replica, checked nightly by the sync job and stored in GOV.reconciliation.
- Referential integrity: every Observation.subject resolves to dim_patient, measured as an orphan rate threshold.
- Coding completeness: the share of Observations with LOINC, Conditions with ICD-10, MedicationRequests with RxNorm or ATC. These feed a "data quality" mart, because report accuracy depends on how well the source data is coded (Medplum's warning).
- Freshness: max(last_updated) per type is behind by less than the SLA.
 
---
 
## 7. Reports and analytics to build
 
A report is worth building when three things are true: someone makes a decision from it, Caremate already records the data, and it replaces a dashboard people use today. "Ready" below is based on each module's status and the resources its docs say it writes, as of 2026-12-01. Production data volumes and coding quality are not verified; the data-quality report (#7) measures them.
 
### 7.1 Wave 1 (Phase 2): replace the six Looker Studio dashboards
 
| # | Report / mart | Replaces | Who uses it | Questions it answers | Main metrics | Source data | Ready? |
|---|---|---|---|---|---|---|---|
| 1 | *Clinic operations, daily* mart_ops_daily | Activity | Clinic manager | How busy were we, and where did patients wait? | Visits per day / clinic / service; queue wait p50/p90; service time; walk-in vs booked; peak-hour heatmap | Encounter, Appointment, Queue (its history gives each status change) | Yes (module 06 is Partial) |
| 2 | *Appointment performance* mart_appointments | Performance | Operations, front desk | Are we losing slots? | No-show rate; late cancellations; booking lead time; slot utilisation; reschedule rate; by doctor / service / weekday | Appointment, Slot, Schedule | Yes |
| 3 | *Doctor productivity* mart_doctor_productivity | Doctor | Medical director | Who is overloaded, who is under-used? | Encounters per doctor per day; average consult time; utilisation; revisit within 7/30 days; panel size | Encounter, Appointment, PractitionerRole | Yes |
| 4 | *Revenue and payments* mart_rcm | E-commerce | Finance | What did we bill and collect, and what is stuck? | Revenue by service / clinic; collected vs outstanding; Stripe success and failure rate; claim denial rate by reason; A/R aging 0–30 / 31–60 / 61–90 / 90+ days; payer mix | Invoice, PaymentNotice, PaymentReconciliation, Claim, ClaimResponse, Coverage, Plan, PlanSubscription | Partial (module 12 is Partial) |
| 5 | *Patient growth and retention* mart_patient_growth | Marketing | Marketing | Are we gaining and keeping patients? | New vs returning; monthly retention cohorts; churn (no visit in 12 months); loyalty points earned / redeemed; rewards; tier movement; campaign reach | Patient, Encounter, PatientPoint, PointEvent, Reward, BroadcastMessage | Yes (module 11 is Implemented) |
| 6 | *Digital engagement* mart_engagement | Analytics | Product | Do patients use the app and respond to messages? | Portal/app active users; appointments booked online; push delivery and open rate; response to reminders; Smart Health Link shares | DeviceToken, NotificationMessage, Communication, SmartHealthLink, SmartHealthLinkAccess, AuditEvent (aggregated only) | Yes |
| 7 | *Data quality* mart_dq | — (internal) | Data team | Can we trust the numbers above? | Share of Observations with LOINC, Conditions with ICD-10, drugs with RxNorm or ATC; records without a clinic compartment; orphan references; sync lag; reconciliation result (§6.3) | All | Build together with Wave 1 |
 
Build #7 first. Every other report depends on how well the source data is coded, and records without a clinic tag fall outside the per-clinic row access policy (§5.6).
 
### 7.2 Wave 2 (Phase 3): clinical and departmental
 
| # | Report / mart | Who uses it | Main metrics | Source data | Ready? |
|---|---|---|---|---|---|
| 8 | *Lab turnaround* mart_lab_tat | Lab manager | Order → collected → resulted time, p90 by test; critical-result notification time; rejected specimens | ServiceRequest, Specimen, DiagnosticReport, Observation, AlertEvent | Partial (module 08) |
| 9 | *Pharmacy* mart_pharmacy | Pharmacy lead | Prescribed vs dispensed (leakage); top drugs; antibiotic prescribing rate; time to dispense | MedicationRequest, MedicationDispense | Partial (module 09) |
| 10 | *Operating theatre* mart_ot | OT coordinator | Room utilisation; on-time first case; turnover time; same-day cancellations; scheduled vs actual duration | Procedure, Slot, ServiceRequest, Encounter | Yes (module 17 is Implemented) |
| 11 | *Chronic disease quality* mart_quality_measures, mart_registry_<disease> | Medical director | HbA1c < 7% in diabetics; BP < 140/90 in hypertensives; vaccination coverage; patients overdue for a check (care gaps); risk strata | Condition, Observation, Immunization, CQL Measures | Yes, if coding is good (see #7) |
| 12 | *Clinical trials funnel* mart_trials | Trial coordinator, sponsor | Screened → eligible → enrolled per study and site; enrollment velocity; SAE incidence; days to SAE report | ResearchSubject, TrialEligibilityResult, AdverseEvent, AEBatch, AEBatchDetail | Partial (module 10) |
| 13 | *Emergency / ambulance* mart_emergency | Operations | Call-to-arrival time; ambulance utilisation | CallRequest, Ambulance, Encounter | Check that the data exists |
 
Report #11 must use the same definitions as the CQL Measures, so the warehouse and $evaluate-measure give the same answer.
 
### 7.3 Wave 3: later, or not yet
 
| Item | Why it waits |
|---|---|
| Bed occupancy, average length of stay, 30-day readmission (mart_inpatient) | Module 18 is Proposed, so there is little data yet (Ward, Bed exist). |
| Prediction models (no-show, readmission, SAE) with Snowpark over DEID; results written back to FHIR as RiskAssessment by a bot or operation, never into Postgres directly | Needs 6–12 months of history in the warehouse. |
| Payer dashboards and sponsor data sharing (de-identified, Secure Data Sharing) | For caremate-payor demos and trial sponsors, after DEID is signed off. |
| Natural-language questions over the marts (Cortex Analyst semantic model, Agent Studio tool) | Needs stable metric definitions. Model calls follow ADR 0018. |
 
### 7.4 What not to build in the warehouse
 
- Reports that only reproduce one Admin Portal screen: use the app.
- Real-time boards such as the live queue: the warehouse is hourly, so these stay in the app (Bots and Subscriptions).
- Patient-level lists in Looker Studio: it sits outside the BAA, so it gets aggregates only.
 
### 7.5 Before building
 
1. *Agree metric definitions* with operations and finance: "no-show", "wait time" (check-in to called, or check-in to seen?), "active patient", "visit", and what counts as revenue. Record them in docs/modules/13-reporting/specs/metrics.md (task T3.1). This is the step most likely to cause rework if skipped.
2. *Capture what the current Looker dashboards show.* Their content lives in Google, not in this repository. Wave 1 should match them first, then improve them.
 
### 7.6 BI delivery
 
Phase 2 points the existing Looker Studio reports at the Snowflake marts. The Admin Portal iframes do not change; only the report data source moves. Looker Studio gets aggregates only (§5.6). Patient-level views (registries, care gaps, trial subjects) go to Streamlit in Snowflake or a BI tool covered by a BAA, embedded the same way.
 
---
 
## 8. Requirements (proposed)
 
These IDs are local to this plan. When a requirement is built, it moves into requirements.md as the next free FR-n / NFR-n.
 
### Functional
 
- *WH-REQ-1* When warehouseEnabled, a BullMQ job warehouse-sync runs on warehouseCron. Runs never overlap. When the flag is off, nothing is registered.
- *WH-REQ-2* Each run copies every {Type}_History version with lastUpdated in (watermark − overlap, now − lag] from readonlyDatabase (falling back to database) for included types, into CAREMATE_RAW.FHIR.<type>_history with columns id, version_id, content, last_updated, project_id.
- *WH-REQ-3* Loading is idempotent: a re-run or overlap never creates duplicate version_ids. Watermarks advance only after Snowflake confirms the MERGE.
- *WH-REQ-4* An empty-content history row is written as a tombstone with content:meta:deleted = true, and its project_id comes from the main table.
- *WH-REQ-5* Expunged resources are deleted from RAW within one run of the expunge. Downstream layers drop them on their next refresh.
- *WH-REQ-6* Secret fields (the list in §5.2 step 4) never leave Postgres. Excluded types are never extracted.
- *WH-REQ-7* warehouseStartDate bounds the backfill. Include and exclude lists are mutually exclusive (startup error if both are set).
- *WH-REQ-8* Each run writes one AuditEvent with run id, per-type counts, duration and outcome. No resource content.
- *WH-REQ-9* A nightly reconciliation compares live counts per type and project between the replica and _current, and alerts on mismatch above 0.1%.
- *WH-REQ-10* dbt builds STAGING, CORE, MARTS and DEID as Dynamic Tables. CI runs dbt build (tests included) on every PR touching packages/caremate-warehouse/.
- *WH-REQ-11* Every CORE and MARTS table has a row access policy scoped by project_id and organization compartment, and tag-based masking on PHI columns.
- *WH-REQ-12* The Wave 1 marts in §7.1 (reports 1–7) exist and feed the 6 Reporting dashboards.
 
### Non-functional
 
- *WH-NFR-1 Freshness:* p95 RAW lag ≤ cron interval + 15 min. MARTS lag ≤ 2 h.
- *WH-NFR-2 Production impact:* extraction runs only on the replica. A run adds less than 5% CPU to the replica and nothing to the primary (other than the deletion trigger, O(1) per expunge).
- *WH-NFR-3 Throughput:* backfill handles at least 5 M versions per hour on an XS LOAD_WH.
- *WH-NFR-4 Security:* TLS only, key-pair service auth, network policy restricted to Linode IPs, no PHI in logs (CLAUDE.md PHI rule), security review before go-live (authentication change).
- *WH-NFR-5 Cost:* resource monitors cap monthly credits, warehouses auto-suspend at 60 s or less, and a monthly cost report.
- *WH-NFR-6 Recoverability:* RAW can be rebuilt from Postgres by resetting watermarks (full backfill), so Snowflake is never the system of record.
- *WH-NFR-7 Compliance:* BAA signed, data-residency assessment filed, erasure SOP covers Time Travel and Fail-safe windows.
 
---
 
## 9. Roadmap
 
| Phase | Weeks | Goal | Exit criteria |
|---|---|---|---|
| *0. Decide & prove* | 1–2 | Snowflake account (Business Critical, SE-Asia), BAA, legal sign-off on residency. POC: $export NDJSON of one test project → stage → patient_history → run Medplum's sample queries. | POC queries return correct counts. ADR accepted. Volume and cost estimate. |
| *1. Sync worker* | 3–6 | Option B in the server: config, migration (state + deletion log), worker, redaction, AuditEvent, metrics, tests. Backfill staging, then prod with AuditEvent on its own schedule. | WH-REQ-1…9 pass in staging. Reconciliation green for 7 days. Security review done. |
| *2. Model & first dashboards* | 5–9 (overlaps) | packages/caremate-warehouse dbt project: STAGING for all clinical types, CORE first version, Wave 1 marts (§7.1), governance (roles, row access, masking), CI. Repoint the Looker reports. | 6 Reporting dashboards on Snowflake. Numbers match the old source within agreed tolerance. dbt tests green. |
| *3. Expand analytics* | 10–16 | Wave 2 marts (§7.2: lab, pharmacy, OT, quality measures, registries, trials, emergency), DEID layer, data-quality dashboard, Streamlit in Snowflake for patient-level drill-down. | Wave 2 marts signed off by domain owners. |
| *4. Advanced* | 16+ | Snowpark ML (SAE, no-show, readmission) writing RiskAssessment back via FHIR, Cortex Analyst in Agent Studio, Secure Data Sharing to sponsors and payors. Optional: Option C (Iceberg) if a second engine is needed. | Each item is a separate issue with its own ADR. |
 
---
 
## 10. Task breakdown
 
Estimates are in ideal dev-days. Each task becomes a GitHub issue (ready-for-agent or ready-for-human) with its acceptance criteria.
 
### Epic 0: Foundations (human-led)
| ID | Task | Est | AC |
|---|---|---|---|
| T0.1 | Choose the Snowflake edition and region, sign the BAA | — | Contract signed. Account ORG-CAREMATE exists. |
| T0.2 | Data-residency / cross-border assessment | — | Legal memo filed. |
| T0.3 | Bootstrap script packages/caremate-warehouse/bootstrap/*.sql: databases, schemas, warehouses, resource monitors, roles, service user with key pair, network policy | 2 | Script is idempotent. Re-running changes nothing. |
| T0.4 | POC with $export → stage → patient_history → sample queries | 2 | Counts match Postgres. |
| T0.5 | ADR "Warehouse sync worker to Snowflake" (accepted Option B) | 0.5 | docs/adr/00NN-*.md |
 
### Epic 1: Sync worker (server)
| ID | Task | Est | AC |
|---|---|---|---|
| T1.1 | Config keys and validation in caremate-config.ts (include/exclude exclusive, required keys when enabled) | 1 | Unit test: invalid combinations throw at startup. |
| T1.2 | Migration schema-caremate/vN.ts: caremate_warehouse_sync_state, caremate_warehouse_deletion, trigger function on all resource tables | 2 | Expunge of a Patient inserts one deletion row. Soft delete inserts none. |
| T1.3 | Extractor: windowed cursor query on the replica, tombstones, project_id, redaction, NDJSON.gz writer | 3 | Tests: tombstone shape, redaction, overlap dedupe, startDate. |
| T1.4 | Snowflake loader with snowflake-sdk (only new dependency): PUT, COPY, MERGE, deletes, stage cleanup | 3 | Integration test against a test schema (gated by env). A re-run creates no duplicates. |
| T1.5 | BullMQ job registration, non-overlapping runs, watermark commit, AuditEvent, metrics and logs (IDs and counts only) | 2 | Job off when flag is false. Failure leaves watermark unchanged. |
| T1.6 | Nightly reconciliation job and alert | 1.5 | Mismatch above 0.1% raises an alert. |
| T1.7 | Backfill runbook and AuditEvent separate schedule | 1 | Runbook in docs/modules/24-cql-sql-analytics/guides/. |
| T1.8 | Docs: module requirements.md FR-n, technical.md, flows.md (sequence diagram), docs/modules/database/ | 1 | Per CLAUDE.md. |
| T1.9 | Security review (key-pair auth, egress, PHI) | — | Review recorded. |
 
### Epic 2: dbt models and governance
| ID | Task | Est | AC |
|---|---|---|---|
| T2.1 | dbt project skeleton, profiles, CI workflow (dbt build on PR against a dev database) | 1.5 | CI green on an empty project. |
| T2.2 | Macros: current_version(type), codings(column, system), ref_id(reference) | 1 | Unit tests (dbt). |
| T2.3 | _current + stg_* for ~25 clinical and admin types (start from the 11 analytics.* views in v30) | 4 | Column parity with the v30 views. Tests pass. |
| T2.4 | CORE dims (incl. SCD2 dim_patient) and facts (§6.2) | 6 | Grain tests (unique key per fact). |
| T2.5 | Governance: GOV.user_scope, row access policy, PHI tags, masking policies | 2 | A test role sees only its organization's rows. Masked columns are verified. |
| T2.6 | DQ models and dashboard | 1.5 | mart_dq is filled. |
| T2.7 | DEID layer (hash salt in a secret, date shift per patient) | 2 | No direct identifiers. Checked by a column-tag test. |
 
### Epic 3: Reports
| ID | Task | Est | AC |
|---|---|---|---|
| T3.1 | Metric definitions sign-off (no-show, wait time, active patient, …) with ops and finance | 1 | Definitions in docs/modules/13-reporting/specs/metrics.md. |
| T3.2 | Wave 1 marts (§7.1 reports 1–7) | 6 | Values reconcile with the old dashboards. |
| T3.3 | Repoint the 6 Looker Studio reports (aggregates only) and update [13-reporting](../../13-reporting/requirements.md) docs | 2 | Dashboards load from Snowflake. Iframes are unchanged. |
| T3.4 | Wave 2 marts (§7.2 reports 8–13) | 10 | Domain-owner sign-off per mart. |
| T3.5 | Streamlit in Snowflake app for patient-level drill-down | 4 | Runs under the row access policy. |
 
### Epic 4: Advanced (each item needs its own issue and ADR)
SAE / no-show / readmission models in Snowpark; RiskAssessment write-back bot; Cortex Analyst semantic model and Agent Studio tool; Secure Data Sharing to sponsors and payors; optional Iceberg (Option C).
 
---
 
## 11. Risks and open questions
 
| Risk / question | Mitigation / owner |
|---|---|
| Data volume is unknown, so cost and backfill time are unknown | T0.4 measures pg_total_relation_size of *_History. Decide the AuditEvent policy early. |
| Watermark misses a slow transaction | lag + overlap + MERGE dedupe. Nightly reconciliation catches any remaining gap. |
| Tenancy is manual today (ADR 0017), so the compartment may be missing on old records | Row access falls back to project_id. The DQ mart reports untagged records. |
| PHI leaves Postgres; Looker Studio is outside the BAA | Business Critical plus BAA. Aggregates-only to Looker. DEID for research. |
| Cross-border transfer law | T0.2 before any production data moves. |
| Medplum upstream later opens or changes the connector | Same 5-column contract. Swap the loader, keep dbt. |
| One Project for all clinics vs one per clinic is not documented (ADR 0017) | Ask the tech lead. It changes the row access mapping, not the pipeline. |
| Who owns metric definitions? | Product and operations lead, T3.1. |
 
## Sources
 
- Medplum: [Analytics](https://www.medplum.com/docs/analytics), [Snowflake](https://www.medplum.com/docs/analytics/snowflake), [Amazon Redshift](Amazon Redshift | Medplum), [Server config (dataWarehouse)](Server Config | Medplum)
- Snowflake: [Semi-structured data / VARIANT](https://docs.snowflake.com/en/user-guide/semistructured-intro), [COPY INTO](https://docs.snowflake.com/en/sql-reference/sql/copy-into-table), [Dynamic Tables](https://docs.snowflake.com/en/user-guide/dynamic-tables-intro), [Row access policies](https://docs.snowflake.com/en/user-guide/security-row-intro), [Tag-based masking](https://docs.snowflake.com/en/user-guide/tag-based-masking-policies), [Key-pair auth](https://docs.snowflake.com/en/user-guide/key-pair-auth), [Iceberg tables](https://docs.snowflake.com/en/user-guide/tables-iceberg), [Secure Data Sharing](https://docs.snowflake.com/en/user-guide/data-sharing-intro), [Cortex Analyst](https://docs.snowflake.com/en/user-guide/snowflake-cortex/cortex-analyst)