# HR Module — Architecture & System Design

> **Status:** Draft · **Owner:** Platform · **Version:** 0.1
> A new business module on the HashiFlow platform, leveraging `workflow-service` for all HR processes that need approvals, SLAs, or multi-step orchestration.

---

## 1. Scope & Goals

The HR module is a self-contained vertical that manages the **employee lifecycle** inside a tenant. It owns its own domain data (employees, org units, leave balances, payroll runs) and delegates every multi-step process — onboarding, leave approval, performance reviews, exit — to the **workflow-service** via domain actions and triggers.

### In scope (v1)

| Sub-domain | Capabilities |
|---|---|
| **Core HR** | Employee master, org units, job positions, employment contracts, documents |
| **Time Off** | Leave types, balances, accruals, leave requests, holiday calendars |
| **Attendance** | Check-in/out, timesheets, shift schedules, overtime |
| **Onboarding / Offboarding** | Pre-boarding, day-1 checklist, probation tracking, exit clearance |
| **Performance** | Goals (OKR), review cycles, 360° feedback, ratings |
| **Payroll (light)** | Salary structure, components, payslips, integration hooks to external payroll providers |
| **Expense & Reimbursement** | Expense reports, approval, reimbursement |
| **Assets** | Asset assignment, return, clearance |

### Out of scope (v1)

- Full payroll engine (taxation, statutory filing) — delegated to external providers (Razorpay Payroll, Zoho, etc.)
- Recruitment / ATS — separate future module
- Learning Management — separate future module

### Non-functional goals

- Multi-tenant, row-level isolated by `tenant_id`
- All approvals and SLAs routed through `workflow-service` (Temporal-backed) — no bespoke state machines in HR
- RBAC aligned with `platform-service` roles + HR-specific roles (`HR_ADMIN`, `HR_MANAGER`, `EMPLOYEE`, `MANAGER`)
- Audit log for every mutation on sensitive tables (employee, salary, documents)
- Data residency: single `tenant_id` row-level partitioning; per-tenant encryption keys for PII columns (salary, PAN, SSN)

---

## 2. Position in the Platform

```mermaid
graph TB
    UI["platform-ui (Next.js)\nHR screens"]
    GW["gateway\nSpring Cloud Gateway"]

    subgraph Platform
      TEN["tenant-service"]
      PLAT["platform-service\nUsers · Roles · Modules"]
      WF["workflow-service\nTemporal · Forms · Tasks"]
      NOTIF["notification-service"]
    end

    subgraph HR["HR Module"]
      HR_API["hr-service\nSpring Boot"]
      HR_DB[("Postgres\nschema: hr")]
    end

    UI --> GW
    GW --> HR_API
    GW --> PLAT
    GW --> WF

    HR_API -->|read user/role| PLAT
    HR_API -->|trigger workflow| WF
    WF -->|domain action callback| HR_API
    HR_API -->|publish events| KAFKA[(Kafka)]
    NOTIF <-- KAFKA
    HR_API --> HR_DB
```

**Key interactions**

1. `hr-service` **owns** the HR domain data.
2. It **never implements its own approval state machine** — every process that needs approval or multi-step logic starts a workflow in `workflow-service`.
3. `workflow-service` calls back into `hr-service` via **domain actions** (registered via `DomainActionRegistry`) to apply state changes (e.g. "approve leave", "mark employee active").
4. `hr-service` publishes domain events to Kafka (`hr.employee.created`, `hr.leave.approved`, …) for downstream consumers (notification, analytics, audit).

---

## 3. Service Topology

New service: **`hr-service`** (Spring Boot 3.5, Java 17) — same shape as `workflow-service` and `platform-service`.

```
hr-service/
├── src/main/java/com/flowbinary/hr/
│   ├── domain/
│   │   ├── enums/           # EmploymentStatus, LeaveType, PayComponent…
│   │   └── model/
│   │       ├── core/        # Employee, OrgUnit, Position, Contract
│   │       ├── timeoff/     # LeaveType, LeaveBalance, LeaveRequest
│   │       ├── attendance/  # Timesheet, Shift, CheckIn
│   │       ├── performance/ # ReviewCycle, Goal, Rating
│   │       ├── payroll/     # SalaryStructure, PayslipRun, Payslip
│   │       ├── expense/     # ExpenseReport, ExpenseItem
│   │       └── asset/       # AssetAssignment
│   ├── repository/
│   ├── service/
│   ├── api/
│   │   ├── controller/
│   │   └── dto/
│   ├── integration/
│   │   ├── workflow/        # WorkflowClient + domain action handlers
│   │   ├── platform/        # Feign clients to platform-service
│   │   └── notification/    # Kafka producers
│   └── config/
└── src/main/resources/
    ├── application.yml
    └── db/migration/         # Flyway — hr_* tables
```

**Why a separate service (not a module inside `platform-service`)?**

- Independent release cadence — HR features move faster than platform primitives.
- Distinct scaling profile: payroll runs and attendance ingestion are bursty.
- Independent data surface — keeps PII salary data out of the platform schema.
- Clear domain boundary → easier to extract later if multi-product.

---

## 4. Data Model (Core Tables)

All tables are prefixed `hr_` and live in a dedicated `hr` Postgres schema. Every table has `tenant_id UUID NOT NULL` + RLS policy.

### 4.1 Core HR

```mermaid
erDiagram
    HR_EMPLOYEE ||--o{ HR_EMPLOYMENT_CONTRACT : has
    HR_EMPLOYEE }o--|| HR_ORG_UNIT : "belongs to"
    HR_EMPLOYEE }o--|| HR_POSITION : "holds"
    HR_EMPLOYEE ||--o{ HR_EMPLOYEE_DOCUMENT : owns
    HR_ORG_UNIT ||--o{ HR_ORG_UNIT : "parent/child"
    HR_EMPLOYEE }o--o| HR_EMPLOYEE : "reports to"

    HR_EMPLOYEE {
        uuid id PK
        uuid tenant_id
        uuid user_id FK "platform-service user"
        string employee_code UK
        string first_name
        string last_name
        string personal_email
        string work_email
        string phone
        date date_of_birth
        date date_of_joining
        date date_of_leaving
        enum employment_status "ACTIVE|ON_LEAVE|SUSPENDED|TERMINATED"
        uuid org_unit_id FK
        uuid position_id FK
        uuid manager_id FK
        jsonb personal_info "encrypted PII blob"
        jsonb custom_fields
    }

    HR_ORG_UNIT {
        uuid id PK
        uuid tenant_id
        uuid parent_id FK
        string code UK
        string name
        string type "COMPANY|DIVISION|DEPARTMENT|TEAM"
        uuid head_employee_id
    }

    HR_POSITION {
        uuid id PK
        uuid tenant_id
        string code UK
        string title
        string job_family
        int grade_level
    }

    HR_EMPLOYMENT_CONTRACT {
        uuid id PK
        uuid tenant_id
        uuid employee_id FK
        enum contract_type "FULL_TIME|PART_TIME|CONTRACT|INTERN"
        date start_date
        date end_date
        jsonb terms "encrypted"
        uuid salary_structure_id FK
    }

    HR_EMPLOYEE_DOCUMENT {
        uuid id PK
        uuid employee_id FK
        string doc_type "ID_PROOF|OFFER_LETTER|CONTRACT|…"
        string s3_key
        date expires_at
        boolean verified
    }
```

### 4.2 Time Off

```mermaid
erDiagram
    HR_LEAVE_TYPE ||--o{ HR_LEAVE_BALANCE : "accrues"
    HR_LEAVE_TYPE ||--o{ HR_LEAVE_REQUEST : "of type"
    HR_EMPLOYEE  ||--o{ HR_LEAVE_BALANCE : has
    HR_EMPLOYEE  ||--o{ HR_LEAVE_REQUEST : submits

    HR_LEAVE_TYPE {
        uuid id PK
        uuid tenant_id
        string code UK "ANNUAL|SICK|MATERNITY"
        string name
        boolean is_paid
        enum accrual_strategy "NONE|MONTHLY|YEARLY"
        decimal accrual_amount
        int max_carry_forward
        jsonb policy
    }

    HR_LEAVE_BALANCE {
        uuid id PK
        uuid employee_id FK
        uuid leave_type_id FK
        int year
        decimal allocated
        decimal used
        decimal pending
        decimal carried_forward
    }

    HR_LEAVE_REQUEST {
        uuid id PK
        uuid tenant_id
        uuid employee_id FK
        uuid leave_type_id FK
        date start_date
        date end_date
        decimal days
        string reason
        enum status "DRAFT|PENDING|APPROVED|REJECTED|CANCELLED"
        uuid workflow_instance_id "FK → workflow-service"
        timestamptz submitted_at
        timestamptz decided_at
    }
```

### 4.3 Attendance, Performance, Payroll, Expense, Asset

Summary (full columns in migration SQL):

- **`hr_timesheet`** — daily check-in/out, computed hours, overtime
- **`hr_shift`, `hr_shift_assignment`** — rotating schedules
- **`hr_review_cycle`** — annual/quarterly cycle (workflow-driven)
- **`hr_goal`** — SMART goal or OKR, linked to reviews
- **`hr_review`** — self + manager + peer feedback rows
- **`hr_salary_structure`, `hr_salary_component`** — earnings & deductions
- **`hr_payslip_run`, `hr_payslip`** — per-period runs; payslip is immutable once finalized
- **`hr_expense_report`, `hr_expense_item`** — reimbursements
- **`hr_asset_assignment`** — asset given/returned

### 4.4 PII & Encryption

- `personal_info`, contract `terms`, salary component amounts → **column-level encryption** using Postgres `pgcrypto` (AES-256) with a per-tenant DEK stored in AWS KMS.
- `hr_employee_document.s3_key` points at tenant-scoped S3 prefix with SSE-KMS.
- Audit log captures `who/when/what` for every write on `hr_employee`, `hr_employment_contract`, `hr_payslip`.

---

## 5. Workflow Integration

All multi-step HR processes are workflow-driven. `hr-service` **never** runs approvals itself.

### 5.1 Domain action registration

On startup, `hr-service` publishes its callable actions to `workflow-service`'s `domain_action_registry`:

| Action code | Purpose | Input |
|---|---|---|
| `hr.employee.activate` | Mark onboarding complete, set status ACTIVE | `employeeId` |
| `hr.employee.terminate` | Terminate employment | `employeeId, lastWorkingDay, reason` |
| `hr.leave.approve` | Finalize an approved leave request, decrement balance | `leaveRequestId, decidedBy` |
| `hr.leave.reject` | Mark rejected, restore pending balance | `leaveRequestId, decidedBy, reason` |
| `hr.expense.reimburse` | Trigger reimbursement payout | `expenseReportId` |
| `hr.asset.mark_returned` | Close asset assignment | `assignmentId` |
| `hr.review.finalize` | Lock a review cycle | `reviewCycleId` |

A service task in any workflow definition can invoke these via a `DOMAIN_ACTION` node (see `DynamicWorkflowImpl.executeDomainAction`).

### 5.2 Trigger → Workflow pattern

When an HR event needs a workflow:

1. UI or background job calls `hr-service` REST endpoint (e.g. `POST /leave-requests`).
2. `hr-service` writes the row in `DRAFT`/`PENDING` state.
3. `hr-service` calls `workflow-service` `POST /api/v1/instances` with:
   - `workflowDefinitionId` = configured per tenant (e.g. `LEAVE_APPROVAL_V1`)
   - `entityType = "hr_leave_request"`, `entityId = <uuid>`
   - `variables` = leave details, employee, manager ids
4. `workflow-service` starts a Temporal workflow that:
   - Creates an approval task for the manager (`USER_TASK` node, rendered via form builder).
   - Waits on `completeTask` signal.
   - On approve: calls `hr.leave.approve` domain action.
   - On reject: calls `hr.leave.reject`.
   - Sends notification via `NOTIFICATION` node.
5. `hr-service` stores `workflow_instance_id` on the leave request so the UI can deep-link to the running workflow.

### 5.3 Shipped workflow definitions (seed data)

| Code | Purpose |
|---|---|
| `EMPLOYEE_ONBOARDING_V1` | Pre-board → IT provisioning → day-1 checklist → probation review |
| `LEAVE_APPROVAL_V1` | Single-manager leave approval |
| `LEAVE_APPROVAL_MULTI_V1` | Manager → HR dual approval for long leaves |
| `EXPENSE_APPROVAL_V1` | Expense claim approval + finance verification |
| `PERFORMANCE_REVIEW_V1` | Self review → peer → manager → calibration → publish |
| `EMPLOYEE_OFFBOARDING_V1` | Exit interview → asset return → final settlement |

Workflows are **tenant-editable** via the workflow builder — v1 ships defaults, customers clone & modify.

---

## 6. API Surface (hr-service)

Versioned under `/api/v1/hr/`. Consistent with existing platform conventions (JWT auth, tenant from claim, pagination `?page&size`).

### 6.1 Employees

```
GET    /employees                       # list, filter by status/org/position
POST   /employees                       # create (triggers onboarding workflow)
GET    /employees/{id}
PATCH  /employees/{id}
POST   /employees/{id}/terminate        # starts offboarding workflow
GET    /employees/{id}/documents
POST   /employees/{id}/documents        # upload, presigned
```

### 6.2 Leave

```
GET    /leave-types
POST   /leave-types                     # HR_ADMIN
GET    /employees/{id}/leave-balances
POST   /leave-requests                  # employee submits → starts workflow
GET    /leave-requests                  # my requests / team requests
GET    /leave-requests/{id}
DELETE /leave-requests/{id}             # cancel (only if PENDING)
```

### 6.3 Performance, Payroll, Expense, Asset

Follow the same pattern — REST CRUD + workflow triggers for state transitions.

### 6.4 Internal domain action callback endpoint

```
POST /internal/hr/actions/{actionCode}  # called by workflow-service
Header: X-Internal-Token (signed JWT from workflow-service)
Body:   { workflowInstanceId, variables }
```

---

## 7. Eventing (Kafka)

Topic naming: `hr.<entity>.<verb>` — JSON payload with envelope `{eventId, tenantId, occurredAt, actor, data}`.

| Topic | Producer | Consumer(s) |
|---|---|---|
| `hr.employee.created` | hr-service | notification, audit, analytics |
| `hr.employee.activated` | hr-service (after onboarding wf completes) | notification |
| `hr.employee.terminated` | hr-service | platform-service (disable user), notification |
| `hr.leave.submitted` | hr-service | notification |
| `hr.leave.decided` | hr-service | notification, analytics |
| `hr.payslip.published` | hr-service | notification (email payslip) |
| `hr.expense.reimbursed` | hr-service | notification |

Consumers are idempotent using `eventId` as dedupe key.

---

## 8. Security & RBAC

- **Authentication** — JWT from Keycloak, validated at gateway. Claims include `tenant_id`, `sub` (userId), `roles`, `employee_id` (injected by a hr-service user mapper on first login).
- **Authorization** — Spring Security method-level:
  - `HR_ADMIN` → all endpoints
  - `HR_MANAGER` → read org + approve leave/expense of subordinates
  - `MANAGER` → approve tasks for direct reports only
  - `EMPLOYEE` → self-service (own profile, own leave, own expense)
- **Row filtering** — every repository query filters by `tenant_id = :currentTenant`. A `TenantContext` filter pulls it from the JWT.
- **Audit** — `hr_audit_log` (append-only) captures `(tenant_id, actor_id, entity, entity_id, action, before, after, at)`. Populated by a JPA `@EntityListener` for annotated entities.
- **PII access** — decrypt only when the caller has `HR_ADMIN` or `HR_MANAGER` for the employee's org unit. All decryptions logged to `hr_pii_access_log`.

---

## 9. UI (platform-ui additions)

New section under the left-nav "HR":

```
HR
├── Dashboard           # widgets: on-leave today, open tasks, headcount
├── Directory           # employee list + profile
├── Org Chart           # D3 tree of hr_org_unit
├── My Team             # manager view
├── Time Off
│   ├── My Leave
│   ├── Team Calendar
│   └── Leave Policies   (HR_ADMIN)
├── Attendance
├── Performance
│   ├── My Goals
│   ├── Reviews
│   └── Cycles           (HR_ADMIN)
├── Payroll
│   ├── My Payslips
│   └── Payroll Runs     (HR_ADMIN)
├── Expenses
└── Settings             (HR_ADMIN)
    ├── Leave Types
    ├── Holiday Calendar
    ├── Salary Structures
    └── Workflows        # links to workflow builder
```

Forms for approvals are rendered via the existing **form-builder** — HR ships default form templates per workflow definition, tenants can clone/edit.

---

## 10. Deployment & Ops

- **Container** — same shape as other Java services, added to `infrastructure/docker-compose.yml` for dev, deployed to ECS Fargate in prod.
- **Database** — dedicated schema `hr` in the shared Postgres instance; can be split to its own DB later without code change.
- **Migrations** — Flyway, `hr-service/src/main/resources/db/migration/V1__initial_schema.sql` as first cut.
- **Observability** — Micrometer → Prometheus, structured logging (JSON), tracing via OpenTelemetry propagated from gateway.
- **Scaling** — stateless service; horizontal scale. Payroll run job uses Temporal workflow (not an in-process scheduler) so it's durable & observable.

---

## 11. Phasing

| Phase | Scope | Gate |
|---|---|---|
| **P0 — Scaffolding** | `hr-service` skeleton, schema, employee CRUD, RBAC, UI directory page | Demo: add employee, view list |
| **P1 — Time Off** | Leave types, balances, request + `LEAVE_APPROVAL_V1` workflow, calendar UI | Demo: submit + approve leave |
| **P2 — Onboarding** | `EMPLOYEE_ONBOARDING_V1` workflow, documents, checklists | Demo: invite → activate |
| **P3 — Performance** | Goals, review cycles, `PERFORMANCE_REVIEW_V1` | Demo: run a review cycle |
| **P4 — Payroll (light)** | Salary structure, payslip generation, PDF export | Demo: run payroll |
| **P5 — Expense & Assets** | Expense reports, asset assignment | Demo: claim + reimburse |

---

## 12. Open Questions

1. **Multi-country payroll** — build a pluggable tax engine or integrate Razorpay/Zoho only?
2. **Org chart editing** — drag-drop re-parenting needs optimistic concurrency; acceptable for v1 or defer to bulk import?
3. **Time zones** — attendance check-ins must be in employee's location TZ; store both UTC and local.
4. **GDPR right-to-erasure** — employee deletion vs. payroll/audit retention; propose soft-delete + anonymization after N years.
5. **Self-service workflow customization** — how much should a tenant HR_ADMIN be able to change vs. locked?

---

## 13. References

- Existing architecture: [docs/architecture.md](architecture.md)
- Workflow engine: [docs/architecture-workflow-engine.md](architecture-workflow-engine.md)
- Workflow service code: [workflow-service/](../workflow-service/)
- Platform service (user/role source): [platform-service/](../platform-service/)
