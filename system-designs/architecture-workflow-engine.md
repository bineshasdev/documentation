# HashiFlow — Workflow Engine Architecture

> **Status**: Design Document
> **Date**: 2026-04-03
> **Service**: `workflow-service`
> **Stack**: Java 17 / Spring Boot 3.5 / Temporal / PostgreSQL
> **Position**: Core Platform Layer — central orchestration engine

---

## Table of Contents

1. [Architecture Overview](#1-architecture-overview)
2. [Service Boundaries & Integration](#2-service-boundaries--integration)
3. [Temporal Integration Design](#3-temporal-integration-design)
4. [Database Schema](#4-database-schema)
5. [Workflow Builder & Definitions](#5-workflow-builder--definitions)
6. [Form Builder](#6-form-builder)
7. [Trigger System](#7-trigger-system)
8. [Task Management](#8-task-management)
9. [Domain Module Plugin Architecture](#9-domain-module-plugin-architecture)
10. [Notification Integration](#10-notification-integration)
11. [AI Layer](#11-ai-layer)
12. [Multi-Tenancy & Scalability](#12-multi-tenancy--scalability)
13. [API Design](#13-api-design)
14. [Infrastructure](#14-infrastructure)
15. [Migration & Rollout Strategy](#15-migration--rollout-strategy)

---

## 1. Architecture Overview

The Workflow Engine is the **central orchestration layer** of the HashiFlow platform. It sits between the Core Platform (IAM, Tenants, Notifications) and the Domain Modules (HRM, CRM, OKR, etc.), providing:

- **Visual workflow builder** — drag-and-drop DAG designer
- **Durable execution** — powered by Temporal for fault-tolerant orchestration
- **Form builder** — dynamic metadata-driven forms for human tasks
- **Task management** — human tasks with assignment, SLA, escalation
- **Event-driven triggers** — Kafka events, schedules, webhooks, manual start
- **Plugin architecture** — domain modules register actions, entities, and events
- **AI-native automation** — LLM nodes, intelligent routing, copilot-assisted design, document intelligence
- **Multi-tenant isolation** — row-level tenant scoping on all data

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                           Platform UI (Next.js)                              │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐  ┌───────────────┐  │
│  │  Workflow     │  │  Form        │  │  Task Inbox  │  │  AI Copilot   │  │
│  │  Builder      │  │  Builder     │  │  Dashboard   │  │  (Sidebar)    │  │
│  └──────┬───────┘  └──────┬───────┘  └──────┬───────┘  └──────┬────────┘  │
└─────────┼──────────────────┼────────────────┼──────────────────┼───────────┘
          │                  │                │                  │
          ▼                  ▼                ▼                  ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                       API Gateway (Spring Cloud)                             │
│            /workflow/** → workflow-service:8084                               │
│            /ai/**       → ai-service:8085                                    │
└─────────────────────────────┬───────────────────────────────────────────────┘
                              │
     ┌────────────────────────┼──────────────────────────────┐
     ▼                        ▼                              ▼
┌──────────────────┐ ┌──────────────────┐  ┌────────────────────────────────┐
│ workflow-service  │ │ Temporal Server  │  │      Temporal Workers          │
│ (Spring Boot)    │ │ (Cluster)        │  │      (JVM processes)           │
│                  │ │                  │  │                                │
│ • REST API       │ │ • Workflow State  │  │ • Activity Impls               │
│ • Definitions    │ │ • Task Queues    │  │ • Domain Actions               │
│ • Form Engine    │ │ • Timers/Crons   │  │ • HTTP Calls                   │
│ • Task Manager   │ │ • Event History  │  │ • Notifications                │
│ • Trigger Router │ │ • Visibility     │  │ • Form Resolution              │
│ • AI Orchestrator│ │                  │  │ • AI Activities ◄──────────┐   │
└────────┬─────────┘ └────────┬─────────┘  └──────────┬────────────────┼───┘
         │                    │                       │                │
         ▼                   ▼                       ▼                ▼
┌──────────────────┐ ┌──────────────────┐  ┌──────────────┐ ┌──────────────┐
│  PostgreSQL      │ │  PostgreSQL      │  │  Kafka        │ │  ai-service  │
│  (workflow DB)   │ │  (Temporal DB)   │  │  wf.events    │ │ (Python/Java)│
└──────────────────┘ └──────────────────┘  │  *.domain.*   │ │              │
                                           └──────────────┘ │ • LLM Gateway│
                                                            │ • Embeddings │
                                                            │ • Vector DB  │
                                                            │ • Model Reg. │
                                                            └──────┬───────┘
                                                                   │
                                                        ┌──────────┼──────────┐
                                                        ▼          ▼          ▼
                                                   ┌────────┐ ┌────────┐ ┌────────┐
                                                   │Claude  │ │OpenAI  │ │Custom  │
                                                   │API     │ │API     │ │Models  │
                                                   └────────┘ └────────┘ └────────┘
```

### Why Temporal?

| Concern | Without Temporal | With Temporal |
|---------|-----------------|---------------|
| State management | Custom state machine in DB, polling loops | Built-in durable state, event sourcing |
| Retries & timeouts | Manual retry logic per activity | Declarative retry policies per activity |
| Long-running workflows | Cron jobs, timers in app code | Native timer/sleep, survives restarts |
| Human tasks | Custom task table + polling | Signal-based task completion, built-in timeouts |
| Versioning | Hard migration of in-flight instances | Workflow versioning with `getVersion()` |
| Visibility | Custom query APIs | Temporal Web UI + visibility queries |
| Scalability | Shard-per-tenant complexity | Temporal handles partitioning, multi-queue |

---

## 2. Service Boundaries & Integration

### Service Map

```
                    ┌───────────────────────┐
                    │   platform-service    │
                    │   (Tenants, Users,    │
                    │    Plans, Features)   │
                    └───────────┬───────────┘
                                │ Kafka: platform.*
                                ▼
┌───────────────┐    ┌─────────────────────┐    ┌────────────────────┐
│ notification- │◄───│  workflow-service    │───►│  Domain Modules    │
│ service       │    │                     │    │  (HRM, CRM, etc.)  │
│ (Email, SMS,  │    │ • Definitions API   │    │                    │
│  Push, InApp) │    │ • Form Engine       │    │  Register:         │
└───────────────┘    │ • Task Management   │    │  • Actions         │
                     │ • Trigger Router    │    │  • Events          │
                     │ • Temporal Client   │    │  • Entities         │
                     │ • AI Orchestrator   │    └────────────────────┘
                     └────────┬────────────┘
                              │ REST (internal)
                              ▼
                     ┌─────────────────────┐
                     │    ai-service        │
                     │                     │
                     │ • LLM Gateway       │
                     │ • Prompt Engine     │
                     │ • RAG Pipeline      │
                     │ • Copilot APIs      │
                     │ • Cost & Guardrails │
                     └────────┬────────────┘
                              │
                    ┌─────────┼──────────┐
                    ▼         ▼          ▼
              ┌─────────┐ ┌────────┐ ┌────────┐
              │ Claude  │ │ OpenAI │ │Bedrock │
              │ API     │ │ API    │ │        │
              └─────────┘ └────────┘ └────────┘
```

### Communication Patterns

| From → To | Protocol | Purpose |
|-----------|----------|---------|
| Gateway → workflow-service | REST/HTTP | All workflow APIs |
| Gateway → ai-service | REST/HTTP | Copilot, prompt management, RAG |
| workflow-service → Temporal | gRPC | Start/signal/query workflows |
| Temporal Workers → workflow-service | REST (internal) | Resolve forms, tasks, definitions |
| Temporal Workers → ai-service | REST (internal) | Execute AI_TASK / AI_DECISION / AI_EXTRACT |
| Temporal Workers → domain modules | REST / Kafka | Execute domain actions |
| Temporal Workers → notification-service | Kafka | Send notifications |
| platform-service → workflow-service | Kafka | Trigger workflows on platform events |
| Domain modules → workflow-service | Kafka | Trigger workflows on domain events |
| workflow-service → platform-service | REST | Validate tenant, user, permissions |
| ai-service → LLM providers | HTTPS | Claude API, OpenAI API, AWS Bedrock |
| ai-service → pgvector/Qdrant | SQL / HTTP | Vector similarity search for RAG |

### Kafka Topics

```yaml
# Workflow-owned topics
workflow.definition.events     # Definition published/updated/archived
workflow.instance.events       # Instance started/completed/failed/cancelled
workflow.task.events           # Task created/assigned/completed/escalated

# Consumed topics (triggers)
platform.tenant.events         # Tenant created → onboarding workflow
platform.user.events           # User created → welcome workflow
platform.notification.events   # (existing)
*.domain.events                # Domain-specific (hrm.employee.created, crm.deal.closed)
```

---

## 3. Temporal Integration Design

### Architecture Layers

```
┌──────────────────────────────────────────────────────────┐
│                   workflow-service (API)                   │
│                                                           │
│  DefinitionService  FormService  TaskService  TriggerSvc  │
│         │                │            │            │       │
│         └────────────────┼────────────┼────────────┘       │
│                          ▼                                 │
│               ┌──────────────────────┐                     │
│               │  WorkflowOrchestrator │  ◄── translates    │
│               │  (Temporal Client)    │      definitions   │
│               └──────────┬───────────┘      to Temporal    │
└──────────────────────────┼─────────────────────────────────┘
                           │ gRPC
                           ▼
┌──────────────────────────────────────────────────────────┐
│                    Temporal Server                         │
│  ┌────────────┐  ┌────────────┐  ┌─────────────────┐    │
│  │ Frontend   │  │ History    │  │ Matching         │    │
│  │ Service    │  │ Service    │  │ Service          │    │
│  └────────────┘  └────────────┘  └─────────────────┘    │
└──────────────────────────────────────────────────────────┘
                           │
                           ▼
┌──────────────────────────────────────────────────────────┐
│              Temporal Workers (JVM)                        │
│                                                           │
│  ┌────────────────────────────────────────────────┐      │
│  │ DynamicWorkflowImpl                             │      │
│  │  • Reads definition graph from DB               │      │
│  │  • Executes nodes via activity dispatch         │      │
│  │  • Handles branching (exclusive/parallel GW)    │      │
│  │  • Waits for signals (human tasks, events)      │      │
│  └────────────────────────────────────────────────┘      │
│                                                           │
│  Activities:                                              │
│  ┌──────────────┐ ┌──────────────┐ ┌──────────────────┐ │
│  │ UserTask     │ │ ServiceTask  │ │ NotificationTask │ │
│  │ Activity     │ │ Activity     │ │ Activity         │ │
│  ├──────────────┤ ├──────────────┤ ├──────────────────┤ │
│  │ Creates task │ │ HTTP call    │ │ Publishes to     │ │
│  │ record, waits│ │ Script exec  │ │ notification     │ │
│  │ for signal   │ │ Domain action│ │ Kafka topic      │ │
│  └──────────────┘ └──────────────┘ └──────────────────┘ │
│  ┌──────────────┐ ┌──────────────┐ ┌──────────────────┐ │
│  │ Decision     │ │ SubWorkflow  │ │ DomainAction     │ │
│  │ Activity     │ │ Activity     │ │ Activity         │ │
│  ├──────────────┤ ├──────────────┤ ├──────────────────┤ │
│  │ Evaluates    │ │ Starts child │ │ Calls registered │ │
│  │ expressions  │ │ workflow     │ │ domain plugin    │ │
│  └──────────────┘ └──────────────┘ └──────────────────┘ │
│  ┌──────────────┐ ┌──────────────┐ ┌──────────────────┐ │
│  │ AI Task      │ │ AI Decision  │ │ AI Extract       │ │
│  │ Activity     │ │ Activity     │ │ Activity         │ │
│  ├──────────────┤ ├──────────────┤ ├──────────────────┤ │
│  │ LLM call via │ │ LLM classifi-│ │ Structured data  │ │
│  │ ai-service,  │ │ cation/route │ │ extraction from  │ │
│  │ structured IO│ │ with confid. │ │ docs/text via LLM│ │
│  └──────────────┘ └──────────────┘ └──────────────────┘ │
└──────────────────────────────────────────────────────────┘
```

### Dynamic Workflow Pattern

Rather than generating Java code per workflow definition, we use a **single Dynamic Workflow implementation** that interprets the definition graph at runtime:

```java
@WorkflowInterface
public interface DynamicWorkflow {

    @WorkflowMethod
    WorkflowResult execute(WorkflowInput input);

    @SignalMethod
    void completeTask(TaskCompletionSignal signal);

    @SignalMethod
    void receiveEvent(ExternalEventSignal signal);

    @SignalMethod
    void cancel(CancellationSignal signal);

    @QueryMethod
    WorkflowState getState();
}
```

**DynamicWorkflowImpl** pseudocode:

```
1. Load definition graph (nodes + edges) from DB via activity
2. Initialize workflow variables from trigger payload
3. Start at START node, resolve outgoing edges
4. For each node, dispatch based on node type:
   - USER_TASK    → create task record, Workflow.await(signal)
   - SERVICE_TASK → execute activity (HTTP/script/domain-action)
   - APPROVAL     → create approval task(s), await signal(s)
   - DECISION     → evaluate condition expressions, pick branch
   - PARALLEL_GW  → fork into parallel branches, join on completion
   - TIMER        → Workflow.sleep(duration) or Workflow.awaitUntil(date)
   - NOTIFICATION  → fire notification activity (Kafka → notification-service)
   - SUB_WORKFLOW  → Workflow.newChildWorkflowStub().execute()
   - SCRIPT       → evaluate expression, update variables
   - AI_TASK      → call LLM via ai-service, store structured output in variables
   - AI_DECISION  → call LLM to classify, pick branch based on output + confidence
   - AI_EXTRACT   → call LLM with extraction schema, parse structured data from doc/text
   - END          → return result
5. On each step: update instance variables, record audit
6. On failure: retry per activity policy, then escalate/fail
```

### Task Queues (Temporal)

```
workflow-task-queue          # Main queue for DynamicWorkflow
workflow-activity-queue      # General activities
ai-activity-queue            # AI activities (LLM calls — isolated for rate-limit/scaling)
domain-hrm-activity-queue    # HRM-specific domain activities
domain-crm-activity-queue    # CRM-specific domain activities
...
```

Each domain module runs its own worker process listening on its activity queue — enabling independent scaling and deployment.

---

## 4. Database Schema

### 4.1 ER Diagram (Simplified)

```
┌─────────────────────────┐       ┌──────────────────────────┐
│   workflow_definitions   │──1:N─▶│   workflow_versions      │
│   (tenant_id, code,     │       │   (definition_id, ver,   │
│    name, category)       │       │    graph JSON, status)   │
└────────────┬────────────┘       └──────────┬───────────────┘
             │                               │
             │ 1:N                           │ 1:N
             ▼                               ▼
┌─────────────────────────┐       ┌──────────────────────────┐
│   workflow_triggers      │       │   workflow_nodes         │
│   (type, config,         │       │   (version_id, type,    │
│    event_pattern)        │       │    config JSON)          │
└──────────────────────────┘       └──────────┬───────────────┘
                                              │ 1:N
                                              ▼
                                   ┌──────────────────────────┐
                                   │   workflow_edges          │
                                   │   (source_node_id,       │
                                   │    target_node_id,       │
                                   │    condition)             │
                                   └──────────────────────────┘

┌─────────────────────────┐       ┌──────────────────────────┐
│   workflow_instances     │──1:N─▶│   workflow_tasks         │
│   (tenant_id, def_id,   │       │   (instance_id, node_id, │
│    temporal_run_id,      │       │    assignee, status,     │
│    status, variables)    │       │    form_id, SLA)         │
└──────────────────────────┘       └──────────────────────────┘

┌─────────────────────────┐       ┌──────────────────────────┐
│   form_definitions       │──1:N─▶│   form_fields            │
│   (tenant_id, code,     │       │   (definition_id, type,  │
│    name, version)        │       │    label, validation)    │
└──────────────────────────┘       └──────────────────────────┘

┌─────────────────────────┐
│   domain_action_registry │
│   (module, action_code,  │
│    input_schema,         │
│    endpoint)             │
└──────────────────────────┘
```

### 4.2 Complete DDL

```sql
-- ============================================================================
-- ENUMS
-- ============================================================================

CREATE TYPE workflow_status AS ENUM (
    'DRAFT', 'PUBLISHED', 'ARCHIVED', 'DEPRECATED'
);

CREATE TYPE workflow_category AS ENUM (
    'APPROVAL', 'ONBOARDING', 'OFFBOARDING', 'PROCUREMENT',
    'DOCUMENT', 'SUPPORT', 'CUSTOM'
);

CREATE TYPE node_type AS ENUM (
    'START', 'END',
    'USER_TASK', 'SERVICE_TASK', 'APPROVAL',
    'DECISION', 'PARALLEL_GATEWAY',
    'TIMER', 'EVENT_WAIT',
    'NOTIFICATION', 'SUB_WORKFLOW',
    'SCRIPT', 'DOMAIN_ACTION',
    'AI_TASK', 'AI_DECISION', 'AI_EXTRACT'
);

CREATE TYPE trigger_type AS ENUM (
    'MANUAL', 'EVENT', 'SCHEDULE', 'WEBHOOK', 'FORM_SUBMISSION'
);

CREATE TYPE instance_status AS ENUM (
    'RUNNING', 'COMPLETED', 'FAILED', 'CANCELLED', 'TIMED_OUT', 'PAUSED'
);

CREATE TYPE task_status AS ENUM (
    'PENDING', 'ASSIGNED', 'IN_PROGRESS', 'COMPLETED',
    'REJECTED', 'ESCALATED', 'CANCELLED', 'TIMED_OUT'
);

CREATE TYPE task_priority AS ENUM (
    'LOW', 'MEDIUM', 'HIGH', 'URGENT'
);

CREATE TYPE assignment_type AS ENUM (
    'USER', 'ROLE', 'GROUP', 'EXPRESSION'
);

CREATE TYPE field_type AS ENUM (
    'TEXT', 'TEXTAREA', 'NUMBER', 'DECIMAL', 'DATE', 'DATETIME',
    'SELECT', 'MULTI_SELECT', 'RADIO', 'CHECKBOX', 'TOGGLE',
    'FILE_UPLOAD', 'SIGNATURE', 'RICH_TEXT',
    'EMAIL', 'PHONE', 'URL',
    'USER_PICKER', 'ENTITY_PICKER',
    'SECTION_BREAK', 'INFO_TEXT'
);

CREATE TYPE approval_strategy AS ENUM (
    'ANY',           -- first approver decides
    'ALL',           -- all must approve
    'MAJORITY',      -- >50% must approve
    'SEQUENTIAL'     -- ordered chain of approvers
);

-- ============================================================================
-- WORKFLOW DEFINITIONS (Design Time)
-- ============================================================================

-- The workflow blueprint — tenant-scoped, versioned
CREATE TABLE workflow_definitions (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id       UUID        NOT NULL,       -- FK to platform tenants
    code            VARCHAR(100) NOT NULL,       -- e.g. "leave-approval"
    name            VARCHAR(255) NOT NULL,
    description     TEXT,
    category        workflow_category NOT NULL DEFAULT 'CUSTOM',
    icon            VARCHAR(50),                 -- lucide icon name
    color           VARCHAR(7),                  -- hex color for UI
    is_system       BOOLEAN     NOT NULL DEFAULT FALSE,  -- platform-provided
    tags            TEXT[],                       -- searchable tags
    created_by      UUID,                        -- user who created
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),

    CONSTRAINT uq_wf_def_tenant_code UNIQUE (tenant_id, code)
);

CREATE INDEX idx_wf_def_tenant    ON workflow_definitions (tenant_id);
CREATE INDEX idx_wf_def_category  ON workflow_definitions (tenant_id, category);
CREATE INDEX idx_wf_def_tags      ON workflow_definitions USING GIN (tags);

-- Immutable snapshot of a definition version
CREATE TABLE workflow_versions (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    definition_id   UUID        NOT NULL REFERENCES workflow_definitions(id) ON DELETE CASCADE,
    version         INT         NOT NULL DEFAULT 1,
    status          workflow_status NOT NULL DEFAULT 'DRAFT',
    description     TEXT,                        -- version changelog
    graph           JSONB       NOT NULL,        -- full serialized graph (nodes + edges + metadata)
    variables_schema JSONB,                      -- JSON Schema for workflow variables
    published_at    TIMESTAMPTZ,
    published_by    UUID,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),

    CONSTRAINT uq_wf_ver_def_ver UNIQUE (definition_id, version)
);

CREATE INDEX idx_wf_ver_def     ON workflow_versions (definition_id);
CREATE INDEX idx_wf_ver_status  ON workflow_versions (definition_id, status);

-- Individual nodes within a version (denormalized from graph JSON for querying)
CREATE TABLE workflow_nodes (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    version_id      UUID        NOT NULL REFERENCES workflow_versions(id) ON DELETE CASCADE,
    node_key        VARCHAR(100) NOT NULL,       -- unique within version (e.g. "approve-manager")
    type            node_type   NOT NULL,
    label           VARCHAR(255) NOT NULL,
    description     TEXT,
    config          JSONB       NOT NULL DEFAULT '{}',
    -- config varies by type:
    --   USER_TASK:     { formId, assignmentType, assignTo, sla, escalation }
    --   SERVICE_TASK:  { actionCode, inputMapping, outputMapping, retryPolicy }
    --   APPROVAL:      { strategy, approvers[], formId, sla }
    --   DECISION:      { expression, engine: "juel"|"jsonlogic"|"spel" }
    --   TIMER:         { duration: "PT2H" | date: "{{dueDate}}" }
    --   NOTIFICATION:  { eventCode, channelOverride, variableMapping }
    --   SUB_WORKFLOW:  { workflowCode, version, inputMapping }
    --   SCRIPT:        { expression, outputVariable }
    --   DOMAIN_ACTION: { module, actionCode, inputMapping, outputMapping }
    --   AI_TASK:       { prompt, model, inputMapping, outputMapping, temperature, maxTokens }
    --   AI_DECISION:   { prompt, model, options[], outputVariable, confidence_threshold }
    --   AI_EXTRACT:    { extractionSchema, sourceVariable, model, outputMapping }
    position_x      INT DEFAULT 0,               -- canvas X position
    position_y      INT DEFAULT 0,               -- canvas Y position
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),

    CONSTRAINT uq_wf_node_ver_key UNIQUE (version_id, node_key)
);

CREATE INDEX idx_wf_node_ver  ON workflow_nodes (version_id);
CREATE INDEX idx_wf_node_type ON workflow_nodes (version_id, type);

-- Directed edges between nodes
CREATE TABLE workflow_edges (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    version_id      UUID        NOT NULL REFERENCES workflow_versions(id) ON DELETE CASCADE,
    source_node_id  UUID        NOT NULL REFERENCES workflow_nodes(id) ON DELETE CASCADE,
    target_node_id  UUID        NOT NULL REFERENCES workflow_nodes(id) ON DELETE CASCADE,
    label           VARCHAR(255),                -- e.g. "Yes", "No", "Else"
    condition       JSONB,                       -- { expression, engine } — null = default/unconditional
    sort_order      INT DEFAULT 0,               -- evaluation order for decisions

    CONSTRAINT uq_wf_edge UNIQUE (version_id, source_node_id, target_node_id)
);

CREATE INDEX idx_wf_edge_ver    ON workflow_edges (version_id);
CREATE INDEX idx_wf_edge_source ON workflow_edges (source_node_id);
CREATE INDEX idx_wf_edge_target ON workflow_edges (target_node_id);


-- ============================================================================
-- TRIGGERS (What starts a workflow)
-- ============================================================================

CREATE TABLE workflow_triggers (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    definition_id   UUID        NOT NULL REFERENCES workflow_definitions(id) ON DELETE CASCADE,
    version_id      UUID        REFERENCES workflow_versions(id),  -- null = latest published
    type            trigger_type NOT NULL,
    name            VARCHAR(255) NOT NULL,
    is_active       BOOLEAN     NOT NULL DEFAULT TRUE,
    config          JSONB       NOT NULL DEFAULT '{}',
    -- config by type:
    --   MANUAL:          { allowedRoles: ["TENANTADMIN"], formId?: UUID }
    --   EVENT:           { topic, eventType, filter: { field: "value" }, variableMapping }
    --   SCHEDULE:        { cron: "0 9 * * MON", timezone: "UTC", payload }
    --   WEBHOOK:         { secretHash, allowedIps, variableMapping }
    --   FORM_SUBMISSION: { formId, variableMapping }
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_wf_trigger_def     ON workflow_triggers (definition_id);
CREATE INDEX idx_wf_trigger_type    ON workflow_triggers (type, is_active);

-- Webhook secrets (separate for security)
CREATE TABLE workflow_webhooks (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    trigger_id      UUID        NOT NULL REFERENCES workflow_triggers(id) ON DELETE CASCADE,
    tenant_id       UUID        NOT NULL,
    token           VARCHAR(64) NOT NULL UNIQUE,  -- URL-safe token
    secret_hash     VARCHAR(255),                  -- HMAC secret (hashed)
    is_active       BOOLEAN     NOT NULL DEFAULT TRUE,
    last_invoked_at TIMESTAMPTZ,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_wf_webhook_token ON workflow_webhooks (token);


-- ============================================================================
-- FORM BUILDER (Design Time)
-- ============================================================================

CREATE TABLE form_definitions (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id       UUID        NOT NULL,
    code            VARCHAR(100) NOT NULL,
    name            VARCHAR(255) NOT NULL,
    description     TEXT,
    version         INT         NOT NULL DEFAULT 1,
    is_system       BOOLEAN     NOT NULL DEFAULT FALSE,
    is_reusable     BOOLEAN     NOT NULL DEFAULT TRUE,  -- can be used across workflows
    layout          JSONB,                              -- grid/section layout metadata
    settings        JSONB       DEFAULT '{}',           -- { submitLabel, showReset, confirmOnSubmit }
    created_by      UUID,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),

    CONSTRAINT uq_form_def_tenant_code_ver UNIQUE (tenant_id, code, version)
);

CREATE INDEX idx_form_def_tenant ON form_definitions (tenant_id);

CREATE TABLE form_fields (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    form_id         UUID        NOT NULL REFERENCES form_definitions(id) ON DELETE CASCADE,
    field_key       VARCHAR(100) NOT NULL,           -- maps to variable name
    type            field_type  NOT NULL,
    label           VARCHAR(255) NOT NULL,
    placeholder     VARCHAR(255),
    help_text       TEXT,
    default_value   JSONB,                           -- type-appropriate default
    is_required     BOOLEAN     NOT NULL DEFAULT FALSE,
    is_readonly     BOOLEAN     NOT NULL DEFAULT FALSE,
    is_hidden       BOOLEAN     NOT NULL DEFAULT FALSE,
    validation      JSONB       DEFAULT '{}',
    -- validation: { min, max, minLength, maxLength, pattern, customRule }
    options         JSONB,
    -- options (for SELECT/RADIO/CHECKBOX): [{ label, value, color? }]
    -- options (for ENTITY_PICKER):        { entityType, module, displayField, filterExpr }
    -- options (for USER_PICKER):          { roleFilter, scope: "tenant"|"team" }
    conditional     JSONB,
    -- conditional: { showWhen: { field: "status", operator: "eq", value: "approved" } }
    section         VARCHAR(100),                    -- group fields into sections
    sort_order      INT         NOT NULL DEFAULT 0,
    grid_col_span   INT         DEFAULT 12,          -- 1-12 grid columns
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),

    CONSTRAINT uq_form_field_key UNIQUE (form_id, field_key)
);

CREATE INDEX idx_form_field_form ON form_fields (form_id);

-- Submitted form data (runtime)
CREATE TABLE form_submissions (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id       UUID        NOT NULL,
    form_id         UUID        NOT NULL REFERENCES form_definitions(id),
    instance_id     UUID        REFERENCES workflow_instances(id),   -- nullable: standalone forms
    task_id         UUID        REFERENCES workflow_tasks(id),       -- nullable
    submitted_by    UUID        NOT NULL,
    data            JSONB       NOT NULL,           -- { fieldKey: value, ... }
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_form_sub_tenant   ON form_submissions (tenant_id);
CREATE INDEX idx_form_sub_instance ON form_submissions (instance_id);
CREATE INDEX idx_form_sub_task     ON form_submissions (task_id);


-- ============================================================================
-- WORKFLOW INSTANCES (Runtime)
-- ============================================================================

CREATE TABLE workflow_instances (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id       UUID        NOT NULL,
    definition_id   UUID        NOT NULL REFERENCES workflow_definitions(id),
    version_id      UUID        NOT NULL REFERENCES workflow_versions(id),
    status          instance_status NOT NULL DEFAULT 'RUNNING',

    -- Temporal correlation
    temporal_workflow_id  VARCHAR(255) NOT NULL UNIQUE,
    temporal_run_id       VARCHAR(255),
    temporal_task_queue   VARCHAR(255),

    -- Context
    trigger_type    trigger_type,
    trigger_id      UUID,                        -- which trigger started it
    started_by      UUID,                        -- user who started (null for event/schedule)
    variables       JSONB       NOT NULL DEFAULT '{}',  -- current workflow variables
    parent_instance_id UUID    REFERENCES workflow_instances(id),  -- sub-workflow parent

    -- Tracking
    current_nodes   TEXT[],                      -- active node keys (for parallel exec)
    error_message   TEXT,
    started_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at    TIMESTAMPTZ,
    due_at          TIMESTAMPTZ,                 -- overall workflow SLA
    cancelled_by    UUID,
    cancelled_at    TIMESTAMPTZ,

    -- Business context (for cross-module correlation)
    entity_type     VARCHAR(100),                -- e.g. "hrm.employee", "crm.deal"
    entity_id       VARCHAR(255),                -- ID of the related business entity
    correlation_key VARCHAR(255),                -- for idempotency / correlation

    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_wf_inst_tenant         ON workflow_instances (tenant_id);
CREATE INDEX idx_wf_inst_def            ON workflow_instances (definition_id);
CREATE INDEX idx_wf_inst_status         ON workflow_instances (tenant_id, status);
CREATE INDEX idx_wf_inst_temporal       ON workflow_instances (temporal_workflow_id);
CREATE INDEX idx_wf_inst_entity         ON workflow_instances (tenant_id, entity_type, entity_id);
CREATE INDEX idx_wf_inst_correlation    ON workflow_instances (correlation_key);
CREATE INDEX idx_wf_inst_parent         ON workflow_instances (parent_instance_id);

-- Audit log of node executions within an instance
CREATE TABLE workflow_node_executions (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    instance_id     UUID        NOT NULL REFERENCES workflow_instances(id) ON DELETE CASCADE,
    node_id         UUID        NOT NULL REFERENCES workflow_nodes(id),
    node_key        VARCHAR(100) NOT NULL,
    status          VARCHAR(20) NOT NULL DEFAULT 'ENTERED',
    -- ENTERED, EXECUTING, COMPLETED, FAILED, SKIPPED, WAITING
    input           JSONB,
    output          JSONB,
    error           TEXT,
    entered_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at    TIMESTAMPTZ,
    duration_ms     BIGINT
);

CREATE INDEX idx_wf_node_exec_inst ON workflow_node_executions (instance_id);
CREATE INDEX idx_wf_node_exec_node ON workflow_node_executions (node_id);


-- ============================================================================
-- TASK MANAGEMENT (Human Tasks & Approvals)
-- ============================================================================

CREATE TABLE workflow_tasks (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id       UUID        NOT NULL,
    instance_id     UUID        NOT NULL REFERENCES workflow_instances(id) ON DELETE CASCADE,
    node_id         UUID        NOT NULL REFERENCES workflow_nodes(id),
    node_key        VARCHAR(100) NOT NULL,

    -- Task metadata
    title           VARCHAR(255) NOT NULL,
    description     TEXT,
    task_type       VARCHAR(20) NOT NULL DEFAULT 'USER_TASK',
    -- USER_TASK, APPROVAL
    priority        task_priority NOT NULL DEFAULT 'MEDIUM',
    status          task_status NOT NULL DEFAULT 'PENDING',

    -- Assignment
    assignment_type assignment_type NOT NULL DEFAULT 'USER',
    assigned_to     UUID,                        -- specific user
    assigned_role   VARCHAR(50),                 -- role-based (any user with role)
    assigned_group  VARCHAR(100),                -- group/team
    candidate_users UUID[],                      -- pool of users who can claim
    claimed_by      UUID,                        -- user who claimed from pool

    -- Form
    form_id         UUID        REFERENCES form_definitions(id),
    form_data       JSONB,                       -- pre-filled form data
    submission_data JSONB,                       -- completed form data

    -- Approval specifics
    approval_strategy approval_strategy,
    approval_result   VARCHAR(20),               -- APPROVED, REJECTED, null
    approval_comment  TEXT,

    -- SLA & escalation
    due_at          TIMESTAMPTZ,
    sla_warning_at  TIMESTAMPTZ,                 -- send reminder before due
    escalation_policy JSONB,
    -- { levels: [{ after: "PT4H", assignTo: "manager", notify: true }] }
    escalated_to    UUID,
    escalated_at    TIMESTAMPTZ,

    -- Tracking
    started_at      TIMESTAMPTZ,
    completed_at    TIMESTAMPTZ,
    completed_by    UUID,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_wf_task_tenant       ON workflow_tasks (tenant_id);
CREATE INDEX idx_wf_task_instance     ON workflow_tasks (instance_id);
CREATE INDEX idx_wf_task_assignee     ON workflow_tasks (tenant_id, assigned_to, status);
CREATE INDEX idx_wf_task_role         ON workflow_tasks (tenant_id, assigned_role, status);
CREATE INDEX idx_wf_task_status       ON workflow_tasks (tenant_id, status);
CREATE INDEX idx_wf_task_due          ON workflow_tasks (due_at) WHERE status IN ('PENDING', 'ASSIGNED', 'IN_PROGRESS');
CREATE INDEX idx_wf_task_candidates   ON workflow_tasks USING GIN (candidate_users);

-- Task comments / activity feed
CREATE TABLE workflow_task_comments (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    task_id         UUID        NOT NULL REFERENCES workflow_tasks(id) ON DELETE CASCADE,
    user_id         UUID        NOT NULL,
    content         TEXT        NOT NULL,
    is_system       BOOLEAN     NOT NULL DEFAULT FALSE,  -- system-generated
    attachments     JSONB,                               -- [{ fileId, name, url }]
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_wf_task_comment ON workflow_task_comments (task_id);

-- Multi-level approval tracking
CREATE TABLE workflow_approval_steps (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    task_id         UUID        NOT NULL REFERENCES workflow_tasks(id) ON DELETE CASCADE,
    step_order      INT         NOT NULL,
    approver_id     UUID        NOT NULL,
    status          VARCHAR(20) NOT NULL DEFAULT 'PENDING',
    -- PENDING, APPROVED, REJECTED
    comment         TEXT,
    decided_at      TIMESTAMPTZ,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),

    CONSTRAINT uq_approval_step UNIQUE (task_id, step_order, approver_id)
);

CREATE INDEX idx_wf_approval_task ON workflow_approval_steps (task_id);


-- ============================================================================
-- DOMAIN ACTION REGISTRY (Plugin System)
-- ============================================================================

CREATE TABLE domain_action_registry (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    module          VARCHAR(50) NOT NULL,         -- "hrm", "crm", "ecm"
    action_code     VARCHAR(100) NOT NULL,        -- "create-employee", "close-deal"
    name            VARCHAR(255) NOT NULL,
    description     TEXT,
    category        VARCHAR(50),                  -- "entity", "notification", "integration"
    icon            VARCHAR(50),
    input_schema    JSONB       NOT NULL,          -- JSON Schema for inputs
    output_schema   JSONB,                         -- JSON Schema for outputs
    endpoint        VARCHAR(255),                  -- REST endpoint or Kafka topic
    transport       VARCHAR(20) NOT NULL DEFAULT 'REST',  -- REST, KAFKA, GRPC
    is_active       BOOLEAN     NOT NULL DEFAULT TRUE,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),

    CONSTRAINT uq_domain_action UNIQUE (module, action_code)
);

CREATE INDEX idx_domain_action_module ON domain_action_registry (module);

-- Domain entity types (for entity pickers and workflow correlation)
CREATE TABLE domain_entity_registry (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    module          VARCHAR(50) NOT NULL,
    entity_code     VARCHAR(100) NOT NULL,        -- "employee", "deal", "ticket"
    name            VARCHAR(255) NOT NULL,
    description     TEXT,
    display_field   VARCHAR(100),                  -- field to show in picker (e.g. "name")
    search_fields   TEXT[],                        -- fields to search on
    api_endpoint    VARCHAR(255),                  -- REST endpoint for CRUD
    is_active       BOOLEAN     NOT NULL DEFAULT TRUE,

    CONSTRAINT uq_domain_entity UNIQUE (module, entity_code)
);

CREATE INDEX idx_domain_entity_module ON domain_entity_registry (module);

-- Domain event types (for event triggers)
CREATE TABLE domain_event_registry (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    module          VARCHAR(50) NOT NULL,
    event_code      VARCHAR(100) NOT NULL,        -- "employee.created", "deal.closed"
    name            VARCHAR(255) NOT NULL,
    description     TEXT,
    payload_schema  JSONB,                         -- JSON Schema of event payload
    kafka_topic     VARCHAR(255),
    is_active       BOOLEAN     NOT NULL DEFAULT TRUE,

    CONSTRAINT uq_domain_event UNIQUE (module, event_code)
);

CREATE INDEX idx_domain_event_module ON domain_event_registry (module);


-- ============================================================================
-- AI CONFIGURATION & EXECUTION LOG
-- ============================================================================

-- Tenant-scoped AI model configuration (which providers/models are available)
CREATE TABLE ai_model_config (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id       UUID        NOT NULL,
    provider        VARCHAR(50) NOT NULL,          -- "anthropic", "openai", "bedrock", "custom"
    model_id        VARCHAR(100) NOT NULL,         -- "claude-sonnet-4-5-20250514", "gpt-4o"
    display_name    VARCHAR(255) NOT NULL,
    is_default      BOOLEAN     NOT NULL DEFAULT FALSE,
    capabilities    TEXT[],                        -- ["text", "vision", "function_calling", "extraction"]
    max_tokens      INT         DEFAULT 4096,
    cost_per_1k_input  DECIMAL(10,6),              -- for usage tracking
    cost_per_1k_output DECIMAL(10,6),
    api_key_ref     VARCHAR(255),                  -- reference to secrets manager (never store raw keys)
    endpoint_url    VARCHAR(255),                  -- custom endpoint (for self-hosted / bedrock)
    is_active       BOOLEAN     NOT NULL DEFAULT TRUE,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),

    CONSTRAINT uq_ai_model_tenant UNIQUE (tenant_id, provider, model_id)
);

CREATE INDEX idx_ai_model_tenant ON ai_model_config (tenant_id);

-- Reusable AI prompt templates (used by AI_TASK / AI_DECISION nodes)
CREATE TABLE ai_prompt_templates (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id       UUID        NOT NULL,
    code            VARCHAR(100) NOT NULL,
    name            VARCHAR(255) NOT NULL,
    description     TEXT,
    category        VARCHAR(50),                   -- "classification", "extraction", "generation", "summarization"
    system_prompt   TEXT,                           -- system instruction
    user_prompt     TEXT        NOT NULL,           -- user prompt (supports {{variables}})
    output_schema   JSONB,                         -- expected structured output (JSON Schema)
    model_id        UUID        REFERENCES ai_model_config(id),  -- preferred model
    temperature     DECIMAL(3,2) DEFAULT 0.3,
    max_tokens      INT         DEFAULT 2048,
    is_system       BOOLEAN     NOT NULL DEFAULT FALSE,
    version         INT         NOT NULL DEFAULT 1,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),

    CONSTRAINT uq_ai_prompt_tenant_code UNIQUE (tenant_id, code, version)
);

CREATE INDEX idx_ai_prompt_tenant ON ai_prompt_templates (tenant_id);
CREATE INDEX idx_ai_prompt_cat    ON ai_prompt_templates (tenant_id, category);

-- AI execution log (every LLM call within a workflow — for audit, cost, debugging)
CREATE TABLE ai_execution_log (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id       UUID        NOT NULL,
    instance_id     UUID        REFERENCES workflow_instances(id),
    node_id         UUID        REFERENCES workflow_nodes(id),
    node_key        VARCHAR(100),
    prompt_template_id UUID     REFERENCES ai_prompt_templates(id),
    provider        VARCHAR(50) NOT NULL,
    model_id        VARCHAR(100) NOT NULL,
    input_tokens    INT,
    output_tokens   INT,
    cost_estimate   DECIMAL(10,6),
    latency_ms      INT,
    temperature     DECIMAL(3,2),
    system_prompt   TEXT,
    user_prompt     TEXT        NOT NULL,           -- rendered prompt (after variable substitution)
    response        TEXT,                           -- raw LLM response
    structured_output JSONB,                       -- parsed structured output
    status          VARCHAR(20) NOT NULL DEFAULT 'SUCCESS',
    -- SUCCESS, FAILED, TIMEOUT, RATE_LIMITED, CONTENT_FILTERED
    error           TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_ai_exec_tenant    ON ai_execution_log (tenant_id);
CREATE INDEX idx_ai_exec_instance  ON ai_execution_log (instance_id);
CREATE INDEX idx_ai_exec_cost      ON ai_execution_log (tenant_id, created_at);

-- AI knowledge base (per-tenant RAG store metadata — vectors stored in pgvector / Qdrant)
CREATE TABLE ai_knowledge_sources (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id       UUID        NOT NULL,
    name            VARCHAR(255) NOT NULL,
    description     TEXT,
    source_type     VARCHAR(50) NOT NULL,           -- "document", "url", "database", "api"
    config          JSONB       NOT NULL DEFAULT '{}',
    -- document:  { fileId, mimeType }
    -- url:       { urls[], crawlDepth }
    -- database:  { table, columns[], refreshInterval }
    chunk_count     INT         DEFAULT 0,
    last_synced_at  TIMESTAMPTZ,
    is_active       BOOLEAN     NOT NULL DEFAULT TRUE,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_ai_knowledge_tenant ON ai_knowledge_sources (tenant_id);


-- ============================================================================
-- WORKFLOW ANALYTICS (Materialized / Aggregated)
-- ============================================================================

CREATE TABLE workflow_instance_metrics (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id       UUID        NOT NULL,
    definition_id   UUID        NOT NULL,
    period_start    DATE        NOT NULL,
    period_type     VARCHAR(10) NOT NULL,          -- 'DAILY', 'WEEKLY', 'MONTHLY'
    total_started   INT         NOT NULL DEFAULT 0,
    total_completed INT         NOT NULL DEFAULT 0,
    total_failed    INT         NOT NULL DEFAULT 0,
    avg_duration_ms BIGINT,
    p95_duration_ms BIGINT,

    CONSTRAINT uq_wf_metrics UNIQUE (tenant_id, definition_id, period_start, period_type)
);

CREATE INDEX idx_wf_metrics_tenant ON workflow_instance_metrics (tenant_id, period_start);
```

---

## 5. Workflow Builder & Definitions

### Node Types Reference

| Type | Purpose | Config Schema |
|------|---------|---------------|
| `START` | Entry point (exactly one per definition) | `{}` |
| `END` | Terminal node (one or more) | `{ resultMapping }` |
| `USER_TASK` | Human task requiring form completion | `{ formId, assignmentType, assignTo, sla, escalation }` |
| `APPROVAL` | Approval gate (single or multi-level) | `{ strategy, approvers[], formId, sla }` |
| `SERVICE_TASK` | Automated HTTP/gRPC call | `{ url, method, headers, body, retryPolicy }` |
| `DOMAIN_ACTION` | Call a registered domain module action | `{ module, actionCode, inputMapping, outputMapping }` |
| `DECISION` | Exclusive gateway — evaluate conditions | `{ expression, engine }` |
| `PARALLEL_GATEWAY` | Fork (split) or join (merge) parallel branches | `{ mode: "FORK"\|"JOIN" }` |
| `TIMER` | Wait for duration or until date | `{ type: "DURATION"\|"DATE", value }` |
| `EVENT_WAIT` | Wait for an external signal/event | `{ eventType, filter, timeout }` |
| `NOTIFICATION` | Send notification via notification-service | `{ eventCode, channels, variableMapping }` |
| `SUB_WORKFLOW` | Start a child workflow | `{ workflowCode, version, inputMapping, waitForCompletion }` |
| `SCRIPT` | Evaluate expression, update variables | `{ expression, engine, outputVariable }` |
| `AI_TASK` | LLM-powered generation/transformation | `{ promptTemplateId, model, inputMapping, outputMapping, temperature }` |
| `AI_DECISION` | LLM classifies/routes to a branch | `{ promptTemplateId, model, options[], outputVariable, confidenceThreshold }` |
| `AI_EXTRACT` | Extract structured data from documents/text | `{ extractionSchema, sourceVariable, model, outputMapping }` |

### Expression Engines

The workflow engine supports multiple expression engines for conditions and scripts:

| Engine | Use Case | Example |
|--------|----------|---------|
| `jsonlogic` | Simple conditions (UI-friendly) | `{ ">": [{ "var": "amount" }, 10000] }` |
| `spel` | Complex logic (Spring EL) | `#amount > 10000 && #department == 'FINANCE'` |
| `juel` | Template expressions | `${employee.salary > threshold}` |

The workflow builder UI will use **JSONLogic** by default (easy to build a visual condition editor), with SpEL available as an advanced mode for power users.

### Graph JSON Structure (stored in `workflow_versions.graph`)

```json
{
  "nodes": [
    {
      "key": "start",
      "type": "START",
      "label": "Start",
      "position": { "x": 100, "y": 200 },
      "config": {}
    },
    {
      "key": "submit-request",
      "type": "USER_TASK",
      "label": "Submit Leave Request",
      "position": { "x": 300, "y": 200 },
      "config": {
        "formId": "leave-request-form",
        "assignmentType": "EXPRESSION",
        "assignTo": "${initiator}",
        "sla": "PT24H"
      }
    },
    {
      "key": "check-days",
      "type": "DECISION",
      "label": "Days > 3?",
      "position": { "x": 500, "y": 200 },
      "config": {
        "engine": "jsonlogic",
        "expression": { ">": [{ "var": "leaveDays" }, 3] }
      }
    },
    {
      "key": "manager-approval",
      "type": "APPROVAL",
      "label": "Manager Approval",
      "position": { "x": 700, "y": 100 },
      "config": {
        "strategy": "ANY",
        "approvers": [{ "type": "EXPRESSION", "value": "${reportingManager}" }],
        "formId": "approval-comment-form",
        "sla": "PT48H",
        "escalation": {
          "levels": [
            { "after": "PT24H", "notify": true },
            { "after": "PT48H", "assignTo": "ROLE:TENANTADMIN" }
          ]
        }
      }
    },
    {
      "key": "auto-approve",
      "type": "SCRIPT",
      "label": "Auto Approve",
      "position": { "x": 700, "y": 300 },
      "config": {
        "expression": "'APPROVED'",
        "outputVariable": "approvalResult"
      }
    },
    {
      "key": "notify-employee",
      "type": "NOTIFICATION",
      "label": "Notify Employee",
      "position": { "x": 900, "y": 200 },
      "config": {
        "eventCode": "leave.decision",
        "variableMapping": {
          "firstName": "${employee.firstName}",
          "result": "${approvalResult}"
        }
      }
    },
    {
      "key": "end",
      "type": "END",
      "label": "End",
      "position": { "x": 1100, "y": 200 },
      "config": {}
    }
  ],
  "edges": [
    { "source": "start", "target": "submit-request" },
    { "source": "submit-request", "target": "check-days" },
    { "source": "check-days", "target": "manager-approval", "label": "Yes", "condition": { "expression": true } },
    { "source": "check-days", "target": "auto-approve", "label": "No", "condition": { "expression": false } },
    { "source": "manager-approval", "target": "notify-employee" },
    { "source": "auto-approve", "target": "notify-employee" },
    { "source": "notify-employee", "target": "end" }
  ],
  "variables": {
    "leaveDays": { "type": "number", "description": "Number of leave days" },
    "leaveType": { "type": "string", "description": "Type of leave" },
    "approvalResult": { "type": "string", "description": "Approval outcome" }
  }
}
```

### Version Lifecycle

```
DRAFT ──publish──► PUBLISHED ──deprecate──► DEPRECATED
                       │                        │
                       └──archive──► ARCHIVED ◄──┘
```

- **DRAFT**: Editable in builder. Cannot be used by triggers.
- **PUBLISHED**: Immutable. Active triggers use the latest published version.
- **DEPRECATED**: Still runs existing instances, but no new instances started.
- **ARCHIVED**: Soft-deleted. Hidden from UI.

Only **one PUBLISHED version** per definition at a time. Publishing a new version auto-deprecates the previous.

---

## 6. Form Builder

### Form Field Configuration

Each field type supports specific validation and options:

```json
// TEXT field example
{
  "field_key": "employee_name",
  "type": "TEXT",
  "label": "Employee Name",
  "is_required": true,
  "validation": {
    "minLength": 2,
    "maxLength": 100,
    "pattern": "^[a-zA-Z\\s]+$"
  },
  "grid_col_span": 6
}

// ENTITY_PICKER field — references domain module entity
{
  "field_key": "department",
  "type": "ENTITY_PICKER",
  "label": "Department",
  "is_required": true,
  "options": {
    "module": "hrm",
    "entityType": "department",
    "displayField": "name",
    "filterExpr": "{ \"status\": \"ACTIVE\" }"
  },
  "grid_col_span": 6
}

// SELECT with conditional visibility
{
  "field_key": "leave_type",
  "type": "SELECT",
  "label": "Leave Type",
  "options": [
    { "label": "Annual", "value": "ANNUAL" },
    { "label": "Sick", "value": "SICK" },
    { "label": "Unpaid", "value": "UNPAID" },
    { "label": "Other", "value": "OTHER" }
  ]
}

// TEXTAREA that only shows when leave_type = OTHER
{
  "field_key": "other_reason",
  "type": "TEXTAREA",
  "label": "Please specify",
  "conditional": {
    "showWhen": { "field": "leave_type", "operator": "eq", "value": "OTHER" }
  }
}
```

### Form → Workflow Variable Binding

When a form is attached to a USER_TASK node, form field keys map to workflow variables:

```
form field_key: "leave_days"  →  workflow variable: "leaveDays"
```

The mapping is defined in the node config:

```json
{
  "formId": "leave-request-form",
  "variableMapping": {
    "leaveDays": "leave_days",
    "leaveType": "leave_type",
    "reason": "other_reason"
  }
}
```

---

## 7. Trigger System

### Trigger Types & Resolution

```
┌─────────────────────────────────────────────────────────────────┐
│                       Trigger Router                             │
│                                                                  │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐  ┌───────────────┐  │
│  │  Manual   │  │  Event   │  │ Schedule │  │  Webhook      │  │
│  │          │  │ (Kafka)  │  │ (Cron)   │  │  (HTTP)       │  │
│  │ REST API  │  │ Consumer │  │ Temporal │  │  REST API     │  │
│  │ call     │  │ match    │  │ Schedule │  │  token auth   │  │
│  └────┬─────┘  └────┬─────┘  └────┬─────┘  └──────┬────────┘  │
│       └──────────────┼───────────┼────────────────┘            │
│                      ▼                                          │
│         ┌────────────────────────────┐                          │
│         │   WorkflowOrchestrator     │                          │
│         │   .startWorkflow(input)    │                          │
│         └────────────┬───────────────┘                          │
│                      ▼                                          │
│         Temporal: StartWorkflowExecution                        │
└─────────────────────────────────────────────────────────────────┘
```

### Event Trigger Pattern Matching

Event triggers define a pattern that matches incoming Kafka events:

```json
{
  "type": "EVENT",
  "config": {
    "topic": "platform.user.events",
    "eventType": "USER_CREATED",
    "filter": {
      "data.role": "EMPLOYEE"
    },
    "variableMapping": {
      "employeeId": "data.userId",
      "employeeName": "data.firstName",
      "tenantId": "audience.tenantId"
    }
  }
}
```

The **Event Trigger Consumer** listens on all configured topics, matches events against active triggers, and starts workflow instances:

```java
@Service
public class EventTriggerConsumer {

    // On application startup, build a topic → triggers index
    // On each Kafka event:
    //   1. Match event against active triggers (eventType + filter)
    //   2. Extract variables via variableMapping
    //   3. Call WorkflowOrchestrator.startWorkflow() for each match
    //   4. Idempotency: correlation_key = "{triggerId}:{eventId}"
}
```

### Schedule Triggers via Temporal

Schedule triggers use **Temporal Schedules** (native cron support):

```java
ScheduleHandle schedule = client.newSchedule()
    .createSchedule(
        "tenant-{tenantId}-trigger-{triggerId}",
        Schedule.newBuilder()
            .setAction(ScheduleActionStartWorkflow.newBuilder()
                .setWorkflowType("DynamicWorkflow")
                .setInput(workflowInput)
                .setTaskQueue("workflow-task-queue")
                .build())
            .setSpec(ScheduleSpec.newBuilder()
                .addCronString("0 9 * * MON")
                .setTimezone("Asia/Kolkata")
                .build())
            .build()
    );
```

### Webhook Triggers

```
POST /workflow/api/v1/webhooks/{token}
Content-Type: application/json
X-Webhook-Signature: sha256=...

{ "invoiceNumber": "INV-001", "amount": 5000 }
```

1. Validate token → resolve trigger
2. Validate HMAC signature (if configured)
3. Map payload to workflow variables
4. Start workflow instance

---

## 8. Task Management

### Task Lifecycle

```
                        ┌──────────┐
              ┌────────►│ ASSIGNED │
              │         └────┬─────┘
              │              │ claim / start
              │              ▼
┌─────────┐   │   ┌──────────────────┐      ┌───────────┐
│ PENDING │───┤   │  IN_PROGRESS     │─────►│ COMPLETED │
└─────────┘   │   └────────┬─────────┘      └───────────┘
              │            │                 ┌───────────┐
              │            └────────────────►│ REJECTED  │
              │                              └───────────┘
              │   ┌──────────────────┐
              └──►│  ESCALATED       │
                  └──────────────────┘
                  ┌──────────────────┐
                  │  CANCELLED       │  (workflow cancelled)
                  └──────────────────┘
                  ┌──────────────────┐
                  │  TIMED_OUT       │  (SLA breached)
                  └──────────────────┘
```

### Assignment Strategies

| Strategy | How it works |
|----------|-------------|
| `USER` | Directly assigned to a specific user UUID |
| `ROLE` | Any user with the specified role can claim |
| `GROUP` | Any user in the specified group/team can claim |
| `EXPRESSION` | Resolved at runtime: `${initiator.managerId}`, `${department.head}` |

### SLA & Escalation

```json
{
  "sla": "PT48H",
  "sla_warning": "PT36H",
  "escalation": {
    "levels": [
      {
        "after": "PT24H",
        "action": "NOTIFY",
        "target": "${assignee}",
        "notificationEvent": "task.reminder"
      },
      {
        "after": "PT48H",
        "action": "REASSIGN",
        "target": "ROLE:TENANTADMIN",
        "notificationEvent": "task.escalated"
      },
      {
        "after": "PT72H",
        "action": "AUTO_COMPLETE",
        "outcome": "TIMED_OUT",
        "notificationEvent": "task.timed-out"
      }
    ]
  }
}
```

Escalation is handled by **Temporal timers** within the DynamicWorkflow:

```java
// In DynamicWorkflow, for each escalation level:
Duration escalateAfter = Duration.parse(level.getAfter());
CancellationScope escalationTimer = Workflow.newCancellationScope(() -> {
    Workflow.sleep(escalateAfter);
    activities.escalateTask(taskId, level);
});
escalationTimer.run();

// When task is completed, cancel remaining escalation timers
```

### Task Inbox API

Users see tasks assigned to them or claimable by their role:

```sql
-- My assigned tasks
SELECT * FROM workflow_tasks
WHERE tenant_id = :tenantId
  AND (assigned_to = :userId OR :userId = ANY(candidate_users)
       OR assigned_role IN (:userRoles))
  AND status IN ('PENDING', 'ASSIGNED', 'IN_PROGRESS')
ORDER BY
  CASE priority WHEN 'URGENT' THEN 1 WHEN 'HIGH' THEN 2
       WHEN 'MEDIUM' THEN 3 ELSE 4 END,
  due_at NULLS LAST,
  created_at;
```

### Multi-Level Approval Flow

For `APPROVAL` nodes with `strategy: SEQUENTIAL`:

```
Step 1: Team Lead      →  APPROVED  ✓
Step 2: Department Head →  APPROVED  ✓
Step 3: VP Finance      →  PENDING  ← current
```

Each step is tracked in `workflow_approval_steps`. The workflow waits for all steps to complete before proceeding.

---

## 9. Domain Module Plugin Architecture

### Registration Pattern

Each domain module (HRM, CRM, OKR, etc.) is a **separate microservice** that registers its capabilities with the workflow engine at startup:

```
┌─────────────────────────────────────────────────────────┐
│                  Domain Module (e.g. HRM)                │
│                                                          │
│  On Startup:                                             │
│    POST /workflow/api/v1/registry/actions                │
│    POST /workflow/api/v1/registry/entities               │
│    POST /workflow/api/v1/registry/events                 │
│                                                          │
│  Runtime:                                                │
│    Listens on: domain-hrm-activity-queue (Temporal)      │
│    Publishes:  hrm.employee.events (Kafka)               │
│    Exposes:    REST API for entity CRUD                   │
│                                                          │
│  ┌──────────────────────────────────────────────┐       │
│  │  Actions:                                     │       │
│  │    hrm.create-employee                        │       │
│  │    hrm.update-employee-status                 │       │
│  │    hrm.assign-department                      │       │
│  │    hrm.calculate-leave-balance                │       │
│  │                                               │       │
│  │  Entities:                                    │       │
│  │    hrm.employee     (name, email, dept)       │       │
│  │    hrm.department   (name, head)              │       │
│  │    hrm.leave-type   (name, days)              │       │
│  │                                               │       │
│  │  Events:                                      │       │
│  │    hrm.employee.created                       │       │
│  │    hrm.employee.onboarded                     │       │
│  │    hrm.leave.requested                        │       │
│  │    hrm.leave.approved                         │       │
│  └──────────────────────────────────────────────┘       │
└─────────────────────────────────────────────────────────┘
```

### Domain Action Execution Flow

When a `DOMAIN_ACTION` node executes:

```
DynamicWorkflow
  │
  ├─ node type = DOMAIN_ACTION
  │   config: { module: "hrm", actionCode: "create-employee", inputMapping: {...} }
  │
  ├─ 1. Resolve action from domain_action_registry
  ├─ 2. Map workflow variables → action input (via inputMapping)
  ├─ 3. Dispatch based on transport:
  │     ├─ REST:  POST {endpoint} with mapped input
  │     ├─ KAFKA: Publish to action topic
  │     └─ GRPC:  Call gRPC service
  ├─ 4. Map action output → workflow variables (via outputMapping)
  └─ 5. Continue to next node
```

### Example Domain Module Registrations

**HRM Module:**

```json
{
  "module": "hrm",
  "actions": [
    {
      "actionCode": "create-employee",
      "name": "Create Employee",
      "category": "entity",
      "inputSchema": {
        "type": "object",
        "required": ["firstName", "lastName", "email", "departmentId"],
        "properties": {
          "firstName": { "type": "string" },
          "lastName": { "type": "string" },
          "email": { "type": "string", "format": "email" },
          "departmentId": { "type": "string", "format": "uuid" },
          "designation": { "type": "string" },
          "joiningDate": { "type": "string", "format": "date" }
        }
      },
      "outputSchema": {
        "type": "object",
        "properties": {
          "employeeId": { "type": "string" },
          "employeeCode": { "type": "string" }
        }
      },
      "endpoint": "/hrm/api/v1/employees",
      "transport": "REST"
    }
  ],
  "entities": [
    {
      "entityCode": "employee",
      "name": "Employee",
      "displayField": "fullName",
      "searchFields": ["fullName", "email", "employeeCode"],
      "apiEndpoint": "/hrm/api/v1/employees"
    }
  ],
  "events": [
    {
      "eventCode": "hrm.employee.created",
      "name": "Employee Created",
      "payloadSchema": {
        "type": "object",
        "properties": {
          "employeeId": { "type": "string" },
          "tenantId": { "type": "string" },
          "departmentId": { "type": "string" }
        }
      },
      "kafkaTopic": "hrm.employee.events"
    }
  ]
}
```

**CRM Module:**

```json
{
  "module": "crm",
  "actions": [
    { "actionCode": "create-lead", "name": "Create Lead", "transport": "REST" },
    { "actionCode": "move-deal-stage", "name": "Move Deal Stage", "transport": "REST" },
    { "actionCode": "send-quote", "name": "Send Quote", "transport": "KAFKA" }
  ],
  "events": [
    { "eventCode": "crm.lead.created", "kafkaTopic": "crm.lead.events" },
    { "eventCode": "crm.deal.won", "kafkaTopic": "crm.deal.events" },
    { "eventCode": "crm.deal.lost", "kafkaTopic": "crm.deal.events" }
  ]
}
```

### Workflow Builder UI — Domain-Aware Palette

The workflow builder fetches the action/entity/event registries to build a dynamic node palette:

```
┌─ Node Palette ──────────────────────────────┐
│                                              │
│  ── Control Flow ──                          │
│    [Start] [End] [Decision] [Parallel]       │
│    [Timer] [Event Wait]                      │
│                                              │
│  ── Tasks ──                                 │
│    [User Task] [Approval]                    │
│                                              │
│  ── System ──                                │
│    [Service Task] [Script] [Notification]    │
│    [Sub-Workflow]                             │
│                                              │
│  ── HRM Module ──                            │
│    [Create Employee] [Update Status]         │
│    [Assign Department] [Calculate Leave]     │
│                                              │
│  ── CRM Module ──                            │
│    [Create Lead] [Move Deal Stage]           │
│    [Send Quote]                              │
│                                              │
│  ── Recruitment ──                           │
│    [Create Job] [Screen Candidate]           │
│    [Schedule Interview]                      │
│                                              │
└──────────────────────────────────────────────┘
```

---

## 10. Notification Integration

### How Workflow → Notification Works

Workflow uses the **existing notification-service** via Kafka:

```
NOTIFICATION node
  │
  ├─ config: { eventCode: "leave.approved", variableMapping: {...} }
  │
  ├─ NotificationActivity maps workflow variables → notification payload
  │
  ├─ Publishes to: platform.notification.events (Avro)
  │   {
  │     eventType: "LEAVE_APPROVED",
  │     audience: { tenantId, scope: "USER", userIds: [employeeId] },
  │     data: { firstName, leaveType, startDate, endDate }
  │   }
  │
  └─ notification-service resolves template → renders → delivers
```

### Task Notification Events (Auto-Generated)

The workflow engine automatically publishes notification events for task lifecycle:

| Event | When | Default Channels |
|-------|------|-----------------|
| `workflow.task.assigned` | Task assigned to user | INAPP, EMAIL |
| `workflow.task.reminder` | SLA warning threshold reached | INAPP, EMAIL |
| `workflow.task.escalated` | Task escalated to next level | INAPP, EMAIL |
| `workflow.task.completed` | Task completed (notify initiator) | INAPP |
| `workflow.instance.completed` | Workflow finished | INAPP |
| `workflow.instance.failed` | Workflow failed | INAPP, EMAIL |

These are seeded as `NotificationEvent` records in the notification-service database.

---

## 11. AI Layer

The AI layer is not a bolt-on — it is woven into every part of the workflow engine. AI participates at **design time** (copilot-assisted building), **runtime** (LLM nodes executing within workflows), and **operations** (predictive analytics, anomaly detection).

### 11.1 AI Service Architecture

```
┌──────────────────────────────────────────────────────────────────────┐
│                          ai-service (:8085)                           │
│                     (Python FastAPI or Java Spring)                    │
│                                                                       │
│  ┌────────────────┐  ┌─────────────────┐  ┌───────────────────────┐ │
│  │  LLM Gateway   │  │  Prompt Engine  │  │  Embedding Pipeline   │ │
│  │                │  │                 │  │                       │ │
│  │ • Provider     │  │ • Template      │  │ • Chunk & embed docs  │ │
│  │   abstraction  │  │   rendering     │  │ • Store in pgvector/  │ │
│  │ • Rate limiter │  │ • Variable      │  │   Qdrant              │ │
│  │ • Fallback     │  │   injection     │  │ • Similarity search   │ │
│  │   chains       │  │ • Schema-based  │  │ • Hybrid retrieval    │ │
│  │ • Streaming    │  │   output parse  │  │                       │ │
│  │ • Cost tracker │  │ • Guardrails    │  │                       │ │
│  └───────┬────────┘  └────────┬────────┘  └───────────┬───────────┘ │
│          │                    │                       │              │
│  ┌───────┴────────────────────┴───────────────────────┴───────────┐ │
│  │                      Model Router                               │ │
│  │  • Route by capability (text/vision/extraction/function-call)   │ │
│  │  • Tenant-scoped model config (which models available)          │ │
│  │  • Cost-aware routing (prefer cheaper model if sufficient)      │ │
│  │  • Auto-fallback (Claude → OpenAI → Bedrock)                   │ │
│  └────┬───────────┬──────────────┬──────────────┬─────────────────┘ │
│       ▼           ▼              ▼              ▼                    │
│  ┌─────────┐ ┌─────────┐  ┌──────────┐  ┌───────────┐             │
│  │Anthropic│ │ OpenAI  │  │ AWS      │  │ Self-     │             │
│  │Claude   │ │ GPT     │  │ Bedrock  │  │ Hosted    │             │
│  │API      │ │ API     │  │          │  │ (Ollama)  │             │
│  └─────────┘ └─────────┘  └──────────┘  └───────────┘             │
└──────────────────────────────────────────────────────────────────────┘
```

**Why a separate `ai-service`?**

| Concern | Rationale |
|---------|-----------|
| Language | Python ecosystem for ML/NLP (LangChain, sentence-transformers). Java alternative with Spring AI if team prefers JVM-only. |
| Scaling | LLM calls are I/O-bound with high latency (1-30s). Separate scaling from workflow CRUD APIs. |
| Rate limits | Centralized rate-limit management across all providers per tenant. |
| Cost control | Single point for metering, budget enforcement, and cost alerting. |
| Model management | Hot-swap models without redeploying workflow workers. |
| Secrets | API keys isolated in one service, not spread across workers. |

### 11.2 AI Node Types — Deep Dive

#### AI_TASK — LLM-Powered Generation / Transformation

Use for: content generation, summarization, translation, data transformation, email drafting.

```json
{
  "key": "draft-offer-letter",
  "type": "AI_TASK",
  "label": "Draft Offer Letter",
  "config": {
    "promptTemplateId": "offer-letter-draft",
    "model": null,
    "inputMapping": {
      "candidateName": "${candidate.name}",
      "position": "${job.title}",
      "salary": "${approvedSalary}",
      "startDate": "${proposedStartDate}",
      "companyName": "${tenant.name}"
    },
    "outputMapping": {
      "offerLetterBody": "$.generatedText",
      "offerLetterTone": "$.metadata.tone"
    },
    "temperature": 0.4,
    "maxTokens": 2048,
    "retryPolicy": { "maxAttempts": 3, "backoff": "EXPONENTIAL" }
  }
}
```

Prompt template (`offer-letter-draft`):

```
System: You are an HR assistant for {{companyName}}. Generate professional offer letters.

User: Draft an offer letter for {{candidateName}} for the position of {{position}}
with an annual salary of {{salary}}, starting {{startDate}}.

Output the letter body and classify the tone as "formal", "warm", or "casual".
```

The `output_schema` in the prompt template enforces structured output:

```json
{
  "type": "object",
  "required": ["generatedText", "metadata"],
  "properties": {
    "generatedText": { "type": "string" },
    "metadata": {
      "type": "object",
      "properties": {
        "tone": { "type": "string", "enum": ["formal", "warm", "casual"] }
      }
    }
  }
}
```

#### AI_DECISION — LLM-Powered Classification / Routing

Use for: sentiment analysis, intent detection, category classification, risk scoring, triage.

```json
{
  "key": "classify-support-ticket",
  "type": "AI_DECISION",
  "label": "Classify Ticket Priority",
  "config": {
    "promptTemplateId": "ticket-classifier",
    "options": [
      { "value": "CRITICAL", "label": "Critical — system down" },
      { "value": "HIGH",     "label": "High — major feature broken" },
      { "value": "MEDIUM",   "label": "Medium — minor issue" },
      { "value": "LOW",      "label": "Low — question or enhancement" }
    ],
    "outputVariable": "ticketPriority",
    "confidenceThreshold": 0.75,
    "fallbackBranch": "manual-triage",
    "inputMapping": {
      "ticketSubject": "${ticket.subject}",
      "ticketBody": "${ticket.description}",
      "customerTier": "${customer.tier}"
    }
  }
}
```

**Confidence threshold**: If the LLM's confidence score falls below the threshold, the workflow routes to `fallbackBranch` (typically a human triage task). This prevents low-confidence AI decisions from being auto-executed.

```
AI_DECISION node
  │
  ├─ confidence ≥ 0.75 → route to matching branch
  │    ├─ "CRITICAL" edge → Critical Handler
  │    ├─ "HIGH" edge     → High Handler
  │    ├─ "MEDIUM" edge   → Medium Handler
  │    └─ "LOW" edge      → Low Handler
  │
  └─ confidence < 0.75 → "manual-triage" edge → USER_TASK (human review)
```

#### AI_EXTRACT — Structured Data Extraction

Use for: invoice parsing, resume extraction, contract analysis, form pre-filling from documents.

```json
{
  "key": "extract-invoice-data",
  "type": "AI_EXTRACT",
  "label": "Extract Invoice Fields",
  "config": {
    "sourceVariable": "${uploadedDocument}",
    "sourceType": "document",
    "model": null,
    "extractionSchema": {
      "type": "object",
      "required": ["invoiceNumber", "vendorName", "totalAmount", "currency"],
      "properties": {
        "invoiceNumber": { "type": "string", "description": "Invoice/bill number" },
        "vendorName":    { "type": "string", "description": "Name of the vendor/supplier" },
        "lineItems": {
          "type": "array",
          "items": {
            "type": "object",
            "properties": {
              "description": { "type": "string" },
              "quantity":    { "type": "number" },
              "unitPrice":   { "type": "number" },
              "total":       { "type": "number" }
            }
          }
        },
        "totalAmount": { "type": "number" },
        "currency":    { "type": "string" },
        "dueDate":     { "type": "string", "format": "date" }
      }
    },
    "outputMapping": {
      "invoiceNumber": "$.invoiceNumber",
      "vendorName":    "$.vendorName",
      "totalAmount":   "$.totalAmount",
      "lineItems":     "$.lineItems",
      "dueDate":       "$.dueDate"
    },
    "validationRules": [
      { "field": "totalAmount", "rule": "gt", "value": 0 },
      { "field": "invoiceNumber", "rule": "notEmpty" }
    ],
    "onValidationFailure": "manual-review"
  }
}
```

The `AI_EXTRACT` activity:
1. Fetches the document from storage (via file-service / S3)
2. If PDF/image → uses vision-capable model (Claude with vision, GPT-4o)
3. Sends document + extraction schema to ai-service
4. ai-service returns structured JSON matching the schema
5. Validates output against `validationRules`
6. On success → maps to workflow variables. On validation failure → routes to human review.

### 11.3 AI Copilot — Design-Time Intelligence

The AI Copilot assists users while building workflows, forms, and managing tasks. It runs in the platform-ui as a sidebar panel.

```
┌────────────────────────────────────────────────────────────┐
│               AI Copilot Capabilities                       │
│                                                             │
│  ┌─────────────────────────────────────────────────────┐   │
│  │  1. WORKFLOW GENERATION (Natural Language → Graph)    │   │
│  │                                                       │   │
│  │  User: "Create an expense approval workflow where     │   │
│  │         expenses under $500 auto-approve, $500-5000   │   │
│  │         need manager approval, over $5000 need VP"    │   │
│  │                                                       │   │
│  │  → AI generates complete workflow graph JSON           │   │
│  │  → Rendered in builder canvas for review/edit          │   │
│  └─────────────────────────────────────────────────────┘   │
│                                                             │
│  ┌─────────────────────────────────────────────────────┐   │
│  │  2. NODE SUGGESTION (Context-Aware)                   │   │
│  │                                                       │   │
│  │  After user adds "Manager Approval" node:             │   │
│  │  → "Add a notification node to inform the employee?"  │   │
│  │  → "Add an escalation timer (48h)?"                   │   │
│  │  → "Add a rejection path with re-submission?"         │   │
│  └─────────────────────────────────────────────────────┘   │
│                                                             │
│  ┌─────────────────────────────────────────────────────┐   │
│  │  3. FORM GENERATION                                   │   │
│  │                                                       │   │
│  │  User: "Generate a form for leave requests"           │   │
│  │                                                       │   │
│  │  → AI generates form_fields JSON with appropriate     │   │
│  │    types, validation, conditional logic                │   │
│  └─────────────────────────────────────────────────────┘   │
│                                                             │
│  ┌─────────────────────────────────────────────────────┐   │
│  │  4. EXPRESSION BUILDER                                │   │
│  │                                                       │   │
│  │  User: "Route to VP if amount over 5000 and           │   │
│  │         department is Finance"                         │   │
│  │                                                       │   │
│  │  → AI generates JSONLogic:                            │   │
│  │    { "and": [                                         │   │
│  │      { ">":  [{"var":"amount"}, 5000] },              │   │
│  │      { "==": [{"var":"department"}, "FINANCE"] }      │   │
│  │    ]}                                                 │   │
│  └─────────────────────────────────────────────────────┘   │
│                                                             │
│  ┌─────────────────────────────────────────────────────┐   │
│  │  5. PROMPT TEMPLATE AUTHORING                         │   │
│  │                                                       │   │
│  │  User describes intent → AI generates system prompt,  │   │
│  │  user prompt template, output schema, and suggests    │   │
│  │  the right model + temperature for the use case.      │   │
│  └─────────────────────────────────────────────────────┘   │
│                                                             │
│  ┌─────────────────────────────────────────────────────┐   │
│  │  6. TASK ASSISTANT                                    │   │
│  │                                                       │   │
│  │  While completing a task, user can ask:               │   │
│  │  "Summarize this applicant's resume"                  │   │
│  │  "What's the leave balance policy for this case?"     │   │
│  │                                                       │   │
│  │  → AI uses RAG (knowledge base) + workflow context    │   │
│  │    to answer questions and suggest form values.        │   │
│  └─────────────────────────────────────────────────────┘   │
└────────────────────────────────────────────────────────────┘
```

#### Copilot API Endpoints

```
POST /ai/api/v1/copilot/generate-workflow
  Body: { "description": "...", "context": { "availableModules": [...] } }
  Returns: { "graph": { nodes: [...], edges: [...] }, "explanation": "..." }

POST /ai/api/v1/copilot/suggest-next-node
  Body: { "currentGraph": {...}, "selectedNodeKey": "...", "context": {...} }
  Returns: { "suggestions": [{ node, reasoning }] }

POST /ai/api/v1/copilot/generate-form
  Body: { "description": "...", "workflowContext": {...} }
  Returns: { "fields": [...], "layout": {...} }

POST /ai/api/v1/copilot/generate-expression
  Body: { "naturalLanguage": "...", "variables": [...], "engine": "jsonlogic" }
  Returns: { "expression": {...}, "explanation": "..." }

POST /ai/api/v1/copilot/generate-prompt
  Body: { "intent": "...", "inputVariables": [...], "outputDescription": "..." }
  Returns: { "systemPrompt", "userPrompt", "outputSchema", "suggestedModel", "temperature" }

POST /ai/api/v1/copilot/task-assist
  Body: { "question": "...", "taskContext": {...}, "knowledgeSources": [...] }
  Returns: { "answer": "...", "sources": [...], "suggestedValues": {...} }
```

### 11.4 Intelligent Task Routing

Beyond static assignment rules, AI can optimize task assignment:

```
┌──────────────────────────────────────────────────────────────┐
│                  AI Task Router                               │
│                                                               │
│  Input: task metadata + candidate users                       │
│                                                               │
│  Signals:                                                     │
│  ├─ User workload     (current task count per user)           │
│  ├─ Expertise match   (past task completion rate by category) │
│  ├─ Availability      (DND status, working hours, timezone)   │
│  ├─ Historical speed  (avg completion time per task type)     │
│  └─ SLA pressure      (time remaining vs expected duration)   │
│                                                               │
│  Output: ranked list of assignees                             │
│                                                               │
│  Strategy:                                                    │
│  ├─ ROUND_ROBIN   → simple rotation (default, no AI)         │
│  ├─ LEAST_LOADED  → fewest active tasks (simple, no AI)      │
│  ├─ AI_OPTIMIZED  → ML-scored ranking (uses ai-service)      │
│  └─ HYBRID        → AI suggests, human confirms              │
└──────────────────────────────────────────────────────────────┘
```

Node config for AI-powered assignment:

```json
{
  "type": "USER_TASK",
  "config": {
    "assignmentType": "AI_OPTIMIZED",
    "candidatePool": { "role": "SUPPORT_AGENT", "group": "tier-2" },
    "routingFactors": {
      "workloadWeight": 0.3,
      "expertiseWeight": 0.4,
      "speedWeight":     0.2,
      "availabilityWeight": 0.1
    }
  }
}
```

### 11.5 Predictive Analytics & Anomaly Detection

AI provides operational intelligence across running workflows:

| Capability | How It Works | Business Value |
|-----------|-------------|----------------|
| **SLA Prediction** | ML model trained on historical instance durations predicts completion time per instance | Proactive escalation before SLA breach |
| **Bottleneck Detection** | Anomaly detection on node execution times; flags nodes taking 2σ+ longer than historical mean | Identifies process inefficiencies |
| **Failure Prediction** | Classifier trained on failed instance features (input patterns, node path) flags at-risk instances | Early intervention prevents failures |
| **Workflow Optimization** | Analyze completed instances to suggest: remove bottleneck nodes, parallelize sequential steps, auto-approve low-risk items | Continuous process improvement |
| **Cost Forecasting** | Track AI token usage per workflow definition, project monthly spend | Budget planning for AI-heavy workflows |

These run as **background batch jobs** (Temporal cron workflows) that compute metrics and store results in `workflow_instance_metrics` and a dedicated `ai_insights` table.

### 11.6 RAG — Knowledge-Augmented Workflows

Workflows can reference tenant-specific knowledge bases for AI tasks:

```
                     ┌──────────────────────┐
                     │  ai_knowledge_sources │
                     │  (per-tenant)         │
                     └──────────┬───────────┘
                                │
              ┌─────────────────┼─────────────────┐
              ▼                 ▼                 ▼
     ┌──────────────┐  ┌──────────────┐  ┌──────────────┐
     │  Company      │  │  HR Policy   │  │  Product     │
     │  Handbook     │  │  Documents   │  │  Catalog     │
     │  (PDF)        │  │  (PDF/DOCX)  │  │  (API sync)  │
     └──────┬───────┘  └──────┬───────┘  └──────┬───────┘
            │                 │                 │
            └─────────────────┼─────────────────┘
                              ▼
                  ┌───────────────────────┐
                  │  Embedding Pipeline    │
                  │  (chunk → embed →      │
                  │   store in vector DB)  │
                  └───────────┬───────────┘
                              ▼
                  ┌───────────────────────┐
                  │  pgvector / Qdrant     │
                  │  (tenant-partitioned)  │
                  └───────────────────────┘
```

Use cases:
- **Task Assistant**: User completing a leave approval can ask "What's the max carryover for annual leave?" → RAG retrieves from HR policy docs
- **AI_TASK with context**: "Summarize this candidate's fit for the role" → RAG retrieves job description + scoring rubric
- **AI_DECISION with context**: "Classify this expense category" → RAG retrieves company expense policy for accurate categorization

Node config with knowledge source reference:

```json
{
  "type": "AI_TASK",
  "config": {
    "promptTemplateId": "assess-candidate-fit",
    "knowledgeSources": ["job-descriptions", "scoring-rubrics"],
    "ragTopK": 5,
    "inputMapping": {
      "resumeText": "${candidate.resumeText}",
      "jobTitle": "${job.title}"
    }
  }
}
```

### 11.7 AI Guardrails & Governance

```
┌───────────────────────────────────────────────────────────────────┐
│                     AI Governance Layer                             │
│                                                                    │
│  ┌─────────────────┐  ┌──────────────────┐  ┌─────────────────┐ │
│  │  Input Guards    │  │  Output Guards   │  │  Cost Guards    │ │
│  │                  │  │                  │  │                 │ │
│  │ • PII detection  │  │ • Schema valid.  │  │ • Per-tenant    │ │
│  │   & masking      │  │ • Toxicity check │  │   monthly cap   │ │
│  │ • Prompt inject  │  │ • Hallucination  │  │ • Per-workflow   │ │
│  │   detection      │  │   score (if ref  │  │   budget limit  │ │
│  │ • Token limit    │  │   docs avail.)   │  │ • Alert at 80%  │ │
│  │   enforcement    │  │ • Confidence     │  │ • Hard stop at  │ │
│  │                  │  │   thresholds     │  │   100%          │ │
│  └─────────────────┘  └──────────────────┘  └─────────────────┘ │
│                                                                    │
│  ┌─────────────────┐  ┌──────────────────┐  ┌─────────────────┐ │
│  │  Audit Trail    │  │  Human-in-Loop   │  │  Model Policy   │ │
│  │                  │  │                  │  │                 │ │
│  │ • Every LLM call│  │ • Low confidence │  │ • Allowed models│ │
│  │   logged with   │  │   → human review │  │   per tenant    │ │
│  │   full I/O      │  │ • Sensitive data  │  │ • Data residency│ │
│  │ • Token counts  │  │   → require      │  │   (EU → EU     │ │
│  │ • Cost tracking │  │   human approval │  │   models only)  │ │
│  │ • Latency       │  │ • Configurable   │  │ • Fallback chain│ │
│  │                  │  │   per node       │  │                 │ │
│  └─────────────────┘  └──────────────────┘  └─────────────────┘ │
└───────────────────────────────────────────────────────────────────┘
```

**Human-in-the-Loop Pattern**: Any AI node can be configured with `requireHumanReview: true`, which converts the AI output into a USER_TASK where a human reviews and approves/edits the AI result before the workflow continues:

```json
{
  "type": "AI_EXTRACT",
  "config": {
    "extractionSchema": { ... },
    "requireHumanReview": true,
    "reviewFormId": "invoice-review-form",
    "reviewAssignment": { "role": "FINANCE_CLERK" }
  }
}
```

Flow: `AI extracts data → creates review task (pre-filled with AI output) → human edits/confirms → workflow continues with reviewed data`

### 11.8 Feature Gating (Plan-Based AI Access)

AI capabilities are gated by tenant subscription plan using the existing `features` + `plan_features` system in platform-service:

| Feature Code | Type | Free | Starter | Pro | Enterprise |
|-------------|------|------|---------|-----|------------|
| `ai.workflow_copilot` | BOOLEAN | ✗ | ✗ | ✓ | ✓ |
| `ai.node_ai_task` | BOOLEAN | ✗ | ✓ | ✓ | ✓ |
| `ai.node_ai_decision` | BOOLEAN | ✗ | ✗ | ✓ | ✓ |
| `ai.node_ai_extract` | BOOLEAN | ✗ | ✗ | ✓ | ✓ |
| `ai.task_assistant` | BOOLEAN | ✗ | ✗ | ✓ | ✓ |
| `ai.intelligent_routing` | BOOLEAN | ✗ | ✗ | ✗ | ✓ |
| `ai.predictive_analytics` | BOOLEAN | ✗ | ✗ | ✗ | ✓ |
| `ai.rag_knowledge_base` | USAGE_LIMITED | ✗ | 0 | 3 sources | Unlimited |
| `ai.monthly_token_budget` | USAGE_LIMITED | 0 | 100K | 1M | 10M |
| `ai.custom_models` | BOOLEAN | ✗ | ✗ | ✗ | ✓ |

---

## 12. Multi-Tenancy & Scalability

### Tenant Isolation

All tables include `tenant_id` as a partition key. Queries always filter by tenant:

```java
@Service
public class DefinitionService {
    public List<WorkflowDefinition> list(UUID tenantId, WorkflowCategory category) {
        return repository.findByTenantIdAndCategory(tenantId, category);
    }
}
```

Gateway injects `X-Tenant-Id` header (from JWT org claim) — same pattern as platform-service.

### Temporal Multi-Tenancy

Temporal itself is single-tenant by design but supports **namespace-per-tenant** or **shared namespace with tenant-in-context**:

**Recommended: Shared namespace with tenant context**

```java
// Workflow ID includes tenant for routing and isolation
String workflowId = String.format("t-%s-wf-%s-%s",
    tenantId, definitionCode, UUID.randomUUID());

// Tenant ID flows through workflow input
WorkflowInput input = WorkflowInput.builder()
    .tenantId(tenantId)
    .definitionId(definitionId)
    .variables(variables)
    .build();
```

For **enterprise tenants** requiring strict isolation, provision a **dedicated Temporal namespace**:

```java
// Resolve namespace based on tenant plan
String namespace = tenantIsolationService.resolveNamespace(tenantId);
// → "hashiflow-shared" (default) or "hashiflow-tenant-{id}" (enterprise)
```

### Scaling Strategy

```
┌─────────────────────────────────────────────────────────────────┐
│                      Kubernetes Cluster                          │
│                                                                  │
│  workflow-service (API)          ×3 pods (HPA: CPU/memory)      │
│  temporal-server (frontend)      ×2 pods                         │
│  temporal-server (history)       ×3 pods (scaled by shard count) │
│  temporal-server (matching)      ×2 pods                         │
│  temporal-worker (general)       ×5 pods (HPA: task queue depth) │
│  temporal-worker (domain-hrm)    ×2 pods                         │
│  temporal-worker (domain-crm)    ×2 pods                         │
│  temporal-worker (ai-activities) ×3 pods (HPA: queue depth)      │
│  ai-service (API)                ×3 pods (HPA: request rate)     │
│                                                                  │
│  PostgreSQL (workflow-db)        RDS Multi-AZ                    │
│  PostgreSQL (temporal-db)        RDS Multi-AZ                    │
│  PostgreSQL + pgvector (ai-db)   RDS Multi-AZ                    │
│  Elasticsearch (temporal-vis)    ×3 nodes (visibility store)     │
└─────────────────────────────────────────────────────────────────┘
```

### Performance Targets

| Metric | Target |
|--------|--------|
| Workflow starts / sec | 500+ |
| Concurrent running instances | 100K+ |
| Task completion latency | < 100ms (signal → next node) |
| Event trigger latency | < 500ms (Kafka event → workflow start) |
| Workflow definition load | < 50ms (cached in Redis) |

---

## 13. API Design

### Gateway Route

```yaml
# gateway application.yml
- id: workflow-service
  uri: lb://workflow-service
  predicates:
    - Path=/workflow/**
  filters:
    - StripPrefix=1

- id: ai-service
  uri: lb://ai-service
  predicates:
    - Path=/ai/**
  filters:
    - StripPrefix=1
```

### REST Endpoints

```
── Definitions ────────────────────────────────────────
GET    /workflow/api/v1/definitions                     List definitions (by tenant)
POST   /workflow/api/v1/definitions                     Create definition
GET    /workflow/api/v1/definitions/{code}               Get definition by code
PATCH  /workflow/api/v1/definitions/{code}               Update definition metadata
DELETE /workflow/api/v1/definitions/{code}               Archive definition

── Versions ───────────────────────────────────────────
GET    /workflow/api/v1/definitions/{code}/versions      List versions
POST   /workflow/api/v1/definitions/{code}/versions      Create new version (from graph)
GET    /workflow/api/v1/definitions/{code}/versions/{v}   Get version details
POST   /workflow/api/v1/definitions/{code}/versions/{v}/publish   Publish version
POST   /workflow/api/v1/definitions/{code}/versions/{v}/archive   Archive version

── Triggers ───────────────────────────────────────────
GET    /workflow/api/v1/definitions/{code}/triggers       List triggers
POST   /workflow/api/v1/definitions/{code}/triggers       Create trigger
PATCH  /workflow/api/v1/triggers/{id}                     Update trigger
DELETE /workflow/api/v1/triggers/{id}                     Delete trigger

── Instances ──────────────────────────────────────────
GET    /workflow/api/v1/instances                         List instances (with filters)
POST   /workflow/api/v1/instances                         Start instance (manual trigger)
GET    /workflow/api/v1/instances/{id}                    Get instance detail + current state
POST   /workflow/api/v1/instances/{id}/cancel             Cancel instance
POST   /workflow/api/v1/instances/{id}/signal             Send signal to instance

── Tasks ──────────────────────────────────────────────
GET    /workflow/api/v1/tasks                             Task inbox (my tasks)
GET    /workflow/api/v1/tasks/{id}                        Get task detail + form
POST   /workflow/api/v1/tasks/{id}/claim                  Claim task from pool
POST   /workflow/api/v1/tasks/{id}/complete               Complete task (with form data)
POST   /workflow/api/v1/tasks/{id}/reject                 Reject task
POST   /workflow/api/v1/tasks/{id}/reassign               Reassign task
POST   /workflow/api/v1/tasks/{id}/comments               Add comment
GET    /workflow/api/v1/tasks/{id}/comments               List comments

── Approvals ──────────────────────────────────────────
POST   /workflow/api/v1/tasks/{id}/approve                Approve (with comment)
POST   /workflow/api/v1/tasks/{id}/deny                   Deny (with comment)

── Forms ──────────────────────────────────────────────
GET    /workflow/api/v1/forms                              List forms
POST   /workflow/api/v1/forms                              Create form
GET    /workflow/api/v1/forms/{id}                         Get form definition
PATCH  /workflow/api/v1/forms/{id}                         Update form
DELETE /workflow/api/v1/forms/{id}                         Delete form
POST   /workflow/api/v1/forms/{id}/validate                Validate form data

── Domain Registry ────────────────────────────────────
GET    /workflow/api/v1/registry/actions                   List all registered actions
POST   /workflow/api/v1/registry/actions                   Register action (domain module)
GET    /workflow/api/v1/registry/entities                  List all registered entities
POST   /workflow/api/v1/registry/entities                  Register entity type
GET    /workflow/api/v1/registry/events                    List all registered events
POST   /workflow/api/v1/registry/events                    Register event type

── Webhooks ───────────────────────────────────────────
POST   /workflow/api/v1/webhooks/{token}                  Webhook trigger endpoint

── Analytics ──────────────────────────────────────────
GET    /workflow/api/v1/analytics/definitions/{code}       Workflow metrics
GET    /workflow/api/v1/analytics/tasks/summary            Task summary (counts by status)

── AI Service (/ai/api/v1) ────────────────────────────
POST   /ai/api/v1/copilot/generate-workflow                NL → workflow graph
POST   /ai/api/v1/copilot/suggest-next-node                Context-aware node suggestion
POST   /ai/api/v1/copilot/generate-form                    NL → form fields
POST   /ai/api/v1/copilot/generate-expression              NL → JSONLogic / SpEL
POST   /ai/api/v1/copilot/generate-prompt                  NL → prompt template + schema
POST   /ai/api/v1/copilot/task-assist                      RAG-powered task Q&A

GET    /ai/api/v1/models                                   List available models (tenant)
POST   /ai/api/v1/models                                   Register model config
PATCH  /ai/api/v1/models/{id}                              Update model config

GET    /ai/api/v1/prompts                                  List prompt templates
POST   /ai/api/v1/prompts                                  Create prompt template
GET    /ai/api/v1/prompts/{id}                             Get prompt template
PATCH  /ai/api/v1/prompts/{id}                             Update prompt template
POST   /ai/api/v1/prompts/{id}/test                        Test prompt with sample input

GET    /ai/api/v1/knowledge-sources                        List knowledge sources
POST   /ai/api/v1/knowledge-sources                        Create knowledge source
POST   /ai/api/v1/knowledge-sources/{id}/sync              Trigger re-sync / re-embed
DELETE /ai/api/v1/knowledge-sources/{id}                   Remove knowledge source

GET    /ai/api/v1/usage                                    Token usage & cost (tenant)
GET    /ai/api/v1/execution-log                            AI execution audit log
```

---

## 14. Infrastructure

### Docker Compose Addition

```yaml
# Add to infrastructure/docker-compose.yml

  # ── Temporal Server ─────────────────────────────────
  temporal:
    image: temporalio/auto-setup:1.25
    container_name: temporal
    ports:
      - "7233:7233"   # gRPC frontend
    environment:
      DB: postgresql
      DB_PORT: 5432
      POSTGRES_USER: postgres
      POSTGRES_PWD: postgres
      POSTGRES_SEEDS: temporal-db
      DYNAMIC_CONFIG_FILE_PATH: /etc/temporal/config/dynamicconfig.yaml
    volumes:
      - ./temporal/dynamicconfig.yaml:/etc/temporal/config/dynamicconfig.yaml
    depends_on:
      temporal-db:
        condition: service_healthy
    networks:
      - flowcore-net

  temporal-db:
    image: postgres:17-alpine
    container_name: temporal-db
    ports:
      - "5435:5432"
    environment:
      POSTGRES_USER: postgres
      POSTGRES_PASSWORD: postgres
      POSTGRES_DB: temporal
    volumes:
      - temporal_db_data:/var/lib/postgresql/data
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U postgres"]
      interval: 10s
      timeout: 5s
      retries: 5
    networks:
      - flowcore-net

  temporal-ui:
    image: temporalio/ui:2.31
    container_name: temporal-ui
    ports:
      - "8086:8080"
    environment:
      TEMPORAL_ADDRESS: temporal:7233
      TEMPORAL_CORS_ORIGINS: http://localhost:3000
    depends_on:
      - temporal
    networks:
      - flowcore-net

  # ── Workflow Service ────────────────────────────────
  workflow-service:
    build: ../workflow-service
    container_name: workflow-service
    ports:
      - "8084:8084"
    environment:
      SPRING_DATASOURCE_URL: jdbc:postgresql://postgres:5432/workflow_db
      SPRING_DATASOURCE_USERNAME: postgres
      SPRING_DATASOURCE_PASSWORD: postgres
      TEMPORAL_SERVICE_ADDRESS: temporal:7233
      KAFKA_BOOTSTRAP_SERVERS: kafka:29092
      SPRING_CLOUD_CONSUL_HOST: consul
    depends_on:
      - postgres
      - temporal
      - kafka
      - consul
    networks:
      - flowcore-net

  # ── AI Service ──────────────────────────────────────
  ai-service:
    build: ../ai-service
    container_name: ai-service
    ports:
      - "8085:8085"
    environment:
      DATABASE_URL: postgresql://postgres:postgres@postgres:5432/ai_db
      REDIS_URL: redis://redis:6379/2
      ANTHROPIC_API_KEY: ${ANTHROPIC_API_KEY}
      OPENAI_API_KEY: ${OPENAI_API_KEY}
      VECTOR_STORE: pgvector             # or "qdrant"
      VECTOR_DB_URL: postgresql://postgres:postgres@postgres:5432/ai_db
      # QDRANT_URL: http://qdrant:6333   # if using Qdrant
    depends_on:
      - postgres
      - redis
    networks:
      - flowcore-net

  # ── Qdrant Vector DB (optional — use pgvector for simpler setup) ──
  # qdrant:
  #   image: qdrant/qdrant:v1.12
  #   container_name: qdrant
  #   ports:
  #     - "6333:6333"
  #   volumes:
  #     - qdrant_data:/qdrant/storage
  #   networks:
  #     - flowcore-net

volumes:
  temporal_db_data:
  # qdrant_data:
```

### Workflow Service `application.yml`

```yaml
server:
  port: 8084

spring:
  application:
    name: workflow-service
  datasource:
    url: jdbc:postgresql://localhost:5432/workflow_db
    username: postgres
    password: postgres
  jpa:
    hibernate:
      ddl-auto: validate
    open-in-view: false
  flyway:
    enabled: true
    locations: classpath:db/migration
  kafka:
    bootstrap-servers: localhost:9092
    consumer:
      group-id: workflow-service
      auto-offset-reset: earliest

temporal:
  service-address: localhost:7233
  namespace: hashiflow
  worker:
    task-queues:
      - workflow-task-queue
      - workflow-activity-queue

app:
  kafka:
    topics:
      workflow-instance-events: workflow.instance.events
      workflow-task-events: workflow.task.events
      dlq-suffix: .DLT
```

---

## 15. Migration & Rollout Strategy

### Phase 1 — Foundation (Weeks 1–3)

```
✓ Scaffold workflow-service (Spring Boot + Flyway + Temporal SDK)
✓ Database schema V1 (definitions, versions, nodes, edges, instances)
✓ Temporal server in docker-compose
✓ DynamicWorkflow + basic activities (START, END, SCRIPT, DECISION)
✓ Definition CRUD API
✓ Manual trigger (start instance via API)
✓ Gateway route: /workflow/** → workflow-service
```

### Phase 2 — Human Tasks & Forms (Weeks 4–6)

```
✓ Form builder schema + CRUD API
✓ USER_TASK activity (create task, wait for signal)
✓ APPROVAL activity (single/multi-level)
✓ Task inbox API (list, claim, complete, reject)
✓ SLA timers + escalation
✓ Task notification events → notification-service
```

### Phase 3 — Triggers & Events (Weeks 7–8)

```
✓ Event trigger consumer (Kafka → workflow start)
✓ Schedule triggers (Temporal Schedules)
✓ Webhook trigger endpoint
✓ Form submission trigger
```

### Phase 4 — Domain Plugin System (Weeks 9–10)

```
✓ Domain action registry CRUD
✓ DOMAIN_ACTION activity (REST/Kafka dispatch)
✓ Entity/event registry
✓ First domain module integration (HRM or CRM)
```

### Phase 5 — UI & Builder (Weeks 11–14)

```
✓ Workflow builder canvas (React Flow / XYFlow)
✓ Form builder UI (drag-and-drop fields)
✓ Task inbox page
✓ Instance monitoring dashboard
✓ Workflow analytics
```

### Phase 6 — AI Foundation (Weeks 15–18)

```
✓ Scaffold ai-service (Python FastAPI or Java Spring AI)
✓ LLM Gateway with provider abstraction (Claude, OpenAI, Bedrock)
✓ AI_TASK activity implementation
✓ AI_DECISION activity implementation
✓ Prompt template CRUD + testing API
✓ AI execution logging + cost tracking
✓ Feature gating (plan-based AI access)
```

### Phase 7 — AI Intelligence (Weeks 19–22)

```
✓ AI_EXTRACT activity (document extraction with vision models)
✓ RAG pipeline: embedding, vector storage, retrieval
✓ Knowledge source management (upload, sync, chunk, embed)
✓ AI Copilot: generate-workflow (NL → graph)
✓ AI Copilot: generate-form, generate-expression
✓ Task Assistant (RAG-powered Q&A in task inbox)
✓ AI guardrails (PII masking, output validation, cost caps)
```

### Phase 8 — Advanced AI & Hardening (Weeks 23–26)

```
✓ Intelligent task routing (ML-scored assignment)
✓ Predictive analytics (SLA prediction, bottleneck detection)
✓ Human-in-the-loop pattern for AI review tasks
✓ Workflow versioning (in-flight instance migration)
✓ Tenant-scoped caching (Redis)
✓ Rate limiting per tenant
✓ Audit logging (workflow + AI execution)
✓ Performance testing (100K concurrent instances)
✓ CI/CD pipelines (GitHub Actions → AWS ECS)
```

---

## Appendix A: Technology Decisions

| Decision | Choice | Rationale |
|----------|--------|-----------|
| Language (workflow) | Java 17 | Consistent with platform-service, Temporal Java SDK is mature |
| Language (AI) | Python 3.12 (FastAPI) | Best ML/NLP ecosystem; LangChain, sentence-transformers, tiktoken. Java alternative: Spring AI |
| Framework | Spring Boot 3.5 | Team expertise, Kafka/JPA/Consul ecosystem |
| Orchestration | Temporal | Durable execution, built-in retries/timers, visibility, proven at scale |
| Database | PostgreSQL | Consistent with platform, JSONB for flexible configs |
| Migrations | Flyway | Consistent with platform-service |
| Expression Engine | JSONLogic + SpEL | JSONLogic for UI builder, SpEL for advanced users |
| Workflow Builder UI | React Flow (XYFlow) | Best React-based DAG editor, MIT license |
| Form Builder UI | Custom (shadcn/ui) | Drag-and-drop field builder with live preview |
| Primary LLM | Claude (Anthropic) | Best structured output, long context, tool use. Sonnet for speed, Opus for complex reasoning |
| LLM Fallback | OpenAI GPT-4o | Provider redundancy, competitive vision capabilities |
| Vector Store | pgvector (PostgreSQL ext.) | No additional infra; Qdrant as upgrade path for high-volume RAG |
| Embedding Model | Voyage AI / OpenAI `text-embedding-3-large` | High-quality embeddings, multi-language support |
| AI Framework | LangChain (Python) or Spring AI (Java) | Provider abstraction, prompt templating, structured output parsing |
| Guardrails | Custom + Anthropic content filtering | PII detection, output schema validation, cost caps |

## Appendix B: Example Workflows

### Leave Approval

```
START → Submit Request (USER_TASK + form)
      → Days > 3? (DECISION)
         ├─ Yes → Manager Approval (APPROVAL) → Notify (NOTIFICATION) → END
         └─ No  → Auto-approve (SCRIPT) → Notify (NOTIFICATION) → END
```

### Employee Onboarding

```
START → Create Employee (DOMAIN_ACTION: hrm.create-employee)
      → PARALLEL FORK
         ├─ IT Setup (USER_TASK: IT team)
         ├─ ID Card Request (SERVICE_TASK: API call)
         └─ Welcome Email (NOTIFICATION)
      → PARALLEL JOIN
      → Assign Buddy (USER_TASK: HR)
      → Schedule Orientation (DOMAIN_ACTION: hrm.create-event)
      → END
```

### Invoice Processing (AI-Powered)

```
START → Extract Invoice Data (AI_EXTRACT: invoice fields from PDF)
      → Human Review (USER_TASK: finance clerk — pre-filled with AI output)
      → Amount > 10000? (DECISION)
         ├─ Yes → VP Approval (APPROVAL: sequential, 2 levels)
         └─ No  → Manager Approval (APPROVAL: single)
      → Create Payment (DOMAIN_ACTION: finance.create-payment)
      → Notify Vendor (NOTIFICATION)
      → END
```

### Recruitment Pipeline (AI-Powered)

```
START → Parse Resume (AI_EXTRACT: extract skills, experience, education from PDF)
      → Score Candidate (AI_TASK: evaluate fit against job description via RAG)
      → Fit Score Routing (AI_DECISION: "strong fit" / "potential" / "not a fit")
         ├─ Strong Fit → Schedule Interview (USER_TASK: recruiter, AI-routed)
         │             → Conduct Interview (USER_TASK: hiring manager)
         │             → Summarize Interview (AI_TASK: generate interview summary)
         │             → Hire? (DECISION)
         │                ├─ Yes → Draft Offer (AI_TASK: generate offer letter)
         │                │     → Review Offer (USER_TASK: HR — human-in-loop)
         │                │     → Send Offer (NOTIFICATION) → Onboarding (SUB_WORKFLOW)
         │                └─ No  → Rejection Email (AI_TASK: draft personalized rejection)
         │                      → Send (NOTIFICATION) → END
         ├─ Potential   → Talent Pool (DOMAIN_ACTION: hrm.add-to-talent-pool) → END
         └─ Not a Fit   → Rejection Email (AI_TASK: draft rejection) → Send (NOTIFICATION) → END
```

### Support Ticket Triage (AI-Powered)

```
START → Classify Ticket (AI_DECISION: priority + category from ticket text)
      → confidence ≥ 75%? (DECISION)
         ├─ Yes → Route by Priority
         │    ├─ CRITICAL → Page On-Call (NOTIFICATION: push + SMS)
         │    │           → Create Incident (DOMAIN_ACTION) → END
         │    ├─ HIGH     → Assign to Tier-2 (USER_TASK: AI_OPTIMIZED routing)
         │    └─ MEDIUM/LOW → Assign to Tier-1 (USER_TASK: LEAST_LOADED routing)
         └─ No  → Manual Triage (USER_TASK: support-lead) → Route by Priority → ...
```

### Contract Review (AI-Powered)

```
START → Extract Clauses (AI_EXTRACT: key terms, obligations, dates from contract PDF)
      → Risk Assessment (AI_TASK: analyze clauses against company policy via RAG)
      → Risk Level? (AI_DECISION: "low" / "medium" / "high")
         ├─ Low    → Auto-Approve (SCRIPT) → Archive (DOMAIN_ACTION: ecm.store) → END
         ├─ Medium → Legal Review (USER_TASK: legal team — AI summary pre-filled)
         │         → Approved? (DECISION) → ...
         └─ High   → Senior Counsel Review (APPROVAL: sequential, 2 levels)
                   → Negotiation Notes (AI_TASK: generate counter-proposal points)
                   → ...
```
