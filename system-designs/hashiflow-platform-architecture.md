# HashiFlow — Platform Architecture

> AI-powered business automation platform. Core engine is a **no-code workflow runtime** that any business domain can plug into as a domain service.

```mermaid
graph TB
    %% ─────────────────────────────────────────────────────────────
    %% CLIENT LAYER
    %% ─────────────────────────────────────────────────────────────
    subgraph CLIENTS["🖥️  Clients"]
        direction LR
        WEB["Next.js Web App<br/>SSR · App Router<br/>shadcn/ui · React Flow"]
        MOBILE["Flutter Mobile<br/>iOS · Android"]
        EXT_CLIENT["External API Clients<br/>3rd-party Integrations<br/>Webhook Consumers"]
    end

    %% ─────────────────────────────────────────────────────────────
    %% EDGE / CDN
    %% ─────────────────────────────────────────────────────────────
    subgraph EDGE["☁️  Edge"]
        CDN["CloudFront CDN<br/>Static Assets · Edge Cache"]
        WAF["AWS WAF<br/>DDoS · Rate Limit · IP Rules"]
        DNS["Route 53<br/>DNS · Health Routing"]
    end

    %% ─────────────────────────────────────────────────────────────
    %% API GATEWAY
    %% ─────────────────────────────────────────────────────────────
    subgraph GATEWAY["🚪  API Gateway — Spring Cloud Gateway"]
        direction TB
        GW["Gateway (WebFlux · Reactive)"]
        GW_AUTH["JWT Validation<br/>OAuth2 Resource Server<br/>Keycloak JWKS"]
        GW_RBAC["RBAC Route Guards<br/>Role → Route matrix"]
        GW_RL["Rate Limit · Circuit Breaker<br/>Retry · CORS · Logging"]
        GW_SD["Consul Service Discovery<br/>Dynamic Routes"]
        GW --> GW_AUTH --> GW_RBAC
        GW --> GW_RL
        GW --> GW_SD
    end

    %% ─────────────────────────────────────────────────────────────
    %% IDENTITY
    %% ─────────────────────────────────────────────────────────────
    subgraph IAM["🔐  Identity & Access — Keycloak"]
        KC["Keycloak<br/>Multi-realm · Organizations<br/>OIDC / OAuth2 / SAML"]
        KC_USERS["Users · Groups<br/>Federation (LDAP/AD)"]
        KC_ROLES["Realm + Client Roles<br/>PLATFORM_ADMIN · TENANT_ADMIN<br/>WORKFLOW_DESIGNER · HR_ADMIN<br/>MANAGER · EMPLOYEE · API_USER"]
        KC_THEME["Tenant-branded Themes<br/>Email Templates · MFA"]
        KC --> KC_USERS
        KC --> KC_ROLES
        KC --> KC_THEME
    end

    %% ─────────────────────────────────────────────────────────────
    %% CORE PLATFORM SERVICES
    %% ─────────────────────────────────────────────────────────────
    subgraph CORE["⚙️  Core Platform Services"]
        direction TB

        TENANT["tenant-service<br/>Signup · Subscriptions<br/>Billing · Plans · OTP"]

        PLATFORM["platform-service<br/>Users · Roles · Modules<br/>Navigation · Webhooks · Audit"]

        subgraph WFE["🧠  Workflow Engine (Core)"]
            direction TB
            WF["workflow-service<br/>Spring Boot 3"]
            WF_BUILDER["No-code Designer<br/>React Flow · Form Builder<br/>Expression Editor"]
            WF_TEMPORAL["Temporal Runtime<br/>DynamicWorkflowImpl<br/>Signals · Activities"]
            WF_REG["Domain Action Registry<br/>Pluggable Handlers"]
            WF_FORMS["Form Engine<br/>27 field types · Validation"]
            WF --> WF_BUILDER
            WF --> WF_TEMPORAL
            WF --> WF_REG
            WF --> WF_FORMS
        end

        NOTIF["notification-service<br/>Email · SMS · Push · In-App<br/>Templates · BullMQ Queue"]
    end

    %% ─────────────────────────────────────────────────────────────
    %% PLUGGABLE DOMAIN SERVICES
    %% ─────────────────────────────────────────────────────────────
    subgraph DOMAINS["🧩  Pluggable Domain Services  (register Domain Actions + Workflows)"]
        direction LR
        D_HR["hr-service<br/>Employees · Leave<br/>Payroll · Performance"]
        D_CRM["crm-service<br/>Leads · Opportunities<br/>Contacts · Deals"]
        D_FIN["finance-service<br/>Invoices · AP/AR<br/>Expense · Budgets"]
        D_ITSM["itsm-service<br/>Tickets · Incidents<br/>Change Mgmt · CMDB"]
        D_PROC["procurement-service<br/>PR · PO · Vendors<br/>RFQ · Contracts"]
        D_LEGAL["legal-service<br/>Contracts · NDAs<br/>Approvals · e-Sign"]
        D_CUSTOM["custom-domain-svc<br/>Tenant-built verticals"]
    end

    %% ─────────────────────────────────────────────────────────────
    %% AI / AGENT LAYER
    %% ─────────────────────────────────────────────────────────────
    subgraph AI["🤖  AI & Agent Layer"]
        direction TB
        AI_GW["ai-gateway<br/>LLM Routing · Rate Limit<br/>Token Accounting · PII Scrub"]
        AGENTS["Agent Runtime<br/>Planner · Tool-use<br/>RAG · Memory"]
        LLM["LLM Providers<br/>OpenAI · Anthropic<br/>Bedrock · Local Ollama"]
        VDB["Vector Store<br/>pgvector · Qdrant"]
        TOOLS["Tool Registry<br/>MCP Servers · Functions"]
        AI_GW --> AGENTS
        AGENTS --> LLM
        AGENTS --> VDB
        AGENTS --> TOOLS
    end

    %% ─────────────────────────────────────────────────────────────
    %% EXTERNAL TOOL PLUGINS
    %% ─────────────────────────────────────────────────────────────
    subgraph PLUGINS["🔌  External Tool Plugins  (via Integration Hub)"]
        direction LR
        P_SLACK["Slack · Teams"]
        P_GOOGLE["Google Workspace"]
        P_MS365["Microsoft 365"]
        P_JIRA["Jira · GitHub"]
        P_SF["Salesforce · HubSpot"]
        P_PAY["Stripe · Razorpay"]
        P_ESIGN["DocuSign · Adobe Sign"]
        P_CUSTOM["Custom Webhooks<br/>REST · GraphQL · gRPC"]
    end

    %% ─────────────────────────────────────────────────────────────
    %% DATA STORES
    %% ─────────────────────────────────────────────────────────────
    subgraph DATA["💾  Data Layer"]
        direction LR
        PG[("PostgreSQL<br/>Multi-schema<br/>RLS · pgcrypto")]
        REDIS[("Redis<br/>Cache · Sessions<br/>Rate Limit · Pub/Sub")]
        S3[("S3 / Object Store<br/>Documents · Uploads<br/>SSE-KMS")]
        TEMPORAL_DB[("Temporal Persistence<br/>History · Visibility")]
        SEARCH[("OpenSearch<br/>Full-text · Logs")]
    end

    %% ─────────────────────────────────────────────────────────────
    %% MESSAGING
    %% ─────────────────────────────────────────────────────────────
    subgraph MSG["📨  Messaging & Eventing"]
        direction LR
        KAFKA["Apache Kafka<br/>Domain Events · CDC<br/>Audit Stream"]
        SCHEMA["Schema Registry<br/>Avro · JSON Schema"]
        DLQ["Dead Letter Queues"]
    end

    %% ─────────────────────────────────────────────────────────────
    %% OBSERVABILITY
    %% ─────────────────────────────────────────────────────────────
    subgraph OBS["📊  Observability"]
        direction LR
        PROM["Prometheus<br/>Metrics Scrape"]
        GRAF["Grafana<br/>Dashboards · Alerts"]
        OTEL["OpenTelemetry<br/>Traces · Metrics"]
        JAEGER["Jaeger / Tempo<br/>Distributed Tracing"]
        LOKI["Loki<br/>Log Aggregation"]
        SENTRY["Sentry<br/>Error Tracking"]
    end

    %% ─────────────────────────────────────────────────────────────
    %% PLATFORM OPS
    %% ─────────────────────────────────────────────────────────────
    subgraph OPS["🛠️  Platform Ops"]
        direction LR
        CONSUL["Consul<br/>Service Discovery<br/>Config · KV"]
        VAULT["Vault / KMS<br/>Secrets · Encryption Keys"]
        ECS["AWS ECS Fargate<br/>Container Runtime"]
        ALB["ALB / NLB<br/>L7/L4 Load Balancing"]
        CICD["GitHub Actions<br/>CI/CD · IaC"]
        IAC["Terraform · Helm<br/>Infra as Code"]
    end

    %% ─────────────────────────────────────────────────────────────
    %% WIRING
    %% ─────────────────────────────────────────────────────────────
    WEB --> CDN
    MOBILE --> DNS
    EXT_CLIENT --> DNS
    CDN --> WAF --> ALB --> GW
    DNS --> ALB

    GW_AUTH -.validates JWT.-> KC
    WEB -.login.-> KC
    MOBILE -.login.-> KC
    EXT_CLIENT -.client-credentials.-> KC

    GW --> TENANT
    GW --> PLATFORM
    GW --> WF
    GW --> NOTIF
    GW --> DOMAINS
    GW --> AI_GW

    %% Workflow engine is the spine
    DOMAINS -->|register actions| WF_REG
    DOMAINS -->|trigger workflow| WF
    WF -->|invoke domain action| DOMAINS
    WF -->|call LLM / agent node| AI_GW
    WF -->|call external tool| PLUGINS
    WF --> NOTIF

    %% Core service deps
    TENANT --> PG
    PLATFORM --> PG
    WF --> PG
    WF --> TEMPORAL_DB
    NOTIF --> REDIS
    DOMAINS --> PG

    %% Cache
    PLATFORM --> REDIS
    WF --> REDIS
    DOMAINS --> REDIS
    GW_RL --> REDIS

    %% Storage
    WF --> S3
    DOMAINS --> S3
    PLATFORM --> S3

    %% Eventing
    TENANT -->|events| KAFKA
    PLATFORM -->|events| KAFKA
    WF -->|events| KAFKA
    DOMAINS -->|events| KAFKA
    KAFKA --> NOTIF
    KAFKA --> SEARCH
    KAFKA -.-> SCHEMA
    KAFKA -.-> DLQ

    %% External plugins
    PLUGINS -.webhooks in.-> GW
    AI_GW --> TOOLS
    TOOLS --> PLUGINS

    %% Observability fan-in
    CORE -.metrics · traces · logs.-> OTEL
    DOMAINS -.metrics · traces · logs.-> OTEL
    AI -.metrics · traces · logs.-> OTEL
    GW -.metrics · traces · logs.-> OTEL
    OTEL --> PROM
    OTEL --> JAEGER
    OTEL --> LOKI
    PROM --> GRAF
    LOKI --> GRAF
    JAEGER --> GRAF
    CORE -.errors.-> SENTRY
    DOMAINS -.errors.-> SENTRY

    %% Ops plane
    CORE -.register.-> CONSUL
    DOMAINS -.register.-> CONSUL
    GW_SD -.lookup.-> CONSUL
    CORE -.secrets.-> VAULT
    DOMAINS -.secrets.-> VAULT
    CORE --> ECS
    DOMAINS --> ECS
    AI --> ECS
    CICD --> ECS
    IAC --> ECS

    %% Styling
    classDef core fill:#1e3a8a,stroke:#3b82f6,color:#fff
    classDef domain fill:#065f46,stroke:#10b981,color:#fff
    classDef ai fill:#7c2d12,stroke:#f97316,color:#fff
    classDef data fill:#4c1d95,stroke:#a78bfa,color:#fff
    classDef ops fill:#374151,stroke:#9ca3af,color:#fff

    class WF,WF_BUILDER,WF_TEMPORAL,WF_REG,WF_FORMS,TENANT,PLATFORM,NOTIF core
    class D_HR,D_CRM,D_FIN,D_ITSM,D_PROC,D_LEGAL,D_CUSTOM domain
    class AI_GW,AGENTS,LLM,VDB,TOOLS ai
    class PG,REDIS,S3,TEMPORAL_DB,SEARCH,KAFKA data
    class CONSUL,VAULT,ECS,ALB,CICD,IAC,PROM,GRAF,OTEL,JAEGER,LOKI,SENTRY ops
```

---

## Service & Role Matrix

| Service | Purpose | Primary roles it serves |
|---|---|---|
| **gateway** | Single ingress · JWT validation · RBAC route guards · rate limit · circuit breaker · dynamic routing via Consul | All |
| **tenant-service** | Tenant signup, plans, subscriptions, billing, OTP, tenant lifecycle | `PLATFORM_ADMIN`, `TENANT_ADMIN` |
| **platform-service** | Users, roles, navigation, modules, webhooks, audit | `PLATFORM_ADMIN`, `TENANT_ADMIN`, all authenticated |
| **workflow-service** ⭐ | No-code workflow designer, form builder, Temporal runtime, domain action registry, task inbox | `WORKFLOW_DESIGNER`, `TENANT_ADMIN`, `EMPLOYEE` |
| **notification-service** | Multi-channel delivery (email, SMS, push, in-app) with templates and queue | All (as recipients) |
| **ai-gateway** | LLM routing, token accounting, PII scrubbing, agent runtime | All (via workflow nodes) |
| **hr-service** (domain plugin) | Employees, leave, payroll, performance | `HR_ADMIN`, `HR_MANAGER`, `MANAGER`, `EMPLOYEE` |
| **crm-service** (domain plugin) | Leads, opportunities, contacts | `SALES_ADMIN`, `SALES_REP` |
| **finance-service** (domain plugin) | Invoices, AP/AR, expense, budgets | `FINANCE_ADMIN`, `FINANCE_USER` |
| **itsm-service** (domain plugin) | Tickets, incidents, change management | `IT_ADMIN`, `AGENT`, `REQUESTER` |
| **procurement-service** (domain plugin) | PR, PO, vendors, RFQ | `PROC_ADMIN`, `BUYER`, `REQUESTER` |
| **legal-service** (domain plugin) | Contracts, NDAs, e-sign | `LEGAL_ADMIN`, `LEGAL_REVIEWER` |

---

## Pluggable Domain Architecture — The Spine

```mermaid
sequenceDiagram
    autonumber
    participant UI as Web / Mobile
    participant GW as Gateway
    participant DS as Domain Service<br/>(e.g. hr-service)
    participant WF as workflow-service
    participant T as Temporal
    participant AI as ai-gateway
    participant EXT as External Tool<br/>(e.g. DocuSign)
    participant NOTIF as notification-service

    Note over DS,WF: On startup: DS registers domain actions<br/>and seed workflow definitions with WF
    DS->>WF: POST /domain-actions (hr.leave.approve, …)
    DS->>WF: POST /workflow-definitions (LEAVE_APPROVAL_V1)

    UI->>GW: POST /api/v1/hr/leave-requests
    GW->>DS: forward (JWT validated)
    DS->>DS: persist leave request (PENDING)
    DS->>WF: POST /instances (LEAVE_APPROVAL_V1, vars)
    WF->>T: start DynamicWorkflow
    T->>WF: node: USER_TASK (manager approval)
    WF->>NOTIF: publish "task assigned"
    NOTIF-->>UI: push notification

    UI->>GW: POST /tasks/{id}/complete
    GW->>WF: signal completeTask
    WF->>T: signal received

    T->>WF: node: AI_DECISION (risk scoring)
    WF->>AI: evaluate leave risk
    AI-->>WF: { risk: low, autoApprove: true }

    T->>WF: node: DOMAIN_ACTION hr.leave.approve
    WF->>DS: POST /internal/actions/hr.leave.approve
    DS->>DS: decrement balance, status=APPROVED

    T->>WF: node: EXTERNAL_TOOL (DocuSign)
    WF->>EXT: send leave confirmation
    EXT-->>WF: signed doc URL

    WF->>NOTIF: publish "leave approved"
    NOTIF-->>UI: email + in-app
```

---

## Role of Each Cross-cutting Concern

### Caching (Redis)
- **Gateway rate limiting** — sliding window counters
- **Session / JWT denylist** — revoked tokens
- **Hot reads** — workflow definitions, form schemas, role matrices, tenant config
- **Distributed locks** — payroll runs, scheduled jobs
- **Pub/Sub** — UI live updates (task inbox, workflow status)

### Messaging (Kafka)
- **Domain events** — `hr.leave.approved`, `crm.deal.won`, `workflow.instance.completed`
- **CDC stream** — Debezium → analytics lake
- **Audit stream** — every mutation with before/after
- **Workflow triggers** — external events start workflows via event subscribers
- **DLQ** — failed events quarantined, re-drivable from UI

### Observability
- **OpenTelemetry SDK** in every service → traces, metrics, logs
- **Prometheus + Grafana** — RED/USE dashboards, SLO burn alerts
- **Jaeger / Tempo** — distributed tracing across gateway → service → Temporal → domain → AI → external tool
- **Loki** — structured JSON logs, correlated by `traceId`
- **Sentry** — user-facing error tracking with release tagging

### Platform Ops
- **Consul** — service discovery, KV config, feature flags
- **Vault / KMS** — secrets, per-tenant encryption keys
- **ECS Fargate** — container runtime (stateless services)
- **ALB / NLB** — L7 HTTP, L4 gRPC/WebSocket
- **GitHub Actions + Terraform + Helm** — CI/CD and infra as code

---

## Key Platform Principles

1. **Workflow engine is the spine.** No domain service implements its own state machine for multi-step processes. Every approval, SLA, escalation, and automation runs inside `workflow-service` (Temporal-backed).

2. **Pluggable domains.** Any new business vertical (HR, CRM, Finance, ITSM, …) is a separate Spring Boot service that registers:
   - **Domain actions** — atomic operations the engine can invoke (`hr.leave.approve`)
   - **Workflow definitions** — seed YAML/JSON that tenants can clone and customize
   - **Entity metadata** — types the engine can reference in forms and expressions
   - **Event topics** — Kafka streams for cross-domain reactions

3. **No-code first.** The designer (React Flow + form builder + expression editor) targets business analysts, not developers. A customer should be able to stand up a full domain workflow without writing code — only connecting pre-built nodes.

4. **AI as a first-class node type.** `AI_TASK`, `AI_DECISION`, `AI_EXTRACT` nodes let workflows delegate reasoning to the agent runtime. Agents can call registered domain actions as tools (MCP pattern).

5. **External tools are plugins.** Slack, Google, Jira, Salesforce, Stripe, DocuSign, etc. are registered in the Integration Hub and surface as workflow nodes. Custom REST/GraphQL/gRPC endpoints follow the same contract.

6. **Multi-tenant from day one.** Every table has `tenant_id`, every query filters on it, every JWT carries it, every queue partitions on it.
