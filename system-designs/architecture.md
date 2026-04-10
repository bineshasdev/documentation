# FlowCore — System Architecture

Complete architecture diagram covering all layers: clients, gateway, microservices, AI, data stores, messaging, observability, and AWS cloud infrastructure.

```mermaid
graph TB
    %% ─────────────────────────────────────────────────────────────
    %% CLIENT LAYER
    %% ─────────────────────────────────────────────────────────────
    subgraph CLIENTS["🖥️  Client Layer"]
        direction LR
        UI["Next.js Web App\n(platform-ui)\nSSR · App Router · shadcn/ui"]
        MOBILE["Mobile Apps\niOS / Android\nReact Native"]
        EXT["External API Clients\n3rd-party Integrations\nWebhook Consumers"]
    end

    %% ─────────────────────────────────────────────────────────────
    %% AWS EDGE
    %% ─────────────────────────────────────────────────────────────
    subgraph AWS_EDGE["☁️  AWS Edge  (us-east-1)"]
        direction LR
        CF["CloudFront CDN\nStatic Assets · Edge Cache"]
        WAF["AWS WAF\nDDoS Protection\nRate Limiting · IP Rules"]
        R53["Route 53\nDNS · Health Routing\nFailover"]
    end

    %% ─────────────────────────────────────────────────────────────
    %% LOAD BALANCING
    %% ─────────────────────────────────────────────────────────────
    subgraph LB_LAYER["⚖️  Load Balancing"]
        direction LR
        ALB["Application Load Balancer\nAWS ALB\nSSL Termination · Path Routing"]
        NLB["Network Load Balancer\nWebSocket · gRPC\nLong-lived Connections"]
    end

    %% ─────────────────────────────────────────────────────────────
    %% API GATEWAY
    %% ─────────────────────────────────────────────────────────────
    subgraph GW_LAYER["🚪  API Gateway"]
        direction TB
        GW["Spring Cloud Gateway\n(gateway)\nSpring Boot 4 · WebFlux · Reactive"]
        GW_AUTH["JWT Validation\nOAuth2 Resource Server\nKeycloak JWKS"]
        GW_CONSUL["Consul Service Discovery\nDynamic Route Registry\nHealth-aware Routing"]
        GW_FILTER["Gateway Filters\nRequest Logging · CORS\nCircuit Breaker · Retry"]
        GW --> GW_AUTH
        GW --> GW_CONSUL
        GW --> GW_FILTER
    end

    %% ─────────────────────────────────────────────────────────────
    %% IDENTITY & ACCESS
    %% ─────────────────────────────────────────────────────────────
    subgraph IAM["🔐  Identity & Access Management"]
        KC["Keycloak\nMulti-realm · Organizations\nOIDC / OAuth2 / SAML"]
        KC_THEMES["Custom Themes\nTenant-branded Login\nEmail Templates"]
        KC --> KC_THEMES
    end

    %% ─────────────────────────────────────────────────────────────
    %% MICROSERVICES
    %% ─────────────────────────────────────────────────────────────
    subgraph SERVICES["⚙️  Microservices  (AWS ECS Fargate)"]
        direction TB

        subgraph JAVA_SVC["Java / Spring Boot Services"]
            direction LR
            TENANT["Tenant Service\nSpring Boot 3\nSignup · Subscriptions\nBilling · OTP · Audit"]
            PLATFORM["Platform Service\nSpring Boot 3\nNavigation · Modules\nUsers · Webhooks\nAudit Logs"]
        end

        subgraph NODE_SVC["Node.js / TypeScript Services"]
            direction LR
            NOTIF["Notification Service\nExpress · TypeScript\nMulti-channel Delivery\nTemplates · BullMQ Queue"]
        end
    end

    %% ─────────────────────────────────────────────────────────────
    %% AI LAYER
    %% ─────────────────────────────────────────────────────────────
    subgraph AI_LAYER["🤖  AI & Orchestration Layer"]
        direction TB

        subgraph AI_ORCH["AI Orchestration"]
            direction LR
            AI_GW["AI Gateway\nPrompt Routing\nModel Selection\nCost Controls"]
            AGENT["Agent Orchestrator\nMulti-step Workflows\nTool Use · Memory\nContext Management"]
            AI_GW --> AGENT
        end

        subgraph AI_MODELS["LLM Providers"]
            direction LR
            CLAUDE["Anthropic Claude\nOpus · Sonnet · Haiku"]
            BEDROCK["AWS Bedrock\nClaude · Llama\nTitan"]
            OPENAI["OpenAI\nGPT-4o · o1"]
        end

        subgraph AI_TOOLS["AI Tools & Memory"]
            direction LR
            VECTOR["Vector Store\nEmbeddings\nSemantic Search\n(pgvector / Pinecone)"]
            AGENT_MEM["Agent Memory\nShort-term Context\nLong-term Knowledge\nRAG Pipeline"]
        end

        AGENT --> CLAUDE
        AGENT --> BEDROCK
        AGENT --> OPENAI
        AGENT --> VECTOR
        AGENT --> AGENT_MEM
    end

    %% ─────────────────────────────────────────────────────────────
    %% MESSAGING & EVENTS
    %% ─────────────────────────────────────────────────────────────
    subgraph MESSAGING["📨  Messaging & Events"]
        direction LR
        KAFKA["Apache Kafka\nKRaft Mode (no ZooKeeper)\nEvent Streaming\nTopic: notifications · events"]
        KAFKA_UI["Kafka UI\nProvectus\nTopic Browser · Lag Monitor"]
        BULLMQ["BullMQ\nRedis-backed Job Queue\nNotification Delivery\nRetry · Backoff · Schedule"]
        KAFKA --> KAFKA_UI
    end

    %% ─────────────────────────────────────────────────────────────
    %% SERVICE REGISTRY & CONFIG
    %% ─────────────────────────────────────────────────────────────
    subgraph REGISTRY["📋  Service Registry & Config"]
        CONSUL["HashiCorp Consul\nService Discovery\nHealth Checks\nKey-Value Config Store"]
    end

    %% ─────────────────────────────────────────────────────────────
    %% DATA LAYER
    %% ─────────────────────────────────────────────────────────────
    subgraph DATA["🗄️  Data Layer"]
        direction LR

        subgraph RDS["AWS RDS (PostgreSQL 17)"]
            direction TB
            DB_KEYCLOAK["keycloak DB\nRealms · Users\nOrganizations · Sessions"]
            DB_TENANT["tenant_service DB\nTenants · Subscriptions\nPayments · Audit Logs"]
            DB_PLATFORM["platform_service DB\nModules · Navigation\nUsers · Webhooks"]
            DB_NOTIF["notification_service DB\nNotifications · Templates\nDelivery Logs · Events\nPreferences"]
        end

        subgraph OBJECT_STORE["AWS S3"]
            S3["S3 Buckets\nDocuments · Media\nAudit Exports\nBackups"]
        end
    end

    %% ─────────────────────────────────────────────────────────────
    %% CACHING LAYER
    %% ─────────────────────────────────────────────────────────────
    subgraph CACHE["⚡  Caching Layer"]
        direction LR
        REDIS["Redis (ElastiCache)\nSession Cache\nUnread Counts · Rate Limits\nOTP TTL Store"]
        REDIS_PS["Redis Pub/Sub\nReal-time Events\nIn-App Notification Fan-out\nWebSocket Bridge"]
        SOCKET["Socket.io Server\nWebSocket (WSS)\nRooms: user · tenant · system\nJWT Handshake Auth"]
        REDIS_PS --> SOCKET
    end

    %% ─────────────────────────────────────────────────────────────
    %% NOTIFICATION CHANNELS
    %% ─────────────────────────────────────────────────────────────
    subgraph CHANNELS["📢  Notification Delivery Channels"]
        direction LR
        CH_EMAIL["Email\nSMTP / SES\nHandlebars Templates\nHTML + Plain Text"]
        CH_SMS["SMS\nTwilio\nOTP · Alerts\nTransactional"]
        CH_PUSH["Push Notifications\nFCM (Firebase)\nMobile · Desktop"]
        CH_INAPP["In-App\nReal-time via Socket.io\nMessage · Warning\nAnnouncement · Alert"]
        CH_WA["WhatsApp\nTwilio / Meta API\nBusiness Messaging"]
    end

    %% ─────────────────────────────────────────────────────────────
    %% OBSERVABILITY
    %% ─────────────────────────────────────────────────────────────
    subgraph OBS["🔭  Observability"]
        direction TB

        subgraph METRICS["Metrics & Alerting"]
            direction LR
            CW["AWS CloudWatch\nECS Metrics\nCustom Dashboards\nAlarms · Auto-scaling"]
            MICROMETER["Micrometer\n(Spring Boot)\nJVM · HTTP · DB Metrics"]
            PROMETHEUS["Prometheus\nMetrics Scraping\nLong-term Storage"]
            GRAFANA["Grafana\nDashboards\nAlerting · On-call"]
            MICROMETER --> PROMETHEUS
            PROMETHEUS --> GRAFANA
        end

        subgraph LOGGING["Logging"]
            direction LR
            WINSTON["Winston Logger\n(Node.js)\nJSON structured logs"]
            SLF4J["SLF4J + Logback\n(Java Spring)\nStructured logging"]
            CW_LOGS["CloudWatch Logs\nCentralized Log Groups\nLog Insights Queries"]
            WINSTON --> CW_LOGS
            SLF4J --> CW_LOGS
        end

        subgraph TRACING["Distributed Tracing"]
            direction LR
            XRAY["AWS X-Ray\nService Map\nLatency Analysis\nError Tracing"]
            OTEL["OpenTelemetry\nTrace Propagation\nSpan Collection"]
            OTEL --> XRAY
        end
    end

    %% ─────────────────────────────────────────────────────────────
    %% CI/CD
    %% ─────────────────────────────────────────────────────────────
    subgraph CICD["🚀  CI/CD Pipeline  (GitHub Actions)"]
        direction LR
        GHA["GitHub Actions\nBuild · Test · Lint\nOWASP · SonarQube"]
        ECR["Amazon ECR\nContainer Registry\nImmutable Image Tags"]
        ECS["Amazon ECS (Fargate)\nTask Definitions\nService Auto-scaling"]
        GHA -->|"docker push :sha"| ECR
        ECR -->|"task-definition update"| ECS
    end

    %% ─────────────────────────────────────────────────────────────
    %% EXTERNAL SERVICES
    %% ─────────────────────────────────────────────────────────────
    subgraph EXTERNAL["🌐  External Services"]
        direction LR
        TWILIO["Twilio\nSMS · WhatsApp\nVoice"]
        FCM["Firebase (FCM)\nMobile Push"]
        STRIPE["Stripe / Payment GW\nSubscription Billing\nWebhooks"]
        SMTP_EXT["AWS SES\nTransactional Email\nBounce Handling"]
    end

    %% ─────────────────────────────────────────────────────────────
    %% FLOW CONNECTIONS
    %% ─────────────────────────────────────────────────────────────

    %% Client → Edge → Load Balancer
    UI -->|"HTTPS · REST · WebSocket"| CF
    MOBILE -->|"HTTPS · REST"| WAF
    EXT -->|"HTTPS · API Key / JWT"| WAF
    CF --> WAF
    WAF --> R53
    R53 --> ALB
    R53 --> NLB

    %% Load Balancer → Gateway
    ALB -->|"HTTP/2 · REST"| GW
    NLB -->|"WebSocket (WSS)"| SOCKET

    %% Gateway → IAM
    GW_AUTH <-->|"JWKS · Token Introspect"| KC

    %% Gateway → Services
    GW -->|"/api/v1/tenants"| TENANT
    GW -->|"/api/v1/platform"| PLATFORM
    GW -->|"/notifications/api/v1"| NOTIF

    %% Gateway → Service Discovery
    GW_CONSUL <-->|"Service Registry\nHealth Checks"| CONSUL
    TENANT -->|"Register + Heartbeat"| CONSUL
    PLATFORM -->|"Register + Heartbeat"| CONSUL

    %% Services → Identity
    TENANT -->|"Keycloak Admin API\nRealm · Org · User CRUD"| KC
    PLATFORM -->|"Keycloak Admin API\nUser Management"| KC

    %% Services → Databases
    TENANT -->|"JPA / Hibernate"| DB_TENANT
    PLATFORM -->|"JPA / Hibernate"| DB_PLATFORM
    NOTIF -->|"Prisma ORM"| DB_NOTIF
    KC -->|"JDBC"| DB_KEYCLOAK

    %% Services → Cache
    TENANT -->|"Rate Limiting · OTP TTL"| REDIS
    PLATFORM -->|"Session Cache"| REDIS
    NOTIF -->|"Unread Counts · DND Cache"| REDIS
    NOTIF -->|"Publish In-App Events"| REDIS_PS

    %% Services → Messaging
    TENANT -->|"Produce: user.created\ntenant.signup"| KAFKA
    PLATFORM -->|"Produce: user.invited\nmodule.enabled"| KAFKA
    NOTIF -->|"Consume: notifications\nevents topics"| KAFKA
    NOTIF --> BULLMQ

    %% Notification → Delivery Channels
    BULLMQ -->|"Process jobs"| CH_EMAIL
    BULLMQ -->|"Process jobs"| CH_SMS
    BULLMQ -->|"Process jobs"| CH_PUSH
    BULLMQ -->|"Process jobs"| CH_INAPP
    BULLMQ -->|"Process jobs"| CH_WA

    %% Channels → External
    CH_EMAIL -->|"SMTP"| SMTP_EXT
    CH_SMS -->|"REST API"| TWILIO
    CH_WA -->|"REST API"| TWILIO
    CH_PUSH -->|"FCM HTTP v1"| FCM

    %% AI Layer
    GW -->|"AI API Routes"| AI_GW
    PLATFORM -->|"AI Feature Calls"| AGENT
    NOTIF -->|"Smart Template Gen"| AGENT
    AGENT --> VECTOR
    VECTOR -->|"pgvector queries"| DB_PLATFORM

    %% Services → S3
    TENANT -->|"Document Upload"| S3
    PLATFORM -->|"Asset Storage"| S3

    %% Services → Payments
    TENANT -->|"Subscription Billing"| STRIPE

    %% CI/CD → ECS
    ECS -->|"Run Tasks"| TENANT
    ECS -->|"Run Tasks"| PLATFORM
    ECS -->|"Run Tasks"| NOTIF

    %% Observability
    TENANT -->|"Metrics"| MICROMETER
    PLATFORM -->|"Metrics"| MICROMETER
    GW -->|"Traces"| OTEL
    TENANT -->|"Traces"| OTEL
    PLATFORM -->|"Traces"| OTEL
    NOTIF -->|"Traces"| OTEL
    ECS -->|"Container Metrics"| CW
    CW -->|"Alarms"| GRAFANA
```

---

## Component Reference

### Client Layer
| Component | Stack | Notes |
|-----------|-------|-------|
| Web App | Next.js 15, App Router, shadcn/ui | SSR + CSR, JWT in cookies |
| Mobile Apps | iOS / Android (React Native) | REST + Push notifications |
| External API Clients | Any HTTP client | API Key or client_credentials OAuth2 flow |

### AWS Edge
| Component | Purpose |
|-----------|---------|
| CloudFront | CDN for static assets, edge caching |
| WAF | DDoS protection, rate limiting, geo-blocking |
| Route 53 | DNS, health-based failover, latency routing |

### Gateway (Spring Cloud Gateway)
| Feature | Detail |
|---------|--------|
| Auth | OAuth2 Resource Server — validates Keycloak JWTs via JWKS |
| Discovery | Consul-based dynamic route resolution |
| Filters | Request logging, CORS, circuit breaker, retry, tracing headers |
| Protocol | Reactive WebFlux — non-blocking, high throughput |

### Microservices
| Service | Language | Responsibilities |
|---------|----------|-----------------|
| **gateway** | Java 17, Spring Cloud Gateway | Route, auth, rate-limit |
| **tenant-service** | Java 17, Spring Boot 3 | Tenant signup, subscriptions, billing, OTP, audit |
| **platform-service** | Java 17, Spring Boot 3 | Users, navigation, modules, webhooks, platform config |
| **notification-service** | Node.js 22, TypeScript, Express | Multi-channel notifications, templates, delivery queue |

### AI Layer
| Component | Role |
|-----------|------|
| AI Gateway | Prompt routing, model selection, cost controls, caching |
| Agent Orchestrator | Multi-step tool-use workflows, RAG, memory management |
| Vector Store | Embedding storage, semantic search (pgvector or Pinecone) |
| LLM Providers | Claude (primary), AWS Bedrock, OpenAI (fallback) |

### Data Layer
| Store | Engine | Managed By |
|-------|--------|-----------|
| keycloak DB | PostgreSQL 17 (RDS) | Keycloak internal |
| tenant_service DB | PostgreSQL 17 (RDS) | JPA / Hibernate |
| platform_service DB | PostgreSQL 17 (RDS) | JPA / Hibernate |
| notification_service DB | PostgreSQL 17 (RDS) | Prisma ORM |
| Object Storage | AWS S3 | Direct SDK |

### Caching Layer
| Store | Use |
|-------|-----|
| Redis (ElastiCache) | Session cache, OTP TTL, rate limit counters, unread counts |
| Redis Pub/Sub | Real-time event fan-out → Socket.io rooms |
| Socket.io | WebSocket server — user / tenant / system notification rooms |

### Messaging
| Component | Role |
|-----------|------|
| Apache Kafka (KRaft) | Async event streaming between services |
| BullMQ | Redis-backed job queue for notification delivery (retry, backoff, schedule) |

### Notification Channels
| Channel | Provider |
|---------|---------|
| Email | AWS SES via Nodemailer SMTP |
| SMS | Twilio REST API |
| Push | Firebase FCM HTTP v1 |
| In-App | Socket.io rooms via Redis Pub/Sub |
| WhatsApp | Twilio / Meta Business API |

### Observability
| Layer | Tools |
|-------|-------|
| Metrics | Micrometer (Java) → Prometheus → Grafana + AWS CloudWatch |
| Logging | Winston (Node) · SLF4J+Logback (Java) → CloudWatch Logs |
| Tracing | OpenTelemetry → AWS X-Ray |

### CI/CD
```
GitHub Push → GitHub Actions (build · test · OWASP · SonarQube)
           → docker build → Amazon ECR (immutable :sha tag)
           → ECS task-definition render → ECS service deploy (Fargate)
           → wait-for-service-stability → notify
```
