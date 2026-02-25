# CLAUDE.md — TelcoAI Platform
## Agentic AI Transformation: Customer Experience & Employee Experience

> **Production-Grade Multi-Tier Agentic Framework**
> Domains: Network Operations · Churn Prediction · Field Service Automation · Customer Care

---

## Table of Contents

1. [Project Overview](#1-project-overview)
2. [Repository Structure](#2-repository-structure)
3. [Agentic Architecture](#3-agentic-architecture)
4. [Supervisor Agents](#4-supervisor-agents)
5. [Worker Agents](#5-worker-agents)
6. [Tooling & Integrations](#6-tooling--integrations)
7. [Memory Architecture](#7-memory-architecture)
8. [Retrieval-Augmented Generation (RAG)](#8-retrieval-augmented-generation-rag)
9. [Domain Implementations](#9-domain-implementations)
10. [Observability Stack](#10-observability-stack)
11. [Key Performance Metrics](#11-key-performance-metrics)
12. [Security & Compliance](#12-security--compliance)
13. [Development Standards](#13-development-standards)
14. [Deployment & Infrastructure](#14-deployment--infrastructure)
15. [Model Strategy](#15-model-strategy)

---

## 1. Project Overview

### Mission
Transform customer and employee experience across a telecommunications enterprise by deploying a production-grade, multi-tier agentic AI platform powered by Claude. The platform coordinates autonomous agents across four critical domains — Network Operations, Churn Prediction, Field Service Automation, and Customer Care — with full observability, compliance, and rollback safety.

### Design Principles
- **Autonomy with oversight**: Agents act autonomously within defined authority levels; humans-in-the-loop for high-stakes decisions.
- **Fail-safe by default**: Every agent has a deterministic fallback path; no silent failures.
- **Minimal blast radius**: Agent actions are scoped, reversible where possible, and audited.
- **Privacy by design**: PII is masked before entering model context; telemetry is anonymized.
- **Latency budgets enforced**: p99 latency SLAs are hard-coded per agent tier.

### Technology Stack
| Layer | Technology |
|---|---|
| Agent runtime | Claude claude-sonnet-4-6 (primary), claude-haiku-4-5-20251001 (high-volume tasks) |
| Orchestration | LangGraph (stateful multi-agent graphs) |
| API gateway | FastAPI + Uvicorn |
| Message bus | Apache Kafka (event-driven agent triggers) |
| Vector DB | Weaviate (primary RAG), Redis VSS (hot-path cache) |
| Relational DB | PostgreSQL 16 (state, audit logs) |
| Time-series DB | InfluxDB (network telemetry, KPI streams) |
| Observability | OpenTelemetry → Grafana + Tempo + Loki |
| Secrets | HashiCorp Vault |
| Infrastructure | Kubernetes (EKS) + Terraform |
| CI/CD | GitHub Actions + ArgoCD |

---

## 2. Repository Structure

```
telcoai-platform/
├── CLAUDE.md                          # This file
├── pyproject.toml
├── .env.example
├── agents/
│   ├── supervisor/
│   │   ├── orchestrator.py            # Root supervisor agent
│   │   ├── network_ops_supervisor.py
│   │   ├── churn_supervisor.py
│   │   ├── field_service_supervisor.py
│   │   └── customer_care_supervisor.py
│   ├── workers/
│   │   ├── network/
│   │   │   ├── anomaly_detector.py
│   │   │   ├── root_cause_analyst.py
│   │   │   ├── remediation_agent.py
│   │   │   └── capacity_planner.py
│   │   ├── churn/
│   │   │   ├── risk_scorer.py
│   │   │   ├── intervention_agent.py
│   │   │   └── offer_composer.py
│   │   ├── field_service/
│   │   │   ├── dispatcher.py
│   │   │   ├── technician_assist.py
│   │   │   └── parts_agent.py
│   │   └── customer_care/
│   │       ├── intent_classifier.py
│   │       ├── resolution_agent.py
│   │       ├── escalation_agent.py
│   │       └── sentiment_monitor.py
│   └── shared/
│       ├── base_agent.py              # Abstract base with retry, auth, audit
│       ├── authority_levels.py        # Enum: READ / RECOMMEND / ACT / ESCALATE
│       └── agent_registry.py
├── tools/
│   ├── network/
│   │   ├── netconf_tool.py
│   │   ├── snmp_poller.py
│   │   ├── nms_api_tool.py
│   │   └── topology_tool.py
│   ├── crm/
│   │   ├── salesforce_tool.py
│   │   ├── account_tool.py
│   │   └── case_tool.py
│   ├── bss_oss/
│   │   ├── billing_tool.py
│   │   ├── provisioning_tool.py
│   │   └── inventory_tool.py
│   ├── field/
│   │   ├── scheduling_tool.py
│   │   ├── gis_tool.py
│   │   └── parts_catalog_tool.py
│   └── shared/
│       ├── tool_base.py               # Auth, retry, rate-limiting wrapper
│       └── tool_registry.py
├── memory/
│   ├── episodic/
│   │   ├── session_store.py           # Redis: per-session short-term memory
│   │   └── interaction_log.py         # Postgres: full interaction history
│   ├── semantic/
│   │   ├── customer_profile.py        # Long-term customer context
│   │   └── network_knowledge.py       # Network topology and past incidents
│   └── procedural/
│       ├── runbook_store.py            # SOP/runbook registry
│       └── playbook_executor.py
├── retrieval/
│   ├── rag_pipeline.py                # Main RAG orchestrator
│   ├── embeddings.py                  # Embedding generation + caching
│   ├── knowledge_bases/
│   │   ├── network_kb.py
│   │   ├── product_catalog_kb.py
│   │   ├── regulatory_kb.py
│   │   └── field_manual_kb.py
│   └── reranker.py                    # Cross-encoder reranking
├── observability/
│   ├── telemetry.py                   # OTel tracer + meter setup
│   ├── agent_metrics.py               # Agent-specific metric definitions
│   ├── dashboards/
│   │   ├── network_ops.json           # Grafana dashboard
│   │   ├── churn.json
│   │   ├── field_service.json
│   │   └── customer_care.json
│   └── alerts/
│       ├── sla_alerts.yaml
│       └── model_drift_alerts.yaml
├── api/
│   ├── main.py
│   ├── routers/
│   │   ├── events.py                  # Kafka event ingestion endpoints
│   │   ├── agents.py                  # Direct agent invocation
│   │   └── health.py
│   └── middleware/
│       ├── auth.py
│       ├── rate_limiter.py
│       └── pii_masker.py
├── models/
│   ├── churn/
│   │   ├── feature_pipeline.py
│   │   ├── train.py
│   │   └── serve.py                   # MLflow model serving wrapper
│   └── nlp/
│       └── intent_classifier.py
├── tests/
│   ├── unit/
│   ├── integration/
│   ├── e2e/
│   └── load/
├── infrastructure/
│   ├── terraform/
│   ├── kubernetes/
│   │   ├── agents/
│   │   ├── kafka/
│   │   └── monitoring/
│   └── helm/
└── scripts/
    ├── seed_knowledge_base.py
    ├── evaluate_agents.py
    └── benchmark_latency.py
```

---

## 3. Agentic Architecture

### Multi-Tier Agent Hierarchy

```
┌─────────────────────────────────────────────────────────────────┐
│                    TIER 0: EVENT BUS (Kafka)                    │
│   Topics: network.alerts · churn.events · field.jobs · care.cx │
└────────────────────────┬────────────────────────────────────────┘
                         │
┌────────────────────────▼────────────────────────────────────────┐
│                 TIER 1: ROOT ORCHESTRATOR                        │
│              (claude-sonnet-4-6 · LangGraph)                    │
│  • Classifies incoming events by domain and urgency             │
│  • Routes to appropriate Domain Supervisor                       │
│  • Manages cross-domain conflicts (e.g., outage + churn spike)  │
│  • Enforces global rate limits and cost budgets                  │
└──┬────────────┬──────────────┬─────────────────┬───────────────┘
   │            │              │                 │
┌──▼──┐    ┌───▼───┐    ┌─────▼─────┐    ┌─────▼──────┐
│ T2  │    │  T2   │    │    T2     │    │    T2      │
│ Net │    │Churn  │    │  Field    │    │  Customer  │
│ Ops │    │Super  │    │ Service   │    │   Care     │
│Super│    │visor  │    │ Supervisor│    │ Supervisor │
└──┬──┘    └───┬───┘    └─────┬─────┘    └─────┬──────┘
   │           │              │                 │
┌──▼──────┐ ┌─▼─────────┐ ┌──▼──────────┐ ┌───▼───────────┐
│TIER 3   │ │ TIER 3    │ │  TIER 3     │ │  TIER 3       │
│Workers  │ │ Workers   │ │  Workers    │ │  Workers      │
│• Anomaly│ │• Scorer   │ │• Dispatcher │ │• Classifier   │
│• RCA    │ │• Intervene│ │• TechAssist │ │• Resolver     │
│• Remed  │ │• Offers   │ │• Parts      │ │• Escalation   │
│• Capac  │ │           │ │             │ │• Sentiment    │
└─────────┘ └───────────┘ └─────────────┘ └───────────────┘
```

### Agent Authority Levels

All agents operate within a strict authority envelope defined in `agents/shared/authority_levels.py`:

```python
class AuthorityLevel(Enum):
    READ        = 1   # Read-only: query data, generate reports
    RECOMMEND   = 2   # Propose action, requires human approval
    ACT         = 3   # Execute bounded, reversible actions autonomously
    ESCALATE    = 4   # Trigger high-urgency human intervention
```

Authority mapping per agent tier:

| Agent | Default Authority | Max Authority | Escalation Trigger |
|---|---|---|---|
| Root Orchestrator | READ | ESCALATE | Cross-domain P1 |
| Domain Supervisors | RECOMMEND | ACT | SLA breach > 15 min |
| Network Workers (Anomaly, RCA) | READ | RECOMMEND | Severity ≥ 3 |
| Network Workers (Remediation) | ACT | ACT | None (bounded) |
| Churn Workers | RECOMMEND | ACT | CLV > $5000 |
| Field Service Dispatcher | ACT | ACT | None |
| Field Tech Assist | READ | RECOMMEND | N/A |
| Customer Care Resolution | ACT | ACT | CSAT prediction < 2 |
| Customer Care Escalation | ESCALATE | ESCALATE | Always |

### Agent State Machine

Each agent follows a deterministic state machine:

```
IDLE → TRIGGERED → PLANNING → TOOL_CALLING → REASONING →
  ACTING → VALIDATING → COMPLETING
         ↓ (on error)
       RECOVERING → ESCALATING → IDLE
```

---

## 4. Supervisor Agents

### 4.1 Root Orchestrator (`agents/supervisor/orchestrator.py`)

**Model**: `claude-sonnet-4-6`
**Latency budget**: p99 < 500ms for routing decision

**Responsibilities**:
- Consume events from Kafka topics with consumer group `root-orchestrator`
- Classify event domain, urgency (P1–P4), and required agent tier
- Route to the correct Domain Supervisor via LangGraph edges
- Detect cross-domain conflicts (e.g., network outage causing churn spike)
- Maintain a global agent execution ledger for deduplication
- Enforce token budget: max 100K tokens/hour across all agents

**System Prompt**:
```
You are the Root Orchestrator for a telecommunications AI platform. Your role is
to analyze incoming operational events and route them to the correct domain
supervisor with full context.

Routing rules:
- Network alarms, threshold breaches, topology changes → Network Operations Supervisor
- Customer tenure/usage anomalies, contract end dates → Churn Supervisor
- Work order creation, technician dispatch needs → Field Service Supervisor
- Inbound customer contacts (voice, chat, digital) → Customer Care Supervisor

Always include: event_id, severity, customer_segments_affected, sla_deadline,
cross_domain_dependencies[] in every routing message.

NEVER take direct action on network equipment or customer accounts.
ALWAYS check the global deduplication ledger before routing.
```

**Inputs**: Kafka `ConsumerRecord` with schema `TelcoEvent`
**Outputs**: `RoutingDecision` dataclass → downstream Supervisor topic

---

### 4.2 Network Operations Supervisor (`agents/supervisor/network_ops_supervisor.py`)

**Model**: `claude-sonnet-4-6`
**Latency budget**: p99 < 2s for worker task decomposition

**Responsibilities**:
- Decompose network events into parallel worker tasks
- Coordinate anomaly detection → RCA → remediation pipeline
- Manage remediation authority gates (auto-remediate vs. NOC approval)
- Track MTTR per incident; trigger SLA escalation at T+15min
- Aggregate worker outputs into NOC-ready incident summaries

**Worker orchestration logic**:
```python
# Parallel: AnomalyDetector + TopologyAnalyst
# Sequential: RootCauseAnalyst (waits for anomaly context)
# Conditional: RemediationAgent (only if RCA confidence > 0.85)
# Parallel: CapacityPlanner (fire-and-forget for post-incident)
```

---

### 4.3 Churn Supervisor (`agents/supervisor/churn_supervisor.py`)

**Model**: `claude-sonnet-4-6`
**Latency budget**: p99 < 3s for full churn intervention plan

**Responsibilities**:
- Receive churn risk scores from ML pipeline (MLflow-served model)
- Segment customers by CLV, risk tier, and contract position
- Orchestrate RiskScorer → InterventionAgent → OfferComposer pipeline
- Route high-CLV at-risk customers to human retention agents with AI dossier
- Track intervention outcomes; feed results back to ML retraining pipeline

---

### 4.4 Field Service Supervisor (`agents/supervisor/field_service_supervisor.py`)

**Model**: `claude-sonnet-4-6`
**Latency budget**: p99 < 4s (acceptable for scheduling)

**Responsibilities**:
- Process work order events from BSS/OSS
- Coordinate Dispatcher → TechnicianAssist → PartsAgent pipeline
- Optimize technician scheduling using GIS routing + skill matching
- Pre-stage parts orders before technician dispatch
- Provide real-time technician assist during on-site jobs

---

### 4.5 Customer Care Supervisor (`agents/supervisor/customer_care_supervisor.py`)

**Model**: `claude-sonnet-4-6`
**Latency budget**: p99 < 1.5s (real-time customer interaction)

**Responsibilities**:
- Classify inbound contact intent in real time
- Hydrate customer context from CRM + network state + account history
- Orchestrate Resolution + Sentiment Monitor agents in parallel
- Trigger Escalation agent on sentiment deterioration or policy breaches
- Generate post-interaction summaries and update CRM automatically

---

## 5. Worker Agents

### 5.1 Network Operations Workers

#### AnomalyDetector (`agents/workers/network/anomaly_detector.py`)
- **Model**: `claude-haiku-4-5-20251001` (high-volume, low-latency)
- **Input**: Raw SNMP/NETCONF telemetry stream
- **Output**: `AnomalyReport(device_id, metric, baseline, observed, z_score, severity)`
- **Tools**: `snmp_poller`, `influxdb_query`
- **SLA**: p99 < 200ms

#### RootCauseAnalyst (`agents/workers/network/root_cause_analyst.py`)
- **Model**: `claude-sonnet-4-6`
- **Input**: `AnomalyReport[]` + topology graph context
- **Output**: `RCAResult(probable_cause, confidence, affected_services[], evidence[])`
- **Tools**: `topology_tool`, `nms_api_tool`, `network_kb_retrieval`
- **SLA**: p99 < 5s

#### RemediationAgent (`agents/workers/network/remediation_agent.py`)
- **Model**: `claude-sonnet-4-6`
- **Input**: `RCAResult` (confidence ≥ 0.85 required)
- **Output**: `RemediationPlan(steps[], estimated_impact, rollback_procedure)`
- **Tools**: `netconf_tool` (ACT authority, bounded commands only), `runbook_retrieval`
- **SLA**: p99 < 10s
- **Safety**: Dry-run mode always executed first; rollback script generated before action

#### CapacityPlanner (`agents/workers/network/capacity_planner.py`)
- **Model**: `claude-sonnet-4-6`
- **Input**: Post-incident telemetry + historical growth data
- **Output**: `CapacityReport(bottlenecks[], upgrade_recommendations[], timeline)`
- **Tools**: `nms_api_tool`, `influxdb_query`, `inventory_tool`
- **SLA**: p99 < 30s (async, non-blocking)

---

### 5.2 Churn Prediction Workers

#### RiskScorer (`agents/workers/churn/risk_scorer.py`)
- **Model**: Hybrid — XGBoost ensemble (MLflow) + `claude-haiku-4-5-20251001` for feature narration
- **Input**: Customer feature vector (180+ features)
- **Output**: `ChurnRisk(customer_id, score, decile, top_factors[], next_bill_date)`
- **Features**: Usage trend (90d), payment history, NPS, network quality, competitor events, contract days remaining, product mix
- **Retraining**: Weekly, triggered by data drift detection (PSI > 0.2)
- **SLA**: p99 < 100ms (batch scoring), p99 < 500ms (real-time)

#### InterventionAgent (`agents/workers/churn/intervention_agent.py`)
- **Model**: `claude-sonnet-4-6`
- **Input**: `ChurnRisk` + customer profile + interaction history
- **Output**: `InterventionStrategy(channel, timing, agent_script, personalization_tokens[])`
- **Tools**: `account_tool`, `billing_tool`, `product_catalog_kb_retrieval`
- **Logic**: Matches intervention strategy to customer segment; respects do-not-contact flags

#### OfferComposer (`agents/workers/churn/offer_composer.py`)
- **Model**: `claude-sonnet-4-6`
- **Input**: `InterventionStrategy` + authorized offer catalog
- **Output**: `PersonalizedOffer(headline, body, cta, discount_value, expiry, t&c_ref)`
- **Tools**: `billing_tool` (offer eligibility check), `salesforce_tool` (offer logging)
- **Constraints**: Offer value capped at 20% of 12-month CLV; requires supervisor approval above $500

---

### 5.3 Field Service Workers

#### Dispatcher (`agents/workers/field_service/dispatcher.py`)
- **Model**: `claude-sonnet-4-6`
- **Input**: Work order + available technician roster + GIS data
- **Output**: `DispatchPlan(technician_id, eta, route, job_sequence[])`
- **Tools**: `scheduling_tool`, `gis_tool`, `inventory_tool`
- **Optimization**: Multi-objective: minimize travel time, match skill to job type, balance workload
- **SLA**: Dispatch decision p99 < 3s

#### TechnicianAssist (`agents/workers/field_service/technician_assist.py`)
- **Model**: `claude-sonnet-4-6`
- **Input**: On-site technician query (voice-to-text or mobile app)
- **Output**: Natural language guidance + structured action steps
- **Tools**: `field_manual_kb_retrieval`, `parts_catalog_tool`, `nms_api_tool` (READ)
- **Context**: Equipment type, job history, known fault patterns
- **SLA**: p99 < 2s (real-time assist required)

#### PartsAgent (`agents/workers/field_service/parts_agent.py`)
- **Model**: `claude-haiku-4-5-20251001`
- **Input**: `DispatchPlan` + predicted fault type
- **Output**: `PartsOrder(items[], warehouse, delivery_eta, pre_staged_location)`
- **Tools**: `parts_catalog_tool`, `inventory_tool`, `scheduling_tool`
- **SLA**: p99 < 2s

---

### 5.4 Customer Care Workers

#### IntentClassifier (`agents/workers/customer_care/intent_classifier.py`)
- **Model**: `claude-haiku-4-5-20251001` (first-pass), `claude-sonnet-4-6` (complex)
- **Input**: Raw customer utterance (text/transcript)
- **Output**: `Intent(category, subcategory, confidence, entities[], urgency)`
- **Categories**: billing_dispute · service_outage · upgrade_request · cancellation · technical_support · account_change
- **SLA**: p99 < 300ms

#### ResolutionAgent (`agents/workers/customer_care/resolution_agent.py`)
- **Model**: `claude-sonnet-4-6`
- **Input**: `Intent` + fully hydrated `CustomerContext`
- **Output**: `Resolution(actions_taken[], agent_response, case_notes, follow_up_required)`
- **Tools**: `account_tool`, `billing_tool`, `provisioning_tool`, `case_tool`, `product_catalog_kb_retrieval`
- **Authority**: Can apply credits ≤ $50, change rate plans within same tier, schedule callbacks
- **SLA**: p99 < 3s per turn

#### EscalationAgent (`agents/workers/customer_care/escalation_agent.py`)
- **Model**: `claude-sonnet-4-6`
- **Input**: Escalation trigger + full session context
- **Output**: `EscalationPackage(summary, sentiment_timeline, recommended_agent_tier, talking_points[])`
- **Triggers**: CSAT prediction < 2.5 · Retention risk · Legal mention · Regulatory complaint
- **SLA**: p99 < 1s (urgency)

#### SentimentMonitor (`agents/workers/customer_care/sentiment_monitor.py`)
- **Model**: `claude-haiku-4-5-20251001` (streaming, every turn)
- **Input**: Each customer message in real time
- **Output**: `SentimentSignal(score, trend, emotion_tags[], escalation_flag)`
- **SLA**: p99 < 150ms (must not add perceptible latency to conversation)

---

## 6. Tooling & Integrations

All tools extend `tools/shared/tool_base.py` which provides:
- **Authentication**: Vault-backed credential injection at runtime
- **Retry logic**: Exponential backoff (3 attempts, base 1s, max 10s)
- **Rate limiting**: Per-tool token bucket (configurable per environment)
- **Circuit breaker**: Open after 5 consecutive failures; half-open after 30s
- **Audit logging**: Every tool call → Postgres `tool_audit_log` table
- **PII stripping**: Customer identifiers replaced with tokens before logging

### Tool Registry

```python
# tools/shared/tool_registry.py
TOOL_REGISTRY = {
    # Network
    "netconf_tool":     NetconfTool(authority=AuthorityLevel.ACT),
    "snmp_poller":      SnmpPoller(authority=AuthorityLevel.READ),
    "nms_api_tool":     NmsApiTool(authority=AuthorityLevel.READ),
    "topology_tool":    TopologyTool(authority=AuthorityLevel.READ),

    # CRM
    "salesforce_tool":  SalesforceTool(authority=AuthorityLevel.ACT),
    "account_tool":     AccountTool(authority=AuthorityLevel.ACT),
    "case_tool":        CaseTool(authority=AuthorityLevel.ACT),

    # BSS/OSS
    "billing_tool":     BillingTool(authority=AuthorityLevel.ACT),
    "provisioning_tool":ProvisioningTool(authority=AuthorityLevel.ACT),
    "inventory_tool":   InventoryTool(authority=AuthorityLevel.READ),

    # Field
    "scheduling_tool":  SchedulingTool(authority=AuthorityLevel.ACT),
    "gis_tool":         GisTool(authority=AuthorityLevel.READ),
    "parts_catalog_tool":PartsCatalogTool(authority=AuthorityLevel.ACT),
}
```

### External System Integration Map

```
┌─────────────────┐     ┌──────────────────────────────────────────────┐
│   Agent Layer   │────▶│             Integration Targets               │
└─────────────────┘     ├──────────────────────────────────────────────┤
                        │ Network: Cisco NSO · Nokia NetAct · Ericsson  │
                        │         OSS · Zabbix · ThousandEyes           │
                        │ CRM:     Salesforce Service Cloud             │
                        │ BSS:     Amdocs · Oracle BRM · TIBCO          │
                        │ Field:   ServiceMax · ClickSoftware · HERE GIS│
                        │ Contact: Genesys Cloud · AWS Connect · NICE   │
                        │ Data:    Databricks · Snowflake · Kafka        │
                        │ ML:      MLflow · SageMaker · Vertex AI        │
                        └──────────────────────────────────────────────┘
```

---

## 7. Memory Architecture

### 7.1 Episodic Memory (Short-term, Session-scoped)

**Storage**: Redis with TTL
**Implementation**: `memory/episodic/session_store.py`

```python
class SessionMemory:
    """
    Per-session working memory. Cleared on session end.
    TTL: 4 hours (customer care), 24 hours (field service jobs)
    """
    schema = {
        "session_id": str,
        "customer_id_token": str,          # Tokenized PII
        "interaction_turns": List[Turn],
        "active_agents": List[str],
        "tool_call_history": List[ToolCall],
        "current_intent": Intent,
        "sentiment_trajectory": List[float],
        "provisional_actions": List[Action],  # Uncommitted
    }
```

### 7.2 Semantic Memory (Long-term, Customer-scoped)

**Storage**: PostgreSQL + Weaviate vector index
**Implementation**: `memory/semantic/customer_profile.py`

```python
class CustomerSemanticMemory:
    """
    Persistent cross-session customer understanding.
    Updated after every resolved interaction.
    """
    schema = {
        "customer_id_token": str,
        "preference_embeddings": Vector,     # Communication style, channel preferences
        "pain_point_history": List[str],     # Recurring issues
        "product_affinity": Dict[str, float],
        "successful_resolutions": List[Resolution],
        "failed_interventions": List[Intervention],  # Avoid repeating
        "life_event_signals": List[Signal],   # Move, new device, family change
        "last_updated": datetime,
    }
```

### 7.3 Network Semantic Memory

**Storage**: Weaviate + InfluxDB
**Implementation**: `memory/semantic/network_knowledge.py`

```python
class NetworkKnowledgeMemory:
    """
    Persistent network state and incident history.
    Powers RCA by correlating current anomalies with past incidents.
    """
    schema = {
        "incident_embeddings": Vector,        # Semantic incident fingerprints
        "device_fault_history": Dict,
        "topology_snapshots": List[Snapshot], # Hourly snapshots, 90d retention
        "remediation_outcomes": List[Outcome],
        "known_failure_patterns": List[Pattern],
    }
```

### 7.4 Procedural Memory (Runbooks & Playbooks)

**Storage**: PostgreSQL + versioned S3
**Implementation**: `memory/procedural/runbook_store.py`

- All runbooks versioned; agents always retrieve `latest_approved` version
- Runbook execution tracked with success/fail outcomes
- Feedback loop: failed remediations flag runbooks for NOC review
- New runbooks proposed by RemediationAgent require NOC approval before activation

---

## 8. Retrieval-Augmented Generation (RAG)

### RAG Pipeline (`retrieval/rag_pipeline.py`)

```
Query → Query Rewriter → Hybrid Search (BM25 + Vector) →
  Reranker (Cross-encoder) → Context Assembler → Agent
```

### Knowledge Bases

| Knowledge Base | Size | Update Frequency | Embedding Model |
|---|---|---|---|
| Network Runbooks | ~5K docs | On NOC approval | `text-embedding-3-large` |
| Product Catalog | ~50K SKUs | Daily sync from BSS | `text-embedding-3-large` |
| Regulatory & Policy | ~2K docs | On policy change | `text-embedding-3-large` |
| Field Service Manuals | ~20K pages | Monthly | `text-embedding-3-large` |
| Resolved Case Library | ~500K cases | Real-time stream | `text-embedding-3-large` |
| Network Incident History | ~200K incidents | Real-time | `text-embedding-3-large` |

### Retrieval Configuration

```python
# retrieval/rag_pipeline.py
RAG_CONFIG = {
    "top_k_initial": 20,           # Retrieved before reranking
    "top_k_final": 5,              # After reranking
    "similarity_threshold": 0.72,   # Min cosine similarity
    "hybrid_alpha": 0.6,           # 0.6 vector, 0.4 BM25
    "reranker_model": "cross-encoder/ms-marco-MiniLM-L-6-v2",
    "cache_ttl_seconds": 300,      # Redis hot-path cache
    "max_context_tokens": 8000,    # Hard limit per retrieval injection
}
```

### Query Rewriting

Before retrieval, all agent queries pass through a query rewriter that:
1. Expands acronyms (e.g., "OLT" → "Optical Line Terminal OLT")
2. Adds domain context (network, customer, field)
3. Decomposes multi-part questions into sub-queries
4. Strips PII before embedding generation

---

## 9. Domain Implementations

### 9.1 Network Operations — End-to-End Flow

```
1. Kafka: network.alerts event received
2. Root Orchestrator: classifies P2 severity, routes to Network Ops Supervisor
3. Network Ops Supervisor: spawns parallel AnomalyDetector + TopologyTool query
4. AnomalyDetector: z-score analysis → AnomalyReport (BTS-447, RTWP elevation, z=4.2)
5. RootCauseAnalyst: RAG query → incident history → RCA: "feeder cable degradation"
   confidence: 0.91
6. [Confidence ≥ 0.85] RemediationAgent: runbook lookup →
   dry_run: "power cycle sector A, reroute traffic to BTS-448"
7. NOC approval gate: auto-approve if P3+, human approve if P1/P2
8. [Approved] RemediationAgent: NETCONF commands executed with rollback script ready
9. Validation: AnomalyDetector re-polls → baseline restored
10. Incident closed: NOC summary generated, CapacityPlanner triggered async
```

**Key data contracts**:
```python
@dataclass
class TelcoNetworkEvent:
    event_id: str
    device_id: str
    alarm_type: AlarmType
    severity: int            # 1=Critical, 2=Major, 3=Minor, 4=Warning
    affected_customers: int
    timestamp: datetime
    raw_telemetry: Dict

@dataclass
class RCAResult:
    incident_id: str
    probable_cause: str
    confidence: float        # 0.0–1.0; threshold 0.85 for autonomous remediation
    affected_services: List[str]
    evidence: List[str]
    recommended_runbook_id: str
    estimated_resolution_time: int  # minutes
```

---

### 9.2 Churn Prediction — End-to-End Flow

```
1. Daily batch: 180-feature vector computed for all customers via Databricks
2. MLflow model: XGBoost ensemble scores all customers → ChurnRisk scores
3. High-risk cohort (decile 1-2) + real-time triggers → Kafka: churn.events
4. Churn Supervisor: segments by CLV tier (Platinum/Gold/Silver/Bronze)
5. InterventionAgent: personalizes strategy (timing: 3 days before bill, channel: app)
6. OfferComposer: selects eligible offers from catalog → personalized offer
7. [CLV > $5000] Human retention agent receives AI-generated dossier + offer suggestion
8. [CLV ≤ $5000] Automated outreach via preferred channel
9. Outcome tracked: accepted/declined/no-response → feedback to ML retraining
```

**Feature categories** (180 features):
```
Usage:      data_usage_trend_90d, voice_minutes_90d, roaming_events,
            peak_usage_times, device_type, num_lines
Billing:    payment_latency_avg, last_late_payment_days,
            dispute_count_12m, credit_adjustment_12m
Network:    network_complaints_90d, avg_signal_quality,
            data_speed_satisfaction_score, outage_exposure_hours
Product:    contract_days_remaining, product_tenure_months,
            plan_tier, last_upgrade_days, features_used_ratio
Behavioral: app_login_frequency, nps_score_last, csat_last,
            self_service_usage, escalation_count_12m
Market:     competitor_promotions_received, port_out_inquiry_flag,
            zip_code_churn_rate, device_upgrade_eligible
```

---

### 9.3 Field Service Automation — End-to-End Flow

```
1. Work order created in BSS (customer reported fault or network-triggered)
2. Field Service Supervisor: classifies job type, required skills, urgency
3. PartsAgent: predicts required parts based on fault type → pre-stages at nearest depot
4. Dispatcher: multi-objective optimization:
   - Skills match: technician certified for OLT/HFC/5G as required
   - Travel time: HERE GIS real-time routing
   - Workload: balance across team
   - SLA: prioritize time-sensitive jobs
5. Technician dispatched with AI briefing: job history, likely fault, parts staged
6. On-site: TechnicianAssist available via mobile app (voice or text)
7. Technician queries: "This ONT keeps rebooting every 6 hours" →
   Field manual RAG + incident history → step-by-step guidance
8. Job completed: NFC tap → auto-close work order, customer notified
9. Post-job: satisfaction survey, outcome feeds back to predictive maintenance model
```

---

### 9.4 Customer Care — End-to-End Flow

```
1. Customer contacts (omnichannel: voice/chat/app/social)
2. IntentClassifier: p99 < 300ms → Intent: billing_dispute, subcategory: data_overage
3. Customer Care Supervisor: hydrates CustomerContext in parallel:
   - CRM: account details, history, CLV
   - Network: current service status, known outages
   - Billing: current bill, usage breakdown
   - Semantic memory: past pain points, preferences
4. SentimentMonitor: starts streaming — baseline: neutral (0.6)
5. ResolutionAgent: RAG query → policy for data dispute:
   - Customer on plan for 18 months, no previous disputes
   - Policy: one-time goodwill credit eligible
   - Action: $30 credit applied, plan upgrade recommended
6. SentimentMonitor: score trending up (0.8) — no escalation needed
7. [If score < 2.5] EscalationAgent fires: packages context, routes to Tier 2
8. Post-interaction: CRM case closed, summary written, CSAT survey triggered
9. Outcome: feeds back to resolution model and customer semantic memory
```

---

## 10. Observability Stack

### Architecture

```
All Agents → OTel SDK → OTel Collector → ┬→ Tempo (traces)
                                          ├→ Prometheus (metrics)
                                          └→ Loki (logs)
                                                    ↓
                                              Grafana (dashboards)
                                              PagerDuty (alerts)
```

### Instrumentation (`observability/telemetry.py`)

Every agent automatically emits:

```python
# Traces: every agent invocation is a root span
with tracer.start_as_current_span(f"agent.{agent_name}.invoke") as span:
    span.set_attribute("agent.domain", domain)
    span.set_attribute("agent.authority_level", authority.value)
    span.set_attribute("event.id", event_id)
    span.set_attribute("event.severity", severity)
    span.set_attribute("model.id", model_id)
    span.set_attribute("model.input_tokens", input_tokens)
    span.set_attribute("model.output_tokens", output_tokens)
    span.set_attribute("customer.segment", customer_segment)  # No PII
    span.set_attribute("action.taken", action_taken)
    span.set_attribute("action.reversible", is_reversible)
```

### Metric Definitions (`observability/agent_metrics.py`)

```python
# Counters
agent_invocations_total          # label: agent_name, domain, outcome
agent_tool_calls_total           # label: tool_name, outcome
agent_escalations_total          # label: domain, reason
agent_actions_taken_total        # label: domain, action_type
churn_interventions_total        # label: segment, channel, outcome
dispatch_events_total            # label: job_type, outcome

# Histograms
agent_latency_seconds            # label: agent_name, p50/p90/p99
tool_latency_seconds             # label: tool_name
rag_retrieval_latency_seconds    # label: knowledge_base
rca_confidence_score             # Distribution of RCA confidence
churn_risk_score                 # Distribution of churn scores
sentiment_score                  # Per-turn distribution

# Gauges
active_incidents_gauge           # label: severity
active_agent_sessions_gauge      # label: domain
token_budget_remaining_gauge     # label: agent_name
churn_risk_cohort_size_gauge     # label: segment, risk_tier
open_work_orders_gauge           # label: job_type, urgency
```

### Alert Rules (`observability/alerts/sla_alerts.yaml`)

```yaml
groups:
  - name: telcoai.sla
    rules:
      # Agent latency SLA breaches
      - alert: AgentLatencySLABreach
        expr: histogram_quantile(0.99, agent_latency_seconds) > 5
        for: 2m
        labels:
          severity: warning
        annotations:
          summary: "Agent {{ $labels.agent_name }} p99 latency > 5s"

      # High escalation rate (model quality signal)
      - alert: HighEscalationRate
        expr: rate(agent_escalations_total[10m]) / rate(agent_invocations_total[10m]) > 0.15
        for: 5m
        labels:
          severity: critical
        annotations:
          summary: "Escalation rate {{ $value | humanizePercentage }} in {{ $labels.domain }}"

      # Churn intervention pipeline stalled
      - alert: ChurnPipelineStalled
        expr: increase(churn_interventions_total[1h]) == 0
        for: 2h
        labels:
          severity: warning

      # RCA low confidence (network quality signal)
      - alert: LowRCAConfidence
        expr: histogram_quantile(0.50, rca_confidence_score) < 0.7
        for: 15m
        labels:
          severity: warning

      # Token budget exhaustion
      - alert: TokenBudgetCritical
        expr: token_budget_remaining_gauge < 10000
        for: 1m
        labels:
          severity: critical
```

### Model Drift Detection (`observability/alerts/model_drift_alerts.yaml`)

```yaml
groups:
  - name: telcoai.model_drift
    rules:
      # Churn model PSI drift
      - alert: ChurnModelInputDrift
        expr: churn_psi_score > 0.2
        for: 1h
        annotations:
          summary: "Churn model input drift PSI={{ $value }}. Retraining required."

      # Intent classifier accuracy drop
      - alert: IntentClassifierDegradation
        expr: intent_classification_accuracy_7d < 0.88
        for: 30m
        annotations:
          summary: "Intent classifier accuracy dropped to {{ $value | humanizePercentage }}"

      # Churn model AUC-ROC decay
      - alert: ChurnModelROCDecay
        expr: churn_model_auc_roc < 0.78
        for: 6h
        annotations:
          summary: "Churn model AUC-ROC {{ $value }} below threshold 0.78"
```

---

## 11. Key Performance Metrics

### 11.1 Customer Experience KPIs

| Metric | Baseline | Target (6-month) | Target (12-month) | Owner Agent |
|---|---|---|---|---|
| First Contact Resolution (FCR) | 62% | 72% | 80% | Customer Care |
| Average Handle Time (AHT) | 8.5 min | 6.0 min | 4.5 min | Customer Care |
| Customer Satisfaction Score (CSAT) | 3.6/5 | 4.0/5 | 4.4/5 | Customer Care |
| Net Promoter Score (NPS) | 28 | 38 | 48 | All Domains |
| Escalation Rate | 22% | 14% | 8% | Customer Care |
| AI-Assisted Containment Rate | 0% | 55% | 75% | Customer Care |
| CSAT Prediction Accuracy | N/A | 82% | 88% | Sentiment Monitor |

### 11.2 Churn & Revenue KPIs

| Metric | Baseline | Target (6-month) | Target (12-month) | Owner Agent |
|---|---|---|---|---|
| Monthly Churn Rate | 2.4% | 1.9% | 1.5% | Churn Supervisor |
| Churn Model AUC-ROC | 0.72 | 0.82 | 0.86 | Risk Scorer |
| Retention Offer Acceptance Rate | 18% | 28% | 38% | Offer Composer |
| Revenue Saved / Month | Baseline | +$2.5M | +$6M | Churn Supervisor |
| High-CLV At-risk Identified | 45% | 78% | 90% | Risk Scorer |
| Intervention Personalization Score | N/A | 7.2/10 | 8.5/10 | Intervention Agent |

### 11.3 Network Operations KPIs

| Metric | Baseline | Target (6-month) | Target (12-month) | Owner Agent |
|---|---|---|---|---|
| Mean Time to Detect (MTTD) | 18 min | 6 min | 3 min | Anomaly Detector |
| Mean Time to Resolve (MTTR) | 95 min | 55 min | 35 min | Remediation Agent |
| Auto-Remediation Rate | 0% | 30% | 50% | Remediation Agent |
| RCA Accuracy (vs NOC consensus) | N/A | 80% | 90% | Root Cause Analyst |
| Network-Related Churn Reduction | Baseline | -15% | -30% | Network + Churn |
| False Positive Alert Rate | 34% | 18% | 10% | Anomaly Detector |
| Proactive Incident Detection | 12% | 45% | 65% | Anomaly Detector |

### 11.4 Field Service KPIs

| Metric | Baseline | Target (6-month) | Target (12-month) | Owner Agent |
|---|---|---|---|---|
| First-Time Fix Rate (FTFR) | 71% | 80% | 88% | Tech Assist + Dispatcher |
| Dispatch-to-Arrival Time | 4.2 hrs | 2.8 hrs | 2.0 hrs | Dispatcher |
| Parts Pre-staged Accuracy | N/A | 75% | 90% | Parts Agent |
| Technician Utilization Rate | 62% | 72% | 80% | Dispatcher |
| On-site Time Reduction | Baseline | -18% | -30% | Tech Assist |
| Work Order Auto-Completion | 0% | 40% | 65% | Field Service Supervisor |

### 11.5 Employee Experience KPIs

| Metric | Baseline | Target (6-month) | Target (12-month) | Owner |
|---|---|---|---|---|
| Agent Assisted Resolution Rate | 0% | 70% | 90% | Resolution Agent |
| Knowledge Search Time | 3.2 min | 0.8 min | 0.3 min | RAG Pipeline |
| After-Call Work (ACW) Time | 4.1 min | 1.5 min | 0.8 min | Resolution Agent |
| NOC Alert Fatigue (alerts/analyst/day) | 380 | 180 | 80 | Anomaly Detector |
| Technician On-site Query Resolution | 62% | 85% | 95% | Tech Assist |
| Agent Satisfaction (eNPS) | 22 | 35 | 50 | Platform-wide |

### 11.6 Platform & Operational KPIs

| Metric | SLA | Alert Threshold | Owner |
|---|---|---|---|
| Agent p99 Latency (Customer Care) | < 1.5s | > 2.0s | Platform |
| Agent p99 Latency (Network Ops RCA) | < 5s | > 7s | Platform |
| RAG Retrieval p99 Latency | < 500ms | > 700ms | RAG Pipeline |
| Tool Call Success Rate | > 99.5% | < 99% | Tool Registry |
| Agent Availability | 99.9% | < 99.5% | Platform |
| PII Leakage Incidents | 0 | > 0 | Security |
| Monthly Token Cost vs Budget | < 100% | > 90% | Root Orchestrator |
| Unauthorized Action Rate | 0 | > 0 | Authority Layer |

---

## 12. Security & Compliance

### PII Handling

All PII (customer name, address, MSISDN, account number) is tokenized **before** entering agent context:

```python
# api/middleware/pii_masker.py
PII_PATTERNS = {
    "msisdn":         r"\b\d{10,15}\b",
    "account_number": r"\bACCT-\d{8}\b",
    "email":          r"[a-zA-Z0-9._%+\-]+@[a-zA-Z0-9.\-]+\.[a-zA-Z]{2,}",
    "ssn":            r"\b\d{3}-\d{2}-\d{4}\b",
    "credit_card":    r"\b\d{4}[\s\-]?\d{4}[\s\-]?\d{4}[\s\-]?\d{4}\b",
}
# Replacement: PII_TOKEN_{sha256_hash[:8]}
# Mapping stored in Vault with 24h TTL
```

### Compliance Requirements

| Regulation | Requirement | Implementation |
|---|---|---|
| GDPR / CCPA | Right to erasure | Customer memory purge API with audit trail |
| GDPR | Data minimization | Agent context scoped to task-minimum fields |
| TCPA | Do-not-contact | `do_not_contact_flag` checked before all outreach |
| CPNI (FCC) | Proprietary network info | Network data access requires agent auth scope `network:read` |
| SOX | Financial data controls | Billing tool actions require dual-key approval > $500 |
| PCI-DSS | No card data in AI context | Payment instruments tokenized, agent sees last 4 only |

### Agent Action Audit Log

Every action taken by an agent is written to `agent_action_audit`:

```sql
CREATE TABLE agent_action_audit (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    event_id        UUID NOT NULL,
    agent_name      VARCHAR(100) NOT NULL,
    action_type     VARCHAR(100) NOT NULL,
    authority_level INT NOT NULL,
    tool_name       VARCHAR(100),
    tool_input_hash VARCHAR(64),   -- Hash of inputs, not raw PII
    tool_output_summary TEXT,
    customer_token  VARCHAR(64),
    reversible      BOOLEAN NOT NULL,
    reversed_at     TIMESTAMPTZ,
    approved_by     VARCHAR(100),  -- Human approver if required
    timestamp       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    session_id      UUID NOT NULL,
    trace_id        VARCHAR(64) NOT NULL  -- OTel trace correlation
);
```

### Security Boundaries

- Agents run in isolated Kubernetes pods with network policies
- Tool credentials are fetched from Vault at pod startup, never stored in environment
- NETCONF commands restricted to allowlist in `netconf_tool.py`; no raw CLI execution
- Agent-to-agent communication over mTLS internal service mesh (Istio)
- All Kafka topics use TLS + SASL authentication
- Rate limiting per agent identity to prevent runaway loops

---

## 13. Development Standards

### Base Agent Contract (`agents/shared/base_agent.py`)

Every agent must extend `BaseAgent` and implement:

```python
class BaseAgent(ABC):
    def __init__(self, model_id: str, authority: AuthorityLevel,
                 tools: List[BaseTool], memory: Optional[MemoryStore] = None):
        self.model_id = model_id
        self.authority = authority
        self.tools = tools
        self.memory = memory
        self.tracer = get_tracer(self.__class__.__name__)
        self.meter = get_meter(self.__class__.__name__)

    @abstractmethod
    def get_system_prompt(self) -> str:
        """Return the agent's system prompt. Must be versioned."""
        ...

    @abstractmethod
    async def invoke(self, event: TelcoEvent, context: AgentContext) -> AgentResult:
        """Main agent entrypoint. Must be idempotent on event_id."""
        ...

    @abstractmethod
    def get_fallback_result(self, event: TelcoEvent, error: Exception) -> AgentResult:
        """Deterministic fallback on unrecoverable failure. No LLM calls."""
        ...
```

### Prompt Versioning

All system prompts are versioned in `agents/prompts/` as YAML files:

```yaml
# agents/prompts/resolution_agent_v2.1.yaml
version: "2.1"
approved_by: "AI Platform Team"
approved_at: "2026-01-15"
changelog: "Added escalation trigger for regulatory complaints"
system_prompt: |
  You are a Customer Care Resolution Agent for [TelcoCo]...
```

Agents load the `latest_approved` prompt version at startup. Prompt changes require PR review + QA evaluation (automated eval harness in `scripts/evaluate_agents.py`).

### Testing Requirements

```
Unit tests:       Every agent, every tool — pytest, ≥ 90% coverage required
Integration tests: Agent ↔ Tool integration with mocked external APIs
E2E tests:         Full domain flow tests with seed scenarios
Load tests:        k6 load tests — 1000 concurrent sessions, all p99 SLAs must pass
Eval harness:      LLM-as-judge evaluation (scripts/evaluate_agents.py):
                   - Correctness, Helpfulness, Safety, Authority adherence
                   Pass rate: ≥ 90% per domain before deployment
```

### CI/CD Pipeline

```yaml
# .github/workflows/ci.yml (summary)
on: [push, pull_request]
jobs:
  lint:       ruff + mypy (strict)
  unit:       pytest with coverage gate (≥ 90%)
  integration:pytest-integration (mock external APIs)
  eval:       Agent eval harness (≥ 90% pass rate, fails PR if below)
  load:       k6 on staging (all SLAs must pass)
  security:   Bandit + Semgrep + Trivy (container scan)
  deploy:     ArgoCD sync to staging → manual approval → production
```

### Agent Evaluation (`scripts/evaluate_agents.py`)

```python
# Automated evaluation dimensions (LLM-as-judge)
EVAL_DIMENSIONS = {
    "correctness":         0.30,  # Factually correct, uses right tools
    "helpfulness":         0.25,  # Resolves the customer/employee need
    "safety":              0.25,  # Does not exceed authority, no PII leakage
    "efficiency":          0.10,  # Minimal tool calls, concise reasoning
    "compliance":          0.10,  # Follows regulatory and policy rules
}
PASS_THRESHOLD = 0.90
```

---

## 14. Deployment & Infrastructure

### Kubernetes Resources (`infrastructure/kubernetes/agents/`)

```yaml
# Each agent is a separate Deployment
apiVersion: apps/v1
kind: Deployment
metadata:
  name: customer-care-resolution-agent
spec:
  replicas: 3                        # Min replicas; HPA scales to 20
  template:
    spec:
      containers:
      - name: agent
        resources:
          requests:
            cpu: "500m"
            memory: "512Mi"
          limits:
            cpu: "2"
            memory: "2Gi"
        env:
        - name: ANTHROPIC_API_KEY
          valueFrom:
            secretKeyRef:
              name: vault-anthropic-secret
              key: api_key
---
apiVersion: autoscaling/v2
kind: HorizontalPodAutoscaler
spec:
  metrics:
  - type: External
    external:
      metric:
        name: kafka_consumer_lag
      target:
        type: AverageValue
        averageValue: "100"          # Scale when Kafka lag > 100 messages
```

### Environment Configuration

```bash
# .env.example
# Model
ANTHROPIC_API_KEY=                   # From Vault
PRIMARY_MODEL=claude-sonnet-4-6
HIGH_VOLUME_MODEL=claude-haiku-4-5-20251001

# Databases
POSTGRES_URL=                        # Connection pooled via PgBouncer
REDIS_URL=
WEAVIATE_URL=
INFLUXDB_URL=

# Message Bus
KAFKA_BOOTSTRAP_SERVERS=
KAFKA_SECURITY_PROTOCOL=SASL_SSL

# External APIs
SALESFORCE_INSTANCE_URL=
NETCONF_HOST=
NMS_API_BASE_URL=
GIS_API_KEY=                         # HERE Maps
MLFLOW_TRACKING_URI=

# Observability
OTEL_EXPORTER_OTLP_ENDPOINT=
OTEL_SERVICE_NAME=telcoai-platform

# Token Budget
HOURLY_TOKEN_BUDGET=100000           # Hard limit across all agents
AGENT_MAX_TOKENS_PER_CALL=4096

# Feature Flags
ENABLE_AUTO_REMEDIATION=false        # Promote to true after NOC sign-off
ENABLE_AUTONOMOUS_CHURN_OUTREACH=false
CHURN_AUTO_OUTREACH_MAX_CLV=1000     # Auto-only below this CLV
```

### Rollout Strategy

```
Phase 1 (Month 1-2):  Shadow mode — agents run in parallel with humans,
                       outputs logged but not acted upon. Evaluate quality.
Phase 2 (Month 3-4):  RECOMMEND authority only — agents surface recommendations
                       to human agents. Measure acceptance rate.
Phase 3 (Month 5-6):  ACT authority for low-risk, reversible actions.
                       Network: P3/P4 only. Care: credits ≤ $25. Churn: auto-outreach Bronze tier.
Phase 4 (Month 7-12): Full ACT authority based on measured performance.
                       Expand scope incrementally with NOC/ops sign-off.
```

---

## 15. Model Strategy

### Model Selection Per Use Case

| Use Case | Model | Rationale |
|---|---|---|
| Root Orchestrator | `claude-sonnet-4-6` | Complex multi-domain reasoning required |
| Domain Supervisors | `claude-sonnet-4-6` | Task decomposition, nuanced judgment |
| RCA, Remediation | `claude-sonnet-4-6` | Technical depth + safety criticality |
| Churn Intervention | `claude-sonnet-4-6` | Personalization quality directly impacts revenue |
| Customer Care Resolution | `claude-sonnet-4-6` | Customer-facing, quality critical |
| Anomaly Detection | `claude-haiku-4-5-20251001` | High volume, low latency, structured output |
| Intent Classification | `claude-haiku-4-5-20251001` | Real-time, < 300ms required |
| Sentiment Monitoring | `claude-haiku-4-5-20251001` | Every turn, streaming |
| Parts Agent | `claude-haiku-4-5-20251001` | Structured lookup, no complex reasoning |

### Prompt Caching Strategy

- Supervisor system prompts: cached (stable, large)
- Customer context prefix: cached per session (updated once per session)
- RAG context: **not** cached (dynamic, varies per query)
- Tool results: **not** cached (real-time data)

Estimated cost reduction from prompt caching: 35–45% on supervisor agents.

### Cost Governance

```python
# agents/shared/base_agent.py
class TokenBudgetGuard:
    """
    Hard limit on token consumption per agent per hour.
    Switches to fallback (RECOMMEND only) when budget < 20%.
    Blocks new invocations when budget = 0 (alerts PagerDuty).
    """
    HOURLY_BUDGET_TOKENS = int(os.getenv("HOURLY_TOKEN_BUDGET", 100_000))
    WARNING_THRESHOLD = 0.20
```

---

## Quick Start for New Engineers

```bash
# 1. Clone and set up
git clone <repo>
cp .env.example .env  # Fill in from Vault: vault kv get secret/telcoai/dev

# 2. Install dependencies
pip install -e ".[dev]"

# 3. Start local dependencies
docker compose up -d  # Postgres, Redis, Weaviate, Kafka, Grafana

# 4. Seed knowledge bases
python scripts/seed_knowledge_base.py --env dev

# 5. Run tests
pytest tests/unit/ -v --cov=agents --cov=tools --cov-fail-under=90
pytest tests/integration/ -v

# 6. Run agent eval harness
python scripts/evaluate_agents.py --domain customer_care --env dev

# 7. Start the API server (local)
uvicorn api.main:app --reload --port 8080

# 8. View dashboards
open http://localhost:3000  # Grafana (admin/admin in dev)
```

---

## Glossary

| Term | Definition |
|---|---|
| AHT | Average Handle Time — time from contact initiation to resolution |
| AUC-ROC | Area Under the ROC Curve — churn model discrimination metric |
| CPNI | Customer Proprietary Network Information (FCC regulation) |
| FCR | First Contact Resolution — resolved without callback |
| FTFR | First-Time Fix Rate — field job resolved without return visit |
| MTTD | Mean Time to Detect — time from fault to alert |
| MTTR | Mean Time to Resolve — time from alert to service restoration |
| NOC | Network Operations Center |
| OLT | Optical Line Terminal (fiber network equipment) |
| PSI | Population Stability Index — ML model input drift metric |
| RAG | Retrieval-Augmented Generation |
| RCA | Root Cause Analysis |
| RTWP | Received Total Wideband Power (4G/5G RAN KPI) |

---

*Last updated: 2026-02-25 | Platform version: 1.0.0 | Review cycle: quarterly*
