# Scalable Model Inference Platform

## Problem statement

Design a scalable inference service for models delivered by the ML team.

- Each model is delivered as a Docker image that serves inference at predefined HTTP endpoints.
- Multiple models, and multiple versions of each model, are hosted at the same time.
- Each model-version scales independently based on its own demand.

The platform supports classic ML models (on CPU or GPU) and LLMs, over synchronous HTTP, with an optional async path for long-running jobs.

### Design at a glance

```mermaid
flowchart LR
    C["Clients (apps, services, agents)"] -->|"sync HTTP: /models/{model}/{version}/..."| GW
    C -->|"async jobs"| Q

    REG[("Container registry: images from ML team")] --> PIPE["Deployment pipeline: scan, test, size, generate config"]
    PIPE -->|"PR to platform repo"| ARGO["Argo CD"]

    subgraph K8S["Kubernetes cluster (3 AZs)"]
        direction LR
        GW["Inference gateway (Istio + Gateway API)"]

        subgraph SERVE["KServe: one InferenceService per model-version"]
            direction TB
            P1["classic-cpu"]
            P2["classic-gpu"]
            P3["llm-gpu (vLLM-style runtime)"]
        end

        subgraph ASYNC["Async jobs"]
            direction TB
            Q[("Queue (SQS / Kafka)")]
            WK["Workers"]
            Q --> WK
        end

        subgraph SCALE["Autoscaling"]
            direction TB
            PODS["Pods: KEDA (Option B) or Knative KPA (Option A)"]
            KAR["Nodes: Karpenter"]
        end

        subgraph NODES["Node pools"]
            direction TB
            NCPU["CPU pool"]
            NGPU["GPU pool"]
        end
    end

    ARGO -->|"deploys"| SERVE
    REG -.->|"image pull"| NODES

    GW --> P1
    GW --> P2
    GW --> P3

    SERVE -.->|"load metrics"| PODS
    WK -.->|"queue length"| PODS
    PODS -.->|"pending pods"| KAR
    KAR --> NODES

    P1 -.->|"runs on"| NCPU
    P2 -.-> NGPU
    P3 -.-> NGPU
    WK -.-> NCPU
```

### Core design

The brief's statement that images are "capable of serving inference one by one" can be read two ways (see section 1, Serving behaviour). The design covers both:

- Each model-version is its own KServe InferenceService, so it is routed to and scaled independently.
- Pods scale on load (concurrent requests per pod), and nodes scale underneath with Karpenter.
- Option B (recommended): KServe standard mode with KEDA, as KServe recommends for production and LLMs.
- Option A: if a container can only process one request at a time, KServe's Knative mode enforces that limit with its queue-proxy.

Clients choose the model-version they use, so new versions are released alongside old ones rather than with a canary rollout.

### Key design decisions

|Decision|Reason|
|---|---|
|Kubernetes + KServe as the core|Open source and cloud-agnostic|
|One InferenceService per model-version|Independent scaling and a stable address per version|
|Clients request a specific model-version (`/models/{model}/{version}/...`)|A client's version only changes when the client changes it|
|New versions are deployed alongside old ones|Multiple models and versions run at the same time|
|Workload profiles (`classic-cpu`, `classic-gpu`, `llm-gpu`) set by the platform|Default settings per workload type. The ML team only provides the image|
|Deployment pipeline load-tests each image|Resources and capacity per pod are measured|
|Everything in Git: Terraform with Atlantis for infrastructure, Argo CD for the cluster|Reviewed changes, audit trail, rollback by revert|
|Open-source observability (Prometheus, Grafana, Loki, Tempo, Alloy)|Same stack on any cloud, SLOs per model-version|

### How this document is organised

1. Assumptions
2. Architecture: request flow, serving options, scaling, workload profiles, resiliency
3. Infrastructure toolkit
4. Monitoring and observability
5. Operations: releasing new model versions and updating the platform

## 1. Assumptions

The brief leaves several details open. These are my assumptions.

#### Images and handover

- The ML team provides only a Docker image, in a container registry the platform can read from. The platform copies images into its own registry (ECR).
- How images are built is owned by the ML team and is out of scope.
- Each version has a unique, immutable tag (`model-a:v3`), and the platform deploys by image digest.
- Images are scanned and signed by the platform when they arrive.

#### What the image provides

- The container listens on a known port (from the image's `EXPOSE`, or `8080` by default).
- Each image has one or more predefined inference endpoints (e.g. `/inference/1`, `/inference/2`). All endpoints are served by the same container, so they scale together.
- A health endpoint exists (e.g. `/health`). If not, the platform uses a TCP check on the port.
- Containers log to stdout and shut down cleanly on SIGTERM.

#### Serving behaviour

The brief says the images are _"capable of serving inference one by one at predefined HTTP endpoints"_. This can be read two ways:

- My reading: each model serves its own requests independently, i.e. a request for a model-version is handled only by that model-version. The brief doesn't say how many requests a container can process at the same time, so this is measured per image by load testing. Option B is built on this reading.
- Other reading: each container can only process one request at a time. Option A covers this reading and enforces that limit.

In both cases:

- The unit of scaling is the model-version. Endpoints within an image don't scale separately.
- All model-versions stay live (`minReplicas ≥ 1`).

#### Routing

- The brief doesn't say how a version is selected. Clients request a specific model-version in the URL, and the platform routes to it.

#### Onboarding

- Each new model is onboarded once by the platform team, which records its owner, CPU or GPU, and latency target. Later versions inherit these, so they deploy from the image alone.

#### Environment

- AWS, one region, three availability zones. The core (Kubernetes, KServe, Istio, Argo CD) is cloud-agnostic.
- Two environments, dev and prod, each in its own AWS account.
- Requests are synchronous HTTP by default, with an async path for long-running jobs.
- Traffic varies by model, with both steady and spiky patterns.

## 2. Architecture

### 2.1 Request flow

```mermaid
flowchart LR
    C["Client"] -->|"HTTPS<br/>/models/model-a/v2/inference/2"| ALB["Load balancer + WAF<br/>(AWS ALB)<br/>TLS, request filtering"]
    ALB --> G["Inference gateway<br/>Istio + Gateway API<br/>auth, rate limits, timeouts<br/>routes on /models/{model}/{version}<br/>strips prefix, forwards the rest"]

    G -->|"/models/model-a/v1/*"| V1
    G -->|"/models/model-a/v2/*"| V2
    G -->|"/models/model-a/v3/*"| V3

    subgraph M1["image model-a:v1"]
        V1["model-a-v1<br/>InferenceService"]
        V1 --> P11["pod 1<br/>/inference/1, /2, /3"]
        V1 --> P12["pod 2<br/>/inference/1, /2, /3"]
    end

    subgraph M2["image model-a:v2"]
        V2["model-a-v2<br/>InferenceService"]
        V2 --> P21["pod 1<br/>/inference/1, /2, /3"]
        V2 --> P22["pod 2<br/>/inference/1, /2, /3"]
        V2 --> P23["pod N<br/>/inference/1, /2, /3"]
    end

    subgraph M3["image model-a:v3 (new)"]
        V3["model-a-v3<br/>InferenceService"]
        V3 --> P31["pod 1<br/>/inference/1, /2, /3"]
    end
```

A client sends a request to `/models/model-a/v2/inference/2`, and the request follows this process:

- At the edge an Application Load Balancer terminates TLS, applies WAF rules to block malformed or abusive traffic, and routes the request to the cluster.
- The Istio ingress gateway authenticates the caller, applies rate limits and timeouts, reads the model and version from the path, and routes to that model-version's InferenceService.
- The gateway removes the prefix (e.g. `/models/model-a/v2`) and forwards the rest of the path (e.g. `/inference/2`) unchanged.
- The request reaches a pod of the model-version.
- The model's own HTTP server inside the container handles `/inference/2`.
- The response returns along the same path.

### 2.2 Model serving: one InferenceService per model-version

Each model-version is deployed using its own KServe `InferenceService`. No change is made to the model's image. The image runs as a custom container, and KServe runs and manages it.

One `InferenceService` per version provides the following features:
- Independent scaling: each version scales on its own traffic, with its own limits.
- Stable addresses: a client using v2 keeps using v2 while v3 is released.

Model-versions are grouped into a namespace per model. The namespace carries quotas, network policies and access control.

### 2.3 Serving options

Section 1 describes two readings of "serving inference one by one". Each has its own serving option:

- Option B (standard mode + Gateway API): for my reading, where each model serves its own requests and capacity per pod is measured. It follows KServe's recommended approach.
- Option A (Knative mode): for the stricter reading, where each container can only process one request at a time. It enforces that limit.

#### Option B (recommended): standard mode + Gateway API

```mermaid
flowchart LR
    C["Client"] -->|"HTTPS<br/>/models/model-a/v2/inference/2"| ALB["Load balancer + WAF<br/>TLS, request filtering"]
    ALB --> GW["Gateway (Gateway API)<br/>Istio implementation<br/>auth, rate limits, timeouts<br/>least-request load balancing<br/>HTTPRoute per model-version"]

    subgraph K8S["Kubernetes cluster (3 AZs)"]
        direction LR
        GW

        subgraph V1["model-a-v1 InferenceService (standard mode)"]
            direction TB
            S1["Kubernetes Service"]
            S1 --> D1["Deployment<br/>pods: model container only"]
        end

        subgraph V2["model-a-v2 InferenceService (standard mode)"]
            direction TB
            S2["Kubernetes Service"]
            S2 --> D2["Deployment<br/>pods: model container only"]
        end

        KEDA["KEDA ScaledObject<br/>per model-version<br/>scales on a load metric"]
        PROM[("Prometheus<br/>gateway + runtime metrics")]
        KAR["Karpenter<br/>node autoscaling"]
        NODES["Node pools<br/>CPU, GPU"]
        CACHE[("LocalModel cache<br/>large model weights")]
    end

    GW -->|"HTTPRoute<br/>/models/model-a/v1/*"| S1
    GW -->|"HTTPRoute<br/>/models/model-a/v2/*"| S2
    GW -.->|"request metrics<br/>per model-version"| PROM
    PROM -.-> KEDA
    KEDA -.->|"add / remove pods"| D1
    KEDA -.->|"add / remove pods"| D2
    D1 -.->|"pending pods"| KAR
    D2 -.->|"pending pods"| KAR
    KAR --> NODES
    CACHE -.->|"optional"| D2
```

- Each model-version is an InferenceService in KServe standard mode.
- The platform's Helm chart creates a Gateway API HTTPRoute per model-version for `/models/{model}/{version}`, so routing uses standard Gateway API rather than KServe's default host-based URLs.
- An Istio DestinationRule per model-version sets least-request load balancing (busy pods get fewer new requests) and connection limits, so a model-version is protected when it reaches capacity.
- Rate limits at the gateway return 429 to clients exceeding their quota.
- KServe creates a KEDA ScaledObject per model-version, scaling on a load metric from Prometheus (e.g. concurrent requests per pod, derived from gateway metrics), with a target set by load testing. KServe's built-in HPA in standard mode only supports CPU and memory, which is why KEDA is used.
- Standard mode doesn't support scale-to-zero, which fits the requirement that every model-version stays live (`minReplicas ≥ 1`).
- LLMs use the same pattern. KServe's docs show KEDA scaling on vLLM metrics such as `vllm:num_requests_running`.

#### Option A: Knative mode (strict one request per pod)

```mermaid
flowchart LR
    S["model-a-v2 service<br/>(from the gateway)"] --> QP

    subgraph POD["pod: model-a-v2"]
        direction LR
        QP["queue-proxy sidecar<br/>concurrency limit = 1"]
        Q["short queue<br/>waiting requests"]
        MC["model container :8080<br/>/inference/1, /2, /3<br/>/health"]

        QP -->|"busy: hold request"| Q
        Q -->|"next when free"| QP
        QP -->|"1 request at a time"| MC
        MC -->|"response"| QP
        QP -.->|"readiness check: /health"| MC
    end

    QP -->|"response"| S
    QP -.->|"queue full:<br/>request rejected"| S
    QP -.->|"reports concurrent requests"| AS["Autoscaler (KPA)"]
    AS -.->|"adds or removes pods"| POD
```

KServe runs the model in Knative mode, where each pod includes Knative's queue-proxy sidecar. Based on the KServe and Knative documentation, the queue-proxy:

- enforces a hard concurrency limit (`containerConcurrency: 1`): the container never receives a second request while it's busy, and extra requests are buffered until it's free,
- measures concurrent requests for the Knative autoscaler (KPA), which scales on `scaleMetric: concurrency`. The autoscaling target is a soft limit, so the hard limit is what guarantees one request per pod,
- handles graceful shutdown: it refuses new requests, fails readiness checks and keeps serving in-flight requests until they finish.

When the queue is full, requests are rejected and clients retry with backoff.

### 2.4 Scaling

```mermaid
flowchart TB
    subgraph PODLEVEL["1. Pod scaling (per model-version)"]
        direction LR
        SIG["Load signal per model-version"] --> AS["Autoscaler: KPA (Option A) or KEDA (Option B, LLMs)"]
        AS -->|"demand up"| UP["Add pods up to maxReplicas"]
        AS -->|"demand down"| DOWN["Remove pods down to minReplicas (>= 1)"]
    end

    UP --> PEND{"Room on existing nodes?"}
    PEND -->|"yes"| RUN["Pod scheduled, image pulled, model loads"]
    PEND -->|"no: pod pending"| KAR

    subgraph NODELEVEL["2. Node scaling (cluster)"]
        direction LR
        KAR["Karpenter sees pending pods"] --> CPU["CPU node pool (on-demand + spot)"]
        KAR --> GPU["GPU node pool (GPU models only)"]
        KAR -.->|"empty or underused nodes"| CONS["Consolidate and remove nodes"]
    end

    CPU --> RUN
    GPU --> RUN
    RUN --> READY["Readiness check passes, pod receives traffic"]

    subgraph COLD["3. Cold start mitigations"]
        direction LR
        W["minReplicas >= 1"]
        PP["Pre-pull large images"]
        REG["Registry in same region"]
        GB["Warm GPU buffer"]
    end

    COLD -.->|"shortens"| RUN
```

We scale the platform on the pod level and node level.

#### Pod level

##### Option A
The queue-proxy reports concurrent requests, and the Knative autoscaler (KPA) scales on them. The scaling target is a soft limit. The hard limit (`containerConcurrency`) is enforced by the queue-proxy, so a pod never exceeds its capacity. During sudden bursts, Knative's activator holds requests until new pods are ready.

##### Option B
KServe standard mode creates an HPA for each InferenceService by default, which scales on CPU or memory, or optionally a KEDA ScaledObject, which scales on custom metrics (selected with the `serving.kserve.io/autoscalerClass` annotation). 
In this design, HPA on CPU is used only for models where load testing shows CPU tracks load (CPU-bound models handling requests in parallel). All other models use KEDA, scaling on a load metric in Prometheus, e.g. concurrent requests per pod.

##### Both options
KEDA scales LLM workloads on the runtime's own metrics, e.g. vLLM's running and waiting requests.
The scaling target is set to about 70% of each pod's capacity, so there are usually free pods ready for the next request.
Pods are added up to `maxReplicas` as demand rises and removed down to `minReplicas` as it drops.

Every model-version stays live with `minReplicas ≥ 1`, so there are no cold starts from zero. Standard mode doesn't support scale-to-zero anyway.

#### Node level

Karpenter adds nodes of the right type (CPU or GPU) when pods can't be scheduled, and removes spare nodes when demand drops.

#### How each model-version is sized

Each new image is load tested in dev during deployment, to measure its CPU, peak memory, latency and start-up time, and how many requests one pod can handle at once. These values set its resources, scaling target and `maxReplicas`.

### 2.5 Workload profiles

The platform runs different kinds of workload. Each model is assigned a workload profile at onboarding, which sets default config values. Load testing then refines them.

| |`classic-cpu`|`classic-gpu`|`llm-gpu`|
|---|---|---|---|
|Examples|tabular scoring, recommendations|image classification, speech, embeddings|chat, summarisation, agents|
|Capacity per pod|measured (1 under Option A)|measured (1 under Option A)|16–64 (continuous batching)|
|KServe mode|A: Knative / B: Standard|A: Knative / B: Standard|Standard (both options)|
|Scale on|concurrent requests (CPU if load testing shows a parallel, CPU-bound server)|concurrent requests|runtime metrics, e.g. running / waiting requests (KEDA)|
|Node pool|CPU, spot allowed|shared GPU (MIG / time-slicing)|large GPU, on-demand|
|Cold start|seconds|about 1 min|minutes: warm replicas + weight cache|
|Timeouts|short|medium|long, streaming|
|Extra metrics|—|GPU use and memory|time-to-first-token, tokens/s, token cost|

#### LLM workloads

LLMs differ enough to need their own view:

```mermaid
flowchart LR
    C["Chat app / agent"] -->|"POST /models/support-llm/v2/chat/completions<br/>streaming response"| GW

    subgraph K8S["Kubernetes cluster"]
        direction LR
        GW["Inference gateway<br/>Istio + Gateway API<br/>routes to requested version<br/>streaming, long timeouts<br/>token-based rate limits"]

        subgraph ISVC["KServe InferenceService: support-llm-v2 (standard mode)"]
            direction TB
            POD1["pod (1+ GPUs)<br/>vLLM-style runtime<br/>continuous batching, 16-64 requests"]
            POD2["pod (1+ GPUs)<br/>vLLM-style runtime"]
        end

        CACHE[("Model weights cache<br/>KServe LocalModel / node disk")]
        KEDA["KEDA<br/>scales on waiting requests<br/>from runtime metrics"]
        GPU["Large GPU node pool<br/>Karpenter + NVIDIA GPU Operator<br/>on-demand, warm spare capacity"]
    end

    OBS["Observability<br/>TTFT, tokens/s, token usage,<br/>cost per request, traces,<br/>evals, guardrails"]

    GW --> ISVC
    CACHE -.->|"fast model load"| ISVC
    ISVC -.->|"queue metrics"| KEDA
    KEDA -.->|"add / remove pods"| ISVC
    ISVC -.->|"runs on"| GPU
    ISVC -.->|"metrics + traces"| OBS
    GW -.->|"token usage per client"| OBS
```

- Runtime: LLM images typically use a runtime like vLLM, which batches many requests per GPU. Its own scheduler controls concurrency.
- Mode: KServe standard mode in both options, as KServe recommends for LLMs. KEDA scales pods on the runtime's own metrics (e.g. running or waiting requests).
- Cold starts: weights are cached on nodes (KServe LocalModel), and spare GPU capacity is kept warm.
- Streaming: the gateway supports streamed responses with longer timeouts, and pods finish open streams before shutting down.
- Rate limiting: limits per client are based on tokens as well as requests, since one long request can cost as much as hundreds of short ones.
- Observability: time-to-first-token, tokens per second, token usage and cost per request (section 4).

#### Async jobs

Long-running jobs use an async path. Clients submit jobs to a queue (SQS or Kafka), workers running the model image process them, KEDA scales the workers on queue length, and clients fetch the results when they're ready.

### 2.6 Resource Isolation

Many models share the cluster, so one model must not affect the others:

- ResourceQuota per namespace and `maxReplicas` per model-version limit how much CPU, memory, GPU and pods a model can use, so a spike in one model can't take capacity others need.
- LimitRange sets default requests and limits.
- Per-client rate limits at the gateway stop one caller from flooding a model.
- NetworkPolicies allow only the gateway to reach model pods.
- Node pool separation: taints on the CPU and GPU node pools, so workloads land on the right nodes.

Models still share the cluster itself. Dedicated node pools or clusters for critical models are an option if stronger separation is needed.

### 2.7 Resiliency and reliability

| Failure Mode                                  | Resolves                                                                                                                                                                                                                           |
| --------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Model container crashes or hangs              | Liveness check restarts it. Readiness check removes it from traffic. Other pods keep serving                                                                                                                                       |
| Node fails                                    | Pods are rescheduled. Karpenter replaces the node                                                                                                                                                                                  |
| Availability zone fails                       | Pods of every model-version are spread across 3 zones. The load balancer stops sending traffic to the failed zone and the remaining zones scale up. Critical models keep `minReplicas ≥ 3` (one per zone)                          |
| Traffic spike                                 | Option A: the queue-proxy and activator buffer the burst while pods are added. Option B: the gateway spreads load to the least busy pods while KEDA adds pods. In both, requests beyond capacity are rejected quickly rather than queued indefinitely |
| Faulty new model version                      | It only affects clients that chose it. It was validated in dev and with shadow traffic first, and clients can switch back to the previous version, which is still running                                                          |
| Spot node reclaimed                           | Only stateless, non-critical pods run on spot. They're drained and rescheduled, spread across instance types to limit simultaneous loss                                                                                            |
| Planned maintenance (upgrades, node rotation) | PodDisruptionBudgets limit how many pods of each model-version can be down at once                                                                                                                                                 |
| Gateway pod fails                             | The gateway runs at least 3 replicas across zones, with its own CPU-based autoscaling                                                                                                                                              |
| Control plane or Argo CD unavailable          | Running models keep serving. Only changes are blocked                                                                                                                                                                              |
| Region fails                                  | Out of scope for the first version. Next step: a second region built from the same Terraform and Git config, with DNS failover                                                                                         |


### 2.8 Security and governance

- Images are scanned with Trivy and signed with cosign at intake. An admission policy (Kyverno) only allows signed images from the platform registry, deployed by digest.
- Model pods run as non-root with read-only file systems and no cloud permissions by default. Anything they need is granted through workload identity (IRSA / EKS Pod Identity).
- TLS at the edge and mTLS between services inside the mesh (Istio).
- Every request is authenticated at the gateway and logged with client, model, version and request ID. Every platform change goes through Git, so there's a full audit trail.
- Secrets are stored in AWS Secrets Manager and synced by External Secrets Operator. No secrets in Git.
- Every resource is labelled with owner and model, so cost can be reported per team and per model-version.

## 3. Infrastructure toolkit

We use a single platform git repository for managing infrastructure and everything deployed to the cluster, with the following components:

- Terraform: to define infrastructure modules and resources.
- Atlantis: to run Terraform `plan` and `apply` from pull requests.
- Argo CD: to deploy and run applications in the cluster.
- GitHub Actions: to run PR checks and the model deployment pipeline.

```mermaid
flowchart TB
    subgraph REPO["platform monorepo (Git, source of truth)"]
        direction LR
        TF["terraform/<br/>modules + environments"]
        GO["gitops/<br/>add-ons + one config per model-version"]
        WF[".github/workflows/<br/>reusable workflows"]
    end

    subgraph CI["Automation"]
        direction LR
        GHA["GitHub Actions<br/>PR checks: fmt, validate, Checkov,<br/>lint, policy tests, Argo CD diff"]
        ATL["Atlantis<br/>terraform plan on PR,<br/>apply after approval"]
        DP["Model deployment pipeline<br/>(GitHub Actions)<br/>scan, sign, test, load test,<br/>generate config, open PR"]
    end

    REG[("Container registry<br/>model images")]

    subgraph CLOUD["AWS account (per environment)"]
        direction TB
        NET["Network<br/>VPC, subnets in 3 AZs,<br/>load balancer + WAF, DNS"]
        EKS["Kubernetes cluster<br/>EKS + node pools"]
        IAM["IAM, KMS, secrets manager,<br/>object storage"]
        ARGO["Argo CD<br/>watches gitops/ only"]
        ADD["Platform add-ons (Helm)<br/>Istio, KServe, KEDA, Karpenter,<br/>GPU Operator, Kyverno,<br/>External Secrets, observability"]
        MV["Model-versions<br/>KServe InferenceServices"]
    end

    TF --> GHA
    TF --> ATL
    GO --> GHA
    WF -.->|"shared steps"| GHA
    WF -.->|"shared steps"| DP
    ATL -->|"provisions"| NET
    ATL -->|"provisions"| EKS
    ATL -->|"provisions"| IAM
    ATL -->|"bootstraps"| ARGO

    REG -->|"new image tag"| DP
    DP -->|"PR to gitops/"| GO
    GO -->|"sync"| ARGO
    ARGO -->|"deploys"| ADD
    ARGO -->|"deploys"| MV
```

### 3.1 Tools by layer

| Layer                                                                                                                               | Tool                                                                                        | Why                                                                                                                                                                                                     |
| ----------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| AWS resources: network, cluster, node pools, registry, IAM, load balancer, WAF, DNS, storage                                        | Terraform                                                                               | Reusable modules define all infrastructure as code, so nothing is set up by hand in the console.                                                                                              |
| Running Terraform                                                                                                                   | Atlantis                                                                                | Runs `plan` automatically on every PR and posts it as a comment, applies only after approval, and locks each project so two PRs can't change the same infrastructure at once                            |
| Cluster add-ons: Istio, KServe, KEDA, Karpenter, GPU Operator, Kyverno, External Secrets, observability (plus Knative for Option A) | Helm charts via Argo CD                                                             | Versioned, repeatable installs, upgraded through Git.                                                                                                                                                   |
| Model-versions                                                                                                                      | Shared Helm chart, values generated by the deployment pipeline, deployed by Argo CD | Every model is deployed the same way, and the ML team doesn't need to write Kubernetes config                                                                                                           |
| Delivery to the cluster                                                                                                             | Argo CD (GitOps)                                                                        | Syncs and reconciles desired state to live state on PR merge.                                                                                                                                           |
| PR checks and model deployment pipeline                                                                                             | GitHub Actions                                                                          | Runs checks, tests and formatting as reusable workflows, shows results on the PR, and connects to AWS with temporary OIDC credentials instead of stored keys.                                                                                                   |
| Policy                                                                                                                              | Kyverno (cluster), Checkov (Terraform)                                              | Kyverno blocks unsafe resources in the cluster (e.g. unsigned images, missing limits), and Checkov scans Terraform for insecure settings (e.g. public buckets, unencrypted storage) before it's applied |
| Secrets                                                                                                                             | AWS Secrets Manager + External Secrets Operator                                         | Secrets stay out of Git and are synced into the cluster when needed                                                                                                                                     |

### 3.2 Repository

The repo has three areas: `terraform/` (cloud infrastructure), `gitops/` (everything Argo CD deploys, including one config per model-version) and `.github/workflows/` (pipelines).

A single repo gives one source of truth, one PR for related changes (e.g. a new GPU node pool and the model that needs it), and shared tooling.

### 3.3 Environments

There are 2 environments:

- dev
- prod

Both are built from the same Terraform modules and Helm charts, so they behave alike. Changes are tested in dev and pushed to prod once approved.

Each environment uses a separate AWS account for the following reasons:

- resource isolation (quotas, credentials etc.)
- cost monitoring and control
- protecting production from unforeseen incidents in dev

### 3.4 CI/CD

Infrastructure changes (Atlantis):

```mermaid
flowchart LR
    A1["PR for dev"] --> A2["GitHub Actions checks"] --> A3["Atlantis posts plan"] --> A4["approval"] --> A5["atlantis apply to dev, merge"] --> A6["PR for prod"] --> A7["platform team approval"] --> A8["atlantis apply to prod, merge"]
```

|Pipeline|Triggered by|What it does|
|---|---|---|
|Infrastructure (Atlantis)|changes under `terraform/`|GitHub Actions runs format, validate and Checkov. Atlantis posts the `plan` on the PR and applies it to dev after approval. A separate PR applies the same change to prod, with platform team approval|
|Platform config (GitHub Actions + Argo CD)|changes to add-ons or the shared model chart|Lint, validate and policy-test. On merge, Argo CD syncs dev. A promotion PR updates prod after checks pass|
|Model deployment (GitHub Actions + Argo CD)|a new image tag in the registry|Scan and sign, smoke and load test in dev, generate the model-version config, open a PR. On merge, Argo CD deploys to prod, followed by validation|

#### How Atlantis is set up safely

- Atlantis only applies when the PR is approved and mergeable: all required GitHub Actions checks pass and CODEOWNERS have approved (GitHub branch protection). The platform team owns the prod environment folder.
- Atlantis runs inside AWS with an IAM role, and assumes a separate, limited role in each environment's account.
- While a PR has an unapplied plan for a project, other PRs can't plan or apply that project, which prevents conflicting changes.
- Changes are applied from the PR and then merged, so `main` always reflects what's actually deployed.

### 3.5 PR checks

Every PR must pass these checks before it can merge:

|Area|Checks|
|---|---|
|All files|pre-commit hooks, secret scanning (gitleaks), yamllint|
|Terraform|`fmt`, `validate`, Checkov security scan (GitHub Actions), `plan` posted on the PR (Atlantis)|
|Kubernetes / Helm|`helm lint`, render with `helm template` and validate against Kubernetes and CRD schemas (kubeconform), Kyverno policy tests|
|GitOps|Argo CD diff posted on the PR: the rendered change compared with what's actually running|
|Model deployment PRs|schema check on the generated config, plus links to dev smoke and load test results|
|Dependencies|Renovate opens update PRs for providers, charts and add-ons, which go through the same checks|

### 3.6 Terraform practices

- Remote state with locking, one state per environment and module.
- Versioned modules, rolled out dev → prod.
- Scheduled drift detection: a regular `terraform plan` alerts if real infrastructure no longer matches the code.

## 4. Monitoring and observability

The goal is to answer three questions quickly for any model-version: is something wrong, what happened, and where was the time spent? Every signal is labelled with model, version, environment and owner, so any view can be filtered to one model-version or one team.

```mermaid
flowchart LR
    subgraph SRC["Signal sources"]
        direction TB
        GW["Inference gateway<br/>requests, latency, errors,<br/>load per model-version"]
        POD["Model pods<br/>logs, runtime metrics<br/>(LLM: TTFT, tokens/s)"]
        K8["Kubernetes + Karpenter<br/>replicas, pending pods,<br/>node health"]
        DCGM["DCGM exporter<br/>GPU use, GPU memory"]
    end

    ALLOY["Grafana Alloy<br/>one collector per cluster<br/>metrics, logs, traces"]

    subgraph STACK["Observability stack"]
        direction TB
        PROM[("Prometheus<br/>metrics")]
        LOKI[("Loki<br/>logs")]
        TEMPO[("Tempo<br/>traces")]
        GRAF["Grafana<br/>dashboards"]
        AM["Alertmanager<br/>SLO burn-rate alerts"]
    end

    ONCALL["On-call<br/>PagerDuty / Slack"]
    S3[("Object storage<br/>sampled payloads, PII redacted")]
    ML["ML team quality checks<br/>drift, LLM evals"]

    GW --> ALLOY
    POD --> ALLOY
    K8 --> ALLOY
    DCGM --> ALLOY
    ALLOY --> PROM
    ALLOY --> LOKI
    ALLOY --> TEMPO
    PROM --> GRAF
    LOKI --> GRAF
    TEMPO --> GRAF
    PROM --> AM
    AM --> ONCALL
    GW -.->|"sampled payloads"| S3
    S3 -.-> ML
    ML -.->|"results as metrics"| PROM
```

### 4.1 Tools

|Tool|Job|Why|
|---|---|---|
|kube-prometheus-stack|Installs Prometheus (metrics), Alertmanager (alerts) and Grafana (dashboards) as one Helm chart|The standard Kubernetes monitoring setup, deployed and upgraded through Argo CD like any other add-on|
|Loki|Stores logs|Indexes only labels (model, version, environment), so it's cheap to run, and it's queried in the same Grafana|
|Tempo|Stores traces|Shows where a slow request spent its time. Stores traces in object storage, so it's low-cost|
|Grafana Alloy|One collector per cluster that ships metrics, logs and traces|One agent to run and configure instead of three separate collectors|
|DCGM exporter|GPU metrics|Runs only on GPU nodes. GPUs are the biggest cost, so their usage must be visible|

All of these are open source, run on any cloud and are viewed in one Grafana. From a latency spike (metrics) you can jump to the slow requests (traces) and then to their logs.

### 4.2 Metrics

The images are black boxes, so most metrics are collected from outside the model: at the gateway, from Kubernetes and from the nodes. Metrics from inside the model are used only if the image exposes them.

#### Per model-version (from the gateway)

- how many requests, how many fail, and how long they take
- how busy each pod is, which also drives autoscaling
- how often requests are rejected because the model-version is full

#### Platform

- number of pods compared with their limits, and pods waiting for space
- node health, and how long new nodes take to start
- GPU usage
- gateway health, Argo CD sync status and namespace quota usage

#### If the image exposes them (e.g. LLM runtimes)

- time to first token, tokens per second, requests waiting
- tokens used and cost per request

### 4.3 Logs (Loki)

All container logs are collected by Alloy and stored in Loki. The gateway logs every request (who called which model and version, the result and how long it took), which also serves as an audit trail.

Request and response contents aren't logged by default.

### 4.4 Traces (Tempo)

Each request gets a trace ID at the gateway, so a slow request can be followed from the gateway to the model.

### 4.5 Dashboards (Grafana)

- Platform overview: traffic, errors, capacity and cost for all models.
- Per model-version: pick a model and version to see its health, so ML teams can monitor their own models.
- Version comparison: a new version next to the current one, used during release (section 5).
- Cost: spend per team and per model-version.

### 4.6 SLOs and alerting

Assumption: each model-version gets SLOs at onboarding, e.g. 99.9% of requests succeed and 99% complete within 300 ms over 30 days. Alertmanager uses burn-rate alerts.

| Severity       | Examples                                                                         | Goes to               |
| -------------- | -------------------------------------------------------------------------------- | --------------------- |
| Page           | SLO burning fast, model-version unavailable, gateway down                        | PagerDuty             |
| Ticket / Slack | Often at max replicas, quota nearly full, slow node provisioning                 | Owning team's channel |

### 4.7 Growing the stack

If the platform grows to many clusters or regions, or needs long-term metric retention, add Grafana Mimir as a central metrics store. Prometheus then forwards to it.

## 5. Operations

### 5.1 Releasing a new model version

Clients always choose their model-version (section 1), so a new version is deployed alongside the current one, and clients move to it when they're ready. The platform's job is to prove a new version is safe _before_ any client depends on it.

```mermaid
flowchart TB
    A["New image model-a:v3<br/>appears in registry"] --> B["Deployment pipeline<br/>scan, sign, dev tests,<br/>load test, generate config"]
    B -->|"fail"| X["Stop, notify ML team"]
    B --> C["PR to platform repo<br/>review and merge"]
    C --> D["Argo CD deploys model-a-v3<br/>in production, alongside v2<br/>route limited to test clients"]
    D --> E["Smoke tests against<br/>/models/model-a/v3"]
    E --> F["Shadow traffic<br/>gateway mirrors a share of v2 requests to v3<br/>v3 responses discarded"]
    F --> G{"v3 vs v2:<br/>errors, latency,<br/>output comparison OK?"}
    G -->|"no"| Y["Keep v3 unavailable to clients<br/>ML team fixes, ships v4"]
    G -->|"yes"| H["v3 marked available<br/>route opened, clients notified"]
    H --> I["Clients switch URL<br/>v2 to v3 when ready"]
    I --> J{"Problems after<br/>switching?"}
    J -->|"yes"| K["Client switches back to v2<br/>(still running)"]
    J -->|"no"| L["v2 and v3 both stay live"]
```

1. A new image (`model-a:v3`) arrives in the registry. The deployment pipeline scans it, tests it in dev, and creates its deployment config.
2. The config is added to the platform repo through a reviewed PR. Argo CD then deploys v3 to production, next to v2. v2 is not changed, and only test clients can reach v3 for now.
3. Smoke tests call v3 in production to confirm it works.
4. The gateway sends a copy of some real v2 requests to v3. v3's answers are thrown away, so clients aren't affected. The ML team compares v3 with v2 on errors, speed and outputs.
5. If v3 passes, it's opened to all clients and the owning teams are told it's available.
6. Clients switch from `/v2/` to `/v3/` when they're ready. If something goes wrong, they switch back. v2 is still running.

Version lifecycle: `deployed → validated → available`

Why this approach? Clients only get a new version when they choose to, and shadow testing proves it works on real traffic first. If the platform later needs to upgrade clients automatically, a `stable` alias with gradual (canary) rollout can be added on top.

### 5.2 Changing an existing model-version

Config changes to a running model-version (replicas, resources, timeouts) are made through a reviewed PR to its config in the platform repo. Argo CD applies the change, starting new pods before removing old ones.

### 5.3 Updating infrastructure and platform services

All changes are made through reviewed PRs, applied to dev first and then prod.

- Cloud infrastructure: Atlantis posts the Terraform plan on the PR and applies it to dev after approval. A separate PR applies it to prod, with platform team approval.
- Kubernetes upgrades: before upgrading, check that deployed resources and add-ons don't use APIs removed in the new version (e.g. with Pluto or kubent). Upgrades are done in place to keep them simple: dev first, then prod. In prod, the control plane is upgraded, then nodes are replaced gradually, with PodDisruptionBudgets keeping each model-version running. Only high-risk upgrades use a new cluster built alongside the old one.
- Platform add-ons (Istio, KServe, KEDA, Karpenter, monitoring): version updates are deployed by Argo CD to dev, then prod. The Argo CD diff and release notes are reviewed for breaking changes before applying.
- Node security patches: applied on a schedule by replacing nodes gradually.