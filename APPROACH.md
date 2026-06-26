# Approach Document

## 1. Initial Understanding

> Before using any AI tools or doing research, what was your initial read of this problem? What did you think the hard parts were?

I chose a **hybrid approach** where I suggested my viewpoint with AI and asked for its suggestions and improvements. The problem appeared straightforward at first — a PDF generation microservice with async processing.

**What seemed difficult initially:**
- Keeping the system under the **₹12,500/month cost constraint** while maintaining reliability and performance
- Balancing the need for async processing (bulk) vs. sync requirements (single doc within 5 seconds)
- Handling the OOM crashes for large documents (500+ line items)

Through collaborative AI discussion, I was able to refine the architecture to meet budget constraints while addressing all scenario requirements.

---

## 2. Assumptions & Clarifying Questions

### Assumptions Made

1. **Data Ownership:** The ERP service sends complete JSON payloads for PDF generation (not just IDs). This ensures data consistency — we snapshot data at request time.

2. **Template Storage:** HTML templates for invoices and purchase orders are stored within the PDF service (not fetched from ERP each time).

3. **Authentication:** Service-to-service communication uses internal network (VPC) with API key authentication. No public exposure of the PDF service.

4. **Compliance Retention:** PDFs need to be retained for 7 years (standard GST compliance in India). S3 lifecycle policies will handle tiered storage.

5. **Single Tenant:** The system serves one organization's ERP. Multi-tenancy is not required.

6. **Peak Load Duration:** Peak loads (~1000 req/min) occur during business hours and don't sustain 24/7.

### Questions I Would Ask

1. **Data Consistency:** Should we support "regenerate PDF with latest data" for bulk operations, or is snapshot-at-request-time acceptable?

2. **Template Updates:** How often do PDF templates change? Do we need versioning to regenerate old PDFs with original templates?

3. **Retry Policy:** If a PDF fails to generate (OOM, Puppeteer crash), should we auto-retry? How many times?

4. **Download Expiry:** How long should PDF download links remain valid? 24 hours? 7 days?

5. **Notification Preference:** For bulk operations, should users receive email/SMS notifications on completion, or is polling sufficient?

6. **Priority Levels:** Should certain users or document types have priority in the queue?

---

## 3. Capacity Planning & Math

### Request Volume Analysis

| Metric | Value |
|--------|-------|
| Peak single requests | 1,000/min = ~16.7/sec |
| Peak bulk requests | 10/min (up to 100 PDFs each) |
| Worst case bulk PDFs | 10 × 100 = 1,000 PDFs/min |
| **Total peak throughput** | ~2,000 PDFs/min = ~33 PDFs/sec |
| Monthly volume (given) | 30,000 PDFs/month |

### Memory Requirements

| Parameter | Value |
|-----------|-------|
| Memory per PDF generation | 400 MB |
| Concurrent workers needed (peak) | 33 PDFs/sec × 2.5 sec = ~83 concurrent |
| Memory for 83 concurrent | 83 × 400 MB = **33.2 GB** |

**Reality check:** This is peak load. Average load is much lower:
- 30,000 PDFs/month ÷ 30 days ÷ 8 hours = ~125 PDFs/hour = ~2 PDFs/min average
- For average: 2-4 workers sufficient (800 MB - 1.6 GB)

### Storage Requirements

| Parameter | Calculation |
|-----------|-------------|
| Average PDF size | 500 KB (midpoint of 100KB-1MB) |
| Monthly storage | 30,000 × 500 KB = **15 GB/month** |
| Annual storage | 15 GB × 12 = **180 GB/year** |
| 7-year compliance | 180 GB × 7 = **1.26 TB** |

### Queue Depth

| Scenario | Calculation |
|----------|-------------|
| Burst: 10 bulk requests | 10 × 100 = 1,000 messages |
| Processing rate | 4 workers × 1 PDF/2.5s = 1.6 PDFs/sec |
| Drain time | 1,000 ÷ 1.6 = ~625 seconds (~10 min) |

### Network Bandwidth

| Flow | Calculation |
|------|-------------|
| PDF uploads to S3 | 33 PDFs/sec × 500 KB = 16.5 MB/sec peak |
| Downloads (assuming 10% concurrent) | 3.3 PDFs/sec × 500 KB = 1.65 MB/sec |

---

## 4. Design Decisions

### Decision 1: Queue Technology — Kafka with Dead Letter Queue (DLQ)

**Alternatives considered:**
- **Amazon SQS:** Fully managed, pay-per-use, simpler setup
- **Redis Streams:** Lightweight, already in infrastructure, cheaper
- **RabbitMQ:** Good for complex routing, moderate throughput

**Chosen approach:** Self-managed Kafka with DLQ

**Why:**
- **Durability:** Kafka provides strong persistence guarantees with configurable replication
- **DLQ support:** Failed PDF jobs are automatically routed to a Dead Letter Queue for inspection and retry
- **Scalability:** Consumer groups allow horizontal scaling of workers
- **Ordering:** Partition-based ordering ensures bulk job PDFs are processed in sequence
- **Observability:** Rich metrics for monitoring queue depth, consumer lag, and throughput

**DLQ Strategy:**
- Messages that fail 3 times are moved to `pdf-generation-dlq` topic
- Failed jobs are logged to PostgreSQL with error details
- Admin can inspect DLQ and trigger manual retry

**Tradeoff accepted:**
- Higher operational complexity than SQS or Redis Streams
- Requires managing Kafka broker (or paying for MSK)
- Cost increase (~$20-40/month for self-managed on small EC2)
- Justified by better reliability and failure handling for compliance-critical PDFs

---

### Decision 2: Metadata Storage — PostgreSQL over Cassandra

**Alternatives considered:**
- **Cassandra:** High availability, eventual consistency, horizontal scaling
- **MongoDB:** Flexible schema, good for documents
- **PostgreSQL:** Already exists (RDS), ACID compliant

**Chosen approach:** PostgreSQL (existing RDS)

**Why:**
- Already provisioned and paid for (Django's database)
- 30,000 records/month is trivial for PostgreSQL
- ACID compliance helps with job status tracking
- No operational overhead of managing another database
- Cassandra shines at millions of writes/sec — massive overkill here

**Tradeoff accepted:**
- Single point of failure (though RDS has Multi-AZ option)
- Less horizontal scalability than Cassandra
- Acceptable because our scale doesn't require it

---

### Decision 3: Dual-Path Processing — Sync for Single, Async for Bulk

**Alternatives considered:**
- **All async:** Every request goes through queue
- **All sync:** Direct processing, no queue
- **Hybrid:** Single docs sync, bulk docs async

**Chosen approach:** Hybrid dual-path

**Why:**
- Single document SLA is 5 seconds — queue latency could violate this
- Bulk operations inherently need async (can't hold HTTP connection for 5+ minutes)
- Sync path: Direct Puppeteer call for single docs
- Async path: Queue → Worker → S3 → Notify for bulk

**Tradeoff accepted:**
- Two code paths to maintain
- Sync path doesn't benefit from worker scaling during peak
- Mitigation: If sync path is overloaded, can fallback to async with "processing" response

---

### Decision 4: OOM Handling — Chunked Rendering for Large Documents

**Alternatives considered:**
- **Increase worker memory:** Throw hardware at the problem
- **Reject large documents:** Return error for 500+ line items
- **Chunked rendering:** Split large docs into multiple render passes

**Chosen approach:** Chunked rendering with streaming

**Why:**
- Large POs (500+ items) cause OOM at 400MB limit
- Split document into chunks of 100 line items
- Render each chunk as separate PDF page(s)
- Merge chunks using pdf-lib (low memory footprint)
- Memory stays bounded regardless of document size

**Tradeoff accepted:**
- More complex rendering logic
- Slightly longer generation time for large docs
- Page breaks may occur mid-table (acceptable for compliance printouts)

---

### Decision 5: Tamper Evidence — SHA-256 Hash Storage

**Alternatives considered:**
- **Digital signatures (PKI):** Cryptographically sign each PDF
- **Blockchain anchoring:** Store hash on blockchain
- **Simple hash storage:** SHA-256 hash stored in database

**Chosen approach:** SHA-256 hash stored in PostgreSQL

**Why:**
- Generate SHA-256 hash of PDF immediately after creation
- Store hash with timestamp in `pdf_metadata` table
- Verification: Re-hash the PDF and compare with stored hash
- Simple, auditable, no external dependencies

**Tradeoff accepted:**
- Not as legally robust as PKI digital signatures
- Relies on database integrity (mitigated by RDS backups)
- Sufficient for internal compliance; can upgrade to PKI if legally required

---

### Decision 6: Progress Updates — Redis Counter with Polling

**Alternatives considered:**
- **WebSockets:** Real-time push updates
- **Server-Sent Events (SSE):** One-way push
- **Polling Redis:** Client polls progress endpoint

**Chosen approach:** Redis counter with HTTP polling

**Why:**
- Django monolith may not easily support WebSockets
- Polling is simpler and works with unreliable connections
- Redis INCR is atomic — workers increment counter after each PDF
- Client polls `/api/bulk/{job_id}/progress` every 2-3 seconds
- Returns: `{ "total": 100, "completed": 47, "failed": 2 }`

**Tradeoff accepted:**
- Not real-time (2-3 second delay)
- Polling creates extra requests (minimal load)
- Acceptable UX for bulk operations that take minutes anyway

---

## 5. AI Usage Log
- **ChatGPT:** https://chatgpt.com/share/6a3e7f82-9538-83e8-9517-4d231c3d1280

**How AI was used:**
- Brainstormed initial architecture options
- Validated capacity calculations
- Challenged assumptions (AI suggested Kafka initially; I pushed back on cost)
- Refined tradeoff documentation

---

## 6. Weaknesses & Future Improvements

### Weakest Parts of the Design

1. **Single Kafka Broker:** Self-managed Kafka on one EC2 instance is a single point of failure for the queue.
   - *Mitigation:* Enable Kafka persistence, consider multi-broker setup or migrate to MSK for HA in future.

2. **Sync Path Scalability:** During extreme peaks, sync path for single docs could become a bottleneck since it bypasses worker scaling.
   - *Mitigation:* Implement circuit breaker to fallback to async if latency exceeds threshold.

3. **DLQ Manual Processing:** Failed PDFs in DLQ require manual inspection; no automated retry or alerting yet.
   - *Mitigation:* Build admin endpoint for DLQ inspection, add alerting when DLQ depth exceeds threshold.

### If I Had 2 More Days

- Implement **circuit breaker pattern** for graceful degradation
- Add **Prometheus metrics** and Grafana dashboard
- Build **admin API** for job inspection and manual retry
- Add **email notification** option for bulk completion

### For 10x Scale (300,000 PDFs/month)

- Migrate from self-managed Kafka to **Amazon MSK** for managed HA
- Add **auto-scaling worker pool** (ECS or Kubernetes)
- Implement **read replicas** for PostgreSQL
- Consider **CDN** (CloudFront) for PDF downloads
- Shard progress tracking by job ID
- Add Kafka partitions for parallel consumption

---

## 7. One Thing the Problem Statement Didn't Mention

### Rate Limiting

The problem statement doesn't mention **rate limiting or abuse prevention**. This is critical for production:

- **Why it matters:**
  - A runaway script or bug in ERP could flood the PDF service
  - Malicious actors (if API is exposed) could trigger resource exhaustion
  - Without limits, a single customer could monopolize workers during peak

- **Recommended approach:**
  - Rate limit at API gateway: 100 single requests/min per user, 5 bulk requests/min per user
  - Global circuit breaker: If queue depth > 5000, reject new bulk requests with 429
  - Priority queuing: Single docs get priority over bulk during high load

### Billing Integration (Bonus Consideration)

If this service is offered to multiple customers or as a metered service:
- Track PDF generation count per user/organization
- Integrate with billing service for usage-based pricing
- Set quotas and alert on threshold breaches

This wasn't in scope but becomes important if the service is monetized or multi-tenant.

---

## 8. Cost Estimation

### Monthly Infrastructure Cost (Target: ₹12,500 / ~$150)

| Component | Service | Specification | Monthly Cost (USD) |
|-----------|---------|---------------|-------------------|
| **PDF Workers** | EC2 (t3.medium) | 2 vCPU, 4GB RAM, on-demand | $30 |
| **Worker (spot)** | EC2 Spot | Same spec, ~70% discount | $9 (or use spot) |
| **Kafka Broker** | EC2 (t3.small) | Self-managed Kafka | $15 |
| **Redis Cache** | ElastiCache Redis | cache.t3.micro (progress tracking) | $12 |
| **Storage** | S3 Standard | 15 GB/month + requests | $1 |
| **Storage (archive)** | S3 Glacier | 180 GB/year tiered | $0.50 |
| **Database** | RDS PostgreSQL | Existing (shared with Django) | $0 (already paid) |
| **Data Transfer** | AWS | ~50 GB/month | $5 |
| **Total** | | | **~$63 - $73** |

### Cost Breakdown Math

**EC2 Worker (t3.medium on-demand):**
- $0.0416/hour × 720 hours = $30/month
- With Spot: ~$9/month

**Kafka (self-managed on t3.small):**
- $0.0208/hour × 720 = $15/month
- Single broker sufficient for 30k msgs/month
- DLQ topic included at no extra cost

**Redis (cache.t3.micro):**
- $0.017/hour × 720 = $12/month
- Used for progress tracking only (not queuing)
- *Note: If already exists for Django, this is $0 incremental*

**S3 Storage:**
- 15 GB × $0.023/GB = $0.35
- PUT requests: 30,000 × $0.005/1000 = $0.15
- GET requests: 60,000 × $0.0004/1000 = $0.02
- Total: ~$1/month

**S3 Glacier (after 90 days):**
- $0.004/GB × 180 GB = $0.72/year = $0.06/month

### Budget Summary

| Scenario | Monthly Cost | Within Budget? |
|----------|--------------|----------------|
| Minimal (spot + self-managed Kafka) | ~$30 | Yes |
| Standard (on-demand + Kafka + Redis) | ~$70 | Yes |
| With buffer for overages | ~$100 | Yes |

**Conclusion:** Architecture fits comfortably within ₹12,500/month (~$150) budget with significant headroom for scaling.
