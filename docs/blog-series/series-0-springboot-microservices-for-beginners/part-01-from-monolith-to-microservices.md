---
title: "From Monolith to Microservices: What They Actually Are (By Tracing One $50 Payment)"
published: false
description: "New to Spring Boot microservices? Learn monoliths vs microservices, database ownership, and sync vs async calls by tracing one $50 payment."
tags: beginners, springboot, java, microservices
series: "Spring Boot Microservices from Scratch"
cover_image: https://raw.githubusercontent.com/linhtch90/ariel-system/main/docs/architecture/system-architecture.png
---

If you have built a single Spring Boot application before—one `@SpringBootApplication`, one `application.yml`, and one PostgreSQL database—jumping into **microservices** can feel overwhelming. Suddenly tutorials throw ten tools at you at once: API Gateways, Redis, Kafka, Docker, Prometheus, and Kubernetes.

Let's slow down and strip away the buzzwords.

Welcome to **Part 1** of *Spring Boot Microservices from Scratch*, an 8-part beginner-friendly series where we learn how real-world microservices work step by step using [**Project Ariel**](https://github.com/linhtch90/ariel-system)—an open-source payment and analytics platform built with **Java 25** and **Spring Boot 4.1**.

{% github linhtch90/ariel-system %}

By the end of this first article, you will have a crystal-clear mental model of:
1. What a **monolith** is versus **microservices** (and when *not* to split!).
2. The golden rule of microservices: **split by job, never by database noun**.
3. The difference between **synchronous calls** ("wait on the phone") and **asynchronous events** ("drop a letter in the mailbox").
4. Exactly what happens inside 7 Spring Boot services when a customer pays **$50 for groceries**.

---

## 1. Monolith vs. Microservices in Plain English

Imagine you are opening a neighborhood bakery:

- **A Monolith** is one baker in one kitchen who takes the customer's order at the counter, swipes the credit card, bakes the bread, updates the accounting spreadsheet, and mails monthly receipts. When you are starting out, **this is wonderful**! Everything happens in one room (one Java process), function calls are instant, and deployment is a single `.jar` file.
- **Microservices** are what happen when your bakery grows into an airport food terminal serving 20,000 travelers an hour. One team runs the **Cashier Counter**, another runs **Fraud Checks**, another manages the **Bank Vault Ledger**, and a back-office team crunches **Nightly Accounting Reports**. Each team runs its own small Spring Boot application that can be deployed, restarted, and scaled independently.

> **Beginner Rule #1: Monoliths are not "bad."**
> If a small app has 3 developers and 50 requests per minute, a single well-organized Spring Boot monolith is faster to build and easier to debug. You move to microservices when **different parts of your system have wildly different jobs, traffic spikes, or safety rules**.

Look at a payment platform during a Black Friday sale:
- **Live Checkout** must finish in milliseconds (`<15ms`) and *never* lose a cent.
- **Merchant Analytics Charts** scan millions of historical rows—slow heavy math that would freeze checkout if both shared one database and one JVM.
- **Midnight Bank Settlement** crunches giant partner files once a day at `00:15 UTC`.

Putting those three workloads into separate Spring Boot microservices protects live customers from background crunching.

---

## 2. How to Split Services (Avoiding the #1 Beginner Mistake)

When beginners split their first app into microservices, almost everyone makes the same mistake: **splitting by database nouns** (`UserService`, `AccountService`, `TransactionService`, `AddressService`).

Why does that hurt? Because every single checkout has to call *all four services* in a tangled web, and two services often end up poking the exact same PostgreSQL tables. Engineers call that anti-pattern a **Distributed Monolith**—all the network headaches of microservices with zero independence.

Instead, in [Project Ariel](https://github.com/linhtch90/ariel-system/blob/main/docs/developer-guide/02-business-domain-and-scenarios.md), each microservice owns **one clear business job** and **its own private data**:

![Project Ariel System Architecture](https://raw.githubusercontent.com/linhtch90/ariel-system/main/docs/architecture/system-architecture.png)

| Microservice | Local Port | Its One Job in Plain English | Private Data It Owns |
| :--- | :---: | :--- | :--- |
| **`ariel-edge-gateway`** | `:8080` | **The Front Door**: Single entry URL for clients + blocks spam traffic (rate limiting). | Rate-limit counters in Redis |
| **`ariel-ingestion-service`** | `:8081` | **The Checkout Coordinator**: Stops accidental double-clicks and coordinates approval. | 24-hour duplicate-request locks |
| **`ariel-risk-engine`** | `:8082` | **The Fraud Guard**: Scores whether a payment looks safe, suspicious, or stolen. | Fraud rules & velocity counters |
| **`ariel-ledger-service`** | `:8083` | **The Bank Vault**: Updates account balances and writes permanent receipts. | PostgreSQL ledger & outbox tables |
| **`ariel-stream-processor`** | `:8084` | **The Background Courier**: Listens to Kafka events and updates analytics databases. | Kafka consumer offsets & DLQ |
| **`ariel-query-service`** | `:8085` | **The Dashboard Reader**: Serves fast charts and payment history to merchants. | ClickHouse, ScyllaDB & read cache |
| **`ariel-batch-processor`** | `:8086` | **The Night-Shift Accountant**: Imports bulk files and runs `00:15 UTC` daily settlement. | Spring Batch staging & summary tables |

Notice something liberating: **none of the 7 services import each other's code!** In our repository ([`settings.gradle`](https://github.com/linhtch90/ariel-system/blob/main/settings.gradle)), every service lives under `services/ariel-*` as its own standalone Spring Boot app, sharing only tiny data-transfer contracts (`libs/ariel-common-domain`) and helper starters.

---

## 3. Two Ways Microservices Talk: "Phone Call" vs. "Mailbox"

Once your code lives in separate Spring Boot processes on ports `:8080` through `:8086`, you can no longer just call a Java method directly. Services communicate in two fundamental ways:

1. **Synchronous HTTP ("Stay on the phone until you answer")**:
   - Service A sends an HTTP JSON request to Service B and **waits** for the answer.
   - *Use this when*: You **must** know the answer right now before replying to the user (for example: *"Did the Fraud Guard approve this card?"*).
2. **Asynchronous Events via Kafka ("Drop a letter in the mailbox")**:
   - Service A records that something happened (`TransactionValidated`) into an event stream (**Apache Kafka**) and immediately moves on to the next customer. Service C reads that event a split second later at its own pace.
   - *Use this when*: The customer does not need to wait for it (for example: updating merchant sales charts or archiving telemetry).

---

## 4. Tracing One $50 Payment End-to-End

Let's watch both communication styles work together when **Alice taps "Pay $50.00"** on her phone:

```text
 [Alice's App]
       │
       │ 1. POST /api/v1/transactions ($50.00, Idempotency-Key: abc-123)
       ▼
 [:8080 Edge Gateway] ──── Checks rate limit ("Is this tenant spamming us?")
       │
       │ 2. HTTP call
       ▼
 [:8081 Ingestion Service] ─ Checks Idempotency-Key ("Did Alice accidentally tap twice?")
       │
       ├──► 3. HTTP call ──► [:8082 Risk Engine] ("Is $50 safe?" ──► Approved!)
       │
       └──► 4. HTTP call ──► [:8083 Ledger Service]
                                  │  Saves new balance + receipt + Outbox row in PostgreSQL
                                  │
       ◄── 5. HTTP 202 Accepted ──┘  (Alice sees "Payment Approved!" in ~13 milliseconds!)
                                  │
                     =============│============= (Customer is done! Everything below is async)
                                  ▼
                         [Apache Kafka Topic] ("ariel.transactions.validated")
                                  │
                                  ▼ 6. Background event stream
                         [:8084 Stream Processor]
                                  ├──► Updates Analytics DBs (ClickHouse & ScyllaDB)
                                  └──► Refreshes Cache so [:8085 Query Service] shows $50 instantly
```

Look how clean that separation is:
- **Steps 1–5 (The Fast Path)** only do the bare minimum required to verify and record Alice's $50 safely. That is why Alice gets her receipt in **~13 milliseconds**.
- **Step 6 (The Async Path)** updates heavy dashboards in the background. Even if the analytics database restarts for maintenance, **Alice's checkout still succeeds!**

---

## 5. Try Exploring the Repo on Your Laptop (Zero Docker Required!)

One of our favorite features for beginners in Project Ariel is that **you don't even need Docker, Kafka, or PostgreSQL running to compile and run the test suite**—every service includes automatic embedded/in-memory test modes so you can learn safely on any laptop.

If you have **Java 25** installed, clone the repo and run:

```bash
git clone https://github.com/linhtch90/ariel-system.git
cd ariel-system

# Compiles all shared libraries and all 7 Spring Boot microservices and runs their tests:
./gradlew check --no-daemon
```

Open [`settings.gradle`](https://github.com/linhtch90/ariel-system/blob/main/settings.gradle) in IntelliJ IDEA or VS Code and browse the `services/` folder—you will see the exact 7 microservices from our diagram above!

---

## Series Navigation & Where to Go Next

In **Part 2**, we will open up our code editor and build **your first clean Spring Boot microservice from the inside out**: `@RestController`, Java `record` DTOs, request validation, Virtual Threads, and returning crisp JSON errors when inputs are invalid.

- **Next in Series 0**: [Part 2 — Building Your First Spring Boot Microservice: Controllers, Java `record` DTOs, Validation & Clean Errors ->](./part-02-your-first-springboot-microservice.md)
- **Ready for the Senior Architecture Deep-Dive later?**: [Series 2, Part 1 — Why 80% of Microservices Become Distributed Monoliths (And How to Enforce Clean Boundaries in Code)](../series-2-cloud-native-blueprint/part-01-bounded-contexts-and-monorepo-governance.md)
