# E-Commerce Microservices Platform — Complete Interview Revision Guide

> **Purpose:** Comprehensive, codebase-verified revision guide covering **Core Java (Java 21)**, **Advanced Java**, **Spring Core**, **Spring Boot**, **Spring Security**, **Spring Cloud (Eureka, API Gateway, OpenFeign)**, **Kafka**, **Redis**, **Saga & Outbox Patterns**, and **Resume Q&A** for your interview.
>
> **Note on Scope:** Everything in this guide is mapped directly to the actual modules, classes, annotations, and configurations in this repository (`springboot-ecommerce-microservices-main`). Modules not present in this repository (such as a `transaction-service` or `banking-parent` POM) are not part of this codebase and are excluded here.

---

## 1. Resume Pitch & System Architecture Overview

### Your Resume Summary
> **E-Commerce Microservices Platform (In Progress)** | *Java 21, Spring Boot, Spring Cloud, Microservices, REST APIs, Relational Databases*
> Designed and built a distributed e-commerce backend with decoupled domain services for product catalog, inventory, order processing, and user management. Implemented inter-service REST communication, centralized gateway routing, and structured exception handling for reliable order workflows.

### 60-Second Spoken Elevator Pitch
> "I built a distributed e-commerce backend using **Java 21**, **Spring Boot**, and **Spring Cloud** following a **database-per-service** architecture on MySQL. All external traffic enters through a **Spring Cloud API Gateway** (`8080`), which performs centralized **JWT authentication and role-based authorization** before routing to domain services discovered via **Netflix Eureka** (`8761`).
>
> The core domain services include **User Service** (JWT + BCrypt auth), **Product Service** (catalog, cursor/offset pagination, Redis caching with Kafka invalidation), **Inventory Service** (stock reservations with Redis Lua distributed locks + JPA pessimistic/optimistic locking), **Order Service** (orchestration-based Saga with OpenFeign + Kafka, plus an Outbox model), **Payment Service** (Razorpay order creation, HMAC webhook verification, Kafka events), and **Notification Service** (Kafka consumer sending Email via SMTP and SMS via Twilio)."

### Service & Infrastructure Inventory

| Module / Folder | Port | Database / Infra | Key Responsibilities |
| :--- | :--- | :--- | :--- |
| `sureka-server` | `8761` | — | Netflix Eureka Service Registry (`@EnableEurekaServer`) |
| `api-gateway` | `8080` | Eureka Client | Reactive WebFlux Gateway, `lb://` routing, JWT & RBAC `GlobalFilter`, custom route filter |
| `user-service` | `8086` | `user_db` (MySQL) | Registration, BCrypt hashing, JWT issuance (`jjwt`), Spring Security, Actuator + Zipkin tracing |
| `product-service` | `8085` | `product_db` (MySQL), Redis, Kafka | Product & category CRUD, `@EntityGraph`, offset & cursor pagination, image upload/serve, Redis `@Cacheable` + Kafka invalidation |
| `inventory-service` | `8081` | `inventory_db` (MySQL), Redis, Kafka | Stock check/add, `reserve`/`commit`/`release` with Redis distributed lock + DB locking, Kafka DLT error handler |
| `order-service` | `8083` | `order_db` (MySQL), Kafka | Order creation, Saga Orchestrator (`SagaState`), OpenFeign clients (`InventoryClient`, `PaymentClient`), Kafka `payment-event` consumer, `OutboxEvent` publisher |
| `payment-service` | `8084` | `payment_db` (MySQL), Kafka, Razorpay | Razorpay order creation, Razorpay webhook HMAC verification, `payment-event` Kafka producer |
| `notification-service` | `8082` | Kafka, Gmail SMTP, Twilio | Kafka consumer (`Notification-topic`) sending Email (`JavaMailSender`) and SMS (Twilio SDK) |
| `kafka-infra` | `9092`, `6379` | Docker Compose | Kafka 3.7 in **KRaft mode** (no ZooKeeper) + Redis 7.2 Alpine with AOF persistence |

### High-Level Order & Payment Saga Flow

```
Client
  │
  ▼  POST /api/order (Bearer JWT)
API Gateway (:8080) ──[JwtGatewayFilter: verify JWT, check ROLE, add X-User-Id / X-User-Role]
  │
  ▼  lb://ORDER-SERVICE
Order Service (:8083)
  ├─ 1. Save Order (status = SAGA_STARTED) & SagaState
  ├─ 2. Feign POST /api/inventory/{orderId}/reserve ──► Inventory Service (:8081)
  │       └─ Acquire Redis Lock (SETNX + Lua) -> DB @Transactional reserve -> Release Lock
  ├─ 3. Feign POST /api/payments/saga ────────────────► Payment Service (:8084)
  │       └─ Save Payment (PENDING) -> Create Razorpay Order -> Return gatewayOrderId
  └─ 4. SagaStatus = PAYMENT_PENDING, Step = WAIT_FOR_PAYMENT
  
  (Later, Razorpay calls Webhook)
  ▼  POST /api/payment/webhook/razorpay (X-Razorpay-Signature)
Payment Service (:8084)
  ├─ Verify HMAC-SHA256 webhook signature via Razorpay Utils
  ├─ Update Payment (SUCCESS / FAILED)
  └─ Publish PaymentEvent to Kafka topic "payment-event"
          │
          ▼  @KafkaListener(topics = "payment-event")
Order Service (:8083) [paymentEventConsumer -> orderSagaOrchestrator]
  ├─ If PAYMENT_SUCCESS:
  │     ├─ Feign POST /api/inventory/{orderId}/commit
  │     ├─ Order status = CONFIRMED, SagaStatus = COMPLETED
  │     └─ (If commit fails -> compensateAfterPayment -> Feign refund)
  └─ If PAYMENT_FAILED:
        ├─ Feign POST /api/inventory/{orderId}/release
        └─ Order status = CANCELLED, SagaStatus = FAILED
```

---

## 2. Core Java & Java 21 Topics Used

Every service specifies `<java.version>21</java.version>` in its `pom.xml`. Below are the exact Core Java & Java 21 features used in the codebase and how to explain them.

### 2.1 Java 21 & Modern Language Features
- **Java `record`:**
  - *Where:* `product-service/.../event/ProductCacheEvent.java` (`public record ProductCacheEvent(String eventType, Long productId) {}`).
  - *Interview Talking Points:* Immutable data carrier; automatically generates `private final` fields, canonical constructor, accessors (`eventType()`, `productId()`), `equals()`, `hashCode()`, and `toString()`. Ideal for DTOs and Kafka events.
- **Switch Expressions (`->` arrow syntax):**
  - *Where:* `ProductCacheEventListener.handleProductEvent`, `RazorpayWebhookService.processWebhook`, `paymentEventConsumer.consume`.
  - *Interview Talking Points:* No accidental fall-through (`break` not needed), cleaner expression/block syntax, improves readability when dispatching by event type.
- **Text Blocks (`""" ... """`):**
  - *Where:* Lua release script in `RedisDistributedLock.java`; JPQL queries in `InventoryRepository.java`, `ReservationRepository.java`, and `ProductRepository.java`.
  - *Interview Talking Points:* Multi-line string literals introduced in Java 15 that preserve formatting without `\n` and `+` concatenation clutter.

### 2.2 OOP, Generics, Collections & Streams
- **Generics:**
  - *Where:* `CursorPageResponse<t>`, `Page<ProductDto>`, `ResponseEntity<T>`, `Jws<Claims>`, `KafkaTemplate<String, PaymentEvent>`, `DefaultRedisScript<Long>`, `JpaRepository<Entity, ID>`.
  - *Interview Talking Points:* Compile-time type safety, eliminating unsafe casts. (Note: Java naming convention uses uppercase `T` in `CursorPageResponse<T>`.)
- **Immutable Collection Factory Methods (`List.of`, `Map.of`, `Collections.singletonList`, `Collections.emptyList`):**
  - *Where:* `JwtGatewayFilter` (`PUBLIC_URLS`, `ROLE_API_PERMISSION`), `GlobalExceptionHandler` (`Map.of(...)`), `ProductServiceImpl` (`allowedType`, `allowedExt`), `RedisDistributedLock` (`Collections.singletonList(lockKey)`), `JwtAuthenticationFilter` (`Collections.emptyList()`).
  - *Interview Talking Points:* `List.of` / `Map.of` return unmodifiable collections that reject `null` keys/values and structural modification (`UnsupportedOperationException`). Thread-safe for read-only lookup tables like RBAC rules.
- **Streams, Lambdas & Method References:**
  - *Where:* `PUBLIC_URLS.stream().anyMatch(path::startsWith)` in `JwtGatewayFilter`; `productPage.map(productMapper::toDto)` in `ProductServiceImpl`; `categoryRepo.findAll().stream().map(categoryMapper::toDto).toList()` in `CategoryServiceImpl` (Java 16+ `.toList()` returns an unmodifiable list); `ex.getBindingResult().getFieldErrors().forEach(...)` in `GlobalExceptionHandler`.
- **`Optional<T>`:**
  - *Where:* Spring Data JPA repositories (`findByEmail`, `findBySkuCode`, `findByOrderId`, `findBySagaId`, `findByGatewayOrderId`) paired with `.orElseThrow(() -> new ...)` or `.isPresent()` / `.orElse(null)`.
  - *Interview Talking Points:* Avoids `NullPointerException` and makes absence explicit in return types.

### 2.3 Data Types, Enums, UUID & Strings
- **`BigDecimal` vs `double` for Money:**
  - *Where:* `Order.price` and `Payment.amount` use `BigDecimal` (with `@Column(precision = 12, scale = 2)` on `Payment`), and `RozarpayPaymentGateway` converts rupees to paise via `amount.multiply(BigDecimal.valueOf(100))`. Meanwhile `Product.price` uses `double`.
  - *Interview Talking Points:* Always use `BigDecimal` for financial calculations (`Order`, `Payment`) because IEEE 754 `double` cannot represent base-10 fractions like `0.1` or `0.2` exactly (`0.1 + 0.2 != 0.3`).
- **`Enums` for Finite State Machines:**
  - *Where:* `SagaStatus`, `SagaStep`, `ReservationStatus`, `PaymentStatus`, `PaymentMethod`, `OutboxStatus`.
  - *Interview Talking Points:* Type-safe constants; stored in DB via `@Enumerated(EnumType.STRING)` (never `ORDINAL`, because inserting a new enum constant shifts ordinal numbers and corrupts existing DB rows).
- **`UUID.randomUUID()`:**
  - *Where:* Order numbers (`OrderServiceImpl`), Saga IDs (`SagaState.@PrePersist`), Distributed lock ownership tokens (`RedisDistributedLock`), Transaction IDs (`TransactionGenerator`), Uploaded image filenames (`ProductServiceImpl`), Kafka event IDs (`RazorpayWebhookService`).
- **`String` Handling & Defensive Parsing:**
  - *Where:* `Bearer ` prefix stripping (`authHeader.substring(7)`), file extension extraction (`lastIndexOf(".")`), `PaymentMethod.valueOf(request.getPaymentMethod().toUpperCase())`.

### 2.4 Exception Handling & Resource Safety
- **Custom Unchecked Exceptions vs Checked Exceptions:**
  - Custom `RuntimeException` subclasses: `ResourceNotFoundException`, `ResourceAlreadyExistsException`, `InventoryNotFoundException`, `PaymentNotFoundException`.
  - Checked exceptions handled/propagated: `IOException` (file upload/image serving), `RazorpayException` (wrapped into `IllegalStateException`), `InterruptedException` (in `RedisDistributedLock`).
- **Proper `InterruptedException` Handling:**
  - *Where:* `RedisDistributedLock.acquireLock`:
    ```java
    catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException("Interrupted while acquiring redis lock", e);
    }
    ```
  - *Why interviewers love this:* Catching `InterruptedException` clears the thread's interrupt flag; calling `Thread.currentThread().interrupt()` restores it so callers/executors know the thread was interrupted.
- **`try-finally` Lock Release Guarantee:**
  - *Where:* `InventoryService.reserve` acquires `redisLock.acquireLock(lockKey)` before `try` and always calls `redisLock.releaseLock(lockKey, token)` inside `finally`.

---

## 3. Concurrency, Multithreading & Locking (Java + Distributed)

- **`ExecutorService`, `CountDownLatch`, `AtomicInteger`:**
  - *Where:* `inventory-service/src/test/java/com/ecommerce/inventory/InventoryConcurrencyTest.java`.
  - *How it works:* Spawns 10 threads via `Executors.newFixedThreadPool(10)`. All 10 threads block on `latch.await()` (`CountDownLatch(1)`). Calling `latch.countDown()` releases all 10 threads simultaneously to simulate a true concurrent burst (thundering herd) on `inventoryService.reserve(...)`. Tracks outcomes thread-safely using `AtomicInteger` (`successCount`, `failureCount`) and waits with `executorService.awaitTermination(15, TimeUnit.SECONDS)`.
- **Volatile / Atomic vs Synchronized vs Distributed Locks:**
  - `synchronized` or `ReentrantLock` only protects threads inside **one JVM**. In microservices (multiple `inventory-service` instances), an in-JVM lock fails. Therefore this project uses **Redis Distributed Lock** + **Database Locking**.
- **Redis Distributed Lock (`RedisDistributedLock.java`):**
  - **Acquire:** `redisTemplate.opsForValue().setIfAbsent(lockKey, token, LOCK_TTL)` (atomic `SET key value NX EX 60`). Retries every `100ms` up to `5000ms`.
  - **Unique Owner Token:** Stores a random `UUID` as value, not `"locked"`.
  - **Release (Lua Script):** Executes an atomic Redis Lua script (`DefaultRedisScript<Long>`) checking `if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('del', KEYS[1])`.
  - *Why Lua?* If Thread A's lock expires (60s TTL) while GC pauses, and Thread B acquires the lock, a naive `DEL` by Thread A would delete Thread B's lock. Comparing the token + deleting atomically in Redis Lua prevents this.
- **Database Pessimistic vs Optimistic Locking:**
  - **Pessimistic Write Lock:** `@Lock(LockModeType.PESSIMISTIC_WRITE)` (`SELECT ... FOR UPDATE`) in `InventoryRepository.findBySkuCodeForUpdate` and `ReservationRepository.findByOrderIdForUpdate` used during `commit` and `release`. Blocks concurrent DB transactions from modifying the row until commit/rollback.
  - **Optimistic Lock:** `@Version private Long version;` on `Inventory`, `InventoryReservation`, and `SagaState`. Hibernate checks `WHERE id = ? AND version = ?` on update and throws `OptimisticLockingFailureException` if another transaction modified the row in between.

---

## 4. Advanced Java, Jakarta EE, JPA/Hibernate & NIO

### 4.1 Spring Data JPA & Hibernate
- **Entity Mapping & Constraints:**
  - `@Entity`, `@Table(name = ..., indexes = {@Index(...)}, uniqueConstraints = {@UniqueConstraint(...)})`.
  - Indexes defined on `orders` (`order_number`, `order_status`, composite `(order_status, sku_code)`), `saga_state`, `outbox_Events` (`status, createdAt`), `inventory` (`sku_code`), `payments` (`orderId`, `transactionId`).
  - `@Id`, `@GeneratedValue(strategy = GenerationType.IDENTITY)` (MySQL `AUTO_INCREMENT`).
  - `@Lob` on `OutboxEvent.payload` for large JSON payloads.
- **Relationships & Fetching:**
  - Bidirectional `@ManyToOne(fetch = FetchType.LAZY)` (`Product -> Category`) and `@OneToMany(mappedBy = "category", cascade = CascadeType.ALL)` (`Category -> List<Product>`).
  - *Interview Question: Why `LAZY` on `@ManyToOne`?* Default for `@ManyToOne` is `EAGER`, which causes unnecessary joins/queries even when category isn't needed. Changing to `LAZY` avoids eager loading, and when category *is* needed, `ProductRepository.findAllWithCategory` uses `@EntityGraph(attributePaths = {"category"})` to fetch it in a single join query — **solving the N+1 query problem**.
- **JPA Lifecycle Callbacks:**
  - `@PrePersist` and `@PreUpdate` on `User`, `Product`, `Payment`, `SagaState` to automatically manage `createdAt`, `updatedAt`, and defaults (`sagaId`, `retryCount`).
- **JPQL Queries & Derived Query Methods:**
  - Derived methods: `existsByEmail`, `findByEmail`, `findByOrderId`, `findTop100ByStatusOrderByCreatedAtAsc`.
  - Custom JPQL (`@Query`): dynamic optional filter query (`:keyword IS NULL OR ...`) in `ProductRepository.advanceFilter`, case-insensitive `LIKE` search, and cursor query.
- **Offset Pagination vs Cursor-Based Pagination:**
  - *Offset (`Pageable` / `PageRequest.of(page, size, sort)`):* Easy random page jump, returns total count, but degrades on deep offsets (`OFFSET 100000`) and shifts rows on inserts/deletes.
  - *Cursor (`ProductServiceImpl.getProductByCursor`):* Fetches `PageRequest.of(0, size + 1)` where `p.id > :cursor ORDER BY id ASC`. Checks `products.size() > size` to determine `hasNext` without running a slow `COUNT(*)` query! Removes the extra item and returns `nextCursor = lastItem.getId()`.

### 4.2 Bean Validation (`jakarta.validation`)
- Annotations used on DTOs: `@NotBlank`, `@NotNull`, `@Email`, `@Size(min = 6)`, `@Min(1)`.
- Triggered in controllers via `@Valid @RequestBody ...`. Failures throw `MethodArgumentNotValidException`, caught by `GlobalExceptionHandler` to return field-level validation error maps (`400 Bad Request`).

### 4.3 Java NIO File I/O & Binary Serving
- *Where:* `ProductServiceImpl.uploadImage` and `ImageServeController.getImage`.
- Validates empty file, max size (`2MB`), MIME content type (`image/jpeg`, `image/png`, `image/jpg`), and extension.
- Generates collision-free filename with `UUID.randomUUID()`, writes bytes via `Files.write(filePath, file.getBytes())`, and serves images via `UrlResource(path.toUri())` returning `ResponseEntity<Resource>` with `MediaType.IMAGE_JPEG`.

### 4.4 Serialization & Cryptography
- **Jackson (`ObjectMapper`):** Custom `RedisConfig` configures `JavaTimeModule`, disables `WRITE_DATES_AS_TIMESTAMPS` (ISO-8601 dates instead of numeric timestamps), and enables polymorphic typing (`activateDefaultTyping(..., NON_FINAL, JsonTypeInfo.As.PROPERTY)`) so Redis deserializes cached DTOs back to the exact Java type.
- **`org.json.JSONObject`:** Used to construct Razorpay order options and parse incoming Razorpay webhook JSON payloads.
- **HMAC-SHA Signatures:**
  - JWT signing/verification: `Keys.hmacShaKeyFor(secret.getBytes())` (`SecretKey`) with `jjwt` (`0.12.5`).
  - Razorpay webhook verification: `Utils.verifyWebhookSignature(payload, signature, webhookSecret)`.

---

## 5. Spring Framework Core Topics Used

- **IoC Container & Dependency Injection:**
  - Predominantly **constructor injection** via Lombok `@RequiredArgsConstructor` on `private final` fields (testable, immutable, fails fast on circular dependencies).
  - `@Autowired` field injection also appears in `UserController` and `JwtGatewayFilter` (be ready to explain why constructor injection is preferred over field injection!).
- **Stereotype Annotations & Configuration:**
  - `@Component`, `@Service`, `@Repository`, `@RestController`, `@RestControllerAdvice`, `@Configuration`, `@Bean`.
  - `@PostConstruct` in `JwtUtil` (gateway) and `TwilioConfig` (notification) to run initialization logic after `@Value` properties are injected.
- **Spring AOP & Proxy Behavior (`@Transactional`, `@Cacheable`):**
  - *Crucial Codebase Example:* Look at why `InventoryService` delegates `reserve(...)` to a separate bean `InventoryReservationTxService`:
    1. **Self-invocation pitfall:** Spring `@Transactional` uses dynamic proxies. Calling a `@Transactional` method from another method inside the *same* class bypasses the proxy and runs without a transaction. Putting `reserve` in `InventoryReservationTxService` guarantees the proxy intercepts the call.
    2. **Lock ordering pitfall:** If `@Transactional` were on `InventoryService.reserve`, Spring would open the DB transaction *before* acquiring the Redis lock and commit *after* releasing the Redis lock—causing another thread to acquire the Redis lock and read stale uncommitted DB data! Having `InventoryService` acquire/release the Redis lock around `reservationTxService.reserve()` ensures the DB transaction commits *before* the Redis lock is released.
- **Transaction Management (`@Transactional`):**
  - Used in `OrderServiceImpl`, `orderSagaOrchestrator`, `OrderOutboxPublisher`, `PaymentServiceImpl`, `InventoryService`, `InventoryReservationTxService`.
  - Default propagation is `REQUIRED`; rolls back automatically on unchecked (`RuntimeException`) exceptions.
- **Spring Scheduling (`@EnableScheduling`, `@Scheduled`):**
  - `RefreshScheduler` (`ProductServiceApplication`): `@Scheduled(fixedDelay = 60000)` periodically warms/refreshes cache.
  - `OrderOutboxPublisher`: `@Scheduled(fixedDelay = 1000)` polls `outbox_Events` for `NEW` events. (Note: `@EnableScheduling` is currently commented out on `OrderServiceApplication` while the active path uses the synchronous/event-driven Saga.)

---

## 6. Spring Boot Topics Used

- **Parent POM & Auto-Configuration:**
  - `spring-boot-starter-parent` (`3.5.7` across most services, `3.5.9` on `api-gateway`, `4.0.0`/`4.0.1` on `sureka-server`/`notification-service`).
  - Starters: `web`, `webflux`, `data-jpa`, `data-redis`, `cache`, `validation`, `security`, `actuator`, `mail`, `spring-kafka`, `test`.
- **Externalized Configuration:**
  - Mix of `application.properties` (ports, `spring.application.name`, MySQL datasource, JWT secret/expiration) and `application.yml` (Kafka, Redis, Gateway routes, Razorpay, Twilio, Zipkin tracing).
  - Test profile (`application-test.properties`) activated via `@ActiveProfiles("test")` in `InventoryConcurrencyTest`.
- **REST API Design & Controllers:**
  - `@RestController`, `@RequestMapping`, `@GetMapping`, `@PostMapping`, `@PutMapping`, `@DeleteMapping`.
  - Parameter binding: `@PathVariable`, `@RequestParam` (with `required = false` and `defaultValue`), `@RequestBody`, `@RequestHeader("X-Razorpay-Signature")`.
  - Explicit HTTP status codes via `ResponseEntity`: `201 Created` (`HttpStatus.CREATED`), `200 OK`, `404 Not Found`, `409 Conflict`, `400 Bad Request`, `401 Unauthorized`, `403 Forbidden`.
- **Structured Exception Handling (`@RestControllerAdvice`):**
  - *Where:* `GlobalExceptionHandler` in `user-service` and `payment-service`.
  - Handles domain exceptions (`ResourceNotFoundException` -> `404`, `ResourceAlreadyExistsException` -> `409`, `PaymentNotFoundException` -> `404`), validation errors (`MethodArgumentNotValidException` -> `400` with field map), and fallback `Exception.class` -> `500`.
- **Observability (Actuator + Micrometer + Zipkin):**
  - `spring-boot-starter-actuator` included across core services (`user`, `product`, `inventory`, `order`, `payment`).
  - `user-service` configures **Micrometer Tracing + Brave + Zipkin** (`micrometer-tracing-bridge-brave`, `zipkin-reporter-brave`) with `management.tracing.sampling.probability: 1.0` and Zipkin endpoint `http://localhost:9411/api/v2/spans`.

---

## 7. Spring Security & Gateway Authentication/Authorization

Security is split cleanly across **two layers**:

### 7.1 `user-service` (Identity Provider & Token Issuer)
- **Password Hashing:** `BCryptPasswordEncoder` bean (`SecurityConfig`) encodes passwords on registration (`UserMapper`) and verifies them on login (`passwordEncoder.matches(...)`).
- **Stateless `SecurityFilterChain`:**
  - `csrf(csrf -> csrf.disable())` — safe for stateless JWT REST APIs (no browser session cookies).
  - `sessionCreationPolicy(SessionCreationPolicy.STATELESS)` — no `HttpSession` created or used.
  - `authorizeHttpRequests(...)` — permits `/api/users/register`, `/api/users/login`, `/actuator/**`; requires authentication for all other endpoints.
  - `addFilterBefore(JwtFilter, UsernamePasswordAuthenticationFilter.class)` — inserts custom `JwtAuthenticationFilter`.
- **`JwtAuthenticationFilter` (`OncePerRequestFilter`):**
  - Guarantees execution once per request.
  - Reads `Authorization: Bearer <token>`, validates signature/expiration via `JwtUtil`, extracts `userId`, and populates `SecurityContextHolder.getContext().setAuthentication(...)` with `UsernamePasswordAuthenticationToken`. On failure, calls `SecurityContextHolder.clearContext()`.
- **JWT Structure (`JwtUtil` using `jjwt 0.12.5`):**
  - Claims: `subject` (`userId`), custom claims `email` and `role`, `issuedAt`, `expiration` (`86400000 ms` = 24h), signed with HMAC-SHA `SecretKey`.

### 7.2 `api-gateway` (Centralized Edge Security & RBAC)
- **`JwtGatewayFilter implements GlobalFilter, Ordered` (`getOrder() = -1`):**
  - Runs early (`-1`) before routing filters on every incoming request (`ServerWebExchange`).
  - **Public Routes:** Bypasses token check for `/api/users/register`, `/api/users/login`, `/products/images`.
  - **Authentication (`401 Unauthorized`):** Verifies `Authorization: Bearer ...` header and validates JWT signature/expiry via `JwtUtil.validateToken(token)`.
  - **Role-Based Access Control (`403 Forbidden`):** Strips optional `ROLE_` prefix and checks `ROLE_API_PERMISSION` map by `(role, HTTP method, path prefix)` for `ADMIN` and `USER`.
  - **Header Propagation (Context Forwarding):** Mutates the reactive `ServerHttpRequest` to inject `X-User-Id` and `X-User-Role` headers for downstream microservices, avoiding redundant JWT parsing downstream.

---

## 8. Spring Cloud & Microservices Technologies

### 8.1 Service Discovery — Netflix Eureka (`sureka-server`)
- **Server (`sureka-server`):** Annotated with `@EnableEurekaServer`, runs on port `8761`, sets `eureka.client.register-with-eureka=false` and `fetch-registry=false` so it does not try to register with itself.
- **Clients:** Microservices include `spring-cloud-starter-netflix-eureka-client` and `@EnableDiscoveryClient`, registering their `spring.application.name` and fetching the registry cache (`http://localhost:8761/eureka`).
- **Interview Talking Points:** Client-side discovery + heartbeat renewals (default 30s), self-preservation mode when heartbeats drop below threshold, decoupling physical `host:port` from logical service names.

### 8.2 API Gateway — Spring Cloud Gateway (`api-gateway`)
- **Reactive Stack:** Built on `spring-boot-starter-webflux` + Netty (`spring-cloud-starter-gateway-server-webflux`), NOT Tomcat/Servlet MVC. Non-blocking event loop handles high concurrency with fewer threads.
- **Client-Side Load Balancing:** Routes use `uri: lb://SERVICE-NAME` powered by `spring-cloud-starter-loadbalancer` + Eureka service registry.
- **Route Configuration (`application.yml`):** Explicit routes for `USER-SERVICE`, `PRODUCT-SERVICE`, `INVENTORY-SERVICE`, `PAYMENT-SERVICE`, `ORDER-SERVICE` with `Path` predicates (`discovery.locator.enabled: false` so only explicitly exposed routes are reachable).
- **Filter Types:**
  - `GlobalFilter` (`CustomGlobalFilter`, `JwtGatewayFilter`): Applies to *all* routes; demonstrates pre-processing and post-processing (`chain.filter(exchange).then(Mono.fromRunnable(...))`).
  - `AbstractGatewayFilterFactory` (`CustomRouteFilter`): Route-specific filter attached in `application.yml` (`filters: - CustomRouteFilter`) that mutates the request to add `X-Route-Header: Added-By-Gateway`.

### 8.3 Inter-Service REST Communication — OpenFeign
- **Where:** Enabled via `@EnableFeignClients` in `OrderServiceApplication` and `PaymentServiceApplication`.
- **Feign Interfaces:**
  - `order-service`: `InventoryClient` (`@FeignClient(name = "inventory-service")` calling `/reserve`, `/commit`, `/release`), `PaymentClient` (`@FeignClient(name = "payment-service")` calling `/api/payments/saga`, `/refund`), and `InventoryFeignClient`.
  - `payment-service`: `OrderClient`, `InventoryClient` (legacy direct calls commented out when migrated to Kafka + Saga).
- **Interview Talking Points:** Declarative REST client using Spring MVC annotations (`@PostMapping`, `@PathVariable`, `@RequestParam`, `@RequestBody`); integrates automatically with Eureka + Spring Cloud LoadBalancer so you never hardcode URLs.

---

## 9. Kafka, Redis, Saga, Outbox & External Integrations

### 9.1 Apache Kafka (`kafka-infra` + `spring-kafka`)
- **KRaft Mode (`docker-compose.yml`):** Runs Kafka 3.7 with `KAFKA_ENABLE_KRAFT=yes` and `KAFKA_CFG_PROCESS_ROLES=broker,controller` — eliminates ZooKeeper dependency.
- **Topic Configuration (`KafkaTopicConfig`):** Programmatic `NewTopic` bean for `order-event` with `3` partitions and `1` replica.
- **Reliable Producer (`order-service` `application.yml`):**
  - `acks: all` (leader + all in-sync replicas must acknowledge).
  - `enable.idempotence: true` (prevents duplicate messages on producer retries within a session).
  - `max.in.flight.requests.per.connection: 5` (safe with idempotence enabled).
  - `compression.type: lz4`, `delivery.timeout.ms: 120000`, `request.timeout.ms: 30000`.
  - Keyed messages (`orderId` / `productId`) guarantee ordering per aggregate key within a partition.
- **Resilient Consumer (`inventory-service` `KafkaConsumerConfig`):**
  - Uses `ErrorHandlingDeserializer` wrapping `JsonDeserializer` (prevents infinite poison-pill crash loops on malformed JSON).
  - Uses `spring.json.type.mapping` to map producer DTO class (`com.ecommerce.order.event.OrderPlacedEvent`) to consumer DTO class (`com.ecommerce.inventory.event.OrderPlacedEvent`).
  - Configures `DefaultErrorHandler` with `ExponentialBackOff` (`1s` initial, `2.0x` multiplier, `10s` max, `5` attempts) + `DeadLetterPublishingRecoverer` forwarding unrecoverable records to `<topic>.DTL`.

### 9.2 Redis (Caching & Distributed Locking)
- **Container (`docker-compose.yml`):** `redis:7.2-alpine` with `--appendonly yes` (AOF durability) and healthcheck (`redis-cli ping`).
- **Caching (`product-service`):**
  - `Lettuce` connection pool (`max-active: 20`, `max-idle: 10`, `min-idle: 5`).
  - `RedisCacheManager` configured with `product-service::` key prefix, `disableCachingNullValues()`, `transactionAware()`, default 30m TTL, `productCache` 20m TTL, `categoryCache` 5h TTL, and JSON serialization.
  - `@Cacheable(value = "productCache", key = "#id")` in `ProductServiceImpl.getProductById`.
  - Cache-aside + scheduled refresh (`RefreshScheduler` + `ProductCacheRefreshService`) + event-driven cache eviction via Kafka (`ProductEventPublisher` / `ProductCacheEventListener`).
- **Distributed Locking (`inventory-service`):** `StringRedisTemplate` + `SETNX` + TTL + Lua atomic release.

### 9.3 Distributed Transaction Patterns
- **Orchestration-Based Saga (`orderSagaOrchestrator`):**
  - *Why Saga instead of 2PC (Two-Phase Commit)?* 2PC locks resources across microservices and doesn't scale across independent databases or external gateways like Razorpay.
  - *Orchestration vs Choreography:* `orderSagaOrchestrator` centrally coordinates steps (`RESERVE_INVENTORY` -> `CREATE_PAYMENT` -> `WAIT_FOR_PAYMENT` -> `COMMIT_INVENTORY` -> `CONFIRM_ORDER`) and persists state machine progress in `saga_state` (`SagaState`, `SagaStatus`, `SagaStep`), avoiding cyclic event spaghetti.
  - *Compensating Transactions:* `compensate()` releases inventory if payment creation fails; `handlePaymentFailure()` releases inventory and cancels order; `compensateAfterPayment()` refunds payment if inventory commit fails after payment succeeds.
- **Transactional Outbox Pattern (`OutboxEvent` + `OrderOutboxPublisher`):**
  - *Problem Solved (Dual-Write Problem):* Writing to MySQL and publishing to Kafka are two separate systems—if the DB commits and Kafka fails (or app crashes between them), state diverges.
  - *Solution:* Save `Order` and `OutboxEvent` (`status = NEW`) in the **same local ACID transaction**, then have `@Scheduled` `OrderOutboxPublisher` poll `findTop100ByStatusOrderByCreatedAtAsc(OutboxStatus.NEW)`, send synchronously to Kafka (`.get()`), and mark `PUBLISHED`.
- **Idempotency Patterns:**
  - `InventoryReservationTxService`: Checks `reservationRepo.findByOrderId(orderId)` with unique constraint `uk_reservation_order` before deducting stock; `commit` and `release` check current `ReservationStatus` before mutating.
  - `ProcessedOrder` entity (`inventory-service`) with unique `orderId` for idempotent consumer tracking.
  - `orderSagaOrchestrator`: Checks `SagaStatus` (`COMPLETED`, `FAILED`, `PAYMENT_SUCCESS`, `INVENTORY_COMMITTED`) to ignore duplicate or out-of-order late `PAYMENT_FAILED` Kafka events.

### 9.4 Payment & Notification Integrations
- **Razorpay (`payment-service`):** Creates Razorpay order (`razorpay-java` SDK) with amount in paise; verifies async webhook authenticity using `Utils.verifyWebhookSignature(payload, signature, webhookSecret)` (`X-Razorpay-Signature` header) before updating payment status and emitting `payment-event`.
- **Email & SMS (`notification-service`):** Consumes `NotificationEvent` on `Notification-topic` and dispatches via `JavaMailSender` (`SimpleMailMessage` over Gmail SMTP STARTTLS) or Twilio `Message.creator(...)`.

---

## 10. Resume-Aligned Interview Questions & Model Answers

### Q1: Walk me through how a request flows from the client to your backend services.
**Answer:** Every request hits `api-gateway` (`8080`, Netty/WebFlux). First, `JwtGatewayFilter` (`Ordered = -1`) checks if the path is in `PUBLIC_URLS` (`/api/users/register`, `/api/users/login`, `/products/images`). Otherwise, it validates the `Bearer` JWT using HMAC-SHA (`JwtUtil`), extracts `role` and `userId`, checks HTTP method + path permissions in `ROLE_API_PERMISSION` (returning `401` if unauthenticated or `403` if unauthorized), mutates the request to inject `X-User-Id` and `X-User-Role`, and forwards it using `lb://SERVICE-NAME` resolved via Eureka + Spring Cloud LoadBalancer.

### Q2: How do your microservices communicate with each other, and why did you use both REST (OpenFeign) and Kafka?
**Answer:** I use **synchronous OpenFeign REST calls** when the caller needs an immediate response or strict step confirmation—for example, `order-service` calling `inventory-service` to reserve stock and `payment-service` to create a Razorpay order during `startSaga`. I use **asynchronous Apache Kafka** when decoupling workflows or handling long-running external callbacks—such as `payment-service` publishing `payment-event` after a Razorpay webhook, `product-service` broadcasting cache invalidation events, and `notification-service` consuming `Notification-topic` for email/SMS.

### Q3: How do you prevent overselling inventory under high concurrency?
**Answer:** In `inventory-service`, stock reservation uses a multi-layered approach:
1. **Redis Distributed Lock (`RedisDistributedLock`)**: Acquires a SKU-level lock (`SETNX` with 60s TTL + UUID owner token) before entering the DB transaction, and releases it atomically in `finally` using a Redis Lua script.
2. **Proxy-Safe Transaction Boundary (`InventoryReservationTxService`)**: The Redis lock is acquired *outside* `@Transactional` in a separate Spring bean so the DB transaction commits before the lock is released and Spring AOP proxies aren't bypassed.
3. **Database Guarantees**: Unique constraint on `orderId` (`uk_reservation_order`) for idempotency, `@Lock(LockModeType.PESSIMISTIC_WRITE)` (`SELECT ... FOR UPDATE`) on `commit`/`release`, and `@Version` for optimistic locking. Verified with a 10-thread `CountDownLatch` test (`InventoryConcurrencyTest`).

### Q4: How do you handle failures in a distributed order workflow without distributed 2PC locks?
**Answer:** I implemented an **Orchestration-based Saga** in `orderSagaOrchestrator` backed by a `saga_state` table (`SagaStatus`, `SagaStep`). If `reserveInventory` or `createPayment` fails synchronously, `compensate()` calls `inventoryClient.release(orderId)`. If Razorpay later emits a `PAYMENT_FAILED` webhook via Kafka, `handlePaymentFailure()` releases the reserved inventory and marks the order `CANCELLED`. If inventory commit fails *after* payment succeeded, `compensateAfterPayment()` triggers a payment refund compensation.

### Q5: How did you handle structured exception handling across services?
**Answer:** Services like `user-service` and `payment-service` use `@RestControllerAdvice` (`GlobalExceptionHandler`) with `@ExceptionHandler` methods to translate custom domain exceptions (`ResourceNotFoundException` -> `404`, `ResourceAlreadyExistsException` -> `409`, `PaymentNotFoundException` -> `404`) and DTO validation failures (`MethodArgumentNotValidException` -> `400` field error map) into consistent JSON error responses rather than exposing stack traces.

### Q6: How do you ensure Kafka messages aren't lost or crash consumers in a loop?
**Answer:** On the producer side (`order-service`), Kafka is configured with `acks: all`, `enable.idempotence: true`, and `lz4` compression. On the consumer side (`inventory-service`), `ErrorHandlingDeserializer` wraps `JsonDeserializer` to handle bad payloads cleanly, and `KafkaConsumerConfig` registers a `DefaultErrorHandler` with `ExponentialBackOff` (1s to 10s, 5 attempts) and a `DeadLetterPublishingRecoverer` that sends poison messages to `<topic>.DTL`.

### Q7: How did you optimize Product Service database queries and caching?
**Answer:**
1. Solved the **N+1 problem** in `ProductRepository.findAllWithCategory` using `@EntityGraph(attributePaths = {"category"})`.
2. Implemented **cursor-based pagination** (`getProductByCursor`) fetching `size + 1` records to detect `hasNext` without a costly `COUNT(*)` query.
3. Configured **Redis caching** (`RedisCacheManager` with `productCache` 20m TTL, `categoryCache` 5h TTL, Jackson `JavaTimeModule`) combined with `@Cacheable` and Kafka-based cache eviction.

---

## 11. Honest "In-Progress" Checklist (Great for Senior-Level Follow-Ups)

Since your resume explicitly says **(In Progress)**, knowing what is still being hardened shows strong engineering maturity if an interviewer asks *"What would you improve next?"*:

1. **Standardize `GlobalExceptionHandler` & Spring Boot versions:** `GlobalExceptionHandler` is implemented in `user-service` and `payment-service`; extending a shared error contract to `order-service`, `product-service`, and `inventory-service` (and aligning Boot `3.5.x` vs `4.0.x` across modules) is next.
2. **Complete Saga Refund & Webhook Security:** Add the `POST /api/payments/{paymentId}/refund` endpoint in `PaymentController`, pass `saga.getPaymentId()` (instead of `event.getEventId()`) into `compensateAfterPayment`, and whitelist `/api/payment/webhook/razorpay` in `JwtGatewayFilter.PUBLIC_URLS` since Razorpay calls it without a user JWT.
3. **Fix Configuration Typos & Topic Consistency:**
   - `ProductEventPublisher` publishes to `"product-cache-evet"` while `ProductCacheEventListener` listens on `"product-cache-event"`.
   - `order-service/application.yml` has `reties: 10` instead of `retries: 10`.
   - `notification-service/application.yml` has `spring.json.trusted.package` (should be `spring.json.trusted.packages`), and `TwilioConfig` passes `(authToken, accountSid)` instead of `(accountSid, authToken)`.
4. **Move Secrets to Environment Variables:** Externalize `jwt.secret`, MySQL passwords, `razorpay.secret`, Gmail password, and Twilio `auth-token` out of committed `.yml`/`.properties` files.
5. **Distributed Tracing Across All Services & Resilience4j:** Extend Micrometer + Zipkin tracing (currently in `user-service`) to all services, and add Resilience4j Circuit Breakers/Timeouts around OpenFeign clients.
