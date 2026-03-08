# E2E Full-Stack Tests

**Test goal**: Verify complete business flows across multiple services/components — from HTTP/gRPC entry point to database persistence, event publishing, and cache writes.
**External dependencies**: All real (testcontainers), nothing mocked.
**What not to test**: Individual component details (that's each layer's job); only verify "does the whole chain work?"

---

## When to Write E2E Tests

E2E tests are expensive (multiple containers, slow startup) — don't overuse them. Appropriate scenarios:

- Core business flows (checkout, payment, registration)
- Cross-service data consistency (write to DB and publish event, consumer handles it correctly)
- Regression protection (complete flows that previously had bugs)

**Rule**: E2E test count should be far fewer than Repository/Service/Handler layer tests.

---

## Infrastructure Setup (parallel container startup)

```go
//go:build integration

package e2e_test

import (
    "bytes"
    "context"
    "database/sql"
    "encoding/json"
    "fmt"
    "net/http"
    "net/http/httptest"
    "sync"
    "testing"
    "time"

    goredis "github.com/redis/go-redis/v9"
    "github.com/stretchr/testify/suite"
    "github.com/testcontainers/testcontainers-go"
    "github.com/testcontainers/testcontainers-go/modules/kafka"
    "github.com/testcontainers/testcontainers-go/modules/postgres"
    "github.com/testcontainers/testcontainers-go/modules/redis"
    "github.com/testcontainers/testcontainers-go/wait"
    "github.com/twmb/franz-go/pkg/kgo"
    "github.com/google/uuid"
    _ "github.com/lib/pq"
)

type E2ESuite struct {
    suite.Suite
    ctx context.Context

    // containers
    pgContainer    *postgres.PostgresContainer
    redisContainer *redis.RedisContainer
    kafkaContainer *kafka.KafkaContainer

    // clients (for assertions, not for driving the code under test)
    db          *sql.DB
    redisClient *goredis.Client
    kafkaBrokers []string

    // application entry point under test
    server *httptest.Server
}

func (s *E2ESuite) SetupSuite() {
    s.ctx = context.Background()

    // Start all containers in parallel to save time
    var wg sync.WaitGroup
    var pgErr, redisErr, kafkaErr error

    wg.Add(3)
    go func() { defer wg.Done(); s.pgContainer, pgErr = startPostgres(s.ctx) }()
    go func() { defer wg.Done(); s.redisContainer, redisErr = startRedis(s.ctx) }()
    go func() { defer wg.Done(); s.kafkaContainer, kafkaErr = startKafka(s.ctx) }()
    wg.Wait()

    s.Require().NoError(pgErr, "postgres failed to start")
    s.Require().NoError(redisErr, "redis failed to start")
    s.Require().NoError(kafkaErr, "kafka failed to start")

    s.initClients()
    s.server = httptest.NewServer(buildApp(s.db, s.redisClient, s.kafkaBrokers))
}

func (s *E2ESuite) TearDownSuite() {
    s.server.Close()
    s.db.Close()
    s.redisClient.Close()
    s.pgContainer.Terminate(s.ctx)
    s.redisContainer.Terminate(s.ctx)
    s.kafkaContainer.Terminate(s.ctx)
}

func (s *E2ESuite) SetupTest() {
    s.db.ExecContext(s.ctx, "TRUNCATE users, orders CASCADE")
    s.redisClient.FlushAll(s.ctx)
}

func TestE2ESuite(t *testing.T) {
    suite.Run(t, new(E2ESuite))
}
```

---

## Typical E2E Scenarios

### Complete Business Flow

```go
// Register → place order → verify DB + event + cache are all correct
func (s *E2ESuite) TestOrderFlow_CreatesOrderAndPublishesEvent() {
    // Step 1: register user
    userResp := s.mustPost("/users", map[string]string{
        "name": "Alice", "email": "alice@example.com",
    })
    s.Equal(http.StatusCreated, userResp.StatusCode)
    var user map[string]any
    s.decodeJSON(userResp, &user)
    userID := user["id"].(string)

    // Step 2: place order
    orderResp := s.mustPost("/orders", map[string]any{
        "user_id": userID,
        "items":   []map[string]any{{"sku": "ITEM-1", "qty": 2}},
    })
    s.Equal(http.StatusCreated, orderResp.StatusCode)
    var order map[string]any
    s.decodeJSON(orderResp, &order)
    orderID := order["id"].(string)

    // Step 3: verify DB persistence
    var count int
    s.db.QueryRowContext(s.ctx,
        "SELECT COUNT(*) FROM orders WHERE id=$1 AND user_id=$2", orderID, userID,
    ).Scan(&count)
    s.Equal(1, count, "order should be persisted in DB")

    // Step 4: verify Kafka received the event
    event := s.consumeEvent("order-events", 5*time.Second)
    s.Require().NotNil(event, "order.created event not published within timeout")
    s.Equal("order.created", event["type"])
    s.Equal(orderID, event["order_id"])

    // Step 5: verify Redis cached the order
    cached := s.redisClient.Get(s.ctx, "order:"+orderID).Val()
    s.NotEmpty(cached, "order should be cached in Redis")
}
```

### Cross-service Data Consistency

```go
// Verify that the event consumer correctly handled the upstream published event
func (s *E2ESuite) TestUserCreated_TriggersWelcomeEmail() {
    // Subscribe to email-notifications topic before registering to avoid missing the event
    consumer := s.newConsumer("email-notifications")
    defer consumer.Close()

    s.mustPost("/users", map[string]string{
        "name": "Bob", "email": "bob@example.com",
    })

    notif := s.consumeEventFrom(consumer, 5*time.Second)
    s.Require().NotNil(notif, "welcome email notification not published")
    s.Equal("bob@example.com", notif["to"])
    s.Equal("welcome", notif["template"])
}
```

### Idempotency Verification

```go
func (s *E2ESuite) TestCreateOrder_Idempotent_SameRequestTwice() {
    payload := map[string]any{
        "idempotency_key": "key-abc123",
        "user_id":         s.existingUserID(),
        "items":           []map[string]any{{"sku": "ITEM-1", "qty": 1}},
    }

    resp1 := s.mustPost("/orders", payload)
    resp2 := s.mustPost("/orders", payload)

    s.Equal(http.StatusCreated, resp1.StatusCode)
    s.Equal(http.StatusOK, resp2.StatusCode) // second request returns existing result

    var o1, o2 map[string]any
    s.decodeJSON(resp1, &o1)
    s.decodeJSON(resp2, &o2)
    s.Equal(o1["id"], o2["id"], "idempotent requests should return same order ID")

    // Only one record in DB
    var count int
    s.db.QueryRowContext(s.ctx, "SELECT COUNT(*) FROM orders").Scan(&count)
    s.Equal(1, count)
}
```

---

## Helper Methods

```go
func (s *E2ESuite) mustPost(path string, body any) *http.Response {
    data, _ := json.Marshal(body)
    resp, err := s.server.Client().Post(
        s.server.URL+path, "application/json", bytes.NewReader(data),
    )
    s.Require().NoError(err)
    return resp
}

func (s *E2ESuite) decodeJSON(resp *http.Response, v any) {
    defer resp.Body.Close()
    s.Require().NoError(json.NewDecoder(resp.Body).Decode(v))
}

func (s *E2ESuite) consumeEvent(topic string, timeout time.Duration) map[string]any {
    consumer := s.newConsumer(topic)
    defer consumer.Close()
    return s.consumeEventFrom(consumer, timeout)
}

func (s *E2ESuite) consumeEventFrom(consumer *kgo.Client, timeout time.Duration) map[string]any {
    ctx, cancel := context.WithTimeout(s.ctx, timeout)
    defer cancel()

    fetches := consumer.PollFetches(ctx)
    if fetches.Err() != nil || fetches.NumRecords() == 0 {
        return nil
    }
    var result map[string]any
    fetches.EachRecord(func(r *kgo.Record) {
        json.Unmarshal(r.Value, &result)
    })
    return result
}

func (s *E2ESuite) newConsumer(topic string) *kgo.Client {
    c, err := kgo.NewClient(
        kgo.SeedBrokers(s.kafkaBrokers...),
        kgo.ConsumeTopics(topic),
        kgo.ConsumerGroup("e2e-"+topic+"-"+uuid.NewString()[:8]),
        kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
    )
    s.Require().NoError(err)
    return c
}

func (s *E2ESuite) existingUserID() string {
    resp := s.mustPost("/users", map[string]string{
        "name": "Fixture User", "email": s.uniqueEmail(),
    })
    var u map[string]any
    s.decodeJSON(resp, &u)
    return u["id"].(string)
}

func (s *E2ESuite) uniqueEmail() string {
    return fmt.Sprintf("test-%s@example.com", uuid.NewString()[:8])
}
```

---

## Container Startup Helpers

```go
func startPostgres(ctx context.Context) (*postgres.PostgresContainer, error) {
    return postgres.Run(ctx, "postgres:16-alpine",
        postgres.WithDatabase("testdb"),
        postgres.WithUsername("test"),
        postgres.WithPassword("test"),
        testcontainers.WithWaitStrategy(
            wait.ForLog("database system is ready to accept connections").
                WithOccurrence(2).WithStartupTimeout(30*time.Second),
        ),
    )
}

func startRedis(ctx context.Context) (*redis.RedisContainer, error) {
    return redis.Run(ctx, "redis:7-alpine")
}

func startKafka(ctx context.Context) (*kafka.KafkaContainer, error) {
    return kafka.Run(ctx, "confluentinc/confluent-local:7.5.0")
}
```
