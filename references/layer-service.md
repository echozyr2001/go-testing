# Service Layer Integration Tests

**Test goal**: Verify business logic orchestration — cross-repo calls, transaction coordination, event publishing, cache strategies.
**External dependencies**: Optional — mock for simple scenarios, use real infrastructure for complex orchestration.
**What not to test**: HTTP/gRPC protocol details (that's the Handler layer's job); individual repo SQL correctness (that's the Repository layer's job).

---

## When to Mock vs. Use Real Dependencies

| Scenario | Recommendation |
|----------|---------------|
| Testing business rules, conditional branches | Mock repo — fast and precise |
| Testing cross-repo transactions (A succeeds, B must roll back) | Real DB |
| Testing cache miss / cache invalidation logic | Real Redis |
| Testing event publish order, idempotency | Real Kafka |
| Testing third-party HTTP calls | httptest mock server |

---

## Scenario 1: Pure Business Logic (mocked dependencies)

Good for testing conditional branches, error handling, and data transformation — no containers needed.

```go
package service_test

import (
    "context"
    "testing"
    "github.com/stretchr/testify/mock"
    "github.com/stretchr/testify/suite"
)

type OrderServiceSuite struct {
    suite.Suite
    ctx           context.Context
    mockUserRepo  *mocks.MockUserRepository
    mockOrderRepo *mocks.MockOrderRepository
    mockPublisher *mocks.MockEventPublisher
    svc           *OrderService
}

func (s *OrderServiceSuite) SetupSuite() {
    s.ctx = context.Background()
}

func (s *OrderServiceSuite) SetupTest() {
    s.mockUserRepo  = new(mocks.MockUserRepository)
    s.mockOrderRepo = new(mocks.MockOrderRepository)
    s.mockPublisher = new(mocks.MockEventPublisher)
    s.svc = NewOrderService(s.mockUserRepo, s.mockOrderRepo, s.mockPublisher)
}

func (s *OrderServiceSuite) TearDownTest() {
    s.mockUserRepo.AssertExpectations(s.T())
    s.mockOrderRepo.AssertExpectations(s.T())
    s.mockPublisher.AssertExpectations(s.T())
}

func (s *OrderServiceSuite) TestCreateOrder_UserNotFound_DoesNotSaveOrder() {
    s.mockUserRepo.On("FindByID", "u-ghost").Return(nil, ErrUserNotFound)
    // mockOrderRepo.Save should not be called — TearDownTest's AssertExpectations will verify

    _, err := s.svc.CreateOrder(s.ctx, CreateOrderRequest{UserID: "u-ghost"})
    s.ErrorIs(err, ErrUserNotFound)
}

func (s *OrderServiceSuite) TestCreateOrder_PublishesEvent() {
    s.mockUserRepo.On("FindByID", "u1").Return(&User{ID: "u1"}, nil)
    s.mockOrderRepo.On("Save", mock.AnythingOfType("*domain.Order")).Return(nil)
    s.mockPublisher.On("Publish", "order.created", mock.Anything).Return(nil)

    _, err := s.svc.CreateOrder(s.ctx, CreateOrderRequest{UserID: "u1", Items: someItems})
    s.Require().NoError(err)
}

func TestOrderServiceSuite(t *testing.T) {
    suite.Run(t, new(OrderServiceSuite))
}
```

---

## Scenario 2: Cross-repo Transactions (real DB)

When business logic requires "A write succeeds and B must also succeed, otherwise both roll back", mocks cannot verify transaction boundaries — a real DB is needed.

```go
type TransactionalServiceSuite struct {
    suite.Suite
    ctx       context.Context
    container *postgres.PostgresContainer
    db        *sql.DB
    svc       *TransferService
}

// Scenario 2 requires additional imports:
// "database/sql"
// "time"
// _ "github.com/lib/pq"
// "github.com/testcontainers/testcontainers-go"
// "github.com/testcontainers/testcontainers-go/modules/postgres"
// "github.com/testcontainers/testcontainers-go/wait"

func (s *TransactionalServiceSuite) SetupSuite() {
    s.ctx = context.Background()

    var err error
    s.container, err = postgres.Run(s.ctx, "postgres:16-alpine",
        postgres.WithDatabase("testdb"),
        postgres.WithUsername("test"),
        postgres.WithPassword("test"),
        testcontainers.WithWaitStrategy(
            wait.ForLog("database system is ready to accept connections").
                WithOccurrence(2).WithStartupTimeout(30*time.Second),
        ),
    )
    s.Require().NoError(err)

    dsn, _ := s.container.ConnectionString(s.ctx, "sslmode=disable")
    s.db, err = sql.Open("postgres", dsn)
    s.Require().NoError(err)
    runMigrations(s.db)

    s.svc = NewTransferService(NewAccountRepo(s.db))
}

func (s *TransactionalServiceSuite) TearDownSuite() {
    s.db.Close()
    s.container.Terminate(s.ctx)
}

func (s *TransactionalServiceSuite) SetupTest() {
    s.db.ExecContext(s.ctx, "TRUNCATE accounts CASCADE")
    // Insert initial data
    s.db.ExecContext(s.ctx,
        "INSERT INTO accounts (id, balance) VALUES ('a1', 1000), ('a2', 0)")
}

func (s *TransactionalServiceSuite) TestTransfer_Success_UpdatesBothAccounts() {
    err := s.svc.Transfer(s.ctx, "a1", "a2", 300)
    s.Require().NoError(err)

    s.assertBalance("a1", 700)
    s.assertBalance("a2", 300)
}

func (s *TransactionalServiceSuite) TestTransfer_InsufficientFunds_RollsBothBack() {
    err := s.svc.Transfer(s.ctx, "a1", "a2", 9999)
    s.ErrorIs(err, ErrInsufficientFunds)

    // Both account balances remain unchanged
    s.assertBalance("a1", 1000)
    s.assertBalance("a2", 0)
}

func (s *TransactionalServiceSuite) assertBalance(id string, want int) {
    s.T().Helper()
    var balance int
    s.db.QueryRowContext(s.ctx, "SELECT balance FROM accounts WHERE id=$1", id).Scan(&balance)
    s.Equal(want, balance, "account %s balance mismatch", id)
}
```

---

## Scenario 3: Cache Strategy (real Redis)

```go
type CachedUserServiceSuite struct {
    suite.Suite
    ctx            context.Context
    redisContainer *redis.RedisContainer
    redisClient    *goredis.Client
    mockRepo       *mocks.MockUserRepository
    svc            *CachedUserService
}

func (s *CachedUserServiceSuite) SetupSuite() {
    s.ctx = context.Background()
    container, _ := redis.Run(s.ctx, "redis:7-alpine")
    s.redisContainer = container
    addr, _ := container.Endpoint(s.ctx, "")
    s.redisClient = goredis.NewClient(&goredis.Options{Addr: addr})
}

func (s *CachedUserServiceSuite) SetupTest() {
    s.redisClient.FlushAll(s.ctx)
    s.mockRepo = new(mocks.MockUserRepository)
    s.svc = NewCachedUserService(s.mockRepo, NewRedisCache(s.redisClient))
}

func (s *CachedUserServiceSuite) TearDownTest() {
    s.mockRepo.AssertExpectations(s.T())
}

func (s *CachedUserServiceSuite) TestGetUser_CacheMiss_LoadsFromRepoAndCaches() {
    user := &User{ID: "u1", Name: "Alice"}
    // repo should only be called once
    s.mockRepo.On("FindByID", "u1").Return(user, nil).Once()

    got1, _ := s.svc.GetUser(s.ctx, "u1")
    got2, _ := s.svc.GetUser(s.ctx, "u1") // second call should hit cache

    s.Equal("Alice", got1.Name)
    s.Equal("Alice", got2.Name)
    // AssertExpectations verifies repo was only called once
}

func (s *CachedUserServiceSuite) TestGetUser_CacheExpiry_ReloadsFromRepo() {
    user := &User{ID: "u1", Name: "Alice"}
    s.mockRepo.On("FindByID", "u1").Return(user, nil).Times(2)

    s.svc.GetUser(s.ctx, "u1")
    s.redisClient.Del(s.ctx, "user:u1") // simulate expiry
    s.svc.GetUser(s.ctx, "u1")          // should reload from repo
}
```

---

## Scenario 4: Calling External HTTP Services

Use httptest.NewServer to simulate external dependencies — no real network needed.

```go
type PaymentServiceSuite struct {
    suite.Suite
    ctx         context.Context
    mockGateway *httptest.Server
    svc         *PaymentService
}

func (s *PaymentServiceSuite) SetupSuite() {
    s.ctx = context.Background()
    s.mockGateway = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
        switch r.URL.Path {
        case "/charge":
            json.NewEncoder(w).Encode(map[string]string{"status": "success", "id": "ch_123"})
        case "/refund":
            w.WriteHeader(http.StatusUnprocessableEntity)
            json.NewEncoder(w).Encode(map[string]string{"error": "already_refunded"})
        }
    }))
    s.svc = NewPaymentService(s.mockGateway.URL)
}

func (s *PaymentServiceSuite) TearDownSuite() {
    s.mockGateway.Close()
}

func (s *PaymentServiceSuite) TestCharge_Success() {
    result, err := s.svc.Charge(s.ctx, ChargeRequest{Amount: 100})
    s.Require().NoError(err)
    s.Equal("ch_123", result.ChargeID)
}

func (s *PaymentServiceSuite) TestRefund_AlreadyRefunded_ReturnsError() {
    err := s.svc.Refund(s.ctx, "ch_123")
    s.ErrorIs(err, ErrAlreadyRefunded)
}
```
