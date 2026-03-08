# Repository Layer Integration Tests

**Test goal**: Verify data persistence logic — SQL correctness, transaction behavior, constraint handling.
**External dependencies**: Real database (testcontainers), no mocking.
**What not to test**: Business logic (that's the Service layer's job).

---

## Infrastructure Setup

```go
//go:build integration

package repository_test

import (
    "context"
    "database/sql"
    "testing"
    "time"

    _ "github.com/lib/pq"
    "github.com/stretchr/testify/suite"
    "github.com/testcontainers/testcontainers-go"
    "github.com/testcontainers/testcontainers-go/modules/postgres"
    "github.com/testcontainers/testcontainers-go/wait"
)

type UserRepoSuite struct {
    suite.Suite
    ctx       context.Context
    container *postgres.PostgresContainer
    db        *sql.DB
    repo      *UserRepository
}

func (s *UserRepoSuite) SetupSuite() {
    s.ctx = context.Background()

    container, err := postgres.Run(s.ctx,
        "postgres:16-alpine",
        postgres.WithDatabase("testdb"),
        postgres.WithUsername("test"),
        postgres.WithPassword("test"),
        testcontainers.WithWaitStrategy(
            wait.ForLog("database system is ready to accept connections").
                WithOccurrence(2).
                WithStartupTimeout(30*time.Second),
        ),
    )
    s.Require().NoError(err)
    s.container = container

    dsn, _ := container.ConnectionString(s.ctx, "sslmode=disable")
    s.db, err = sql.Open("postgres", dsn)
    s.Require().NoError(err)
    s.Require().NoError(s.db.Ping())

    runMigrations(s.db)
    s.repo = NewUserRepository(s.db)
}

func (s *UserRepoSuite) TearDownSuite() {
    s.db.Close()
    s.container.Terminate(s.ctx)
}

func (s *UserRepoSuite) SetupTest() {
    // Clear data before each test — ~100x faster than rebuilding the container
    s.db.ExecContext(s.ctx, "TRUNCATE users CASCADE")
}

func TestUserRepoSuite(t *testing.T) {
    suite.Run(t, new(UserRepoSuite))
}
```

## Typical Test Scenarios

```go
// Basic CRUD
func (s *UserRepoSuite) TestSave_AndFindByID() {
    user := &User{ID: "u1", Name: "Alice", Email: "alice@example.com"}
    s.Require().NoError(s.repo.Save(s.ctx, user))

    found, err := s.repo.FindByID(s.ctx, "u1")
    s.Require().NoError(err)
    s.Equal("Alice", found.Name)
}

// Unique constraint
func (s *UserRepoSuite) TestSave_DuplicateEmail_ReturnsError() {
    u1 := &User{ID: "u1", Email: "same@example.com"}
    u2 := &User{ID: "u2", Email: "same@example.com"}
    s.Require().NoError(s.repo.Save(s.ctx, u1))

    err := s.repo.Save(s.ctx, u2)
    s.ErrorIs(err, ErrEmailExists) // repo layer should translate DB constraint errors to domain errors
}

// Not found behavior
func (s *UserRepoSuite) TestFindByID_NotFound() {
    _, err := s.repo.FindByID(s.ctx, "ghost")
    s.ErrorIs(err, ErrUserNotFound)
}

// Transaction rollback
func (s *UserRepoSuite) TestSaveWithTx_Rollback_LeavesNoData() {
    tx, err := s.db.BeginTx(s.ctx, nil)
    s.Require().NoError(err)

    repoWithTx := s.repo.WithTx(tx)
    s.Require().NoError(repoWithTx.Save(s.ctx, &User{ID: "u1", Email: "tx@example.com"}))
    tx.Rollback()

    _, err = s.repo.FindByID(s.ctx, "u1")
    s.ErrorIs(err, ErrUserNotFound)
}

// Pagination / sorting
func (s *UserRepoSuite) TestList_Pagination() {
    for i := 0; i < 5; i++ {
        s.repo.Save(s.ctx, &User{
            ID:    fmt.Sprintf("u%d", i),
            Email: fmt.Sprintf("user%d@example.com", i),
        })
    }

    page1, err := s.repo.List(s.ctx, ListOptions{Limit: 3, Offset: 0})
    s.Require().NoError(err)
    s.Len(page1, 3)

    page2, err := s.repo.List(s.ctx, ListOptions{Limit: 3, Offset: 3})
    s.Require().NoError(err)
    s.Len(page2, 2)
}
```

## Data Isolation Strategy Comparison

| Strategy | Speed | Use Case |
|----------|-------|----------|
| `TRUNCATE` in `SetupTest` | ~10ms | Most cases, preferred |
| Transaction rollback (open tx per test, rollback at end) | ~1ms | Pure read/write, no DDL |
| Separate schema (parallel tests) | ~50ms | `t.Parallel()` scenarios |
| Rebuild container | ~3s | Full isolation needed, rarely used |

## Test Data Builders

Avoid writing out full struct fields in every test:

```go
// testutil/builders.go
type UserBuilder struct{ u User }

func AUser() *UserBuilder {
    return &UserBuilder{u: User{
        ID:    uuid.NewString(),
        Name:  "Test User",
        Email: fmt.Sprintf("test-%s@example.com", uuid.NewString()[:8]),
    }}
}

func (b *UserBuilder) WithEmail(email string) *UserBuilder {
    b.u.Email = email
    return b
}

func (b *UserBuilder) Saved(repo *UserRepository, ctx context.Context) User {
    if err := repo.Save(ctx, &b.u); err != nil {
        panic(err) // test helper, panic is acceptable
    }
    return b.u
}

// Usage
existing := AUser().WithEmail("taken@example.com").Saved(s.repo, s.ctx)
```

## MySQL Variant

```go
import "github.com/testcontainers/testcontainers-go/modules/mysql"

container, err := mysql.Run(s.ctx,
    "mysql:8.0",
    mysql.WithDatabase("testdb"),
    mysql.WithUsername("test"),
    mysql.WithPassword("test"),
)
dsn, _ := container.ConnectionString(s.ctx)
```
