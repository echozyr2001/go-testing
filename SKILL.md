---
name: go-testing
description: Go testing system guide. Use this skill whenever the user needs to write tests for a Go project, including unit tests, integration tests, mock tests, BDD-style test suites, testcontainers database tests, HTTP/gRPC interface tests, message queue tests, and multi-service coordination tests. Trigger on phrases like "write tests", "add tests for this function", "write integration tests", "mock this dependency", "test coverage", or any request to improve test quality in a Go codebase.
---

# Go Testing System Guide

This skill guides you in writing consistent, well-structured, and maintainable tests for any Go project.

## Core Principles

1. **Read the code first, then write tests** — understand the interface, dependencies, and boundary conditions of the code under test
2. **Test behavior, not implementation** — test the behavior of public interfaces, not internal implementation details
3. **Choose style by scenario** — unit tests: table-driven when no shared setup, testify/suite when shared setup exists; integration tests always use testify/suite
4. **Isolate dependencies** — use interface + testify/mock to isolate external dependencies
5. **Tests as documentation** — test names should clearly describe the scenario so anyone can understand at a glance

---

## Step 1: Explore the Project Structure

Before writing any tests, understand the project:

```bash
# Check module name and Go version
cat go.mod | head -5

# Check existing test style (very important!)
find . -name "*_test.go" | head -5 | xargs head -30

# Check existing dependencies
grep -E "testify|gomock|testcontainers|mockery" go.mod
```

Based on the findings:
- If the project already has tests, **strictly follow the existing style** — don't introduce new patterns
- If it's a new project, establish the system according to this skill's conventions

---

## Test Layer Architecture

```
project-root/
├── internal/
│   ├── repository/
│   │   ├── user_repo.go
│   │   └── user_repo_test.go       # Repository layer integration tests (//go:build integration)
│   ├── service/
│   │   ├── user.go
│   │   └── user_test.go            # Service layer unit/integration tests
│   └── handler/
│       ├── user_handler.go
│       └── user_handler_test.go    # Handler layer integration tests (//go:build integration)
├── e2e/                             # E2E full-stack tests
│   └── order_flow_test.go
├── mocks/                           # mock implementations
│   └── mock_user_repo.go
└── testutil/                        # shared test utilities
    ├── builders.go
    └── helpers.go
```

---

## Unit Test Conventions

### Style Selection

| Scenario | Recommended Style |
|----------|------------------|
| Test cases are independent, no shared setup | Table-driven |
| Multiple test methods share mock initialization, DB connections, config loading, etc. | testify/suite |

Decision rule: **if you find every `TestXxx` function starts with the same initialization code, switch to suite.**

### Style 1: Table-driven (no shared setup)

```go
package service_test  // use _test suffix for black-box testing

import (
    "testing"
    "github.com/stretchr/testify/assert"
    "github.com/stretchr/testify/mock"
    "github.com/stretchr/testify/require"
)

func TestUserService_CreateUser(t *testing.T) {
    tests := []struct {
        name    string
        input   CreateUserRequest
        mockFn  func(*MockUserRepo)  // function to configure the mock
        want    *User
        wantErr error
    }{
        {
            name:  "successfully creates user",
            input: CreateUserRequest{Name: "Alice", Email: "alice@example.com"},
            mockFn: func(m *MockUserRepo) {
                m.On("Save", mock.AnythingOfType("*service.User")).Return(nil)
            },
            want: &User{Name: "Alice", Email: "alice@example.com"},
        },
        {
            name:  "returns error when email already exists",
            input: CreateUserRequest{Name: "Bob", Email: "existing@example.com"},
            mockFn: func(m *MockUserRepo) {
                m.On("Save", mock.Anything).Return(ErrEmailExists)
            },
            wantErr: ErrEmailExists,
        },
        {
            name:    "returns validation error for invalid email format",
            input:   CreateUserRequest{Name: "Charlie", Email: "not-an-email"},
            mockFn:  func(m *MockUserRepo) {}, // repo should not be called
            wantErr: ErrInvalidEmail,
        },
    }

    for _, tt := range tests {
        t.Run(tt.name, func(t *testing.T) {
            // Arrange
            mockRepo := new(MockUserRepo)
            tt.mockFn(mockRepo)
            svc := NewUserService(mockRepo)

            // Act
            got, err := svc.CreateUser(tt.input)

            // Assert
            if tt.wantErr != nil {
                require.ErrorIs(t, err, tt.wantErr)
                return
            }
            require.NoError(t, err)
            assert.Equal(t, tt.want.Name, got.Name)
            assert.Equal(t, tt.want.Email, got.Email)
            mockRepo.AssertExpectations(t)
        })
    }
}
```

### Style 2: testify/suite (with shared setup)

When multiple test methods share the same mock initialization, suite eliminates repetition:

```go
package service_test

import (
    "testing"

    "github.com/stretchr/testify/mock"
    "github.com/stretchr/testify/suite"
)

type UserServiceSuite struct {
    suite.Suite
    mockRepo *MockUserRepo
    svc      *UserService
}

// SetupTest runs before each test method, ensuring clean mock state
func (s *UserServiceSuite) SetupTest() {
    s.mockRepo = new(MockUserRepo)
    s.svc = NewUserService(s.mockRepo)
}

func (s *UserServiceSuite) TearDownTest() {
    s.mockRepo.AssertExpectations(s.T())
}

func (s *UserServiceSuite) TestCreateUser_Success() {
    s.mockRepo.On("FindByEmail", "alice@example.com").Return(nil, ErrUserNotFound)
    s.mockRepo.On("Save", mock.AnythingOfType("*domain.User")).Return(nil)

    got, err := s.svc.CreateUser(CreateUserRequest{Name: "Alice", Email: "alice@example.com"})

    s.Require().NoError(err)
    s.Equal("Alice", got.Name)
}

func (s *UserServiceSuite) TestCreateUser_EmailExists() {
    s.mockRepo.On("FindByEmail", "existing@example.com").Return(&User{}, nil)

    _, err := s.svc.CreateUser(CreateUserRequest{Name: "Bob", Email: "existing@example.com"})

    s.ErrorIs(err, ErrEmailExists)
}

func TestUserServiceSuite(t *testing.T) {
    suite.Run(t, new(UserServiceSuite))
}
```

Suite advantage: `TearDownTest` calls `AssertExpectations` uniformly so nothing gets missed; adding new test methods requires no repeated boilerplate.

### Naming Conventions

```
// Table-driven top-level function name
Test{Type}_{MethodName}          → TestUserService_CreateUser

// Suite method names (no type prefix needed beyond Test — suite provides context)
func (s *UserServiceSuite) TestCreateUser_Success()
func (s *UserServiceSuite) TestCreateUser_EmailExists()

// Sub-test names (table-driven name field) describe the scenario:
- "successfully creates user"
- "returns error when email already exists"
- "when email already exists"
```

### assert vs require

- `require.*` — stops the current test immediately on failure (use for preconditions)
- `assert.*` — continues execution on failure (use for multiple independent assertions)

```go
// Correct usage
result, err := svc.DoSomething()
require.NoError(t, err)          // if err != nil, further checks are meaningless
assert.Equal(t, expected, result.Field1)   // multiple fields can still be checked
assert.Equal(t, expected2, result.Field2)
```

---

## Mock Conventions (testify/mock)

### Hand-written Mock (recommended for simple interfaces)

```go
// mocks/mock_user_repo.go
package mocks

import (
    "github.com/stretchr/testify/mock"
    "yourmodule/internal/domain"
)

// MockUserRepo is a mock implementation of the UserRepository interface
type MockUserRepo struct {
    mock.Mock
}

func (m *MockUserRepo) FindByID(id string) (*domain.User, error) {
    args := m.Called(id)
    if args.Get(0) == nil {
        return nil, args.Error(1)
    }
    return args.Get(0).(*domain.User), args.Error(1)
}

func (m *MockUserRepo) Save(user *domain.User) error {
    args := m.Called(user)
    return args.Error(0)
}
```

### Auto-generate with mockery (recommended for complex interfaces)

```bash
# Install
go install github.com/vektra/mockery/v2@latest

# Add comment above the interface
//go:generate mockery --name=UserRepository --output=./mocks --outpkg=mocks

# Generate
go generate ./...
```

### Mock Usage Patterns

```go
// Exact argument match
m.On("FindByID", "user-123").Return(&User{ID: "user-123"}, nil)

// Any argument
m.On("Save", mock.Anything).Return(nil)

// Type match
m.On("Save", mock.AnythingOfType("*domain.User")).Return(nil)

// Custom matcher
m.On("Save", mock.MatchedBy(func(u *User) bool {
    return u.Email != ""
})).Return(nil)

// Verify call counts
m.AssertNumberOfCalls(t, "Save", 1)
m.AssertCalled(t, "FindByID", "user-123")
m.AssertNotCalled(t, "Delete")
m.AssertExpectations(t)  // verify all On() calls were made
```

---

## Integration Test Conventions (testify/suite)

Integration tests live in their respective layer directories, use the `//go:build integration` build tag, and are organized with testify/suite.

See the integration test layer table below — choose the reference file based on what you're testing.

---

## Running Tests

```bash
# Unit tests
go test ./...

# With coverage
go test -cover ./...
go test -coverprofile=coverage.out ./... && go tool cover -html=coverage.out

# Integration tests (requires Docker)
go test -tags=integration ./...

# Run integration tests for a specific layer
go test -tags=integration ./internal/repository/...
go test -tags=integration ./internal/handler/...
go test -tags=integration ./e2e/...

# Run a specific suite
go test -tags=integration -run TestUserRepoSuite ./internal/repository/...

# Parallel speedup
go test -parallel 4 ./...

# Verbose output
go test -v -run TestUserService ./...

# Race detection (important!)
go test -race ./...
```

---

## Test Quality Checklist

Before committing tests, confirm:

- [ ] Each test tests exactly one thing
- [ ] Test names clearly describe the scenario and expected result
- [ ] Table-driven sub-tests have `t.Parallel()` (not applicable to suite methods)
- [ ] Mocks call `AssertExpectations(t)`
- [ ] Integration tests have `SetupTest` to clean data, preventing cross-test pollution
- [ ] No hardcoded port numbers (use `:0` to let the system assign)
- [ ] Error assertions use `ErrorIs` rather than string comparison
- [ ] Test data lives in the `testdata/` directory

---

## Integration Test Layers

Choose the reference file based on **what you're testing**, not the infrastructure type:

| What you're testing | External dependency strategy | Reference file |
|---------------------|------------------------------|----------------|
| Repository: SQL correctness, transactions, constraints | Real DB (testcontainers) | [references/layer-repository.md](references/layer-repository.md) |
| Service: business orchestration, cross-repo transactions, cache strategy, external HTTP calls | Depends on scenario: mock or real | [references/layer-service.md](references/layer-service.md) |
| Handler: routing, serialization, status codes, auth middleware | Mock Service, httptest/bufconn | [references/layer-handler.md](references/layer-handler.md) |
| E2E: complete business flows, cross-service consistency, idempotency | All real, multiple containers started in parallel | [references/layer-e2e.md](references/layer-e2e.md) |

**Selection principle**: start from the smallest scope. Don't put in E2E what can be verified at the Repository layer; E2E should only keep the core "does the whole chain work?" scenarios.
