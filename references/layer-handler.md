# Handler Layer Integration Tests

**Test goal**: Verify the HTTP/gRPC protocol layer — routing, serialization/deserialization, status codes, auth middleware, error mapping.
**External dependencies**: Service layer is typically mocked; HTTP uses httptest, gRPC uses bufconn.
**What not to test**: Business logic (that's the Service layer's job).

---

## Prerequisite: Make Handlers Testable

Handlers typically depend on a Service. **If the dependency is a concrete type (`*service.UserService`), it cannot be mocked.** Before writing tests, confirm the handler depends on an interface:

```go
// handler/user_handler.go

// Define the interface inside the handler package, not referencing the concrete type from the service package
type UserService interface {
    CreateUser(req service.CreateUserRequest) (*domain.User, error)
    GetUser(id string) (*domain.User, error)
    DeleteUser(id string) error
}

type UserHandler struct {
    svc UserService  // depends on interface
}

func NewUserHandler(svc UserService) *UserHandler {
    return &UserHandler{svc: svc}
}
```

`*service.UserService` naturally satisfies this interface, so production code call sites are unchanged — only the parameter type of `NewUserHandler` changes from concrete to interface.

---

## HTTP Handler Tests

```go
//go:build integration

package handler_test

import (
    "bytes"
    "encoding/json"
    "net/http"
    "net/http/httptest"
    "testing"

    "github.com/stretchr/testify/suite"
)

type UserHandlerSuite struct {
    suite.Suite
    mockSvc *mocks.MockUserService
    server  *httptest.Server
    client  *http.Client
}

// SetupTest rebuilds mock and server before each test
// Don't use SetupSuite because server depends on mock, and mock must be rebuilt each time
func (s *UserHandlerSuite) SetupTest() {
    s.mockSvc = new(mocks.MockUserService)
    mux := http.NewServeMux()
    NewUserHandler(s.mockSvc).RegisterRoutes(mux)
    srv := httptest.NewServer(mux)
    s.server = srv
    s.client = srv.Client()
}

func (s *UserHandlerSuite) TearDownTest() {
    s.mockSvc.AssertExpectations(s.T())
    s.server.Close()
}

// Happy path: verify request parsing + response serialization
func (s *UserHandlerSuite) TestCreateUser_Returns201WithBody() {
    s.mockSvc.On("CreateUser", mock.MatchedBy(func(req service.CreateUserRequest) bool {
        return req.Email == "alice@example.com"
    })).Return(&domain.User{ID: "u1", Name: "Alice", Email: "alice@example.com"}, nil)

    resp := s.post("/users", map[string]string{"name": "Alice", "email": "alice@example.com"})
    defer resp.Body.Close()

    s.Equal(http.StatusCreated, resp.StatusCode)
    s.Equal("application/json", resp.Header.Get("Content-Type"))

    var body map[string]any
    s.decodeJSON(resp, &body)
    s.Equal("u1", body["id"])
    s.Equal("Alice", body["name"])
}

// Error mapping: service error → HTTP status code
func (s *UserHandlerSuite) TestCreateUser_EmailExists_Returns409() {
    s.mockSvc.On("CreateUser", mock.Anything).Return(nil, domain.ErrEmailExists)

    resp := s.post("/users", map[string]string{"name": "Bob", "email": "taken@example.com"})
    defer resp.Body.Close()

    s.Equal(http.StatusConflict, resp.StatusCode)
}

func (s *UserHandlerSuite) TestCreateUser_InvalidEmail_Returns400() {
    s.mockSvc.On("CreateUser", mock.Anything).Return(nil, domain.ErrInvalidEmail)

    resp := s.post("/users", map[string]string{"name": "Bob", "email": "bad"})
    defer resp.Body.Close()

    s.Equal(http.StatusBadRequest, resp.StatusCode)
}

// Malformed request body (should be rejected at handler layer, never reaching service)
func (s *UserHandlerSuite) TestCreateUser_MalformedJSON_Returns400() {
    resp, err := s.server.Client().Post(
        s.server.URL+"/users", "application/json",
        bytes.NewBufferString("{invalid json"),
    )
    s.Require().NoError(err)
    defer resp.Body.Close()

    s.Equal(http.StatusBadRequest, resp.StatusCode)
    // service should not be called
    s.mockSvc.AssertNotCalled(s.T(), "CreateUser")
}

// Auth middleware
func (s *UserHandlerSuite) TestGetUser_WithoutToken_Returns401() {
    resp, _ := s.server.Client().Get(s.server.URL + "/users/u1")
    defer resp.Body.Close()
    s.Equal(http.StatusUnauthorized, resp.StatusCode)
}

func (s *UserHandlerSuite) TestGetUser_WithValidToken_Returns200() {
    s.mockSvc.On("GetUser", "u1").Return(&domain.User{ID: "u1", Name: "Alice"}, nil)

    req, _ := http.NewRequest("GET", s.server.URL+"/users/u1", nil)
    req.Header.Set("Authorization", "Bearer "+s.validToken())
    resp, _ := s.server.Client().Do(req)
    defer resp.Body.Close()

    s.Equal(http.StatusOK, resp.StatusCode)
}

func TestUserHandlerSuite(t *testing.T) {
    suite.Run(t, new(UserHandlerSuite))
}

// Helper methods
func (s *UserHandlerSuite) post(path string, body any) *http.Response {
    data, _ := json.Marshal(body)
    resp, err := s.server.Client().Post(
        s.server.URL+path, "application/json", bytes.NewReader(data),
    )
    s.Require().NoError(err)
    return resp
}

func (s *UserHandlerSuite) decodeJSON(resp *http.Response, v any) {
    s.Require().NoError(json.NewDecoder(resp.Body).Decode(v))
}

func (s *UserHandlerSuite) validToken() string {
    // Return a fixed test token that your auth middleware accepts.
    // In real projects this might call a JWT helper or use a pre-signed test token.
    return "test-token-for-unit-tests"
}
```

---

## gRPC Handler Tests (bufconn)

bufconn establishes an in-memory connection — no real port needed, no port conflict risk.

```go
//go:build integration

package handler_test

import (
    "context"
    "net"
    "testing"

    "github.com/stretchr/testify/suite"
    "google.golang.org/grpc"
    "google.golang.org/grpc/codes"
    "google.golang.org/grpc/credentials/insecure"
    "google.golang.org/grpc/metadata"
    "google.golang.org/grpc/status"
    "google.golang.org/grpc/test/bufconn"

    pb "yourmodule/gen/proto/user/v1"
)

type UserGRPCHandlerSuite struct {
    suite.Suite
    ctx      context.Context
    listener *bufconn.Listener
    server   *grpc.Server
    client   pb.UserServiceClient
    conn     *grpc.ClientConn
    mockSvc  *mocks.MockUserService
}

func (s *UserGRPCHandlerSuite) SetupSuite() {
    s.ctx = context.Background()

    // listener, server, conn created once — expensive to recreate
    s.listener = bufconn.Listen(1024 * 1024)
}

func (s *UserGRPCHandlerSuite) SetupTest() {
    // mock rebuilt per test to ensure clean state
    s.mockSvc = new(mocks.MockUserService)

    s.server = grpc.NewServer(
        grpc.UnaryInterceptor(AuthInterceptor),
    )
    pb.RegisterUserServiceServer(s.server, NewUserGRPCHandler(s.mockSvc))
    go s.server.Serve(s.listener)

    s.conn, _ = grpc.NewClient("passthrough://bufnet",
        grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
            return s.listener.DialContext(ctx)
        }),
        grpc.WithTransportCredentials(insecure.NewCredentials()),
    )
    s.client = pb.NewUserServiceClient(s.conn)
}

func (s *UserGRPCHandlerSuite) TearDownTest() {
    s.mockSvc.AssertExpectations(s.T())
    s.conn.Close()
    s.server.GracefulStop()
}

func (s *UserGRPCHandlerSuite) TearDownSuite() {
    s.listener.Close()
}

// Happy path
func (s *UserGRPCHandlerSuite) TestCreateUser_ReturnsUser() {
    s.mockSvc.On("CreateUser", mock.Anything).
        Return(&domain.User{ID: "u1", Name: "Alice"}, nil)

    resp, err := s.client.CreateUser(s.ctx, &pb.CreateUserRequest{
        Name: "Alice", Email: "alice@example.com",
    })
    s.Require().NoError(err)
    s.Equal("u1", resp.User.Id)
}

// Error code mapping: domain error → gRPC status code
func (s *UserGRPCHandlerSuite) TestCreateUser_EmailExists_ReturnsAlreadyExists() {
    s.mockSvc.On("CreateUser", mock.Anything).Return(nil, domain.ErrEmailExists)

    _, err := s.client.CreateUser(s.ctx, &pb.CreateUserRequest{
        Name: "Bob", Email: "taken@example.com",
    })
    s.assertGRPCCode(err, codes.AlreadyExists)
}

// Interceptor: returns Unauthenticated when no token
func (s *UserGRPCHandlerSuite) TestGetUser_WithoutToken_ReturnsUnauthenticated() {
    _, err := s.client.GetUser(context.Background(), &pb.GetUserRequest{Id: "u1"})
    s.assertGRPCCode(err, codes.Unauthenticated)
}

// Interceptor: passes through with valid token
func (s *UserGRPCHandlerSuite) TestGetUser_WithToken_Passes() {
    s.mockSvc.On("GetUser", "u1").Return(&domain.User{ID: "u1"}, nil)

    md := metadata.Pairs("authorization", "Bearer test-token-for-unit-tests")
    ctx := metadata.NewOutgoingContext(s.ctx, md)

    _, err := s.client.GetUser(ctx, &pb.GetUserRequest{Id: "u1"})
    s.Require().NoError(err)
}

func (s *UserGRPCHandlerSuite) assertGRPCCode(err error, expected codes.Code) {
    s.T().Helper()
    s.Require().Error(err)
    st, ok := status.FromError(err)
    s.Require().True(ok)
    s.Equal(expected, st.Code())
}

func TestUserGRPCHandlerSuite(t *testing.T) {
    suite.Run(t, new(UserGRPCHandlerSuite))
}
```

---

## Testing Middleware / Interceptors in Isolation

When middleware logic is complex, test it independently without a full handler:

```go
func (s *UserHandlerSuite) TestRateLimitMiddleware_ExceedsLimit_Returns429() {
    // Send 11 requests in a row; the 11th should be rate-limited
    for i := 0; i < 10; i++ {
        resp := s.post("/users", validPayload)
        resp.Body.Close()
    }
    resp := s.post("/users", validPayload)
    defer resp.Body.Close()
    s.Equal(http.StatusTooManyRequests, resp.StatusCode)
}
```
