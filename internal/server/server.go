package server

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"runtime/debug"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/fredcamps/charmego/internal/catalog"
	"github.com/fredcamps/charmego/internal/config"
	"github.com/fredcamps/charmego/internal/graph"
	"github.com/fredcamps/charmego/internal/olap"
	pb "github.com/fredcamps/charmego/internal/server/gen/charmego/v1"
	"github.com/fredcamps/charmego/internal/store"
)

// Server serves the CharmeGo protocol (proto/charmego/v1) over gRPC.
//
// Specification:
//   - Every RPC except AuthService.Login needs a session token in the
//     "authorization: Bearer <token>" metadata header.
//   - Requests are validated before anything runs (see validate.go); errors
//     are reported with the status codes listed in the proto file. Internal
//     errors are logged and reported without details.
//   - Settings enforced: max_connections (accepted connections beyond it wait
//     for a slot), max_receive_message_length, number_of_workers and
//     slow_query_logging.
//
// Concurrency: all methods are safe for concurrent use.
type Server struct {
	settings config.Settings
	catalog  *catalog.Catalog
	auth     *Auth
	log      *slog.Logger
	grpc     *grpc.Server
	// grantMu is held for writing while a database and its grants are
	// dropped, and for reading by Grant and Revoke, so no grant can be
	// added between the two steps.
	grantMu sync.RWMutex
}

// New returns a server for cat and auth; it serves nothing until [Server.Serve].
// A nil log discards log output.
func New(settings config.Settings, cat *catalog.Catalog, auth *Auth, log *slog.Logger) *Server {
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	s := &Server{settings: settings, catalog: cat, auth: auth, log: log}
	s.grpc = grpc.NewServer(
		grpc.MaxRecvMsgSize(int(settings.MaxReceiveMessageLength)),
		grpc.NumStreamWorkers(uint32(settings.WorkerCount())),
		grpc.ChainUnaryInterceptor(s.recoverPanics, s.authenticate, s.logCalls),
	)
	pb.RegisterAuthServiceServer(s.grpc, authService{Server: s})
	pb.RegisterDefinitionServiceServer(s.grpc, definitionService{Server: s})
	pb.RegisterDataServiceServer(s.grpc, dataService{Server: s})
	pb.RegisterQueryServiceServer(s.grpc, queryService{Server: s})
	pb.RegisterControlServiceServer(s.grpc, controlService{Server: s})
	return s
}

// Serve accepts connections on l until [Server.GracefulStop] or
// [Server.Stop], keeping at most max_connections open at once.
func (s *Server) Serve(l net.Listener) error {
	s.log.Info("server listening", "addr", l.Addr().String())
	return s.grpc.Serve(limitListener(l, s.settings.MaxConnections))
}

// GracefulStop stops accepting connections and returns once in-flight RPCs
// finish.
func (s *Server) GracefulStop() { s.grpc.GracefulStop() }

// Stop closes every connection at once.
func (s *Server) Stop() { s.grpc.Stop() }

// --- Interceptors ---

// loginMethod needs no session.
const loginMethod = "/charmego.v1.AuthService/Login"

type principalKey struct{}

// authenticate resolves the session token into a [Principal] for handlers.
func (s *Server) authenticate(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	if info.FullMethod == loginMethod {
		return handler(ctx, req)
	}
	token, ok := bearerToken(ctx)
	if !ok {
		return nil, status.Error(codes.Unauthenticated, `missing "authorization: Bearer <token>" header`)
	}
	p, err := s.auth.Authenticate(token)
	if err != nil {
		return nil, s.status(err)
	}
	return handler(context.WithValue(ctx, principalKey{}, p), req)
}

func bearerToken(ctx context.Context) (string, bool) {
	md, _ := metadata.FromIncomingContext(ctx)
	values := md.Get("authorization")
	if len(values) != 1 {
		return "", false
	}
	token, ok := strings.CutPrefix(values[0], "Bearer ")
	return token, ok && token != ""
}

// principal returns the caller of an authenticated RPC.
func principal(ctx context.Context) Principal {
	p, _ := ctx.Value(principalKey{}).(Principal)
	return p
}

// logCalls logs RPCs slower than slow_query_logging.
func (s *Server) logCalls(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	start := time.Now()
	resp, err := handler(ctx, req)
	if threshold := s.settings.SlowQueryThreshold; threshold > 0 {
		if elapsed := time.Since(start); elapsed >= threshold {
			s.log.Warn("slow query", "method", info.FullMethod, "user", principal(ctx).Name,
				"duration", elapsed, "code", status.Code(err).String())
		}
	}
	return resp, err
}

// recoverPanics turns a handler panic into an INTERNAL error.
func (s *Server) recoverPanics(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
	defer func() {
		if r := recover(); r != nil {
			s.log.Error("panic in handler", "method", info.FullMethod, "panic", r, "stack", string(debug.Stack()))
			resp, err = nil, status.Error(codes.Internal, "internal error")
		}
	}()
	return handler(ctx, req)
}

// --- Errors ---

// status converts an error of the catalog, a store, olap, graph or Auth to a
// gRPC status, as listed in the proto contract.
func (s *Server) status(err error) error {
	if err == nil {
		return nil
	}
	if _, ok := status.FromError(err); ok {
		return err
	}
	code := codes.Internal
	switch {
	case errors.Is(err, ErrUnauthenticated):
		code = codes.Unauthenticated
	case errors.Is(err, ErrPermissionDenied):
		code = codes.PermissionDenied
	case errors.Is(err, store.ErrNotFound), errors.Is(err, store.ErrNoRoute),
		errors.Is(err, olap.ErrNotFound), errors.Is(err, olap.ErrNoPath), errors.Is(err, graph.ErrNoPath):
		code = codes.NotFound
	case errors.Is(err, store.ErrExists):
		code = codes.AlreadyExists
	case errors.Is(err, store.ErrInvalid), errors.Is(err, olap.ErrInvalid), errors.Is(err, config.ErrInvalid):
		code = codes.InvalidArgument
	case errors.Is(err, store.ErrUnsupported), errors.Is(err, olap.ErrNegativeWeight), errors.Is(err, ErrLastSuperuser):
		code = codes.FailedPrecondition
	case errors.Is(err, store.ErrConflict):
		code = codes.Aborted
	case errors.Is(err, store.ErrClosed):
		code = codes.Unavailable
	}
	if code == codes.Internal {
		s.log.Error("internal error", "error", err)
		return status.Error(code, "internal error")
	}
	return status.Error(code, err.Error())
}

// invalid returns an INVALID_ARGUMENT status.
func invalid(format string, args ...any) error {
	return status.Errorf(codes.InvalidArgument, format, args...)
}

// --- Connection limit ---

// limitListener caps the number of open connections accepted from l: Accept
// waits while n connections are open.
func limitListener(l net.Listener, n int) net.Listener {
	return &limitedListener{Listener: l, slots: make(chan struct{}, n), done: make(chan struct{})}
}

type limitedListener struct {
	net.Listener
	slots     chan struct{}
	done      chan struct{}
	closeOnce sync.Once
}

func (l *limitedListener) Accept() (net.Conn, error) {
	select {
	case l.slots <- struct{}{}:
	case <-l.done:
		return nil, net.ErrClosed
	}
	conn, err := l.Listener.Accept()
	if err != nil {
		<-l.slots
		return nil, err
	}
	return &limitedConn{Conn: conn, release: func() { <-l.slots }}, nil
}

func (l *limitedListener) Close() error {
	l.closeOnce.Do(func() { close(l.done) })
	return l.Listener.Close()
}

type limitedConn struct {
	net.Conn
	once    sync.Once
	release func()
}

func (c *limitedConn) Close() error {
	err := c.Conn.Close()
	c.once.Do(c.release)
	return err
}
