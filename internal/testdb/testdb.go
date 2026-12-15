// Package testdb provides a PostgreSQL pool for integration tests.
//
// By default it starts a throwaway container (testcontainers). When the
// DATABASE_URL environment variable is set it uses that server instead and
// starts nothing: this is how the tests run inside the dev container, which
// has no Docker socket, against a dedicated test database of the stack.
//
// Either way each test works in its own freshly created schema, selected
// through the connection's search_path and dropped at the end, so tests are
// isolated from each other and never touch the tables of the database they
// are pointed at. Still, point DATABASE_URL at a dedicated test database.
package testdb

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net/url"
	"os"
	"testing"
	"time"

	dockerclient "github.com/docker/docker/client"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

// EnvURL is the environment variable naming an externally provided database.
const EnvURL = "DATABASE_URL"

// ParadeDBImage is the image of the throwaway container: the schema needs
// pg_search (BM25 filename search), so plain PostgreSQL is not enough. Same
// pinned tag as compose.yaml and CI.
const ParadeDBImage = "paradedb/paradedb:0.22.2-pg18"

// Pool returns a pool on an empty, private schema. The test is skipped in
// short mode, and when neither DATABASE_URL nor a Docker daemon is available.
func Pool(t testing.TB) *pgxpool.Pool {
	t.Helper()
	pool, _ := PoolDSN(t)
	return pool
}

// PoolDSN is Pool, and also returns a connection URL on the same private
// schema (search_path set), for code under test that opens its own connection.
func PoolDSN(t testing.TB) (*pgxpool.Pool, string) {
	t.Helper()
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	ctx := context.Background()

	dsn := os.Getenv(EnvURL)
	if dsn == "" {
		skipIfNoDocker(t)
		dsn = startContainer(t)
	}

	schema := randomSchema(t)
	admin, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connecting to the test database: %v", err)
	}
	// The extension belongs to the database, not to a schema; packages test in
	// parallel, so create it under a lock (CREATE EXTENSION IF NOT EXISTS races).
	if _, err := admin.Exec(ctx, "SELECT pg_advisory_lock(43434649)"); err == nil {
		_, extErr := admin.Exec(ctx, "CREATE EXTENSION IF NOT EXISTS pg_search")
		_, _ = admin.Exec(ctx, "SELECT pg_advisory_unlock(43434649)")
		if extErr != nil {
			_ = admin.Close(ctx)
			t.Fatalf("the test database needs the pg_search extension (use the ParadeDB image): %v", extErr)
		}
	}
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		_ = admin.Close(ctx)
		t.Fatalf("creating schema %s: %v", schema, err)
	}

	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatalf("parsing database URL: %v", err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("opening pool: %v", err)
	}
	t.Cleanup(func() {
		pool.Close()
		if _, err := admin.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Errorf("dropping schema %s: %v", schema, err)
		}
		_ = admin.Close(context.Background())
	})
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatalf("parsing database URL: %v", err)
	}
	q := u.Query()
	q.Set("options", "-c search_path="+schema)
	u.RawQuery = q.Encode()
	return pool, u.String()
}

func randomSchema(t testing.TB) string {
	t.Helper()
	var b [6]byte
	if _, err := rand.Read(b[:]); err != nil {
		t.Fatal(err)
	}
	return "cafi_test_" + hex.EncodeToString(b[:])
}

func startContainer(t testing.TB) string {
	t.Helper()
	ctx := context.Background()
	c, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        ParadeDBImage,
			ExposedPorts: []string{"5432/tcp"},
			Env: map[string]string{
				"POSTGRES_USER":     "test",
				"POSTGRES_PASSWORD": "test",
				"POSTGRES_DB":       "test",
			},
			WaitingFor: wait.ForLog("database system is ready to accept connections").
				WithOccurrence(2).WithStartupTimeout(180 * time.Second),
		},
		Started: true,
	})
	if err != nil {
		t.Fatalf("starting postgres container: %v", err)
	}
	t.Cleanup(func() { _ = c.Terminate(context.Background()) })
	host, err := c.Host(ctx)
	if err != nil {
		t.Fatalf("container host: %v", err)
	}
	port, err := c.MappedPort(ctx, "5432")
	if err != nil {
		t.Fatalf("container port: %v", err)
	}
	return fmt.Sprintf("postgres://test:test@%s:%s/test?sslmode=disable", host, port.Port())
}

// skipIfNoDocker skips the test when no Docker daemon is reachable, so that
// the suite stays green on a machine without Docker (foundations §7).
func skipIfNoDocker(t testing.TB) {
	t.Helper()
	cli, err := dockerclient.NewClientWithOpts(dockerclient.FromEnv, dockerclient.WithAPIVersionNegotiation())
	if err != nil {
		t.Skipf("Docker client unavailable: %v", err)
	}
	defer cli.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, err := cli.Ping(ctx); err != nil {
		t.Skipf("Docker daemon not reachable and %s not set, skipping integration test: %v", EnvURL, err)
	}
}
