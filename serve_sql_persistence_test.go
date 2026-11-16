package allino

import (
	"context"
	"os"
	"testing"
)

func TestDefaultSQLiteDatabaseSurvivesConnections(t *testing.T) {
	cfg := SQLConfig{Driver: "sqlite"}
	db, err := cfg.connect()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	defer os.Remove(cfg.DSN)
	db.SetMaxOpenConns(2) // Verify the generated DSN, independently of pooling.
	ctx := context.Background()
	first, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	if _, err = first.ExecContext(ctx, "CREATE TABLE persistence_probe(value TEXT)"); err != nil {
		t.Fatal(err)
	}
	if _, err = first.ExecContext(ctx, "INSERT INTO persistence_probe VALUES('saved')"); err != nil {
		t.Fatal(err)
	}
	second, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	var got string
	if err = second.QueryRowContext(ctx, "SELECT value FROM persistence_probe").Scan(&got); err != nil || got != "saved" {
		t.Fatalf("second connection: %q %v", got, err)
	}
	reopened, err := cfg.connect()
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if err = reopened.QueryRowContext(ctx, "SELECT value FROM persistence_probe").Scan(&got); err != nil || got != "saved" {
		t.Fatalf("reopened database: %q %v", got, err)
	}
}
