package main

import (
	"database/sql"
	"flag"
	"fmt"
	"os"

	"github.com/Kite1717/event-driven-notification-system/internal/observability"

	_ "github.com/lib/pq"

	"github.com/golang-migrate/migrate/v4"
	"github.com/golang-migrate/migrate/v4/database/postgres"
	_ "github.com/golang-migrate/migrate/v4/source/file"
)

func main() {
	lg := observability.NewLogger("local").With("cmd", "migrate")

	var direction string
	flag.StringVar(&direction, "direction", "up", "up or down")
	flag.Parse()

	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		dsn = "postgres://postgres:postgres@localhost:5432/notify?sslmode=disable"
	}

	db, err := sql.Open("postgres", dsn)
	if err != nil {
		lg.Error("db open failed", "err", err)
		os.Exit(1)
	}

	defer func() {
		if err := db.Close(); err != nil {
			lg.Error("db close failed", "err", err)
		}
	}()

	if err := db.Ping(); err != nil {
		lg.Error("db ping failed", "err", err)
		os.Exit(1)
	}

	driver, err := postgres.WithInstance(db, &postgres.Config{})
	if err != nil {
		lg.Error("postgres driver init failed", "err", err)
		os.Exit(1)
	}

	m, err := migrate.NewWithDatabaseInstance(
		"file://migrations",
		"postgres",
		driver,
	)
	if err != nil {
		lg.Error("migrate init failed", "err", err)
		os.Exit(1)
	}

	switch direction {
	case "up":
		err = m.Up()
	case "down":
		err = m.Steps(-1)
	default:
		lg.Error("unknown direction", "direction", direction)
		os.Exit(1)
	}

	if err != nil && err != migrate.ErrNoChange {
		lg.Error("migrate failed", "direction", direction, "err", err)
		os.Exit(1)
	}

	lg.Info("migrate ok", "direction", direction)
	fmt.Printf("migrate %s: ok\n", direction)
}
