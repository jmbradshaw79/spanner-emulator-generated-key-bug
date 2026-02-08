package main

import (
	"context"
	"fmt"
	"log"
	"os"

	"cloud.google.com/go/spanner"
	database "cloud.google.com/go/spanner/admin/database/apiv1"
	adminpb "cloud.google.com/go/spanner/admin/database/apiv1/databasepb"
)

const (
	project  = "test-project"
	instance = "test-instance"
	dbName   = "test-db"
)

func main() {
	os.Setenv("SPANNER_EMULATOR_HOST", "localhost:9010")

	ctx := context.Background()
	db := fmt.Sprintf("projects/%s/instances/%s/databases/%s", project, instance, dbName)

	// Create admin client and apply DDL.
	adminClient, err := database.NewDatabaseAdminClient(ctx)
	if err != nil {
		log.Fatalf("Failed to create admin client: %v", err)
	}
	defer adminClient.Close()

	// Drop old tables so we can recreate with new schemas.
	op, err := adminClient.UpdateDatabaseDdl(ctx, &adminpb.UpdateDatabaseDdlRequest{
		Database: db,
		Statements: []string{
			`DROP TABLE IF EXISTS GeneratedKeyTable`,
			`DROP TABLE IF EXISTS GeneratedNonKeyTable`,
		},
	})
	if err != nil {
		log.Fatalf("Failed to submit drop DDL: %v", err)
	}
	if err := op.Wait(ctx); err != nil {
		log.Fatalf("Failed to drop tables: %v", err)
	}

	// Create both tables.
	op, err = adminClient.UpdateDatabaseDdl(ctx, &adminpb.UpdateDatabaseDdlRequest{
		Database: db,
		Statements: []string{
			// BUG CASE: generated stored column is the primary key.
			`CREATE TABLE GeneratedKeyTable (
    test_id STRING(100) AS (JSON_VALUE(data, '$.test_id')) STORED,
    data JSON,
    created_at TIMESTAMP DEFAULT (PENDING_COMMIT_TIMESTAMP()) OPTIONS (allow_commit_timestamp = true),
    updated_at TIMESTAMP DEFAULT (PENDING_COMMIT_TIMESTAMP()) ON UPDATE (PENDING_COMMIT_TIMESTAMP()) OPTIONS (allow_commit_timestamp = true),
) PRIMARY KEY (test_id)`,
			// WORKING CASE: generated stored column is NOT the primary key.
			`CREATE TABLE GeneratedNonKeyTable (
    test_id STRING(100),
    data JSON,
    name STRING(256) AS (JSON_VALUE(data, '$.name')) STORED,
    created_at TIMESTAMP DEFAULT (PENDING_COMMIT_TIMESTAMP()) OPTIONS (allow_commit_timestamp = true),
    updated_at TIMESTAMP DEFAULT (PENDING_COMMIT_TIMESTAMP()) ON UPDATE (PENDING_COMMIT_TIMESTAMP()) OPTIONS (allow_commit_timestamp = true),
) PRIMARY KEY (test_id)`,
		},
	})
	if err != nil {
		log.Fatalf("Failed to submit create DDL: %v", err)
	}
	if err := op.Wait(ctx); err != nil {
		log.Fatalf("Failed to create tables: %v", err)
	}
	log.Println("Tables created successfully")

	// Create Spanner client for data operations.
	client, err := spanner.NewClient(ctx, db)
	if err != nil {
		log.Fatalf("Failed to create Spanner client: %v", err)
	}
	defer client.Close()

	// ---- GeneratedKeyTable (generated stored PK) — expect FAILURE ----

	log.Println("\n--- GeneratedKeyTable (generated stored PK) ---")

	_, err = client.ReadWriteTransaction(ctx, func(ctx context.Context, txn *spanner.ReadWriteTransaction) error {
		stmt := spanner.Statement{
			SQL: `INSERT INTO GeneratedKeyTable (data) VALUES (JSON '{"test_id": "dml-1", "name": "DML Insert"}')`,
		}
		rowCount, err := txn.Update(ctx, stmt)
		if err != nil {
			return err
		}
		log.Printf("  DML insert: %d row(s) inserted\n", rowCount)
		return nil
	})
	if err != nil {
		log.Printf("  DML insert failed: %v", err)
	}

	_, err = client.Apply(ctx, []*spanner.Mutation{
		spanner.InsertMap("GeneratedKeyTable", map[string]interface{}{
			"data": spanner.NullJSON{Value: map[string]interface{}{
				"test_id": "mutation-1",
				"name":    "Mutation API Insert",
			}, Valid: true},
		}),
	})
	if err != nil {
		log.Printf("  Mutation API insert failed: %v", err)
	} else {
		log.Println("  Mutation API insert succeeded")
	}

	// ---- GeneratedNonKeyTable (generated stored non-key) — expect SUCCESS ----

	log.Println("\n--- GeneratedNonKeyTable (generated stored non-key) ---")

	_, err = client.ReadWriteTransaction(ctx, func(ctx context.Context, txn *spanner.ReadWriteTransaction) error {
		stmt := spanner.Statement{
			SQL:    `INSERT INTO GeneratedNonKeyTable (test_id, data) VALUES (@testID, JSON '{"name": "DML Insert"}')`,
			Params: map[string]interface{}{"testID": "dml-1"},
		}
		rowCount, err := txn.Update(ctx, stmt)
		if err != nil {
			return err
		}
		log.Printf("  DML insert: %d row(s) inserted\n", rowCount)
		return nil
	})
	if err != nil {
		log.Printf("  DML insert failed: %v", err)
	}

	_, err = client.Apply(ctx, []*spanner.Mutation{
		spanner.InsertMap("GeneratedNonKeyTable", map[string]interface{}{
			"test_id": "mutation-1",
			"data": spanner.NullJSON{Value: map[string]interface{}{
				"name": "Mutation API Insert",
			}, Valid: true},
		}),
	})
	if err != nil {
		log.Printf("  Mutation API insert failed: %v", err)
	} else {
		log.Println("  Mutation API insert succeeded")
	}
}
