package db

import (
	"database/sql"
	"fmt"
	"log"
	"os"

	_ "github.com/lib/pq"
)

var DB* sql.DB

func InitDB() error {
	dsn := os.Getenv("POSTGRES_URL")
	if dsn == "" {
		dsn = "postgres://admin:password@localhost:5432/flashsale?sslmode=disable"
	}

	var err error
	DB, err = sql.Open("postgres", dsn)
	if err != nil {
		return fmt.Errorf("Failed to open DB: %s", err)
	}

	if err := DB.Ping(); err != nil {
		return fmt.Errorf("Failed to make DB conn: %s", err)
	}

	log.Println("Successfully connected to db")

	createTableQuery := `
	CREATE TABLE IF NOT EXISTS orders (
		id SERIAL PRIMARY KEY,
		user_id VARCHAR(255) NOT NULL,
		item_id VARCHAR(255) NOT NULL,
		status VARCHAR(50) NOT NULL,
		created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
	);`

	_, err = DB.Exec(createTableQuery)
	if err != nil {
		return fmt.Errorf("Failed to create table: %s", err)
	}

	return nil
}

func SaveOrder(userID, itemID, status string) error {
	query := `INSERT INTO orders (user_id, item_id, status) values ($1, $2, $3)`
	_, err := DB.Exec(query, userID, itemID, status)
	return err
}