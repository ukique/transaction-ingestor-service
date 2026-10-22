package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/joho/godotenv"
	"github.com/ukique/transaction-ingestor-service/internal/app"
)

func main() {
	err := godotenv.Load()
	if err != nil {
		log.Fatalf("failed to load .env: %v", err)
	}
	kafkaPort := os.Getenv("KAFKA_PORT")
	postgresURL := os.Getenv("POSTGRES_URL")

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	cfg := app.Config{
		KafkaPort:   kafkaPort,
		PostgresURL: postgresURL,
		Ctx:         ctx,
	}

	log.Println("transaction-ingestor-service is running.")
	err = app.Run(cfg)
	if err != nil {
		log.Fatalf("failed to run app: %v", err)
	}
}
