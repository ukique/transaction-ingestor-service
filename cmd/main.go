package cmd

import (
	"log"
	"os"

	"github.com/joho/godotenv"
	"github.com/ukique/transaction-ingestor-service/internal/app"
)

func main() {
	err := godotenv.Load()
	if err != nil {
		log.Fatalf("failed to load .env: %v", err)
	}
	kafkaPort := os.Getenv("KAFKA_PORT")

	cfg := app.Config{
		KafkaPort: kafkaPort,
	}
	err = app.Run(cfg)
	if err != nil {
		log.Fatalf("failed to run app: %v", err)
	}
}
