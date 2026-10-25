package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/ukique/transaction-ingestor-service/internal/app"
	"github.com/ukique/transaction-ingestor-service/internal/config/secrets"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	awsSecrets, err := secrets.Load(ctx)
	if err != nil {
		log.Fatalf("failed to Load Secrets from AWS: %v", err)
	}
	cfg := app.Config{
		AWSSecrets: awsSecrets,
		Ctx:        ctx,
	}

	log.Println("transaction-ingestor-service is running.")
	err = app.Run(cfg)
	if err != nil {
		log.Fatalf("failed to run app: %v", err)
	}
}
