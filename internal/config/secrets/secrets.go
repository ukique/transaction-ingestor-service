package secrets

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/secretsmanager"
	"github.com/joho/godotenv"
	"github.com/ukique/transaction-ingestor-service/internal/core/utils"
	"go.yaml.in/yaml/v3"
)

type AWSConfig struct {
	Region       string `yaml:"region"`
	VersionStage string `yaml:"version-stage"`
}

type Config struct {
	AWSConfig             AWSConfig `yaml:"aws-config"`
	KafkaPortSecretName   string    `yaml:"kafka-port-secret-name"`
	DataBaseURLSecretName string    `yaml:"database-url-secret-name"`
}

type AWSSecrets struct {
	KafkaPort   string
	DataBaseURL string
}

func Load(ctx context.Context) (AWSSecrets, error) {
	root, err := utils.FindProjectRoot()
	if err != nil {
		return AWSSecrets{}, err
	}
	if err = godotenv.Load(filepath.Join(root, ".env")); err != nil {
		return AWSSecrets{}, err
	}

	file, err := os.ReadFile(filepath.Join(root, "internal", "config", "secrets", "secrets.yaml"))
	if err != nil {
		return AWSSecrets{}, err
	}

	var cfg Config
	if err := yaml.Unmarshal(file, &cfg); err != nil {
		return AWSSecrets{}, err
	}

	awsCfg, err := config.LoadDefaultConfig(ctx, config.WithRegion(cfg.AWSConfig.Region))
	if err != nil {
		return AWSSecrets{}, err
	}

	svc := secretsmanager.NewFromConfig(awsCfg)

	// Kafka port
	var kafka struct {
		KafkaPort string `json:"kafka_port"`
	}
	if err := getSecretJSON(ctx, svc, cfg.KafkaPortSecretName, cfg.AWSConfig.VersionStage, &kafka); err != nil {
		return AWSSecrets{}, fmt.Errorf("kafka secret: %w", err)
	}

	// DB URL
	var db struct {
		DatabaseURL string `json:"database_url"`
	}
	if err := getSecretJSON(ctx, svc, cfg.DataBaseURLSecretName, cfg.AWSConfig.VersionStage, &db); err != nil {
		return AWSSecrets{}, fmt.Errorf("database secret: %w", err)
	}

	return AWSSecrets{
		DataBaseURL: db.DatabaseURL,
		KafkaPort:   kafka.KafkaPort,
	}, nil
}

// getSecretJSON fetches one secret and unmarshals its JSON SecretString into out.
func getSecretJSON(ctx context.Context, svc *secretsmanager.Client, name, stage string, out any) error {
	input := &secretsmanager.GetSecretValueInput{
		SecretId: aws.String(name),
	}
	if stage != "" {
		input.VersionStage = aws.String(stage)
	}

	result, err := svc.GetSecretValue(ctx, input)
	if err != nil {
		return err
	}
	if result.SecretString == nil {
		return errors.New("secret has no string value")
	}

	return json.Unmarshal([]byte(*result.SecretString), out)
}
