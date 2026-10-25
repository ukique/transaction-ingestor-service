package config

import (
	"context"
	"os"
	"path/filepath"

	"github.com/ukique/transaction-ingestor-service/internal/config/secrets"
	"github.com/ukique/transaction-ingestor-service/internal/core/utils"
	"go.yaml.in/yaml/v3"
)

type IntegrationTestConfig struct {
	TestTransactionCount int64 `yaml:"test_transaction_count"`
	TestAmountMin        int64 `yaml:"test_amount_min"`
	TestAmountMax        int64 `yaml:"test_amount_max"`
	TestSourceIDMin      int64 `yaml:"test_source_id_min"`
	TestSourceIDMax      int64 `yaml:"test_source_id_max"`
	TestDestinationIDMin int64 `yaml:"test_destination_id_min"`
	TestDestinationIDMax int64 `yaml:"test_destination_id_max"`
}

type Config struct {
	AWSSecrets      secrets.AWSSecrets
	IntegrationTest IntegrationTestConfig `yaml:"integration-test-config"`
}

func LoadConfig(ctx context.Context) (*Config, error) {
	root, err := utils.FindProjectRoot()
	if err != nil {
		return nil, err
	}

	file, err := os.ReadFile(filepath.Join(root, "internal", "config", "config.yaml"))
	if err != nil {
		return nil, err
	}

	var config Config
	if err := yaml.Unmarshal(file, &config); err != nil {
		return nil, err
	}

	awsSecrets, err := secrets.Load(ctx)
	if err != nil {
		return nil, err
	}
	config.AWSSecrets = awsSecrets

	return &config, nil
}
