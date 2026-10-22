package config

import (
	"errors"
	"os"
	"path/filepath"

	"github.com/joho/godotenv"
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
	KafkaPort   string
	DataBaseURL string

	IntegrationTest IntegrationTestConfig `yaml:"integration-test-config"`
}

// findProjectRoot walks up from the current working directory until it finds
// a go.mod file and returns that directory. It is used to locate .env and
// config.yaml regardless of where the code runs from (e.g. go test runs in
// the package directory).
func findProjectRoot() (string, error) {
	dir, err := os.Getwd()
	if err != nil {
		return "", err
	}

	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir, nil
		}

		parent := filepath.Dir(dir)
		if parent == dir {
			return "", errors.New("go.mod not found: cannot locate project root")
		}
		dir = parent
	}
}

func LoadConfig() (*Config, error) {
	root, err := findProjectRoot()
	if err != nil {
		return nil, err
	}

	if err := godotenv.Load(filepath.Join(root, ".env")); err != nil {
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

	config.KafkaPort = os.Getenv("KAFKA_PORT")
	config.DataBaseURL = os.Getenv("POSTGRES_URL")

	return &config, nil
}
