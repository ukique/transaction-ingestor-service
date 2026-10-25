// DataBase
variable "database_url" {
  type = string
  sensitive = true
}

resource "aws_secretsmanager_secret" "db" {
  name = "transaction-ingestor-service/db"
}

resource "aws_secretsmanager_secret_version" "db" {
  secret_id = aws_secretsmanager_secret.db.id
  secret_string = jsonencode({
    database_url = var.database_url
  })
}

// Kafka
variable "kafka_port" {
  type = string
  sensitive = true
}

resource "aws_secretsmanager_secret" "kafka" {
  name = "transaction-ingestor-service/kafka"
}

resource "aws_secretsmanager_secret_version" "kafka" {
  secret_id = aws_secretsmanager_secret.kafka.id
  secret_string = jsonencode({
    kafka_port = var.kafka_port
  })
}