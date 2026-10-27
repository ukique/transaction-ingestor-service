package kafka

import "github.com/twmb/franz-go/pkg/kgo"

func CreateKafkaClient(port string, topics ...string) (*kgo.Client, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers("localhost:"+port),
		kgo.ConsumerGroup("transaction-ingestor"),
		kgo.ConsumeTopics(topics...),
		kgo.AllowAutoTopicCreation(),
		kgo.DisableAutoCommit(),
	)
	if err != nil {
		return nil, err
	}
	return client, err
}
