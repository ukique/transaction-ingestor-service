package kafka

import "github.com/twmb/franz-go/pkg/kgo"

type Broker struct {
	Cl *kgo.Client
}

func NewBroker(port string, topics ...string) (*Broker, error) {
	cl, err := CreateKafkaClient(port, topics...)
	if err != nil {
		return nil, err
	}

	return &Broker{Cl: cl}, nil
}

func (b *Broker) Close() {
	b.Cl.Close()
}
