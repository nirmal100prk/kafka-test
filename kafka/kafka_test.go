package kafka

import (
	"testing"

	"github.com/IBM/sarama"
	"github.com/IBM/sarama/mocks"
)

func TestProduceXMLMessage(t *testing.T) {
	config := sarama.NewConfig()
	config.Producer.Return.Successes = true

	mockProducer := mocks.NewSyncProducer(t, config)
	defer mockProducer.Close()

	mockProducer.ExpectSendMessageAndSucceed()

	partition, offset, err := mockProducer.SendMessage(
		&sarama.ProducerMessage{
			Topic: "test-topic",
			Value: sarama.StringEncoder("hello"),
		},
	)

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	t.Logf("partition=%d offset=%d", partition, offset)
}
