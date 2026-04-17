package kafka

import (
	"github.com/IBM/sarama"
)

// ProduceXMLMessage sends XML payload to Kafka topic
func ProduceXMLMessage(producer sarama.SyncProducer, topic, xmlPayload string) error {
	msg := &sarama.ProducerMessage{
		Topic: topic,
		Value: sarama.StringEncoder(xmlPayload),
	}

	_, _, err := producer.SendMessage(msg)
	return err
}
