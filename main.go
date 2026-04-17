package main

import (
	"fmt"
	"producer/kafka"

	"github.com/IBM/sarama"
)

// Simple function to produce a message
func produceMessage(brokers []string, topic string, payload string) error {
	// Sarama config
	config := sarama.NewConfig()
	config.Producer.Return.Successes = true
	config.Version = sarama.V2_6_0_0 // Match your Kafka cluster version

	// Enable TLS
	config.Net.TLS.Enable = true

	// Enable SASL
	config.Net.SASL.Enable = true
	config.Net.SASL.User = "cerebrumdevkafops"
	config.Net.SASL.Password = "CereKafDevOps@12345"
	config.Net.SASL.Mechanism = sarama.SASLTypePlaintext

	// Create sync producer
	producer, err := sarama.NewSyncProducer(brokers, config)
	if err != nil {
		return fmt.Errorf("failed to create Kafka producer: %w", err)
	}
	defer producer.Close()

	// Create message
	msg := &sarama.ProducerMessage{
		Topic: topic,
		Value: sarama.StringEncoder(payload),
	}

	// Send message
	partition, offset, err := producer.SendMessage(msg)
	if err != nil {
		return fmt.Errorf("failed to send message: %w", err)
	}

	fmt.Printf("Message sent successfully! partition=%d offset=%d\n", partition, offset)
	return nil
}

func main() {

	_, err := kafka.CreateProducer()

	if err != nil {
		fmt.Printf("Producer failed: %v", err)
	}
}
