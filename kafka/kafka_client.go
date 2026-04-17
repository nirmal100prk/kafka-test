package kafka

import (
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"github.com/IBM/sarama"
)

func CreateProducer() (sarama.AsyncProducer, error) {
	kafkaBrokers := strings.Split("192.168.53.51:9093,192.168.53.52:9093,192.168.53.53:9093", ",")
	username := "cerebrumdevkafops"
	password := "CereKafDevOps@12345"

	//sarama logger

	sarama.Logger = log.New(os.Stdout, "sarama.log ", log.LstdFlags)

	// consumer config
	config := sarama.NewConfig()
	config.Version = sarama.V2_6_0_0

	if len(strings.TrimSpace(username)) != 0 && len(strings.TrimSpace(password)) != 0 {
		config.Net.SASL.Enable = true
		config.Net.SASL.User = username
		config.Net.SASL.Password = password
		config.Net.SASL.Handshake = true
		config.Net.SASL.SCRAMClientGeneratorFunc = func() sarama.SCRAMClient { return &XDGSCRAMClient{HashGeneratorFcn: SHA512} }
		config.Net.SASL.Mechanism = sarama.SASLTypeSCRAMSHA512
	}

	producer, err := sarama.NewAsyncProducer(kafkaBrokers, config)
	if err != nil {
		return nil, fmt.Errorf("Error creating consumer group client - %s", err)
	}

	fmt.Println("Kafka Producer created!!!")

	defer producer.Close()

	// Start goroutines to handle successes/errors
	go func() {
		for msg := range producer.Successes() {
			fmt.Printf("Message sent successfully! topic=%s partition=%d offset=%d\n",
				msg.Topic, msg.Partition, msg.Offset)
		}
	}()

	go func() {
		for err := range producer.Errors() {
			fmt.Printf("Failed to send message: %v\n", err)
		}
	}()

	// Prepare your XML payload
	payload := `<?xml version="1.0" encoding="utf-8"?>
<cabcomm>
	<header>
		<messagetype>STA</messagetype>
		<messageid>25749</messageid>
		<timestamp>06-01-2026 15:24:23</timestamp>
		<device>EUPHS10</device>
	</header>
	<sta>
		<vehicledata>basetime=2026-01-06 15:24:22
8402=1;0
8416=0;0</vehicledata>
		<surcharge>
			<name>Service Charge</name>
			<amount>15</amount>
			<id>1</id>
		</surcharge>
		<surcharge>
			<name>Franchise surcharge</name>
			<amount>100</amount>
			<id>3</id>
		</surcharge>
		<surcharge>
			<name>Road Hailing</name>
			<amount>100</amount>
			<id>30</id>
		</surcharge>
		<shiftuniqueid>1405</shiftuniqueid>
		<activityuniqueid>2812</activityuniqueid>
		<loginid>1</loginid>
		<vatnumber>1234567-8</vatnumber>
		<payment>
			<amount>1400</amount>
			<paymenttype>17</paymenttype>
			<amounttip>0</amounttip>
		</payment>
		<direction>66</direction>
		<odometer>40576</odometer>
		<latitude>5155400</latitude>
		<longitude>507977</longitude>
		<status>92</status>
		<currentspeed>0</currentspeed>
		<dashboardodo>40576</dashboardodo>
		<activitycode>16</activitycode>
		<tripno>1733</tripno>
		<transporttype>1</transporttype>
		<servicenumber>123456-7890</servicenumber>
	</sta>
</cabcomm>`

	// Send the message
	producer.Input() <- &sarama.ProducerMessage{
		Topic: "azure-test-dmfts",
		Value: sarama.StringEncoder(payload),
	}

	// Give it a little time to send
	time.Sleep(2 * time.Second)
	fmt.Println("Message push done")

	return nil, nil
}

func ListAllTopics() (sarama.AsyncProducer, error) {
	kafkaBrokers := strings.Split("192.168.53.51:9093,192.168.53.52:9093,192.168.53.53:9093", ",")
	username := "cerebrumdevkafops"
	password := "CereKafDevOps@12345"

	//sarama logger

	sarama.Logger = log.New(os.Stdout, "sarama.log ", log.LstdFlags)

	// consumer config
	config := sarama.NewConfig()
	config.Version = sarama.V2_6_0_0

	if len(strings.TrimSpace(username)) != 0 && len(strings.TrimSpace(password)) != 0 {
		config.Net.SASL.Enable = true
		config.Net.SASL.User = username
		config.Net.SASL.Password = password
		config.Net.SASL.Handshake = true
		config.Net.SASL.SCRAMClientGeneratorFunc = func() sarama.SCRAMClient { return &XDGSCRAMClient{HashGeneratorFcn: SHA512} }
		config.Net.SASL.Mechanism = sarama.SASLTypeSCRAMSHA512
	}

	client, err := sarama.NewClient(kafkaBrokers, config)
	if err != nil {
		log.Fatalf("Failed to create Kafka client: %v", err)
	}
	defer client.Close()

	// Get topics
	topics, err := client.Topics()
	if err != nil {
		log.Fatalf("Failed to get topics: %v", err)
	}

	fmt.Println("Available Kafka topics:")
	for _, t := range topics {
		fmt.Println(" -", t)
	}

	return nil, nil
}
