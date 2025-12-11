package main

import (
	"encoding/json"
	"fmt"
	"github.com/IBM/sarama"
	"github.com/google/uuid"
	"log"
	"strings"
	"time"
)

type createdEvent struct {
	OrderID string `json:"order_id"`
}

func main() {
	// конфигурация
	config := sarama.NewConfig()
	config.Producer.RequiredAcks = sarama.WaitForAll // Ждем подтверждение всех реплик
	config.Producer.Retry.Max = 10                   // Максимальное число попыток отправки
	config.Producer.Return.Successes = true          // Возвращаем успешные записи
	brokers := "localhost:9093"
	topic := "order.changed"

	for {
		payload := createdEvent{
			OrderID: uuid.NewString(),
		}

		b, _ := json.Marshal(payload)
		message := &sarama.ProducerMessage{
			Topic: topic,
			Value: sarama.ByteEncoder(b),
		}

		err := sendMessage(config, message, strings.Split(brokers, ","))
		if err != nil {
			log.Fatal(err)
		}

		time.Sleep(time.Second * 5)
	}
}

// SendMessage отправляет сообщение в Kafka-тему
func sendMessage(config *sarama.Config, message *sarama.ProducerMessage, brokers []string) error {
	producer, err := sarama.NewSyncProducer(brokers, config)
	if err != nil {
		log.Fatalf("Ошибка при создании продюсера: %v\n", err)
		return err
	}
	defer func() { _ = producer.Close() }()

	partition, offset, err := producer.SendMessage(message)
	if err != nil {
		log.Printf("Ошибка при отправке сообщения: %v\n", err)
		return err
	}
	fmt.Printf("Отправлено сообщение '%s' на раздел=%d смещение=%d\n", message, partition, offset)
	return nil
}
