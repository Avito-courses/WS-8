package main

import (
	orderChangedHandler "WS-8/consumer/internal/handler/queues/order/changed"
	orderChangedUC "WS-8/consumer/internal/usecase/order/changed"
	"context"
	"github.com/IBM/sarama"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Инициализируем клиента кафки
	config := sarama.NewConfig()
	config.Version = sarama.V2_1_0_0
	config.Consumer.Offsets.Initial = sarama.OffsetOldest
	config.Consumer.Offsets.AutoCommit.Enable = true
	config.Consumer.Offsets.AutoCommit.Interval = 1 * time.Second
	broker := "localhost:9093"
	groupID := "my-group-id"
	topic := "order.changed"

	kafkaClient, err := sarama.NewConsumerGroup([]string{broker}, groupID, config)
	if err != nil {
		log.Fatalf("unable to create kafka consumer group: %v", err)
	}
	defer kafkaClient.Close()

	// usecase
	orderChangedUC := orderChangedUC.NewUsecase()

	// handler
	orderChangeHandler := orderChangedHandler.NewHandler(orderChangedUC)

	go func() {
		for {
			err := kafkaClient.Consume(ctx, []string{topic}, orderChangeHandler)
			if err != nil {
				log.Printf("consume error: %v", err)
			}

			select {
			case <-ctx.Done():
				return
			}
		}
	}()

	log.Println("Assign worker started")

	waitGracefulShutdown(cancel)

	log.Println("Assign worker stopped gracefully.")
}

func waitGracefulShutdown(cancel context.CancelFunc) {
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	var signal string
	select {
	case sig := <-sigChan:
		signal = sig.String()
	}

	cancel()

	log.Printf("Shutdown signal (%s)", signal)
}
