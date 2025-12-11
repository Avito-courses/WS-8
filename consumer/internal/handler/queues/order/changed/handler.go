package changed

import (
	"WS-8/consumer/internal/dto/queues/order/changed"
	"WS-8/consumer/internal/model"
	"encoding/json"
	"github.com/IBM/sarama"
	"log"
)

type Handler struct {
	usecase usecase
}

func NewHandler(u usecase) *Handler {
	return &Handler{
		usecase: u,
	}
}

func (h *Handler) Setup(sarama.ConsumerGroupSession) error {
	return nil
}

func (h *Handler) Cleanup(sarama.ConsumerGroupSession) error {
	return nil
}

func (h *Handler) ConsumeClaim(sess sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for dtoMsg := range claim.Messages() {
		ctx := sess.Context()
		log.Printf("order.changed handler: received message: key=%s, value=%s, partition=%d, offset=%d\n", string(dtoMsg.Key), string(dtoMsg.Value), dtoMsg.Partition, dtoMsg.Offset)

		var msg changed.Message
		err := json.Unmarshal(dtoMsg.Value, &msg)
		if err != nil {
			log.Printf("order.changed handler: received bad message: %v", err)
			sess.MarkMessage(dtoMsg, "")
			continue
		}

		// мы можем отфильтровать сообщения ненужные сразу в хендлере,
		// чтобы не передавать их на слой ниже

		err = h.usecase.Process(ctx, model.Order{
			ID: msg.OrderID,
		})
		if err != nil {
			log.Printf("order.changed handler: failed procces order: %v", err)
		}
		sess.MarkMessage(dtoMsg, "")
	}

	return nil
}
