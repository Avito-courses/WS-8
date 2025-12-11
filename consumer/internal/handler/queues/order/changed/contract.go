package changed

import (
	"WS-8/consumer/internal/model"
	"context"
)

type usecase interface {
	Process(ctx context.Context, order model.Order) error
}
