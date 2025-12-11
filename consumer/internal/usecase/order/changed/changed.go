package changed

import (
	"WS-8/consumer/internal/model"
	"context"
	"fmt"
)

type Usecase struct {
}

func NewUsecase() *Usecase {
	return &Usecase{}
}

func (u *Usecase) Process(ctx context.Context, order model.Order) error {
	fmt.Println("order has been processed")
	return nil
}
