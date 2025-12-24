package models

type Order struct {
	ID          int    `json:"id"`
	UserID      int    `json:"user_id"`
	Amount      int    `json:"amount"`
	Status      string `json:"status"`
	Description string `json:"description"`
}

type PaymentRequest struct {
	OrderID int `json:"order_id"`
	UserID  int `json:"user_id"`
	Amount  int `json:"amount"`
}

type PaymentResult struct {
	OrderID int    `json:"order_id"`
	Status  string `json:"status"`
}
