package events

type OrderCreated struct {
	OrderID         string   `json:"order_id"`
	CustomerID      string   `json:"customer_id"`
	Total           float64  `json:"total"`
	Items           []string `json:"items"`
	CouponCode      string   `json:"coupon_code,omitempty"`      // ← NEW
	ShippingAddress string   `json:"shipping_address,omitempty"` // ← NEW
	Priority        string   `json:"priority,omitempty"`
}

type OrderPaid struct {
	OrderID   string  `json:"order_id"`
	PaymentID string  `json:"payment_id"`
	Amount    float64 `json:"amount"`
}

type EmailSent struct {
	OrderID string `json:"order_id"`
	To      string `json:"to"`
}
