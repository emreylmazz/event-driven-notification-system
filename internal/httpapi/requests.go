package httpapi

type CreateNotificationRequest struct {
	Recipient   string `json:"recipient"`
	Channel     string `json:"channel"`  // SMS|EMAIL|PUSH
	Content     string `json:"content"`
	Priority    string `json:"priority"` // HIGH|NORMAL|LOW
	ScheduledAt string `json:"scheduledAt,omitempty"`
}

type CreateNotificationResponse struct {
	ID            string `json:"id"`
	Status        string `json:"status"`
	CorrelationID string `json:"correlationId"`
}
