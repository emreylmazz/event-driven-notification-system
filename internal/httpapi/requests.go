package httpapi

type CreateNotificationRequest struct {
	Recipient   string            `json:"recipient"`
	Channel     string            `json:"channel"` // SMS|EMAIL|PUSH
	Content     string            `json:"content"`
	Priority    string            `json:"priority"` // HIGH|NORMAL|LOW
	ScheduledAt string            `json:"scheduledAt,omitempty"`
	TemplateID  string            `json:"templateId,omitempty"`
	Vars        map[string]string `json:"vars,omitempty"`
	Template    string            `json:"template,omitempty"`
}

type CreateNotificationResponse struct {
	ID            string `json:"id"`
	Status        string `json:"status"`
	CorrelationID string `json:"correlationId"`
}

type CreateBatchRequest struct {
	Notifications []CreateNotificationRequest `json:"notifications"`
}

type CreateBatchResponse struct {
	BatchID         string   `json:"batchId"`
	RequestedCount  int      `json:"requestedCount"`
	NotificationIDs []string `json:"notificationIds"`
}

type CreateTemplateRequest struct {
	Name string `json:"name"`
	Body string `json:"body"`
}
