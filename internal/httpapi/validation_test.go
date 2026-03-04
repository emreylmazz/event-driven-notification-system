package httpapi

import "testing"

func TestValidateCreate_OK(t *testing.T) {
	err := validateCreate(CreateNotificationRequest{
		Recipient: "user1",
		Channel:   "SMS",
		Content:   "hello",
		Priority:  "HIGH",
	})
	if err != nil {
		t.Fatalf("expected nil, got %v", err)
	}
}

func TestValidateCreate_InvalidChannel(t *testing.T) {
	err := validateCreate(CreateNotificationRequest{
		Recipient: "user1",
		Channel:   "FAX",
		Content:   "hello",
		Priority:  "NORMAL",
	})
	if err != ErrInvalidChannel {
		t.Fatalf("expected ErrInvalidChannel, got %v", err)
	}
}

func TestValidateCreate_SMSLengthGuard(t *testing.T) {
	long := make([]byte, 301)
	for i := range long {
		long[i] = 'a'
	}
	err := validateCreate(CreateNotificationRequest{
		Recipient: "user1",
		Channel:   "SMS",
		Content:   string(long),
		Priority:  "LOW",
	})
	if err != ErrInvalidContent {
		t.Fatalf("expected ErrInvalidContent, got %v", err)
	}
}
