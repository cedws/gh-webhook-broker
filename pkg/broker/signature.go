package broker

import (
	"fmt"

	"github.com/google/go-github/v89/github"
)

func ValidateEventSignature(event *Event, secret string) error {
	if secret == "" {
		return nil
	}

	signature := event.Header.Get("X-Hub-Signature-256")
	if signature == "" {
		return fmt.Errorf("validating signature for %s event: X-Hub-Signature-256 header is missing", event.Type)
	}

	if err := github.ValidateSignature(signature, event.Payload, []byte(secret)); err != nil {
		return fmt.Errorf("validating signature for %s event: %w", event.Type, err)
	}

	return nil
}
