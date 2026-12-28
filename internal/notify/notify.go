package notify

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"
)

// Notifier posts optional notifications (compatible with ntfy.sh and generic HTTP webhooks).
type Notifier struct {
	Client *http.Client
}

func New() *Notifier {
	return &Notifier{
		Client: &http.Client{Timeout: 10 * time.Second},
	}
}

// Send posts a plain-text notification to url if non-empty.
func (n *Notifier) Send(ctx context.Context, url, title, body, priority string) error {
	url = strings.TrimSpace(url)
	if url == "" {
		return nil
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, strings.NewReader(body))
	if err != nil {
		return fmt.Errorf("build notify request: %w", err)
	}
	req.Header.Set("Content-Type", "text/plain; charset=utf-8")
	if title != "" {
		req.Header.Set("Title", title)
	}
	if priority != "" {
		req.Header.Set("Priority", priority)
	}
	req.Header.Set("Tags", "robot")

	resp, err := n.Client.Do(req)
	if err != nil {
		return fmt.Errorf("send notification: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("notify endpoint returned HTTP %d", resp.StatusCode)
	}
	return nil
}
