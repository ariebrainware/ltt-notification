// Package templates renders notification titles and bodies from a template ID
// and payload map.
//
// Templates intentionally avoid health or personal details in push/email text;
// callers send IDs and dates only.
package templates

import (
	"fmt"
	"strings"
)

// Template holds rendered title and body strings for a notification.
type Template struct {
	Title string
	Body  string
}

// Render builds a title and body for templateID and channel using payload.
// Unknown templates fall back to a safe generic message without dumping raw
// payload maps into the notification text.
func Render(templateID, channel string, payload map[string]string) Template {
	switch strings.TrimSpace(templateID) {
	case "treatment.created":
		return renderTreatmentCreated(channel, payload)
	default:
		return Template{
			Title: "New Notification",
			Body:  "You have a new update in LTT.",
		}
	}
}

func renderTreatmentCreated(channel string, payload map[string]string) Template {
	treatmentID := strings.TrimSpace(payload["treatment_id"])
	treatmentDate := strings.TrimSpace(payload["treatment_date"])

	if channel == "email" || channel == "push" {
		if treatmentDate != "" {
			return Template{
				Title: "New Treatment Assigned",
				Body:  fmt.Sprintf("A new treatment scheduled for %s is ready in LTT.", treatmentDate),
			}
		}
		return Template{
			Title: "New Treatment Assigned",
			Body:  "You have a new treatment assignment in LTT. Open the app for details.",
		}
	}

	switch {
	case treatmentID != "" && treatmentDate != "":
		return Template{
			Title: "New Treatment Assigned",
			Body:  fmt.Sprintf("Treatment #%s is scheduled for %s.", treatmentID, treatmentDate),
		}
	case treatmentID != "":
		return Template{
			Title: "New Treatment Assigned",
			Body:  fmt.Sprintf("Treatment #%s has been assigned to you.", treatmentID),
		}
	case treatmentDate != "":
		return Template{
			Title: "New Treatment Assigned",
			Body:  fmt.Sprintf("A treatment is scheduled for %s.", treatmentDate),
		}
	default:
		return Template{
			Title: "New Treatment Assigned",
			Body:  "A new treatment has been assigned to you.",
		}
	}
}
