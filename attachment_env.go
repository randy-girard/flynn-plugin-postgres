package postgres

import "strings"

// AttachmentEnv reconstructs the color or --as URL for an existing attachment.
// DATABASE_URL is not added here; that is only set on a new provision.
func AttachmentEnv(as, rawURL string) map[string]string {
	return AttachmentKeys(as, "", "", rawURL, nil, false)
}

func attachmentName(as string) string {
	as = strings.TrimSpace(as)
	if as == "" {
		return "DATABASE"
	}
	return strings.ToUpper(as)
}
