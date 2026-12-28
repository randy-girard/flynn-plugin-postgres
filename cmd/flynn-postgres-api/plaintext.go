package main

import (
	"html"
	"strings"

	"github.com/randy-girard/flynn-plugin-postgres"
)

// sqlPlaintextClients are the clients of other hosts that are connected without TLS.
const sqlPlaintextClients = `SELECT DISTINCT concat(a.usename, ' from ', host(a.client_addr), ' (' || nullif(a.application_name, '') || ')')
FROM pg_stat_ssl s JOIN pg_stat_activity a USING (pid)
WHERE NOT s.ssl AND NOT a.client_addr <<= '127.0.0.0/8' AND a.client_addr <> '::1' ORDER BY 1 LIMIT 20`

// plaintextClients asks inst for them.
func plaintextClients(inst *postgres.Instance) ([]string, error) {
	out, err := runSQL(inst.MaintenanceURL(), sqlPlaintextClients)
	if out = strings.TrimSpace(out); err != nil || out == "" {
		return nil, err
	}
	return strings.Split(out, "\n"), nil
}

// tlsOnly tells whether app refuses clients without TLS (DATA-36). It does since it started
// on an image from after that.
func (h *handler) tlsOnly(app string) (only, known bool) {
	if h.records == nil {
		return false, false
	}
	rec, _, err := h.records.Get(app)
	return rec.TLSOnly, err == nil
}

// tlsState is the line of pg:info about TLS, "" when discoverd does not tell it.
func (h *handler) tlsState(inst *postgres.Instance) string {
	only, known := h.tlsOnly(inst.App)
	if !known {
		return ""
	}
	if only {
		return "required"
	}
	said := "not required until pg:maintenance"
	switch clients, err := plaintextClients(inst); {
	case err != nil:
	case len(clients) == 0:
		said += "; no client is connected without TLS now"
	default:
		said += "; connected without TLS now: " + strings.Join(clients, ", ")
	}
	return said
}

// tlsNotice is what the user has to know before inst moves to the current image, which refuses
// clients without TLS. "" when it does that already.
func (h *handler) tlsNotice(inst *postgres.Instance) string {
	if only, known := h.tlsOnly(inst.App); only || !known {
		return ""
	}
	said := inst.App + " refuses clients without TLS (sslmode=disable) after this. "
	switch clients, err := plaintextClients(inst); {
	case err != nil:
		return said + "It does not answer, so it is not known whether one is connected now"
	case len(clients) == 0:
		return said + "None is connected now"
	default:
		return said + "Connected without TLS now: " + strings.Join(clients, ", ") + ". They need TLS, for most drivers sslmode=require"
	}
}

// tlsHTML is what the overview page says about TLS of inst.
func (h *handler) tlsHTML(inst *postgres.Instance) string {
	if only, _ := h.tlsOnly(inst.App); only {
		return `<p>TLS: required. The attachment URLs use <code>sslmode=require</code>, and the server refuses a client that asks for a connection without TLS.</p>`
	}
	return `<p>TLS: on, and required after the next <code>pg:maintenance</code>. Until then the server also accepts a client that asks for a connection without TLS. <code>pg:info ` + html.EscapeString(inst.App) + `</code> names those that are connected now. They need TLS, as the attachment URLs have it with <code>sslmode=require</code>.</p>`
}

// tlsCard is "required" when every instance refuses clients without TLS.
func (h *handler) tlsCard(insts []*postgres.Instance) string {
	for _, inst := range insts {
		if only, _ := h.tlsOnly(inst.App); !only {
			return "on"
		}
	}
	return "required"
}
