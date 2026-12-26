package main

import (
	"net/http"

	"github.com/julienschmidt/httprouter"
	"github.com/randy-girard/flynn-plugin-postgres"
	"github.com/randy-girard/flynn/pkg/httphelper"
	"github.com/randy-girard/flynn/pkg/pluginkit"
)

func (h *handler) maintain(w http.ResponseWriter, r *http.Request, _ httprouter.Params) {
	var body struct {
		All       bool   `json:"all"`
		Instances string `json:"instances"`
	}
	_ = decode(r, &body)
	only, everything, err := pluginkit.ParseMaintenanceTargets(body.All, body.Instances)
	if err != nil {
		writeAPIError(w, err)
		return
	}
	var filter map[string]struct{}
	if !everything {
		filter = only
	}
	scrubbed := scrubFollowerAttachmentsFn(h, filter)
	h.refreshIsolatedImagesOnly(filter)
	started, skipped := h.beginClusterUpgradesOnly(filter)
	httphelper.JSON(w, http.StatusAccepted, map[string]any{
		"tasks":    started,
		"skipped":  skipped,
		"scrubbed": scrubbed,
	})
}

// instanceAdoption is how a replacement postgres app takes the resource
// name (pluginkit.Adoption): the instance process, its default scale, and
// the server certificate reissued for the original name.
func instanceAdoption() pluginkit.Adoption {
	return pluginkit.Adoption{
		ProcessName:  postgres.ProcessName,
		DefaultScale: instanceScaleOptions(),
		TLS: &pluginkit.AdoptTLS{
			CAEnv:   postgres.EnvTLSCACert,
			CertEnv: postgres.EnvTLSServerCert,
			KeyEnv:  postgres.EnvTLSServerKey,
			Issue: func(app string) (string, string, string, error) {
				bundle, err := postgres.GenerateTLSBundle(postgres.TLSHosts(app))
				if err != nil {
					return "", "", "", err
				}
				return bundle.CACert, bundle.ServerCert, bundle.ServerKey, nil
			},
		},
	}
}

// adoptInstanceName moves the replacement app onto the original resource name.
// The replacement comes up under a temporary name. At the switch the original
// app is renamed aside, the replacement takes the original name, and its
// release service and env follow. Attachment URLs keep that name; a host
// change is applied later by cutover.
func (h *handler) adoptInstanceName(previous, next *postgres.Instance) (string, error) {
	if h == nil || h.client == nil || previous == nil || next == nil {
		return "", nil
	}
	return adoptAppName(h.client, instanceAdoption(), previous, next)
}

// adoptAppName runs ad.Adopt. previous and next change when the switch counts:
// on success and with pluginkit.ErrKept.
func adoptAppName(c pluginkit.AppController, ad pluginkit.Adoption, previous, next *postgres.Instance) (string, error) {
	if c == nil || previous == nil || next == nil {
		return "", nil
	}
	retired, adopted, err := ad.Adopt(c,
		pluginkit.Identity{App: previous.App, ServiceHost: previous.ServiceHost, TLSCA: previous.TLSCA},
		pluginkit.Identity{App: next.App, ServiceHost: next.ServiceHost, TLSCA: next.TLSCA})
	if retired == "" {
		return "", err
	}
	previous.App = retired
	next.App, next.ServiceHost, next.TLSCA = adopted.App, adopted.ServiceHost, adopted.TLSCA
	return retired, err
}
