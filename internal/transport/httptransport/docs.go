package httptransport

import (
	"embed"
	"encoding/json"
	"fmt"
	"io/fs"
	"net"
	"net/http"
	"sort"
	"strings"
)

// Swagger UI for the client API. Everything is built into the binary (go:embed),
// so the page works without internet, e.g. in a classroom network.
//
//	GET /docs          Swagger UI
//	GET /openapi.json  the spec (apidocs/openapi.json) with "servers" = every node of the cluster

//go:embed apidocs
var apidocsFS embed.FS

type apiDocs struct {
	selfID int
	nodes  map[int]string // id -> host:port
	spec_  map[string]any // parsed apidocs/openapi.json
	files  http.Handler
}

func newAPIDocs(selfID int, nodes map[int]string) *apiDocs {
	raw, err := apidocsFS.ReadFile("apidocs/openapi.json")
	if err != nil {
		panic(err) // embedded at build time: can't be missing
	}
	var spec map[string]any
	if err := json.Unmarshal(raw, &spec); err != nil {
		panic(fmt.Sprintf("apidocs/openapi.json: %v", err))
	}
	sub, _ := fs.Sub(apidocsFS, "apidocs")
	return &apiDocs{
		selfID: selfID,
		nodes:  nodes,
		spec_:  spec,
		files:  http.StripPrefix("/docs/", http.FileServerFS(sub)),
	}
}

func (d *apiDocs) redirect(w http.ResponseWriter, r *http.Request) {
	http.Redirect(w, r, "/docs/", http.StatusMovedPermanently)
}

func (d *apiDocs) ui() http.Handler { return d.files }

// spec returns the OpenAPI spec with one server per node. The host is taken from the
// browser's request, so a classmate who opened http://192.168.1.5:8001/docs gets
// http://192.168.1.5:8001, :8002, ... and not 127.0.0.1.
func (d *apiDocs) spec(w http.ResponseWriter, r *http.Request) {
	host := r.Host
	if h, _, err := net.SplitHostPort(r.Host); err == nil {
		host = h
	}

	ids := make([]int, 0, len(d.nodes))
	for id := range d.nodes {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { // this node first: it is the default in Swagger UI
		if (ids[i] == d.selfID) != (ids[j] == d.selfID) {
			return ids[i] == d.selfID
		}
		return ids[i] < ids[j]
	})

	servers := make([]map[string]string, 0, len(ids))
	for _, id := range ids {
		_, port, err := net.SplitHostPort(d.nodes[id])
		if err != nil {
			continue
		}
		desc := fmt.Sprintf("node %d", id)
		if id == d.selfID {
			desc += " (this page)"
		}
		servers = append(servers, map[string]string{
			"url":         "http://" + net.JoinHostPort(strings.Trim(host, "[]"), port),
			"description": desc,
		})
	}

	spec := make(map[string]any, len(d.spec_)+1)
	for k, v := range d.spec_ {
		spec[k] = v
	}
	spec["servers"] = servers
	writeJSON(w, http.StatusOK, spec)
}

// withCORS lets Swagger UI opened on one node call another node (another port is
// another origin for the browser). Preflight OPTIONS requests are answered here.
func withCORS(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		if r.Method == http.MethodOptions {
			w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
			w.Header().Set("Access-Control-Allow-Headers", "Content-Type")
			w.Header().Set("Access-Control-Expose-Headers", "Location")
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}
