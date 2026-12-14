package websocket

import "net/http"

func (p *Proxy) handleRequest(
	w http.ResponseWriter,
	r *http.Request,
) {
	http.Error(
		w,
		"websocket proxy is not implemented",
		http.StatusNotImplemented,
	)
}
