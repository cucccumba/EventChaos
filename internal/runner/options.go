package runner

type Options struct {
	// OnProxyListening is called after the downstream
	// listener is bound and before Proxy.Run starts.
	OnProxyListening func(url string) error
}
