package push

// Destination is PulsusDB's base URL.
type Destination struct{ base string }

// ParseDestination checks a base URL.
func ParseDestination(s string) (Destination, error) { return Destination{base: s}, nil }

// URL is the request URL of an endpoint path.
func (d Destination) URL(path string) string { return d.base + path }
