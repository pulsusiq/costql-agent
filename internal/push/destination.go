package push

import (
	"errors"
	"net/url"
	"strings"
)

// Destination is PulsusDB's base URL in the one parsed form that both the
// configuration check and every request use: the base without trailing
// slashes, to which an escaped endpoint path is appended.
type Destination struct{ base string }

// ErrDestination is a base URL no request can be sent to.
var ErrDestination = errors.New("pulsusdb.url is not an http or https URL with a host name, and without user information, query or fragment")

// ParseDestination checks a base URL: http or https, a host name, an optional
// port and path prefix; no user information (credentials come from
// password_file), query or fragment. Trailing slashes of the prefix are dropped.
func ParseDestination(s string) (Destination, error) {
	u, err := url.Parse(s)
	if err != nil || u.Scheme != "http" && u.Scheme != "https" || u.Opaque != "" || u.Hostname() == "" ||
		u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || strings.Contains(s, "#") {
		return Destination{}, ErrDestination
	}
	u.Path, u.RawPath = strings.TrimRight(u.Path, "/"), strings.TrimRight(u.RawPath, "/")
	return Destination{base: u.String()}, nil
}

// URL is the request URL of an endpoint path, which begins with "/api/" and
// whose identifiers are escaped by segment.
func (d Destination) URL(path string) string { return d.base + path }

// segment escapes an identifier for use as one path segment.
func segment(s string) string { return url.PathEscape(s) }
