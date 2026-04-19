package config

import (
	"fmt"
	"net"
	"net/url"
)

// UpstreamSpec is the parsed representation of an upstream URI.
type UpstreamSpec struct {
	Scheme string // "socks4", "socks5", "http", or "https"
	Host   string // hostname or IP
	Port   string // port number
	User   string // optional username
	Pass   string // optional password
	Raw    string // original URI
}

// Addr returns host:port.
func (u *UpstreamSpec) Addr() string {
	return net.JoinHostPort(u.Host, u.Port)
}

// ParseUpstream converts a URI string into an UpstreamSpec.
// Supported schemes: socks4://, socks5://, http://, https://
func ParseUpstream(uri string) (*UpstreamSpec, error) {
	u, err := url.Parse(uri)
	if err != nil {
		return nil, fmt.Errorf("upstream: invalid URI %q: %w", uri, err)
	}

	switch u.Scheme {
	case "socks4", "socks5", "http", "https":
	default:
		return nil, fmt.Errorf("upstream: unsupported scheme %q in %q", u.Scheme, uri)
	}

	host := u.Hostname()
	port := u.Port()
	if port == "" {
		switch u.Scheme {
		case "socks4", "socks5":
			port = "1080"
		case "http", "https":
			port = "8080"
		}
	}

	spec := &UpstreamSpec{
		Scheme: u.Scheme,
		Host:   host,
		Port:   port,
		Raw:    uri,
	}

	if u.User != nil {
		spec.User = u.User.Username()
		spec.Pass, _ = u.User.Password()
	}

	return spec, nil
}

// ParseUpstreams parses a list of upstream URIs and removes duplicates.
// Duplicates are identified by scheme + host:port, keeping the first occurrence.
func ParseUpstreams(uris []string) ([]*UpstreamSpec, error) {
	seen := make(map[string]struct{}, len(uris))
	specs := make([]*UpstreamSpec, 0, len(uris))
	for _, uri := range uris {
		s, err := ParseUpstream(uri)
		if err != nil {
			return nil, err
		}
		key := s.Scheme + "://" + s.Addr()
		if _, dup := seen[key]; dup {
			continue
		}
		seen[key] = struct{}{}
		specs = append(specs, s)
	}
	return specs, nil
}
