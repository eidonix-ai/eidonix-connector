package config

import (
	"bytes"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/eidonix-ai/eidonix-connector/protocol"
	"gopkg.in/yaml.v3"
)

const (
	MaxUpstreams      = 16
	MaxServices       = 256
	MaxPorts          = 64
	MaxEndpoints      = 64
	MaxModels         = 64
	MaxModelNameBytes = 200
)

var (
	topFields           = []string{"site", "upstream", "upstreams", "access-log", "status-file", "key-server", "services"}
	upstreamFields      = []string{"url", "token", "public-keys", "proxy", "ca-certificate"}
	namedUpstreamFields = []string{"site", "url", "token", "public-keys", "proxy", "ca-certificate"}
	httpFields          = []string{"kind", "upstream", "address", "allowed-endpoints", "models", "health", "api-key", "max-concurrent-requests", "max-requests-per-minute", "idle-timeout"}
	machineFields       = []string{"upstream", "address", "ports"}
	// portFields are a machine port's settings: an http service's, but its
	// address is the machine's host and its port number.
	portFields = []string{"upstream", "allowed-endpoints", "models", "health", "api-key", "max-concurrent-requests", "max-requests-per-minute", "idle-timeout"}
	s3Fields   = []string{"kind", "upstream", "address", "bucket", "access-key", "secret-key", "region", "encryption", "encryption-key", "ca-certificate", "read-only", "max-file-size", "max-concurrent-requests"}
	// v02Keys are top-level keys only a v0.2 file has.
	v02Keys = []string{"name", "access_log", "chat", "anthropic", "embeddings", "rerank", "transcription", "speech", "image", "document", "conversion", "realtime", "storage", "custom"}
)

// lineError is a validation error tied to a line and, when known, a service.
type lineError struct {
	line int
	msg  string
}

func (e *lineError) Error() string { return fmt.Sprintf("line %d: %s", e.line, e.msg) }

// at reports a problem with node n in context ctx ("" at the top level).
func at(n *yaml.Node, ctx, format string, args ...any) error {
	msg := fmt.Sprintf(format, args...)
	if ctx != "" {
		msg = ctx + ": " + msg
	}
	return &lineError{n.Line, msg}
}

// isOldFormat reports whether a top-level mapping is a v0.2 file.
func isOldFormat(root *yaml.Node) bool {
	for i := 0; i+1 < len(root.Content); i += 2 {
		k := root.Content[i].Value
		for _, old := range v02Keys {
			if k == old {
				return true
			}
		}
		if k == "upstream" && root.Content[i+1].Kind == yaml.MappingNode {
			up := root.Content[i+1]
			for j := 0; j+1 < len(up.Content); j += 2 {
				switch up.Content[j].Value {
				case "public_keys", "proxy_url", "ca_certificate":
					return true
				}
			}
		}
	}
	return false
}

// Parse decodes and validates a configuration file's bytes. It never reads
// other files: every secret is in the file itself.
func Parse(data []byte) (*Config, error) {
	var doc yaml.Node
	dec := yaml.NewDecoder(bytes.NewReader(data))
	if err := dec.Decode(&doc); err != nil {
		if errors.Is(err, io.EOF) {
			return nil, errors.New("the file is empty; it needs at least site and upstream")
		}
		return nil, fmt.Errorf("not valid YAML: %v", strings.TrimPrefix(err.Error(), "yaml: "))
	}
	var extra yaml.Node
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		return nil, errors.New("the file must contain exactly one YAML document")
	}
	if len(doc.Content) != 1 || doc.Content[0].Kind != yaml.MappingNode {
		return nil, &lineError{doc.Line, "the file must be a set of settings (site, upstream, services, …)"}
	}
	root := doc.Content[0]
	if isOldFormat(root) {
		return nil, ErrOldFormat
	}
	fields, err := mapping(root, "", topFields)
	if err != nil {
		return nil, err
	}
	c := &Config{AccessLog: DefaultAccessLog, StatusFile: DefaultStatusFile}
	site := fields["site"]
	if site == nil {
		return nil, &lineError{root.Line, "site is required: the connector's name in Eidonix Setup"}
	}
	if c.Site, err = line(site, "", "site"); err != nil {
		return nil, err
	}
	if !protocol.ValidSiteName(c.Site) {
		return nil, at(site, "", "site %q must be the connector's name in Eidonix Setup: 1-40 lowercase letters, digits or -, starting with a letter or digit", c.Site)
	}
	up, ups := fields["upstream"], fields["upstreams"]
	switch {
	case up == nil && ups == nil:
		return nil, &lineError{root.Line, "upstream is required (or upstreams, with url, token and public-keys from Eidonix Setup)"}
	case up != nil && ups != nil:
		return nil, at(ups, "", "upstream and upstreams cannot both be set; use upstream for one hub or upstreams for multiple hubs")
	case up != nil:
		if c.Upstream, err = parseUpstream(up, "upstream", false); err != nil {
			return nil, err
		}
	default:
		if c.Upstreams, err = parseUpstreams(ups); err != nil {
			return nil, err
		}
	}
	if n := fields["access-log"]; n != nil {
		if c.AccessLog, err = text(n, "", "access-log"); err != nil {
			return nil, err
		}
		if !filepath.IsAbs(c.AccessLog) {
			return nil, at(n, "", "access-log must be an absolute path")
		}
	}
	if n := fields["status-file"]; n != nil {
		if c.StatusFile, err = text(n, "", "status-file"); err != nil {
			return nil, err
		}
		if !filepath.IsAbs(c.StatusFile) {
			return nil, at(n, "", "status-file must be an absolute path")
		}
	}
	if n := fields["key-server"]; n != nil {
		if c.KeyServer, err = parseKeyServer(n); err != nil {
			return nil, err
		}
	}
	section := fields["services"]
	if section != nil && section.Tag != "!!null" {
		if section.Kind != yaml.MappingNode {
			return nil, at(section, "", "services must be a set of services by name (name: then its settings)")
		}
		lines := map[string]int{}
		for i := 0; i+1 < len(section.Content); i += 2 {
			k, v := section.Content[i], section.Content[i+1]
			if k.Kind != yaml.ScalarNode || !protocol.ValidServiceName(k.Value) {
				return nil, at(k, "", "service name %q must be 1-40 lowercase letters, digits or -, starting with a letter or digit", k.Value)
			}
			if prior, dup := lines[k.Value]; dup {
				return nil, at(k, fmt.Sprintf("service %q", k.Value), "name already used on line %d; names must be unique in the file", prior)
			}
			lines[k.Value] = k.Line
			s, err := parseService(k, v)
			if err != nil {
				return nil, err
			}
			c.Services = append(c.Services, s)
		}
		if len(c.Services) > MaxServices {
			return nil, fmt.Errorf("at most %d services", MaxServices)
		}
	}
	if err := resolveUpstreams(c, fields["key-server"]); err != nil {
		return nil, err
	}
	return c, nil
}

// mapping checks n is a mapping whose keys are all in allowed, without
// duplicates, and returns the value nodes by key.
func mapping(n *yaml.Node, ctx string, allowed []string) (map[string]*yaml.Node, error) {
	if n.Kind != yaml.MappingNode {
		return nil, at(n, ctx, "expected settings (key: value), found %s", describe(n))
	}
	known := map[string]bool{}
	for _, k := range allowed {
		known[k] = true
	}
	out := map[string]*yaml.Node{}
	for i := 0; i+1 < len(n.Content); i += 2 {
		k, v := n.Content[i], n.Content[i+1]
		if k.Kind != yaml.ScalarNode || !known[k.Value] {
			where := ""
			if ctx != "" {
				where = " in " + ctx
			}
			return nil, &lineError{k.Line, fmt.Sprintf("unknown setting %q%s (expected one of: %s)", k.Value, where, strings.Join(allowed, ", "))}
		}
		if _, dup := out[k.Value]; dup {
			return nil, at(k, ctx, "%s is set twice", k.Value)
		}
		out[k.Value] = v
	}
	return out, nil
}
func describe(n *yaml.Node) string {
	switch n.Kind {
	case yaml.SequenceNode:
		return "a list"
	case yaml.MappingNode:
		return "settings"
	}
	if n.Tag == "!!null" {
		return "nothing"
	}
	return fmt.Sprintf("%q", n.Value)
}

// text returns a non-empty scalar value without control characters other than
// newlines (which only multi-line values such as certificates may contain).
func text(n *yaml.Node, ctx, field string) (string, error) {
	if n.Kind != yaml.ScalarNode || n.Tag == "!!null" || n.Value == "" {
		return "", at(n, ctx, "%s needs a value", field)
	}
	for _, r := range n.Value {
		if unicode.IsControl(r) && r != '\n' && r != '\t' {
			return "", at(n, ctx, "%s contains a control character", field)
		}
	}
	return n.Value, nil
}

// line returns a single-line text value.
func line(n *yaml.Node, ctx, field string) (string, error) {
	v, err := text(n, ctx, field)
	if err == nil && strings.ContainsAny(v, "\n\t") {
		err = at(n, ctx, "%s must be on one line", field)
	}
	return v, err
}
func integer(n *yaml.Node, ctx, field string, min, max int) (int, error) {
	var v int
	if n.Kind != yaml.ScalarNode || n.Tag != "!!int" || n.Decode(&v) != nil || v < min || v > max {
		return 0, at(n, ctx, "%s must be a whole number from %d to %d", field, min, max)
	}
	return v, nil
}
func boolean(n *yaml.Node, ctx, field string) (bool, error) {
	var v bool
	if n.Kind != yaml.ScalarNode || n.Tag != "!!bool" || n.Decode(&v) != nil {
		return false, at(n, ctx, "%s must be true or false", field)
	}
	return v, nil
}
func duration(n *yaml.Node, ctx, field string) (time.Duration, error) {
	v, err := line(n, ctx, field)
	if err != nil {
		return 0, err
	}
	d, e := time.ParseDuration(v)
	if e != nil || d <= 0 || d > 24*time.Hour {
		return 0, at(n, ctx, "%s must be a duration such as 90s, 15m or 1h (at most 24h)", field)
	}
	return d, nil
}
func size(n *yaml.Node, ctx, field string, max int64) (int64, error) {
	v := n.Value
	if n.Kind != yaml.ScalarNode {
		v = ""
	}
	b, err := ParseSize(v)
	if err != nil || b > max {
		return 0, at(n, ctx, "%s must be a size such as 500MB, 5GB or 2GiB (at most %s)", field, FormatSize(max))
	}
	return b, nil
}

// ParseSize reads a byte size: a whole number of bytes, or with KB/MB/GB
// (×1000) or KiB/MiB/GiB (×1024).
func ParseSize(s string) (int64, error) {
	s = strings.TrimSpace(s)
	mult := int64(1)
	for _, u := range []struct {
		suffix string
		n      int64
	}{{"KiB", 1 << 10}, {"MiB", 1 << 20}, {"GiB", 1 << 30}, {"KB", 1e3}, {"MB", 1e6}, {"GB", 1e9}} {
		if strings.HasSuffix(s, u.suffix) {
			s, mult = strings.TrimSpace(strings.TrimSuffix(s, u.suffix)), u.n
			break
		}
	}
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil || v < 1 || v > (1<<42)/mult {
		return 0, errors.New("invalid size")
	}
	return v * mult, nil
}

// FormatSize renders bytes using the largest exact unit.
func FormatSize(n int64) string {
	for _, u := range []struct {
		suffix string
		n      int64
	}{{"GiB", 1 << 30}, {"GB", 1e9}, {"MiB", 1 << 20}, {"MB", 1e6}, {"KiB", 1 << 10}, {"KB", 1e3}} {
		if n >= u.n && n%u.n == 0 {
			return strconv.FormatInt(n/u.n, 10) + u.suffix
		}
	}
	return strconv.FormatInt(n, 10)
}

func parseUpstreams(n *yaml.Node) ([]Upstream, error) {
	if n.Kind != yaml.MappingNode || len(n.Content) == 0 {
		return nil, at(n, "", "upstreams must list 1 to %d named upstreams (name: then url, token, public-keys)", MaxUpstreams)
	}
	if len(n.Content)/2 > MaxUpstreams {
		return nil, at(n, "", "at most %d upstreams", MaxUpstreams)
	}
	seen := map[string]int{}
	out := make([]Upstream, 0, len(n.Content)/2)
	for i := 0; i+1 < len(n.Content); i += 2 {
		k, v := n.Content[i], n.Content[i+1]
		if k.Kind != yaml.ScalarNode || !protocol.ValidServiceName(k.Value) {
			return nil, at(k, "", "upstream name %q must be 1-40 lowercase letters, digits or -, starting with a letter or digit", k.Value)
		}
		if prior, dup := seen[k.Value]; dup {
			return nil, at(k, fmt.Sprintf("upstream %q", k.Value), "name already used on line %d; upstream names must be unique", prior)
		}
		seen[k.Value] = k.Line
		u, err := parseUpstream(v, fmt.Sprintf("upstream %q", k.Value), true)
		if err != nil {
			return nil, err
		}
		u.Name = k.Value
		out = append(out, u)
	}
	return out, nil
}

func parseUpstream(n *yaml.Node, ctx string, named bool) (Upstream, error) {
	var u Upstream
	allowed := upstreamFields
	if named {
		allowed = namedUpstreamFields
	}
	f, err := mapping(n, ctx, allowed)
	if err != nil {
		return u, err
	}
	if s := f["site"]; s != nil {
		if u.Site, err = line(s, ctx, "site"); err != nil {
			return u, err
		}
		if !protocol.ValidSiteName(u.Site) {
			return u, at(s, ctx, "site %q must be 1-40 lowercase letters, digits or -, starting with a letter or digit", u.Site)
		}
	}
	for _, req := range []string{"url", "token", "public-keys"} {
		if f[req] == nil {
			return u, at(n, ctx, "%s is required", req)
		}
	}
	if u.URL, err = line(f["url"], ctx, "url"); err != nil {
		return u, err
	}
	if p, e := url.Parse(u.URL); e != nil || p.Scheme != "https" || p.Hostname() == "" || p.User != nil || p.RawQuery != "" || p.Fragment != "" || (p.Path != "" && p.Path != "/") || !validPort(p.Port()) || strings.Contains(p.Hostname(), "%") {
		return u, at(f["url"], ctx, "url must be https://host or https://host:port, without a path")
	}
	if u.Token, err = line(f["token"], ctx, "token"); err != nil {
		return u, err
	}
	if _, _, e := protocol.ParseToken(u.Token); e != nil {
		return u, at(f["token"], ctx, "token is not a connection token (cxn_…); paste the token shown in Eidonix Setup")
	}
	keys := f["public-keys"]
	if keys.Kind != yaml.SequenceNode || len(keys.Content) < 1 || len(keys.Content) > 2 {
		return u, at(keys, ctx, "public-keys must list one or two keys (two only during a key rotation)")
	}
	for _, k := range keys.Content {
		v, err := line(k, ctx, "public key")
		if err != nil {
			return u, err
		}
		if _, e := protocol.ParsePublicKey(v); e != nil {
			return u, at(k, ctx, "public key %q is not a base64 Ed25519 public key; paste the key shown in Eidonix Setup", v)
		}
		u.PublicKeys = append(u.PublicKeys, v)
	}
	if n := f["proxy"]; n != nil {
		if u.Proxy, err = line(n, ctx, "proxy"); err != nil {
			return u, err
		}
		p, e := url.Parse(u.Proxy)
		if e != nil || (p.Scheme != "http" && p.Scheme != "https") || p.Hostname() == "" || (p.Path != "" && p.Path != "/") || p.RawQuery != "" || p.Fragment != "" || !validPort(p.Port()) {
			return u, at(n, ctx, "proxy must be http://host:port or https://host:port")
		}
	}
	if n := f["ca-certificate"]; n != nil {
		if u.CACertificate, err = certificate(n, ctx); err != nil {
			return u, err
		}
	}
	return u, nil
}
func certificate(n *yaml.Node, ctx string) (string, error) {
	v, err := text(n, ctx, "ca-certificate")
	if err != nil {
		return "", err
	}
	if !x509.NewCertPool().AppendCertsFromPEM([]byte(v)) {
		return "", at(n, ctx, "ca-certificate must be a PEM certificate (-----BEGIN CERTIFICATE----- …)")
	}
	return v, nil
}
func validPort(p string) bool {
	if p == "" {
		return true
	}
	v, err := strconv.Atoi(p)
	return err == nil && v >= 1 && v <= 65535 && strconv.Itoa(v) == p
}

// parseAddress reads a service address: host:port for plain HTTP, or
// https://host[:port]. It returns the address as written and the URL dialed.
func parseAddress(n *yaml.Node, ctx string) (string, string, error) {
	v, err := line(n, ctx, "address")
	if err != nil {
		return "", "", err
	}
	bad := at(n, ctx, "address must be host:port (plain HTTP) or https://host:port, without a path")
	if rest, ok := strings.CutPrefix(v, "https://"); ok {
		p, e := url.Parse(v)
		if e != nil || rest == "" || p.Hostname() == "" || strings.Contains(p.Hostname(), "%") || p.User != nil || p.RawQuery != "" || p.Fragment != "" || p.Opaque != "" || (p.Path != "" && p.Path != "/") || !validPort(p.Port()) || strings.HasSuffix(p.Host, ":") {
			return "", "", bad
		}
		v = strings.TrimSuffix(v, "/")
		return v, v, nil
	}
	if strings.Contains(v, "://") {
		return "", "", at(n, ctx, "address must be host:port (plain HTTP) or https://host:port; write %q without http://", strings.TrimPrefix(v, "http://"))
	}
	host, port, e := net.SplitHostPort(v)
	if e != nil || host == "" || port == "" || !validPort(port) || strings.ContainsAny(host, "%/@?#[] ") {
		return "", "", bad
	}
	return v, "http://" + v, nil
}

// fieldsOf returns the settings a service of kind accepts.
func fieldsOf(kind string) []string {
	if kind == KindS3 {
		return s3Fields
	}
	return httpFields
}

func parseService(k, n *yaml.Node) (Service, error) {
	s := Service{Name: k.Value, Kind: KindHTTP, Line: k.Line, MaxConcurrentRequests: DefaultMaxConcurrentRequests, IdleTimeout: DefaultIdleTimeout}
	ctx := fmt.Sprintf("service %q", s.Name)
	if n.Kind != yaml.MappingNode {
		return s, at(k, ctx, "needs settings (address, allowed-endpoints, …)")
	}
	for i := 0; i+1 < len(n.Content); i += 2 {
		if n.Content[i].Value == "ports" {
			return parseMachine(k, n)
		}
	}
	for i := 0; i+1 < len(n.Content); i += 2 {
		if n.Content[i].Value == "kind" {
			v, err := line(n.Content[i+1], ctx, "kind")
			if err != nil {
				return s, err
			}
			if v != KindHTTP && v != KindS3 {
				return s, at(n.Content[i+1], ctx, "kind must be http (the default) or s3")
			}
			s.Kind = v
		}
	}
	// A setting of the other kind gets a message that says so.
	other := map[string]bool{}
	for _, f := range fieldsOf(map[string]string{KindHTTP: KindS3, KindS3: KindHTTP}[s.Kind]) {
		other[f] = true
	}
	for _, f := range fieldsOf(s.Kind) {
		delete(other, f)
	}
	for i := 0; i+1 < len(n.Content); i += 2 {
		key := n.Content[i]
		if other[key.Value] {
			if s.Kind == KindHTTP {
				return s, at(key, ctx, "%s is a setting of s3 services; add kind: s3 for a storage service", key.Value)
			}
			return s, at(key, ctx, "%s is not used by s3 services", key.Value)
		}
	}
	f, err := mapping(n, ctx, fieldsOf(s.Kind))
	if err != nil {
		return s, err
	}
	if v := f["upstream"]; v != nil {
		if s.Upstream, err = line(v, ctx, "upstream"); err != nil {
			return s, err
		}
	}
	if f["address"] == nil {
		return s, at(k, ctx, "address is required (where the service runs, e.g. 10.0.0.5:8000 or https://host:8443)")
	}
	if s.Address, s.URL, err = parseAddress(f["address"], ctx); err != nil {
		return s, err
	}
	if s.Kind == KindS3 {
		if v := f["max-concurrent-requests"]; v != nil {
			if s.MaxConcurrentRequests, err = integer(v, ctx, "max-concurrent-requests", 1, 256); err != nil {
				return s, err
			}
		}
		return s, parseStorage(&s, f, k, ctx)
	}
	return s, parseHTTP(&s, f, k, ctx)
}

// parseHTTP reads an http service's settings other than its address (an
// ordinary service's, or a machine port's).
func parseHTTP(s *Service, f map[string]*yaml.Node, k *yaml.Node, ctx string) error {
	var err error
	if v := f["max-concurrent-requests"]; v != nil {
		if s.MaxConcurrentRequests, err = integer(v, ctx, "max-concurrent-requests", 1, 10000); err != nil {
			return err
		}
	}
	list := f["allowed-endpoints"]
	if list == nil {
		return at(k, ctx, "allowed-endpoints is required: list the requests allowed, e.g. [POST /v1/*, GET /v1/models]")
	}
	if list.Kind != yaml.SequenceNode || len(list.Content) == 0 || len(list.Content) > MaxEndpoints {
		return at(list, ctx, "allowed-endpoints must list 1 to %d requests, e.g. [POST /v1/*, GET /v1/models]", MaxEndpoints)
	}
	seen := map[Endpoint]bool{}
	for _, item := range list.Content {
		entry, err := line(item, ctx, "allowed-endpoints entry")
		if err != nil {
			return err
		}
		e, perr := ParseEndpoint(entry)
		if perr != nil {
			return at(item, ctx, "allowed-endpoints entry %v", perr)
		}
		if seen[e] {
			return at(item, ctx, "allowed-endpoints lists %s twice", e)
		}
		seen[e] = true
		s.Endpoints = append(s.Endpoints, e)
	}
	if v := f["models"]; v != nil {
		if s.Models, err = parseModels(v, ctx); err != nil {
			return err
		}
	}
	if v := f["health"]; v != nil {
		if s.Health, err = line(v, ctx, "health"); err != nil {
			return err
		}
		if ValidatePath(s.Health) != nil {
			return at(v, ctx, "health must be a path such as /health")
		}
	}
	if v := f["max-requests-per-minute"]; v != nil {
		if s.MaxRequestsPerMinute, err = integer(v, ctx, "max-requests-per-minute", 1, 1000000); err != nil {
			return err
		}
	}
	if v := f["idle-timeout"]; v != nil {
		if s.IdleTimeout, err = duration(v, ctx, "idle-timeout"); err != nil {
			return err
		}
	}
	if v := f["api-key"]; v != nil {
		if s.APIKey, err = line(v, ctx, "api-key"); err != nil {
			return err
		}
	}
	return nil
}

func modelName(n *yaml.Node, ctx string) (string, error) {
	v, err := line(n, ctx, "model name")
	if err != nil {
		return "", err
	}
	if len(v) > MaxModelNameBytes || !utf8.ValidString(v) {
		return "", at(n, ctx, "model name %q is longer than %d bytes", v, MaxModelNameBytes)
	}
	for _, r := range v {
		if !unicode.IsPrint(r) {
			return "", at(n, ctx, "model name %q contains a non-printable character", v)
		}
	}
	return v, nil
}

// parseModels reads a list of names, or a map of <name on the server>:
// {alias: <name applications use>} (alias optional).
func parseModels(n *yaml.Node, ctx string) (Models, error) {
	m := Models{Target: map[string]string{}}
	add := func(item *yaml.Node, name, target string) error {
		if _, dup := m.Target[name]; dup {
			return at(item, ctx, "models uses the name %q twice", name)
		}
		m.Names = append(m.Names, name)
		m.Target[name] = target
		return nil
	}
	switch n.Kind {
	case yaml.ScalarNode:
		if n.Value == "any" {
			return m, at(n, ctx, "models: any is gone in v0.3; leave models out and request bodies are not inspected")
		}
	case yaml.SequenceNode:
		for _, item := range n.Content {
			name, err := modelName(item, ctx)
			if err != nil {
				return m, err
			}
			if err := add(item, name, name); err != nil {
				return m, err
			}
		}
	case yaml.MappingNode:
		for i := 0; i+1 < len(n.Content); i += 2 {
			server, err := modelName(n.Content[i], ctx)
			if err != nil {
				return m, err
			}
			name := server
			v := n.Content[i+1]
			switch {
			case v.Kind == yaml.ScalarNode && v.Tag == "!!null":
			case v.Kind == yaml.MappingNode:
				f, err := mapping(v, ctx+" model "+strconv.Quote(server), []string{"alias"})
				if err != nil {
					return m, err
				}
				if a := f["alias"]; a != nil {
					if name, err = modelName(a, ctx); err != nil {
						return m, err
					}
				}
			default:
				return m, at(v, ctx, "model %q: expected {alias: <name applications use>}, found %s", server, describe(v))
			}
			if err := add(n.Content[i], name, server); err != nil {
				return m, err
			}
		}
	}
	if len(m.Names) == 0 || len(m.Names) > MaxModels {
		return m, at(n, ctx, "models must be a list of 1 to %d names ([a, b]) or <name on the server>: {alias: <name applications use>} entries", MaxModels)
	}
	return m, nil
}

// HostPort returns host:port for an http(s) URL, filling in the scheme's default port.
func HostPort(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return raw
	}
	port := u.Port()
	if port == "" {
		port = "443"
		if u.Scheme == "http" {
			port = "80"
		}
	}
	return net.JoinHostPort(u.Hostname(), port)
}

// parseMachine reads a machine: its host and one http service per port
// (docs/CONFIG.md, "Machines"). Ports that allow a request in common must
// all list their models, and a model is on only one port, so every request
// to the machine names one port: the only one allowing it, or the one with
// its model.
func parseMachine(k, n *yaml.Node) (Service, error) {
	s := Service{Name: k.Value, Kind: KindHTTP, Line: k.Line}
	ctx := fmt.Sprintf("machine %q", s.Name)
	for i := 0; i+1 < len(n.Content); i += 2 {
		key := n.Content[i]
		for _, f := range portFields {
			if key.Value == f && key.Value != "upstream" {
				return s, at(key, ctx, "%s is a setting of each port; put it under the port it applies to", key.Value)
			}
		}
	}
	f, err := mapping(n, ctx, machineFields)
	if err != nil {
		return s, err
	}
	if v := f["upstream"]; v != nil {
		if s.Upstream, err = line(v, ctx, "upstream"); err != nil {
			return s, err
		}
	}
	if f["address"] == nil {
		return s, at(k, ctx, "address is required: the machine's host, e.g. 10.0.0.5 (its ports are listed under ports)")
	}
	scheme, host, err := parseHost(f["address"], ctx)
	if err != nil {
		return s, err
	}
	s.Address, _ = line(f["address"], ctx, "address")
	ports := f["ports"]
	if ports.Kind != yaml.MappingNode || len(ports.Content) == 0 || len(ports.Content)/2 > MaxPorts {
		return s, at(ports, ctx, "ports must list 1 to %d ports by number (8000: then its settings)", MaxPorts)
	}
	lines := map[string]int{}
	for i := 0; i+1 < len(ports.Content); i += 2 {
		pk, pv := ports.Content[i], ports.Content[i+1]
		if pk.Kind != yaml.ScalarNode || pk.Value == "" || !validPort(pk.Value) {
			return s, at(pk, ctx, "port %q must be a number from 1 to 65535", pk.Value)
		}
		pctx := fmt.Sprintf("machine %q port %s", s.Name, pk.Value)
		if prior, dup := lines[pk.Value]; dup {
			return s, at(pk, pctx, "port already listed on line %d", prior)
		}
		lines[pk.Value] = pk.Line
		if pv.Kind != yaml.MappingNode {
			return s, at(pk, pctx, "needs settings (allowed-endpoints, …)")
		}
		pf, err := mapping(pv, pctx, portFields)
		if err != nil {
			return s, err
		}
		p := Service{Name: s.Name + ":" + pk.Value, Kind: KindHTTP, Line: pk.Line,
			MaxConcurrentRequests: DefaultMaxConcurrentRequests, IdleTimeout: DefaultIdleTimeout}
		if v := pf["upstream"]; v != nil {
			if p.Upstream, err = line(v, pctx, "upstream"); err != nil {
				return s, err
			}
		}
		p.Address = net.JoinHostPort(host, pk.Value)
		p.URL = scheme + "://" + p.Address
		if err := parseHTTP(&p, pf, pk, pctx); err != nil {
			return s, err
		}
		s.Ports = append(s.Ports, p)
		// The machine's own limits are its ports' together: what a
		// gateway may send it at once, and how long a request may idle
		// before it is routed to a port.
		s.MaxConcurrentRequests += p.MaxConcurrentRequests
		s.IdleTimeout = max(s.IdleTimeout, p.IdleTimeout)
	}
	return s, nil
}

// parseHost reads a machine's address: its host, or https://host for TLS,
// without a port. It returns the scheme and the host.
func parseHost(n *yaml.Node, ctx string) (string, string, error) {
	v, err := line(n, ctx, "address")
	if err != nil {
		return "", "", err
	}
	scheme := "http"
	if rest, ok := strings.CutPrefix(v, "https://"); ok {
		scheme, v = "https", strings.TrimSuffix(rest, "/")
	} else if strings.Contains(v, "://") {
		return "", "", at(n, ctx, "address must be the machine's host or https://host; write %q without http://", strings.TrimPrefix(v, "http://"))
	}
	if inner, ok := strings.CutPrefix(v, "["); ok && strings.HasSuffix(inner, "]") {
		if ip := net.ParseIP(strings.TrimSuffix(inner, "]")); ip != nil && ip.To4() == nil {
			return scheme, ip.String(), nil
		}
	}
	if v == "" || strings.ContainsAny(v, ":%/@?#[] ") {
		return "", "", at(n, ctx, "a machine's address is its host (e.g. 10.0.0.5) or https://host, without a port or path: the ports are listed under ports")
	}
	return scheme, v, nil
}

// checkMachine makes every request to a machine name one port: a model is
// on one port only, and ports that allow a request in common list their
// models (the request is then routed by the model it names).
func checkMachine(s Service) error {
	ctx := fmt.Sprintf("machine %q", s.Name)
	owner := map[string]Service{}
	for _, p := range s.Ports {
		for _, m := range p.Models.Names {
			if o, dup := owner[m]; dup {
				return &lineError{p.Line, fmt.Sprintf("%s: model %q is on port %s and port %s; a model may be on only one port of a machine", ctx, m, port(o), port(p))}
			}
			owner[m] = p
		}
	}
	for i, a := range s.Ports {
		for _, b := range s.Ports[i+1:] {
			for _, ea := range a.Endpoints {
				for _, eb := range b.Endpoints {
					if ea.Overlaps(eb) && (!a.Models.Set() || !b.Models.Set()) {
						return &lineError{b.Line, fmt.Sprintf("%s: port %s and port %s both allow %s; both must list their models, so each request goes to the port with the model it names", ctx, port(a), port(b), eb)}
					}
				}
			}
		}
	}
	return nil
}

// port is a machine port's number, from its name.
func port(p Service) string {
	_, n, _ := strings.Cut(p.Name, ":")
	return n
}

// resolveUpstreams validates per-service, per-port and key-server upstream
// assignments and runs checkMachine for each upstream slice of a machine.
func resolveUpstreams(c *Config, ksNode *yaml.Node) error {
	if !c.MultiUpstream() {
		for _, s := range c.Services {
			if s.Upstream != "" {
				return &lineError{s.Line, fmt.Sprintf("service %q: upstream is only used with top-level upstreams (not single upstream)", s.Name)}
			}
			if s.Machine() {
				for _, p := range s.Ports {
					if p.Upstream != "" {
						return &lineError{p.Line, fmt.Sprintf("machine %q port %s: upstream is only used with top-level upstreams (not single upstream)", s.Name, port(p))}
					}
				}
				if err := checkMachine(s); err != nil {
					return err
				}
			}
		}
		if c.KeyServer != nil && c.KeyServer.Upstream != "" {
			line := 1
			if ksNode != nil {
				line = ksNode.Line
			}
			return &lineError{line, "key-server: upstream is only used with top-level upstreams (not single upstream)"}
		}
		return nil
	}

	known := make(map[string]bool, len(c.Upstreams))
	names := make([]string, 0, len(c.Upstreams))
	for _, u := range c.Upstreams {
		known[u.Name] = true
		names = append(names, u.Name)
	}
	sole := ""
	if len(c.Upstreams) == 1 {
		sole = c.Upstreams[0].Name
	}
	choices := strings.Join(names, ", ")

	for i := range c.Services {
		s := &c.Services[i]
		if s.Machine() {
			if s.Upstream != "" && !known[s.Upstream] {
				return &lineError{s.Line, fmt.Sprintf("machine %q: unknown upstream %q (configured upstreams: %s)", s.Name, s.Upstream, choices)}
			}
			byUpstream := map[string][]Service{}
			var upOrder []string
			for j := range s.Ports {
				p := &s.Ports[j]
				eff := p.Upstream
				if eff == "" {
					eff = s.Upstream
				}
				if eff == "" {
					eff = sole
				}
				if eff == "" {
					return &lineError{p.Line, fmt.Sprintf("machine %q port %s: upstream is required when multiple upstreams are configured (choose one of: %s)", s.Name, port(*p), choices)}
				}
				if !known[eff] {
					return &lineError{p.Line, fmt.Sprintf("machine %q port %s: unknown upstream %q (configured upstreams: %s)", s.Name, port(*p), eff, choices)}
				}
				p.Upstream = eff
				if _, ok := byUpstream[eff]; !ok {
					upOrder = append(upOrder, eff)
				}
				byUpstream[eff] = append(byUpstream[eff], *p)
			}
			for _, uName := range upOrder {
				slice := *s
				slice.Ports = byUpstream[uName]
				if err := checkMachine(slice); err != nil {
					return err
				}
			}
			continue
		}
		eff := s.Upstream
		if eff == "" {
			eff = sole
		}
		if eff == "" {
			return &lineError{s.Line, fmt.Sprintf("service %q: upstream is required when multiple upstreams are configured (choose one of: %s)", s.Name, choices)}
		}
		if !known[eff] {
			return &lineError{s.Line, fmt.Sprintf("service %q: unknown upstream %q (configured upstreams: %s)", s.Name, eff, choices)}
		}
		s.Upstream = eff
	}

	if c.KeyServer != nil {
		eff := c.KeyServer.Upstream
		if eff == "" {
			eff = sole
		}
		line := 1
		if ksNode != nil {
			line = ksNode.Line
		}
		if eff == "" {
			return &lineError{line, fmt.Sprintf("key-server: upstream is required when multiple upstreams are configured (choose one of: %s)", choices)}
		}
		if !known[eff] {
			return &lineError{line, fmt.Sprintf("key-server: unknown upstream %q (configured upstreams: %s)", eff, choices)}
		}
		c.KeyServer.Upstream = eff
	}
	return nil
}
