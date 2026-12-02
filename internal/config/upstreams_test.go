package config

import (
	"strings"
	"testing"
	"time"
)

const multiUpstreamsHeader = `site: plant-a
upstreams:
  llm:
    url: https://llm.example.com
    token: cxn_abcdefghijklmnop_AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA
    public-keys: [AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=]
  cletus:
    site: plant-a-data
    url: https://connect.example.com
    token: cxn_bcdefghijklmnopq_BBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB
    public-keys: [BBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB=]
`

func TestMultiUpstreamParseSplitAndDescribe(t *testing.T) {
	raw := multiUpstreamsHeader + `
services:
  glm:
    upstream: llm
    address: 10.0.0.5:8000
    allowed-endpoints: [POST /v1/*, GET /v1/models]
    models: [GLM-5.3-Flash]
  cn0:
    upstream: llm
    address: 10.0.0.6
    ports:
      8000:
        allowed-endpoints: [POST /v1/chat/completions, GET /v1/models]
        models: [qwen3.5-9b]
        max-concurrent-requests: 10
        idle-timeout: 3m
      8011:
        upstream: cletus
        allowed-endpoints: [WEBSOCKET /v1/stream, GET /v1/config]
        max-concurrent-requests: 4
        idle-timeout: 10m
  s3-storage:
    upstream: cletus
    kind: s3
    address: https://10.0.0.7:9000
    bucket: cletus-bucket
    access-key: ak
    secret-key: sk
key-server:
  upstream: cletus
  allowed-domains: [example.com]
  smtp:
    address: mail.example.com:465
    username: keys@example.com
    password-file: /etc/eidonix-connector/smtp.pass
    from: keys@example.com
`
	c, err := Parse([]byte(raw))
	if err != nil {
		t.Fatalf("Parse failed: %v", err)
	}
	if !c.MultiUpstream() {
		t.Fatal("expected MultiUpstream() == true")
	}
	if len(c.Upstreams) != 2 || c.Upstreams[0].Name != "llm" || c.Upstreams[1].Name != "cletus" {
		t.Fatalf("upstreams = %+v", c.Upstreams)
	}
	slices := c.Split()
	if len(slices) != 2 {
		t.Fatalf("Split returned %d slices, want 2", len(slices))
	}

	llm := slices[0]
	if llm.Site != "plant-a" || llm.Upstream.Name != "llm" || llm.KeyServer != nil {
		t.Fatalf("llm slice unexpected: site=%q upstream=%q ks=%v", llm.Site, llm.Upstream.Name, llm.KeyServer)
	}
	if len(llm.Services) != 2 || llm.Services[0].Name != "glm" || llm.Services[1].Name != "cn0" {
		t.Fatalf("llm services = %+v", llm.Services)
	}
	cn0LLM := llm.Services[1]
	if len(cn0LLM.Ports) != 1 || cn0LLM.Ports[0].Name != "cn0:8000" || cn0LLM.MaxConcurrentRequests != 10 || cn0LLM.IdleTimeout != 3*time.Minute {
		t.Fatalf("llm cn0 ports = %+v (max=%d idle=%v)", cn0LLM.Ports, cn0LLM.MaxConcurrentRequests, cn0LLM.IdleTimeout)
	}

	cletus := slices[1]
	if cletus.Site != "plant-a-data" || cletus.Upstream.Name != "cletus" || cletus.KeyServer == nil {
		t.Fatalf("cletus slice unexpected: site=%q upstream=%q ks=%v", cletus.Site, cletus.Upstream.Name, cletus.KeyServer)
	}
	if len(cletus.Services) != 2 || cletus.Services[0].Name != "cn0" || cletus.Services[1].Name != "s3-storage" {
		t.Fatalf("cletus services = %+v", cletus.Services)
	}
	cn0Cletus := cletus.Services[0]
	if len(cn0Cletus.Ports) != 1 || cn0Cletus.Ports[0].Name != "cn0:8011" || cn0Cletus.MaxConcurrentRequests != 4 || cn0Cletus.IdleTimeout != 10*time.Minute {
		t.Fatalf("cletus cn0 ports = %+v (max=%d idle=%v)", cn0Cletus.Ports, cn0Cletus.MaxConcurrentRequests, cn0Cletus.IdleTimeout)
	}

	// UpstreamEqual ignores line numbers / FileInfo and detects real edits.
	c2, err := Parse([]byte("\n\n" + raw))
	if err != nil {
		t.Fatal(err)
	}
	slices2 := c2.Split()
	if !llm.UpstreamEqual(slices2[0]) || !cletus.UpstreamEqual(slices2[1]) {
		t.Fatal("UpstreamEqual returned false for identical config with shifted lines")
	}
	if llm.UpstreamEqual(cletus) {
		t.Fatal("UpstreamEqual returned true for different upstreams")
	}

	// Secrets and Redact cover named upstreams.
	secrets := strings.Join(c.Secrets(), ", ")
	for _, want := range []string{"token (llm)", "token (cletus)", "access-key (s3-storage)", "secret-key (s3-storage)"} {
		if !strings.Contains(secrets, want) {
			t.Fatalf("Secrets() = %q, missing %q", secrets, want)
		}
	}
	redacted, err := Redact([]byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(redacted), "cxn_abcdefghijklmnop") || strings.Contains(string(redacted), "cxn_bcdefghijklmnopq") {
		t.Fatalf("Redact leaked token:\n%s", redacted)
	}

	// Describe explains both upstreams, site override, service assignments, and key-server.
	desc := c.Describe()
	for _, want := range []string{
		"Upstream llm: connects to llm.example.com (1 public key).",
		"Upstream cletus: connects to connect.example.com as site plant-a-data (1 public key).",
		"cn0:8000", "cn0:8011", "on upstream cletus",
	} {
		if !strings.Contains(desc, want) {
			t.Fatalf("Describe missing %q:\n%s", want, desc)
		}
	}
}

func TestSingleNamedUpstreamDefaultsServices(t *testing.T) {
	raw := `site: plant-a
upstreams:
  only:
    url: https://llm.example.com
    token: cxn_abcdefghijklmnop_AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA
    public-keys: [AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=]
services:
  glm:
    address: 10.0.0.5:8000
    allowed-endpoints: [POST /v1/*]
`
	c, err := Parse([]byte(raw))
	if err != nil {
		t.Fatalf("Parse failed: %v", err)
	}
	if c.Services[0].Upstream != "only" {
		t.Fatalf("expected sole upstream default \"only\", got %q", c.Services[0].Upstream)
	}
}

func TestMultiUpstreamValidationErrors(t *testing.T) {
	cases := []struct {
		name string
		yaml string
		want string
	}{
		{
			name: "both upstream and upstreams",
			yaml: multiUpstreamsHeader + "upstream:\n  url: https://a.example.com\n  token: cxn_abcdefghijklmnop_AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA\n  public-keys: [AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=]\n",
			want: "upstream and upstreams cannot both be set",
		},
		{
			name: "empty upstreams",
			yaml: "site: plant-a\nupstreams: {}\n",
			want: "upstreams must list 1 to 16 named upstreams",
		},
		{
			name: "invalid upstream name",
			yaml: "site: plant-a\nupstreams:\n  BAD_NAME:\n    url: https://a.example.com\n    token: cxn_abcdefghijklmnop_AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA\n    public-keys: [AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=]\n",
			want: `upstream name "BAD_NAME" must be`,
		},
		{
			name: "service upstream with single upstream",
			yaml: "site: plant-a\nupstream:\n  url: https://a.example.com\n  token: cxn_abcdefghijklmnop_AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA\n  public-keys: [AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=]\nservices:\n  glm:\n    upstream: llm\n    address: 10.0.0.5:8000\n    allowed-endpoints: [POST /v1/*]\n",
			want: "upstream is only used with top-level upstreams",
		},
		{
			name: "service missing upstream when multiple configured",
			yaml: multiUpstreamsHeader + "services:\n  glm:\n    address: 10.0.0.5:8000\n    allowed-endpoints: [POST /v1/*]\n",
			want: `service "glm": upstream is required when multiple upstreams are configured`,
		},
		{
			name: "service unknown upstream",
			yaml: multiUpstreamsHeader + "services:\n  glm:\n    upstream: bogus\n    address: 10.0.0.5:8000\n    allowed-endpoints: [POST /v1/*]\n",
			want: `service "glm": unknown upstream "bogus"`,
		},
		{
			name: "machine port missing upstream when machine has none",
			yaml: multiUpstreamsHeader + "services:\n  cn0:\n    address: 10.0.0.6\n    ports:\n      8000:\n        allowed-endpoints: [POST /v1/*]\n",
			want: `machine "cn0" port 8000: upstream is required`,
		},
		{
			name: "machine port unknown upstream",
			yaml: multiUpstreamsHeader + "services:\n  cn0:\n    upstream: llm\n    address: 10.0.0.6\n    ports:\n      8000:\n        upstream: nope\n        allowed-endpoints: [POST /v1/*]\n",
			want: `machine "cn0" port 8000: unknown upstream "nope"`,
		},
		{
			name: "key-server missing upstream when multiple configured",
			yaml: multiUpstreamsHeader + "key-server:\n  allowed-domains: [example.com]\n  smtp:\n    address: mail.example.com:465\n    username: k@example.com\n    password-file: /etc/p\n    from: k@example.com\n",
			want: "key-server: upstream is required when multiple upstreams are configured",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Parse([]byte(tc.yaml))
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got %v, want substring %q", err, tc.want)
			}
		})
	}
}
