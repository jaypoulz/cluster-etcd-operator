package ceohelpers

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	htmltemplate "html/template"
	"os"
	"strings"
	"testing"
	"text/template"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/yaml"
)

type namedValue struct{ Value string }

func (v namedValue) Name() string { return v.Value }

type namedPointer struct{ Value string }

func (v *namedPointer) Name() string {
	if v == nil {
		return "nil receiver"
	}
	return v.Value
}

type errorName struct{}

func (errorName) Name() (string, error) { return "", fmt.Errorf("method failed") }

type variadicString struct{}

func (variadicString) String(prefix string, args ...string) string {
	return prefix + strings.Join(args, "/")
}

func TestCEOReflectionCompatibility(t *testing.T) {
	outputs := map[string]string{}
	tests := []struct {
		name, source string
		data         any
		want         string
		wantError    bool
	}{
		{"field", "{{.Value}}", namedValue{"field"}, "field", false},
		{"value_method", "{{.Name}}", namedValue{"method"}, "method", false},
		{"pointer_method", "{{.Name}}", &namedPointer{"pointer"}, "pointer", false},
		{"nil_receiver", "{{.Name}}", (*namedPointer)(nil), "nil receiver", false},
		{"interface_receiver", "{{.Value.Name}}", struct{ Value any }{&namedPointer{"nested"}}, "nested", false},
		{"method_error", "{{.Name}}", errorName{}, "", true},
		{"variadic_method", "{{.String `prefix:` `a` `b`}}", variadicString{}, "prefix:a/b", false},
		{"map_and_range", "{{range .}}{{.Name}};{{end}}", []any{namedValue{"a"}, &namedPointer{"b"}}, "a;b;", false},
		{"pipeline", "{{.Name | printf `%s!`}}", namedValue{"value"}, "value!", false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var b bytes.Buffer
			err := template.Must(template.New(tc.name).Parse(tc.source)).Execute(&b, tc.data)
			if (err != nil) != tc.wantError || b.String() != tc.want {
				t.Fatalf("output %q error %v", b.String(), err)
			}
			outputs[tc.name] = b.String()
			if err != nil {
				outputs[tc.name+"_error"] = err.Error()
			}
		})
	}
	var html bytes.Buffer
	if err := htmltemplate.Must(htmltemplate.New("html").Parse("<p>{{.Name}}</p>")).Execute(&html, namedValue{"<script>&"}); err != nil {
		t.Fatal(err)
	}
	if html.String() != "<p>&lt;script&gt;&amp;</p>" {
		t.Fatal(html.String())
	}
	outputs["html_escape"] = html.String()
	for _, enabled := range []bool{false, true} {
		for _, addr := range []string{"127.0.0.1", "::1"} {
			sub := &PodSubstitutionTemplate{Image: "quay.io/example/etcd:fixture", OperatorImage: "quay.io/example/ceo:fixture", ListenAddress: addr, LocalhostAddress: addr, LogLevel: "debug", SnapshotCount: 5000, EnableEtcdContainer: enabled, CipherSuites: "TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256", EnvVars: []NameValue{{"TEST_ENV", "test-value"}, {"UNICODE", "hello-世界"}}, ReadinessProbe: ProbeConfig{TimeoutSeconds: 30, PeriodSeconds: 1, SuccessThreshold: 1, FailureThreshold: 3}, LivenessProbe: ProbeConfig{TimeoutSeconds: 30, PeriodSeconds: 5, SuccessThreshold: 1, FailureThreshold: 20}, StartupProbe: ProbeConfig{TimeoutSeconds: 30, PeriodSeconds: 5, SuccessThreshold: 1, FailureThreshold: 30}}
			text, err := RenderTemplate("etcd/pod.gotpl.yaml", sub)
			if err != nil {
				t.Fatal(err)
			}
			var pod corev1.Pod
			if err := yaml.Unmarshal([]byte(text), &pod); err != nil {
				t.Fatal(err)
			}
			if pod.Name != "etcd" || pod.Namespace != "openshift-etcd" {
				t.Fatalf("incorrect identity: %s/%s", pod.Namespace, pod.Name)
			}
			hasEtcd := false
			for _, c := range pod.Spec.Containers {
				if c.Name == "etcd" {
					hasEtcd = true
					if c.Image != sub.Image {
						t.Fatal(c.Image)
					}
				}
			}
			if hasEtcd != enabled {
				t.Fatalf("etcd enabled=%t, found=%t", enabled, hasEtcd)
			}
			name := fmt.Sprintf("pod_%t_%s", enabled, addr)
			outputs[name] = fmt.Sprintf("%x", sha256.Sum256([]byte(text)))
		}
	}
	if path := os.Getenv("CEO_COMPAT_OUTPUT"); path != "" {
		data, err := json.MarshalIndent(outputs, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, data, 0600); err != nil {
			t.Fatal(err)
		}
	}
}
