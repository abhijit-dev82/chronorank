package registryclient

import "testing"

func TestDialRegistryCredentials(t *testing.T) {
	for _, test := range []struct {
		url, token string
		wantOK     bool
	}{
		{"grpc://127.0.0.1:9090", "token", true},
		{"grpc://[::1]:9090", "token", true},
		{"grpcs://registry.example.com:9090", "token", true},
		{"grpc://registry.example.com:9090", "token", false},
		{"grpc://127.0.0.1:9090", "", false},
		{"grpc://127.0.0.1:9090", "token\n", false},
		{"grpc://0.0.0.0:9090", "token", false},
	} {
		conn, err := Dial(test.url, test.token)
		if conn != nil {
			_ = conn.Close()
		}
		if (err == nil) != test.wantOK {
			t.Errorf("Dial(%q) error = %v, want success %t", test.url, err, test.wantOK)
		}
	}
}
