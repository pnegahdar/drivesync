package engine

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"testing"
)

// The suite serves blobs from httptest servers on loopback over plain HTTP.
func init() { AllowLocalBlobURLs() }

func TestBlobURLsReachOnlyPublicHTTPS(t *testing.T) {
	ctx := context.Background()
	for _, raw := range []string{
		"http://blobs.example.com/a",
		"https://user:pass@blobs.example.com/a",
		"https://127.0.0.1/a",
		"https://[::1]/a",
		"https://169.254.169.254/latest/meta-data/",
		"https://[fd00:ec2::254]/a",
		"https://10.0.0.5/a",
		"https://192.168.1.10/a",
		"https://172.16.0.1/a",
		"https://100.100.1.1/a",
		"https://0.0.0.0/a",
		"https://[::ffff:127.0.0.1]/a",
		"https://[64:ff9b::a9fe:a9fe]/a",
		"file:///etc/passwd",
		"gopher://blobs.example.com/a",
	} {
		if _, ok := blobRequest(ctx, raw, false); ok {
			t.Errorf("%s was allowed", raw)
		}
	}
	for _, raw := range []string{"https://blobs.example.com/a?sig=x", "https://203.0.113.9/a", "https://[64:ff9b::cb00:7109]/a"} {
		if _, ok := blobRequest(ctx, raw, false); !ok {
			t.Errorf("%s was refused", raw)
		}
	}
	for _, ip := range []string{"127.0.0.1", "10.1.2.3", "169.254.169.254", "fe80::1", "fc00::1", "::"} {
		if publicBlobAddr(netip.MustParseAddr(ip), false) {
			t.Errorf("%s counted as public", ip)
		}
	}
}

func TestBlobClientRefusesPrivateAddressesAndRedirects(t *testing.T) {
	var reached bool
	inner := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reached = true
		io.WriteString(w, "metadata")
	}))
	defer inner.Close()
	// A name or literal that connects to loopback is refused at dial time.
	strict := newBlobHTTP(false)
	req, _ := http.NewRequest(http.MethodGet, inner.URL, nil)
	if resp, e := strict.Do(req); e == nil {
		resp.Body.Close()
		t.Fatal("the strict client reached loopback")
	}
	local, _ := http.NewRequest(http.MethodGet, strings.Replace(inner.URL, "127.0.0.1", "localhost", 1), nil)
	if resp, e := strict.Do(local); e == nil {
		resp.Body.Close()
		t.Fatal("the strict client reached loopback by name")
	}
	// A redirect comes back as the response, never followed.
	redirect := httptest.NewServer(http.RedirectHandler(inner.URL, http.StatusFound))
	defer redirect.Close()
	req, _ = http.NewRequest(http.MethodGet, redirect.URL, nil)
	resp, e := newBlobHTTP(true).Do(req)
	if e != nil {
		t.Fatal(e)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusFound || reached {
		t.Fatalf("redirect followed: status %d, reached %v", resp.StatusCode, reached)
	}
}
