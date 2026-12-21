package auth

import (
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"testing"
	"time"

	"github.com/graphene-ci/graphene/internal/authz"
)

// A minted token is signed, bounded in time, and speaks for exactly
// one subject: forging it, outliving it or reusing another
// installation's key must all fail.
func TestMintedToken(t *testing.T) {
	m := NewMinter("installation-key")
	sub := authz.Subject{Kind: authz.SubjectServiceAccount, Name: "run/x"}
	token, err := m.Mint(sub, "default", "run", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	id, role, ok := m.Verify(token)
	if !ok {
		t.Fatal("a freshly minted token must verify")
	}
	if id.Subject != sub || id.Namespace != "default" || role != "run" {
		t.Fatalf("token speaks for the wrong caller: %+v role=%s", id, role)
	}
	// Another installation's key must not verify it.
	if _, _, ok := NewMinter("other-key").Verify(token); ok {
		t.Fatal("a token must not verify under a foreign key")
	}
	// A tampered payload must not verify.
	if _, _, ok := m.Verify(token[:len(token)-2] + "xy"); ok {
		t.Fatal("a tampered token must not verify")
	}
	// An expired token must not verify.
	expired, err := m.Mint(sub, "default", "run", -time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, ok := m.Verify(expired); ok {
		t.Fatal("an expired token must not verify")
	}
}

// The OIDC contour must refuse everything that is not a properly
// signed token of the configured provider.
func TestOIDCVerify(t *testing.T) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	o := &OIDC{Issuer: "https://idp.example", Audience: "graphene"}
	o.keys = map[string]*rsa.PublicKey{"k1": &key.PublicKey}
	o.fetched = time.Now()

	sign := func(claims map[string]any) string {
		header := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"RS256","kid":"k1"}`))
		body, _ := json.Marshal(claims)
		payload := base64.RawURLEncoding.EncodeToString(body)
		sum := sha256.Sum256([]byte(header + "." + payload))
		sig, _ := rsa.SignPKCS1v15(rand.Reader, key, crypto.SHA256, sum[:])
		return header + "." + payload + "." + base64.RawURLEncoding.EncodeToString(sig)
	}

	good := sign(map[string]any{
		"iss": "https://idp.example", "aud": "graphene", "sub": "alice",
		"groups": []any{"platform", "oncall"}, "exp": time.Now().Add(time.Hour).Unix(),
	})
	id, err := o.Verify(t.Context(), good)
	if err != nil {
		t.Fatalf("a valid token must verify: %v", err)
	}
	if id.Subject.Name != "alice" || len(id.Groups) != 2 {
		t.Fatalf("wrong caller: %+v", id)
	}

	for name, token := range map[string]string{
		"foreign issuer": sign(map[string]any{"iss": "https://evil.example", "aud": "graphene", "sub": "a", "exp": time.Now().Add(time.Hour).Unix()}),
		"wrong audience": sign(map[string]any{"iss": "https://idp.example", "aud": "other", "sub": "a", "exp": time.Now().Add(time.Hour).Unix()}),
		"expired":        sign(map[string]any{"iss": "https://idp.example", "aud": "graphene", "sub": "a", "exp": time.Now().Add(-time.Hour).Unix()}),
		"not a jwt":      "definitely-not-a-token",
	} {
		if _, err := o.Verify(t.Context(), token); err == nil {
			t.Fatalf("%s must be refused", name)
		}
	}

	// An unsigned "alg: none" token is the classic forgery.
	header := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"none","kid":"k1"}`))
	body, _ := json.Marshal(map[string]any{"iss": "https://idp.example", "aud": "graphene", "sub": "root", "exp": time.Now().Add(time.Hour).Unix()})
	none := header + "." + base64.RawURLEncoding.EncodeToString(body) + "."
	if _, err := o.Verify(t.Context(), none); err == nil {
		t.Fatal("an unsigned token must be refused")
	}
}

// Past its deadline a run's token is only as alive as its run: the
// worker of a run that outlives the deadline goes on polling, a run
// that is over takes the token with it, and no other role gets a second
// life.
func TestRunTokenOutlivesItsDeadlineWhileTheRunIsOpen(t *testing.T) {
	t.Parallel()
	run := authz.Subject{Kind: authz.SubjectServiceAccount, Name: "run/long-one"}
	agent := authz.Subject{Kind: authz.SubjectServiceAccount, Name: "agent/edge-1"}
	for _, c := range []struct {
		name     string
		open     bool
		taught   bool
		accepted bool
	}{
		{name: "nothing taught: the deadline stands"},
		{name: "the run is over", taught: true},
		{name: "the run is open", open: true, taught: true, accepted: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			m := NewMinter("k")
			asks := 0
			if c.taught {
				m.WithRunAlive(func(namespace, runId string) bool {
					asks++
					return namespace == "ns" && runId == "long-one" && c.open
				})
			}
			runToken, err := m.Mint(run, "ns", string(RoleRun), -time.Second)
			if err != nil {
				t.Fatal(err)
			}
			agentToken, err := m.Mint(agent, "ns", string(RoleAgent), -time.Second)
			if err != nil {
				t.Fatal(err)
			}
			identity, role, ok := m.Verify(runToken)
			if ok != c.accepted {
				t.Fatalf("run token accepted = %v, want %v", ok, c.accepted)
			}
			if ok && (identity.Subject != run || identity.Namespace != "ns" || role != string(RoleRun)) {
				t.Fatalf("verified as %+v %q", identity, role)
			}
			if _, _, ok := m.Verify(agentToken); ok {
				t.Fatal("an agent's expired token was accepted")
			}
			// An answer is remembered: the second look asks nothing.
			m.Verify(runToken)
			want := 0
			if c.taught {
				want = 1
			}
			if asks != want {
				t.Fatalf("asked %d times, want %d", asks, want)
			}
		})
	}
}

// A run is looked up in the namespace its token acts in: runs live in
// their tenant's namespace, and one open run does not keep alive the
// token of its namesake in another.
func TestRunTokenAsksAboutTheRunOfItsNamespace(t *testing.T) {
	t.Parallel()
	m := NewMinter("k").WithRunAlive(func(namespace, runId string) bool {
		return namespace == "t-tenant" && runId == "long-one"
	})
	run := authz.Subject{Kind: authz.SubjectServiceAccount, Name: "run/long-one"}
	for _, c := range []struct {
		namespace string
		accepted  bool
	}{
		{namespace: "t-tenant", accepted: true},
		{namespace: "t-other"},
	} {
		t.Run(c.namespace, func(t *testing.T) {
			t.Parallel()
			token, err := m.Mint(run, c.namespace, string(RoleRun), -time.Second)
			if err != nil {
				t.Fatal(err)
			}
			if _, _, ok := m.Verify(token); ok != c.accepted {
				t.Fatalf("run token of %s accepted = %v, want %v", c.namespace, ok, c.accepted)
			}
		})
	}
}

// Within its deadline a token needs no run to be open.
func TestLiveRunTokenNeedsNoRun(t *testing.T) {
	t.Parallel()
	m := NewMinter("k").WithRunAlive(func(string, string) bool { return false })
	token, err := m.Mint(authz.Subject{Kind: authz.SubjectServiceAccount, Name: "run/x"}, "ns", string(RoleRun), time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, ok := m.Verify(token); !ok {
		t.Fatal("a live run token was refused because its run is not open")
	}
}
