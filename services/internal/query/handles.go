package query

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	workerv1 "github.com/abhijit-dev82/chronorank/services/api/worker/v1"
	"github.com/abhijit-dev82/chronorank/services/readcut"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const maxHandleScopes = 16

type memberPin struct {
	Scope      string `json:"scope"`
	Revision   string `json:"revision,omitempty"`
	Epoch      int64  `json:"ownership_epoch,omitempty"`
	Membership int64  `json:"membership,omitempty"`
}

type coverage struct {
	Metric    string    `json:"metric_id"`
	Start     time.Time `json:"start"`
	End       time.Time `json:"end"`
	Watermark time.Time `json:"watermark"`
	Expires   time.Time `json:"expires"`
}

type memberOutcome struct {
	memberPin
	Status   string        `json:"status"`
	Coverage *coverage     `json:"coverage,omitempty"`
	Result   *strictResult `json:"result,omitempty"`
}

type readVector struct {
	Start   time.Time   `json:"start"`
	End     time.Time   `json:"end"`
	Members []memberPin `json:"members"`
}

type handleAuthority interface {
	signingKey() []byte
	resolveMembers(context.Context, []string, time.Time, time.Time) ([]memberOutcome, error)
	fenceMembers(context.Context, []memberPin) ([]string, error)
}

type handleResponse struct {
	Handle   string          `json:"handle,omitempty"`
	Start    time.Time       `json:"start"`
	End      time.Time       `json:"end"`
	Expires  *time.Time      `json:"expires,omitempty"`
	Complete bool            `json:"complete"`
	Members  []memberOutcome `json:"members"`
}

func signVector(v readVector, key []byte) string {
	data, _ := json.Marshal(v) // only struct fields and verified RFC3339 timestamps
	body := base64.RawURLEncoding.EncodeToString(data)
	mac := hmac.New(sha256.New, key)
	io.WriteString(mac, "v1."+body)
	return "v1." + body + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

func verifyVector(token string, key []byte) (readVector, bool) {
	var v readVector
	if len(token) > 64<<10 {
		return v, false
	}
	prefix := strings.LastIndexByte(token, '.')
	if prefix < 3 || !strings.HasPrefix(token, "v1.") {
		return v, false
	}
	sig, err := base64.RawURLEncoding.Strict().DecodeString(token[prefix+1:])
	if err != nil {
		return v, false
	}
	mac := hmac.New(sha256.New, key)
	io.WriteString(mac, token[:prefix])
	if !hmac.Equal(mac.Sum(nil), sig) {
		return v, false
	}
	data, err := base64.RawURLEncoding.DecodeString(token[3:prefix])
	if err != nil || json.Unmarshal(data, &v) != nil {
		return v, false
	}
	return v, len(v.Members) > 0 && len(v.Members) <= maxHandleScopes
}

func (g *Gateway) serveHandle(w http.ResponseWriter, r *http.Request) {
	resolve := r.URL.Path == "/v2/handles"
	method := http.MethodGet
	if resolve {
		method = http.MethodPost
	}
	if r.Method != method {
		w.Header().Set("Allow", method)
		replyError(w, 405, "use "+method)
		return
	}
	var a handleAuthority
	if g.strict != nil {
		a, _ = g.strict.authority.(handleAuthority)
	}
	if a == nil {
		replyError(w, 503, "read handles require the shared registry")
		return
	}
	select {
	case g.strict.handles <- struct{}{}:
		defer func() { <-g.strict.handles }()
	default:
		replyError(w, 429, "read handle queue full")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), g.timeout)
	defer cancel()
	if resolve {
		g.resolveHandle(ctx, w, r, a)
		return
	}
	g.replayHandle(ctx, w, r, a)
}

func (g *Gateway) resolveHandle(ctx context.Context, w http.ResponseWriter, r *http.Request, a handleAuthority) {
	var q struct {
		Scopes []string `json:"scopes"`
		Start  string   `json:"start"`
		End    string   `json:"end"`
	}
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 32<<10))
	d.DisallowUnknownFields()
	if r.URL.RawQuery != "" || d.Decode(&q) != nil || d.Decode(&json.RawMessage{}) != io.EOF ||
		len(q.Scopes) == 0 || len(q.Scopes) > maxHandleScopes {
		replyError(w, 400, "provide 1 to 16 scopes and exact start and end")
		return
	}
	for _, scope := range q.Scopes {
		if !workerv1.ValidIdentity(scope) {
			replyError(w, 400, "invalid scope")
			return
		}
	}
	slices.Sort(q.Scopes)
	scopes := slices.Compact(q.Scopes)
	start, end, _, err := parseStrictInterval(url.Values{"start": {q.Start}, "end": {q.End}})
	if err != nil {
		replyError(w, 400, err.Error())
		return
	}
	members, err := a.resolveMembers(ctx, scopes, start, end)
	if err != nil || len(members) != len(scopes) {
		members = make([]memberOutcome, len(scopes))
		for i, scope := range scopes {
			members[i] = memberOutcome{memberPin: memberPin{Scope: scope}, Status: "unavailable"}
		}
	}
	out := handleResponse{Start: start, End: end, Members: members}
	v := readVector{Start: start, End: end}
	for _, m := range members {
		v.Members = append(v.Members, m.memberPin)
	}
	if handleStatus(members) == 200 {
		exp := v.expiry()
		out.Expires = &exp
		if now := g.now(); !now.Before(exp) {
			expireMembers(members, now)
		} else {
			out.Handle = signVector(v, a.signingKey())
		}
	}
	writeHandle(w, out)
}

func (v readVector) expiry() time.Time {
	var exp time.Time
	for _, m := range v.Members {
		t, _ := readcut.Expiry(m.Revision)
		if exp.IsZero() || t.Before(exp) {
			exp = t
		}
	}
	return exp
}

func expireMembers(members []memberOutcome, now time.Time) {
	for i, m := range members {
		exp, _ := readcut.Expiry(m.Revision)
		if !now.Before(exp) {
			members[i].Status = "expired"
		} else {
			members[i].Status = "handle_expired"
		}
		members[i].Result = nil
	}
}

func (g *Gateway) replayHandle(ctx context.Context, w http.ResponseWriter, r *http.Request, a handleAuthority) {
	p, err := url.ParseQuery(r.URL.RawQuery)
	point := r.URL.Path == "/v2/handles/point"
	if err != nil {
		replyError(w, 400, "invalid query encoding")
		return
	}
	for k, vals := range p {
		if (k != "handle" && k != "group" && !(k == "key" && point) && !(k == "k" && !point)) || len(vals) != 1 || vals[0] == "" || !utf8.ValidString(vals[0]) {
			replyError(w, 400, "invalid or repeated query parameter")
			return
		}
	}
	k, err := parseStrictK(p)
	if err != nil || point && p.Get("key") == "" {
		replyError(w, 400, "provide a valid k or point key")
		return
	}
	v, ok := verifyVector(p.Get("handle"), a.signingKey())
	if !ok {
		replyError(w, 400, "invalid read handle")
		return
	}
	exp := v.expiry()
	out := handleResponse{Start: v.Start, End: v.End, Expires: &exp, Members: make([]memberOutcome, len(v.Members))}
	for i, m := range v.Members {
		out.Members[i].memberPin = m
	}
	if now := g.now(); !now.Before(exp) {
		expireMembers(out.Members, now)
		writeHandle(w, out)
		return
	}
	// Each scope uses normal strict admission and replica retries. Serializing
	// scopes keeps per-request worker concurrency bounded by the single-scope limit.
	for i, m := range v.Members {
		req := &workerv1.TopKRequest{Scope: m.Scope, Revision: m.Revision, Start: timestamppb.New(v.Start), K: uint32(k)}
		if group := p.Get("group"); group != "" {
			req.Tenant = &group
		}
		if point {
			key := p.Get("key")
			req.PointKey = &key
			req.K = 1
		}
		result, err := g.strictReadPinned(ctx, req, v.End, &m)
		if err != nil {
			out.Members[i].Status = memberError(err)
			continue
		}
		out.Members[i].Result = &result
		out.Members[i].Status = "covered"
	}
	states, err := a.fenceMembers(ctx, v.Members)
	for i := range out.Members {
		if err != nil || len(states) != len(v.Members) {
			out.Members[i].Status = "unavailable"
			out.Members[i].Result = nil
		} else if states[i] != "covered" {
			out.Members[i].Status = states[i]
			out.Members[i].Result = nil
		}
	}
	if now := g.now(); !now.Before(exp) {
		expireMembers(out.Members, now)
	} else if len(states) == len(v.Members) && slices.Contains(states, "expired") {
		// The registry's primary clock can reach the deadline before this pod's.
		for i := range out.Members {
			if states[i] != "expired" {
				out.Members[i].Status = "handle_expired"
			}
			out.Members[i].Result = nil
		}
	}
	writeHandle(w, out)
}

func memberError(err error) string {
	var we *workerError
	switch {
	case errors.Is(err, readcut.ErrExpired):
		return "expired"
	case errors.Is(err, readcut.ErrIncomplete):
		return "behind"
	case errors.As(err, &we):
		switch we.status {
		case http.StatusConflict:
			if errors.Is(err, errOwnershipChanged) {
				return "unavailable"
			}
			return "behind"
		case http.StatusGone:
			return "expired"
		case http.StatusTooManyRequests:
			return "busy"
		}
	}
	return "unavailable"
}

func handleStatus(members []memberOutcome) int {
	code := 200
	for _, m := range members {
		switch m.Status {
		case "expired", "handle_expired":
			return 410
		case "unavailable":
			code = 503
		case "busy":
			if code != 503 {
				code = 429
			}
		case "behind":
			if code == 200 {
				code = 409
			}
		case "covered":
		default:
			code = 503
		}
	}
	return code
}

func writeHandle(w http.ResponseWriter, out handleResponse) {
	code := handleStatus(out.Members)
	out.Complete = code == 200
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(out)
}
