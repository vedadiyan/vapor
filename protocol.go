package vapor

import (
	"context"
	"encoding/json"
	"io"
	"maps"
	"net/http"
	"net/url"
	"strings"
)

type (
	// Type tells whether the sender of a request expects a reply.
	Type int
	// KeyValue holds headers. Its methods ignore the case of keys and store them in
	// lowercase. Like any map, it is not safe for concurrent changes.
	KeyValue map[string][]string
	// ParamStore maps parameter names, without the colon, to their values.
	ParamStore map[string]string
	// QueryString is an encoded query string without the question mark.
	QueryString string
	// Request is a request from any transport.
	Request interface {
		// Content returns the body.
		Content() io.ReadCloser
		// Context returns the context of the request, which is canceled at the latest
		// when the server has stopped.
		Context() context.Context
		// Subject returns the address the request was sent to, in the form used by the
		// transport.
		Subject() string
		// Type returns whether the sender expects a reply.
		Type() Type
		// ID returns the ID set by the sender, or an empty string.
		ID() string
		// Method returns the method, such as "GET", or an empty string.
		Method() string
		// Params returns the values of the parameters in the pattern.
		Params() ParamStore
		// Pattern returns the pattern that matched, as it was registered.
		Pattern() Pattern
		// QueryString returns the query string.
		QueryString() QueryString
		// Headers returns the headers with lowercase keys.
		Headers() KeyValue
	}
	// Response is the result of a handler. Create it with NewResponse or
	// NewJSONResponse.
	Response interface {
		// Content returns the body.
		Content() []byte
		// Context returns the context set with WithContext, or the background context.
		Context() context.Context
		// Status returns the HTTP status code. It is used on every transport.
		Status() int
		// Headers returns the headers, which can be changed before the response is
		// returned from the handler.
		Headers() KeyValue
	}

	// response is the implementation of Response.
	response struct {
		content []byte
		ctx     context.Context
		status  int
		headers KeyValue
	}

	// ResponseOption sets a part of a response.
	ResponseOption func(*response)
)

const (
	// TypePublishOnly marks a request whose sender does not wait for the result.
	TypePublishOnly Type = iota
	// TypeRequiresReply marks a request whose sender waits for the result.
	TypeRequiresReply
)

// Add appends value to the values of key.
func (kv KeyValue) Add(key string, value string) {
	values := append([]string(nil), kv.values(key)...)
	kv.Remove(key)
	kv[strings.ToLower(key)] = append(values, value)
}

// Set replaces all values of key with value.
func (kv KeyValue) Set(key string, value string) {
	kv.Remove(key)
	kv[strings.ToLower(key)] = []string{value}
}

// Remove deletes key in any casing.
func (kv KeyValue) Remove(key string) {
	for k := range kv {
		if strings.EqualFold(k, key) {
			delete(kv, k)
		}
	}
}

// Get returns the values of key joined by commas, or an empty string.
func (kv KeyValue) Get(key string) string {
	return strings.Join(kv.values(key), ",")
}

// values returns the values of key. The map can contain keys in any casing if
// it was written as a literal; the lowercase key is preferred.
func (kv KeyValue) values(key string) []string {
	if values, ok := kv[strings.ToLower(key)]; ok {
		return values
	}
	for k, values := range kv {
		if strings.EqualFold(k, key) {
			return values
		}
	}
	return nil
}

// Values parses the query string. Malformed parts are ignored.
func (q QueryString) Values() url.Values {
	out, _ := url.ParseQuery(string(q))
	return out
}

// Get returns the first value of key, or an empty string.
func (q QueryString) Get(key string) string {
	return q.Values().Get(key)
}

// NewResponse returns a response with the given status and options.
func NewResponse(status int, opts ...ResponseOption) Response {
	out := &response{status: status, ctx: context.Background()}
	for _, opt := range opts {
		opt(out)
	}
	if out.headers == nil {
		out.headers = make(KeyValue)
	}

	return out
}

// Content returns the body.
func (r response) Content() []byte {
	return r.content
}

// Context returns the context of the response.
func (r response) Context() context.Context {
	return r.ctx
}

// Status returns the HTTP status code.
func (r response) Status() int {
	return r.status
}

// Headers returns the headers.
func (r response) Headers() KeyValue {
	return r.headers
}

// WithContent sets the body.
func WithContent(content []byte) ResponseOption {
	return func(r *response) {
		r.content = content
	}
}

// WithHeaders sets the headers. The map is not copied.
func WithHeaders(headers KeyValue) ResponseOption {
	return func(r *response) {
		r.headers = headers
	}
}

// WithContext sets the context of the response. The transports of this module
// do not use it.
func WithContext(ctx context.Context) ResponseOption {
	return func(r *response) {
		r.ctx = ctx
	}
}

// NewJSONResponse returns a response with value encoded as JSON. It sets the
// content type unless the options do. If value cannot be encoded, the status is
// 500.
func NewJSONResponse(status int, value any, opts ...ResponseOption) Response {
	content, err := json.Marshal(value)
	if err != nil {
		return NewResponse(http.StatusInternalServerError, WithContent([]byte("cannot encode response")))
	}

	out := &response{status: status, ctx: context.Background()}
	for _, opt := range opts {
		opt(out)
	}

	out.content = content
	out.headers = maps.Clone(out.headers)
	if out.headers == nil {
		out.headers = make(KeyValue)
	}
	if out.headers.Get("content-type") == "" {
		out.headers.Set("content-type", "application/json")
	}
	return out
}

// ReadJSON decodes the body of r into value and closes the body.
func ReadJSON(r Request, value any) error {
	content := r.Content()
	defer content.Close()
	return json.NewDecoder(content).Decode(value)
}
