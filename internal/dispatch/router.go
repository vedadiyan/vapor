package dispatch

import (
	"fmt"
	"net/http"
	"strings"
	"sync"

	"github.com/vedadiyan/vapor"
)

type (
	// Route is a registered handler with the data needed to call it.
	Route struct {
		// Pattern is the pattern as it was registered.
		Pattern vapor.Pattern
		// Subject is the NATS subject of the pattern. Other transports leave it empty.
		Subject string
		// Tokens maps parameter names to the index of their segment.
		Tokens map[string]int
		// Handler is the function that handles matching requests.
		Handler vapor.Handler
	}

	// Router finds the most specific route for a method and a subject. It is safe
	// for concurrent use, and its zero value is ready to use.
	Router struct {
		root node
		mut  sync.RWMutex
	}

	// methods maps methods to routes. The empty method accepts every method.
	methods map[string]*Route

	// node is a segment in the tree of patterns. The exact routes end at the node,
	// and the subtree routes also match everything below it.
	node struct {
		children map[string]*node
		param    *node
		exact    methods
		subtree  methods
	}
)

// Segments splits a subject at its slashes or, if it has none, at its dots.
// Slashes at the start and the end are ignored.
func Segments(subject string) []string {
	separator := "."
	if strings.Contains(subject, "/") {
		separator = "/"
		subject = strings.Trim(subject, "/")
	}
	if subject == "" {
		return nil
	}
	return strings.Split(subject, separator)
}

// Tokens returns the index of each parameter in the segments of a pattern.
func Tokens(segments []string) map[string]int {
	out := make(map[string]int)
	for i, seg := range segments {
		if name, ok := strings.CutPrefix(seg, ":"); ok {
			out[name] = i
		}
	}
	return out
}

// Params returns the parameter values found in the segments of a subject.
func Params(segments []string, tokens map[string]int) vapor.ParamStore {
	out := make(vapor.ParamStore, len(tokens))
	for key, value := range tokens {
		if value < len(segments) {
			out[key] = segments[value]
		}
	}
	return out
}

// Handle parses pattern and registers fn for it.
func (r *Router) Handle(pattern vapor.Pattern, fn vapor.Handler) error {
	route, err := pattern.Route()
	if err != nil {
		return err
	}
	return r.Add(route, &Route{Pattern: pattern, Tokens: Tokens(route.Segments), Handler: fn})
}

// Add registers out under the parsed pattern route. It returns an error if an
// equivalent pattern exists for the same method.
func (r *Router) Add(route vapor.Route, out *Route) error {
	r.mut.Lock()
	defer r.mut.Unlock()

	current := &r.root
	for _, seg := range route.Segments {
		current = current.next(seg)
	}

	target := &current.exact
	if route.TrailingSlash {
		target = &current.subtree
	}
	if *target == nil {
		*target = make(methods)
	}
	if existing, ok := (*target)[route.Method]; ok {
		return fmt.Errorf("pattern %q conflicts with %q", out.Pattern, existing.Pattern)
	}
	(*target)[route.Method] = out
	return nil
}

// Match returns the route for a request with status 200. If only the method
// does not match, it returns one of the candidates with status 405. If nothing
// matches, it returns nil with status 404.
func (r *Router) Match(method string, segments []string) (*Route, int) {
	r.mut.RLock()
	defer r.mut.RUnlock()

	var fallback *Route
	if out := r.root.match(method, segments, &fallback); out != nil {
		return out, http.StatusOK
	}
	if fallback != nil {
		return fallback, http.StatusMethodNotAllowed
	}
	return nil, http.StatusNotFound
}

// next returns the child for a segment of a pattern, and creates it if needed.
// All parameters share one child.
func (n *node) next(seg string) *node {
	if strings.HasPrefix(seg, ":") || seg == "*" {
		if n.param == nil {
			n.param = &node{}
		}
		return n.param
	}
	if n.children == nil {
		n.children = make(map[string]*node)
	}
	if _, ok := n.children[seg]; !ok {
		n.children[seg] = &node{}
	}
	return n.children[seg]
}

// match searches the tree below n. It prefers a literal to a parameter, and a
// parameter to a subtree. The first route found with another method is stored
// in fallback.
func (n *node) match(method string, segments []string, fallback **Route) *Route {
	if len(segments) == 0 {
		if out := n.exact.match(method, fallback); out != nil {
			return out
		}
		return n.subtree.match(method, fallback)
	}

	if child, ok := n.children[segments[0]]; ok {
		if out := child.match(method, segments[1:], fallback); out != nil {
			return out
		}
	}
	if n.param != nil && segments[0] != "" {
		if out := n.param.match(method, segments[1:], fallback); out != nil {
			return out
		}
	}
	return n.subtree.match(method, fallback)
}

// match returns the route for method, or the one that accepts every method. If
// there is neither, it stores a route in fallback unless one is already set.
func (m methods) match(method string, fallback **Route) *Route {
	if out, ok := m[method]; ok {
		return out
	}
	if out, ok := m[""]; ok {
		return out
	}
	for _, out := range m {
		if *fallback == nil {
			*fallback = out
		}
	}
	return nil
}
