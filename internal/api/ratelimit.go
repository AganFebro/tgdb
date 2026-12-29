package api

import (
	"container/list"
	"net"
	"net/http"
	"strings"
	"sync"

	"golang.org/x/time/rate"
)

const (
	maxRateLimitTrackedIPs = 4096
	defaultRateLimitBurst  = 120
)

type ipLimiterEntry struct {
	ip      string
	limiter *rate.Limiter
}

// ipRateLimiter is a bounded-memory LRU per-IP token-bucket rate limiter.
// It trusts X-Forwarded-For / X-Real-IP headers only when RemoteAddr belongs
// to a configured trusted proxy CIDR/IP.
type ipRateLimiter struct {
	mu          sync.Mutex
	rps         rate.Limit
	burst       int
	maxEntries  int
	ll          *list.List
	entries     map[string]*list.Element
	trustedNets []*net.IPNet
}

func newIPRateLimiter(rps float64, burst int, trustedProxies []string) *ipRateLimiter {
	if rps <= 0 {
		return nil
	}
	if burst <= 0 {
		burst = defaultRateLimitBurst
	}
	return &ipRateLimiter{
		rps:         rate.Limit(rps),
		burst:       burst,
		maxEntries:  maxRateLimitTrackedIPs,
		ll:          list.New(),
		entries:     make(map[string]*list.Element, 256),
		trustedNets: parseTrustedProxies(trustedProxies),
	}
}

func parseTrustedProxies(raw []string) []*net.IPNet {
	nets := make([]*net.IPNet, 0, len(raw))
	for _, entry := range raw {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		if strings.Contains(entry, "/") {
			if _, ipNet, err := net.ParseCIDR(entry); err == nil && ipNet != nil {
				nets = append(nets, ipNet)
			}
			continue
		}
		if ip := net.ParseIP(entry); ip != nil {
			if v4 := ip.To4(); v4 != nil {
				nets = append(nets, &net.IPNet{IP: v4, Mask: net.CIDRMask(32, 32)})
			} else {
				nets = append(nets, &net.IPNet{IP: ip, Mask: net.CIDRMask(128, 128)})
			}
		}
	}
	return nets
}

func (l *ipRateLimiter) isTrustedProxy(ip net.IP) bool {
	if ip == nil || len(l.trustedNets) == 0 {
		return false
	}
	for _, n := range l.trustedNets {
		if n.Contains(ip) {
			return true
		}
	}
	return false
}

func (l *ipRateLimiter) clientIP(r *http.Request) string {
	host := strings.TrimSpace(r.RemoteAddr)
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	remoteIP := net.ParseIP(host)
	if remoteIP != nil && l.isTrustedProxy(remoteIP) {
		if xff := strings.TrimSpace(r.Header.Get("X-Forwarded-For")); xff != "" {
			parts := strings.Split(xff, ",")
			// Walk right-to-left skipping trusted proxies so spoofed leftmost entries
			// cannot bypass rate limits.
			var firstValid string
			for i := len(parts) - 1; i >= 0; i-- {
				cand := strings.TrimSpace(parts[i])
				ip := net.ParseIP(cand)
				if ip == nil {
					continue
				}
				firstValid = ip.String()
				if !l.isTrustedProxy(ip) {
					return ip.String()
				}
			}
			if firstValid != "" {
				return firstValid
			}
		}
		if xri := strings.TrimSpace(r.Header.Get("X-Real-IP")); xri != "" {
			if ip := net.ParseIP(xri); ip != nil {
				return ip.String()
			}
		}
	}
	if remoteIP != nil {
		return remoteIP.String()
	}
	if host == "" {
		return "unknown"
	}
	return host
}

func (l *ipRateLimiter) allow(r *http.Request) bool {
	if l == nil {
		return true
	}
	ip := l.clientIP(r)

	l.mu.Lock()
	defer l.mu.Unlock()

	if elem, ok := l.entries[ip]; ok {
		l.ll.MoveToFront(elem)
		return elem.Value.(*ipLimiterEntry).limiter.Allow()
	}

	lim := rate.NewLimiter(l.rps, l.burst)
	elem := l.ll.PushFront(&ipLimiterEntry{ip: ip, limiter: lim})
	l.entries[ip] = elem
	if l.ll.Len() > l.maxEntries {
		oldest := l.ll.Back()
		if oldest != nil {
			l.ll.Remove(oldest)
			delete(l.entries, oldest.Value.(*ipLimiterEntry).ip)
		}
	}
	return lim.Allow()
}

func (l *ipRateLimiter) trackedCount() int {
	if l == nil {
		return 0
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.entries)
}
