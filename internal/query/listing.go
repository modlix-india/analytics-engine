package query

import (
	"context"
	"sync"
	"time"

	"github.com/modlix-india/analytics-engine/internal/objstore"
)

// How long a partition's listing in the bucket is remembered.
//
// Listing is a round trip, a month is sixty partitions with its comparison, and a dashboard asks
// twenty questions over the same month at once. A day that is over gets no new files in the
// ordinary course, so ten minutes only delays seeing one that arrives late. The current days are
// remembered just long enough for one dashboard to share: what THIS node wrote is read from its
// own disk every time, so it is only another node's last file that can be that much late.
const (
	listingTTL       = 10 * time.Minute
	listingTTLRecent = 15 * time.Second
	maxListings      = 20000
)

// listDates bounds how many dates of one question are listed at once.
const listDates = 4

type listing struct {
	done    chan struct{}
	objs    []objstore.Object
	err     error
	expires time.Time
}

// listingCache remembers listings and lets questions asked at the same moment share one.
type listingCache struct {
	mu sync.Mutex
	m  map[string]*listing
}

// remoteList is Remote.List through the cache. An error is never remembered.
func (e *Engine) remoteList(ctx context.Context, prefix, date string) ([]objstore.Object, error) {
	c := &e.listings
	now := time.Now()

	c.mu.Lock()
	if l := c.m[prefix]; l != nil {
		select {
		case <-l.done:
			if l.err == nil && now.Before(l.expires) {
				c.mu.Unlock()
				return l.objs, nil
			}
		default:
			c.mu.Unlock()
			select {
			case <-l.done:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			if l.err == nil {
				return l.objs, nil
			}
			// The other question may only have been cancelled, which is no answer to this one.
			return e.Remote.List(ctx, prefix)
		}
	}
	l := &listing{done: make(chan struct{})}
	if c.m == nil || len(c.m) >= maxListings {
		c.m = map[string]*listing{}
	}
	c.m[prefix] = l
	c.mu.Unlock()

	l.objs, l.err = e.Remote.List(ctx, prefix)
	ttl := listingTTL
	if date >= now.UTC().AddDate(0, 0, -1).Format("2006-01-02") {
		ttl = listingTTLRecent
	}
	l.expires = time.Now().Add(ttl)
	close(l.done)
	return l.objs, l.err
}

// filesOn is filesIn for several dates, listed side by side and answered in order.
func (e *Engine) filesOn(ctx context.Context, tier, site string, dates []string) ([][]string, error) {
	out := make([][]string, len(dates))
	errs := make([]error, len(dates))
	slots := make(chan struct{}, listDates)
	var wg sync.WaitGroup
	for i, d := range dates {
		wg.Add(1)
		slots <- struct{}{}
		go func() {
			defer func() { <-slots; wg.Done() }()
			out[i], errs[i] = e.filesIn(ctx, tier, site, d)
		}()
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}
